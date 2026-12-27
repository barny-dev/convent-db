-- | Physical WAL discovery and ordered startup stabilization.
module ConventDB.WAL.Recovery
    ( RecoveredRecord (..)
    , ScannedFile (..)
    , Discovery (..)
    , RecoveryError (..)
    , discover
    , replaySpan
    , Startup (..)
    , prepareStartup
    , AppendTarget (..)
    , appendTarget
    , finishStartup
    ) where

import Control.Exception (Exception)
import Control.Exception qualified as Exception
import Control.Monad (unless, when)
import ConventDB.FS (FS, Offset (Offset), Path, Size (Size))
import ConventDB.FS qualified as FS
import ConventDB.Metadata (Cursor)
import ConventDB.Metadata qualified as Metadata
import ConventDB.WAL.Codec qualified as Codec
import ConventDB.WSID (WSID)
import Data.Binary.Get qualified as Get
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.ByteString.Lazy qualified as ByteString.Lazy
import Data.List (sortOn)
import Data.Set qualified as Set
import Data.Word (Word32, Word64, Word8)

data RecoveredRecord = RecoveredRecord !WSID !Word64 !ByteString deriving (Eq, Show)
data ScannedFile = ScannedFile
    { scannedIndex :: !Word64
    , scannedHeader :: !Codec.Header
    , scannedRecords :: ![RecoveredRecord]
    , validEnd :: !Word64
    , sealed :: !Bool
    , observedSize :: !Word64
    }
    deriving (Eq, Show)
data Discovery = Discovery {lineage :: ![ScannedFile], excluded :: ![Word64]}
    deriving (Eq, Show)
data RecoveryError
    = UnsupportedWALVersion !Word64 !Word32
    | UnknownOperation !WSID !Word64 !Word8
    | EmptyRecoveredContent !WSID !Word64
    | FileIndexExhausted
    deriving (Eq, Show)
instance Exception RecoveryError

-- All canonical headers are checked before ordinary lineage discovery, even
-- those behind a gap or invalid tail. Filesystem failures are never tail stops.
discover :: FS f -> Path -> IO Discovery
discover fs directory = do
    names <- FS.listDirectory fs directory
    let canonical = sortOn fst [(i, directory FS.</> name) | name <- names, Just i <- [Codec.parseFilename (FS.fileNameString name)]]
    headers <- mapM preflight canonical
    walk headers [] Nothing
  where
    preflight (index, path) = FS.withFile fs path FS.ReadOnly $ \file -> do
        Size size <- FS.getFileSize fs file
        header <-
            if size < 36
                then pure Nothing
                else do
                    bytes <- FS.readExactlyAt fs file (Offset 0) 36
                    case Codec.decodeHeader index bytes of
                        Left (Codec.UnsupportedVersion version) -> Exception.throwIO (UnsupportedWALVersion index version)
                        Left _ -> pure Nothing
                        Right h -> pure (Just h)
        pure (index, path, size, header)

    walk [] acc _ = pure (Discovery (reverse acc) [])
    walk allFiles@((index, path, size, header) : rest) acc previous =
        case header of
            Nothing -> pure (Discovery (reverse acc) (map first allFiles))
            Just h -> case previous of
                Just (prevIndex, lastWSID)
                    | prevIndex == maxBound || index /= prevIndex + 1 || Codec.previousWSID h /= lastWSID ->
                        pure (Discovery (reverse acc) (map first allFiles))
                _ -> do
                    file <- FS.withFile fs path FS.ReadOnly $ \handle -> scan handle index size h
                    let acc' = file : acc
                    case (sealed file, reverse (scannedRecords file)) of
                        (True, RecoveredRecord lastWSID _ _ : _) -> walk rest acc' (Just (index, lastWSID))
                        _ -> pure (Discovery (reverse acc') (map first rest))
    first (index, _, _, _) = index

    scan handle index size header = loop 36 (Codec.previousWSID header) []
      where
        done offset records isSealed = pure (ScannedFile index header (reverse records) offset isSealed size)
        loop offset previous records
            | offset >= size = done offset records False
            | otherwise = do
                tag <- FS.readExactlyAt fs handle (Offset offset) 1
                case ByteString.head tag of
                    0x21 -> ordinary offset previous records
                    0x2e -> eof offset previous records
                    _ -> done offset records False
        ordinary offset previous records
            | size - offset < 21 = done offset records False
            | otherwise = do
                prefix <- FS.readExactlyAt fs handle (Offset offset) 21
                let len = Get.runGet Get.getWord32le (ByteString.Lazy.fromStrict (ByteString.drop 17 prefix))
                    total = 25 + toInteger len
                if len == 0 || total > toInteger (size - offset) || total > toInteger (maxBound :: Int)
                    then done offset records False
                    else do
                        bytes <- FS.readExactlyAt fs handle (Offset offset) (fromInteger total)
                        case Codec.decodeRecord bytes of
                            Right (Codec.Ordinary wsid suid content, _)
                                | wsid > previous ->
                                    loop (offset + fromInteger total) wsid (RecoveredRecord wsid suid content : records)
                            _ -> done offset records False
        eof offset previous records
            | null records || size - offset < 13 = done offset records False
            | otherwise = do
                bytes <- FS.readExactlyAt fs handle (Offset offset) 13
                case Codec.decodeRecord bytes of
                    Right (Codec.EOF lastWSID, _) | lastWSID == previous -> done (offset + 13) records True
                    _ -> done offset records False

-- | Filter by the metadata cursor and preflight tags before cleanup or replay.
replaySpan :: WSID -> Discovery -> Either RecoveryError (WSID, [RecoveredRecord])
replaySpan persisted discovery = do
    let records = [record | file <- lineage discovery, record@(RecoveredRecord wsid _ _) <- scannedRecords file, wsid > persisted]
    mapM_ validate records
    let frontier = case reverse records of
            RecoveredRecord wsid _ _ : _ -> wsid
            [] -> persisted
    pure (frontier, records)
  where
    validate (RecoveredRecord wsid suid content) =
        case ByteString.uncons content of
            Nothing -> Left (EmptyRecoveredContent wsid suid)
            Just (tag, _)
                | tag == 1 || tag == 2 || tag == 3 -> Right ()
                | otherwise -> Left (UnknownOperation wsid suid tag)

{- | The resolved state is retained before physical cleanup. The caller must
hold exclusive database ownership and complete the global replay barrier.
-}
data Startup = Startup
    { startupCursor :: !Cursor
    , startupDurability :: !WSID
    , startupRecords :: ![RecoveredRecord]
    , startupLineage :: ![ScannedFile]
    , startupSurvivors :: ![ScannedFile]
    }

{- | Preflight every WAL header and replay tag, stabilize metadata, durably
remove rejected suffixes highest-first, truncate the tail, retire the
P-covered prefix oldest-first, and synchronize survivors before replay.
-}
prepareStartup :: FS f -> Path -> IO Startup
prepareStartup fs directory = do
    discovery <- discover fs directory
    metadataScan <- Metadata.inspectReclamation fs
    let persisted = Metadata.scanCovered metadataScan
    (frontier, records) <- either Exception.throwIO pure (replaySpan persisted discovery)
    cursor <- Metadata.stabilize fs metadataScan
    unless (Metadata.cursorCovered cursor == persisted) $
        Exception.throwIO (userError "WAL metadata changed during startup")
    let path name = directory FS.</> either error id (FS.fileName name)
        filePath index = path (Codec.filename index)
        files = lineage discovery
        covered file = not (null (scannedRecords file)) && Codec.previousWSID (scannedHeader file) <= persisted && all (atOrBelow persisted) (scannedRecords file)
        (prefix, survivors) = span covered files
    -- This reserved absent name establishes the directory durability barrier.
    FS.removeFile fs (path ".wal-recovery-sync")
    FS.removeFile fs (path ".wal-recycle.tmp")
    mapM_ (FS.removeFile fs . filePath) (reverse (excluded discovery))
    case reverse files of
        [] -> pure ()
        tailFile : _ -> when (validEnd tailFile < observedSize tailFile) $
            FS.withFile fs (filePath (scannedIndex tailFile)) FS.ReadWrite $ \file -> do
                FS.setFileSize fs file (Size (validEnd tailFile))
                FS.syncFile fs file
    mapM_ (FS.removeFile fs . filePath . scannedIndex) prefix
    mapM_ (\file -> FS.withFile fs (filePath (scannedIndex file)) FS.ReadWrite (FS.syncFile fs)) survivors
    pure (Startup cursor frontier records files survivors)
  where
    atOrBelow bound (RecoveredRecord wsid _ _) = wsid <= bound

{- | Where the first post-replay write must continue. A surviving unsealed
file keeps its original header and validated structural end.
-}
data AppendTarget
    = ResumeFile !Word64 !Word64 !WSID
    | NewFile !Word64 !WSID
    deriving (Eq, Show)

appendTarget :: Startup -> Either RecoveryError AppendTarget
appendTarget startup =
    case reverse (startupSurvivors startup) of
        [] -> Right (NewFile 0 (startupDurability startup))
        file : _
            | not (sealed file) -> Right (ResumeFile (scannedIndex file) (validEnd file) (startupDurability startup))
            | scannedIndex file == maxBound -> Left FileIndexExhausted
            | otherwise -> Right (NewFile (scannedIndex file + 1) (startupDurability startup))

{- | Apply in global WSID order. The second callback returns only once every
affected SU is read-durable; metadata advances only after that barrier.
No metadata worker or ordinary admissions may run concurrently with startup.
-}
finishStartup :: FS f -> Startup -> (RecoveredRecord -> IO ()) -> ([Word64] -> IO ()) -> IO Cursor
finishStartup fs startup apply awaitUnits = do
    let records = startupRecords startup
        affected = Set.toAscList (Set.fromList [suid | RecoveredRecord _ suid _ <- records])
    mapM_ apply records
    unless (null records) (awaitUnits affected)
    cursor <- Metadata.forceStartup fs (startupCursor startup) (startupDurability startup)
    unless (Metadata.cursorCovered cursor == startupDurability startup) $
        Exception.throwIO (userError "WAL startup persistence did not reach recovered durability")
    pure cursor
