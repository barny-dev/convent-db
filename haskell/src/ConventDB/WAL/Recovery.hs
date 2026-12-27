-- | Read-only physical WAL discovery. This module does not mutate the namespace.
module ConventDB.WAL.Recovery
    ( RecoveredRecord (..)
    , ScannedFile (..)
    , Discovery (..)
    , RecoveryError (..)
    , discover
    , replaySpan
    ) where

import Control.Exception (Exception)
import Control.Exception qualified as Exception
import ConventDB.FS (FS, Offset (Offset), Path, Size (Size))
import ConventDB.FS qualified as FS
import ConventDB.WAL.Codec qualified as Codec
import ConventDB.WSID (WSID)
import Data.Binary.Get qualified as Get
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.ByteString.Lazy qualified as ByteString.Lazy
import Data.List (sortOn)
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
