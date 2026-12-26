{-# LANGUAGE BangPatterns #-}

module ConventDB.Metadata.Store
    ( readBootstrap
    , installBootstrap
    , createReclamation
    , inspectReclamation
    , stabilize
    , forceStartup
    , appendSynced
    , compact
    , reclamationPath
    ) where

import Control.Exception (bracket, catch, mask, throwIO)
import Control.Monad (unless, when)
import ConventDB.FS
    ( FS
    , FSError (AlreadyExists)
    , Offset (Offset)
    , OpenMode (CreateNew, ReadOnly, ReadWrite)
    , Path
    , Size (Size)
    )
import ConventDB.FS qualified as FS
import ConventDB.Metadata.Codec
    ( Cursor
    , DatabaseIdentity
    , MetadataError
        ( InvalidBootstrap
        , InvalidReclamationHeader
        , InvalidReclamationProgress
        , UnexpectedReclamationLength
        )
    , Scan (Scan)
    )
import ConventDB.Metadata.Codec qualified as Codec
import ConventDB.WSID (WSID (WSID))
import Data.ByteString qualified as ByteString
import Data.Maybe (fromMaybe)
import Data.Word (Word64)

path :: String -> Path
path s = FS.root FS.</> either error id (FS.fileName s)

-- Preserve the backend category, operation and diagnostic while adding the
-- metadata operation, known path and, when applicable, the byte offset.
withContext :: String -> Path -> Maybe Word64 -> IO a -> IO a
withContext operation p offset action = action `catch` enrich
  where
    enrich e =
        throwIO
            e
                { FS.fsPath = Just (fromMaybe p (FS.fsPath e))
                , FS.fsDiagnostic =
                    FS.fsDiagnostic e
                        ++ "; metadata "
                        ++ operation
                        ++ maybe "" (\n -> " at offset " ++ show n) offset
                }

bootstrapPath, reclamationPath :: Path
bootstrapPath = path "bootstrap.dat"
reclamationPath = path "reclamation.dat"

readBootstrap :: FS f -> IO DatabaseIdentity
readBootstrap fs = withContext "read bootstrap" bootstrapPath Nothing $ FS.withFile fs bootstrapPath ReadOnly $ \h -> do
    n <- FS.getFileSize fs h
    unless (n == Size 32) (throwIO InvalidBootstrap)
    b <- withContext "read bootstrap bytes" bootstrapPath (Just 0) $ FS.readExactlyAt fs h (Offset 0) 32
    either throwIO pure (Codec.decodeBootstrap b)

-- Collision handling applies only to CreateNew acquisition. The bracket owns
-- every successfully acquired handle, including during asynchronous cancellation.
withFresh :: FS f -> String -> (Path -> f -> IO a) -> IO a
withFresh fs prefix action = mask $ \restore -> go restore (0 :: Integer)
  where
    go restore n = do
        let p = path (prefix ++ show n)
        result <- withContext "create temporary file" p Nothing $ (Right <$> FS.openFile fs p CreateNew) `catch` collision
        case result of
            Left () -> go restore (n + 1)
            Right h -> withContext "temporary file" p Nothing $ bracket (pure h) (FS.closeFile fs) (\h' -> restore (action p h'))
    collision e
        | FS.fsError e == AlreadyExists = pure (Left ())
        | otherwise = throwIO e

installBootstrap :: FS f -> DatabaseIdentity -> IO ()
installBootstrap fs ident = do
    tmp <- withFresh fs "bootstrap.dat.tmp." $ \p h -> do
        withContext "write bootstrap" p (Just 0) $ FS.writeAt fs h (Offset 0) (Codec.encodeBootstrap ident)
        withContext "sync bootstrap" p Nothing $ FS.syncFile fs h
        pure p
    withContext "install bootstrap" bootstrapPath Nothing $ FS.renameFile fs tmp bootstrapPath

createReclamation :: FS f -> IO ()
createReclamation fs = withContext "create reclamation" reclamationPath Nothing $ FS.withFile fs reclamationPath CreateNew $ \h -> do
    FS.writeAt fs h (Offset 0) (Codec.encodeHeader (WSID 0))
    FS.syncFile fs h

inspectReclamation :: FS f -> IO Scan
inspectReclamation fs = withContext "inspect reclamation" reclamationPath Nothing $ FS.withFile fs reclamationPath ReadOnly $ \h -> do
    Size n <- FS.getFileSize fs h
    when (n < 20) (throwIO InvalidReclamationHeader)
    header <- withContext "read reclamation header" reclamationPath (Just 0) $ FS.readExactlyAt fs h (Offset 0) 20
    c <- either throwIO pure (Codec.decodeHeader header)
    let loop !cur
            | Codec.next cur > n = throwIO (UnexpectedReclamationLength (Codec.next cur) n)
            | n - Codec.next cur < 12 = pure (Scan cur n)
            | otherwise = do
                b <- withContext "read reclamation entry" reclamationPath (Just (Codec.next cur)) $ FS.readExactlyAt fs h (Offset (Codec.next cur)) 12
                case Codec.decodeEntry cur b of
                    Nothing -> pure (Scan cur n)
                    Just c' -> loop c'
    loop c

stabilize :: FS f -> Scan -> IO Cursor
stabilize fs scan = withContext "stabilize reclamation" reclamationPath (Just (Codec.next (Codec.accepted scan))) $ FS.withFile fs reclamationPath ReadWrite $ \h -> do
    Size n <- FS.getFileSize fs h
    unless (n == Codec.observed scan) (throwIO (UnexpectedReclamationLength (Codec.observed scan) n))
    when (Codec.next (Codec.accepted scan) > n) (throwIO (UnexpectedReclamationLength (Codec.next (Codec.accepted scan)) n))
    when (n > Codec.next (Codec.accepted scan)) (FS.setFileSize fs h (Size (Codec.next (Codec.accepted scan))))
    FS.syncFile fs h
    pure (Codec.accepted scan)

appendSynced :: FS f -> Path -> Cursor -> WSID -> IO Cursor
appendSynced fs p c target = do
    (bytes, c') <- either throwIO pure (Codec.prepareEntry c target)
    ByteString.length bytes
        `seq` c'
        `seq` withContext
            "append reclamation"
            p
            (Just (Codec.next c))
            ( FS.withFile
                fs
                p
                ReadWrite
                ( \h -> do
                    n <- FS.getFileSize fs h
                    unless (n == Size (Codec.next c)) (let Size actual = n in throwIO (UnexpectedReclamationLength (Codec.next c) actual))
                    FS.writeAt fs h (Offset (Codec.next c)) bytes
                    FS.syncFile fs h
                )
            )
    pure c'

-- Caller must first establish global read durability and R >= target.
forceStartup :: FS f -> Cursor -> WSID -> IO Cursor
forceStartup fs c target
    | target < Codec.covered c = throwIO InvalidReclamationProgress
    | target == Codec.covered c = pure c
    | otherwise = appendSynced fs reclamationPath c target

compact :: FS f -> WSID -> IO Cursor
compact fs p = mask $ \restore -> do
    let bytes = Codec.encodeHeader p
    c <- either throwIO pure (Codec.decodeHeader bytes)
    tmp <- restore $ withFresh fs "reclamation.dat.tmp." $ \name h -> do
        withContext "write compaction header" name (Just 0) $ FS.writeAt fs h (Offset 0) bytes
        withContext "sync compaction header" name Nothing $ FS.syncFile fs h
        pure name
    restore $ withContext "replace reclamation" reclamationPath Nothing $ FS.replaceFile fs tmp reclamationPath
    pure c
