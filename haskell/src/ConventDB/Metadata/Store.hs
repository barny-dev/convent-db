{-# LANGUAGE BangPatterns #-}
module ConventDB.Metadata.Store
  ( readBootstrap, installBootstrap, createReclamation, inspectReclamation
  , stabilize, forceStartup, appendSynced, compact, reclamationPath ) where

import Control.Exception (bracket, catch, mask, throwIO)
import Data.Maybe (fromMaybe)
import Data.Word (Word64)
import Control.Monad (unless, when)
import qualified Data.ByteString as B
import ConventDB.FS
import ConventDB.Metadata.Codec
import ConventDB.WSID

path :: String -> Path
path s = root </> either error id (fileName s)
-- Preserve the backend category, operation and diagnostic while adding the
-- metadata operation, known path and, when applicable, the byte offset.
withContext :: String -> Path -> Maybe Word64 -> IO a -> IO a
withContext operation p offset action = action `catch` enrich
  where
    enrich e = throwIO e { fsPath = Just (fromMaybe p (fsPath e))
                         , fsDiagnostic = fsDiagnostic e ++ "; metadata " ++ operation
                             ++ maybe "" (\n -> " at offset " ++ show n) offset }

bootstrapPath, reclamationPath :: Path
bootstrapPath = path "bootstrap.dat"
reclamationPath = path "reclamation.dat"

readBootstrap :: FS f -> IO DatabaseIdentity
readBootstrap fs = withContext "read bootstrap" bootstrapPath Nothing $ withFile fs bootstrapPath ReadOnly $ \h -> do
  n <- getFileSize fs h
  unless (n == Size 32) (throwIO InvalidBootstrap)
  b <- withContext "read bootstrap bytes" bootstrapPath (Just 0) $ readExactlyAt fs h (Offset 0) 32
  either throwIO pure (decodeBootstrap b)

-- Collision handling applies only to CreateNew acquisition. The bracket owns
-- every successfully acquired handle, including during asynchronous cancellation.
withFresh :: FS f -> String -> (Path -> f -> IO a) -> IO a
withFresh fs prefix action = mask $ \restore -> go restore (0 :: Integer)
  where
    go restore n = do
      let p = path (prefix ++ show n)
      result <- withContext "create temporary file" p Nothing $ (Right <$> openFile fs p CreateNew) `catch` collision
      case result of
        Left () -> go restore (n + 1)
        Right h -> withContext "temporary file" p Nothing $ bracket (pure h) (closeFile fs) (\h' -> restore (action p h'))
    collision e | fsError e == AlreadyExists = pure (Left ())
                | otherwise = throwIO e

installBootstrap :: FS f -> DatabaseIdentity -> IO ()
installBootstrap fs ident = do
  tmp <- withFresh fs "bootstrap.dat.tmp." $ \p h -> do
    withContext "write bootstrap" p (Just 0) $ writeAt fs h (Offset 0) (encodeBootstrap ident)
    withContext "sync bootstrap" p Nothing $ syncFile fs h
    pure p
  withContext "install bootstrap" bootstrapPath Nothing $ renameFile fs tmp bootstrapPath

createReclamation :: FS f -> IO ()
createReclamation fs = withContext "create reclamation" reclamationPath Nothing $ withFile fs reclamationPath CreateNew $ \h -> do
  writeAt fs h (Offset 0) (encodeHeader (WSID 0))
  syncFile fs h

inspectReclamation :: FS f -> IO Scan
inspectReclamation fs = withContext "inspect reclamation" reclamationPath Nothing $ withFile fs reclamationPath ReadOnly $ \h -> do
  Size n <- getFileSize fs h
  when (n < 20) (throwIO InvalidReclamationHeader)
  header <- withContext "read reclamation header" reclamationPath (Just 0) $ readExactlyAt fs h (Offset 0) 20
  c <- either throwIO pure (decodeHeader header)
  let loop !cur
        | next cur > n = throwIO (UnexpectedReclamationLength (next cur) n)
        | n - next cur < 12 = pure (Scan cur n)
        | otherwise = do
            b <- withContext "read reclamation entry" reclamationPath (Just (next cur)) $ readExactlyAt fs h (Offset (next cur)) 12
            case decodeEntry cur b of
              Nothing -> pure (Scan cur n)
              Just c' -> loop c'
  loop c

stabilize :: FS f -> Scan -> IO Cursor
stabilize fs scan = withContext "stabilize reclamation" reclamationPath (Just (next (accepted scan))) $ withFile fs reclamationPath ReadWrite $ \h -> do
  Size n <- getFileSize fs h
  unless (n == observed scan) (throwIO (UnexpectedReclamationLength (observed scan) n))
  when (next (accepted scan) > n) (throwIO (UnexpectedReclamationLength (next (accepted scan)) n))
  when (n > next (accepted scan)) (setFileSize fs h (Size (next (accepted scan))))
  syncFile fs h
  pure (accepted scan)

appendSynced :: FS f -> Path -> Cursor -> WSID -> IO Cursor
appendSynced fs p c target = do
  (bytes,c') <- either throwIO pure (prepareEntry c target)
  B.length bytes `seq` c' `seq` withContext "append reclamation" p (Just (next c)) (withFile fs p ReadWrite (\h -> do
    n <- getFileSize fs h
    unless (n == Size (next c)) (let Size actual = n in throwIO (UnexpectedReclamationLength (next c) actual))
    writeAt fs h (Offset (next c)) bytes
    syncFile fs h))
  pure c'

-- Caller must first establish global read durability and R >= target.
forceStartup :: FS f -> Cursor -> WSID -> IO Cursor
forceStartup fs c target
  | target < covered c = throwIO InvalidReclamationProgress
  | target == covered c = pure c
  | otherwise = appendSynced fs reclamationPath c target

compact :: FS f -> WSID -> IO Cursor
compact fs p = mask $ \restore -> do
  let bytes = encodeHeader p
  c <- either throwIO pure (decodeHeader bytes)
  tmp <- restore $ withFresh fs "reclamation.dat.tmp." $ \name h -> do
    withContext "write compaction header" name (Just 0) $ writeAt fs h (Offset 0) bytes
    withContext "sync compaction header" name Nothing $ syncFile fs h
    pure name
  restore $ withContext "replace reclamation" reclamationPath Nothing $ replaceFile fs tmp reclamationPath
  pure c
