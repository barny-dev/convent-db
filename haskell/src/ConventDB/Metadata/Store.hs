{-# LANGUAGE BangPatterns #-}
module ConventDB.Metadata.Store
  ( readBootstrap, installBootstrap, createReclamation, inspectReclamation
  , stabilize, forceStartup, appendSynced, compact, reclamationPath ) where

import Control.Exception (bracket, catch, mask, throwIO)
import Control.Monad (unless, when)
import qualified Data.ByteString as B
import ConventDB.FS
import ConventDB.Metadata.Codec
import ConventDB.WSID

path :: String -> Path
path s = root </> either error id (fileName s)
bootstrapPath, reclamationPath :: Path
bootstrapPath = path "bootstrap.dat"
reclamationPath = path "reclamation.dat"

readBootstrap :: FS f -> IO DatabaseIdentity
readBootstrap fs = withFile fs bootstrapPath ReadOnly $ \h -> do
  n <- getFileSize fs h
  unless (n == Size 32) (throwIO InvalidBootstrap)
  b <- readExactlyAt fs h (Offset 0) 32
  either throwIO pure (decodeBootstrap b)

-- Collision handling applies only to CreateNew acquisition. The bracket owns
-- every successfully acquired handle, including during asynchronous cancellation.
withFresh :: FS f -> String -> (Path -> f -> IO a) -> IO a
withFresh fs prefix action = mask $ \restore -> go restore (0 :: Integer)
  where
    go restore n = do
      let p = path (prefix ++ show n)
      result <- (Right <$> openFile fs p CreateNew) `catch` collision
      case result of
        Left () -> go restore (n + 1)
        Right h -> bracket (pure h) (closeFile fs) (\h' -> restore (action p h'))
    collision e | fsError e == AlreadyExists = pure (Left ())
                | otherwise = throwIO e

installBootstrap :: FS f -> DatabaseIdentity -> IO ()
installBootstrap fs ident = do
  tmp <- withFresh fs "bootstrap.dat.tmp." $ \p h -> do
    writeAt fs h (Offset 0) (encodeBootstrap ident)
    syncFile fs h
    pure p
  renameFile fs tmp bootstrapPath

createReclamation :: FS f -> IO ()
createReclamation fs = withFile fs reclamationPath CreateNew $ \h -> do
  writeAt fs h (Offset 0) (encodeHeader (WSID 0))
  syncFile fs h

inspectReclamation :: FS f -> IO Scan
inspectReclamation fs = withFile fs reclamationPath ReadOnly $ \h -> do
  Size n <- getFileSize fs h
  when (n < 20) (throwIO InvalidReclamationHeader)
  header <- readExactlyAt fs h (Offset 0) 20
  c <- either throwIO pure (decodeHeader header)
  let loop !cur
        | next cur > n = throwIO UnexpectedReclamationLength
        | n - next cur < 12 = pure (Scan cur n)
        | otherwise = do
            b <- readExactlyAt fs h (Offset (next cur)) 12
            case decodeEntry cur b of
              Nothing -> pure (Scan cur n)
              Just c' -> loop c'
  loop c

stabilize :: FS f -> Scan -> IO Cursor
stabilize fs scan = withFile fs reclamationPath ReadWrite $ \h -> do
  Size n <- getFileSize fs h
  unless (n == observed scan && next (accepted scan) <= n) (throwIO UnexpectedReclamationLength)
  when (n > next (accepted scan)) (setFileSize fs h (Size (next (accepted scan))))
  syncFile fs h
  pure (accepted scan)

appendSynced :: FS f -> Path -> Cursor -> WSID -> IO Cursor
appendSynced fs p c target = do
  (bytes,c') <- either throwIO pure (prepareEntry c target)
  B.length bytes `seq` c' `seq` withFile fs p ReadWrite (\h -> do
    n <- getFileSize fs h
    unless (n == Size (next c)) (throwIO UnexpectedReclamationLength)
    writeAt fs h (Offset (next c)) bytes
    syncFile fs h)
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
  tmp <- withFresh fs "reclamation.dat.tmp." $ \name h -> do
    writeAt fs h (Offset 0) bytes
    syncFile fs h
    pure name
  restore (replaceFile fs tmp reclamationPath)
  pure c
