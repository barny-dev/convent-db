{-# LANGUAGE OverloadedStrings #-}
module Main (main) where

import Control.Concurrent (forkIO, newEmptyMVar, putMVar, takeMVar, killThread)
import Control.Concurrent.STM
import Control.Exception hiding (handle)
import Control.Monad (unless, forM_)
import qualified Data.ByteString as B
import Data.Char (digitToInt)
import Data.IORef (newIORef, readIORef, writeIORef)
import Data.List (isInfixOf)
import qualified System.Directory as D
import qualified System.FilePath as F
import System.Posix.Process (getProcessID)
import System.Timeout (timeout)
import ConventDB.Service
import ConventDB.CRC32C
import ConventDB.FS
import ConventDB.FS.Linux
import ConventDB.FS.Simulated
import ConventDB.Metadata.Codec
import ConventDB.Metadata.Store
import ConventDB.Metadata.Runtime
import ConventDB.WSID

assertEq :: (Eq a, Show a) => String -> a -> a -> IO ()
assertEq label a b = unless (a == b) (error (label ++ ": expected " ++ show a ++ ", got " ++ show b))
hex :: String -> B.ByteString
hex [] = B.empty
hex (x:y:xs) = B.cons (fromIntegral (digitToInt x * 16 + digitToInt y)) (hex xs)
hex _ = error "odd hex"
right :: Show e => Either e a -> IO a
right = either (error . show) pure
expectFS :: FSError -> IO a -> IO ()
expectFS expected act = do
  result <- try (act >> pure ())
  case result of
    Left e -> assertEq "FS failure" expected (fsError e)
    Right () -> error "expected FS failure"
expectMeta :: MetadataError -> IO a -> IO ()
expectMeta expected act = do
  result <- try (act >> pure ())
  case result of
    Left e -> assertEq "metadata failure" expected e
    Right () -> error "expected metadata failure"
onlyWorker :: Service a -> IO Worker
onlyWorker service = case workers service of
  [worker] -> pure worker
  ws -> error ("expected exactly one worker, got " ++ show (length ws))

expectInterrupted :: String -> IO a -> IO ()
expectInterrupted label action = do
  result <- try (action >> pure ()) :: IO (Either SomeException ())
  case result of
    Left _ -> pure ()
    Right () -> error (label ++ ": expected failure")

name :: String -> Path
name s = root </> either error id (fileName s)

golden :: IO ()
golden = do
  assertEq "CRC32C" 0xe3069283 (crc32c "123456789")
  ident <- right (identity (B.pack [0..15]))
  assertEq "bootstrap" (hex "43564442524f4f5401000000000102030405060708090a0b0c0d0e0f65772cd9") (encodeBootstrap ident)
  assertEq "bootstrap decode" (Right ident) (decodeBootstrap (encodeBootstrap ident))
  assertEq "header zero" (hex "435644425245434c00000000000000006f8d27a4") (encodeHeader (WSID 0))
  assertEq "header forty" (hex "435644425245434c28000000000000002cec1ceb") (encodeHeader (WSID 40))
  c40 <- right (decodeHeader (encodeHeader (WSID 40)))
  (b47,c47) <- right (prepareEntry c40 (WSID 47))
  (b52,c52) <- right (prepareEntry c47 (WSID 52))
  (b65,_) <- right (prepareEntry c52 (WSID 65))
  assertEq "entry 47" (hex "2f00000000000000850a253a") b47
  assertEq "entry 52" (hex "340000000000000079840a5d") b52
  assertEq "entry 65" (hex "4100000000000000e506b71e") b65
  assertEq "entry decode" (Just c47) (decodeEntry c40 b47)
  assertEq "entry trailing bytes" Nothing (decodeEntry c40 (b47 <> "x"))
  assertEq "header 52" (hex "435644425245434c34000000000000002f634c0c") (encodeHeader (WSID 52))
  c52' <- right (decodeHeader (encodeHeader (WSID 52)))
  assertEq "replacement entry" (hex "4100000000000000d7d87bdc") (encodeEntry c52' (WSID 65))
  assertEq "trailing bootstrap" (Left InvalidBootstrap) (decodeBootstrap (encodeBootstrap ident <> "x"))
  assertEq "trailing header" (Left InvalidReclamationHeader) (decodeHeader (encodeHeader (WSID 0) <> "x"))
  assertEq "identity length" (Left InvalidBootstrap) (identity "x")
  assertEq "offset overflow" (Left OffsetOverflow) (prepareEntry (Cursor (WSID 40) 0 (maxBound - 11)) (WSID 41))
  assertEq "regression" (Left InvalidReclamationProgress) (prepareEntry c40 (WSID 40))
  assertEq "wraparound" (Left InvalidReclamationProgress) (prepareEntry (Cursor (WSID maxBound) 0 20) (WSID 0))

common :: FS f -> IO ()
common fs = do
  expectFS NotFound (readBootstrap fs)
  expectFS NotFound (inspectReclamation fs)
  createReclamation fs
  expectFS AlreadyExists (createReclamation fs)
  assertEq "initial bytes" (encodeHeader (WSID 0)) =<< readEntireFile fs reclamationPath
  ident <- right (identity (B.pack [0..15]))
  installBootstrap fs ident
  assertEq "identity" ident =<< readBootstrap fs
  expectFS AlreadyExists (installBootstrap fs ident)
  s <- inspectReclamation fs
  assertEq "initial coverage" (WSID 0) (covered (accepted s))
  c <- stabilize fs s
  c40 <- forceStartup fs c (WSID 40)
  let noPersistence = fs { openFile = \_ _ -> error "unexpected persistence open" }
  assertEq "equal startup" c40 =<< forceStartup noPersistence c40 (WSID 40)
  expectMeta InvalidReclamationProgress (forceStartup fs c40 (WSID 39))
  c47 <- forceStartup fs c40 (WSID 47)
  c52 <- forceStartup fs c47 (WSID 52)
  before <- readEntireFile fs reclamationPath
  let readOnlyFS = fs { openFile = \p mode -> if mode == ReadOnly then openFile fs p mode else error "inspection opened writable file"
                      , writeAt = \_ _ _ -> error "inspection wrote"
                      , setFileSize = \_ _ -> error "inspection truncated"
                      , syncFile = \_ -> error "inspection synced"
                      , renameFile = \_ _ -> error "inspection renamed"
                      , replaceFile = \_ _ -> error "inspection replaced"
                      , removeFile = \_ -> error "inspection removed"
                      , createDirectory = \_ -> error "inspection created directory"
                      , removeDirectory = \_ -> error "inspection removed directory" }
  s52 <- inspectReclamation readOnlyFS
  assertEq "inspection read only" before =<< readEntireFile fs reclamationPath
  assertEq "coverage 52" (WSID 52) (covered (accepted s52))
  c' <- compact fs (covered c52)
  assertEq "compaction offset" 20 (next c')
  c65 <- forceStartup fs c' (WSID 65)
  assertEq "post-compaction entry" (encodeHeader (WSID 52) <> hex "4100000000000000d7d87bdc") =<< readEntireFile fs reclamationPath
  assertEq "reopened coverage" (covered c65) . covered . accepted =<< inspectReclamation fs
  -- Simulate an interrupted append using a synchronized incomplete entry.
  withFile fs reclamationPath ReadWrite $ \h -> do
    writeAt fs h (Offset (next c65)) (B.take 5 (encodeEntry c65 (WSID 70)))
    syncFile fs h
  suffixScan <- inspectReclamation fs
  assertEq "partial suffix accepted prefix" (WSID 65, 32, 37)
    (covered (accepted suffixScan), next (accepted suffixScan), observed suffixScan)
  repaired <- stabilize fs suffixScan
  withFile fs reclamationPath ReadOnly $ \h -> assertEq "suffix repair size" (Size 32) =<< getFileSize fs h
  _ <- forceStartup fs repaired (WSID 70)
  reopened <- inspectReclamation fs
  assertEq "repaired reopen" (WSID 70, 44) (covered (accepted reopened), next (accepted reopened))

-- A second power loss must preserve a complete process-crash survivor only
-- when stabilization synchronized that clean prefix.
twoCrashes :: Bool -> IO ()
twoCrashes doStabilize = do
  (fs,control) <- newSimulatedFS
  withFile fs reclamationPath CreateNew $ \h -> do
    writeAt fs h (Offset 0) (encodeHeader (WSID 40))
    syncFile fs h
  s <- inspectReclamation fs
  c <- stabilize fs s
  injectFault control "writeAt" 1 (CrashAfter ProcessCrash)
  expectInterrupted "first process crash" (forceStartup fs c (WSID 52))
  restart control
  s52 <- inspectReclamation fs
  assertEq "surviving prefix" (WSID 52, 32, 32) (covered (accepted s52),next (accepted s52),observed s52)
  whenTrue doStabilize (stabilize fs s52 >> pure ())
  injectFault control "openFile" 1 (CrashBefore PowerLoss)
  expectInterrupted "second power loss" (inspectReclamation fs)
  restart control
  final <- inspectReclamation fs
  assertEq "second crash" (WSID (if doStabilize then 52 else 40)) (covered (accepted final))
  where whenTrue True action = action; whenTrue False _ = pure ()

runtime :: IO ()
runtime = do
  (fs,_) <- newSimulatedFS
  createReclamation fs
  c0 <- inspectReclamation fs >>= stabilize fs
  c40 <- forceStartup fs c0 (WSID 40)
  p <- newTVarIO (WSID 40)
  r <- newTVarIO (WSID 52)
  notifications <- newTVarIO ([] :: [WSID])
  let hooks = Hooks (readTVar r) (\w -> modifyTVar' notifications (++ [w]))
  c52 <- persistOnce fs hooks p c40
  assertEq "published" (WSID 52) =<< readTVarIO p
  assertEq "one notification" [WSID 52] =<< readTVarIO notifications
  let noPersistence = fs { openFile = \_ _ -> error "idle iteration opened file"
                         , writeAt = \_ _ _ -> error "idle iteration wrote"
                         , syncFile = \_ -> error "idle iteration synced" }
  cSame <- persistOnce noPersistence hooks p c52
  assertEq "idle" c52 cSame
  assertEq "idle does not notify" [WSID 52] =<< readTVarIO notifications
  atomically (writeTVar r (WSID 51))
  expectMeta InvalidReclamationProgress (persistOnce fs hooks p c52)

seed :: FS f -> Path -> B.ByteString -> IO ()
seed fs p bytes = withFile fs p CreateNew $ \h -> do
  writeAt fs h (Offset 0) bytes
  syncFile fs h

malformed :: IO ()
malformed = do
  forM_ [0..19] $ \n -> do
    (fs,_) <- newSimulatedFS
    seed fs reclamationPath (B.replicate n 0)
    expectMeta InvalidReclamationHeader (inspectReclamation fs)
  forM_ [0..11] $ \n -> do
    (fs,_) <- newSimulatedFS
    c40 <- right (decodeHeader (encodeHeader (WSID 40)))
    (b47,c47) <- right (prepareEntry c40 (WSID 47))
    (b52,c52) <- right (prepareEntry c47 (WSID 52))
    let bad = if n == 0 then B.replicate 12 0 else B.take n (encodeEntry c52 (WSID 65))
    seed fs reclamationPath (encodeHeader (WSID 40) <> b47 <> b52 <> bad)
    s <- inspectReclamation fs
    assertEq "suffix coverage" (WSID 52,44) (covered (accepted s),next (accepted s))
    c <- stabilize fs s
    assertEq "truncated suffix" 44 . B.length =<< readEntireFile fs reclamationPath
    _ <- forceStartup fs c (WSID 65)
    s65 <- inspectReclamation fs
    assertEq "repaired suffix" (WSID 65,56) (covered (accepted s65),next (accepted s65))
  forM_ [0,31,33] $ \n -> do
    (fs,_) <- newSimulatedFS
    seed fs (name "bootstrap.dat") (B.replicate n 0)
    expectMeta InvalidBootstrap (readBootstrap fs)
  (fs,_) <- newSimulatedFS
  seed fs (name "bootstrap.dat.tmp.0") (B.replicate 32 0)
  expectFS NotFound (readBootstrap fs)

appendCrashes :: IO ()
appendCrashes = forM_ [ProcessCrash, PowerLoss] $ \kind ->
  forM_ [("writeAt",False),("writeAt",True),("syncFile",False),("syncFile",True)] $ \(operation,after) -> do
    (fs,control) <- newSimulatedFS
    seed fs reclamationPath (encodeHeader (WSID 40))
    c <- inspectReclamation fs >>= stabilize fs
    p <- newTVarIO (WSID 40)
    r <- newTVarIO (WSID 52)
    signals <- newTVarIO (0 :: Int)
    let hooks = Hooks (readTVar r) (\_ -> modifyTVar' signals (+1))
    injectFault control operation 1 (if after then CrashAfter kind else CrashBefore kind)
    result <- try (persistOnce fs hooks p c) :: IO (Either SomeException Cursor)
    case result of Right _ -> error "expected crash"; Left _ -> pure ()
    assertEq "crash P unchanged" (WSID 40) =<< readTVarIO p
    assertEq "crash no notification" 0 =<< readTVarIO signals
    restart control
    recovered <- inspectReclamation fs
    let survived = (operation == "syncFile" && after) ||
                   (kind == ProcessCrash && (operation == "syncFile" || after))
    assertEq "crash recovered" (WSID (if survived then 52 else 40)) (covered (accepted recovered))

publicationRace :: IO ()
publicationRace = do
  (fs,_) <- newSimulatedFS
  seed fs reclamationPath (encodeHeader (WSID 40))
  c40 <- inspectReclamation fs >>= stabilize fs
  p <- newTVarIO (WSID 40)
  r <- newTVarIO (WSID 52)
  notices <- newTVarIO ([] :: [(WSID,WSID)])
  entered <- newEmptyMVar
  release <- newEmptyMVar
  done <- newEmptyMVar
  let originalSync = syncFile fs
      gated = fs { syncFile = \h -> putMVar entered () >> await "publication release" (takeMVar release) >> originalSync h }
      hooks = Hooks (readTVar r) (\w -> do value <- readTVar p; modifyTVar' notices (++ [(w,value)]))
  _ <- forkIO $ do
    result <- try (persistOnce gated hooks p c40) :: IO (Either SomeException Cursor)
    putMVar done result
  await "publication entered" (takeMVar entered)
  atomically (writeTVar r (WSID 65))
  assertEq "publication waits for sync" (WSID 40) =<< readTVarIO p
  assertEq "no notification before sync" [] =<< readTVarIO notices
  putMVar release ()
  c52 <- await "publication complete" (takeMVar done) >>= either throwIO pure
  assertEq "captured publication" (WSID 52) =<< readTVarIO p
  assertEq "callback observes commit" [(WSID 52,WSID 52)] =<< readTVarIO notices
  c65 <- persistOnce fs hooks p c52
  assertEq "next iteration" (WSID 65) (covered c65)
  assertEq "two callbacks" [(WSID 52,WSID 52),(WSID 65,WSID 65)] =<< readTVarIO notices

compactionCrashes :: IO ()
compactionCrashes = forM_ [ProcessCrash, PowerLoss] $ \kind ->
  forM_ ["openFile", "writeAt", "syncFile", "closeFile", "replaceFile"] $ \operation ->
    forM_ [False, True] $ \after -> do
      (fs,control) <- newSimulatedFS
      c40 <- right (decodeHeader (encodeHeader (WSID 40)))
      (b47,c47) <- right (prepareEntry c40 (WSID 47))
      (b52,_) <- right (prepareEntry c47 (WSID 52))
      seed fs reclamationPath (encodeHeader (WSID 40) <> b47 <> b52)
      injectFault control operation 1 (if after then CrashAfter kind else CrashBefore kind)
      result <- try (compact fs (WSID 52)) :: IO (Either SomeException Cursor)
      case result of Right _ -> error "expected compaction crash"; Left _ -> pure ()
      restart control
      scan <- inspectReclamation fs
      assertEq "compaction crash coverage" (WSID 52) (covered (accepted scan))
      let installed = operation == "replaceFile" && after
      assertEq "compaction representation" (if installed then 20 else 44) (next (accepted scan))
      c <- stabilize fs scan
      _ <- forceStartup fs c (WSID 65)
      bytes <- readEntireFile fs reclamationPath
      let suffix = if installed then hex "4100000000000000d7d87bdc" else hex "4100000000000000e506b71e"
      assertEq "compaction successor chain" suffix (B.drop (B.length bytes - 12) bytes)

await :: String -> IO a -> IO a
await label action = do
  result <- timeout 5000000 action
  maybe (error ("timed out: " ++ label)) pure result

workerTests :: IO ()
workerTests = do
  (fs,_) <- newSimulatedFS
  seed fs reclamationPath (encodeHeader (WSID 40))
  c <- inspectReclamation fs >>= stabilize fs
  r <- newTVarIO (WSID 52)
  stopping <- newTVarIO False
  signals <- newTVarIO (0 :: Int)
  let hooks = Hooks (readTVar r) (\_ -> modifyTVar' signals (+1))
  expectMeta InvalidConfiguration (newMetadata fs (Config 0 1) hooks (readTVar stopping) c)
  expectMeta InvalidConfiguration (newMetadata fs (Config 1 0) hooks (readTVar stopping) c)
  service <- newMetadata fs (Config 10000 4096) hooks (readTVar stopping) c
  assertEq "construction does not run" (WSID 40) =<< atomically (readPersisted (handle service))
  done <- newEmptyMVar
  worker <- onlyWorker service
  _ <- forkIO $ do
    result <- try (runWorker worker) :: IO (Either SomeException ())
    putMVar done result
  await "timer publication" $ atomically $ readTVar signals >>= check . (==1)
  assertEq "timer persisted" (WSID 52) =<< atomically (readPersisted (handle service))
  atomically (writeTVar stopping True)
  result <- await "worker stop" (takeMVar done)
  either throwIO pure result
  expectMeta WorkerAlreadyRun (runWorker worker)

cancellation :: IO ()
cancellation = do
  (fs,_) <- newSimulatedFS
  seed fs reclamationPath (encodeHeader (WSID 40))
  c <- inspectReclamation fs >>= stabilize fs
  p <- newTVarIO (WSID 40)
  r <- newTVarIO (WSID 52)
  entered <- newEmptyMVar
  gate <- newEmptyMVar
  done <- newEmptyMVar
  let gated = fs { syncFile = \_ -> putMVar entered () >> takeMVar gate }
      hooks = Hooks (readTVar r) (\_ -> pure ())
  tid <- forkIO $ do
    result <- try (persistOnce gated hooks p c) :: IO (Either SomeException Cursor)
    putMVar done result
  await "sync entered" (takeMVar entered)
  killThread tid
  result <- await "cancellation" (takeMVar done)
  case result of Right _ -> error "cancelled persistence returned"; Left _ -> pure ()
  assertEq "cancelled P" (WSID 40) =<< readTVarIO p

failures :: IO ()
failures = do
  forM_ [("writeAt",StorageExhausted),("syncFile",OtherIOError),("closeFile",OtherIOError)] $ \(operation,category) -> do
    (fs,control) <- newSimulatedFS
    seed fs reclamationPath (encodeHeader (WSID 40))
    c <- inspectReclamation fs >>= stabilize fs
    p <- newTVarIO (WSID 40)
    r <- newTVarIO (WSID 52)
    count <- newTVarIO (0 :: Int)
    let hooks = Hooks (readTVar r) (\_ -> modifyTVar' count (+1))
    injectFault control operation 1 (Fail category)
    expectFS category (persistOnce fs hooks p c)
    assertEq "failure does not publish" (WSID 40) =<< readTVarIO p
    assertEq "failure does not notify" 0 =<< readTVarIO count
  (fs,control) <- newSimulatedFS
  seed fs reclamationPath (encodeHeader (WSID 40))
  scan <- inspectReclamation fs
  withFile fs reclamationPath ReadWrite $ \h -> writeAt fs h (Offset 20) "x"
  expectMeta (UnexpectedReclamationLength 20 21) (stabilize fs scan)
  expectMeta (UnexpectedReclamationLength 20 21) (forceStartup fs (accepted scan) (WSID 52))
  injectFault control "syncFile" 1 (Fail OtherIOError)
  scan' <- inspectReclamation fs
  expectFS OtherIOError (stabilize fs scan')

idleCompaction :: IO ()
idleCompaction = do
  (fs,_) <- newSimulatedFS
  c40 <- right (decodeHeader (encodeHeader (WSID 40)))
  (b47,c47) <- right (prepareEntry c40 (WSID 47))
  (b52,c52) <- right (prepareEntry c47 (WSID 52))
  seed fs reclamationPath (encodeHeader (WSID 40) <> b47 <> b52)
  p <- newTVarIO (WSID 52)
  r <- newTVarIO (WSID 65)
  count <- newTVarIO (0 :: Int)
  let _hooks = Hooks (readTVar r) (\_ -> modifyTVar' count (+1))
  c <- compactIfDue fs (Config 1000 2) p c52
  assertEq "compaction retains published P" (WSID 52,20) (covered c,next c)
  assertEq "compaction does not notify" 0 =<< readTVarIO count
  assertEq "new header" (encodeHeader (WSID 52)) =<< readEntireFile fs reclamationPath

stopDuringAppend :: IO ()
stopDuringAppend = do
  (fs,_) <- newSimulatedFS
  seed fs reclamationPath (encodeHeader (WSID 40))
  c <- inspectReclamation fs >>= stabilize fs
  r <- newTVarIO (WSID 52)
  stopping <- newTVarIO False
  count <- newTVarIO (0 :: Int)
  entered <- newEmptyMVar
  release <- newEmptyMVar
  done <- newEmptyMVar
  let originalSync = syncFile fs
      gated = fs { syncFile = \h -> putMVar entered () >> takeMVar release >> originalSync h }
      hooks = Hooks (readTVar r) (\_ -> modifyTVar' count (+1))
  service <- newMetadata gated (Config 10000 1) hooks (readTVar stopping) c
  worker <- onlyWorker service
  _ <- forkIO $ do
    result <- try (runWorker worker) :: IO (Either SomeException ())
    putMVar done result
  await "append entered" (takeMVar entered)
  atomically (writeTVar stopping True)
  putMVar release ()
  result <- await "worker final publication" (takeMVar done)
  either throwIO pure result
  assertEq "stop allows publication" (WSID 52) =<< atomically (readPersisted (handle service))
  assertEq "stop allows one notification" 1 =<< readTVarIO count
  scan <- inspectReclamation fs
  assertEq "stop skips compaction" 32 (next (accepted scan))

replacementFailure :: IO ()
replacementFailure = do
  (fs,control) <- newSimulatedFS
  seed fs reclamationPath (encodeHeader (WSID 40))
  c40 <- inspectReclamation fs >>= stabilize fs
  p <- newTVarIO (WSID 40)
  r <- newTVarIO (WSID 52)
  notices <- newTVarIO (0 :: Int)
  let hooks = Hooks (readTVar r) (\_ -> modifyTVar' notices (+1))
  c52 <- persistOnce fs hooks p c40
  injectFault control "replaceFile" 1 (Fail OtherIOError)
  expectFS OtherIOError (compactIfDue fs (Config 1 1) p c52)
  assertEq "failed compaction retains P" (WSID 52) =<< readTVarIO p
  assertEq "failed compaction does not notify" 1 =<< readTVarIO notices

ioFailures :: IO ()
ioFailures = do
  (fs,control) <- newSimulatedFS
  c40 <- right (decodeHeader (encodeHeader (WSID 40)))
  (b47,_) <- right (prepareEntry c40 (WSID 47))
  seed fs reclamationPath (encodeHeader (WSID 40) <> b47)
  injectFault control "readAt" 2 (Fail OtherIOError)
  expectFS OtherIOError (inspectReclamation fs)
  let originalRead = readAt fs
      short = fs { readAt = \h offset n -> do
        bytes <- originalRead h offset n
        pure (if offset == Offset 20 then B.take 3 bytes else bytes) }
  expectFS UnexpectedEOF (inspectReclamation short)

invalidHeaders :: IO ()
invalidHeaders = do
  forM_ [B.replicate 20 0, B.take 19 (encodeHeader (WSID 40)) <> "x"] $ \bytes -> do
    (fs,_) <- newSimulatedFS
    seed fs reclamationPath (bytes <> B.replicate 24 0)
    expectMeta InvalidReclamationHeader (inspectReclamation fs)
  ident <- right (identity (B.pack [0..15]))
  let good = encodeBootstrap ident
      versionPrefix = B.take 8 good <> B.pack [2,0,0,0] <> B.take 16 (B.drop 12 good)
      checksum = crc32c versionPrefix
      le32 n = B.pack [fromIntegral n,fromIntegral (n `div` 256),fromIntegral (n `div` 65536),fromIntegral (n `div` 16777216)]
      versioned = versionPrefix <> le32 checksum
  assertEq "unsupported version" (Left (UnsupportedDatabaseVersion 2)) (decodeBootstrap versioned)
  assertEq "bad bootstrap CRC" (Left InvalidBootstrap) (decodeBootstrap (B.take 31 good <> B.singleton 0))
  let badMagicPrefix = "X" <> B.take 27 (B.drop 1 good)
  assertEq "wrong bootstrap magic" (Left InvalidBootstrap)
    (decodeBootstrap (badMagicPrefix <> le32 (crc32c badMagicPrefix)))

collision :: IO ()
collision = do
  (fs,_) <- newSimulatedFS
  seed fs (name "bootstrap.dat.tmp.0") "leftover"
  ident <- right (identity (B.pack [0..15]))
  installBootstrap fs ident
  assertEq "temporary collision ignored" ident =<< readBootstrap fs
  seed fs reclamationPath (encodeHeader (WSID 40))
  seed fs (name "reclamation.dat.tmp.0") "leftover"
  c <- compact fs (WSID 40)
  assertEq "compaction collision" (WSID 40,20) (covered c,next c)

publicationBound :: IO ()
publicationBound = do
  (fs,_) <- newSimulatedFS
  seed fs reclamationPath (encodeHeader (WSID 40))
  c <- inspectReclamation fs >>= stabilize fs
  p <- newTVarIO (WSID 40)
  r <- newTVarIO (WSID 52)
  notices <- newTVarIO (0 :: Int)
  entered <- newEmptyMVar
  release <- newEmptyMVar
  done <- newEmptyMVar
  let original = syncFile fs
      gated = fs { syncFile = \h -> putMVar entered () >> await "bound release" (takeMVar release) >> original h }
      hooks = Hooks (readTVar r) (\_ -> modifyTVar' notices (+1))
  _ <- forkIO $ do
    result <- try (persistOnce gated hooks p c) :: IO (Either MetadataError Cursor)
    putMVar done result
  await "bound sync" (takeMVar entered)
  atomically (writeTVar r (WSID 51))
  putMVar release ()
  result <- await "bound failure" (takeMVar done)
  assertEq "bound regression rejected" (Left InvalidReclamationProgress) result
  assertEq "bound failure retains P" (WSID 40) =<< readTVarIO p
  assertEq "bound failure no callback" 0 =<< readTVarIO notices
  atomically (writeTVar p (WSID 39))
  expectMeta InvalidReclamationProgress (persistOnce fs hooks p c)

invalidProgression :: IO ()
invalidProgression = forM_ [WSID 52, WSID 51] $ \badTarget -> do
  (fs,_) <- newSimulatedFS
  c40 <- right (decodeHeader (encodeHeader (WSID 40)))
  (b47,c47) <- right (prepareEntry c40 (WSID 47))
  (b52,c52) <- right (prepareEntry c47 (WSID 52))
  let bad = encodeEntry c52 badTarget
  seed fs reclamationPath (encodeHeader (WSID 40) <> b47 <> b52 <> bad <> encodeEntry c52 (WSID 65))
  scan <- inspectReclamation fs
  assertEq "stop at invalid progression" (WSID 52,44) (covered (accepted scan),next (accepted scan))
  c <- stabilize fs scan
  _ <- forceStartup fs c (WSID 65)
  scan' <- inspectReclamation fs
  assertEq "repaired progression" (WSID 65,56) (covered (accepted scan'),next (accepted scan'))

bootstrapCrashes :: IO ()
bootstrapCrashes = forM_ [ProcessCrash, PowerLoss] $ \kind ->
  forM_ [("writeAt",True),("syncFile",True),("renameFile",False)] $ \(operation,after) -> do
    (fs,control) <- newSimulatedFS
    ident <- right (identity (B.pack [0..15]))
    injectFault control operation 1 (if after then CrashAfter kind else CrashBefore kind)
    result <- try (installBootstrap fs ident) :: IO (Either SomeException ())
    case result of Right () -> error "expected bootstrap crash"; Left _ -> pure ()
    restart control
    expectFS NotFound (readBootstrap fs)
    installBootstrap fs ident
    expectFS AlreadyExists (installBootstrap fs ident)
    assertEq "bootstrap remains original" ident =<< readBootstrap fs

bootstrapInstalledCrash :: IO ()
bootstrapInstalledCrash = forM_ [ProcessCrash, PowerLoss] $ \kind -> do
  (fs,control) <- newSimulatedFS
  ident <- right (identity (B.pack [0..15]))
  injectFault control "renameFile" 1 (CrashAfter kind)
  result <- try (installBootstrap fs ident) :: IO (Either SomeException ())
  case result of Right () -> error "expected lost installation acknowledgment"; Left _ -> pure ()
  restart control
  assertEq "installed bootstrap survives" ident =<< readBootstrap fs
  other <- right (identity (B.replicate 16 255))
  expectFS AlreadyExists (installBootstrap fs other)
  assertEq "installed bootstrap not overwritten" ident =<< readBootstrap fs

startupFailures :: IO ()
startupFailures = forM_ [("writeAt",StorageExhausted),("syncFile",OtherIOError),("closeFile",OtherIOError)] $ \(operation,category) -> do
  (fs,control) <- newSimulatedFS
  seed fs reclamationPath (encodeHeader (WSID 40))
  c <- inspectReclamation fs >>= stabilize fs
  injectFault control operation 1 (Fail category)
  expectFS category (forceStartup fs c (WSID 52))

stopDuringCompaction :: IO ()
stopDuringCompaction = do
  (fs,_) <- newSimulatedFS
  c40 <- right (decodeHeader (encodeHeader (WSID 40)))
  (b47,c47) <- right (prepareEntry c40 (WSID 47))
  (b52,c52) <- right (prepareEntry c47 (WSID 52))
  seed fs reclamationPath (encodeHeader (WSID 40) <> b47 <> b52)
  r <- newTVarIO (WSID 52)
  stop <- newTVarIO False
  entered <- newEmptyMVar
  release <- newEmptyMVar
  done <- newEmptyMVar
  let originalReplace = replaceFile fs
      gated = fs { replaceFile = \a b -> putMVar entered () >> takeMVar release >> originalReplace a b }
      hooks = Hooks (readTVar r) (\_ -> pure ())
  service <- newMetadata gated (Config 10000 2) hooks (readTVar stop) c52
  worker <- onlyWorker service
  _ <- forkIO $ do
    result <- try (runWorker worker) :: IO (Either SomeException ())
    putMVar done result
  await "compaction started" (takeMVar entered)
  atomically (writeTVar stop True)
  putMVar release ()
  result <- await "compaction finishes" (takeMVar done)
  either throwIO pure result
  scan <- inspectReclamation fs
  assertEq "stop allows compaction" (WSID 52,20) (covered (accepted scan),next (accepted scan))

workerFailure :: IO ()
workerFailure = do
  (fs,control) <- newSimulatedFS
  seed fs reclamationPath (encodeHeader (WSID 40))
  c <- inspectReclamation fs >>= stabilize fs
  r <- newTVarIO (WSID 52)
  done <- newEmptyMVar
  service <- newMetadata fs (Config 10000 1) (Hooks (readTVar r) (\_ -> pure ())) (pure False) c
  injectFault control "writeAt" 1 (Fail StorageExhausted)
  worker <- onlyWorker service
  _ <- forkIO $ do
    result <- try (runWorker worker) :: IO (Either FSException ())
    putMVar done result
  result <- await "worker failure" (takeMVar done)
  case result of
    Left e -> assertEq "worker FS failure" StorageExhausted (fsError e)
    Right () -> error "worker unexpectedly returned"
  assertEq "worker failure leaves P" (WSID 40) =<< atomically (readPersisted (handle service))

cancelWorker :: IO ()
cancelWorker = do
  (fs,_) <- newSimulatedFS
  seed fs reclamationPath (encodeHeader (WSID 40))
  c <- inspectReclamation fs >>= stabilize fs
  r <- newTVarIO (WSID 52)
  gate <- newEmptyMVar
  entered <- newEmptyMVar
  done <- newEmptyMVar
  let gated = fs { syncFile = \_ -> putMVar entered () >> takeMVar gate }
  service <- newMetadata gated (Config 10000 2) (Hooks (readTVar r) (\_ -> pure ())) (pure False) c
  worker <- onlyWorker service
  tid <- forkIO $ do
    result <- try (runWorker worker) :: IO (Either SomeException ())
    putMVar done result
  await "worker sync" (takeMVar entered)
  killThread tid
  result <- await "worker cancellation" (takeMVar done)
  case result of Right () -> error "cancelled worker returned"; Left _ -> pure ()
  assertEq "cancelled worker P" (WSID 40) =<< atomically (readPersisted (handle service))
  expectMeta WorkerAlreadyRun (runWorker worker)

workerReplacementFailure :: IO ()
workerReplacementFailure = do
  (fs,control) <- newSimulatedFS
  seed fs reclamationPath (encodeHeader (WSID 40))
  c <- inspectReclamation fs >>= stabilize fs
  r <- newTVarIO (WSID 52)
  count <- newTVarIO (0 :: Int)
  done <- newEmptyMVar
  service <- newMetadata fs (Config 10000 1) (Hooks (readTVar r) (\_ -> modifyTVar' count (+1))) (pure False) c
  injectFault control "replaceFile" 1 (Fail OtherIOError)
  worker <- onlyWorker service
  _ <- forkIO $ do
    result <- try (runWorker worker) :: IO (Either FSException ())
    putMVar done result
  result <- await "replacement failure" (takeMVar done)
  case result of
    Left e -> assertEq "replacement failure category" OtherIOError (fsError e)
    Right () -> error "writer continued after replacement failure"
  assertEq "published before compaction failure" (WSID 52) =<< atomically (readPersisted (handle service))
  assertEq "only one publication" 1 =<< readTVarIO count
  expectMeta WorkerAlreadyRun (runWorker worker)

maskingRegression :: IO ()
maskingRegression = do
  (fs,_) <- newSimulatedFS
  seed fs reclamationPath (encodeHeader (WSID 40))
  cursor <- inspectReclamation fs >>= stabilize fs
  reclaimed <- newTVarIO (WSID 52)
  stopped <- newTVarIO False
  states <- newTVarIO ([] :: [(String, MaskingState)])
  current <- newIORef ""
  done <- newEmptyMVar
  let record label = do
        state <- getMaskingState
        atomically $ modifyTVar' states (++ [(label,state)])
      wrapped = fs
        { writeAt = \h offset bytes -> do
            let kind = if B.length bytes == 12 then "entry" else "temporary"
            writeIORef current kind
            record (kind ++ " write")
            writeAt fs h offset bytes
        , syncFile = \h -> do
            kind <- readIORef current
            record (kind ++ " sync")
            syncFile fs h
        , replaceFile = \a b -> do
            record "replacement"
            replaceFile fs a b
            atomically (writeTVar stopped True)
        }
      hooks = Hooks (readTVar reclaimed) (\_ -> pure ())
  service <- newMetadata wrapped (Config 10000 1) hooks (readTVar stopped) cursor
  worker <- onlyWorker service
  _ <- forkIO $ do
    outcome <- try (runWorker worker) :: IO (Either SomeException ())
    putMVar done outcome
  outcome <- await "masking worker" (takeMVar done)
  either throwIO pure outcome
  assertEq "filesystem work masking states"
    [("entry write",Unmasked), ("entry sync",Unmasked),
     ("temporary write",Unmasked), ("temporary sync",Unmasked),
     ("replacement",Unmasked)] =<< readTVarIO states

diagnosticTests :: IO ()
diagnosticTests = do
  (fs,control) <- newSimulatedFS
  c40 <- right (decodeHeader (encodeHeader (WSID 40)))
  (b47,_) <- right (prepareEntry c40 (WSID 47))
  seed fs reclamationPath (encodeHeader (WSID 40) <> b47)
  let originalRead = readAt fs
      short = fs { readAt = \h off count -> do
        bytes <- originalRead h off count
        pure (if off == Offset 20 then B.take 3 bytes else bytes) }
  readResult <- try (inspectReclamation short) :: IO (Either FSException Scan)
  case readResult of
    Right _ -> error "expected short read"
    Left e -> do
      assertEq "short read category" UnexpectedEOF (fsError e)
      assertEq "short read operation" "readExactlyAt" (fsOperation e)
      assertEq "short read path" (Just reclamationPath) (fsPath e)
      unless ("offset 20" `isInfixOf` fsDiagnostic e && "read reclamation entry" `isInfixOf` fsDiagnostic e)
        (error ("missing short read context: " ++ show e))
  cursor <- inspectReclamation fs >>= stabilize fs
  injectFault control "writeAt" 1 (Fail StorageExhausted)
  appendResult <- try (forceStartup fs cursor (WSID 52)) :: IO (Either FSException Cursor)
  case appendResult of
    Right _ -> error "expected append failure"
    Left e -> do
      assertEq "append category" StorageExhausted (fsError e)
      assertEq "append operation" "writeAt" (fsOperation e)
      assertEq "append path" (Just reclamationPath) (fsPath e)
      unless ("append reclamation" `isInfixOf` fsDiagnostic e && "offset 32" `isInfixOf` fsDiagnostic e && "injected fault" `isInfixOf` fsDiagnostic e)
        (error ("missing append context: " ++ show e))
  withFile fs reclamationPath ReadWrite $ \h -> writeAt fs h (Offset 32) "x"
  lengthResult <- try (forceStartup fs cursor (WSID 52)) :: IO (Either MetadataError Cursor)
  assertEq "length diagnostics" (Left (UnexpectedReclamationLength 32 33)) lengthResult

main :: IO ()
main = do
  assertEq "stop takes priority" True =<< atomically (waitForTickOrStop (pure True) (pure True))
  golden
  (fs,_) <- newSimulatedFS
  common fs
  pid <- getProcessID
  temp <- D.getTemporaryDirectory
  let dir = temp F.</> ("conventdb-metadata-" ++ show pid)
  bracket_ (D.createDirectory dir) (D.removePathForcibly dir) $ newLinuxFS dir >>= common
  forM_ [False, True] twoCrashes
  runtime
  malformed
  appendCrashes
  publicationRace
  compactionCrashes
  workerTests
  cancellation
  failures
  idleCompaction
  stopDuringAppend
  replacementFailure
  ioFailures
  invalidHeaders
  collision
  publicationBound
  invalidProgression
  bootstrapCrashes
  bootstrapInstalledCrash
  startupFailures
  stopDuringCompaction
  workerFailure
  cancelWorker
  workerReplacementFailure
  maskingRegression
  diagnosticTests
  putStrLn "metadata tests passed"
