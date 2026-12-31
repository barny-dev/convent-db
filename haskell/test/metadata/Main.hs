{-# LANGUAGE OverloadedStrings #-}

module Main (main) where

import Control.Concurrent (forkIO, killThread, newEmptyMVar, putMVar, takeMVar)
import Control.Concurrent.STM qualified as STM
import Control.Exception
    ( MaskingState (Unmasked)
    , SomeException
    , bracket_
    , getMaskingState
    , throwIO
    , try
    )
import Control.Monad (forM_, unless)
import ConventDB.CRC32C qualified as CRC32C
import ConventDB.FS
    ( FS
    , FSError (AlreadyExists, NotFound, OtherIOError, StorageExhausted, UnexpectedEOF)
    , FSException
    , Offset (Offset)
    , OpenMode (CreateNew, ReadOnly, ReadWrite)
    , Path
    , Size (Size)
    )
import ConventDB.FS qualified as FS
import ConventDB.FS.Linux qualified as Linux
import ConventDB.FS.Simulated
    ( CrashKind (PowerLoss, ProcessCrash)
    , Fault (CrashAfter, CrashBefore, Fail)
    )
import ConventDB.FS.Simulated qualified as Simulated
import ConventDB.Metadata.Codec
    ( Cursor (Cursor)
    , MetadataError
        ( InvalidBootstrap
        , InvalidConfiguration
        , InvalidReclamationHeader
        , InvalidReclamationProgress
        , OffsetOverflow
        , UnexpectedReclamationLength
        , UnsupportedDatabaseVersion
        , WorkerAlreadyRun
        )
    , Scan
    )
import ConventDB.Metadata.Codec qualified as Codec
import ConventDB.Metadata.Runtime (Config (Config), Hooks (Hooks))
import ConventDB.Metadata.Runtime qualified as Runtime
import ConventDB.Metadata.Store qualified as Store
import ConventDB.Service (Service, Worker)
import ConventDB.Service qualified as Service
import ConventDB.WSID (WSID (WSID))
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Char (digitToInt)
import Data.IORef qualified as IORef
import Data.List (isInfixOf)
import System.Directory qualified as Directory
import System.FilePath qualified as FilePath
import System.Posix.Process (getProcessID)
import System.Timeout (timeout)

assertEq :: (Eq a, Show a) => String -> a -> a -> IO ()
assertEq label a b = unless (a == b) (error (label ++ ": expected " ++ show a ++ ", got " ++ show b))
hex :: String -> ByteString
hex [] = ByteString.empty
hex (x : y : xs) = ByteString.cons (fromIntegral (digitToInt x * 16 + digitToInt y)) (hex xs)
hex _ = error "odd hex"
right :: (Show e) => Either e a -> IO a
right = either (error . show) pure
expectFS :: FSError -> IO a -> IO ()
expectFS expected act = do
    result <- try (act >> pure ())
    case result of
        Left e -> assertEq "FS failure" expected (FS.fsError e)
        Right () -> error "expected FS failure"
expectMeta :: MetadataError -> IO a -> IO ()
expectMeta expected act = do
    result <- try (act >> pure ())
    case result of
        Left e -> assertEq "metadata failure" expected e
        Right () -> error "expected metadata failure"
onlyWorker :: Service a -> IO Worker
onlyWorker service = case Service.workers service of
    [worker] -> pure worker
    ws -> error ("expected exactly one worker, got " ++ show (length ws))

expectInterrupted :: String -> IO a -> IO ()
expectInterrupted label action = do
    result <- try (action >> pure ()) :: IO (Either SomeException ())
    case result of
        Left _ -> pure ()
        Right () -> error (label ++ ": expected failure")

name :: String -> Path
name s = FS.root FS.</> either error id (FS.fileName s)

golden :: IO ()
golden = do
    assertEq "CRC32C" 0xe3069283 (CRC32C.crc32c "123456789")
    ident <- right (Codec.identity (ByteString.pack [0 .. 15]))
    assertEq "bootstrap" (hex "43564442524f4f5401000000000102030405060708090a0b0c0d0e0f65772cd9") (Codec.encodeBootstrap ident)
    assertEq "bootstrap decode" (Right ident) (Codec.decodeBootstrap (Codec.encodeBootstrap ident))
    assertEq "header zero" (hex "435644425245434c00000000000000006f8d27a4") (Codec.encodeHeader (WSID 0))
    assertEq "header forty" (hex "435644425245434c28000000000000002cec1ceb") (Codec.encodeHeader (WSID 40))
    c40 <- right (Codec.decodeHeader (Codec.encodeHeader (WSID 40)))
    (b47, c47) <- right (Codec.prepareEntry c40 (WSID 47))
    (b52, c52) <- right (Codec.prepareEntry c47 (WSID 52))
    (b65, _) <- right (Codec.prepareEntry c52 (WSID 65))
    assertEq "entry 47" (hex "2f00000000000000850a253a") b47
    assertEq "entry 52" (hex "340000000000000079840a5d") b52
    assertEq "entry 65" (hex "4100000000000000e506b71e") b65
    assertEq "entry decode" (Just c47) (Codec.decodeEntry c40 b47)
    assertEq "entry trailing bytes" Nothing (Codec.decodeEntry c40 (b47 <> "x"))
    assertEq "header 52" (hex "435644425245434c34000000000000002f634c0c") (Codec.encodeHeader (WSID 52))
    c52' <- right (Codec.decodeHeader (Codec.encodeHeader (WSID 52)))
    assertEq "replacement entry" (hex "4100000000000000d7d87bdc") (Codec.encodeEntry c52' (WSID 65))
    assertEq "trailing bootstrap" (Left InvalidBootstrap) (Codec.decodeBootstrap (Codec.encodeBootstrap ident <> "x"))
    assertEq "trailing header" (Left InvalidReclamationHeader) (Codec.decodeHeader (Codec.encodeHeader (WSID 0) <> "x"))
    assertEq "identity length" (Left InvalidBootstrap) (Codec.identity "x")
    assertEq "offset overflow" (Left OffsetOverflow) (Codec.prepareEntry (Cursor (WSID 40) 0 (maxBound - 11)) (WSID 41))
    assertEq "regression" (Left InvalidReclamationProgress) (Codec.prepareEntry c40 (WSID 40))
    assertEq "wraparound" (Left InvalidReclamationProgress) (Codec.prepareEntry (Cursor (WSID maxBound) 0 20) (WSID 0))

common :: FS f -> IO ()
common fs = do
    expectFS NotFound (Store.readBootstrap fs)
    expectFS NotFound (Store.inspectReclamation fs)
    Store.createReclamation fs
    expectFS AlreadyExists (Store.createReclamation fs)
    assertEq "initial bytes" (Codec.encodeHeader (WSID 0)) =<< FS.readEntireFile fs Store.reclamationPath
    ident <- right (Codec.identity (ByteString.pack [0 .. 15]))
    Store.installBootstrap fs ident
    assertEq "identity" ident =<< Store.readBootstrap fs
    expectFS AlreadyExists (Store.installBootstrap fs ident)
    s <- Store.inspectReclamation fs
    assertEq "initial coverage" (WSID 0) (Codec.covered (Codec.accepted s))
    c <- Store.stabilize fs s
    c40 <- Store.forceStartup fs c (WSID 40)
    let noPersistence = fs {FS.openFile = \_ _ -> error "unexpected persistence open"}
    assertEq "equal startup" c40 =<< Store.forceStartup noPersistence c40 (WSID 40)
    expectMeta InvalidReclamationProgress (Store.forceStartup fs c40 (WSID 39))
    c47 <- Store.forceStartup fs c40 (WSID 47)
    c52 <- Store.forceStartup fs c47 (WSID 52)
    before <- FS.readEntireFile fs Store.reclamationPath
    let readOnlyFS =
            fs
                { FS.openFile = \p mode -> if mode == ReadOnly then FS.openFile fs p mode else error "inspection opened writable file"
                , FS.writeAt = \_ _ _ -> error "inspection wrote"
                , FS.setFileSize = \_ _ -> error "inspection truncated"
                , FS.syncFile = \_ -> error "inspection synced"
                , FS.renameFile = \_ _ -> error "inspection renamed"
                , FS.replaceFile = \_ _ -> error "inspection replaced"
                , FS.removeFile = \_ -> error "inspection removed"
                , FS.createDirectory = \_ -> error "inspection created directory"
                , FS.removeDirectory = \_ -> error "inspection removed directory"
                }
    s52 <- Store.inspectReclamation readOnlyFS
    assertEq "inspection read only" before =<< FS.readEntireFile fs Store.reclamationPath
    assertEq "coverage 52" (WSID 52) (Codec.covered (Codec.accepted s52))
    c' <- Store.compact fs (Codec.covered c52)
    assertEq "compaction offset" 20 (Codec.next c')
    c65 <- Store.forceStartup fs c' (WSID 65)
    assertEq "post-compaction entry" (Codec.encodeHeader (WSID 52) <> hex "4100000000000000d7d87bdc") =<< FS.readEntireFile fs Store.reclamationPath
    assertEq "reopened coverage" (Codec.covered c65) . Codec.covered . Codec.accepted =<< Store.inspectReclamation fs
    -- Simulate an interrupted append using a synchronized incomplete entry.
    FS.withFile fs Store.reclamationPath ReadWrite $ \h -> do
        FS.writeAt fs h (Offset (Codec.next c65)) (ByteString.take 5 (Codec.encodeEntry c65 (WSID 70)))
        FS.syncFile fs h
    suffixScan <- Store.inspectReclamation fs
    assertEq
        "partial suffix accepted prefix"
        (WSID 65, 32, 37)
        (Codec.covered (Codec.accepted suffixScan), Codec.next (Codec.accepted suffixScan), Codec.observed suffixScan)
    repaired <- Store.stabilize fs suffixScan
    FS.withFile fs Store.reclamationPath ReadOnly $ \h -> assertEq "suffix repair size" (Size 32) =<< FS.getFileSize fs h
    _ <- Store.forceStartup fs repaired (WSID 70)
    reopened <- Store.inspectReclamation fs
    assertEq "repaired reopen" (WSID 70, 44) (Codec.covered (Codec.accepted reopened), Codec.next (Codec.accepted reopened))

-- A second power loss must preserve a complete process-crash survivor only
-- when stabilization synchronized that clean prefix.
twoCrashes :: Bool -> IO ()
twoCrashes doStabilize = do
    (fs, control) <- Simulated.newSimulatedFS
    FS.withFile fs Store.reclamationPath CreateNew $ \h -> do
        FS.writeAt fs h (Offset 0) (Codec.encodeHeader (WSID 40))
        FS.syncFile fs h
    s <- Store.inspectReclamation fs
    c <- Store.stabilize fs s
    Simulated.injectFault control "writeAt" 1 (CrashAfter ProcessCrash)
    expectInterrupted "first process crash" (Store.forceStartup fs c (WSID 52))
    Simulated.restart control
    s52 <- Store.inspectReclamation fs
    assertEq "surviving prefix" (WSID 52, 32, 32) (Codec.covered (Codec.accepted s52), Codec.next (Codec.accepted s52), Codec.observed s52)
    whenTrue doStabilize (Store.stabilize fs s52 >> pure ())
    Simulated.injectFault control "openFile" 1 (CrashBefore PowerLoss)
    expectInterrupted "second power loss" (Store.inspectReclamation fs)
    Simulated.restart control
    final <- Store.inspectReclamation fs
    assertEq "second crash" (WSID (if doStabilize then 52 else 40)) (Codec.covered (Codec.accepted final))
  where
    whenTrue True action = action; whenTrue False _ = pure ()

runtime :: IO ()
runtime = do
    (fs, _) <- Simulated.newSimulatedFS
    Store.createReclamation fs
    c0 <- Store.inspectReclamation fs >>= Store.stabilize fs
    c40 <- Store.forceStartup fs c0 (WSID 40)
    p <- STM.newTVarIO (WSID 40)
    r <- STM.newTVarIO (WSID 52)
    notifications <- STM.newTVarIO ([] :: [WSID])
    let hooks = Hooks (STM.readTVar r) (\w -> STM.modifyTVar' notifications (++ [w]))
    c52 <- Runtime.persistOnce fs hooks p c40
    assertEq "published" (WSID 52) =<< STM.readTVarIO p
    assertEq "one notification" [WSID 52] =<< STM.readTVarIO notifications
    let noPersistence =
            fs
                { FS.openFile = \_ _ -> error "idle iteration opened file"
                , FS.writeAt = \_ _ _ -> error "idle iteration wrote"
                , FS.syncFile = \_ -> error "idle iteration synced"
                }
    cSame <- Runtime.persistOnce noPersistence hooks p c52
    assertEq "idle" c52 cSame
    assertEq "idle does not notify" [WSID 52] =<< STM.readTVarIO notifications
    STM.atomically (STM.writeTVar r (WSID 51))
    expectMeta InvalidReclamationProgress (Runtime.persistOnce fs hooks p c52)

seed :: FS f -> Path -> ByteString -> IO ()
seed fs p bytes = FS.withFile fs p CreateNew $ \h -> do
    FS.writeAt fs h (Offset 0) bytes
    FS.syncFile fs h

malformed :: IO ()
malformed = do
    forM_ [0 .. 19] $ \n -> do
        (fs, _) <- Simulated.newSimulatedFS
        seed fs Store.reclamationPath (ByteString.replicate n 0)
        expectMeta InvalidReclamationHeader (Store.inspectReclamation fs)
    forM_ [0 .. 11] $ \n -> do
        (fs, _) <- Simulated.newSimulatedFS
        c40 <- right (Codec.decodeHeader (Codec.encodeHeader (WSID 40)))
        (b47, c47) <- right (Codec.prepareEntry c40 (WSID 47))
        (b52, c52) <- right (Codec.prepareEntry c47 (WSID 52))
        let bad = if n == 0 then ByteString.replicate 12 0 else ByteString.take n (Codec.encodeEntry c52 (WSID 65))
        seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40) <> b47 <> b52 <> bad)
        s <- Store.inspectReclamation fs
        assertEq "suffix coverage" (WSID 52, 44) (Codec.covered (Codec.accepted s), Codec.next (Codec.accepted s))
        c <- Store.stabilize fs s
        assertEq "truncated suffix" 44 . ByteString.length =<< FS.readEntireFile fs Store.reclamationPath
        _ <- Store.forceStartup fs c (WSID 65)
        s65 <- Store.inspectReclamation fs
        assertEq "repaired suffix" (WSID 65, 56) (Codec.covered (Codec.accepted s65), Codec.next (Codec.accepted s65))
    forM_ [0, 31, 33] $ \n -> do
        (fs, _) <- Simulated.newSimulatedFS
        seed fs (name "bootstrap.dat") (ByteString.replicate n 0)
        expectMeta InvalidBootstrap (Store.readBootstrap fs)
    (fs, _) <- Simulated.newSimulatedFS
    seed fs (name "bootstrap.dat.tmp.0") (ByteString.replicate 32 0)
    expectFS NotFound (Store.readBootstrap fs)

appendCrashes :: IO ()
appendCrashes = forM_ [ProcessCrash, PowerLoss] $ \kind ->
    forM_ [("writeAt", False), ("writeAt", True), ("syncFile", False), ("syncFile", True)] $ \(operation, after) -> do
        (fs, control) <- Simulated.newSimulatedFS
        seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
        c <- Store.inspectReclamation fs >>= Store.stabilize fs
        p <- STM.newTVarIO (WSID 40)
        r <- STM.newTVarIO (WSID 52)
        signals <- STM.newTVarIO (0 :: Int)
        let hooks = Hooks (STM.readTVar r) (\_ -> STM.modifyTVar' signals (+ 1))
        Simulated.injectFault control operation 1 (if after then CrashAfter kind else CrashBefore kind)
        result <- try (Runtime.persistOnce fs hooks p c) :: IO (Either SomeException Cursor)
        case result of { Right _ -> error "expected crash"; Left _ -> pure () }
        assertEq "crash P unchanged" (WSID 40) =<< STM.readTVarIO p
        assertEq "crash no notification" 0 =<< STM.readTVarIO signals
        Simulated.restart control
        recovered <- Store.inspectReclamation fs
        let survived =
                (operation == "syncFile" && after)
                    || (kind == ProcessCrash && (operation == "syncFile" || after))
        assertEq "crash recovered" (WSID (if survived then 52 else 40)) (Codec.covered (Codec.accepted recovered))

publicationRace :: IO ()
publicationRace = do
    (fs, _) <- Simulated.newSimulatedFS
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
    c40 <- Store.inspectReclamation fs >>= Store.stabilize fs
    p <- STM.newTVarIO (WSID 40)
    r <- STM.newTVarIO (WSID 52)
    notices <- STM.newTVarIO ([] :: [(WSID, WSID)])
    entered <- newEmptyMVar
    release <- newEmptyMVar
    done <- newEmptyMVar
    let originalSync = FS.syncFile fs
        gated = fs {FS.syncFile = \h -> putMVar entered () >> await "publication release" (takeMVar release) >> originalSync h}
        hooks = Hooks (STM.readTVar r) (\w -> do value <- STM.readTVar p; STM.modifyTVar' notices (++ [(w, value)]))
    _ <- forkIO $ do
        result <- try (Runtime.persistOnce gated hooks p c40) :: IO (Either SomeException Cursor)
        putMVar done result
    await "publication entered" (takeMVar entered)
    STM.atomically (STM.writeTVar r (WSID 65))
    assertEq "publication waits for sync" (WSID 40) =<< STM.readTVarIO p
    assertEq "no notification before sync" [] =<< STM.readTVarIO notices
    putMVar release ()
    c52 <- await "publication complete" (takeMVar done) >>= either throwIO pure
    assertEq "captured publication" (WSID 52) =<< STM.readTVarIO p
    assertEq "callback observes commit" [(WSID 52, WSID 52)] =<< STM.readTVarIO notices
    c65 <- Runtime.persistOnce fs hooks p c52
    assertEq "next iteration" (WSID 65) (Codec.covered c65)
    assertEq "two callbacks" [(WSID 52, WSID 52), (WSID 65, WSID 65)] =<< STM.readTVarIO notices

compactionCrashes :: IO ()
compactionCrashes = forM_ [ProcessCrash, PowerLoss] $ \kind ->
    forM_ ["openFile", "writeAt", "syncFile", "closeFile", "replaceFile"] $ \operation ->
        forM_ [False, True] $ \after -> do
            (fs, control) <- Simulated.newSimulatedFS
            c40 <- right (Codec.decodeHeader (Codec.encodeHeader (WSID 40)))
            (b47, c47) <- right (Codec.prepareEntry c40 (WSID 47))
            (b52, _) <- right (Codec.prepareEntry c47 (WSID 52))
            seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40) <> b47 <> b52)
            Simulated.injectFault control operation 1 (if after then CrashAfter kind else CrashBefore kind)
            result <- try (Store.compact fs (WSID 52)) :: IO (Either SomeException Cursor)
            case result of { Right _ -> error "expected compaction crash"; Left _ -> pure () }
            Simulated.restart control
            scan <- Store.inspectReclamation fs
            assertEq "compaction crash coverage" (WSID 52) (Codec.covered (Codec.accepted scan))
            let installed = operation == "replaceFile" && after
            assertEq "compaction representation" (if installed then 20 else 44) (Codec.next (Codec.accepted scan))
            c <- Store.stabilize fs scan
            _ <- Store.forceStartup fs c (WSID 65)
            bytes <- FS.readEntireFile fs Store.reclamationPath
            let suffix = if installed then hex "4100000000000000d7d87bdc" else hex "4100000000000000e506b71e"
            assertEq "compaction successor chain" suffix (ByteString.drop (ByteString.length bytes - 12) bytes)

await :: String -> IO a -> IO a
await label action = do
    result <- timeout 5000000 action
    maybe (error ("timed out: " ++ label)) pure result

workerTests :: IO ()
workerTests = do
    (fs, _) <- Simulated.newSimulatedFS
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
    c <- Store.inspectReclamation fs >>= Store.stabilize fs
    r <- STM.newTVarIO (WSID 52)
    stopping <- STM.newTVarIO False
    signals <- STM.newTVarIO (0 :: Int)
    let hooks = Hooks (STM.readTVar r) (\_ -> STM.modifyTVar' signals (+ 1))
    expectMeta InvalidConfiguration (Runtime.newMetadata fs (Config 0 1) hooks (STM.readTVar stopping) c)
    expectMeta InvalidConfiguration (Runtime.newMetadata fs (Config 1 0) hooks (STM.readTVar stopping) c)
    service <- Runtime.newMetadata fs (Config 10000 4096) hooks (STM.readTVar stopping) c
    assertEq "construction does not run" (WSID 40) =<< STM.atomically (Runtime.readPersisted (Service.handle service))
    done <- newEmptyMVar
    worker <- onlyWorker service
    _ <- forkIO $ do
        result <- try (Service.runWorker worker) :: IO (Either SomeException ())
        putMVar done result
    await "timer publication" $ STM.atomically $ STM.readTVar signals >>= STM.check . (== 1)
    assertEq "timer persisted" (WSID 52) =<< STM.atomically (Runtime.readPersisted (Service.handle service))
    STM.atomically (STM.writeTVar stopping True)
    result <- await "worker stop" (takeMVar done)
    either throwIO pure result
    expectMeta WorkerAlreadyRun (Service.runWorker worker)

forcedPublication :: IO ()
forcedPublication = do
    (fs, _) <- Simulated.newSimulatedFS
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
    cursor <- Store.inspectReclamation fs >>= Store.stabilize fs
    r <- STM.newTVarIO (WSID 52)
    stopping <- STM.newTVarIO False
    entered <- newEmptyMVar
    release <- newEmptyMVar
    done <- newEmptyMVar
    let gated = fs {FS.syncFile = \h -> putMVar entered () >> takeMVar release >> FS.syncFile fs h}
        hooks = Hooks (STM.readTVar r) (\_ -> pure ())
    service <- Runtime.newMetadata gated (Config 60000000 4096) hooks (STM.readTVar stopping) cursor
    worker <- onlyWorker service
    _ <- forkIO $ do
        result <- try (Service.runWorker worker) :: IO (Either SomeException ())
        putMVar done result
    STM.atomically (Runtime.requestPersist (Service.handle service))
    await "forced first sync" (takeMVar entered)
    STM.atomically $ do
        STM.writeTVar r (WSID 65)
        Runtime.requestPersist (Service.handle service)
    assertEq "force waits for sync" (WSID 40) =<< STM.atomically (Runtime.readPersisted (Service.handle service))
    putMVar release ()
    await "forced second sync" (takeMVar entered)
    assertEq "first captured frontier" (WSID 52) =<< STM.atomically (Runtime.readPersisted (Service.handle service))
    putMVar release ()
    await "forced second publication" $ STM.atomically $ Runtime.readPersisted (Service.handle service) >>= STM.check . (== WSID 65)
    STM.atomically (STM.writeTVar stopping True)
    await "forced worker stop" (takeMVar done) >>= either throwIO pure

cancellation :: IO ()
cancellation = do
    (fs, _) <- Simulated.newSimulatedFS
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
    c <- Store.inspectReclamation fs >>= Store.stabilize fs
    p <- STM.newTVarIO (WSID 40)
    r <- STM.newTVarIO (WSID 52)
    entered <- newEmptyMVar
    gate <- newEmptyMVar
    done <- newEmptyMVar
    let gated = fs {FS.syncFile = \_ -> putMVar entered () >> takeMVar gate}
        hooks = Hooks (STM.readTVar r) (\_ -> pure ())
    tid <- forkIO $ do
        result <- try (Runtime.persistOnce gated hooks p c) :: IO (Either SomeException Cursor)
        putMVar done result
    await "sync entered" (takeMVar entered)
    killThread tid
    result <- await "cancellation" (takeMVar done)
    case result of { Right _ -> error "cancelled persistence returned"; Left _ -> pure () }
    assertEq "cancelled P" (WSID 40) =<< STM.readTVarIO p

failures :: IO ()
failures = do
    forM_ [("writeAt", StorageExhausted), ("syncFile", OtherIOError), ("closeFile", OtherIOError)] $ \(operation, category) -> do
        (fs, control) <- Simulated.newSimulatedFS
        seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
        c <- Store.inspectReclamation fs >>= Store.stabilize fs
        p <- STM.newTVarIO (WSID 40)
        r <- STM.newTVarIO (WSID 52)
        count <- STM.newTVarIO (0 :: Int)
        let hooks = Hooks (STM.readTVar r) (\_ -> STM.modifyTVar' count (+ 1))
        Simulated.injectFault control operation 1 (Fail category)
        expectFS category (Runtime.persistOnce fs hooks p c)
        assertEq "failure does not publish" (WSID 40) =<< STM.readTVarIO p
        assertEq "failure does not notify" 0 =<< STM.readTVarIO count
    (fs, control) <- Simulated.newSimulatedFS
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
    scan <- Store.inspectReclamation fs
    FS.withFile fs Store.reclamationPath ReadWrite $ \h -> FS.writeAt fs h (Offset 20) "x"
    expectMeta (UnexpectedReclamationLength 20 21) (Store.stabilize fs scan)
    expectMeta (UnexpectedReclamationLength 20 21) (Store.forceStartup fs (Codec.accepted scan) (WSID 52))
    Simulated.injectFault control "syncFile" 1 (Fail OtherIOError)
    scan' <- Store.inspectReclamation fs
    expectFS OtherIOError (Store.stabilize fs scan')

idleCompaction :: IO ()
idleCompaction = do
    (fs, _) <- Simulated.newSimulatedFS
    c40 <- right (Codec.decodeHeader (Codec.encodeHeader (WSID 40)))
    (b47, c47) <- right (Codec.prepareEntry c40 (WSID 47))
    (b52, c52) <- right (Codec.prepareEntry c47 (WSID 52))
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40) <> b47 <> b52)
    p <- STM.newTVarIO (WSID 52)
    r <- STM.newTVarIO (WSID 65)
    count <- STM.newTVarIO (0 :: Int)
    let _hooks = Hooks (STM.readTVar r) (\_ -> STM.modifyTVar' count (+ 1))
    c <- Runtime.compactIfDue fs (Config 1000 2) p c52
    assertEq "compaction retains published P" (WSID 52, 20) (Codec.covered c, Codec.next c)
    assertEq "compaction does not notify" 0 =<< STM.readTVarIO count
    assertEq "new header" (Codec.encodeHeader (WSID 52)) =<< FS.readEntireFile fs Store.reclamationPath

stopDuringAppend :: IO ()
stopDuringAppend = do
    (fs, _) <- Simulated.newSimulatedFS
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
    c <- Store.inspectReclamation fs >>= Store.stabilize fs
    r <- STM.newTVarIO (WSID 52)
    stopping <- STM.newTVarIO False
    count <- STM.newTVarIO (0 :: Int)
    entered <- newEmptyMVar
    release <- newEmptyMVar
    done <- newEmptyMVar
    let originalSync = FS.syncFile fs
        gated = fs {FS.syncFile = \h -> putMVar entered () >> takeMVar release >> originalSync h}
        hooks = Hooks (STM.readTVar r) (\_ -> STM.modifyTVar' count (+ 1))
    service <- Runtime.newMetadata gated (Config 10000 1) hooks (STM.readTVar stopping) c
    worker <- onlyWorker service
    _ <- forkIO $ do
        result <- try (Service.runWorker worker) :: IO (Either SomeException ())
        putMVar done result
    await "append entered" (takeMVar entered)
    STM.atomically (STM.writeTVar stopping True)
    putMVar release ()
    result <- await "worker final publication" (takeMVar done)
    either throwIO pure result
    assertEq "stop allows publication" (WSID 52) =<< STM.atomically (Runtime.readPersisted (Service.handle service))
    assertEq "stop allows one notification" 1 =<< STM.readTVarIO count
    scan <- Store.inspectReclamation fs
    assertEq "stop skips compaction" 32 (Codec.next (Codec.accepted scan))

replacementFailure :: IO ()
replacementFailure = do
    (fs, control) <- Simulated.newSimulatedFS
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
    c40 <- Store.inspectReclamation fs >>= Store.stabilize fs
    p <- STM.newTVarIO (WSID 40)
    r <- STM.newTVarIO (WSID 52)
    notices <- STM.newTVarIO (0 :: Int)
    let hooks = Hooks (STM.readTVar r) (\_ -> STM.modifyTVar' notices (+ 1))
    c52 <- Runtime.persistOnce fs hooks p c40
    Simulated.injectFault control "replaceFile" 1 (Fail OtherIOError)
    expectFS OtherIOError (Runtime.compactIfDue fs (Config 1 1) p c52)
    assertEq "failed compaction retains P" (WSID 52) =<< STM.readTVarIO p
    assertEq "failed compaction does not notify" 1 =<< STM.readTVarIO notices

ioFailures :: IO ()
ioFailures = do
    (fs, control) <- Simulated.newSimulatedFS
    c40 <- right (Codec.decodeHeader (Codec.encodeHeader (WSID 40)))
    (b47, _) <- right (Codec.prepareEntry c40 (WSID 47))
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40) <> b47)
    Simulated.injectFault control "readAt" 2 (Fail OtherIOError)
    expectFS OtherIOError (Store.inspectReclamation fs)
    let originalRead = FS.readAt fs
        short =
            fs
                { FS.readAt = \h offset n -> do
                    bytes <- originalRead h offset n
                    pure (if offset == Offset 20 then ByteString.take 3 bytes else bytes)
                }
    expectFS UnexpectedEOF (Store.inspectReclamation short)

invalidHeaders :: IO ()
invalidHeaders = do
    forM_ [ByteString.replicate 20 0, ByteString.take 19 (Codec.encodeHeader (WSID 40)) <> "x"] $ \bytes -> do
        (fs, _) <- Simulated.newSimulatedFS
        seed fs Store.reclamationPath (bytes <> ByteString.replicate 24 0)
        expectMeta InvalidReclamationHeader (Store.inspectReclamation fs)
    ident <- right (Codec.identity (ByteString.pack [0 .. 15]))
    let good = Codec.encodeBootstrap ident
        versionPrefix = ByteString.take 8 good <> ByteString.pack [2, 0, 0, 0] <> ByteString.take 16 (ByteString.drop 12 good)
        checksum = CRC32C.crc32c versionPrefix
        le32 n = ByteString.pack [fromIntegral n, fromIntegral (n `div` 256), fromIntegral (n `div` 65536), fromIntegral (n `div` 16777216)]
        versioned = versionPrefix <> le32 checksum
    assertEq "unsupported version" (Left (UnsupportedDatabaseVersion 2)) (Codec.decodeBootstrap versioned)
    assertEq "bad bootstrap CRC" (Left InvalidBootstrap) (Codec.decodeBootstrap (ByteString.take 31 good <> ByteString.singleton 0))
    let badMagicPrefix = "X" <> ByteString.take 27 (ByteString.drop 1 good)
    assertEq
        "wrong bootstrap magic"
        (Left InvalidBootstrap)
        (Codec.decodeBootstrap (badMagicPrefix <> le32 (CRC32C.crc32c badMagicPrefix)))

collision :: IO ()
collision = do
    (fs, _) <- Simulated.newSimulatedFS
    seed fs (name "bootstrap.dat.tmp.0") "leftover"
    ident <- right (Codec.identity (ByteString.pack [0 .. 15]))
    Store.installBootstrap fs ident
    assertEq "temporary collision ignored" ident =<< Store.readBootstrap fs
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
    seed fs (name "reclamation.dat.tmp.0") "leftover"
    c <- Store.compact fs (WSID 40)
    assertEq "compaction collision" (WSID 40, 20) (Codec.covered c, Codec.next c)

publicationBound :: IO ()
publicationBound = do
    (fs, _) <- Simulated.newSimulatedFS
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
    c <- Store.inspectReclamation fs >>= Store.stabilize fs
    p <- STM.newTVarIO (WSID 40)
    r <- STM.newTVarIO (WSID 52)
    notices <- STM.newTVarIO (0 :: Int)
    entered <- newEmptyMVar
    release <- newEmptyMVar
    done <- newEmptyMVar
    let original = FS.syncFile fs
        gated = fs {FS.syncFile = \h -> putMVar entered () >> await "bound release" (takeMVar release) >> original h}
        hooks = Hooks (STM.readTVar r) (\_ -> STM.modifyTVar' notices (+ 1))
    _ <- forkIO $ do
        result <- try (Runtime.persistOnce gated hooks p c) :: IO (Either MetadataError Cursor)
        putMVar done result
    await "bound sync" (takeMVar entered)
    STM.atomically (STM.writeTVar r (WSID 51))
    putMVar release ()
    result <- await "bound failure" (takeMVar done)
    assertEq "bound regression rejected" (Left InvalidReclamationProgress) result
    assertEq "bound failure retains P" (WSID 40) =<< STM.readTVarIO p
    assertEq "bound failure no callback" 0 =<< STM.readTVarIO notices
    STM.atomically (STM.writeTVar p (WSID 39))
    expectMeta InvalidReclamationProgress (Runtime.persistOnce fs hooks p c)

invalidProgression :: IO ()
invalidProgression = forM_ [WSID 52, WSID 51] $ \badTarget -> do
    (fs, _) <- Simulated.newSimulatedFS
    c40 <- right (Codec.decodeHeader (Codec.encodeHeader (WSID 40)))
    (b47, c47) <- right (Codec.prepareEntry c40 (WSID 47))
    (b52, c52) <- right (Codec.prepareEntry c47 (WSID 52))
    let bad = Codec.encodeEntry c52 badTarget
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40) <> b47 <> b52 <> bad <> Codec.encodeEntry c52 (WSID 65))
    scan <- Store.inspectReclamation fs
    assertEq "stop at invalid progression" (WSID 52, 44) (Codec.covered (Codec.accepted scan), Codec.next (Codec.accepted scan))
    c <- Store.stabilize fs scan
    _ <- Store.forceStartup fs c (WSID 65)
    scan' <- Store.inspectReclamation fs
    assertEq "repaired progression" (WSID 65, 56) (Codec.covered (Codec.accepted scan'), Codec.next (Codec.accepted scan'))

bootstrapCrashes :: IO ()
bootstrapCrashes = forM_ [ProcessCrash, PowerLoss] $ \kind ->
    forM_ [("writeAt", True), ("syncFile", True), ("renameFile", False)] $ \(operation, after) -> do
        (fs, control) <- Simulated.newSimulatedFS
        ident <- right (Codec.identity (ByteString.pack [0 .. 15]))
        Simulated.injectFault control operation 1 (if after then CrashAfter kind else CrashBefore kind)
        result <- try (Store.installBootstrap fs ident) :: IO (Either SomeException ())
        case result of { Right () -> error "expected bootstrap crash"; Left _ -> pure () }
        Simulated.restart control
        expectFS NotFound (Store.readBootstrap fs)
        Store.installBootstrap fs ident
        expectFS AlreadyExists (Store.installBootstrap fs ident)
        assertEq "bootstrap remains original" ident =<< Store.readBootstrap fs

bootstrapInstalledCrash :: IO ()
bootstrapInstalledCrash = forM_ [ProcessCrash, PowerLoss] $ \kind -> do
    (fs, control) <- Simulated.newSimulatedFS
    ident <- right (Codec.identity (ByteString.pack [0 .. 15]))
    Simulated.injectFault control "renameFile" 1 (CrashAfter kind)
    result <- try (Store.installBootstrap fs ident) :: IO (Either SomeException ())
    case result of { Right () -> error "expected lost installation acknowledgment"; Left _ -> pure () }
    Simulated.restart control
    assertEq "installed bootstrap survives" ident =<< Store.readBootstrap fs
    other <- right (Codec.identity (ByteString.replicate 16 255))
    expectFS AlreadyExists (Store.installBootstrap fs other)
    assertEq "installed bootstrap not overwritten" ident =<< Store.readBootstrap fs

startupFailures :: IO ()
startupFailures = forM_ [("writeAt", StorageExhausted), ("syncFile", OtherIOError), ("closeFile", OtherIOError)] $ \(operation, category) -> do
    (fs, control) <- Simulated.newSimulatedFS
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
    c <- Store.inspectReclamation fs >>= Store.stabilize fs
    Simulated.injectFault control operation 1 (Fail category)
    expectFS category (Store.forceStartup fs c (WSID 52))

stopDuringCompaction :: IO ()
stopDuringCompaction = do
    (fs, _) <- Simulated.newSimulatedFS
    c40 <- right (Codec.decodeHeader (Codec.encodeHeader (WSID 40)))
    (b47, c47) <- right (Codec.prepareEntry c40 (WSID 47))
    (b52, c52) <- right (Codec.prepareEntry c47 (WSID 52))
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40) <> b47 <> b52)
    r <- STM.newTVarIO (WSID 52)
    stop <- STM.newTVarIO False
    entered <- newEmptyMVar
    release <- newEmptyMVar
    done <- newEmptyMVar
    let originalReplace = FS.replaceFile fs
        gated = fs {FS.replaceFile = \a b -> putMVar entered () >> takeMVar release >> originalReplace a b}
        hooks = Hooks (STM.readTVar r) (\_ -> pure ())
    service <- Runtime.newMetadata gated (Config 10000 2) hooks (STM.readTVar stop) c52
    worker <- onlyWorker service
    _ <- forkIO $ do
        result <- try (Service.runWorker worker) :: IO (Either SomeException ())
        putMVar done result
    await "compaction started" (takeMVar entered)
    STM.atomically (STM.writeTVar stop True)
    putMVar release ()
    result <- await "compaction finishes" (takeMVar done)
    either throwIO pure result
    scan <- Store.inspectReclamation fs
    assertEq "stop allows compaction" (WSID 52, 20) (Codec.covered (Codec.accepted scan), Codec.next (Codec.accepted scan))

workerFailure :: IO ()
workerFailure = do
    (fs, control) <- Simulated.newSimulatedFS
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
    c <- Store.inspectReclamation fs >>= Store.stabilize fs
    r <- STM.newTVarIO (WSID 52)
    done <- newEmptyMVar
    service <- Runtime.newMetadata fs (Config 10000 1) (Hooks (STM.readTVar r) (\_ -> pure ())) (pure False) c
    Simulated.injectFault control "writeAt" 1 (Fail StorageExhausted)
    worker <- onlyWorker service
    _ <- forkIO $ do
        result <- try (Service.runWorker worker) :: IO (Either FSException ())
        putMVar done result
    result <- await "worker failure" (takeMVar done)
    case result of
        Left e -> assertEq "worker FS failure" StorageExhausted (FS.fsError e)
        Right () -> error "worker unexpectedly returned"
    assertEq "worker failure leaves P" (WSID 40) =<< STM.atomically (Runtime.readPersisted (Service.handle service))

cancelWorker :: IO ()
cancelWorker = do
    (fs, _) <- Simulated.newSimulatedFS
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
    c <- Store.inspectReclamation fs >>= Store.stabilize fs
    r <- STM.newTVarIO (WSID 52)
    gate <- newEmptyMVar
    entered <- newEmptyMVar
    done <- newEmptyMVar
    let gated = fs {FS.syncFile = \_ -> putMVar entered () >> takeMVar gate}
    service <- Runtime.newMetadata gated (Config 10000 2) (Hooks (STM.readTVar r) (\_ -> pure ())) (pure False) c
    worker <- onlyWorker service
    tid <- forkIO $ do
        result <- try (Service.runWorker worker) :: IO (Either SomeException ())
        putMVar done result
    await "worker sync" (takeMVar entered)
    killThread tid
    result <- await "worker cancellation" (takeMVar done)
    case result of { Right () -> error "cancelled worker returned"; Left _ -> pure () }
    assertEq "cancelled worker P" (WSID 40) =<< STM.atomically (Runtime.readPersisted (Service.handle service))
    expectMeta WorkerAlreadyRun (Service.runWorker worker)

workerReplacementFailure :: IO ()
workerReplacementFailure = do
    (fs, control) <- Simulated.newSimulatedFS
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
    c <- Store.inspectReclamation fs >>= Store.stabilize fs
    r <- STM.newTVarIO (WSID 52)
    count <- STM.newTVarIO (0 :: Int)
    done <- newEmptyMVar
    service <- Runtime.newMetadata fs (Config 10000 1) (Hooks (STM.readTVar r) (\_ -> STM.modifyTVar' count (+ 1))) (pure False) c
    Simulated.injectFault control "replaceFile" 1 (Fail OtherIOError)
    worker <- onlyWorker service
    _ <- forkIO $ do
        result <- try (Service.runWorker worker) :: IO (Either FSException ())
        putMVar done result
    result <- await "replacement failure" (takeMVar done)
    case result of
        Left e -> assertEq "replacement failure category" OtherIOError (FS.fsError e)
        Right () -> error "writer continued after replacement failure"
    assertEq "published before compaction failure" (WSID 52) =<< STM.atomically (Runtime.readPersisted (Service.handle service))
    assertEq "only one publication" 1 =<< STM.readTVarIO count
    expectMeta WorkerAlreadyRun (Service.runWorker worker)

maskingRegression :: IO ()
maskingRegression = do
    (fs, _) <- Simulated.newSimulatedFS
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40))
    cursor <- Store.inspectReclamation fs >>= Store.stabilize fs
    reclaimed <- STM.newTVarIO (WSID 52)
    stopped <- STM.newTVarIO False
    states <- STM.newTVarIO ([] :: [(String, MaskingState)])
    current <- IORef.newIORef ""
    done <- newEmptyMVar
    let record label = do
            state <- getMaskingState
            STM.atomically $ STM.modifyTVar' states (++ [(label, state)])
        wrapped =
            fs
                { FS.writeAt = \h offset bytes -> do
                    let kind = if ByteString.length bytes == 12 then "entry" else "temporary"
                    IORef.writeIORef current kind
                    record (kind ++ " write")
                    FS.writeAt fs h offset bytes
                , FS.syncFile = \h -> do
                    kind <- IORef.readIORef current
                    record (kind ++ " sync")
                    FS.syncFile fs h
                , FS.replaceFile = \a b -> do
                    record "replacement"
                    FS.replaceFile fs a b
                    STM.atomically (STM.writeTVar stopped True)
                }
        hooks = Hooks (STM.readTVar reclaimed) (\_ -> pure ())
    service <- Runtime.newMetadata wrapped (Config 10000 1) hooks (STM.readTVar stopped) cursor
    worker <- onlyWorker service
    _ <- forkIO $ do
        outcome <- try (Service.runWorker worker) :: IO (Either SomeException ())
        putMVar done outcome
    outcome <- await "masking worker" (takeMVar done)
    either throwIO pure outcome
    assertEq
        "filesystem work masking states"
        [ ("entry write", Unmasked)
        , ("entry sync", Unmasked)
        , ("temporary write", Unmasked)
        , ("temporary sync", Unmasked)
        , ("replacement", Unmasked)
        ]
        =<< STM.readTVarIO states

diagnosticTests :: IO ()
diagnosticTests = do
    (fs, control) <- Simulated.newSimulatedFS
    c40 <- right (Codec.decodeHeader (Codec.encodeHeader (WSID 40)))
    (b47, _) <- right (Codec.prepareEntry c40 (WSID 47))
    seed fs Store.reclamationPath (Codec.encodeHeader (WSID 40) <> b47)
    let originalRead = FS.readAt fs
        short =
            fs
                { FS.readAt = \h off count -> do
                    bytes <- originalRead h off count
                    pure (if off == Offset 20 then ByteString.take 3 bytes else bytes)
                }
    readResult <- try (Store.inspectReclamation short) :: IO (Either FSException Scan)
    case readResult of
        Right _ -> error "expected short read"
        Left e -> do
            assertEq "short read category" UnexpectedEOF (FS.fsError e)
            assertEq "short read operation" "readExactlyAt" (FS.fsOperation e)
            assertEq "short read path" (Just Store.reclamationPath) (FS.fsPath e)
            unless
                ("offset 20" `isInfixOf` FS.fsDiagnostic e && "read reclamation entry" `isInfixOf` FS.fsDiagnostic e)
                (error ("missing short read context: " ++ show e))
    cursor <- Store.inspectReclamation fs >>= Store.stabilize fs
    Simulated.injectFault control "writeAt" 1 (Fail StorageExhausted)
    appendResult <- try (Store.forceStartup fs cursor (WSID 52)) :: IO (Either FSException Cursor)
    case appendResult of
        Right _ -> error "expected append failure"
        Left e -> do
            assertEq "append category" StorageExhausted (FS.fsError e)
            assertEq "append operation" "writeAt" (FS.fsOperation e)
            assertEq "append path" (Just Store.reclamationPath) (FS.fsPath e)
            unless
                ("append reclamation" `isInfixOf` FS.fsDiagnostic e && "offset 32" `isInfixOf` FS.fsDiagnostic e && "injected fault" `isInfixOf` FS.fsDiagnostic e)
                (error ("missing append context: " ++ show e))
    FS.withFile fs Store.reclamationPath ReadWrite $ \h -> FS.writeAt fs h (Offset 32) "x"
    lengthResult <- try (Store.forceStartup fs cursor (WSID 52)) :: IO (Either MetadataError Cursor)
    assertEq "length diagnostics" (Left (UnexpectedReclamationLength 32 33)) lengthResult

main :: IO ()
main = do
    assertEq "stop takes priority" True =<< STM.atomically (Runtime.waitForTickOrStop (pure True) (pure True))
    golden
    (fs, _) <- Simulated.newSimulatedFS
    common fs
    pid <- getProcessID
    temp <- Directory.getTemporaryDirectory
    let dir = temp FilePath.</> ("conventdb-metadata-" ++ show pid)
    bracket_ (Directory.createDirectory dir) (Directory.removePathForcibly dir) $ Linux.newLinuxFS dir >>= common
    forM_ [False, True] twoCrashes
    runtime
    malformed
    appendCrashes
    publicationRace
    compactionCrashes
    workerTests
    forcedPublication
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
