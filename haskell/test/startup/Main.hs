{-# LANGUAGE OverloadedStrings #-}

module Main (main) where

import Control.Concurrent (ThreadId, forkFinally, killThread)
import Control.Concurrent.MVar qualified as MVar
import Control.Concurrent.STM qualified as STM
import Control.Exception (SomeException, bracket, onException, throwIO, try)
import Control.Monad (foldM_, forM_, unless, when)
import ConventDB.Catalog qualified as Catalog
import ConventDB.Catalog.Page (Descriptor (descriptorState), SlotState (Tombstone))
import ConventDB.Catalog.Page qualified as Page
import ConventDB.Cell qualified as Cell
import ConventDB.FS qualified as FS
import ConventDB.FS.Linux qualified as Linux
import ConventDB.FS.Simulated qualified as Simulated
import ConventDB.Metadata qualified as Metadata
import ConventDB.Service qualified as Service
import ConventDB.Startup qualified as Startup
import ConventDB.Storage.Content (CatalogCreate (CatalogCreate), Codec (encodeValue), Content (Create), StorageCodecs (changeCodec))
import ConventDB.Storage.Content qualified as Content
import ConventDB.WAL qualified as WAL
import ConventDB.WSID (WSID (WSID))
import Data.ByteString qualified as ByteString
import Data.IORef qualified as IORef
import System.Directory qualified as Directory
import System.FilePath qualified as FilePath
import System.Posix.Process qualified as Process
import System.Timeout qualified as Timeout

check :: String -> Bool -> IO ()
check name result = unless result (fail name)

right :: (Show e) => Either e a -> IO a
right = either (fail . show) pure

walDir :: FS.Path
walDir = FS.root FS.</> either error id (FS.fileName "wal")

pid :: IO ByteString.ByteString
pid = pure "123"

identity :: IO ByteString.ByteString
identity = pure (ByteString.pack [0 .. 15])

startWorkers :: Service.Service WAL.WAL -> IO [(ThreadId, MVar.MVar (Either SomeException ()))]
startWorkers service = do
    started <- IORef.newIORef []
    let launch worker = do
            done <- MVar.newEmptyMVar
            thread <- forkFinally (Service.runWorker worker) (MVar.putMVar done)
            IORef.modifyIORef' started ((thread, done) :)
        cancel = do
            workers <- IORef.readIORef started
            mapM_ (killThread . fst) workers
            mapM_ (MVar.takeMVar . snd) workers
    mapM_ launch (Service.workers service) `onException` cancel
    IORef.readIORef started

stopWorkers :: (WAL.WAL, [(ThreadId, MVar.MVar (Either SomeException ()))]) -> IO ()
stopWorkers (wal, workers) = do
    stopped <- try (Timeout.timeout 5000000 ((STM.atomically (WAL.requestStop wal) >> STM.atomically (WAL.awaitStopped wal)))) :: IO (Either SomeException (Maybe ()))
    case stopped of
        Right (Just ()) -> pure ()
        _ -> mapM_ (killThread . fst) workers
    joined <- Timeout.timeout 5000000 (mapM (MVar.takeMVar . snd) workers)
    case stopped of
        Left e -> throwIO e
        Right Nothing -> fail "workers did not stop"
        Right (Just ()) -> check "workers stopped and joined" (maybe False (all (either (const False) (const True))) joined)

history :: FS.FS f -> Catalog.Root -> IO ()
history fs initial = FS.withExclusiveLock fs (FS.root FS.</> either error id (FS.fileName "db.lock")) $ \_ -> do
    service <- WAL.start fs walDir WAL.defaultConfig (const (fail "unexpected replay")) (const (fail "unexpected barrier"))
    let wal = Service.handle service
    bracket ((,) wal <$> startWorkers service) stopWorkers $ \_ -> do
        planA <- right (Catalog.prepareCreate 10 1 1 "initial A" initial)
        (bytesA, rootA, _) <- right (Catalog.materialize (WSID 1) planA)
        a <- WAL.submit wal 10 (const bytesA) (const (pure ()))
        check "A admitted" (a == WAL.Submitted (WSID 1))
        planB <- right (Catalog.prepareCreate 20 1 1 "initial B" rootA)
        (bytesB, _, _) <- right (Catalog.materialize (WSID 2) planB)
        b <- WAL.submit wal 20 (const bytesB) (const (pure ()))
        check "B admitted" (b == WAL.Submitted (WSID 2))
        value <- right (Cell.snapshot 1 "updated A")
        let encoded = encodeValue (changeCodec (Cell.codecs (WSID 1))) (Cell.change (WSID 1) value)
        bytes <- right (Content.encode 10 (WSID 3) (Content.Data encoded))
        c <- WAL.submit wal 10 (const bytes) (const (pure ()))
        check "A update admitted" (c == WAL.Submitted (WSID 3))
        done <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitDurable wal (WSID 3)))
        check "history durable" (done == Just ())

main :: IO ()
main = do
    (fs, _) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    check "initial persisted frontier" (Startup.persisted created == WSID 0)
    let reclamation = FS.root FS.</> either error id (FS.fileName "reclamation.dat")
    initialMetadata <- FS.readEntireFile fs reclamation
    reopened <- Startup.open fs walDir WAL.defaultConfig pid
    afterEmptyOpen <- FS.readEntireFile fs reclamation
    check "empty reopen" (Startup.persisted reopened == WSID 0 && initialMetadata == afterEmptyOpen)
    history fs (Startup.catalog reopened)
    recovered <- Startup.open fs walDir WAL.defaultConfig pid
    check "span persisted" (Startup.persisted recovered == WSID 3)
    let root = Startup.catalog recovered
    a <- maybe (fail "A missing") pure (Catalog.retainedLookup 10 root)
    b <- maybe (fail "B missing") pure (Catalog.retainedLookup 20 root)
    boundA <- right (Cell.binding (Startup.databaseIdentity recovered) a)
    boundB <- right (Cell.binding (Startup.databaseIdentity recovered) b)
    actualA <- Cell.open fs boundA
    actualB <- Cell.open fs boundB
    check "A recovered updated value" (Cell.snapshotVersion actualA == 1 && Cell.snapshotBytes actualA == "updated A")
    check "B retained original CREATE bytes" (Cell.snapshotVersion actualB == 0 && Cell.snapshotBytes actualB == "initial B")
    twice <- Startup.open fs walDir WAL.defaultConfig pid
    check "repeated open" (Startup.persisted twice == WSID 3)
    failed <- try (Startup.create fs walDir WAL.defaultConfig pid identity) :: IO (Either SomeException Startup.Summary)
    check "cannot recreate" (either (const True) (const False) failed)
    testLock fs
    testCreationFailures
    testDamagedCatalog
    testFailures
    testBarrier
    testRepeatedCrashes
    testMalformed
    testCreationMismatch
    testUnknownType
    testDelete
    testDataAlone
    testSeveralUpdates
    testGrowthRepair
    testReuse
    testLinux
    putStrLn "startup integration passed"

testLock :: FS.FS f -> IO ()
testLock fs = do
    let lockPath = FS.root FS.</> either error id (FS.fileName "db.lock")
    FS.withExclusiveLock fs lockPath $ \_ -> do
        before <- FS.readEntireFile fs lockPath
        result <- try (Startup.open fs walDir WAL.defaultConfig (pure "different PID")) :: IO (Either Startup.StartupError Startup.Summary)
        after <- FS.readEntireFile fs lockPath
        check "lock contention preserves PID" (case result of Left Startup.DatabaseInUse -> before == after; _ -> False)

testDamagedCatalog :: IO ()
testDamagedCatalog = do
    (fs, _) <- Simulated.newSimulatedFS
    _ <- Startup.create fs walDir WAL.defaultConfig pid identity
    let path = FS.root FS.</> either error id (FS.fileName "catalog") FS.</> either error id (FS.fileName "catalog.dat")
    FS.withFile fs path FS.ReadWrite $ \f -> do
        FS.writeAt fs f (FS.Offset 4096) "bad"
        FS.syncFile fs f
    result <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either SomeException Startup.Summary)
    check "empty replay validates untouched catalog" (either (const True) (const False) result)

testFailures :: IO ()
testFailures = forM_ [3, 5, 6, 7] $ \failure -> do
    (fs, control) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    history fs (Startup.catalog created)
    count <- IORef.newIORef (0 :: Int)
    let failing =
            fs
                { FS.syncFile = \file -> do
                    n <- IORef.atomicModifyIORef' count (\i -> let j = i + 1 in (j, j))
                    if n == failure
                        then throwIO (FS.FSException "syncFile" Nothing FS.OtherIOError "test failure")
                        else FS.syncFile fs file
                }
    result <- try (Startup.open failing walDir WAL.defaultConfig pid) :: IO (Either SomeException Startup.Summary)
    check "startup failure propagates" (either (const True) (const False) result)
    Simulated.injectFault control "listDirectory" 1 (Simulated.CrashBefore Simulated.PowerLoss)
    _ <- try (FS.listDirectory fs FS.root) :: IO (Either SomeException [FS.FileName])
    Simulated.restart control
    scan <- Metadata.inspectReclamation fs
    check "failed replay does not advance persisted frontier" (Metadata.scanCovered scan == WSID 0)
    recovered <- Startup.open fs walDir WAL.defaultConfig pid
    check "retry finishes whole span" (Startup.persisted recovered == WSID 3)

testRepeatedCrashes :: IO ()
testRepeatedCrashes = do
    (fs, control) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    history fs (Startup.catalog created)
    forM_ [3, 5, 7] $ \n -> do
        Simulated.injectFault control "syncFile" n (Simulated.CrashAfter Simulated.PowerLoss)
        failed <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either SomeException Startup.Summary)
        check "crash interrupted startup" (either (const True) (const False) failed)
        Simulated.restart control
        scan <- Metadata.inspectReclamation fs
        check "crash leaves an all-or-nothing frontier" (Metadata.scanCovered scan `elem` [WSID 0, WSID 3])
    final <- Startup.open fs walDir WAL.defaultConfig pid
    check "repeated crashes converge" (Startup.persisted final == WSID 3)

testMalformed :: IO ()
testMalformed = do
    (fs, _) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    history fs (Startup.catalog created)
    recovered <- Startup.open fs walDir WAL.defaultConfig pid
    FS.withExclusiveLock fs (FS.root FS.</> either error id (FS.fileName "db.lock")) $ \_ -> do
        service <- WAL.start fs walDir WAL.defaultConfig (const (fail "unexpected replay")) (const (fail "unexpected barrier"))
        let wal = Service.handle service
        bracket ((,) wal <$> startWorkers service) stopWorkers $ \_ -> do
            result <- WAL.submit wal 10 (const (ByteString.pack [3, 98, 97, 100])) (const (pure ()))
            check "malformed record admitted" (result == WAL.Submitted (WSID 4))
            done <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitDurable wal (WSID 4)))
            check "malformed record durable" (done == Just ())
    result <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either SomeException Startup.Summary)
    check "malformed Cell data rejected" (either (const True) (const False) result)
    scan <- Metadata.inspectReclamation fs
    check "malformed payload did not advance frontier" (Metadata.scanCovered scan == Startup.persisted recovered)

testLinux :: IO ()
testLinux = do
    temp <- Directory.getTemporaryDirectory
    process <- Process.getProcessID
    let path = temp FilePath.</> ("convent-startup-test-" ++ show process)
    bracket (Directory.createDirectory path >> pure path) Directory.removePathForcibly $ \dir -> do
        fs <- Linux.newLinuxFS dir
        created <- Startup.create fs walDir WAL.defaultConfig pid identity
        history fs (Startup.catalog created)
        reopened <- Startup.open fs walDir WAL.defaultConfig pid
        check "Linux recovery" (Startup.persisted reopened == WSID 3)

testDelete :: IO ()
testDelete = do
    (fs, _) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    history fs (Startup.catalog created)
    before <- Startup.open fs walDir WAL.defaultConfig pid
    desc <- maybe (fail "missing A") pure (Catalog.retainedLookup 10 (Startup.catalog before))
    bound <- right (Cell.binding (Startup.databaseIdentity before) desc)
    newValue <- right (Cell.snapshot 2 "before deletion")
    let encoded = encodeValue (changeCodec (Cell.codecs (WSID 1))) (Cell.change (WSID 1) newValue)
    dataRecord <- right (Content.encode 10 (WSID 4) (Content.Data encoded))
    plan <- right (Catalog.prepareDelete 10 (Startup.catalog before))
    (deleteRecord, _, _) <- right (Catalog.materialize (WSID 5) plan)
    FS.withExclusiveLock fs (FS.root FS.</> either error id (FS.fileName "db.lock")) $ \_ -> do
        service <- WAL.start fs walDir WAL.defaultConfig (const (fail "unexpected replay")) (const (fail "unexpected barrier"))
        let wal = Service.handle service
        bracket ((,) wal <$> startWorkers service) stopWorkers $ \_ -> do
            update <- WAL.submit wal 10 (const dataRecord) (const (pure ()))
            delete <- WAL.submit wal 10 (const deleteRecord) (const (pure ()))
            check "update and delete admitted" (update == WAL.Submitted (WSID 4) && delete == WAL.Submitted (WSID 5))
            done <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitDurable wal (WSID 5)))
            check "delete history durable" (done == Just ())
    seen <- IORef.newIORef Nothing
    let tracing =
            fs
                { FS.removeFile = \path -> do
                    case reverse (FS.pathComponents path) of
                        name : _ | FS.fileNameString name == "state.dat" -> Cell.open fs bound >>= IORef.writeIORef seen . Just
                        _ -> pure ()
                    FS.removeFile fs path
                }
    let failingCleanup =
            tracing
                { FS.removeFile = \path ->
                    case reverse (FS.pathComponents path) of
                        name : _ | FS.fileNameString name == "state.dat" -> do
                            Cell.open fs bound >>= IORef.writeIORef seen . Just
                            throwIO (FS.FSException "removeFile" (Just path) FS.OtherIOError "cleanup failure")
                        _ -> FS.removeFile tracing path
                }
    failure <- try (Startup.open failingCleanup walDir WAL.defaultConfig pid) :: IO (Either SomeException Startup.Summary)
    check "failed cleanup blocks access" (either (const True) (const False) failure)
    scan <- Metadata.inspectReclamation fs
    check "cleanup may fail after persisted frontier advances" (Metadata.scanCovered scan == WSID 5)
    installed <- IORef.readIORef seen
    check "updated value installed before cleanup" (installed == Just newValue)
    after <- Startup.open tracing walDir WAL.defaultConfig pid
    check "deletion covered at equality" (Startup.persisted after == WSID 5)
    case Catalog.retainedLookup 10 (Startup.catalog after) of
        Just d -> check "tombstone retained" (descriptorState d == Tombstone (WSID 5))
        Nothing -> fail "tombstone disappeared"
    missing <- try (Cell.open fs bound) :: IO (Either SomeException Cell.Snapshot)
    check "physical Cell removed" (either (const True) (const False) missing)
    again <- Startup.open fs walDir WAL.defaultConfig pid
    check "cleanup is idempotent" (Startup.persisted again == WSID 5)

testDataAlone :: IO ()
testDataAlone = forM_ [False, True] $ \corrupt -> do
    (fs, _) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    history fs (Startup.catalog created)
    before <- Startup.open fs walDir WAL.defaultConfig pid
    desc <- maybe (fail "missing A") pure (Catalog.retainedLookup 10 (Startup.catalog before))
    bound <- right (Cell.binding (Startup.databaseIdentity before) desc)
    let unitFile = foldl (FS.</>) FS.root (map (either error id . FS.fileName) ["su", "000000000000000a", "state.dat"])
    if corrupt
        then FS.withFile fs unitFile FS.ReadWrite $ \file -> do
            FS.writeAt fs file (FS.Offset 0) "corrupt"
            FS.syncFile fs file
        else FS.removeFile fs unitFile
    value <- right (Cell.snapshot 9 "full replacement")
    let body = encodeValue (changeCodec (Cell.codecs (WSID 1))) (Cell.change (WSID 1) value)
    content <- right (Content.encode 10 (WSID 4) (Content.Data body))
    FS.withExclusiveLock fs (FS.root FS.</> either error id (FS.fileName "db.lock")) $ \_ -> do
        service <- WAL.start fs walDir WAL.defaultConfig (const (fail "unexpected replay")) (const (fail "unexpected barrier"))
        let wal = Service.handle service
        bracket ((,) wal <$> startWorkers service) stopWorkers $ \_ -> do
            result <- WAL.submit wal 10 (const content) (const (pure ()))
            check "replacement admitted" (result == WAL.Submitted (WSID 4))
            done <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitDurable wal (WSID 4)))
            check "replacement durable" (done == Just ())
    recovered <- Startup.open fs walDir WAL.defaultConfig pid
    actual <- Cell.open fs bound
    check "DATA restores missing or corrupt file" (Startup.persisted recovered == WSID 4 && actual == value)

testGrowthRepair :: IO ()
testGrowthRepair = do
    (fs, _) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    FS.withExclusiveLock fs (FS.root FS.</> either error id (FS.fileName "db.lock")) $ \_ -> do
        service <- WAL.start fs walDir WAL.defaultConfig (const (fail "unexpected replay")) (const (fail "unexpected barrier"))
        let wal = Service.handle service
        bracket ((,) wal <$> startWorkers service) stopWorkers $ \_ -> do
            foldM_ (submitCreate wal) (Startup.catalog created) [1 .. 64]
            done <- Timeout.timeout 10000000 (STM.atomically (WAL.awaitDurable wal (WSID 64)))
            check "growth history durable" (done == Just ())
    let path = FS.root FS.</> either error id (FS.fileName "catalog") FS.</> either error id (FS.fileName "catalog.dat")
    FS.withFile fs path FS.ReadWrite $ \f -> do
        FS.writeAt fs f (FS.Offset 0) "torn meta"
        FS.writeAt fs f (FS.Offset 4096) "torn descriptor"
        FS.writeAt fs f (FS.Offset 8192) "torn growth"
        FS.syncFile fs f
    recovered <- Startup.open fs walDir WAL.defaultConfig pid
    check "growth repairs META and descriptor images" (Startup.persisted recovered == WSID 64 && all (\suid -> case Catalog.retainedLookup suid (Startup.catalog recovered) of Just _ -> True; _ -> False) [1 .. 64])
    value <- right (Cell.snapshot 1 "untouched page test")
    let body = encodeValue (changeCodec (Cell.codecs (WSID 1))) (Cell.change (WSID 1) value)
    bytes <- right (Content.encode 1 (WSID 65) (Content.Data body))
    withWal fs $ \wal -> do
        submitted <- WAL.submit wal 1 (const bytes) (const (pure ()))
        check "untouched page update admitted" (submitted == WAL.Submitted (WSID 65))
        durable wal (WSID 65)
    FS.withFile fs path FS.ReadWrite $ \file -> do
        FS.writeAt fs file (FS.Offset 8192) "corrupt untouched"
        FS.syncFile fs file
    failed <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either SomeException Startup.Summary)
    scan <- Metadata.inspectReclamation fs
    check "damaged untouched page blocks replay" (either (const True) (const False) failed && Metadata.scanCovered scan == WSID 64)
  where
    submitCreate wal root suid = do
        plan <- right (Catalog.prepareCreate suid 1 1 "initial" root)
        (bytes, next, _) <- right (Catalog.materialize (WSID suid) plan)
        submitted <- WAL.submit wal suid (const bytes) (const (pure ()))
        check "growth create admitted" (submitted == WAL.Submitted (WSID suid))
        pure next

testReuse :: IO ()
testReuse = do
    (fs, _) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    withWal fs $ \wal -> do
        foldM_ (submitCreate wal) (Startup.catalog created) [1 .. 63]
        durable wal (WSID 63)
    filled <- Startup.open fs walDir WAL.defaultConfig pid
    plan <- right (Catalog.prepareDelete 1 (Startup.catalog filled))
    (deleteBytes, _, _) <- right (Catalog.materialize (WSID 64) plan)
    withWal fs $ \wal -> do
        result <- WAL.submit wal 1 (const deleteBytes) (const (pure ()))
        check "reuse delete admitted" (result == WAL.Submitted (WSID 64))
        durable wal (WSID 64)
    deleted <- Startup.open fs walDir WAL.defaultConfig pid
    replacement <- right (Catalog.prepareCreate 100 1 1 "replacement" (Startup.catalog deleted))
    (bytes, _, content) <- right (Catalog.materialize (WSID 65) replacement)
    check "reused same descriptor slot" (case content of Create (CatalogCreate slot page _) _ -> slot == 0 && Page.pageId page == 1; _ -> False)
    withWal fs $ \wal -> do
        result <- WAL.submit wal 100 (const bytes) (const (pure ()))
        check "replacement admitted" (result == WAL.Submitted (WSID 65))
        durable wal (WSID 65)
    recovered <- Startup.open fs walDir WAL.defaultConfig pid
    check "replacement persisted" (Startup.persisted recovered == WSID 65 && case Catalog.retainedLookup 1 (Startup.catalog recovered) of Nothing -> True; _ -> False)
    desc <- maybe (fail "replacement missing") pure (Catalog.retainedLookup 100 (Startup.catalog recovered))
    bound <- right (Cell.binding (Startup.databaseIdentity recovered) desc)
    value <- Cell.open fs bound
    check "replacement value" (Cell.snapshotVersion value == 0 && Cell.snapshotBytes value == "replacement")
  where
    submitCreate wal root suid = do
        plan <- right (Catalog.prepareCreate suid 1 1 "initial" root)
        (bytes, next, _) <- right (Catalog.materialize (WSID suid) plan)
        result <- WAL.submit wal suid (const bytes) (const (pure ()))
        check "fill create admitted" (result == WAL.Submitted (WSID suid))
        pure next

withWal :: FS.FS f -> (WAL.WAL -> IO a) -> IO a
withWal fs action = FS.withExclusiveLock fs (FS.root FS.</> either error id (FS.fileName "db.lock")) $ \_ -> do
    service <- WAL.start fs walDir WAL.defaultConfig (const (fail "unexpected replay")) (const (fail "unexpected barrier"))
    let wal = Service.handle service
    bracket ((,) wal <$> startWorkers service) stopWorkers (const (action wal))

durable :: WAL.WAL -> WSID -> IO ()
durable wal wsid = do
    done <- Timeout.timeout 10000000 (STM.atomically (WAL.awaitDurable wal wsid))
    check "WAL record durable" (done == Just ())

testCreationFailures :: IO ()
testCreationFailures = do
    (incomplete, fault) <- Simulated.newSimulatedFS
    Simulated.injectFault fault "syncFile" 1 (Simulated.Fail FS.OtherIOError)
    failed <- try (Startup.create incomplete walDir WAL.defaultConfig pid identity) :: IO (Either SomeException Startup.Summary)
    check "creation failure propagated" (either (const True) (const False) failed)
    names <- FS.listDirectory incomplete FS.root
    retry <- try (Startup.create incomplete walDir WAL.defaultConfig pid identity) :: IO (Either SomeException Startup.Summary)
    after <- FS.listDirectory incomplete FS.root
    check "incomplete root preserved" (either (const True) (const False) retry && names == after)
    (ack, control) <- Simulated.newSimulatedFS
    Simulated.injectFault control "renameFile" 1 (Simulated.CrashAfter Simulated.PowerLoss)
    result <- try (Startup.create ack walDir WAL.defaultConfig pid identity) :: IO (Either SomeException Startup.Summary)
    check "bootstrap acknowledgement lost" (either (const True) (const False) result)
    Simulated.restart control
    exists <- try (Startup.create ack walDir WAL.defaultConfig pid identity) :: IO (Either SomeException Startup.Summary)
    check "lost acknowledgement prevents recreating" (either (const True) (const False) exists)
    opened <- Startup.open ack walDir WAL.defaultConfig pid
    check "lost acknowledgement opens existing database" (Startup.persisted opened == WSID 0)
    let bootstrap = FS.root FS.</> either error id (FS.fileName "bootstrap.dat")
        reclamation = FS.root FS.</> either error id (FS.fileName "reclamation.dat")
    FS.withFile ack bootstrap FS.ReadWrite $ \file -> do
        FS.writeAt ack file (FS.Offset 0) "invalid"
        FS.syncFile ack file
    before <- FS.readEntireFile ack reclamation
    corrupt <- try (Startup.open ack walDir WAL.defaultConfig pid) :: IO (Either SomeException Startup.Summary)
    afterReclamation <- FS.readEntireFile ack reclamation
    check "invalid bootstrap fails before recovery" (either (const True) (const False) corrupt && before == afterReclamation)

testUnknownType :: IO ()
testUnknownType = do
    (fs, _) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    plan <- right (Catalog.prepareCreate 10 2 1 "unknown implementation" (Startup.catalog created))
    (bytes, _, _) <- right (Catalog.materialize (WSID 1) plan)
    withWal fs $ \wal -> do
        submitted <- WAL.submit wal 10 (const bytes) (const (pure ()))
        check "unknown type admitted into WAL" (submitted == WAL.Submitted (WSID 1))
        durable wal (WSID 1)
    failed <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either SomeException Startup.Summary)
    scan <- Metadata.inspectReclamation fs
    check "unknown required implementation blocks recovery" (either (const True) (const False) failed && Metadata.scanCovered scan == WSID 0)

testBarrier :: IO ()
testBarrier = do
    (fs, _) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    history fs (Startup.catalog created)
    count <- IORef.newIORef (0 :: Int)
    reached <- MVar.newEmptyMVar
    release <- MVar.newEmptyMVar
    finished <- MVar.newEmptyMVar
    let held =
            fs
                { FS.syncFile = \file -> do
                    n <- IORef.atomicModifyIORef' count (\i -> let j = i + 1 in (j, j))
                    when (n == 6) (MVar.putMVar reached () >> MVar.takeMVar release)
                    FS.syncFile fs file
                }
    bracket
        (forkFinally (Startup.open held walDir WAL.defaultConfig pid) (MVar.putMVar finished))
        (\thread -> killThread thread >> MVar.readMVar finished >> pure ())
        ( \_ -> do
            started <- Timeout.timeout 5000000 (MVar.takeMVar reached)
            check "final Cell sync reached" (started == Just ())
            scan <- Metadata.inspectReclamation fs
            check "frontier waits for final Cell" (Metadata.scanCovered scan == WSID 0)
            blocked <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either Startup.StartupError Startup.Summary)
            check "database inaccessible during replay" (case blocked of Left Startup.DatabaseInUse -> True; _ -> False)
            MVar.putMVar release ()
            result <- Timeout.timeout 5000000 (MVar.readMVar finished)
            check "replay completes after final Cell sync" (case result of Just (Right summary) -> Startup.persisted summary == WSID 3; _ -> False)
        )

testCreationMismatch :: IO ()
testCreationMismatch = do
    (fs, _) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    history fs (Startup.catalog created)
    _ <- Startup.open fs walDir WAL.defaultConfig pid
    value <- right (Cell.snapshot 3 "wrong identity")
    let body = encodeValue (changeCodec (Cell.codecs (WSID 2))) (Cell.change (WSID 2) value)
    bytes <- right (Content.encode 10 (WSID 4) (Content.Data body))
    withWal fs $ \wal -> do
        result <- WAL.submit wal 10 (const bytes) (const (pure ()))
        check "mismatched DATA admitted" (result == WAL.Submitted (WSID 4))
        durable wal (WSID 4)
    failed <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either SomeException Startup.Summary)
    scan <- Metadata.inspectReclamation fs
    check "creation mismatch blocks frontier" (either (const True) (const False) failed && Metadata.scanCovered scan == WSID 3)

testSeveralUpdates :: IO ()
testSeveralUpdates = do
    (fs, _) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    plan <- right (Catalog.prepareCreate 10 1 1 "initial" (Startup.catalog created))
    (createBytes, _, _) <- right (Catalog.materialize (WSID 1) plan)
    withWal fs $ \wal -> do
        createdResult <- WAL.submit wal 10 (const createBytes) (const (pure ()))
        check "multi-update CREATE admitted" (createdResult == WAL.Submitted (WSID 1))
        forM_ [1 .. 3] $ \version -> do
            value <- right (Cell.snapshot version (ByteString.singleton (fromIntegral version)))
            let wsid = WSID (version + 1)
                body = encodeValue (changeCodec (Cell.codecs (WSID 1))) (Cell.change (WSID 1) value)
            bytes <- right (Content.encode 10 wsid (Content.Data body))
            result <- WAL.submit wal 10 (const bytes) (const (pure ()))
            check "multi-update DATA admitted" (result == WAL.Submitted wsid)
        durable wal (WSID 4)
    recovered <- Startup.open fs walDir WAL.defaultConfig pid
    desc <- maybe (fail "multi-update Cell missing") pure (Catalog.retainedLookup 10 (Startup.catalog recovered))
    bound <- right (Cell.binding (Startup.databaseIdentity recovered) desc)
    value <- Cell.open fs bound
    check "latest of several DATA images wins" (Startup.persisted recovered == WSID 4 && Cell.snapshotVersion value == 3 && Cell.snapshotBytes value == ByteString.singleton 3)
