{-# LANGUAGE OverloadedStrings #-}

module Main (main) where

import Control.Concurrent (ThreadId, forkFinally, forkIO, forkIOWithUnmask, killThread, yield)
import Control.Concurrent.MVar qualified as MVar
import Control.Concurrent.STM qualified as STM
import Control.Exception (SomeException, bracket, finally, mask, onException, throwIO, try, uninterruptibleMask_)
import Control.Monad (foldM_, forM_, unless, when)
import ConventDB.CRC32C qualified as CRC32C
import ConventDB.Catalog qualified as Catalog
import ConventDB.Catalog.Page (Descriptor (descriptorState), SlotState (Tombstone))
import ConventDB.Catalog.Page qualified as Page
import ConventDB.Catalog.Store qualified as CatalogStore
import ConventDB.Cell qualified as Cell
import ConventDB.FS qualified as FS
import ConventDB.FS.Linux qualified as Linux
import ConventDB.FS.Simulated qualified as Simulated
import ConventDB.Metadata qualified as Metadata
import ConventDB.Runtime qualified as Runtime
import ConventDB.Service qualified as Service
import ConventDB.Startup qualified as Startup
import ConventDB.Storage.Content (CatalogCreate (CatalogCreate), Codec (encodeValue), Content (Create), StorageCodecs (changeCodec))
import ConventDB.Storage.Content qualified as Content
import ConventDB.WAL qualified as WAL
import ConventDB.WSID (WSID (WSID))
import Data.Bits (shiftR)
import Data.ByteString qualified as ByteString
import Data.IORef qualified as IORef
import Data.Maybe (isNothing)
import GHC.Conc qualified as Conc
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
startWorkers service = startWorkersWith (Service.workers service) (pure ())

type Workers = [(ThreadId, MVar.MVar (Either SomeException ()))]

-- All workers used here are cooperative: cancellation must finish before the
-- enclosing simulated filesystem and its lock can be handed to another run.
cancelWorkers :: Workers -> IO ()
cancelWorkers workers = uninterruptibleMask_ $ do
    mapM_ (killThread . fst) workers
    mapM_ (MVar.readMVar . snd) workers

startWorkersWith :: [Service.Worker] -> IO () -> IO Workers
startWorkersWith actions afterLaunch = mask $ \restore -> do
    started <- IORef.newIORef []
    let launch worker = do
            done <- MVar.newEmptyMVar
            thread <- forkIOWithUnmask $ \unmask -> do
                result <- try (unmask (Service.runWorker worker))
                MVar.putMVar done result
            IORef.modifyIORef' started ((thread, done) :)
            restore afterLaunch
        cancel = IORef.readIORef started >>= cancelWorkers
    mapM_ launch actions `onException` cancel
    IORef.readIORef started

stopWorkersWith :: IO () -> Workers -> IO ()
stopWorkersWith stop workers = mask $ \restore -> do
    outcome <- try $ restore $ do
        stopped <- Timeout.timeout 5000000 stop
        when (isNothing stopped) (fail "workers did not stop")
        joined <- Timeout.timeout 5000000 (mapM (MVar.readMVar . snd) workers)
        check "workers stopped and joined" (maybe False (all (either (const False) (const True))) joined)
    case outcome of
        Left e -> cancelWorkers workers >> throwIO (e :: SomeException)
        Right () -> pure ()

stopWorkers :: (WAL.WAL, Workers) -> IO ()
stopWorkers (wal, workers) = stopWorkersWith (STM.atomically (WAL.requestStop wal) >> STM.atomically (WAL.awaitStopped wal)) workers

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
    failed <- try (Startup.create fs walDir WAL.defaultConfig pid (fail "identity requested on retry")) :: IO (Either Startup.StartupError Startup.Summary)
    check "cannot recreate" (case failed of Left Startup.DatabaseAlreadyExists -> True; _ -> False)
    testLock fs
    testCreationFailures
    testMissingRoots
    testDamagedCatalog
    testFailures
    testFinalSyncFailure
    testBarrier
    testCancelledStartup
    testPartialWorkerStartup
    testWorkerJoinCancellation
    testUncertainForce
    testRepeatedCrashes
    testMalformed
    testCreationMismatch
    testContradictoryDelete
    testUnknownType
    testDelete
    testDataAlone
    testSeveralUpdates
    testGrowthRepair
    testGrowthBoundary
    testReuse
    testLinux
    testLiveSession
    putStrLn "startup integration passed"

testLiveSession :: IO ()
testLiveSession = do
    (fs, _) <- Simulated.newSimulatedFS
    session <- Runtime.create fs walDir WAL.defaultConfig pid identity
    summary <- STM.atomically (Runtime.readSummary session)
    check "live empty frontier" (Startup.persisted summary == WSID 0)
    let lockPath = FS.root FS.</> either error id (FS.fileName "db.lock")
    before <- FS.readEntireFile fs lockPath
    contention <- try (Startup.open fs walDir WAL.defaultConfig (pure "other")) :: IO (Either Startup.StartupError Startup.Summary)
    after <- FS.readEntireFile fs lockPath
    check "live session retains lock and PID" (case contention of Left Startup.DatabaseInUse -> before == after; _ -> False)
    closeA <- MVar.newEmptyMVar
    closeB <- MVar.newEmptyMVar
    _ <- forkFinally (Runtime.close session) (MVar.putMVar closeA)
    _ <- forkFinally (Runtime.close session) (MVar.putMVar closeB)
    joined <- Timeout.timeout 5000000 ((,) <$> MVar.takeMVar closeA <*> MVar.takeMVar closeB)
    check "concurrent close completes" (case joined of Just (Right (), Right ()) -> True; _ -> False)
    reopened <- Runtime.open fs walDir WAL.defaultConfig pid
    Runtime.close reopened
    startup <- Startup.open fs walDir WAL.defaultConfig pid
    check "ownership released after close" (Startup.persisted startup == WSID 0)

testLock :: FS.FS f -> IO ()
testLock fs = do
    let lockPath = FS.root FS.</> either error id (FS.fileName "db.lock")
    FS.withExclusiveLock fs lockPath $ \_ -> do
        before <- FS.readEntireFile fs lockPath
        result <- try (Startup.open fs walDir WAL.defaultConfig (pure "different PID")) :: IO (Either Startup.StartupError Startup.Summary)
        after <- FS.readEntireFile fs lockPath
        check "lock contention preserves PID" (case result of Left Startup.DatabaseInUse -> before == after; _ -> False)

testMissingRoots :: IO ()
testMissingRoots = forM_ ["catalog", "su", "wal"] $ \name -> do
    (fs, _) <- Simulated.newSimulatedFS
    _ <- Startup.create fs walDir WAL.defaultConfig pid identity
    let dir = FS.root FS.</> either error id (FS.fileName name)
        reclamation = FS.root FS.</> either error id (FS.fileName "reclamation.dat")
    before <- FS.readEntireFile fs reclamation
    contents <- FS.listDirectory fs dir
    forM_ contents (FS.removeFile fs . (dir FS.</>))
    FS.removeDirectory fs dir
    failed <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either FS.FSException Startup.Summary)
    after <- FS.readEntireFile fs reclamation
    check "missing required root fails before recovery" (case failed of Left e -> FS.fsError e == FS.NotFound && before == after; _ -> False)

testDamagedCatalog :: IO ()
testDamagedCatalog = do
    (fs, _) <- Simulated.newSimulatedFS
    _ <- Startup.create fs walDir WAL.defaultConfig pid identity
    let path = FS.root FS.</> either error id (FS.fileName "catalog") FS.</> either error id (FS.fileName "catalog.dat")
    FS.withFile fs path FS.ReadWrite $ \f -> do
        FS.writeAt fs f (FS.Offset 4096) "bad"
        FS.syncFile fs f
    result <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either CatalogStore.CatalogError Startup.Summary)
    scan <- Metadata.inspectReclamation fs
    check "empty replay validates untouched catalog" (case result of Left (CatalogStore.CatalogError "bad descriptor checksum") -> Metadata.scanCovered scan == WSID 0; _ -> False)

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

data CrashPhase = CatalogSecond | CellA | Force deriving (Eq)

crashAtPhase :: FS.FS Simulated.SimFile -> Simulated.SimControl -> CrashPhase -> Bool -> Simulated.CrashKind -> IO (FS.FS Simulated.SimFile, IORef.IORef Int)
crashAtPhase fs control phase before kind = do
    paths <- IORef.newIORef []
    catalogSyncs <- IORef.newIORef (0 :: Int)
    forceWritten <- IORef.newIORef False
    hits <- IORef.newIORef (0 :: Int)
    let path parts = foldl (FS.</>) FS.root (map (either error id . FS.fileName) parts)
        catalog = path ["catalog", "catalog.dat"]
        cellA = path ["su", "000000000000000a", "state.dat"]
        metadata = path ["reclamation.dat"]
        crashing =
            fs
                { FS.openFile = \name mode -> do
                    file <- FS.openFile fs name mode
                    IORef.modifyIORef' paths ((file, name) :)
                    pure file
                , FS.closeFile = \file -> do
                    IORef.modifyIORef' paths (filter ((/= file) . fst))
                    FS.closeFile fs file
                , FS.writeAt = \file offset bytes -> do
                    FS.writeAt fs file offset bytes
                    name <- lookup file <$> IORef.readIORef paths
                    when (name == Just metadata && offset > FS.Offset 0) (IORef.writeIORef forceWritten True)
                , FS.syncFile = \file -> do
                    name <- lookup file <$> IORef.readIORef paths
                    n <- if name == Just catalog then IORef.atomicModifyIORef' catalogSyncs (\i -> (i + 1, i + 1)) else pure 0
                    written <- IORef.readIORef forceWritten
                    let target = case phase of
                            CatalogSecond -> name == Just catalog && n == 2
                            CellA -> name == Just cellA
                            Force -> name == Just metadata && written
                    when target $ do
                        IORef.modifyIORef' hits (+ 1)
                        Simulated.injectFault control "syncFile" 1 (if before then Simulated.CrashBefore kind else Simulated.CrashAfter kind)
                    FS.syncFile fs file
                }
    pure (crashing, hits)

testUncertainForce :: IO ()
testUncertainForce = do
    (fs, control) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    history fs (Startup.catalog created)
    (crashing, hits) <- crashAtPhase fs control Force True Simulated.ProcessCrash
    failed <- try (Startup.open crashing walDir WAL.defaultConfig pid) :: IO (Either Simulated.SimCrash Startup.Summary)
    count <- IORef.readIORef hits
    check "process crash before force sync" (count == 1 && case failed of Left (Simulated.SimCrash Simulated.ProcessCrash) -> True; _ -> False)
    Simulated.restart control
    scan <- Metadata.inspectReclamation fs
    check "complete force append survives process crash" (Metadata.scanCovered scan == WSID 3)
    recovered <- Startup.open fs walDir WAL.defaultConfig pid
    check "uncertain force opens at durable frontier" (Startup.persisted recovered == WSID 3)
    checkSnapshots fs recovered

testRepeatedCrashes :: IO ()
testRepeatedCrashes = do
    (fs, control) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    history fs (Startup.catalog created)
    forM_ [(CatalogSecond, False, WSID 0), (CellA, False, WSID 0), (Force, True, WSID 0), (Force, False, WSID 3)] $ \(phase, before, expected) -> do
        (crashing, hits) <- crashAtPhase fs control phase before Simulated.PowerLoss
        failed <- try (Startup.open crashing walDir WAL.defaultConfig pid) :: IO (Either Simulated.SimCrash Startup.Summary)
        count <- IORef.readIORef hits
        check "crash interrupted intended phase" (count == 1 && case failed of Left (Simulated.SimCrash Simulated.PowerLoss) -> True; _ -> False)
        Simulated.restart control
        scan <- Metadata.inspectReclamation fs
        check "crash leaves phase-appropriate frontier" (Metadata.scanCovered scan == expected)
    final <- Startup.open fs walDir WAL.defaultConfig pid
    check "repeated crashes converge" (Startup.persisted final == WSID 3)
    forM_ [(10, 1, "updated A"), (20, 0, "initial B")] $ \(suid, version, bytes) -> do
        descriptor <- maybe (fail "repeated crash binding missing") pure (Catalog.retainedLookup suid (Startup.catalog final))
        binding <- right (Cell.binding (Startup.databaseIdentity final) descriptor)
        value <- Cell.open fs binding
        check "repeated crash snapshot" (Cell.snapshotVersion value == version && Cell.snapshotBytes value == bytes)
    let reclamation = FS.root FS.</> either error id (FS.fileName "reclamation.dat")
    before <- FS.readEntireFile fs reclamation
    _ <- Startup.open fs walDir WAL.defaultConfig pid
    after <- FS.readEntireFile fs reclamation
    check "repeated open preserves metadata bytes" (before == after)
    value <- right (Cell.snapshot 2 "next")
    let body = encodeValue (changeCodec (Cell.codecs (WSID 1))) (Cell.change (WSID 1) value)
    bytes <- right (Content.encode 10 (WSID 4) (Content.Data body))
    withWal fs $ \wal -> do
        submitted <- WAL.submit wal 10 (const bytes) (const (pure ()))
        check "WAL continues after recovered span" (submitted == WAL.Submitted (WSID 4))
        durable wal (WSID 4)

testFinalSyncFailure :: IO ()
testFinalSyncFailure = do
    (fs, control) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    history fs (Startup.catalog created)
    paths <- IORef.newIORef []
    reached <- IORef.newIORef False
    let targetPath = foldl (FS.</>) FS.root (map (either error id . FS.fileName) ["su", "0000000000000014", "state.dat"])
        failing =
            fs
                { FS.openFile = \path mode -> do
                    file <- FS.openFile fs path mode
                    IORef.modifyIORef' paths ((file, path) :)
                    pure file
                , FS.closeFile = \file -> do
                    IORef.modifyIORef' paths (filter ((/= file) . fst))
                    FS.closeFile fs file
                , FS.syncFile = \file -> do
                    path <- lookup file <$> IORef.readIORef paths
                    if path == Just targetPath
                        then do
                            IORef.writeIORef reached True
                            throwIO (FS.FSException "syncFile" path FS.OtherIOError "final Cell sync failure")
                        else FS.syncFile fs file
                }
    result <- try (Startup.open failing walDir WAL.defaultConfig pid) :: IO (Either FS.FSException Startup.Summary)
    hit <- IORef.readIORef reached
    check "final Cell sync failure propagated" (hit && case result of Left e -> FS.fsDiagnostic e == "final Cell sync failure"; _ -> False)
    Simulated.injectFault control "listDirectory" 1 (Simulated.CrashBefore Simulated.PowerLoss)
    _ <- try (FS.listDirectory fs FS.root) :: IO (Either SomeException [FS.FileName])
    Simulated.restart control
    scan <- Metadata.inspectReclamation fs
    check "failed final Cell sync leaves old frontier" (Metadata.scanCovered scan == WSID 0)
    recovered <- Startup.open fs walDir WAL.defaultConfig pid
    check "final Cell sync failure retries" (Startup.persisted recovered == WSID 3)
    checkSnapshots fs recovered

checkSnapshots :: FS.FS f -> Startup.Summary -> IO ()
checkSnapshots fs summary = forM_ [(10, 1, "updated A"), (20, 0, "initial B")] $ \(suid, version, bytes) -> do
    descriptor <- maybe (fail "recovered binding missing") pure (Catalog.retainedLookup suid (Startup.catalog summary))
    binding <- right (Cell.binding (Startup.databaseIdentity summary) descriptor)
    value <- Cell.open fs binding
    check "recovered snapshot" (Cell.snapshotVersion value == version && Cell.snapshotBytes value == bytes)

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
    result <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either Startup.StartupError Startup.Summary)
    check "malformed Cell data rejected" (case result of Left (Startup.StartupError "truncated Cell DATA") -> True; _ -> False)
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
        expectedIdentity <- identity >>= right . Metadata.identity
        check "Linux identity" (Startup.databaseIdentity reopened == expectedIdentity)
        forM_ [(10, 1, "updated A"), (20, 0, "initial B")] $ \(suid, version, bytes) -> do
            descriptor <- maybe (fail "Linux binding missing") pure (Catalog.retainedLookup suid (Startup.catalog reopened))
            binding <- right (Cell.binding (Startup.databaseIdentity reopened) descriptor)
            value <- Cell.open fs binding
            check "Linux recovered snapshot" (Cell.snapshotVersion value == version && Cell.snapshotBytes value == bytes)

testDelete :: IO ()
testDelete = do
    (fs, control) <- Simulated.newSimulatedFS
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
    liveFailure <- try (Runtime.open failingCleanup walDir WAL.defaultConfig pid) :: IO (Either SomeException Runtime.Session)
    check "failed cleanup blocks live access" (either (const True) (const False) liveFailure)
    scan <- Metadata.inspectReclamation fs
    check "cleanup may fail after persisted frontier advances" (Metadata.scanCovered scan == WSID 5)
    installed <- IORef.readIORef seen
    check "updated value installed before cleanup" (installed == Just newValue)
    removed <- IORef.newIORef False
    let crashAfterRemoval =
            fs
                { FS.removeFile = \path -> do
                    case reverse (FS.pathComponents path) of
                        name : _ | FS.fileNameString name == "state.dat" -> do
                            IORef.writeIORef removed True
                            Simulated.injectFault control "removeFile" 1 (Simulated.CrashAfter Simulated.PowerLoss)
                        _ -> pure ()
                    FS.removeFile fs path
                }
    crashed <- try (Startup.open crashAfterRemoval walDir WAL.defaultConfig pid) :: IO (Either Simulated.SimCrash Startup.Summary)
    wasRemoved <- IORef.readIORef removed
    check "crash after Cell removal occurred" (wasRemoved && case crashed of Left _ -> True; _ -> False)
    Simulated.restart control
    afterCrash <- Metadata.inspectReclamation fs
    check "removal crash retains covered deletion" (Metadata.scanCovered afterCrash == WSID 5)
    removedDirectory <- IORef.newIORef False
    let unitDir = foldl (FS.</>) FS.root (map (either error id . FS.fileName) ["su", "000000000000000a"])
        ambiguousRemoval =
            fs
                { FS.removeDirectory = \path -> do
                    FS.removeDirectory fs path
                    when (path == unitDir) $ do
                        IORef.writeIORef removedDirectory True
                        throwIO (FS.FSException "removeDirectory" (Just path) FS.OtherIOError "failure after visible removal")
                }
    ambiguous <- try (Startup.open ambiguousRemoval walDir WAL.defaultConfig pid) :: IO (Either FS.FSException Startup.Summary)
    directoryRemoved <- IORef.readIORef removedDirectory
    check "directory removal reported failure after mutation" (directoryRemoved && case ambiguous of Left e -> FS.fsDiagnostic e == "failure after visible removal"; _ -> False)
    afterDirectoryFailure <- Metadata.inspectReclamation fs
    check "directory removal failure retains coverage" (Metadata.scanCovered afterDirectoryFailure == WSID 5)
    after <- Startup.open fs walDir WAL.defaultConfig pid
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
    failed <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either CatalogStore.CatalogError Startup.Summary)
    scan <- Metadata.inspectReclamation fs
    check "damaged untouched page blocks replay" (case failed of Left (CatalogStore.CatalogError "bad descriptor checksum") -> Metadata.scanCovered scan == WSID 64; _ -> False)
  where
    submitCreate wal root suid = do
        plan <- right (Catalog.prepareCreate suid 1 1 "initial" root)
        (bytes, next, _) <- right (Catalog.materialize (WSID suid) plan)
        submitted <- WAL.submit wal suid (const bytes) (const (pure ()))
        check "growth create admitted" (submitted == WAL.Submitted (WSID suid))
        pure next

testGrowthBoundary :: IO ()
testGrowthBoundary = do
    (fs, control) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    withWal fs $ \wal -> do
        foldM_ (submitCreate wal) (Startup.catalog created) [1 .. 64]
        durable wal (WSID 64)
    paths <- IORef.newIORef []
    reached <- IORef.newIORef False
    let catalogPath = foldl (FS.</>) FS.root (map (either error id . FS.fileName) ["catalog", "catalog.dat"])
        crashing =
            fs
                { FS.openFile = \path mode -> do
                    file <- FS.openFile fs path mode
                    IORef.modifyIORef' paths ((file, path) :)
                    pure file
                , FS.closeFile = \file -> do
                    IORef.modifyIORef' paths (filter ((/= file) . fst))
                    FS.closeFile fs file
                , FS.writeAt = \file offset bytes -> do
                    FS.writeAt fs file offset bytes
                    path <- lookup file <$> IORef.readIORef paths
                    when (path == Just catalogPath && offset == FS.Offset 8192) $ do
                        IORef.writeIORef reached True
                        Simulated.injectFault control "listDirectory" 1 (Simulated.CrashBefore Simulated.ProcessCrash)
                        _ <- FS.listDirectory fs FS.root
                        pure ()
                }
    interrupted <- try (Startup.open crashing walDir WAL.defaultConfig pid) :: IO (Either Simulated.SimCrash Startup.Summary)
    hit <- IORef.readIORef reached
    check "growth descriptor written before process crash" (hit && case interrupted of Left _ -> True; _ -> False)
    Simulated.restart control
    scan <- Metadata.inspectReclamation fs
    check "growth crash keeps old frontier" (Metadata.scanCovered scan == WSID 0)
    recovered <- Startup.open fs walDir WAL.defaultConfig pid
    check "growth replay restores all bindings" (Startup.persisted recovered == WSID 64 && all (\suid -> case Catalog.retainedLookup suid (Startup.catalog recovered) of Just _ -> True; _ -> False) [1 .. 64])
    forM_ [1, 63, 64] $ \suid -> do
        descriptor <- maybe (fail "growth binding missing") pure (Catalog.retainedLookup suid (Startup.catalog recovered))
        binding <- right (Cell.binding (Startup.databaseIdentity recovered) descriptor)
        value <- Cell.open fs binding
        check "growth Cell snapshot" (Cell.snapshotVersion value == 0 && Cell.snapshotBytes value == "growth")
  where
    submitCreate wal root suid = do
        plan <- right (Catalog.prepareCreate suid 1 1 "growth" root)
        (bytes, next, _) <- right (Catalog.materialize (WSID suid) plan)
        submitted <- WAL.submit wal suid (const bytes) (const (pure ()))
        check "growth boundary create admitted" (submitted == WAL.Submitted (WSID suid))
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
    let unitDir = foldl (FS.</>) FS.root (map (either error id . FS.fileName) ["su", "0000000000000001"])
        unitFile = unitDir FS.</> either error id (FS.fileName "state.dat")
    baseline <- FS.readEntireFile fs unitFile
    FS.removeFile fs unitFile
    missing <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either FS.FSException Startup.Summary)
    oldFrontier <- Metadata.inspectReclamation fs
    check "DELETE requires its durable baseline" (case missing of Left e -> FS.fsError e == FS.NotFound && Metadata.scanCovered oldFrontier == WSID 63; _ -> False)
    FS.withFile fs unitFile FS.CreateNew $ \file -> do
        FS.writeAt fs file (FS.Offset 0) baseline
        FS.syncFile fs file
    FS.syncDirectory fs unitDir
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
    (empty, _) <- Simulated.newSimulatedFS
    missing <- try (Startup.open empty walDir WAL.defaultConfig pid) :: IO (Either FS.FSException Startup.Summary)
    check "missing bootstrap fails open" (case missing of Left e -> FS.fsError e == FS.NotFound; _ -> False)
    let path parts = foldl (FS.</>) FS.root (map (either error id . FS.fileName) parts)
    (overlap, _) <- Simulated.newSimulatedFS
    invalid <- try (Startup.create overlap (path ["bootstrap.dat.tmp.test"]) WAL.defaultConfig pid (fail "identity requested for overlap")) :: IO (Either Startup.StartupError Startup.Summary)
    check "reserved WAL name rejected" (case invalid of Left (Startup.StartupError "WAL directory overlaps a database structure") -> True; _ -> False)
    (nested, _) <- Simulated.newSimulatedFS
    let nestedWal = path ["dedicated", "wal"]
    _ <- Startup.create nested nestedWal WAL.defaultConfig pid identity
    reopenedNested <- Startup.open nested nestedWal WAL.defaultConfig pid
    check "nested WAL directory accepted" (Startup.persisted reopenedNested == WSID 0)
    (sentinelFs, _) <- Simulated.newSimulatedFS
    let sentinel = path ["sentinel"]
    FS.withFile sentinelFs sentinel FS.CreateNew $ \file -> FS.writeAt sentinelFs file (FS.Offset 0) "preserve"
    sentinelBefore <- FS.readEntireFile sentinelFs sentinel
    sentinelResult <- try (Startup.create sentinelFs walDir WAL.defaultConfig pid (fail "identity requested for sentinel")) :: IO (Either Startup.StartupError Startup.Summary)
    sentinelAfter <- FS.readEntireFile sentinelFs sentinel
    check "incomplete sentinel retained" (case sentinelResult of Left (Startup.StartupError "incomplete database creation") -> sentinelBefore == sentinelAfter; _ -> False)
    (incomplete, fault) <- Simulated.newSimulatedFS
    Simulated.injectFault fault "syncFile" 1 (Simulated.Fail FS.OtherIOError)
    failed <- try (Startup.create incomplete walDir WAL.defaultConfig pid identity) :: IO (Either SomeException Startup.Summary)
    check "creation failure propagated" (either (const True) (const False) failed)
    names <- FS.listDirectory incomplete FS.root
    retry <- try (Startup.create incomplete walDir WAL.defaultConfig pid (fail "identity requested for incomplete root")) :: IO (Either Startup.StartupError Startup.Summary)
    after <- FS.listDirectory incomplete FS.root
    check "incomplete root preserved" (case retry of Left (Startup.StartupError "incomplete database creation") -> names == after; _ -> False)
    (ack, control) <- Simulated.newSimulatedFS
    Simulated.injectFault control "renameFile" 1 (Simulated.CrashAfter Simulated.PowerLoss)
    result <- try (Startup.create ack walDir WAL.defaultConfig pid identity) :: IO (Either SomeException Startup.Summary)
    check "bootstrap acknowledgement lost" (either (const True) (const False) result)
    Simulated.restart control
    let bootstrap = FS.root FS.</> either error id (FS.fileName "bootstrap.dat")
        reclamation = FS.root FS.</> either error id (FS.fileName "reclamation.dat")
    bootstrapBeforeRetry <- FS.readEntireFile ack bootstrap
    reclamationBeforeRetry <- FS.readEntireFile ack reclamation
    exists <- try (Startup.create ack walDir WAL.defaultConfig pid (fail "identity requested after lost acknowledgement")) :: IO (Either Startup.StartupError Startup.Summary)
    check "lost acknowledgement prevents recreating" (case exists of Left Startup.DatabaseAlreadyExists -> True; _ -> False)
    bootstrapAfterRetry <- FS.readEntireFile ack bootstrap
    reclamationAfterRetry <- FS.readEntireFile ack reclamation
    check "creation retry preserves installed metadata" (bootstrapBeforeRetry == bootstrapAfterRetry && reclamationBeforeRetry == reclamationAfterRetry)
    opened <- Startup.open ack walDir WAL.defaultConfig pid
    expectedIdentity <- identity >>= right . Metadata.identity
    check "lost acknowledgement opens existing database" (Startup.persisted opened == WSID 0 && Startup.databaseIdentity opened == expectedIdentity)
    originalBootstrap <- FS.readEntireFile ack bootstrap
    FS.withFile ack bootstrap FS.ReadWrite $ \file -> do
        FS.writeAt ack file (FS.Offset 0) "invalid"
        FS.syncFile ack file
    before <- FS.readEntireFile ack reclamation
    corrupt <- try (Startup.open ack walDir WAL.defaultConfig pid) :: IO (Either SomeException Startup.Summary)
    corruptLive <- try (Runtime.open ack walDir WAL.defaultConfig pid) :: IO (Either SomeException Runtime.Session)
    corruptCreate <- try (Startup.create ack walDir WAL.defaultConfig pid (fail "identity requested for malformed bootstrap")) :: IO (Either Metadata.MetadataError Startup.Summary)
    afterReclamation <- FS.readEntireFile ack reclamation
    check "invalid bootstrap fails before recovery" (either (const True) (const False) corrupt && before == afterReclamation)
    check "invalid bootstrap blocks live access" (either (const True) (const False) corruptLive)
    check "invalid bootstrap is not already-created" (case corruptCreate of Left Metadata.InvalidBootstrap -> True; _ -> False)
    let prefix = ByteString.take 8 originalBootstrap <> ByteString.pack [2, 0, 0, 0] <> ByteString.take 16 (ByteString.drop 12 originalBootstrap)
        checksum = CRC32C.crc32c prefix
        encodedChecksum = ByteString.pack [fromIntegral (checksum `shiftR` n) | n <- [0, 8, 16, 24]]
    FS.withFile ack bootstrap FS.ReadWrite $ \file -> do
        FS.writeAt ack file (FS.Offset 0) (prefix <> encodedChecksum)
        FS.syncFile ack file
    unsupported <- try (Startup.create ack walDir WAL.defaultConfig pid (fail "identity requested for unsupported bootstrap")) :: IO (Either Metadata.MetadataError Startup.Summary)
    check "unsupported bootstrap version reported" (case unsupported of Left (Metadata.UnsupportedDatabaseVersion 2) -> True; _ -> False)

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
    failed <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either Startup.StartupError Startup.Summary)
    scan <- Metadata.inspectReclamation fs
    check "unknown required implementation blocks recovery" (case failed of Left (Startup.StartupError "unsupported Cell type or version") -> Metadata.scanCovered scan == WSID 0; _ -> False)

testBarrier :: IO ()
testBarrier = do
    (fs, _) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    history fs (Startup.catalog created)
    paths <- IORef.newIORef []
    reached <- MVar.newEmptyMVar
    release <- MVar.newEmptyMVar
    finished <- MVar.newEmptyMVar
    let held =
            fs
                { FS.openFile = \path mode -> do
                    file <- FS.openFile fs path mode
                    IORef.modifyIORef' paths ((file, path) :)
                    pure file
                , FS.closeFile = \file -> do
                    IORef.modifyIORef' paths (filter ((/= file) . fst))
                    FS.closeFile fs file
                , FS.syncFile = \file -> do
                    path <- lookup file <$> IORef.readIORef paths
                    when (path == Just (foldl (FS.</>) FS.root (map (either error id . FS.fileName) ["su", "0000000000000014", "state.dat"]))) (MVar.putMVar reached () >> MVar.takeMVar release)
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
            case result of
                Just (Right summary) -> do
                    forM_ [(10, 1, "updated A"), (20, 0, "initial B")] $ \(suid, version, bytes) -> do
                        descriptor <- maybe (fail "missing recovered binding") pure (Catalog.retainedLookup suid (Startup.catalog summary))
                        bound <- right (Cell.binding (Startup.databaseIdentity summary) descriptor)
                        value <- Cell.open fs bound
                        check "final Cell contents" (Cell.snapshotVersion value == version && Cell.snapshotBytes value == bytes)
                _ -> fail "recovery did not complete"
        )

testPartialWorkerStartup :: IO ()
testPartialWorkerStartup = do
    (fs, _) <- Simulated.newSimulatedFS
    started <- MVar.newEmptyMVar
    finished <- MVar.newEmptyMVar
    blocked <- MVar.newEmptyMVar
    let worker = Service.Worker "partial startup" ((MVar.putMVar started () >> MVar.takeMVar blocked) `finally` MVar.putMVar finished ())
        lockPath = FS.root FS.</> either error id (FS.fileName "db.lock")
    FS.withExclusiveLock fs lockPath $ \_ -> do
        outcome <- try (startWorkersWith [worker] (MVar.takeMVar started >> fail "partial launch failure")) :: IO (Either SomeException [(ThreadId, MVar.MVar (Either SomeException ()))])
        done <- MVar.tryReadMVar finished
        check "partial worker launch joined before ownership release" (either (const True) (const False) outcome && done == Just ())
    FS.withExclusiveLock fs lockPath (const (pure ()))

waitBlocked :: String -> ThreadId -> Conc.BlockReason -> IO ()
waitBlocked name thread reason = do
    let loop = do
            status <- Conc.threadStatus thread
            case status of
                Conc.ThreadBlocked actual | actual == reason -> pure ()
                Conc.ThreadFinished -> fail (name ++ ": thread finished")
                Conc.ThreadDied -> fail (name ++ ": thread died")
                _ -> yield >> loop
    result <- Timeout.timeout 5000000 loop
    check name (result == Just ())

testWorkerJoinCancellation :: IO ()
testWorkerJoinCancellation = do
    (fs, control) <- Simulated.newSimulatedFS
    started <- MVar.newEmptyMVar
    joining <- MVar.newEmptyMVar
    finalizing <- MVar.newEmptyMVar
    release <- MVar.newEmptyMVar
    finished <- MVar.newEmptyMVar
    blocked <- MVar.newEmptyMVar
    let lockPath = FS.root FS.</> either error id (FS.fileName "db.lock")
        stalePath = FS.root FS.</> either error id (FS.fileName "stale")
        worker = Service.Worker "join cancellation" ((MVar.putMVar started () >> MVar.takeMVar blocked >> FS.withFile fs stalePath FS.CreateNew (const (pure ()))) `finally` (MVar.putMVar finalizing () >> MVar.takeMVar release))
        parent = FS.withExclusiveLock fs lockPath $ \_ ->
            bracket (startWorkersWith [worker] (MVar.takeMVar started)) (stopWorkersWith (MVar.putMVar joining ())) (const (pure ()))
    thread <- forkFinally parent (MVar.putMVar finished)
    entered <- Timeout.timeout 5000000 (MVar.takeMVar joining)
    check "worker join reached after stop" (entered == Just ())
    waitBlocked "parent blocked joining worker" thread Conc.BlockedOnMVar
    _ <- forkIO (killThread thread)
    cleaning <- Timeout.timeout 5000000 (MVar.takeMVar finalizing)
    check "worker cancellation reached finalizer" (cleaning == Just ())
    sender <- forkIO (killThread thread)
    waitBlocked "second cancellation waits for cleanup" sender Conc.BlockedOnException
    locked <- try (FS.withExclusiveLock fs lockPath (const (pure ()))) :: IO (Either FS.FSException ())
    check "lock retained while worker finalizes" (case locked of Left e -> FS.fsError e == FS.LockUnavailable; _ -> False)
    MVar.putMVar release ()
    done <- Timeout.timeout 5000000 (MVar.readMVar finished)
    check "cancelled worker joined before lock release" (case done of Just (Left _) -> True; _ -> False)
    FS.withExclusiveLock fs lockPath (const (pure ()))
    Simulated.injectFault control "listDirectory" 1 (Simulated.CrashBefore Simulated.ProcessCrash)
    _ <- try (FS.listDirectory fs FS.root) :: IO (Either Simulated.SimCrash [FS.FileName])
    Simulated.restart control
    names <- FS.listDirectory fs FS.root
    check "cancelled worker cannot mutate after restart" (either error id (FS.fileName "stale") `notElem` names)

testCancelledStartup :: IO ()
testCancelledStartup = do
    (fs, _) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    history fs (Startup.catalog created)
    paths <- IORef.newIORef []
    reached <- MVar.newEmptyMVar
    blocked <- MVar.newEmptyMVar
    finished <- MVar.newEmptyMVar
    let targetPath = foldl (FS.</>) FS.root (map (either error id . FS.fileName) ["su", "0000000000000014", "state.dat"])
        held =
            fs
                { FS.openFile = \path mode -> do
                    file <- FS.openFile fs path mode
                    IORef.modifyIORef' paths ((file, path) :)
                    pure file
                , FS.closeFile = \file -> do
                    IORef.modifyIORef' paths (filter ((/= file) . fst))
                    FS.closeFile fs file
                , FS.syncFile = \file -> do
                    path <- lookup file <$> IORef.readIORef paths
                    when (path == Just targetPath) (MVar.putMVar reached () >> MVar.takeMVar blocked)
                    FS.syncFile fs file
                }
    bracket
        (forkFinally (Startup.open held walDir WAL.defaultConfig pid) (MVar.putMVar finished))
        (\thread -> killThread thread >> MVar.readMVar finished >> pure ())
        ( \thread -> do
            entered <- Timeout.timeout 5000000 (MVar.takeMVar reached)
            check "cancel test reached final Cell sync" (entered == Just ())
            killThread thread
            stopped <- Timeout.timeout 5000000 (MVar.readMVar finished)
            check "cancelled startup ended before restart" (case stopped of Just (Left _) -> True; _ -> False)
            scan <- Metadata.inspectReclamation fs
            check "cancelled startup does not force frontier" (Metadata.scanCovered scan == WSID 0)
            recovered <- Startup.open fs walDir WAL.defaultConfig pid
            check "lock reacquired after cancelled startup" (Startup.persisted recovered == WSID 3)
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
    failed <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either Startup.StartupError Startup.Summary)
    scan <- Metadata.inspectReclamation fs
    check "creation mismatch blocks frontier" (case failed of Left (Startup.StartupError "Cell creation WSID mismatch") -> Metadata.scanCovered scan == WSID 3; _ -> False)

testContradictoryDelete :: IO ()
testContradictoryDelete = do
    (fs, _) <- Simulated.newSimulatedFS
    created <- Startup.create fs walDir WAL.defaultConfig pid identity
    let initial = Startup.catalog created
    createA <- right (Catalog.prepareCreate 10 1 1 "A" initial)
    (a, rootA, _) <- right (Catalog.materialize (WSID 1) createA)
    deleteA <- right (Catalog.prepareDelete 10 rootA)
    (deletion, _, _) <- right (Catalog.materialize (WSID 2) deleteA)
    createB <- right (Catalog.prepareCreate 20 1 1 "B" initial)
    (b, _, _) <- right (Catalog.materialize (WSID 3) createB)
    withWal fs $ \wal -> do
        forM_ [(10, a, WSID 1), (10, deletion, WSID 2), (20, b, WSID 3)] $ \(suid, bytes, wsid) -> do
            submitted <- WAL.submit wal suid (const bytes) (const (pure ()))
            check "contradictory record admitted" (submitted == WAL.Submitted wsid)
        durable wal (WSID 3)
    result <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either Startup.StartupError Startup.Summary)
    scan <- Metadata.inspectReclamation fs
    check "missing tombstone rejects contradictory history" (case result of Left (Startup.StartupError "missing catalog binding") -> Metadata.scanCovered scan == WSID 0; _ -> False)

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
