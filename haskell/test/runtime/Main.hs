{-# LANGUAGE OverloadedStrings #-}

module Main (main) where

import Control.Concurrent (forkFinally, killThread)
import Control.Concurrent.MVar qualified as MVar
import Control.Concurrent.STM qualified as STM
import Control.Exception (SomeException, bracket, throwIO, try)
import Control.Exception qualified as Exception
import Control.Monad (forM_, unless, when)
import ConventDB.Catalog qualified as Catalog
import ConventDB.Catalog.Page qualified as Page
import ConventDB.Catalog.Store qualified as CatalogStore
import ConventDB.Cell qualified as Cell
import ConventDB.FS qualified as FS
import ConventDB.FS.Linux qualified as Linux
import ConventDB.FS.Simulated qualified as Simulated
import ConventDB.Metadata qualified as Metadata
import ConventDB.Runtime.Internal qualified as Runtime
import ConventDB.Startup qualified as Startup
import ConventDB.Storage.Content qualified as Content
import ConventDB.WAL qualified as WAL
import ConventDB.WSID (WSID (WSID))
import Data.ByteString qualified as ByteString
import Data.List (isInfixOf, isPrefixOf)
import Data.Maybe (isJust, isNothing)
import Data.Word (Word64)
import System.Directory qualified as Directory
import System.Environment qualified as Environment
import System.Exit (ExitCode (ExitSuccess))
import System.FilePath qualified as FilePath
import System.IO qualified as IO
import System.Posix.IO qualified as PosixIO
import System.Posix.Process qualified as Process
import System.Posix.Signals qualified as Signals
import System.Timeout qualified as Timeout

check :: String -> Bool -> IO ()
check label value = unless value (fail label)

right :: (Show e) => Either e a -> IO a
right = either (fail . show) pure

await :: String -> IO a -> IO a
await label action = Timeout.timeout 5000000 action >>= maybe (fail ("timeout: " ++ label)) pure

walDir :: FS.Path
walDir = FS.root FS.</> either error id (FS.fileName "wal")

main :: IO ()
main = do
    args <- Environment.getArgs
    case args of
        ["--probe-lock", directory] -> probeLock directory
        ["--hold-lock", directory] -> holdLock directory
        [] -> tests
        _ -> fail "unknown test arguments"

tests :: IO ()
tests = do
    (fs, _) <- Simulated.newSimulatedFS
    let config = WAL.defaultConfig {WAL.maxBatchDelayMicros = 60000000, WAL.metadataConfig = Metadata.defaultConfig {Metadata.intervalMicros = 60000000}}
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    paths <- MVar.newMVar []
    lockCount <- STM.newTVarIO (0 :: Int)
    recoveryCount <- STM.newTVarIO (0 :: Int)
    armed <- STM.newTVarIO False
    walGate <- STM.newTVarIO False
    cellGate <- STM.newTVarIO False
    metadataGate <- STM.newTVarIO False
    lockGate <- STM.newTVarIO False
    walEntered <- MVar.newEmptyMVar
    walRelease <- MVar.newEmptyMVar
    cellEntered <- MVar.newEmptyMVar
    cellRelease <- MVar.newEmptyMVar
    metadataEntered <- MVar.newEmptyMVar
    metadataRelease <- MVar.newEmptyMVar
    lockEntered <- MVar.newEmptyMVar
    lockRelease <- MVar.newEmptyMVar
    let file name = either error id (FS.fileName name)
        lockPath = FS.root FS.</> file "db.lock"
        metadataPath = FS.root FS.</> file "reclamation.dat"
        cellPath = FS.root FS.</> file "su" FS.</> file "0000000000000001" FS.</> file "state.dat"
        claim gate = STM.atomically $ do
            enabled <- STM.readTVar armed
            taken <- STM.readTVar gate
            if enabled && not taken then STM.writeTVar gate True >> pure True else pure False
        tracked =
            fs
                { FS.openFile = \path mode -> do
                    when (path == metadataPath && mode == FS.ReadOnly) (STM.atomically (STM.modifyTVar' recoveryCount (+ 1)))
                    handle <- FS.openFile fs path mode
                    MVar.modifyMVar_ paths (pure . ((handle, path) :))
                    pure handle
                , FS.closeFile = \handle -> do
                    current <- MVar.readMVar paths
                    when (lookup handle current == Just lockPath) $ do
                        shouldWait <- claim lockGate
                        when shouldWait (MVar.putMVar lockEntered () >> MVar.takeMVar lockRelease)
                    FS.closeFile fs handle
                    MVar.modifyMVar_ paths (pure . filter ((/= handle) . fst))
                , FS.lockExclusive = \handle -> do
                    STM.atomically (STM.modifyTVar' lockCount (+ 1))
                    FS.lockExclusive fs handle
                , FS.syncFile = \handle -> do
                    current <- MVar.readMVar paths
                    let path = lookup handle current
                    FS.Size size <- FS.getFileSize fs handle
                    let wait gate entered release = do
                            shouldWait <- claim gate
                            when shouldWait (MVar.putMVar entered () >> MVar.takeMVar release)
                    when (path == Just cellPath) (wait cellGate cellEntered cellRelease)
                    when (path == Just metadataPath) (wait metadataGate metadataEntered metadataRelease)
                    when (maybe False (\p -> FS.parent p == Just walDir) path && size > 36) (wait walGate walEntered walRelease)
                    FS.syncFile fs handle
                }
        requireOwnership label = do
            before <- FS.readEntireFile fs lockPath
            attempt <- try (Startup.open fs walDir config (pure "contender")) :: IO (Either Startup.StartupError Startup.Summary)
            after <- FS.readEntireFile fs lockPath
            check label (case attempt of Left Startup.DatabaseInUse -> before == after; _ -> False)
    session <- Runtime.create tracked walDir config pid identity
    STM.atomically (STM.writeTVar armed True)
    admitted <- MVar.newEmptyMVar
    installGate <- MVar.newEmptyMVar
    durable <- MVar.newEmptyMVar
    proceed <- MVar.newEmptyMVar
    reported <- MVar.newEmptyMVar
    releaseLease <- MVar.newEmptyMVar
    fixtureDone <- MVar.newEmptyMVar
    closeDone <- MVar.newEmptyMVar
    _ <-
        forkFinally
            ( Runtime.withUse session $ \summary wal -> do
                plan <- right (Catalog.prepareCreate 1 1 1 "initial" (Startup.catalog summary))
                let build wsid = case Catalog.materialize wsid plan of
                        Right (bytes, _, _) -> bytes
                        Left err -> error err
                result <- Runtime.handoff session 1 build (const (pure ())) $ \wsid -> do
                    (bytes, root, _) <- right (Catalog.materialize wsid plan)
                    content <- right (Content.decode 1 wsid bytes)
                    descriptor <- case content of
                        Content.Create (Content.CatalogCreate slot page _) _ -> case drop slot (Page.descriptors page) of
                            Just descriptor : _ -> pure descriptor
                            _ -> fail "missing decoded descriptor"
                        _ -> fail "unexpected decoded content"
                    check "decoded descriptor matches admitted catalog" (Catalog.retainedLookup 1 root == Just descriptor)
                    bound <- right (Cell.binding (Startup.databaseIdentity summary) descriptor)
                    state <- right (Cell.initial bound wsid "initial")
                    MVar.putMVar admitted (wal, wsid, content, bound, state)
                    MVar.takeMVar installGate
                check "fixture submitted" (result == WAL.Submitted (WSID 1))
                (wal', wsid, content, bound, state) <- MVar.readMVar admitted
                STM.atomically (WAL.awaitDurable wal' wsid)
                check "initial state becomes readable" (case Cell.readSnapshot (Cell.publish wsid state) of Cell.ReadSnapshot value -> Cell.snapshotBytes value == "initial"; _ -> False)
                MVar.putMVar durable ()
                MVar.takeMVar proceed
                CatalogStore.writeLifecycle tracked 1 wsid content
                value <- right (Cell.snapshot 0 "initial")
                Cell.install tracked bound value
                (entries, lease) <- WAL.acquireRange wal' 1 (WSID 0) wsid
                check "lease retains admitted record" (map WAL.entryWSID entries == [wsid])
                ( do
                        STM.atomically (WAL.reportReadDurable wal' 1 wsid)
                        MVar.putMVar reported ()
                        MVar.takeMVar releaseLease
                    )
                    `Exception.finally` STM.atomically (WAL.release lease)
            )
            (MVar.putMVar fixtureDone)
    (wal, _, _, _, _) <- await "admission" (MVar.readMVar admitted)
    requireOwnership "ownership during local handoff"
    _ <- forkFinally (Runtime.close session) (MVar.putMVar closeDone)
    await "freeze" (STM.atomically (Runtime.awaitClosing session))
    rejected <- WAL.submit wal 1 (const "later") (const (pure ()))
    check "freeze rejects later admission" (rejected == WAL.Closed)
    await "WAL record sync" (MVar.takeMVar walEntered)
    requireOwnership "ownership during WAL sync"
    beforeSync <- STM.atomically (WAL.readPersisted wal)
    check "P remains unchanged before WAL sync" (beforeSync == WSID 0)
    MVar.putMVar walRelease ()
    await "WAL durability before local installation" (STM.atomically (WAL.awaitDurable wal (WSID 1)))
    requireOwnership "ownership while installation is pending"
    beforeInstall <- MVar.tryReadMVar closeDone
    check "close waits for submitted local installation" (isNothing beforeInstall)
    MVar.putMVar installGate ()
    await "forced WAL batch" (MVar.takeMVar durable)
    persistedBefore <- STM.atomically (WAL.readPersisted wal)
    premature <- MVar.tryReadMVar closeDone
    check "close waits for actual storage durability" (persistedBefore == WSID 0 && isNothing premature)
    MVar.putMVar proceed ()
    await "Cell sync" (MVar.takeMVar cellEntered)
    requireOwnership "ownership during Cell sync"
    atCell <- MVar.tryReadMVar closeDone
    check "close waits during Cell sync" (isNothing atCell)
    MVar.putMVar cellRelease ()
    await "read durable report" (MVar.takeMVar reported)
    status <- STM.atomically (WAL.status wal (WSID 1))
    check "reclamation advances while lease is held" (status == WAL.Reclaimed)
    MVar.putMVar releaseLease ()
    fixture <- await "fixture completion" (MVar.takeMVar fixtureDone)
    either (throwIO :: SomeException -> IO ()) pure fixture
    await "metadata sync" (MVar.takeMVar metadataEntered)
    requireOwnership "ownership during metadata sync"
    duringMetadata <- STM.atomically (WAL.readPersisted wal)
    atMetadata <- MVar.tryReadMVar closeDone
    check "P is unpublished during metadata sync" (duringMetadata == WSID 0 && isNothing atMetadata)
    MVar.putMVar metadataRelease ()
    await "lock finalizer" (MVar.takeMVar lockEntered)
    waiterStarted <- MVar.newEmptyMVar
    waiterDone <- MVar.newEmptyMVar
    waiter <- forkFinally (MVar.putMVar waiterStarted () >> Runtime.close session) (MVar.putMVar waiterDone)
    await "second close waiter" (MVar.takeMVar waiterStarted)
    killThread waiter
    waiterResult <- await "cancelled close waiter" (MVar.takeMVar waiterDone)
    check "cancelling one closer does not abandon the owner" (case waiterResult of Left _ -> True; _ -> False)
    contested <- try (Startup.open fs walDir config (pure "different")) :: IO (Either Startup.StartupError Startup.Summary)
    check "ownership retained through finalizer" (case contested of Left Startup.DatabaseInUse -> True; _ -> False)
    MVar.putMVar lockRelease ()
    closed <- await "close" (MVar.takeMVar closeDone)
    either (throwIO :: SomeException -> IO ()) pure closed
    counts <- STM.atomically ((,) <$> STM.readTVar lockCount <*> STM.readTVar recoveryCount)
    check "one ownership acquisition and one recovery" (counts == (1, 1))
    scan <- Metadata.inspectReclamation fs
    check "close forced P before reopen" (Metadata.scanCovered scan == WSID 1)
    summary <- Startup.open fs walDir config pid
    descriptor <- maybe (fail "reopened descriptor missing") pure (Catalog.retainedLookup 1 (Startup.catalog summary))
    bound <- right (Cell.binding (Startup.databaseIdentity summary) descriptor)
    value <- Cell.open fs bound
    check "real Cell survives reopen" (Cell.snapshotBytes value == "initial")
    let reclamationPath = FS.root FS.</> either error id (FS.fileName "reclamation.dat")
    beforeRecoveredClose <- FS.readEntireFile fs reclamationPath
    recoveredSession <- Runtime.open fs walDir config pid
    recoveredSnapshot <- STM.atomically (Runtime.readSummary recoveredSession)
    check "live recovered frontier" (Startup.persisted recoveredSnapshot == WSID 1)
    await "already persisted close" (Runtime.close recoveredSession)
    afterRecoveredClose <- FS.readEntireFile fs reclamationPath
    check "equal nonzero P does not append" (beforeRecoveredClose == afterRecoveredClose)
    cancelledHandoff
    metadataSyncFailure
    requiredFailures
    compactionFailure
    capturedFrontierRace
    outOfOrderUnitCoverage
    lateDescriptorFailure
    workerFailure
    unexpectedWorkerReturn
    workerReturnDuringStop
    retrievalFailure
    extensionDrain
    heldUserOnFailure
    dependentWorkerFinalizers
    firstExtensionFailure
    failedLockCloseAfterFailure
    partialLaunch
    launchFailureCancellation
    launchFailureDoubleCancellation
    scopedAcquisitionCancellation
    pendingSubmissionAtClose
    linuxProcesses
    putStrLn "runtime tests passed"

-- Cancellation after submission must end the execution, not reject the write
-- or leave an owned database whose admitted installation has disappeared.
cancelledHandoff :: IO ()
cancelledHandoff = do
    (fs, _) <- Simulated.newSimulatedFS
    let pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.create fs walDir WAL.defaultConfig pid identity
    submitted <- MVar.newEmptyMVar
    parked <- MVar.newEmptyMVar
    done <- MVar.newEmptyMVar
    tid <-
        forkFinally
            ( Runtime.withUse session $ \summary wal -> do
                plan <- right (Catalog.prepareCreate 1 1 1 "cancelled" (Startup.catalog summary))
                let build wsid = case Catalog.materialize wsid plan of
                        Right (bytes, _, _) -> bytes
                        Left err -> error err
                _ <- Runtime.handoff session 1 build (const (pure ())) $ \wsid -> do
                    MVar.putMVar submitted (wal, wsid)
                    MVar.takeMVar parked
                pure ()
            )
            (MVar.putMVar done)
    (wal, wsid) <- await "cancelled handoff admission" (MVar.takeMVar submitted)
    await "cancelled handoff WAL sync" (STM.atomically (WAL.awaitDurable wal wsid))
    killThread tid
    caller <- await "cancelled handoff caller" (MVar.takeMVar done)
    check "handoff caller was cancelled" (case caller of Left _ -> True; _ -> False)
    closed <- await "failed session close" (try (Runtime.close session) :: IO (Either SomeException ()))
    check "cancelled handoff fails the execution" (case closed of Left _ -> True; _ -> False)
    handles <- MVar.newMVar []
    syncEntered <- MVar.newEmptyMVar
    syncGate <- MVar.newEmptyMVar
    openDone <- MVar.newEmptyMVar
    let file name = either error id (FS.fileName name)
        cellPath = FS.root FS.</> file "su" FS.</> file "0000000000000001" FS.</> file "state.dat"
        gated =
            fs
                { FS.openFile = \path mode -> do
                    handle <- FS.openFile fs path mode
                    MVar.modifyMVar_ handles (pure . ((handle, path) :))
                    pure handle
                , FS.closeFile = \handle -> do
                    FS.closeFile fs handle
                    MVar.modifyMVar_ handles (pure . filter ((/= handle) . fst))
                , FS.syncFile = \handle -> do
                    current <- MVar.readMVar handles
                    when (lookup handle current == Just cellPath) (MVar.putMVar syncEntered () >> MVar.takeMVar syncGate)
                    FS.syncFile fs handle
                }
    opener <- forkFinally (Runtime.open gated walDir WAL.defaultConfig pid) (MVar.putMVar openDone)
    await "replay Cell sync" (MVar.takeMVar syncEntered)
    contested <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either Startup.StartupError Startup.Summary)
    check "replay holds the owner lock" (case contested of Left Startup.DatabaseInUse -> True; _ -> False)
    killThread opener
    openResult <- await "cancelled live opener" (MVar.takeMVar openDone)
    check "cancelled opener did not return a handle" (case openResult of Left _ -> True; _ -> False)
    metadataHandles <- MVar.newMVar []
    metadataSyncs <- STM.newTVarIO (0 :: Int)
    metadataEntered <- MVar.newEmptyMVar
    metadataGate <- MVar.newEmptyMVar
    recoveredDone <- MVar.newEmptyMVar
    let metadataPath = FS.root FS.</> file "reclamation.dat"
        gatedMetadata =
            fs
                { FS.openFile = \path mode -> do
                    handle <- FS.openFile fs path mode
                    MVar.modifyMVar_ metadataHandles (pure . ((handle, path) :))
                    pure handle
                , FS.closeFile = \handle -> do
                    FS.closeFile fs handle
                    MVar.modifyMVar_ metadataHandles (pure . filter ((/= handle) . fst))
                , FS.syncFile = \handle -> do
                    current <- MVar.readMVar metadataHandles
                    count <-
                        if lookup handle current == Just metadataPath
                            then STM.atomically (STM.modifyTVar' metadataSyncs (+ 1) >> STM.readTVar metadataSyncs)
                            else pure 0
                    when (count == 2) (MVar.putMVar metadataEntered () >> MVar.takeMVar metadataGate)
                    FS.syncFile fs handle
                }
    _ <- forkFinally (Runtime.open gatedMetadata walDir WAL.defaultConfig pid) (MVar.putMVar recoveredDone)
    await "forced startup metadata sync" (MVar.takeMVar metadataEntered)
    early <- MVar.tryReadMVar recoveredDone
    check "no handle before forced startup sync" (isNothing early)
    duringForce <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either Startup.StartupError Startup.Summary)
    check "ownership retained during forced startup sync" (case duringForce of Left Startup.DatabaseInUse -> True; _ -> False)
    MVar.putMVar metadataGate ()
    reopenedResult <- await "live recovered session" (MVar.takeMVar recoveredDone)
    reopened <- either (throwIO :: SomeException -> IO Runtime.Session) pure reopenedResult
    Runtime.close reopened
    recovered <- Startup.open fs walDir WAL.defaultConfig pid
    check "durable admitted history survives failure" (Startup.persisted recovered == WSID 1 && isJust (Catalog.retainedLookup 1 (Startup.catalog recovered)))

-- A required runtime metadata sync failure ends the execution and leaves the
-- acknowledged WAL and storage state recoverable after a simulated power loss.
metadataSyncFailure :: IO ()
metadataSyncFailure = do
    (fs, control) <- Simulated.newSimulatedFS
    paths <- MVar.newMVar []
    armed <- STM.newTVarIO False
    hit <- STM.newTVarIO False
    let file name = either error id (FS.fileName name)
        metadataPath = FS.root FS.</> file "reclamation.dat"
        tracked =
            fs
                { FS.openFile = \path mode -> do
                    handle <- FS.openFile fs path mode
                    MVar.modifyMVar_ paths (pure . ((handle, path) :))
                    pure handle
                , FS.closeFile = \handle -> do
                    FS.closeFile fs handle
                    MVar.modifyMVar_ paths (pure . filter ((/= handle) . fst))
                , FS.syncFile = \handle -> do
                    current <- MVar.readMVar paths
                    inject <- STM.atomically $ do
                        enabled <- STM.readTVar armed
                        if enabled && lookup handle current == Just metadataPath
                            then STM.writeTVar hit True >> pure True
                            else pure False
                    if inject then fail "injected metadata sync failure" else FS.syncFile fs handle
                }
        config = WAL.defaultConfig {WAL.metadataConfig = Metadata.defaultConfig {Metadata.intervalMicros = 60000000}}
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.create tracked walDir config pid identity
    STM.atomically (STM.writeTVar armed True)
    submitted <- MVar.newEmptyMVar
    fixtureDone <- MVar.newEmptyMVar
    _ <-
        forkFinally
            ( Runtime.withUse session $ \summary wal -> do
                plan <- right (Catalog.prepareCreate 1 1 1 "failure" (Startup.catalog summary))
                let build wsid = case Catalog.materialize wsid plan of
                        Right (bytes, _, _) -> bytes
                        Left err -> error err
                _ <- Runtime.handoff session 1 build (const (pure ())) $ \wsid -> MVar.putMVar submitted wsid
                wsid <- MVar.readMVar submitted
                STM.atomically (WAL.awaitDurable wal wsid)
                (_, root, content) <- right (Catalog.materialize wsid plan)
                descriptor <- maybe (fail "missing failure descriptor") pure (Catalog.retainedLookup 1 root)
                bound <- right (Cell.binding (Startup.databaseIdentity summary) descriptor)
                CatalogStore.writeLifecycle tracked 1 wsid content
                value <- right (Cell.snapshot 0 "failure")
                Cell.install tracked bound value
                STM.atomically (WAL.reportReadDurable wal 1 wsid)
            )
            (MVar.putMVar fixtureDone)
    _ <- await "failure fixture admission" (MVar.readMVar submitted)
    closed <- await "metadata failure close" (try (Runtime.close session) :: IO (Either SomeException ()))
    fixture <- await "metadata failure fixture" (MVar.takeMVar fixtureDone)
    either (throwIO :: SomeException -> IO ()) pure fixture
    didHit <- STM.readTVarIO hit
    check "metadata failure surfaced" (didHit && case closed of Left _ -> True; _ -> False)
    Simulated.injectFault control "listDirectory" 1 (Simulated.CrashBefore Simulated.PowerLoss)
    crash <- try (FS.listDirectory fs FS.root) :: IO (Either Simulated.SimCrash [FS.FileName])
    check "power-loss injection was reached" (case crash of Left _ -> True; _ -> False)
    Simulated.restart control
    summary <- Startup.open fs walDir config pid
    check "WAL recovers after metadata sync failure" (Startup.persisted summary == WSID 1 && isJust (Catalog.retainedLookup 1 (Startup.catalog summary)))

-- Faults target a specific path and phase while other operations remain live.
requiredFailures :: IO ()
requiredFailures = forM_ ["wal-write", "wal-sync", "cell-sync", "metadata-append", "metadata-close"] $ \phase -> do
    (fs, control) <- Simulated.newSimulatedFS
    handles <- MVar.newMVar []
    armed <- STM.newTVarIO False
    hit <- STM.newTVarIO False
    let file name = either error id (FS.fileName name)
        metadataPath = FS.root FS.</> file "reclamation.dat"
        cellPath = FS.root FS.</> file "su" FS.</> file "0000000000000001" FS.</> file "state.dat"
        shouldFail expected = STM.atomically $ do
            enabled <- STM.readTVar armed
            if enabled && phase == expected then STM.writeTVar hit True >> pure True else pure False
        inject expected action = do
            injectNow <- shouldFail expected
            if injectNow then fail ("injected " ++ expected) else action
        tracked =
            fs
                { FS.openFile = \path mode -> do
                    handle <- FS.openFile fs path mode
                    MVar.modifyMVar_ handles (pure . ((handle, path) :))
                    pure handle
                , FS.closeFile = \handle -> do
                    current <- MVar.readMVar handles
                    FS.closeFile fs handle
                    MVar.modifyMVar_ handles (pure . filter ((/= handle) . fst))
                    when (lookup handle current == Just metadataPath) (inject "metadata-close" (pure ()))
                , FS.writeAt = \handle offset@(FS.Offset position) bytes -> do
                    current <- MVar.readMVar handles
                    let path = lookup handle current
                        write = FS.writeAt fs handle offset bytes
                    if maybe False (\p -> FS.parent p == Just walDir) path && position >= 36
                        then inject "wal-write" write
                        else if path == Just metadataPath && position >= 20 then inject "metadata-append" write else write
                , FS.syncFile = \handle -> do
                    current <- MVar.readMVar handles
                    let path = lookup handle current
                    FS.Size size <- FS.getFileSize fs handle
                    let sync = FS.syncFile fs handle
                    if maybe False (\p -> FS.parent p == Just walDir) path && size > 36
                        then inject "wal-sync" sync
                        else if path == Just cellPath then inject "cell-sync" sync else sync
                }
        config = WAL.defaultConfig {WAL.preparedFiles = 0, WAL.metadataConfig = Metadata.defaultConfig {Metadata.intervalMicros = 60000000}}
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.create tracked walDir config pid identity
    STM.atomically (STM.writeTVar armed True)
    submitted <- MVar.newEmptyMVar
    fixtureDone <- MVar.newEmptyMVar
    let failSession :: SomeException -> IO ()
        failSession err = STM.atomically (Runtime.failExecution session err) >> throwIO err
        fixture = Runtime.withUse session $ \summary wal -> do
            plan <- right (Catalog.prepareCreate 1 1 1 "required" (Startup.catalog summary))
            let build wsid = case Catalog.materialize wsid plan of
                    Right (bytes, _, _) -> bytes
                    Left err -> error err
            _ <- Runtime.handoff session 1 build (const (pure ())) $ \wsid -> MVar.putMVar submitted wsid
            wsid <- MVar.readMVar submitted
            STM.atomically (Runtime.guarded session (WAL.awaitDurable wal wsid))
            (_, root, content) <- right (Catalog.materialize wsid plan)
            descriptor <- maybe (fail "missing failure descriptor") pure (Catalog.retainedLookup 1 root)
            bound <- right (Cell.binding (Startup.databaseIdentity summary) descriptor)
            CatalogStore.writeLifecycle tracked 1 wsid content
            value <- right (Cell.snapshot 0 "required")
            Cell.install tracked bound value
            STM.atomically (WAL.reportReadDurable wal 1 wsid)
    _ <- forkFinally (fixture `Exception.catch` failSession) (MVar.putMVar fixtureDone)
    _ <- await (phase ++ " admission") (MVar.readMVar submitted)
    closeA <- MVar.newEmptyMVar
    closeB <- MVar.newEmptyMVar
    _ <- forkFinally (Runtime.close session) (MVar.putMVar closeA)
    _ <- forkFinally (Runtime.close session) (MVar.putMVar closeB)
    closedA <- await (phase ++ " first close") (MVar.takeMVar closeA)
    closedB <- await (phase ++ " second close") (MVar.takeMVar closeB)
    _ <- await (phase ++ " fixture") (MVar.takeMVar fixtureDone)
    wasHit <- STM.readTVarIO hit
    check (phase ++ " failed both closers with the same cause") (wasHit && case (closedA, closedB) of (Left a, Left b) -> Exception.displayException a == Exception.displayException b; _ -> False)
    Simulated.injectFault control "listDirectory" 1 (Simulated.CrashBefore Simulated.PowerLoss)
    crash <- try (FS.listDirectory fs FS.root) :: IO (Either Simulated.SimCrash [FS.FileName])
    check (phase ++ " power loss reached") (case crash of Left _ -> True; _ -> False)
    Simulated.restart control
    summary <- Startup.open fs walDir config pid
    when (phase `elem` ["cell-sync", "metadata-append", "metadata-close"]) $
        check (phase ++ " retains prior durable WAL") (Startup.persisted summary == WSID 1 && isJust (Catalog.retainedLookup 1 (Startup.catalog summary)))

-- Compaction may already be in progress when close reaches its P barrier.
compactionFailure :: IO ()
compactionFailure = do
    (fs, _) <- Simulated.newSimulatedFS
    handles <- MVar.newMVar []
    entered <- MVar.newEmptyMVar
    release <- MVar.newEmptyMVar
    let isCompaction path = case reverse (FS.pathComponents path) of
            name : _ -> "reclamation.dat.tmp." `isPrefixOf` FS.fileNameString name
            [] -> False
        tracked =
            fs
                { FS.openFile = \path mode -> do
                    handle <- FS.openFile fs path mode
                    MVar.modifyMVar_ handles (pure . ((handle, path) :))
                    pure handle
                , FS.closeFile = \handle -> do
                    FS.closeFile fs handle
                    MVar.modifyMVar_ handles (pure . filter ((/= handle) . fst))
                , FS.syncFile = \handle -> do
                    current <- MVar.readMVar handles
                    case lookup handle current of
                        Just path | isCompaction path -> MVar.putMVar entered () >> MVar.takeMVar release >> fail "injected compaction sync failure"
                        _ -> FS.syncFile fs handle
                }
        config = WAL.defaultConfig {WAL.metadataConfig = Metadata.Config 60000000 1}
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.create tracked walDir config pid identity
    fixtureDone <- MVar.newEmptyMVar
    walHandle <- MVar.newEmptyMVar
    _ <-
        forkFinally
            ( Runtime.withUse session $ \summary wal -> do
                plan <- right (Catalog.prepareCreate 1 1 1 "compact" (Startup.catalog summary))
                let build wsid = case Catalog.materialize wsid plan of
                        Right (bytes, _, _) -> bytes
                        Left err -> error err
                _ <- Runtime.handoff session 1 build (const (pure ())) (const (pure ()))
                STM.atomically (WAL.awaitDurable wal (WSID 1))
                (_, root, content) <- right (Catalog.materialize (WSID 1) plan)
                descriptor <- maybe (fail "missing compact descriptor") pure (Catalog.retainedLookup 1 root)
                bound <- right (Cell.binding (Startup.databaseIdentity summary) descriptor)
                CatalogStore.writeLifecycle tracked 1 (WSID 1) content
                value <- right (Cell.snapshot 0 "compact")
                Cell.install tracked bound value
                STM.atomically (WAL.reportReadDurable wal 1 (WSID 1))
                MVar.putMVar walHandle wal
                STM.atomically (WAL.requestPersist wal)
            )
            (MVar.putMVar fixtureDone)
    wal <- await "compaction fixture" (MVar.takeMVar walHandle)
    fixture <- await "compaction fixture completion" (MVar.takeMVar fixtureDone)
    either (throwIO :: SomeException -> IO ()) pure fixture
    await "compaction sync reached" (MVar.takeMVar entered)
    before <- STM.atomically (WAL.readPersisted wal)
    check "P published before compaction" (before == WSID 1)
    done <- MVar.newEmptyMVar
    _ <- forkFinally (Runtime.close session) (MVar.putMVar done)
    await "compaction close freeze" (STM.atomically (Runtime.awaitClosing session))
    pending <- MVar.tryReadMVar done
    check "close waits for compaction" (isNothing pending)
    MVar.putMVar release ()
    outcome <- await "compaction failure close" (MVar.takeMVar done)
    check "compaction failure forbids success" (case outcome of Left _ -> True; _ -> False)
    summary <- Startup.open fs walDir config pid
    check "compaction failure preserves published P" (Startup.persisted summary == WSID 1)

-- An earlier metadata capture must not swallow a later close force request.
capturedFrontierRace :: IO ()
capturedFrontierRace = do
    (fs, _) <- Simulated.newSimulatedFS
    handles <- MVar.newMVar []
    armed <- STM.newTVarIO False
    syncCount <- STM.newTVarIO (0 :: Int)
    firstEntered <- MVar.newEmptyMVar
    firstRelease <- MVar.newEmptyMVar
    secondEntered <- MVar.newEmptyMVar
    secondRelease <- MVar.newEmptyMVar
    continueFixture <- MVar.newEmptyMVar
    fixtureDone <- MVar.newEmptyMVar
    walHandle <- MVar.newEmptyMVar
    let file name = either error id (FS.fileName name)
        metadataPath = FS.root FS.</> file "reclamation.dat"
        tracked =
            fs
                { FS.openFile = \path mode -> do
                    handle <- FS.openFile fs path mode
                    MVar.modifyMVar_ handles (pure . ((handle, path) :))
                    pure handle
                , FS.closeFile = \handle -> do
                    FS.closeFile fs handle
                    MVar.modifyMVar_ handles (pure . filter ((/= handle) . fst))
                , FS.syncFile = \handle -> do
                    current <- MVar.readMVar handles
                    number <- STM.atomically $ do
                        enabled <- STM.readTVar armed
                        if enabled && lookup handle current == Just metadataPath
                            then STM.modifyTVar' syncCount (+ 1) >> STM.readTVar syncCount
                            else pure 0
                    when (number == 1) (MVar.putMVar firstEntered () >> MVar.takeMVar firstRelease)
                    when (number == 2) (MVar.putMVar secondEntered () >> MVar.takeMVar secondRelease)
                    FS.syncFile fs handle
                }
        config = WAL.defaultConfig {WAL.metadataConfig = Metadata.defaultConfig {Metadata.intervalMicros = 60000000}}
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.create tracked walDir config pid identity
    STM.atomically (STM.writeTVar armed True)
    let failSession :: SomeException -> IO ()
        failSession err = STM.atomically (Runtime.failExecution session err) >> throwIO err
        fixture = Runtime.withUse session $ \summary wal -> do
            root <- writeFixtureCreate tracked session summary wal 1 (Startup.catalog summary)
            MVar.putMVar walHandle wal
            STM.atomically (WAL.requestPersist wal)
            MVar.takeMVar continueFixture
            _ <- writeFixtureCreate tracked session summary wal 2 root
            pure ()
    _ <- forkFinally (fixture `Exception.catch` failSession) (MVar.putMVar fixtureDone)
    wal <- await "first capture fixture" (MVar.takeMVar walHandle)
    await "first metadata capture" (MVar.takeMVar firstEntered)
    MVar.putMVar continueFixture ()
    fixtureResult <- await "second fixture write" (MVar.takeMVar fixtureDone)
    either (throwIO :: SomeException -> IO ()) pure fixtureResult
    closeDone <- MVar.newEmptyMVar
    _ <- forkFinally (Runtime.close session) (MVar.putMVar closeDone)
    await "capture race freeze" (STM.atomically (Runtime.awaitClosing session))
    MVar.putMVar firstRelease ()
    await "second metadata capture" (MVar.takeMVar secondEntered)
    captured <- STM.atomically (WAL.readPersisted wal)
    pending <- MVar.tryReadMVar closeDone
    check "first capture does not publish second frontier" (captured == WSID 1 && isNothing pending)
    MVar.putMVar secondRelease ()
    outcome <- await "capture race close" (MVar.takeMVar closeDone)
    either (throwIO :: SomeException -> IO ()) pure outcome
    scan <- Metadata.inspectReclamation fs
    check "close persisted later frontier" (Metadata.scanCovered scan == WSID 2)

writeFixtureCreate :: FS.FS f -> Runtime.Session -> Startup.Summary -> WAL.WAL -> Word64 -> Catalog.Root -> IO Catalog.Root
writeFixtureCreate fs session summary wal suid root = do
    plan <- right (Catalog.prepareCreate suid 1 1 "capture" root)
    assigned <- MVar.newEmptyMVar
    let build wsid = case Catalog.materialize wsid plan of
            Right (bytes, _, _) -> bytes
            Left err -> error err
    _ <- Runtime.handoff session suid build (const (pure ())) (MVar.putMVar assigned)
    wsid <- MVar.takeMVar assigned
    STM.atomically (Runtime.guarded session (WAL.awaitDurable wal wsid))
    (_, next, content) <- right (Catalog.materialize wsid plan)
    descriptor <- maybe (fail "capture descriptor missing") pure (Catalog.retainedLookup suid next)
    bound <- right (Cell.binding (Startup.databaseIdentity summary) descriptor)
    CatalogStore.writeLifecycle fs suid wsid content
    value <- right (Cell.snapshot 0 "capture")
    Cell.install fs bound value
    STM.atomically (WAL.reportReadDurable wal suid wsid)
    pure next

-- Later unit coverage cannot advance the contiguous prefix over an earlier
-- unit whose backing state has not yet been synchronized.
outOfOrderUnitCoverage :: IO ()
outOfOrderUnitCoverage = do
    (fs, _) <- Simulated.newSimulatedFS
    laterReported <- MVar.newEmptyMVar
    releaseEarlier <- MVar.newEmptyMVar
    fixtureDone <- MVar.newEmptyMVar
    closeDone <- MVar.newEmptyMVar
    let config = WAL.defaultConfig {WAL.metadataConfig = Metadata.defaultConfig {Metadata.intervalMicros = 60000000}}
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.create fs walDir config pid identity
    let failSession :: SomeException -> IO ()
        failSession err = STM.atomically (Runtime.failExecution session err) >> throwIO err
        fixture = Runtime.withUse session $ \summary wal -> do
            let admit suid root = do
                    plan <- right (Catalog.prepareCreate suid 1 1 "coverage" root)
                    assigned <- MVar.newEmptyMVar
                    let build wsid = case Catalog.materialize wsid plan of
                            Right (bytes, _, _) -> bytes
                            Left err -> error err
                    submitted <- Runtime.handoff session suid build (const (pure ())) (MVar.putMVar assigned)
                    wsid <- MVar.takeMVar assigned
                    check "coverage fixture submitted" (submitted == WAL.Submitted wsid)
                    (_, next, content) <- right (Catalog.materialize wsid plan)
                    descriptor <- maybe (fail "coverage descriptor missing") pure (Catalog.retainedLookup suid next)
                    bound <- right (Cell.binding (Startup.databaseIdentity summary) descriptor)
                    pure (wsid, next, content, bound)
            (firstWSID, root1, firstContent, firstCell) <- admit 1 (Startup.catalog summary)
            (secondWSID, _, secondContent, secondCell) <- admit 2 root1
            STM.atomically (Runtime.guarded session (WAL.awaitDurable wal secondWSID))
            CatalogStore.writeLifecycle fs 1 firstWSID firstContent
            CatalogStore.writeLifecycle fs 2 secondWSID secondContent
            value <- right (Cell.snapshot 0 "coverage")
            Cell.install fs secondCell value
            STM.atomically (WAL.reportReadDurable wal 2 secondWSID)
            MVar.putMVar laterReported wal
            MVar.takeMVar releaseEarlier
            Cell.install fs firstCell value
            STM.atomically (WAL.reportReadDurable wal 1 firstWSID)
    _ <- forkFinally (fixture `Exception.catch` failSession) (MVar.putMVar fixtureDone)
    wal <- await "later unit reported" (MVar.takeMVar laterReported)
    _ <- forkFinally (Runtime.close session) (MVar.putMVar closeDone)
    await "coverage close freeze" (STM.atomically (Runtime.awaitClosing session))
    (status, persisted) <- STM.atomically ((,) <$> WAL.status wal (WSID 2) <*> WAL.readPersisted wal)
    pending <- MVar.tryReadMVar closeDone
    check "later coverage does not pass earlier unsynchronized unit" (status == WAL.Durable && persisted == WSID 0 && isNothing pending)
    MVar.putMVar releaseEarlier ()
    fixtureResult <- await "earlier unit sync" (MVar.takeMVar fixtureDone)
    either (throwIO :: SomeException -> IO ()) pure fixtureResult
    closeResult <- await "coverage close" (MVar.takeMVar closeDone)
    either (throwIO :: SomeException -> IO ()) pure closeResult
    scan <- Metadata.inspectReclamation fs
    check "contiguous coverage persisted through target" (Metadata.scanCovered scan == WSID 2)
    recovered <- Startup.open fs walDir config pid
    forM_ [1, 2] $ \suid -> do
        descriptor <- maybe (fail "reopened coverage descriptor missing") pure (Catalog.retainedLookup suid (Startup.catalog recovered))
        bound <- right (Cell.binding (Startup.databaseIdentity recovered) descriptor)
        value <- Cell.open fs bound
        check "coverage unit survives reopen" (Cell.snapshotBytes value == "coverage")

-- Descriptor close is part of shutdown, even after the data barriers pass.
lateDescriptorFailure :: IO ()
lateDescriptorFailure = do
    (fs, _) <- Simulated.newSimulatedFS
    handles <- MVar.newMVar []
    hit <- STM.newTVarIO False
    let tracked =
            fs
                { FS.openFile = \path mode -> do
                    handle <- FS.openFile fs path mode
                    MVar.modifyMVar_ handles (pure . ((handle, path, mode) :))
                    pure handle
                , FS.closeFile = \handle -> do
                    current <- MVar.readMVar handles
                    let matches (_, path, mode) = FS.parent path == Just walDir && mode == FS.ReadWrite
                        target = [entry | entry@(candidate, _, _) <- current, candidate == handle]
                    FS.closeFile fs handle
                    MVar.modifyMVar_ handles (pure . filter (\(candidate, _, _) -> candidate /= handle))
                    when (any matches target) $ do
                        STM.atomically (STM.writeTVar hit True)
                        fail "injected WAL descriptor close failure"
                }
        config = WAL.defaultConfig {WAL.preparedFiles = 0}
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.create tracked walDir config pid identity
    submitted <- MVar.newEmptyMVar
    fixtureDone <- MVar.newEmptyMVar
    _ <-
        forkFinally
            ( Runtime.withUse session $ \summary wal -> do
                plan <- right (Catalog.prepareCreate 1 1 1 "close" (Startup.catalog summary))
                let build wsid = case Catalog.materialize wsid plan of
                        Right (bytes, _, _) -> bytes
                        Left err -> error err
                _ <- Runtime.handoff session 1 build (const (pure ())) $ \wsid -> MVar.putMVar submitted wsid
                wsid <- MVar.readMVar submitted
                STM.atomically (WAL.awaitDurable wal wsid)
                (_, root, content) <- right (Catalog.materialize wsid plan)
                descriptor <- maybe (fail "missing close descriptor") pure (Catalog.retainedLookup 1 root)
                bound <- right (Cell.binding (Startup.databaseIdentity summary) descriptor)
                CatalogStore.writeLifecycle tracked 1 wsid content
                value <- right (Cell.snapshot 0 "close")
                Cell.install tracked bound value
                STM.atomically (WAL.reportReadDurable wal 1 wsid)
            )
            (MVar.putMVar fixtureDone)
    _ <- await "descriptor fixture admission" (MVar.readMVar submitted)
    outcome <- await "descriptor close failure" (try (Runtime.close session) :: IO (Either SomeException ()))
    fixture <- await "descriptor fixture completion" (MVar.takeMVar fixtureDone)
    either (throwIO :: SomeException -> IO ()) pure fixture
    wasHit <- STM.readTVarIO hit
    check "late descriptor failure forbids successful close" (wasHit && case outcome of Left _ -> True; _ -> False)
    recovered <- Startup.open fs walDir WAL.defaultConfig pid
    check "data remains available after descriptor failure" (Startup.persisted recovered == WSID 1)

-- A background failure must stop the session even when nobody asks to close.
workerFailure :: IO ()
workerFailure = do
    (fs, _) <- Simulated.newSimulatedFS
    let tracked =
            fs
                { FS.openFile = \path mode ->
                    if FS.parent path == Just walDir && mode == FS.CreateNew
                        then fail "injected WAL provisioning failure"
                        else FS.openFile fs path mode
                }
        config = WAL.defaultConfig {WAL.preparedFiles = 0}
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.create tracked walDir config pid identity
    _ <- Runtime.withUse session $ \_ wal -> WAL.submit wal 1 (const "record") (const (pure ()))
    let observeFailure = STM.catchSTM (Runtime.readSummary session >> STM.retry) observe
        observe :: SomeException -> STM.STM ()
        observe _ = pure ()
    await "background terminal failure" (STM.atomically observeFailure)
    outcome <- await "failed worker cleanup" (try (Runtime.close session) :: IO (Either SomeException ()))
    check "worker failure is surfaced" (case outcome of Left _ -> True; _ -> False)
    _ <- Startup.open fs walDir WAL.defaultConfig pid
    pure ()

unexpectedWorkerReturn :: IO ()
unexpectedWorkerReturn = do
    (fs, _) <- Simulated.newSimulatedFS
    release <- MVar.newEmptyMVar
    let worker = Runtime.ExtensionWorker "early-return" (\_ -> MVar.takeMVar release) (pure ())
        extension = Runtime.Extension [worker] (pure ()) (\_ -> pure ()) (pure ())
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.createWith fs walDir WAL.defaultConfig pid identity (\_ _ -> pure [extension])
    MVar.putMVar release ()
    let observeFailure = STM.catchSTM (Runtime.readSummary session >> STM.retry) observe
        observe :: SomeException -> STM.STM ()
        observe _ = pure ()
    await "unexpected worker return" (STM.atomically observeFailure)
    result <- await "unexpected worker cleanup" (try (Runtime.close session) :: IO (Either SomeException ()))
    check "premature normal return is terminal" (case result of Left _ -> True; _ -> False)
    _ <- Startup.open fs walDir WAL.defaultConfig pid
    pure ()

-- An earlier return is still a failure if shutdown is committed while the
-- supervisor is delayed before publishing that worker's result.
workerReturnDuringStop :: IO ()
workerReturnDuringStop = do
    (fs, _) <- Simulated.newSimulatedFS
    release <- MVar.newEmptyMVar
    returned <- MVar.newEmptyMVar
    publish <- MVar.newEmptyMVar
    done <- MVar.newEmptyMVar
    stopped <- STM.newTVarIO False
    let worker = Runtime.ExtensionWorker "early-race" (\_ -> MVar.takeMVar release) (MVar.putMVar returned () >> MVar.takeMVar publish)
        extension = Runtime.Extension [worker] (pure ()) (\_ -> pure ()) (STM.writeTVar stopped True)
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.createWith fs walDir WAL.defaultConfig pid identity (\_ _ -> pure [extension])
    MVar.putMVar release ()
    await "worker returned before stop" (MVar.takeMVar returned)
    _ <- forkFinally (Runtime.close session) (MVar.putMVar done)
    await "stop committed after worker returned" (STM.atomically (STM.readTVar stopped >>= STM.check))
    MVar.putMVar publish ()
    result <- await "worker return race close" (MVar.takeMVar done)
    check "premature return stays terminal after stop" $ case result of
        Left err -> "worker exited: early-race" `isInfixOf` show err
        Right _ -> False
    _ <- Startup.open fs walDir WAL.defaultConfig pid
    pure ()

-- A retrieval failure must terminate the execution even when no close request
-- initiated the failure, and it must release the failed retrieval's lease.
retrievalFailure :: IO ()
retrievalFailure = do
    (fs, _) <- Simulated.newSimulatedFS
    handles <- MVar.newMVar []
    siblingReady <- MVar.newEmptyMVar
    siblingEntered <- MVar.newEmptyMVar
    siblingRelease <- MVar.newEmptyMVar
    never <- MVar.newEmptyMVar
    closeOne <- MVar.newEmptyMVar
    closeTwo <- MVar.newEmptyMVar
    armed <- STM.newTVarIO False
    hit <- STM.newTVarIO False
    let tracked =
            fs
                { FS.openFile = \path mode -> do
                    handle <- FS.openFile fs path mode
                    MVar.modifyMVar_ handles (pure . ((handle, path) :))
                    pure handle
                , FS.closeFile = \handle -> do
                    FS.closeFile fs handle
                    MVar.modifyMVar_ handles (pure . filter ((/= handle) . fst))
                , FS.readAt = \handle offset@(FS.Offset position) size -> do
                    current <- MVar.readMVar handles
                    inject <- STM.atomically $ do
                        enabled <- STM.readTVar armed
                        if enabled && position >= 36 && maybe False (\p -> FS.parent p == Just walDir) (lookup handle current)
                            then STM.writeTVar hit True >> pure True
                            else pure False
                    if inject then fail "injected WAL retrieval failure" else FS.readAt fs handle offset size
                }
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    let worker = Runtime.ExtensionWorker "retrieval-sibling" (\_ -> (MVar.putMVar siblingReady () >> MVar.takeMVar never) `Exception.finally` (MVar.putMVar siblingEntered () >> MVar.takeMVar siblingRelease)) (pure ())
        extension = Runtime.Extension [worker] (pure ()) (\_ -> pure ()) (pure ())
    session <- Runtime.createWith tracked walDir WAL.defaultConfig pid identity (\_ _ -> pure [extension])
    await "retrieval sibling ready" (MVar.takeMVar siblingReady)
    callerDone <- MVar.newEmptyMVar
    installed <- MVar.newEmptyMVar
    _ <-
        forkFinally
            ( Runtime.withUse session $ \summary wal -> do
                plan <- right (Catalog.prepareCreate 1 1 1 "retrieval" (Startup.catalog summary))
                let build wsid = case Catalog.materialize wsid plan of
                        Right (bytes, _, _) -> bytes
                        Left err -> error err
                _ <- Runtime.handoff session 1 build (const (pure ())) $ \wsid -> do
                    (_, root, _) <- right (Catalog.materialize wsid plan)
                    descriptor <- maybe (fail "missing retrieval descriptor") pure (Catalog.retainedLookup 1 root)
                    bound <- right (Cell.binding (Startup.databaseIdentity summary) descriptor)
                    state <- right (Cell.initial bound wsid "retrieval")
                    MVar.putMVar installed state
                _ <- MVar.readMVar installed
                STM.atomically (WAL.awaitDurable wal (WSID 1))
                STM.atomically (STM.writeTVar armed True)
                _ <- WAL.acquireRange wal 1 (WSID 0) (WSID 1)
                fail "retrieval unexpectedly succeeded"
            )
            (MVar.putMVar callerDone)
    caller <- await "failed retrieval" (MVar.takeMVar callerDone)
    wasHit <- STM.readTVarIO hit
    check "retrieval fault reached caller" (wasHit && case caller of Left _ -> True; _ -> False)
    await "retrieval sibling finalizer" (MVar.takeMVar siblingEntered)
    observed <- try (STM.atomically (Runtime.readSummary session)) :: IO (Either SomeException Startup.Summary)
    guardedResult <- try (STM.atomically (Runtime.guarded session STM.retry)) :: IO (Either SomeException ())
    contention <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either Startup.StartupError Startup.Summary)
    check "retrieval failure retains ownership during finalizer" (case contention of Left Startup.DatabaseInUse -> True; _ -> False)
    scanBefore <- Metadata.inspectReclamation fs
    check "retrieval failure does not publish reclamation" (Metadata.scanCovered scanBefore == WSID 0)
    _ <- forkFinally (Runtime.close session) (MVar.putMVar closeOne)
    _ <- forkFinally (Runtime.close session) (MVar.putMVar closeTwo)
    MVar.putMVar siblingRelease ()
    result <- await "retrieval first close" (MVar.takeMVar closeOne)
    resultTwo <- await "retrieval second close" (MVar.takeMVar closeTwo)
    let isRetrievalFailure outcome = case outcome of
            Left err -> "injected WAL retrieval failure" `isInfixOf` show err
            Right _ -> False
    check "retrieval failure remains the terminal cause" (isRetrievalFailure observed && isRetrievalFailure guardedResult && isRetrievalFailure result && isRetrievalFailure resultTwo)
    recovered <- Startup.open fs walDir WAL.defaultConfig pid
    check "retrieval failure preserves durable WAL" (Startup.persisted recovered == WSID 1)

extensionDrain :: IO ()
extensionDrain = do
    (fs, _) <- Simulated.newSimulatedFS
    frozen <- STM.newTVarIO False
    drained <- STM.newTVarIO False
    stopped <- STM.newTVarIO False
    joinEntered <- MVar.newEmptyMVar
    joinRelease <- MVar.newEmptyMVar
    let worker = Runtime.ExtensionWorker "fixture-extension" (\ack -> STM.atomically ((STM.readTVar stopped >>= STM.check) >> ack) >> MVar.putMVar joinEntered () >> MVar.takeMVar joinRelease) (pure ())
        extension = Runtime.Extension [worker] (STM.writeTVar frozen True) (\_ -> STM.readTVar drained >>= STM.check) (STM.writeTVar stopped True)
        factory _ _ = pure [extension]
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.createWith fs walDir WAL.defaultConfig pid identity factory
    done <- MVar.newEmptyMVar
    closer <- forkFinally (Runtime.close session) (MVar.putMVar done)
    await "extension freeze" (STM.atomically (STM.readTVar frozen >>= STM.check))
    pending <- MVar.tryReadMVar done
    check "extension drain blocks close" (isNothing pending)
    STM.atomically (STM.writeTVar drained True)
    await "extension worker join" (MVar.takeMVar joinEntered)
    killThread closer
    cancelled <- await "cancelled joining closer" (MVar.takeMVar done)
    check "joining closer can be cancelled" (case cancelled of Left _ -> True; _ -> False)
    contention <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either Startup.StartupError Startup.Summary)
    check "ownership retained while worker joins" (case contention of Left Startup.DatabaseInUse -> True; _ -> False)
    next <- MVar.newEmptyMVar
    _ <- forkFinally (Runtime.close session) (MVar.putMVar next)
    MVar.putMVar joinRelease ()
    result <- await "extension close" (MVar.takeMVar next)
    either (throwIO :: SomeException -> IO ()) pure result
    stoppedValue <- STM.readTVarIO stopped
    check "extension stop committed" stoppedValue

heldUserOnFailure :: IO ()
heldUserOnFailure = do
    (fs, _) <- Simulated.newSimulatedFS
    failWorker <- MVar.newEmptyMVar
    userEntered <- MVar.newEmptyMVar
    userRelease <- MVar.newEmptyMVar
    userDone <- MVar.newEmptyMVar
    let worker = Runtime.ExtensionWorker "failing-extension" (\_ -> MVar.takeMVar failWorker >> fail "extension failed") (pure ())
        extension = Runtime.Extension [worker] (pure ()) (\_ -> pure ()) (pure ())
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.createWith fs walDir WAL.defaultConfig pid identity (\_ _ -> pure [extension])
    _ <- forkFinally (Runtime.withUse session (\_ _ -> MVar.putMVar userEntered () >> MVar.takeMVar userRelease)) (MVar.putMVar userDone)
    await "protected user entered" (MVar.takeMVar userEntered)
    MVar.putMVar failWorker ()
    let observeFailure = STM.catchSTM (Runtime.readSummary session >> STM.retry) observe
        observe :: SomeException -> STM.STM ()
        observe _ = pure ()
    await "extension failure" (STM.atomically observeFailure)
    contested <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either Startup.StartupError Startup.Summary)
    check "failure retains ownership for protected users" (case contested of Left Startup.DatabaseInUse -> True; _ -> False)
    MVar.putMVar userRelease ()
    userResult <- await "protected user exits" (MVar.takeMVar userDone)
    either (throwIO :: SomeException -> IO ()) pure userResult
    result <- await "failure joins users" (try (Runtime.close session) :: IO (Either SomeException ()))
    check "failure propagates after user exit" (case result of Left _ -> True; _ -> False)
    _ <- Startup.open fs walDir WAL.defaultConfig pid
    pure ()

-- Cancellation must reach all siblings even if one finalizer needs another.
dependentWorkerFinalizers :: IO ()
dependentWorkerFinalizers = do
    (fs, _) <- Simulated.newSimulatedFS
    trigger <- MVar.newEmptyMVar
    dependentReady <- MVar.newEmptyMVar
    waitingReady <- MVar.newEmptyMVar
    dependentDone <- MVar.newEmptyMVar
    waitingEntered <- MVar.newEmptyMVar
    never <- MVar.newEmptyMVar
    let dependent = Runtime.ExtensionWorker "dependent" (\_ -> (MVar.putMVar dependentReady () >> MVar.takeMVar never) `Exception.finally` MVar.putMVar dependentDone ()) (pure ())
        waiting = Runtime.ExtensionWorker "waiting" (\_ -> (MVar.putMVar waitingReady () >> MVar.takeMVar never) `Exception.finally` (MVar.putMVar waitingEntered () >> MVar.readMVar dependentDone)) (pure ())
        failing = Runtime.ExtensionWorker "failing" (\_ -> MVar.takeMVar trigger >> fail "trigger teardown") (pure ())
        extension = Runtime.Extension [dependent, waiting, failing] (pure ()) (\_ -> pure ()) (pure ())
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.createWith fs walDir WAL.defaultConfig pid identity (\_ _ -> pure [extension])
    await "dependent worker ready" (MVar.takeMVar dependentReady)
    await "waiting worker ready" (MVar.takeMVar waitingReady)
    MVar.putMVar trigger ()
    await "dependent finalizer" (MVar.readMVar dependentDone)
    await "waiting finalizer" (MVar.takeMVar waitingEntered)
    result <- await "dependent worker teardown" (try (Runtime.close session) :: IO (Either SomeException ()))
    check "dependent failure surfaced" (case result of Left _ -> True; _ -> False)
    _ <- Startup.open fs walDir WAL.defaultConfig pid
    pure ()

-- An extension failure remains the terminal cause while a sibling is being
-- cancelled and held in its finalizer.
firstExtensionFailure :: IO ()
firstExtensionFailure = do
    (fs, _) <- Simulated.newSimulatedFS
    failGate <- MVar.newEmptyMVar
    workerReady <- MVar.newEmptyMVar
    finalizerEntered <- MVar.newEmptyMVar
    finalizerRelease <- MVar.newEmptyMVar
    never <- MVar.newEmptyMVar
    let failed = Runtime.ExtensionWorker "first-failure" (\_ -> MVar.takeMVar failGate >> fail "extension root cause") (pure ())
        held =
            Runtime.ExtensionWorker
                "held-sibling"
                ( \_ ->
                    (MVar.putMVar workerReady () >> MVar.takeMVar never)
                        `Exception.finally` (MVar.putMVar finalizerEntered () >> MVar.takeMVar finalizerRelease >> fail "sibling finalizer failure")
                )
                (pure ())
        extension = Runtime.Extension [failed, held] (pure ()) (\_ -> pure ()) (pure ())
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.createWith fs walDir WAL.defaultConfig pid identity (\_ _ -> pure [extension])
    await "sibling ready" (MVar.takeMVar workerReady)
    MVar.putMVar failGate ()
    await "sibling finalizer" (MVar.takeMVar finalizerEntered)
    observed <- try (STM.atomically (Runtime.readSummary session)) :: IO (Either SomeException Startup.Summary)
    check "first failure remains visible while sibling finalizes" $
        case observed of
            Left err -> "extension root cause" `isInfixOf` show err
            Right _ -> False
    contested <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either Startup.StartupError Startup.Summary)
    check "failure teardown retains ownership" (case contested of Left Startup.DatabaseInUse -> True; _ -> False)
    closer <- MVar.newEmptyMVar
    _ <- forkFinally (Runtime.close session) (MVar.putMVar closer)
    pending <- MVar.tryReadMVar closer
    check "close waits for sibling finalizer" (isNothing pending)
    MVar.putMVar finalizerRelease ()
    result <- await "first failure close" (MVar.takeMVar closer)
    check "close preserves first failure" $
        case result of
            Left err -> "extension root cause" `isInfixOf` show err && "sibling finalizer failure" `isInfixOf` show err
            Right _ -> False
    _ <- Startup.open fs walDir WAL.defaultConfig pid
    pure ()

-- A failed lock close must remain visible alongside the earlier worker fault.
failedLockCloseAfterFailure :: IO ()
failedLockCloseAfterFailure = do
    (fs, _) <- Simulated.newSimulatedFS
    handles <- MVar.newMVar []
    failGate <- MVar.newEmptyMVar
    lockClosed <- MVar.newEmptyMVar
    releaseFailure <- MVar.newEmptyMVar
    firstDone <- MVar.newEmptyMVar
    secondDone <- MVar.newEmptyMVar
    let file name = either error id (FS.fileName name)
        lockPath = FS.root FS.</> file "db.lock"
        tracked =
            fs
                { FS.openFile = \path mode -> do
                    handle <- FS.openFile fs path mode
                    MVar.modifyMVar_ handles (pure . ((handle, path) :))
                    pure handle
                , FS.closeFile = \handle -> do
                    current <- MVar.readMVar handles
                    FS.closeFile fs handle
                    MVar.modifyMVar_ handles (pure . filter ((/= handle) . fst))
                    when (lookup handle current == Just lockPath) $ do
                        MVar.putMVar lockClosed ()
                        MVar.takeMVar releaseFailure
                        fail "lock close injected after release"
                }
        worker = Runtime.ExtensionWorker "root-fault" (\_ -> MVar.takeMVar failGate >> fail "first extension fault") (pure ())
        extension = Runtime.Extension [worker] (pure ()) (\_ -> pure ()) (pure ())
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.createWith tracked walDir WAL.defaultConfig pid identity (\_ _ -> pure [extension])
    MVar.putMVar failGate ()
    await "injected lock close" (MVar.takeMVar lockClosed)
    _ <- forkFinally (Runtime.close session) (MVar.putMVar firstDone)
    _ <- forkFinally (Runtime.close session) (MVar.putMVar secondDone)
    MVar.putMVar releaseFailure ()
    first <- await "first failed closer" (MVar.takeMVar firstDone)
    second <- await "second failed closer" (MVar.takeMVar secondDone)
    let diagnostics outcome = case outcome of
            Left err -> "first extension fault" `isInfixOf` show err && "lock close injected after release" `isInfixOf` show err
            Right _ -> False
    check "both closers observe root and lock close failure" (diagnostics first && diagnostics second && show first == show second)
    _ <- Startup.open fs walDir WAL.defaultConfig pid
    pure ()

partialLaunch :: IO ()
partialLaunch = do
    (fs, _) <- Simulated.newSimulatedFS
    handles <- MVar.newMVar []
    launched <- MVar.newEmptyMVar
    launchGate <- MVar.newEmptyMVar
    closeEntered <- MVar.newEmptyMVar
    closeGate <- MVar.newEmptyMVar
    done <- MVar.newEmptyMVar
    let file name = either error id (FS.fileName name)
        lockPath = FS.root FS.</> file "db.lock"
        tracked =
            fs
                { FS.openFile = \path mode -> do
                    handle <- FS.openFile fs path mode
                    MVar.modifyMVar_ handles (pure . ((handle, path) :))
                    pure handle
                , FS.closeFile = \handle -> do
                    current <- MVar.readMVar handles
                    when (lookup handle current == Just lockPath) (MVar.putMVar closeEntered () >> MVar.takeMVar closeGate)
                    FS.closeFile fs handle
                    MVar.modifyMVar_ handles (pure . filter ((/= handle) . fst))
                }
        hook index = when (index == 2) (MVar.putMVar launched () >> MVar.takeMVar launchGate)
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    opener <- forkFinally (Runtime.createWithLaunchHook tracked walDir WAL.defaultConfig pid identity hook) (MVar.putMVar done)
    await "partial launch" (MVar.takeMVar launched)
    early <- MVar.tryReadMVar done
    check "no handle before all workers launch" (isNothing early)
    killThread opener
    await "partial launch lock finalizer" (MVar.takeMVar closeEntered)
    contention <- try (Startup.open fs walDir WAL.defaultConfig pid) :: IO (Either Startup.StartupError Startup.Summary)
    check "partial launch retains lock through finalizer" (case contention of Left Startup.DatabaseInUse -> True; _ -> False)
    MVar.putMVar closeGate ()
    result <- await "cancelled partial launch" (MVar.takeMVar done)
    check "partial launch cancellation is surfaced" (case result of Left _ -> True; _ -> False)
    _ <- Startup.open fs walDir WAL.defaultConfig pid
    (second, _) <- Simulated.newSimulatedFS
    failed <- try (Runtime.createWithLaunchHook second walDir WAL.defaultConfig pid identity (\index -> when (index == 2) (fail "launch injection"))) :: IO (Either SomeException Runtime.Session)
    check "launch failure is surfaced" (case failed of Left _ -> True; _ -> False)
    _ <- Startup.open second walDir WAL.defaultConfig pid
    pure ()

-- An opener cancellation after a separate launch failure must not interrupt
-- the owner's already-running worker teardown.
launchFailureCancellation :: IO ()
launchFailureCancellation = do
    (fs, _) <- Simulated.newSimulatedFS
    handles <- MVar.newMVar []
    syncEntered <- MVar.newEmptyMVar
    syncRelease <- MVar.newEmptyMVar
    selected <- MVar.newEmptyMVar
    closeEntered <- MVar.newEmptyMVar
    closeRelease <- MVar.newEmptyMVar
    done <- MVar.newEmptyMVar
    let file name = either error id (FS.fileName name)
        lockPath = FS.root FS.</> file "db.lock"
        tracked =
            fs
                { FS.openFile = \path mode -> do
                    handle <- FS.openFile fs path mode
                    MVar.modifyMVar_ handles (pure . ((handle, path) :))
                    pure handle
                , FS.syncFile = \handle -> do
                    current <- MVar.readMVar handles
                    when (maybe False (\path -> FS.parent path == Just walDir) (lookup handle current)) $ do
                        MVar.putMVar selected handle
                        MVar.putMVar syncEntered ()
                        MVar.takeMVar syncRelease
                    FS.syncFile fs handle
                , FS.closeFile = \handle -> do
                    chosen <- MVar.tryReadMVar selected
                    when (chosen == Just handle) (MVar.putMVar closeEntered () >> MVar.takeMVar closeRelease)
                    FS.closeFile fs handle
                    MVar.modifyMVar_ handles (pure . filter ((/= handle) . fst))
                }
        hook index = when (index == 5) (MVar.takeMVar syncEntered >> fail "independent launch failure")
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    opener <- forkFinally (Runtime.createWithLaunchHook tracked walDir WAL.defaultConfig pid identity hook) (MVar.putMVar done)
    await "worker finalizer after launch failure" (MVar.takeMVar closeEntered)
    before <- FS.readEntireFile fs lockPath
    killThread opener
    contender <- try (Startup.open fs walDir WAL.defaultConfig (pure "contender")) :: IO (Either Startup.StartupError Startup.Summary)
    after <- FS.readEntireFile fs lockPath
    pending <- MVar.tryReadMVar done
    check "cancellation during teardown retains lock and PID" (case contender of Left Startup.DatabaseInUse -> before == after && isNothing pending; _ -> False)
    MVar.putMVar closeRelease ()
    result <- await "cancelled opener after worker joined" (MVar.takeMVar done)
    check "cancelled opener did not return a session" (case result of Left _ -> True; _ -> False)
    _ <- Startup.open fs walDir WAL.defaultConfig pid
    pure ()

-- Repeated cancellation of the opener cannot interrupt the owner's cleanup.
launchFailureDoubleCancellation :: IO ()
launchFailureDoubleCancellation = do
    (fs, _) <- Simulated.newSimulatedFS
    handles <- MVar.newMVar []
    ready <- MVar.newEmptyMVar
    finalizer <- MVar.newEmptyMVar
    release <- MVar.newEmptyMVar
    never <- MVar.newEmptyMVar
    unlocked <- MVar.newEmptyMVar
    done <- MVar.newEmptyMVar
    let file name = either error id (FS.fileName name)
        lockPath = FS.root FS.</> file "db.lock"
        tracked =
            fs
                { FS.openFile = \path mode -> do
                    handle <- FS.openFile fs path mode
                    MVar.modifyMVar_ handles (pure . ((handle, path) :))
                    pure handle
                , FS.closeFile = \handle -> do
                    current <- MVar.readMVar handles
                    FS.closeFile fs handle
                    MVar.modifyMVar_ handles (pure . filter ((/= handle) . fst))
                    when (lookup handle current == Just lockPath) (MVar.putMVar unlocked ())
                }
        worker = Runtime.ExtensionWorker "gated-finalizer" (\_ -> (MVar.putMVar ready () >> MVar.takeMVar never) `Exception.finally` (MVar.putMVar finalizer () >> MVar.takeMVar release)) (pure ())
        extension = Runtime.Extension [worker] (pure ()) (\_ -> pure ()) (pure ())
        hook index = when (index == 7) (MVar.takeMVar ready >> fail "launch failed")
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    opener <- forkFinally (Runtime.createWithFactoryAndLaunchHook tracked walDir WAL.defaultConfig pid identity (\_ _ -> pure [extension]) hook) (MVar.putMVar done)
    await "extension finalizer entered" (MVar.takeMVar finalizer)
    killThread opener
    contender <- try (Startup.open fs walDir WAL.defaultConfig (pure "contender")) :: IO (Either Startup.StartupError Startup.Summary)
    check "first cancellation keeps lock" (case contender of Left Startup.DatabaseInUse -> True; _ -> False)
    killThread opener
    _ <- await "twice-cancelled opener" (MVar.takeMVar done)
    stillLocked <- try (Startup.open fs walDir WAL.defaultConfig (pure "contender")) :: IO (Either Startup.StartupError Startup.Summary)
    check "second cancellation keeps lock" (case stillLocked of Left Startup.DatabaseInUse -> True; _ -> False)
    MVar.putMVar release ()
    await "owner releases lock after finalizer" (MVar.takeMVar unlocked)
    _ <- Startup.open fs walDir WAL.defaultConfig pid
    pure ()

-- Check both sides of scoped readiness, including cancellation before the
-- application's action starts and a lock finalizer held during cleanup.
scopedAcquisitionCancellation :: IO ()
scopedAcquisitionCancellation = forM_ [False, True] $ \afterReady -> do
    (fs, _) <- Simulated.newSimulatedFS
    handles <- MVar.newMVar []
    entered <- MVar.newEmptyMVar
    gate <- MVar.newEmptyMVar
    closeEntered <- MVar.newEmptyMVar
    closeRelease <- MVar.newEmptyMVar
    closeCount <- STM.newTVarIO (0 :: Int)
    done <- MVar.newEmptyMVar
    let file name = either error id (FS.fileName name)
        lockPath = FS.root FS.</> file "db.lock"
        tracked =
            fs
                { FS.openFile = \path mode -> do
                    handle <- FS.openFile fs path mode
                    MVar.modifyMVar_ handles (pure . ((handle, path) :))
                    pure handle
                , FS.closeFile = \handle -> do
                    current <- MVar.readMVar handles
                    when (lookup handle current == Just lockPath) $ do
                        STM.atomically (STM.modifyTVar' closeCount (+ 1))
                        MVar.putMVar closeEntered ()
                        MVar.takeMVar closeRelease
                    FS.closeFile fs handle
                    MVar.modifyMVar_ handles (pure . filter ((/= handle) . fst))
                }
        pause = MVar.putMVar entered () >> MVar.takeMVar gate
        pid = (unless afterReady pause) >> pure "123"
        identity = pure (ByteString.pack [0 .. 15])
        action _ = when afterReady pause
    opener <- forkFinally (Runtime.withCreate tracked walDir WAL.defaultConfig pid identity action) (MVar.putMVar done)
    await "scoped acquisition boundary" (MVar.takeMVar entered)
    killThread opener
    await "scoped lock finalizer" (MVar.takeMVar closeEntered)
    contender <- try (Startup.open fs walDir WAL.defaultConfig (pure "contender")) :: IO (Either Startup.StartupError Startup.Summary)
    pending <- MVar.tryReadMVar done
    check "scoped cancellation retains lock through finalizer" (case contender of Left Startup.DatabaseInUse -> isNothing pending; _ -> False)
    MVar.putMVar closeRelease ()
    result <- await "scoped cancellation completes" (MVar.takeMVar done)
    check "scoped action cancelled" (case result of Left _ -> True; _ -> False)
    count <- STM.readTVarIO closeCount
    check "scoped owner closes exactly once" (count == 1)
    if afterReady
        then voidStartupOpen fs
        else Runtime.withCreate fs walDir WAL.defaultConfig (pure "after") identity (const (pure ()))
  where
    voidStartupOpen fs = do
        _ <- Startup.open fs walDir WAL.defaultConfig (pure "after")
        pure ()

pendingSubmissionAtClose :: IO ()
pendingSubmissionAtClose = do
    (fs, _) <- Simulated.newSimulatedFS
    let pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    session <- Runtime.create fs walDir WAL.defaultConfig pid identity
    preparing <- MVar.newEmptyMVar
    resume <- MVar.newEmptyMVar
    result <- MVar.newEmptyMVar
    _ <-
        forkFinally
            ( Runtime.withUse session $ \_ _ -> do
                MVar.putMVar preparing ()
                MVar.takeMVar resume
                Runtime.handoff session 1 (const "not submitted") (const (pure ())) (const (pure ()))
            )
            (MVar.putMVar result)
    await "preparing before freeze" (MVar.takeMVar preparing)
    closeDone <- MVar.newEmptyMVar
    _ <- forkFinally (Runtime.close session) (MVar.putMVar closeDone)
    await "freeze before submission" (STM.atomically (Runtime.awaitClosing session))
    MVar.putMVar resume ()
    submission <- await "unsubmitted attempt" (MVar.takeMVar result)
    check "unsubmitted preparation is closed without a WSID" (case submission of Right WAL.Closed -> True; _ -> False)
    closed <- await "close after unsubmitted attempt" (MVar.takeMVar closeDone)
    either (throwIO :: SomeException -> IO ()) pure closed
    scan <- Metadata.inspectReclamation fs
    check "unsubmitted attempt leaves P at zero" (Metadata.scanCovered scan == WSID 0)

probeLock :: FilePath -> IO ()
probeLock directory = do
    fs <- Linux.newLinuxFS directory
    result <- try (Startup.open fs walDir WAL.defaultConfig (pure "probe")) :: IO (Either Startup.StartupError Startup.Summary)
    case result of
        Left Startup.DatabaseInUse -> pure ()
        _ -> fail "independent process acquired owned database"

holdLock :: FilePath -> IO ()
holdLock directory = do
    fs <- Linux.newLinuxFS directory
    _ <- Runtime.create fs walDir WAL.defaultConfig (pure "child") (pure (ByteString.pack [0 .. 15]))
    putStrLn "ready"
    IO.hFlush IO.stdout
    STM.atomically STM.retry

linuxProcesses :: IO ()
linuxProcesses = do
    base <- Directory.getTemporaryDirectory
    pid <- Process.getProcessID
    executable <- Environment.getExecutablePath
    let parentDir = base FilePath.</> ("convent-runtime-" ++ show pid)
        ownedDir = parentDir FilePath.</> "owned"
        deathDir = parentDir FilePath.</> "death"
    bracket (Directory.createDirectory parentDir >> pure parentDir) Directory.removePathForcibly $ \_ -> do
        Directory.createDirectory ownedDir
        fs <- Linux.newLinuxFS ownedDir
        session <- Runtime.create fs walDir WAL.defaultConfig (pure "parent") (pure (ByteString.pack [0 .. 15]))
        probe <- Process.forkProcess (Process.executeFile executable True ["--probe-lock", ownedDir] Nothing)
        probeStatus <- await "independent process probe" (Process.getProcessStatus True False probe)
        check "separate exec cannot acquire held lock" (probeStatus == Just (Process.Exited ExitSuccess))
        Runtime.close session
        _ <- Startup.open fs walDir WAL.defaultConfig (pure "parent")
        Directory.createDirectory deathDir
        (readEnd, writeEnd) <- PosixIO.createPipe
        child <- Process.forkProcess $ do
            PosixIO.closeFd readEnd
            _ <- PosixIO.dupTo writeEnd PosixIO.stdOutput
            PosixIO.closeFd writeEnd
            Process.executeFile executable True ["--hold-lock", deathDir] Nothing
        PosixIO.closeFd writeEnd
        stream <- PosixIO.fdToHandle readEnd
        ready <- await "child owner ready" (IO.hGetLine stream)
        check "child initialized" (ready == "ready")
        childFS <- Linux.newLinuxFS deathDir
        contention <- try (Startup.open childFS walDir WAL.defaultConfig (pure "parent")) :: IO (Either Startup.StartupError Startup.Summary)
        check "child owns lock" (case contention of Left Startup.DatabaseInUse -> True; _ -> False)
        Signals.signalProcess Signals.sigKILL child
        status <- await "owner death" (Process.getProcessStatus True False child)
        check "owner was killed" (case status of Just (Process.Terminated _ _) -> True; _ -> False)
        IO.hClose stream
        reopened <- Startup.open childFS walDir WAL.defaultConfig (pure "parent")
        check "lock reacquired after owner death" (Startup.persisted reopened == WSID 0)
