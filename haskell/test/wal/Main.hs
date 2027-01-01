{-# LANGUAGE OverloadedStrings #-}

module Main (main) where

import Control.Concurrent (forkFinally, killThread, throwTo, yield)
import Control.Concurrent.MVar qualified as MVar
import Control.Concurrent.STM qualified as STM
import Control.Exception (SomeException)
import Control.Exception qualified as Exception
import Control.Monad (forM_, unless, when)
import ConventDB.CRC32C qualified as CRC32C
import ConventDB.FS (Offset (Offset), OpenMode (CreateNew))
import ConventDB.FS qualified as FS
import ConventDB.FS.Linux qualified as Linux
import ConventDB.FS.Simulated qualified as Simulated
import ConventDB.Metadata qualified as Metadata
import ConventDB.Service qualified as Service
import ConventDB.WAL qualified as WAL
import ConventDB.WAL.Codec qualified as Codec
import ConventDB.WAL.Completion qualified as Completion
import ConventDB.WAL.Dispatch qualified as Dispatch
import ConventDB.WAL.FileExecutor qualified as FileExecutor
import ConventDB.WAL.FilePool qualified as FilePool
import ConventDB.WAL.FileProgress qualified as FileProgress
import ConventDB.WAL.Queue qualified as Queue
import ConventDB.WAL.Recovery qualified as Recovery
import ConventDB.WSID (WSID (WSID))
import Data.Binary.Put qualified as Put
import Data.ByteString qualified as ByteString
import Data.ByteString.Lazy qualified as ByteString.Lazy
import Data.List (sort)
import Data.Maybe (isNothing)
import Data.Word (Word8)
import GHC.Conc (BlockReason (BlockedOnSTM), ThreadStatus (ThreadBlocked), threadStatus)
import Numeric (readHex)
import System.Directory qualified as Directory
import System.FilePath qualified as FilePath
import System.Posix.Process (getProcessID)
import System.Timeout qualified as Timeout

data TestCancellation = TestCancellation deriving (Show)

instance Exception.Exception TestCancellation where
    toException = Exception.asyncExceptionToException
    fromException = Exception.asyncExceptionFromException

hex :: String -> ByteString.ByteString
hex [] = ByteString.empty
hex (a : b : rest) = ByteString.cons (fromIntegral (fst (head (readHex [a, b])) :: Int) :: Word8) (hex rest)
hex _ = error "odd hex"

check :: String -> Bool -> IO ()
check name ok = unless ok (error name)

main :: IO ()
main = do
    let header0 = hex "4356444257414c0001000000000000000000000000000000000000000000000073823c70"
        header42 = hex "4356444257414c00010000002a0000000000000000000000080706050403020100d78eff"
        record = hex "21090706050403020188776655443322110300000003212e3c437fbe"
        eof = hex "2e090706050403020169683239"
        w = WSID 0x0102030405060709
    check "header 0" (Codec.encodeHeader (Codec.Header 0 (WSID 0)) == header0)
    check "header 42" (Codec.encodeHeader (Codec.Header 42 (WSID 0x0102030405060708)) == header42)
    check "header decode" (Codec.decodeHeader 42 header42 == Right (Codec.Header 42 (WSID 0x0102030405060708)))
    check "record" (Codec.encodeRecord w 0x1122334455667788 "\x03\x21\x2e" == Right record)
    check "record decode" (Codec.decodeRecord record == Right (Codec.Ordinary w 0x1122334455667788 "\x03\x21\x2e", 28))
    check "EOF" (Codec.encodeEOF w == eof && Codec.decodeRecord eof == Right (Codec.EOF w, 13))
    check "short record" (Codec.decodeRecord (ByteString.take 27 record) == Left Codec.InvalidRecord)
    check "empty content" (Codec.encodeRecord w 0 "" == Left Codec.InvalidLength)
    check "filename" (Codec.parseFilename (Codec.filename 42) == Just 42 && isNothing (Codec.parseFilename "000000000000002A.wal"))
    candidateQueue <- Queue.new 2 4 (WSID 0)
    candidateEntered <- MVar.newEmptyMVar
    candidateRelease <- MVar.newEmptyMVar
    candidateDone <- MVar.newEmptyMVar
    candidateHook <- STM.newTVarIO False
    _ <-
        forkFinally
            ( Queue.submitWithCandidateHook
                candidateQueue
                1
                (const "\x01")
                (const (STM.writeTVar candidateHook True))
                (MVar.putMVar candidateEntered () >> MVar.takeMVar candidateRelease)
            )
            (MVar.putMVar candidateDone)
    entered <- Timeout.timeout 5000000 (MVar.takeMVar candidateEntered)
    check "candidate selected before freeze" (entered == Just ())
    frozen <- STM.atomically (Queue.closeAdmissions candidateQueue >> Queue.readAdmission candidateQueue)
    MVar.putMVar candidateRelease ()
    candidateResult <- Timeout.timeout 5000000 (MVar.takeMVar candidateDone)
    candidateAssigned <- STM.atomically (Queue.readAdmission candidateQueue)
    hookRan <- STM.readTVarIO candidateHook
    check "freeze wins candidate recheck without assignment or hook" (frozen == WSID 0 && candidateAssigned == WSID 0 && not hookRan && case candidateResult of Just (Right Queue.Closed) -> True; _ -> False)
    queue <- Queue.new 1 4 (WSID 0)
    submitted <- STM.newTVarIO (WSID 0)
    first <- Queue.submit queue 4 (const "\x01") (STM.writeTVar submitted)
    observed <- STM.readTVarIO submitted
    check "atomic submission hook" (first == Queue.Submitted (WSID 1) && observed == WSID 1)
    second <- Queue.submit queue 4 (const "\x02") (const (pure ()))
    check "reserve consumption" (second == Queue.Submitted (WSID 2))
    dispatched <- STM.atomically (Queue.takeDispatch queue)
    check "dispatch cursor" (fmap Queue.entryWSID dispatched == Just (WSID 1))
    waiting <- Queue.submit queue 4 (const "\x03") (const (pure ()))
    check "reserve wait" (waiting == Queue.AwaitReserve)
    woke <- STM.newEmptyTMVarIO
    ready <- STM.atomically (Queue.registerCapacityWakeup queue woke)
    check "registered wakeup" (not ready)
    Queue.replenish queue
    signalled <- STM.atomically (STM.tryReadTMVar woke)
    third <- Queue.submit queue 4 (const "\x03") (const (pure ()))
    check "replenishment wakeup" (signalled == Just () && third == Queue.Submitted (WSID 3))
    Queue.replenish queue
    invalid <- Queue.submit queue 4 (const "") (const (pure ()))
    final <- STM.atomically (Queue.readAdmission queue)
    check "invalid submission has no effect" (invalid == Queue.InvalidContent && final == WSID 3)
    exhaustedQueue <- Queue.new 1 1 (WSID maxBound)
    exhausted <- Queue.submit exhaustedQueue 1 (const "\x01") (const (pure ()))
    check "WSID exhaustion" (exhausted == Queue.Exhausted)
    STM.atomically (Queue.stop queue "failed")
    stopped <- Queue.submit queue 4 (const "\x01") (const (pure ()))
    check "terminal failure rejects admission" (stopped == Queue.Stopped "failed")
    reclaimQueue <- Queue.new 2 4 (WSID 0)
    _ <- Queue.submit reclaimQueue 1 (const "\x01") (const (pure ()))
    _ <- Queue.submit reclaimQueue 2 (const "\x02") (const (pure ()))
    _ <- Queue.submit reclaimQueue 1 (const "\x03") (const (pure ()))
    _ <- STM.atomically (Queue.takeDispatch reclaimQueue)
    _ <- STM.atomically (Queue.takeDispatch reclaimQueue)
    _ <- STM.atomically (Queue.takeDispatch reclaimQueue)
    STM.atomically (Queue.commitDispatchThrough reclaimQueue (WSID 3))
    STM.atomically (Queue.markReadDurable reclaimQueue 2 (WSID 3))
    gap <- STM.atomically (Queue.coveredThrough reclaimQueue (WSID 0))
    check "coverage remains contiguous" (gap == WSID 0)
    STM.atomically (Queue.markReadDurable reclaimQueue 1 (WSID 3))
    covered <- STM.atomically (Queue.coveredThrough reclaimQueue (WSID 0))
    check "coverage advances through mixed SUIDs" (covered == WSID 3)
    (selected, lease) <- STM.atomically (Queue.acquireRange reclaimQueue 1 (WSID 0) (WSID 1))
    STM.atomically (Queue.publishReclaimed reclaimQueue covered)
    (newSelection, newLease) <- STM.atomically (Queue.acquireRange reclaimQueue 1 (WSID 0) (WSID 3))
    check "new retrieval excludes published reclamation" (null newSelection)
    STM.atomically (Queue.release newLease)
    pinned <- STM.atomically (Queue.popThrough reclaimQueue)
    check "lease pins selected slots" (map Queue.entryWSID selected == [WSID 1] && isNothing pinned)
    STM.atomically (Queue.release lease)
    popped <- STM.atomically (Queue.popThrough reclaimQueue)
    check "release completes reclamation" (isNothing popped)
    (fs, _) <- Simulated.newSimulatedFS
    let fileName = either error id (FS.fileName "executor.wal")
        path = FS.root FS.</> fileName
    file <- FS.openFile fs path CreateNew
    FS.closeFile fs file
    sharedFailure <- STM.newTVarIO Nothing
    (executor, assignment) <- STM.atomically (FileExecutor.new 1 sharedFailure path)
    progress <- STM.atomically (FileExecutor.submitWrite executor (Offset 0) "bytes")
    STM.atomically (FileExecutor.finish executor)
    rejected <- Exception.try (STM.atomically (FileExecutor.submitWrite executor (Offset 5) "later")) :: IO (Either SomeException (STM.TVar FileExecutor.WriteProgress))
    check "finish rejects even with full queue" (either (const True) (const False) rejected)
    FileExecutor.runAssignment fs assignment
    result <- STM.atomically (FileExecutor.awaitProgress executor progress)
    check "write sync completes" (case result of FileExecutor.Synced -> True; _ -> False)
    closed <- STM.atomically (FileExecutor.awaitClosed executor)
    check "executor closes" (either (const False) (const True) closed)
    bytes <- FS.readEntireFile fs path
    check "executor wrote bytes" (bytes == "bytes")
    (failingFS, control) <- Simulated.newSimulatedFS
    failingFile <- FS.openFile failingFS path CreateNew
    FS.closeFile failingFS failingFile
    failedState <- STM.newTVarIO Nothing
    (failingExecutor, failingAssignment) <- STM.atomically (FileExecutor.new 1 failedState path)
    failingProgress <- STM.atomically (FileExecutor.submitWrite failingExecutor (Offset 0) "bytes")
    Simulated.injectFault control "syncFile" 1 (Simulated.Fail FS.OtherIOError)
    failedRun <- Exception.try (FileExecutor.runAssignment failingFS failingAssignment) :: IO (Either SomeException ())
    failedWait <- Exception.try (STM.atomically (FileExecutor.awaitProgress failingExecutor failingProgress)) :: IO (Either SomeException FileExecutor.WriteProgress)
    check "failed sync wakes waiters" (either (const True) (const False) failedRun && either (const True) (const False) failedWait)
    (poolFS, _) <- Simulated.newSimulatedFS
    poolFailure <- STM.newTVarIO Nothing
    service <- FilePool.new poolFS FS.root 0 0 2 poolFailure
    joins <-
        mapM
            ( \worker -> do
                done <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar done)
                pure done
            )
            (Service.workers service)
    let pool = Service.handle service
    STM.atomically (FilePool.requestFile pool)
    activated <- Timeout.timeout 5000000 (STM.atomically (FilePool.activateNext pool (WSID 0)))
    writeFile <- maybe (error "on-demand provisioning timed out") pure activated
    STM.atomically (FileExecutor.finish (FilePool.fileExecutor writeFile))
    completed <- Timeout.timeout 5000000 (STM.atomically (FileExecutor.awaitProgress (FilePool.fileExecutor writeFile) (FilePool.headerProgress writeFile)))
    check "on-demand prepared header" (case completed of Just FileExecutor.Synced -> True; _ -> False)
    _ <- STM.atomically (FileExecutor.awaitClosed (FilePool.fileExecutor writeFile))
    STM.atomically (FilePool.stop pool)
    joined <- Timeout.timeout 5000000 (mapM MVar.takeMVar joins)
    check "pool workers joined" (maybe False (all (either (const False) (const True))) joined)
    poolHeader <- FS.readEntireFile poolFS (FS.root FS.</> either error id (FS.fileName (Codec.filename 0)))
    check "prepared file header" (poolHeader == header0)
    completionFailure <- STM.newTVarIO Nothing
    completion <- Completion.new 2 (WSID 0) completionFailure
    (firstExecutor, _) <- STM.atomically (FileExecutor.new 1 completionFailure path)
    (secondExecutor, _) <- STM.atomically (FileExecutor.new 1 completionFailure path)
    firstProgress <- STM.newTVarIO FileExecutor.Queued
    secondProgress <- STM.newTVarIO FileExecutor.Synced
    STM.atomically $ do
        Completion.register completion firstExecutor firstProgress (Just (WSID 1))
        Completion.register completion secondExecutor secondProgress (Just (WSID 2))
    blocked <- STM.atomically ((Completion.advanceOne completion >> pure False) `STM.orElse` pure True)
    before <- STM.atomically (Completion.readDurable completion)
    check "later sync cannot advance durable prefix" (blocked && before == WSID 0)
    STM.atomically (STM.writeTVar firstProgress FileExecutor.Synced)
    _ <- STM.atomically (Completion.advanceOne completion)
    middle <- STM.atomically (Completion.readDurable completion)
    _ <- STM.atomically (Completion.advanceOne completion)
    after <- STM.atomically (Completion.readDurable completion)
    check "ordered completion publishes captured WSIDs" (middle == WSID 1 && after == WSID 2)
    (dispatchFS, _) <- Simulated.newSimulatedFS
    dispatchFailure <- STM.newTVarIO Nothing
    staged <- Queue.new 2 8 (WSID 0)
    poolService <- FilePool.new dispatchFS FS.root 0 1 4 dispatchFailure
    ordering <- Completion.new 4 (WSID 0) dispatchFailure
    dispatchService <- Dispatch.new staged (Service.handle poolService) ordering (Dispatch.Config 3 1000000 64) (WSID 0) dispatchFailure
    let allWorkers = Service.workers poolService ++ Service.workers dispatchService
    workerJoins <-
        mapM
            ( \worker -> do
                done <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar done)
                pure done
            )
            allWorkers
    _ <- Queue.submit staged 1 (const "\x01") (const (pure ()))
    _ <- Queue.submit staged 1 (const "\x02") (const (pure ()))
    _ <- Queue.submit staged 1 (const "\x03") (const (pure ()))
    STM.atomically (Dispatch.requestStop (Service.handle dispatchService))
    shutdown <- Timeout.timeout 5000000 (STM.atomically (Dispatch.awaitStopped (Service.handle dispatchService)))
    check "dispatch drains and stops" (case shutdown of Just () -> True; Nothing -> False)
    durable <- STM.atomically (Completion.readDurable ordering)
    check "dispatch publishes durable prefix" (durable == WSID 3)
    joinedWorkers <- Timeout.timeout 5000000 (mapM MVar.takeMVar workerJoins)
    check "dispatch workers joined" (maybe False (all (either (const False) (const True))) joinedWorkers)
    firstFile <- FS.readEntireFile dispatchFS (FS.root FS.</> either error id (FS.fileName (Codec.filename 0)))
    secondFile <- FS.readEntireFile dispatchFS (FS.root FS.</> either error id (FS.fileName (Codec.filename 1)))
    check "rollover seals first file" (ByteString.length firstFile == 101 && ByteString.length secondFile == 62)
    (recoveryFS, _) <- Simulated.newSimulatedFS
    let recoveryPath i = FS.root FS.</> either error id (FS.fileName (Codec.filename i))
        Right ordinary = Codec.encodeRecord (WSID 1) 7 "\x01"
    recoveryFile <- FS.openFile recoveryFS (recoveryPath 0) CreateNew
    FS.writeAt recoveryFS recoveryFile (Offset 0) (header0 <> ordinary <> Codec.encodeEOF (WSID 1))
    FS.closeFile recoveryFS recoveryFile
    gapFile <- FS.openFile recoveryFS (recoveryPath 2) CreateNew
    FS.writeAt recoveryFS gapFile (Offset 0) (Codec.encodeHeader (Codec.Header 2 (WSID 1)))
    FS.closeFile recoveryFS gapFile
    discovery <- Recovery.discover recoveryFS FS.root
    check "recovery does not cross file index gap" (map Recovery.scannedIndex (Recovery.lineage discovery) == [0] && Recovery.excluded discovery == [2])
    check "recovery captures sealed record" (case Recovery.lineage discovery of [f] -> Recovery.sealed f && Recovery.scannedRecords f == [Recovery.RecoveredRecord (WSID 1) 7 "\x01"]; _ -> False)
    check "recovery filters persisted records" (Recovery.replaySpan (WSID 1) discovery == Right (WSID 1, []))
    check "recovery captures replay span" (Recovery.replaySpan (WSID 0) discovery == Right (WSID 1, [Recovery.RecoveredRecord (WSID 1) 7 "\x01"]))
    let unknown = Recovery.Discovery [Recovery.ScannedFile 0 (Codec.Header 0 (WSID 0)) [Recovery.RecoveredRecord (WSID 1) 7 "\xff"] 62 False 62] []
    check "unknown replay tag is fatal" (Recovery.replaySpan (WSID 0) unknown == Left (Recovery.UnknownOperation (WSID 1) 7 255))
    check "unknown tag below persisted frontier is ignored" (Recovery.replaySpan (WSID 1) unknown == Right (WSID 1, []))
    (startupFS, startupControl) <- Simulated.newSimulatedFS
    Metadata.createReclamation startupFS
    metadataScan <- Metadata.inspectReclamation startupFS
    metadataCursor <- Metadata.stabilize startupFS metadataScan
    _ <- Metadata.forceStartup startupFS metadataCursor (WSID 1)
    let walDirectory = FS.root FS.</> either error id (FS.fileName "wal")
        walPath index = walDirectory FS.</> either error id (FS.fileName (Codec.filename index))
        Right nextRecord = Codec.encodeRecord (WSID 2) 7 "\x01"
    FS.createDirectory startupFS walDirectory
    a <- FS.openFile startupFS (walPath 0) CreateNew
    FS.writeAt startupFS a (Offset 0) (header0 <> ordinary <> ByteString.take 10 nextRecord)
    FS.syncFile startupFS a
    FS.closeFile startupFS a
    b <- FS.openFile startupFS (walPath 1) CreateNew
    FS.writeAt startupFS b (Offset 0) (Codec.encodeHeader (Codec.Header 1 (WSID 1)) <> nextRecord)
    FS.syncFile startupFS b
    FS.closeFile startupFS b
    Simulated.injectFault startupControl "removeFile" 3 (Simulated.CrashAfter Simulated.PowerLoss)
    interrupted <- Exception.try (Recovery.prepareStartup startupFS walDirectory) :: IO (Either SomeException Recovery.Startup)
    check "startup cleanup interrupted" (either (const True) (const False) interrupted)
    Simulated.restart startupControl
    resumed <- Recovery.prepareStartup startupFS walDirectory
    remaining <- FS.listDirectory startupFS walDirectory
    check "startup excludes successor before prefix retirement" (Recovery.startupDurability resumed == WSID 1 && null remaining)
    resumedAgain <- Recovery.prepareStartup startupFS walDirectory
    check "startup cleanup is repeatable" (Recovery.startupDurability resumedAgain == WSID 1 && null (Recovery.startupRecords resumedAgain))
    (barrierFS, _) <- Simulated.newSimulatedFS
    Metadata.createReclamation barrierFS
    FS.createDirectory barrierFS walDirectory
    barrierFile <- FS.openFile barrierFS (walPath 0) CreateNew
    let Right otherRecord = Codec.encodeRecord (WSID 2) 8 "\x02"
    FS.writeAt barrierFS barrierFile (Offset 0) (header0 <> ordinary <> otherRecord)
    FS.closeFile barrierFS barrierFile
    barrierStartup <- Recovery.prepareStartup barrierFS walDirectory
    check "recovery retains append position" (Recovery.appendTarget barrierStartup == Right (Recovery.ResumeFile 0 88 (WSID 2)))
    seen <- STM.newTQueueIO
    barrierEntered <- MVar.newEmptyMVar
    permit <- MVar.newEmptyMVar
    finished <- MVar.newEmptyMVar
    _ <- forkFinally (Recovery.finishStartup barrierFS barrierStartup (STM.atomically . STM.writeTQueue seen) (\units -> MVar.putMVar barrierEntered units >> MVar.takeMVar permit)) (MVar.putMVar finished)
    entered <- Timeout.timeout 5000000 (MVar.takeMVar barrierEntered)
    units <- maybe (error "startup barrier timed out") pure entered
    oldCursor <- Metadata.inspectReclamation barrierFS
    applied <- STM.atomically ((,) <$> STM.readTQueue seen <*> STM.readTQueue seen)
    check "global replay barrier precedes metadata" (units == [7, 8] && Metadata.scanCovered oldCursor == WSID 0 && applied == (Recovery.RecoveredRecord (WSID 1) 7 "\x01", Recovery.RecoveredRecord (WSID 2) 8 "\x02"))
    MVar.putMVar permit ()
    done <- Timeout.timeout 5000000 (MVar.takeMVar finished)
    result <- maybe (error "startup completion timed out") pure done
    check "startup forces captured durability" (either (const False) ((== WSID 2) . Metadata.cursorCovered) result)
    resumedFailure <- STM.newTVarIO Nothing
    resumedPool <- FilePool.newWithNext barrierFS walDirectory (Just 1) 0 4 resumedFailure
    resumedFile <- STM.atomically (FilePool.resumeTail (Service.handle resumedPool) (walPath 0) 0 88 (WSID 0) (WSID 2))
    resumedQueue <- Queue.new 2 4 (WSID 2)
    resumedCompletion <- Completion.new 4 (WSID 2) resumedFailure
    resumedDispatch <- Dispatch.newRecovered resumedQueue (Service.handle resumedPool) resumedCompletion (Dispatch.Config 1 1000000 1024) (WSID 2) (Just resumedFile) resumedFailure
    resumedJoins <-
        mapM
            ( \worker -> do
                done <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar done)
                pure done
            )
            (Service.workers resumedPool ++ Service.workers resumedDispatch)
    submittedAfterRecovery <- Queue.submit resumedQueue 7 (const "\x03") (const (pure ()))
    check "recovered allocator continues" (submittedAfterRecovery == Queue.Submitted (WSID 3))
    STM.atomically (Dispatch.requestStop (Service.handle resumedDispatch))
    resumedShutdown <- Timeout.timeout 5000000 (STM.atomically (Dispatch.awaitStopped (Service.handle resumedDispatch)))
    check "resumed WAL shutdown" (case resumedShutdown of Just () -> True; Nothing -> False)
    resumedJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar resumedJoins)
    check "resumed workers joined" (maybe False (all (either (const False) (const True))) resumedJoined)
    continued <- FS.readEntireFile barrierFS (walPath 0)
    check "append preserves recovered WAL" (ByteString.length continued == 114 && ByteString.take 88 continued == header0 <> ordinary <> otherRecord)
    secondStartup <- Recovery.prepareStartup barrierFS walDirectory
    _ <- Recovery.finishStartup barrierFS secondStartup (const (pure ())) (const (pure ()))
    sealFailure <- STM.newTVarIO Nothing
    sealPool <- FilePool.newWithNext barrierFS walDirectory (Just 1) 0 4 sealFailure
    sealFile <- STM.atomically (FilePool.resumeTail (Service.handle sealPool) (walPath 0) 0 114 (WSID 0) (WSID 3))
    sealQueue <- Queue.new 2 4 (WSID 3)
    sealCompletion <- Completion.new 4 (WSID 3) sealFailure
    sealDispatch <- Dispatch.newRecovered sealQueue (Service.handle sealPool) sealCompletion (Dispatch.Config 1 1000000 64) (WSID 3) (Just sealFile) sealFailure
    sealJoins <-
        mapM
            ( \worker -> do
                done <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar done)
                pure done
            )
            (Service.workers sealPool ++ Service.workers sealDispatch)
    _ <- Queue.submit sealQueue 7 (const "\x01") (const (pure ()))
    STM.atomically (Dispatch.requestStop (Service.handle sealDispatch))
    sealShutdown <- Timeout.timeout 5000000 (STM.atomically (Dispatch.awaitStopped (Service.handle sealDispatch)))
    check "recovered full tail shutdown" (case sealShutdown of Just () -> True; Nothing -> False)
    sealJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar sealJoins)
    check "recovered full tail workers joined" (maybe False (all (either (const False) (const True))) sealJoined)
    sealedTail <- FS.readEntireFile barrierFS (walPath 0)
    successor <- FS.readEntireFile barrierFS (walPath 1)
    check "recovered full tail seals before successor" (ByteString.drop 114 sealedTail == Codec.encodeEOF (WSID 3) && ByteString.take 36 successor == Codec.encodeHeader (Codec.Header 1 (WSID 3)))
    (facadeFS, _) <- Simulated.newSimulatedFS
    Metadata.createReclamation facadeFS
    FS.createDirectory facadeFS walDirectory
    facadeService <- WAL.start facadeFS walDirectory WAL.defaultConfig (const (pure ())) (const (pure ()))
    let facade = Service.handle facadeService
    facadeJoins <-
        mapM
            ( \worker -> do
                done <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar done)
                pure done
            )
            (Service.workers facadeService)
    submittedFacade <- WAL.submit facade 7 (const "\x01") (const (pure ()))
    check "facade admission" (submittedFacade == WAL.Submitted (WSID 1))
    durableFacade <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitDurable facade (WSID 1)))
    check "facade durability" (case durableFacade of Just () -> True; Nothing -> False)
    let Right ordinaryFrame = Codec.encodeRecord (WSID 1) 7 "\x01"
    bracketed <- WAL.withRange facade 7 (WSID 0) (WSID 1) (pure . map WAL.entryWSID)
    check "bracketed retrieval returns entries" (bracketed == [WSID 1])
    consumerFailure <- Exception.try (WAL.withRange facade 7 (WSID 0) (WSID 1) (const (Exception.throwIO (userError "consumer failure")))) :: IO (Either SomeException ())
    check "bracketed retrieval propagates consumer failure" (either (const True) (const False) consumerFailure)
    (retrievedFacade, facadeLease) <- WAL.acquireRange facade 7 (WSID 0) (WSID 1)
    check "durable payload recovered from disk" (map WAL.entryWSID retrievedFacade == [WSID 1] && map WAL.entryFrame retrievedFacade == [ordinaryFrame])
    STM.atomically (WAL.reportReadDurable facade 7 (WSID 1))
    (facadeStatus, persisted) <- STM.atomically ((,) <$> WAL.status facade (WSID 1) <*> WAL.readPersisted facade)
    check "facade reclamation and metadata ordering" (facadeStatus == WAL.Reclaimed && persisted <= WSID 1)
    STM.atomically (WAL.release facadeLease)
    STM.atomically (WAL.requestStop facade)
    facadeShutdown <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitStopped facade))
    check "facade shutdown" (case facadeShutdown of Just () -> True; Nothing -> False)
    facadeJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar facadeJoins)
    check "facade workers joined" (maybe False (all (either (const False) (const True))) facadeJoined)
    (retireFS, _) <- Simulated.newSimulatedFS
    retireFailure <- STM.newTVarIO Nothing
    retireService <- FilePool.new retireFS FS.root 0 0 4 retireFailure
    let retirePool = Service.handle retireService
    retireJoins <-
        mapM
            ( \worker -> do
                done <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar done)
                pure done
            )
            (Service.workers retireService)
    let createSealed predecessor lastWSID = do
            STM.atomically (FilePool.requestFile retirePool)
            file <- STM.atomically (FilePool.activateNext retirePool predecessor)
            progress <- STM.atomically $ do
                p <- FileExecutor.submitWrite (FilePool.fileExecutor file) (Offset 36) (Codec.encodeEOF lastWSID)
                FilePool.finishSealing file lastWSID
                pure p
            _ <- STM.atomically (FileExecutor.awaitProgress (FilePool.fileExecutor file) progress)
            _ <- STM.atomically (FileExecutor.awaitClosed (FilePool.fileExecutor file))
            STM.atomically (FilePool.confirmSeal file)
            pure file
    oldest <- createSealed (WSID 0) (WSID 1)
    _ <- createSealed (WSID 1) (WSID 2)
    forM_ [3 .. 20] $ \n -> do
        _ <- createSealed (WSID (n - 1)) (WSID n)
        pure ()
    releasedExecutors <- Timeout.timeout 5000000 $ STM.atomically $ do
        counts <- FilePool.retainedCounts retirePool
        STM.check (counts == (20, 0))
    check "sealed files release executors before retirement" (case releasedExecutors of Just () -> True; Nothing -> False)
    STM.atomically (FilePool.setReclaimable retirePool (WSID 1))
    equalityBlocked <- STM.atomically ((FilePool.awaitRetired retirePool 0 >> pure False) `STM.orElse` pure True)
    check "strict Q equality blocks retirement" equalityBlocked
    STM.atomically (FilePool.setReclaimable retirePool (WSID 3))
    persistedBlocked <- STM.atomically ((FilePool.awaitRetired retirePool 0 >> pure False) `STM.orElse` pure True)
    check "persisted frontier blocks retirement" persistedBlocked
    STM.atomically $ do
        STM.modifyTVar' (Queue.fileReaders (FilePool.fileRef oldest)) (+ 1)
        FilePool.setPersisted retirePool (WSID 2)
    oldestBlocked <- STM.atomically ((FilePool.awaitRetired retirePool 0 >> pure False) `STM.orElse` pure True)
    laterBlocked <- STM.atomically ((FilePool.awaitRetired retirePool 1 >> pure False) `STM.orElse` pure True)
    check "reader blocks oldest and later retirement" (oldestBlocked && laterBlocked)
    STM.atomically (STM.modifyTVar' (Queue.fileReaders (FilePool.fileRef oldest)) (subtract 1))
    retired <- Timeout.timeout 5000000 (STM.atomically (FilePool.awaitRetired retirePool 0 >> FilePool.awaitRetired retirePool 1))
    check "oldest-first retirement completes after release" (case retired of Just () -> True; Nothing -> False)
    STM.atomically (FilePool.stop retirePool)
    retireJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar retireJoins)
    check "retirement workers joined" (maybe False (all (either (const False) (const True))) retireJoined)
    (recycleFS, _) <- Simulated.newSimulatedFS
    let recycledOldPath = FS.root FS.</> either error id (FS.fileName (Codec.filename 0))
        recycledNewPath = FS.root FS.</> either error id (FS.fileName (Codec.filename 1))
    recycledOld <- FS.openFile recycleFS recycledOldPath CreateNew
    FS.writeAt recycleFS recycledOld (Offset 0) "old stale payload"
    FS.syncFile recycleFS recycledOld
    FS.closeFile recycleFS recycledOld
    recycleFailure <- STM.newTVarIO Nothing
    recycleService <- FilePool.new recycleFS FS.root 1 1 4 recycleFailure
    let recyclePool = Service.handle recycleService
    STM.atomically $ do
        FilePool.registerRecoveredSealed recyclePool recycledOldPath 0 17 (WSID 0) (WSID 1)
        FilePool.setReclaimable recyclePool (WSID 2)
        FilePool.setPersisted recyclePool (WSID 1)
    recycleJoins <-
        mapM
            ( \worker -> do
                done <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar done)
                pure done
            )
            (Service.workers recycleService)
    recycled <- Timeout.timeout 5000000 (STM.atomically (FilePool.awaitRetired recyclePool 0))
    check "eligible oldest is recycled" (case recycled of Just () -> True; Nothing -> False)
    emptyRecycled <- FS.readEntireFile recycleFS recycledNewPath
    check "recycled file is empty" (ByteString.null emptyRecycled)
    freshFile <- STM.atomically (FilePool.activateNext recyclePool (WSID 1))
    STM.atomically (FileExecutor.finish (FilePool.fileExecutor freshFile))
    _ <- STM.atomically (FileExecutor.awaitClosed (FilePool.fileExecutor freshFile))
    freshBytes <- FS.readEntireFile recycleFS recycledNewPath
    freshProgress <- STM.atomically (FileProgress.snapshot (Queue.fileProgress (FilePool.fileRef freshFile)))
    check "activated file retains header predecessor" (FileProgress.headerPredecessor freshProgress == WSID 1)
    check "recycled header cannot revive stale data" (freshBytes == Codec.encodeHeader (Codec.Header 1 (WSID 1)))
    STM.atomically (FilePool.stop recyclePool)
    recycleJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar recycleJoins)
    check "recycling workers joined" (maybe False (all (either (const False) (const True))) recycleJoined)
    let checksum bytes = ByteString.Lazy.toStrict (Put.runPut (Put.putWord32le (CRC32C.crc32c bytes)))
        emptyPrefix = ByteString.Lazy.toStrict (Put.runPut (Put.putWord8 0x21 >> Put.putWord64le 1 >> Put.putWord64le 7 >> Put.putWord32le 0))
        zeroFrame = emptyPrefix <> checksum emptyPrefix
    check "zero-length frame invalid even with valid checksum" (Codec.decodeRecord zeroFrame == Left Codec.InvalidLength)
    let corruptRecord = ByteString.take 27 record <> ByteString.singleton (ByteString.last record + 1)
    check "corrupt record checksum rejected" (Codec.decodeRecord corruptRecord == Left Codec.InvalidRecord)
    (versionFS, _) <- Simulated.newSimulatedFS
    let versionPath index = FS.root FS.</> either error id (FS.fileName (Codec.filename index))
        supportedHeader = Codec.encodeHeader (Codec.Header 5 (WSID 0))
        makeHeader version reserved =
            let prefix = ByteString.take 8 supportedHeader <> version <> ByteString.take 8 (ByteString.drop 12 supportedHeader) <> reserved <> ByteString.take 8 (ByteString.drop 24 supportedHeader)
             in prefix <> checksum prefix
        zero = "\x00\x00\x00\x00"
        nonzero = "\x01\x00\x00\x00"
        v1 = "\x01\x00\x00\x00"
        v2 = "\x02\x00\x00\x00"
        unsupportedHeader = makeHeader v2 nonzero
    check "supported header accepts zero reserved" (Codec.decodeHeader 5 (makeHeader v1 zero) == Right (Codec.Header 5 (WSID 0)))
    check "supported header rejects nonzero reserved" (Codec.decodeHeader 5 (makeHeader v1 nonzero) == Left Codec.InvalidHeader)
    check "unsupported header with zero reserved" (Codec.decodeHeader 5 (makeHeader v2 zero) == Left (Codec.UnsupportedVersion 2))
    check "unsupported header with nonzero reserved" (Codec.decodeHeader 5 unsupportedHeader == Left (Codec.UnsupportedVersion 2))
    earlyInvalid <- FS.openFile versionFS (versionPath 0) CreateNew
    FS.writeAt versionFS earlyInvalid (Offset 0) "invalid"
    FS.closeFile versionFS earlyInvalid
    lateUnsupported <- FS.openFile versionFS (versionPath 5) CreateNew
    FS.writeAt versionFS lateUnsupported (Offset 0) unsupportedHeader
    FS.closeFile versionFS lateUnsupported
    let versionTemporaryPath = FS.root FS.</> either error id (FS.fileName ".wal-recycle.tmp")
    versionTemporary <- FS.openFile versionFS versionTemporaryPath CreateNew
    FS.writeAt versionFS versionTemporary (Offset 0) "temporary"
    FS.closeFile versionFS versionTemporary
    versionResult <- Exception.try (Recovery.prepareStartup versionFS FS.root) :: IO (Either Recovery.RecoveryError Recovery.Startup)
    check "unsupported version beyond invalid prefix is fatal" (case versionResult of Left (Recovery.UnsupportedWALVersion 5 2) -> True; _ -> False)
    stillPresent <- FS.listDirectory versionFS FS.root
    check "version preflight is read-only" (length stillPresent == 3)
    earlyBytes <- FS.readEntireFile versionFS (versionPath 0)
    lateBytes <- FS.readEntireFile versionFS (versionPath 5)
    temporaryBytes <- FS.readEntireFile versionFS versionTemporaryPath
    check "version preflight preserves file contents" (earlyBytes == "invalid" && lateBytes == unsupportedHeader && temporaryBytes == "temporary")
    (stabilizeFS, stabilizeControl) <- Simulated.newSimulatedFS
    Metadata.createReclamation stabilizeFS
    FS.createDirectory stabilizeFS walDirectory
    volatileFile <- FS.openFile stabilizeFS (walPath 0) CreateNew
    FS.writeAt stabilizeFS volatileFile (Offset 0) (header0 <> ordinary)
    FS.closeFile stabilizeFS volatileFile
    Simulated.injectFault stabilizeControl "listDirectory" 1 (Simulated.CrashBefore Simulated.ProcessCrash)
    _ <- Exception.try (FS.listDirectory stabilizeFS walDirectory) :: IO (Either SomeException [FS.FileName])
    Simulated.restart stabilizeControl
    stabilized <- Recovery.prepareStartup stabilizeFS walDirectory
    check "process crash exposes valid replay input" (Recovery.startupDurability stabilized == WSID 1)
    Simulated.injectFault stabilizeControl "listDirectory" 1 (Simulated.CrashBefore Simulated.PowerLoss)
    _ <- Exception.try (FS.listDirectory stabilizeFS walDirectory) :: IO (Either SomeException [FS.FileName])
    Simulated.restart stabilizeControl
    afterPowerLoss <- Recovery.discover stabilizeFS walDirectory
    check "startup sync preserves inputs across later power loss" (case Recovery.lineage afterPowerLoss of [f] -> Recovery.scannedRecords f == [Recovery.RecoveredRecord (WSID 1) 7 "\x01"]; _ -> False)
    (recycleCrashFS, recycleCrashControl) <- Simulated.newSimulatedFS
    Metadata.createReclamation recycleCrashFS
    crashScan <- Metadata.inspectReclamation recycleCrashFS
    crashCursor <- Metadata.stabilize recycleCrashFS crashScan
    _ <- Metadata.forceStartup recycleCrashFS crashCursor (WSID 1)
    FS.createDirectory recycleCrashFS walDirectory
    crashOld <- FS.openFile recycleCrashFS (walPath 0) CreateNew
    FS.writeAt recycleCrashFS crashOld (Offset 0) (header0 <> ordinary <> Codec.encodeEOF (WSID 1))
    FS.syncFile recycleCrashFS crashOld
    FS.closeFile recycleCrashFS crashOld
    crashFailure <- STM.newTVarIO Nothing
    crashService <- FilePool.new recycleCrashFS walDirectory 1 1 4 crashFailure
    let crashPool = Service.handle crashService
    STM.atomically $ do
        FilePool.registerRecoveredSealed crashPool (walPath 0) 0 75 (WSID 0) (WSID 1)
        FilePool.setReclaimable crashPool (WSID 2)
        FilePool.setPersisted crashPool (WSID 1)
    Simulated.injectFault recycleCrashControl "renameFile" 1 (Simulated.CrashAfter Simulated.PowerLoss)
    crashJoins <-
        mapM
            ( \worker -> do
                done <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar done)
                pure done
            )
            (Service.workers crashService)
    crashWorkers <- Timeout.timeout 5000000 (mapM MVar.takeMVar crashJoins)
    check "failed recycle terminates workers before restart" (case crashWorkers of Just results -> all (either (const True) (const False)) results; Nothing -> False)
    Simulated.restart recycleCrashControl
    recoveredAfterRecycle <- Recovery.prepareStartup recycleCrashFS walDirectory
    crashNames <- FS.listDirectory recycleCrashFS walDirectory
    check "interrupted recycle cannot revive stale history" (Recovery.startupDurability recoveredAfterRecycle == WSID 1 && null crashNames)
    (reserveFS, _) <- Simulated.newSimulatedFS
    reserveFailure <- STM.newTVarIO Nothing
    reserveService <- FilePool.new reserveFS FS.root 0 0 2 reserveFailure
    reserveQueue <- Queue.new 1 4 (WSID 0)
    _ <- Queue.submit reserveQueue 1 (const "\x01") (const (pure ()))
    _ <- Queue.submit reserveQueue 1 (const "\x01") (const (pure ()))
    reserveWait <- Queue.submit reserveQueue 1 (const "\x01") (const (pure ()))
    check "reserve exhausts below capacity" (reserveWait == Queue.AwaitReserve)
    reserveWake <- STM.newEmptyTMVarIO
    reserveReady <- STM.atomically $ do
        FilePool.attachQueue (Service.handle reserveService) reserveQueue
        Queue.registerCapacityWakeup reserveQueue reserveWake
    check "reserve waiter is registered" (not reserveReady)
    reserveJoins <-
        mapM
            ( \worker -> do
                done <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar done)
                pure done
            )
            (Service.workers reserveService)
    reserveSignal <- Timeout.timeout 5000000 (STM.atomically (STM.takeTMVar reserveWake))
    check "maintenance replenishes and wakes" (case reserveSignal of Just () -> True; Nothing -> False)
    afterReserve <- Queue.submit reserveQueue 1 (const "\x01") (const (pure ()))
    check "submission continues after replenishment" (afterReserve == Queue.Submitted (WSID 3))
    STM.atomically (FilePool.stop (Service.handle reserveService))
    reserveJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar reserveJoins)
    check "reserve maintenance workers joined" (maybe False (all (either (const False) (const True))) reserveJoined)
    pid <- getProcessID
    tmpDirectory <- Directory.getTemporaryDirectory
    let linuxRoot = tmpDirectory FilePath.</> ("conventdb-wal-" ++ show pid)
    Exception.bracket_ (Directory.createDirectory linuxRoot) (Directory.removePathForcibly linuxRoot) $ do
        linuxFS <- Linux.newLinuxFS linuxRoot
        Metadata.createReclamation linuxFS
        FS.createDirectory linuxFS walDirectory
        linuxService <- WAL.start linuxFS walDirectory WAL.defaultConfig (const (pure ())) (const (pure ()))
        let linuxWAL = Service.handle linuxService
        linuxJoins <-
            mapM
                ( \worker -> do
                    doneVar <- MVar.newEmptyMVar
                    _ <- forkFinally (Service.runWorker worker) (MVar.putMVar doneVar)
                    pure doneVar
                )
                (Service.workers linuxService)
        linuxWrite <- WAL.submit linuxWAL 7 (const "\x01") (const (pure ()))
        check "Linux WAL admission" (linuxWrite == WAL.Submitted (WSID 1))
        linuxDurable <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitDurable linuxWAL (WSID 1)))
        check "Linux WAL sync" (case linuxDurable of Just () -> True; Nothing -> False)
        STM.atomically (WAL.requestStop linuxWAL)
        linuxStopped <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitStopped linuxWAL))
        check "Linux WAL shutdown" (case linuxStopped of Just () -> True; Nothing -> False)
        linuxJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar linuxJoins)
        check "Linux WAL workers joined" (maybe False (all (either (const False) (const True))) linuxJoined)
        replayed <- STM.newTQueueIO
        reopened <- WAL.start linuxFS walDirectory WAL.defaultConfig (STM.atomically . STM.writeTQueue replayed) (const (pure ()))
        recoveredRecord <- STM.atomically (STM.readTQueue replayed)
        recoveredP <- STM.atomically (WAL.readPersisted (Service.handle reopened))
        check "Linux recovery and forced metadata" (recoveredRecord == Recovery.RecoveredRecord (WSID 1) 7 "\x01" && recoveredP == WSID 1)
    mixedQueue <- Queue.new 2 4 (WSID 0)
    _ <- Queue.submit mixedQueue 9 (const "\x01") (const (pure ()))
    _ <- Queue.submit mixedQueue 9 (const "\x02") (const (pure ()))
    firstMixed <- STM.atomically (Queue.takeDispatch mixedQueue)
    mixedEntry <- maybe (error "missing mixed entry") pure firstMixed
    mixedRef <- STM.atomically (Queue.newFileRef path 0)
    let mixedLen = ByteString.length (Queue.entryFrame mixedEntry)
    STM.atomically $ do
        Queue.commitDispatchThrough mixedQueue (WSID 1)
        Queue.assignLocations mixedQueue [(WSID 1, mixedRef, 36, mixedLen)]
        STM.writeTVar (Queue.fileCoverage mixedRef) (36 + fromIntegral mixedLen)
        Queue.releaseDurable mixedQueue (WSID 1)
    (mixedSources, mixedLease) <- STM.atomically (Queue.acquireSources mixedQueue 9 (WSID 0) (WSID 2))
    pinnedFiles <- STM.readTVarIO (Queue.fileReaders mixedRef)
    check "retrieval selects mixed disk and staged payloads" (case mixedSources of [Queue.DiskSource firstSource _ 36 _, Queue.MemorySource secondSource] -> Queue.entryWSID firstSource == WSID 1 && Queue.entryWSID secondSource == WSID 2 && pinnedFiles == 1; _ -> False)
    STM.atomically (Queue.release mixedLease)
    unpinnedFiles <- STM.readTVarIO (Queue.fileReaders mixedRef)
    check "retrieval lease releases file pin" (unpinnedFiles == 0)
    shutdownQueue <- Queue.new 1 1 (WSID 0)
    _ <- Queue.submit shutdownQueue 1 (const "\x01") (const (pure ()))
    shutdownWake <- STM.newEmptyTMVarIO
    wasReady <- STM.atomically (Queue.registerCapacityWakeup shutdownQueue shutdownWake)
    check "full queue parks capacity waiter" (not wasReady)
    STM.atomically (Queue.closeAdmissions shutdownQueue)
    wokeOnShutdown <- STM.atomically (STM.tryReadTMVar shutdownWake)
    rejectedAfterShutdown <- Queue.submit shutdownQueue 1 (const "\x01") (const (pure ()))
    shutdownAdmission <- STM.atomically (Queue.readAdmission shutdownQueue)
    check "shutdown wakes capacity waiter and closes admission" (wokeOnShutdown == Just () && rejectedAfterShutdown == Queue.Closed && shutdownAdmission == WSID 1)
    failedQueue <- Queue.new 1 1 (WSID 0)
    _ <- Queue.submit failedQueue 1 (const "\x01") (const (pure ()))
    failureWake <- STM.newEmptyTMVarIO
    failureReady <- STM.atomically (Queue.registerCapacityWakeup failedQueue failureWake)
    check "failure waiter parks" (not failureReady)
    STM.atomically (Queue.stop failedQueue "storage failure")
    failureSignalled <- STM.atomically (STM.tryReadTMVar failureWake)
    rejectedOnFailure <- Queue.submit failedQueue 1 (const "\x01") (const (pure ()))
    failureAdmission <- STM.atomically (Queue.readAdmission failedQueue)
    check "terminal failure wakes waiter without allocating" (failureSignalled == Just () && rejectedOnFailure == Queue.Stopped "storage failure" && failureAdmission == WSID 1)
    rollbackQueue <- Queue.new 2 4 (WSID 0)
    builderFailure <- Exception.try (Queue.submit rollbackQueue 1 (\_ -> error "builder failure") (const (pure ()))) :: IO (Either SomeException Queue.SubmitResult)
    builderFrontier <- STM.atomically (Queue.readAdmission rollbackQueue)
    hookFailure <- Exception.try (Queue.submit rollbackQueue 1 (const "\x01") (const (STM.throwSTM (userError "hook failure")))) :: IO (Either SomeException Queue.SubmitResult)
    hookFrontier <- STM.atomically (Queue.readAdmission rollbackQueue)
    successfulAfterFailure <- Queue.submit rollbackQueue 1 (const "\x01") (const (pure ()))
    check "builder and hook failure roll back admission" (either (const True) (const False) builderFailure && either (const True) (const False) hookFailure && builderFrontier == WSID 0 && hookFrontier == WSID 0 && successfulAfterFailure == Queue.Submitted (WSID 1))
    concurrentQueue <- Queue.new 4 8 (WSID 0)
    admissionGate <- MVar.newEmptyMVar
    hooksSeen <- STM.newTVarIO []
    let concurrentSubmit = do
            MVar.readMVar admissionGate
            Queue.submit concurrentQueue 5 (const "\x01") $ \wsid -> do
                frontier <- Queue.readAdmission concurrentQueue
                unless (frontier == wsid) (STM.throwSTM (userError "hook observed wrong frontier"))
                STM.modifyTVar' hooksSeen (wsid :)
    concurrentDone1 <- MVar.newEmptyMVar
    concurrentDone2 <- MVar.newEmptyMVar
    _ <- forkFinally concurrentSubmit (MVar.putMVar concurrentDone1)
    _ <- forkFinally concurrentSubmit (MVar.putMVar concurrentDone2)
    MVar.putMVar admissionGate ()
    concurrentResults <- Timeout.timeout 5000000 ((,) <$> MVar.takeMVar concurrentDone1 <*> MVar.takeMVar concurrentDone2)
    observedHooks <- STM.readTVarIO hooksSeen
    let submittedWSIDs = case concurrentResults of
            Just (Right (Queue.Submitted a), Right (Queue.Submitted b)) -> sort [a, b]
            _ -> []
    check "concurrent admissions atomically publish matching hooks" (submittedWSIDs == [WSID 1, WSID 2] && sort observedHooks == submittedWSIDs)
    cancelQueue <- Queue.new 2 4 (WSID 0)
    cancelStarted <- MVar.newEmptyMVar
    cancelDone <- MVar.newEmptyMVar
    cancelThread <- forkFinally (MVar.putMVar cancelStarted () >> Queue.submit cancelQueue 3 (const "\x01") (const STM.retry)) (MVar.putMVar cancelDone)
    MVar.takeMVar cancelStarted
    let waitForSTM = do
            state <- threadStatus cancelThread
            case state of
                ThreadBlocked BlockedOnSTM -> pure ()
                _ -> yield >> waitForSTM
    parked <- Timeout.timeout 5000000 waitForSTM
    check "submission parked inside STM" (case parked of Just () -> True; Nothing -> False)
    killThread cancelThread
    cancelled <- Timeout.timeout 5000000 (MVar.takeMVar cancelDone)
    afterCancel <- STM.atomically (Queue.readAdmission cancelQueue)
    following <- Queue.submit cancelQueue 3 (const "\x01") (const (pure ()))
    check "cancellation before publication allocates no WSID" (case cancelled of Just (Left _) -> afterCancel == WSID 0 && following == Queue.Submitted (WSID 1); _ -> False)
    boundedFailure <- STM.newTVarIO Nothing
    boundedCompletion <- Completion.new 1 (WSID 0) boundedFailure
    (boundedExecutor, _) <- STM.atomically (FileExecutor.new 2 boundedFailure path)
    boundedFirst <- STM.newTVarIO FileExecutor.Queued
    boundedSecond <- STM.newTVarIO FileExecutor.Queued
    STM.atomically (Completion.register boundedCompletion boundedExecutor boundedFirst (Just (WSID 1)))
    blockedByLimit <- STM.atomically ((Completion.register boundedCompletion boundedExecutor boundedSecond (Just (WSID 2)) >> pure False) `STM.orElse` pure True)
    STM.atomically (STM.writeTVar boundedFirst FileExecutor.Synced)
    _ <- STM.atomically (Completion.advanceOne boundedCompletion)
    acceptedAfterCompletion <- STM.atomically ((Completion.register boundedCompletion boundedExecutor boundedSecond (Just (WSID 2)) >> pure True) `STM.orElse` pure False)
    check "in-flight bound releases only after ordered completion" (blockedByLimit && acceptedAfterCompletion)
    (gatedFS, _) <- Simulated.newSimulatedFS
    gatedCount <- MVar.newMVar (0 :: Int)
    firstWriteEntered <- MVar.newEmptyMVar
    allowFirstWrite <- MVar.newEmptyMVar
    firstSyncEntered <- MVar.newEmptyMVar
    allowFirstSync <- MVar.newEmptyMVar
    laterWriteFinished <- MVar.newEmptyMVar
    firstFile <- MVar.newEmptyMVar
    laterFile <- MVar.newEmptyMVar
    let gatedWrite file offset bytes = do
            number <-
                if not (ByteString.null bytes) && ByteString.head bytes == 0x21
                    then MVar.modifyMVar gatedCount (\n -> pure (n + 1, n + 1))
                    else pure 0
            when (number == 1) (MVar.putMVar firstFile file >> MVar.putMVar firstWriteEntered () >> MVar.takeMVar allowFirstWrite)
            when (number == 2) (MVar.putMVar laterFile file)
            FS.writeAt gatedFS file offset bytes
        gatedSync file = do
            first <- MVar.tryReadMVar firstFile
            later <- MVar.tryReadMVar laterFile
            when (first == Just file) (MVar.putMVar firstSyncEntered () >> MVar.takeMVar allowFirstSync)
            FS.syncFile gatedFS file
            when (later == Just file) (MVar.putMVar laterWriteFinished ())
        controlledFS = gatedFS {FS.writeAt = gatedWrite, FS.syncFile = gatedSync}
    gatedFailure <- STM.newTVarIO Nothing
    gatedQueue <- Queue.new 2 4 (WSID 0)
    gatedPoolService <- FilePool.new controlledFS FS.root 0 1 4 gatedFailure
    gatedCompletion <- Completion.new 4 (WSID 0) gatedFailure
    gatedDispatch <- Dispatch.new gatedQueue (Service.handle gatedPoolService) gatedCompletion (Dispatch.Config 1 1000000 62) (WSID 0) gatedFailure
    gatedJoins <-
        mapM
            ( \worker -> do
                doneVar <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar doneVar)
                pure doneVar
            )
            (Service.workers gatedPoolService ++ Service.workers gatedDispatch)
    _ <- Queue.submit gatedQueue 1 (const "\x01") (const (pure ()))
    _ <- Queue.submit gatedQueue 1 (const "\x02") (const (pure ()))
    firstEntered <- Timeout.timeout 5000000 (MVar.takeMVar firstWriteEntered)
    laterFinished <- Timeout.timeout 5000000 (MVar.takeMVar laterWriteFinished)
    beforeEarlier <- STM.atomically (Completion.readDurable gatedCompletion)
    check "successor sync completes while predecessor write is blocked" (case (firstEntered, laterFinished) of (Just (), Just ()) -> beforeEarlier == WSID 0; _ -> False)
    MVar.putMVar allowFirstWrite ()
    syncEntered <- Timeout.timeout 5000000 (MVar.takeMVar firstSyncEntered)
    beforeFirstSync <- STM.atomically (Completion.readDurable gatedCompletion)
    check "successor sync cannot publish across predecessor sync" (case syncEntered of Just () -> beforeFirstSync == WSID 0; Nothing -> False)
    MVar.putMVar allowFirstSync ()
    gatedDurable <- Timeout.timeout 5000000 (STM.atomically (Completion.awaitDurable gatedCompletion (WSID 2)))
    check "ordered completion crosses rollover after predecessor" (case gatedDurable of Just () -> True; Nothing -> False)
    STM.atomically (Dispatch.requestStop (Service.handle gatedDispatch))
    gatedStopped <- Timeout.timeout 5000000 (STM.atomically (Dispatch.awaitStopped (Service.handle gatedDispatch)))
    check "gated dispatcher stops" (case gatedStopped of Just () -> True; Nothing -> False)
    gatedJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar gatedJoins)
    check "gated dispatcher workers joined" (maybe False (all (either (const False) (const True))) gatedJoined)
    (raceFS, _) <- Simulated.newSimulatedFS
    Metadata.createReclamation raceFS
    FS.createDirectory raceFS walDirectory
    raceReadEntered <- MVar.newEmptyMVar
    raceReadProceed <- MVar.newEmptyMVar
    raceRetired <- MVar.newEmptyMVar
    let raceRead file offset len = do
            when (offset == Offset 36 && len == 26) (MVar.putMVar raceReadEntered () >> MVar.takeMVar raceReadProceed)
            FS.readAt raceFS file offset len
        raceRemove filePath = do
            FS.removeFile raceFS filePath
            when (filePath == walPath 0) (MVar.putMVar raceRetired ())
        raceBackend = raceFS {FS.readAt = raceRead, FS.removeFile = raceRemove}
        raceConfig = WAL.defaultConfig {WAL.fileSizeTarget = 62, WAL.maxBatchEntries = 1, WAL.preparedFiles = 0, WAL.metadataConfig = Metadata.defaultConfig {Metadata.intervalMicros = 1}}
    raceService <- WAL.start raceBackend walDirectory raceConfig (const (pure ())) (const (pure ()))
    let raceWAL = Service.handle raceService
    raceJoins <-
        mapM
            ( \worker -> do
                doneVar <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar doneVar)
                pure doneVar
            )
            (Service.workers raceService)
    _ <- WAL.submit raceWAL 1 (const "\x01") (const (pure ()))
    _ <- WAL.submit raceWAL 1 (const "\x02") (const (pure ()))
    raceDurable <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitDurable raceWAL (WSID 2)))
    check "retrieval race setup durable" (case raceDurable of Just () -> True; Nothing -> False)
    raceResult <- MVar.newEmptyMVar
    _ <- forkFinally (WAL.acquireRange raceWAL 1 (WSID 0) (WSID 1)) (MVar.putMVar raceResult)
    raceEntered <- Timeout.timeout 5000000 (MVar.takeMVar raceReadEntered)
    check "retrieval pins before disk read" (case raceEntered of Just () -> True; Nothing -> False)
    STM.atomically (WAL.reportReadDurable raceWAL 1 (WSID 2))
    racePersisted <- Timeout.timeout 5000000 (STM.atomically (WAL.readPersisted raceWAL >>= STM.check . (>= WSID 2)))
    raceStatus <- STM.atomically (WAL.status raceWAL (WSID 1))
    beforeRead <- MVar.tryReadMVar raceRetired
    check "R and P advance while pinned reader blocks retirement" (case racePersisted of Just () -> raceStatus == WAL.Reclaimed && isNothing beforeRead; Nothing -> False)
    MVar.putMVar raceReadProceed ()
    raceFetched <- Timeout.timeout 5000000 (MVar.takeMVar raceResult)
    (raceEntries, raceLease) <- case raceFetched of
        Just (Right value) -> pure value
        _ -> error "pinned retrieval failed"
    beforeRelease <- MVar.tryReadMVar raceRetired
    check "retrieval lease keeps file pinned" (map WAL.entryWSID raceEntries == [WSID 1] && isNothing beforeRelease)
    STM.atomically (WAL.release raceLease)
    afterRelease <- Timeout.timeout 5000000 (MVar.takeMVar raceRetired)
    check "file retires after retrieval release" (case afterRelease of Just () -> True; Nothing -> False)
    STM.atomically (WAL.requestStop raceWAL)
    raceStopped <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitStopped raceWAL))
    check "retrieval race WAL stopped" (case raceStopped of Just () -> True; Nothing -> False)
    raceJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar raceJoins)
    check "retrieval race workers joined" (maybe False (all (either (const False) (const True))) raceJoined)
    forM_ [False, True] $ \customCancellation -> do
        (cancelReadFS, _) <- Simulated.newSimulatedFS
        Metadata.createReclamation cancelReadFS
        FS.createDirectory cancelReadFS walDirectory
        cancelReadEntered <- MVar.newEmptyMVar
        cancelReadGate <- MVar.newEmptyMVar
        cancelRetired <- MVar.newEmptyMVar
        let cancelRead file offset len = do
                when (offset == Offset 36 && len == 26) (MVar.putMVar cancelReadEntered () >> MVar.takeMVar cancelReadGate)
                FS.readAt cancelReadFS file offset len
            cancelRemove filePath = do
                FS.removeFile cancelReadFS filePath
                when (filePath == walPath 0) (MVar.putMVar cancelRetired ())
            cancelBackend = cancelReadFS {FS.readAt = cancelRead, FS.removeFile = cancelRemove}
        cancelService <- WAL.start cancelBackend walDirectory raceConfig (const (pure ())) (const (pure ()))
        let cancelWAL = Service.handle cancelService
        cancelJoins <-
            mapM
                ( \worker -> do
                    doneVar <- MVar.newEmptyMVar
                    _ <- forkFinally (Service.runWorker worker) (MVar.putMVar doneVar)
                    pure doneVar
                )
                (Service.workers cancelService)
        _ <- WAL.submit cancelWAL 1 (const "\x01") (const (pure ()))
        _ <- WAL.submit cancelWAL 1 (const "\x02") (const (pure ()))
        cancelReadDurable <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitDurable cancelWAL (WSID 2)))
        check "cancellation race setup durable" (case cancelReadDurable of Just () -> True; Nothing -> False)
        cancelledReadResult <- MVar.newEmptyMVar
        blockedReader <- forkFinally (WAL.acquireRange cancelWAL 1 (WSID 0) (WSID 1)) (MVar.putMVar cancelledReadResult)
        blockedRead <- Timeout.timeout 5000000 (MVar.takeMVar cancelReadEntered)
        check "reader reached gated disk read" (case blockedRead of Just () -> True; Nothing -> False)
        if customCancellation then throwTo blockedReader TestCancellation else killThread blockedReader
        readerCancelled <- Timeout.timeout 5000000 (MVar.takeMVar cancelledReadResult)
        check "reader cancellation propagates" $ case readerCancelled of
            Just (Left e) ->
                if customCancellation
                    then case Exception.fromException e :: Maybe TestCancellation of Just TestCancellation -> True; Nothing -> False
                    else case Exception.fromException e :: Maybe Exception.AsyncException of Just Exception.ThreadKilled -> True; _ -> False
            _ -> False
        afterReaderCancel <- WAL.submit cancelWAL 1 (const "\x03") (const (pure ()))
        check "reader cancellation leaves admission open" (afterReaderCancel == WAL.Submitted (WSID 3))
        STM.atomically (WAL.reportReadDurable cancelWAL 1 (WSID 2))
        cancelPersisted <- Timeout.timeout 5000000 (STM.atomically (WAL.readPersisted cancelWAL >>= STM.check . (>= WSID 2)))
        cancelRetirement <- Timeout.timeout 5000000 (MVar.takeMVar cancelRetired)
        check "cancelled reader releases file protection" (case (cancelPersisted, cancelRetirement) of (Just (), Just ()) -> True; _ -> False)
        STM.atomically (WAL.requestStop cancelWAL)
        cancelStopped <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitStopped cancelWAL))
        check "reader cancellation leaves WAL usable" (case cancelStopped of Just () -> True; Nothing -> False)
        cancelJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar cancelJoins)
        check "reader cancellation workers joined" (maybe False (all (either (const False) (const True))) cancelJoined)
    forM_ [0 :: Int, 1, 2] $ \mode -> do
        (consumerFS, _) <- Simulated.newSimulatedFS
        Metadata.createReclamation consumerFS
        FS.createDirectory consumerFS walDirectory
        retiredConsumerFile <- MVar.newEmptyMVar
        let removeConsumerFile filePath = do
                FS.removeFile consumerFS filePath
                when (filePath == walPath 0) (MVar.putMVar retiredConsumerFile ())
            consumerBackend = consumerFS {FS.removeFile = removeConsumerFile}
        consumerService <- WAL.start consumerBackend walDirectory raceConfig (const (pure ())) (const (pure ()))
        let consumerWAL = Service.handle consumerService
        consumerJoins <-
            mapM
                ( \worker -> do
                    doneVar <- MVar.newEmptyMVar
                    _ <- forkFinally (Service.runWorker worker) (MVar.putMVar doneVar)
                    pure doneVar
                )
                (Service.workers consumerService)
        _ <- WAL.submit consumerWAL 1 (const "\x01") (const (pure ()))
        _ <- WAL.submit consumerWAL 1 (const "\x02") (const (pure ()))
        consumerDurable <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitDurable consumerWAL (WSID 2)))
        check "consumer test entries durable" (case consumerDurable of Just () -> True; Nothing -> False)
        consumerEntered <- MVar.newEmptyMVar
        consumerGate <- MVar.newEmptyMVar
        consumerDone <- MVar.newEmptyMVar
        consumerThread <-
            forkFinally
                ( WAL.withRange consumerWAL 1 (WSID 0) (WSID 1) $ \entries -> do
                    check "bracketed consumer receives entry" (map WAL.entryWSID entries == [WSID 1])
                    MVar.putMVar consumerEntered ()
                    MVar.takeMVar consumerGate
                    when (mode == 1) (Exception.throwIO (userError "consumer failure"))
                )
                (MVar.putMVar consumerDone)
        enteredConsumer <- Timeout.timeout 5000000 (MVar.takeMVar consumerEntered)
        check "bracketed consumer entered" (case enteredConsumer of Just () -> True; Nothing -> False)
        STM.atomically (WAL.reportReadDurable consumerWAL 1 (WSID 2))
        consumerPersisted <- Timeout.timeout 5000000 (STM.atomically (WAL.readPersisted consumerWAL >>= STM.check . (>= WSID 2)))
        beforeConsumerDone <- MVar.tryReadMVar retiredConsumerFile
        check "consumer protects file while reclamation is pending" (case consumerPersisted of Just () -> isNothing beforeConsumerDone; Nothing -> False)
        if mode == 2 then throwTo consumerThread TestCancellation else MVar.putMVar consumerGate ()
        consumerResult <- Timeout.timeout 5000000 (MVar.takeMVar consumerDone)
        check "consumer result propagated" (case (mode, consumerResult) of (0, Just (Right ())) -> True; (1, Just (Left _)) -> True; (2, Just (Left _)) -> True; _ -> False)
        consumerRetired <- Timeout.timeout 5000000 (MVar.takeMVar retiredConsumerFile)
        check "consumer exit releases file protection" (case consumerRetired of Just () -> True; Nothing -> False)
        STM.atomically (WAL.requestStop consumerWAL)
        consumerStopped <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitStopped consumerWAL))
        check "consumer WAL stopped" (case consumerStopped of Just () -> True; Nothing -> False)
        consumerJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar consumerJoins)
        check "consumer workers joined" (maybe False (all (either (const False) (const True))) consumerJoined)
    forM_ [(Simulated.ProcessCrash, False, WSID 2), (Simulated.PowerLoss, False, WSID 1), (Simulated.PowerLoss, True, WSID 2)] $ \(crashKind, afterSync, recoveredFrontier) -> do
        (runtimeFS, runtimeControl) <- Simulated.newSimulatedFS
        Metadata.createReclamation runtimeFS
        FS.createDirectory runtimeFS walDirectory
        operationLock <- MVar.newMVar ()
        targetHandle <- MVar.newEmptyMVar
        let runtimeWrite file offset bytes = MVar.withMVar operationLock $ \_ -> do
                FS.writeAt runtimeFS file offset bytes
                case Codec.decodeRecord bytes of
                    Right (Codec.Ordinary (WSID 2) _ _, _) -> MVar.putMVar targetHandle file
                    _ -> pure ()
            runtimeSync file = MVar.withMVar operationLock $ \_ -> do
                target <- MVar.tryReadMVar targetHandle
                when (target == Just file)
                    $ Simulated.injectFault runtimeControl "syncFile" 1
                    $ if afterSync then Simulated.CrashAfter crashKind else Simulated.CrashBefore crashKind
                FS.syncFile runtimeFS file
            runtimeBackend = runtimeFS {FS.writeAt = runtimeWrite, FS.syncFile = runtimeSync}
            runtimeConfig = WAL.defaultConfig {WAL.preparedFiles = 0, WAL.maxBatchEntries = 1}
        runtimeService <- WAL.start runtimeBackend walDirectory runtimeConfig (const (pure ())) (const (pure ()))
        let runtimeWAL = Service.handle runtimeService
        runtimeJoins <-
            mapM
                ( \worker -> do
                    doneVar <- MVar.newEmptyMVar
                    _ <- forkFinally (Service.runWorker worker) (MVar.putMVar doneVar)
                    pure doneVar
                )
                (Service.workers runtimeService)
        firstRuntime <- WAL.submit runtimeWAL 1 (const "\x01") (const (pure ()))
        firstRuntimeDurable <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitDurable runtimeWAL (WSID 1)))
        check "acknowledged runtime entry durable before crash" (firstRuntime == WAL.Submitted (WSID 1) && case firstRuntimeDurable of Just () -> True; Nothing -> False)
        secondRuntime <- WAL.submit runtimeWAL 1 (const "\x02") (const (pure ()))
        check "interrupted runtime entry admitted" (secondRuntime == WAL.Submitted (WSID 2))
        failedRuntime <- Timeout.timeout 5000000 (Exception.try (STM.atomically (WAL.awaitDurable runtimeWAL (WSID 2))) :: IO (Either SomeException ()))
        check "runtime crash prevents durability acknowledgement" (case failedRuntime of Just (Left _) -> True; _ -> False)
        runtimeJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar runtimeJoins)
        check "interrupted runtime workers joined before restart" (case runtimeJoined of Just _ -> True; Nothing -> False)
        Simulated.restart runtimeControl
        replayedRuntime <- MVar.newMVar []
        restartedService <- WAL.start runtimeFS walDirectory runtimeConfig (\(Recovery.RecoveredRecord wsid _ _) -> MVar.modifyMVar_ replayedRuntime (pure . (++ [wsid]))) (const (pure ()))
        replayedEntries <- MVar.readMVar replayedRuntime
        check "runtime recovery yields validated prefix" (replayedEntries == if recoveredFrontier == WSID 1 then [WSID 1] else [WSID 1, WSID 2])
        let restartedWAL = Service.handle restartedService
        persistedRuntime <- STM.atomically (WAL.readPersisted restartedWAL)
        check "startup persists recovered reclamation" (persistedRuntime == recoveredFrontier)
        restartedJoins <-
            mapM
                ( \worker -> do
                    doneVar <- MVar.newEmptyMVar
                    _ <- forkFinally (Service.runWorker worker) (MVar.putMVar doneVar)
                    pure doneVar
                )
                (Service.workers restartedService)
        let nextRuntime = case recoveredFrontier of WSID n -> WSID (n + 1)
        resumedRuntime <- WAL.submit restartedWAL 1 (const "\x03") (const (pure ()))
        check "runtime recovery resumes WSID allocation" (resumedRuntime == WAL.Submitted nextRuntime)
        resumedDurable <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitDurable restartedWAL nextRuntime))
        check "runtime recovery accepts subsequent durable work" (case resumedDurable of Just () -> True; Nothing -> False)
        STM.atomically (WAL.requestStop restartedWAL)
        restartedStopped <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitStopped restartedWAL))
        check "restarted runtime stops" (case restartedStopped of Just () -> True; Nothing -> False)
        restartedJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar restartedJoins)
        check "restarted runtime workers joined" (maybe False (all (either (const False) (const True))) restartedJoined)
        afterRuntimeRestart <- Recovery.prepareStartup runtimeFS walDirectory
        check "rejected suffix does not return on subsequent startup" (Recovery.startupRecords afterRuntimeRestart == [Recovery.RecoveredRecord nextRuntime 1 "\x03"])
    forM_ [False, True] $ \failSync -> do
        (writeFailFS, _) <- Simulated.newSimulatedFS
        Metadata.createReclamation writeFailFS
        FS.createDirectory writeFailFS walDirectory
        failureEntered <- MVar.newEmptyMVar
        failureGate <- MVar.newEmptyMVar
        failureHandle <- MVar.newEmptyMVar
        let failAtTarget = MVar.putMVar failureEntered () >> MVar.takeMVar failureGate >> Exception.throwIO (userError "injected runtime persistence failure")
            targetWrite file offset bytes = case Codec.decodeRecord bytes of
                Right (Codec.Ordinary (WSID 2) _ _, _) ->
                    if failSync
                        then FS.writeAt writeFailFS file offset bytes >> MVar.putMVar failureHandle file
                        else failAtTarget
                _ -> FS.writeAt writeFailFS file offset bytes
            targetSync file = do
                target <- MVar.tryReadMVar failureHandle
                if target == Just file then failAtTarget else FS.syncFile writeFailFS file
            failBackend = writeFailFS {FS.writeAt = targetWrite, FS.syncFile = targetSync}
            writeFailConfig = WAL.defaultConfig {WAL.preparedFiles = 0, WAL.maxBatchEntries = 1, WAL.queueBlockSlots = 2, WAL.queueCapacity = 2}
        writeFailService <- WAL.start failBackend walDirectory writeFailConfig (const (pure ())) (const (pure ()))
        let writeFailWAL = Service.handle writeFailService
        writeFailJoins <-
            mapM
                ( \worker -> do
                    doneVar <- MVar.newEmptyMVar
                    _ <- forkFinally (Service.runWorker worker) (MVar.putMVar doneVar)
                    pure doneVar
                )
                (Service.workers writeFailService)
        _ <- WAL.submit writeFailWAL 1 (const "\x01") (const (pure ()))
        firstFailDurable <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitDurable writeFailWAL (WSID 1)))
        check "previous entry durable before runtime failure" (case firstFailDurable of Just () -> True; Nothing -> False)
        failingAdmission <- WAL.submit writeFailWAL 1 (const "\x02") (const (pure ()))
        check "runtime failing entry was admitted" (failingAdmission == WAL.Submitted (WSID 2))
        targetEntered <- Timeout.timeout 5000000 (MVar.takeMVar failureEntered)
        check "targeted persistence operation entered" (case targetEntered of Just () -> True; Nothing -> False)
        beforeFailure <- STM.atomically ((,) <$> WAL.status writeFailWAL (WSID 1) <*> WAL.status writeFailWAL (WSID 2))
        check "pending persistence does not publish durability" (beforeFailure == (WAL.Durable, WAL.Admitted))
        capacityWake <- STM.newEmptyTMVarIO
        capacityReady <- STM.atomically (WAL.registerCapacityWakeup writeFailWAL capacityWake)
        check "capacity waiter starts blocked" (not capacityReady)
        durabilityWaiter <- MVar.newEmptyMVar
        capacityWaiter <- MVar.newEmptyMVar
        _ <- forkFinally (STM.atomically (WAL.awaitDurable writeFailWAL (WSID 2))) (MVar.putMVar durabilityWaiter)
        _ <- forkFinally (STM.atomically (WAL.awaitCapacity writeFailWAL capacityWake)) (MVar.putMVar capacityWaiter)
        MVar.putMVar failureGate ()
        durabilityResult <- Timeout.timeout 5000000 (MVar.takeMVar durabilityWaiter)
        capacityResult <- Timeout.timeout 5000000 (MVar.takeMVar capacityWaiter)
        check "runtime failure wakes durability and capacity waiters" (case (durabilityResult, capacityResult) of (Just (Left _), Just (Left _)) -> True; _ -> False)
        writeFailedJoins <- Timeout.timeout 5000000 (mapM MVar.takeMVar writeFailJoins)
        check "runtime failure workers joined" (case writeFailedJoins of Just outcomes -> any (either (const True) (const False)) outcomes; Nothing -> False)
        recoveredAfterFailure <- Recovery.prepareStartup writeFailFS walDirectory
        check "runtime failure preserves acknowledged durability" (Recovery.startupDurability recoveredAfterFailure >= WSID 1)
    (metaFailFS, _) <- Simulated.newSimulatedFS
    Metadata.createReclamation metaFailFS
    FS.createDirectory metaFailFS walDirectory
    metaHandles <- MVar.newMVar []
    metaArmed <- STM.newTVarIO False
    let reclaimPath = FS.root FS.</> either error id (FS.fileName "reclamation.dat")
        trackedOpen filePath mode = do
            file <- FS.openFile metaFailFS filePath mode
            when (filePath == reclaimPath) (MVar.modifyMVar_ metaHandles (pure . (file :)))
            pure file
        failingMetadataWrite file offset bytes = do
            tracked <- MVar.readMVar metaHandles
            armed <- STM.readTVarIO metaArmed
            if armed && file `elem` tracked && offset == Offset 20
                then Exception.throwIO (userError "injected metadata persistence failure")
                else FS.writeAt metaFailFS file offset bytes
        metaFailBackend = metaFailFS {FS.openFile = trackedOpen, FS.writeAt = failingMetadataWrite}
    metaFailService <- WAL.start metaFailBackend walDirectory raceConfig (const (pure ())) (const (pure ()))
    let metaFailWAL = Service.handle metaFailService
    metaFailJoins <-
        mapM
            ( \worker -> do
                doneVar <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar doneVar)
                pure doneVar
            )
            (Service.workers metaFailService)
    _ <- WAL.submit metaFailWAL 1 (const "\x01") (const (pure ()))
    _ <- WAL.submit metaFailWAL 1 (const "\x02") (const (pure ()))
    metaFailDurable <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitDurable metaFailWAL (WSID 2)))
    check "entries durable before metadata failure" (case metaFailDurable of Just () -> True; Nothing -> False)
    beforeMetadataFailure <- STM.atomically (WAL.readPersisted metaFailWAL)
    check "metadata failure starts from zero" (beforeMetadataFailure == WSID 0)
    STM.atomically (STM.writeTVar metaArmed True >> WAL.reportReadDurable metaFailWAL 1 (WSID 2))
    failedMetadata <- Timeout.timeout 5000000 (Exception.try (STM.atomically (WAL.readPersisted metaFailWAL >>= STM.check . (>= WSID 2))) :: IO (Either SomeException ()))
    check "metadata persistence failure propagated" (case failedMetadata of Just (Left _) -> True; _ -> False)
    metaFailJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar metaFailJoins)
    check "metadata failure workers joined" (case metaFailJoined of Just outcomes -> any (either (const True) (const False)) outcomes; Nothing -> False)
    metadataAfterFailure <- Metadata.inspectReclamation metaFailFS
    filesAfterMetadataFailure <- FS.listDirectory metaFailFS walDirectory
    check "failed metadata cannot advance P or retire file" (Metadata.scanCovered metadataAfterFailure == WSID 0 && either error id (FS.fileName (Codec.filename 0)) `elem` filesAfterMetadataFailure)
    let cleanupFaults =
            [ ("removeFile", 3, Simulated.CrashBefore Simulated.PowerLoss)
            , ("removeFile", 3, Simulated.CrashAfter Simulated.PowerLoss)
            , ("setFileSize", 1, Simulated.CrashBefore Simulated.PowerLoss)
            , ("setFileSize", 1, Simulated.CrashAfter Simulated.PowerLoss)
            , ("syncFile", 2, Simulated.CrashBefore Simulated.PowerLoss)
            , ("syncFile", 2, Simulated.CrashAfter Simulated.PowerLoss)
            , ("removeFile", 4, Simulated.CrashBefore Simulated.PowerLoss)
            , ("removeFile", 4, Simulated.CrashAfter Simulated.PowerLoss)
            ]
    forM_ cleanupFaults $ \(operation, occurrence, injected) -> do
        (faultFS, faultControl) <- Simulated.newSimulatedFS
        Metadata.createReclamation faultFS
        faultScan <- Metadata.inspectReclamation faultFS
        faultCursor <- Metadata.stabilize faultFS faultScan
        _ <- Metadata.forceStartup faultFS faultCursor (WSID 1)
        FS.createDirectory faultFS walDirectory
        faultA <- FS.openFile faultFS (walPath 0) CreateNew
        FS.writeAt faultFS faultA (Offset 0) (header0 <> ordinary <> ByteString.take 10 nextRecord)
        FS.syncFile faultFS faultA
        FS.closeFile faultFS faultA
        faultB <- FS.openFile faultFS (walPath 1) CreateNew
        FS.writeAt faultFS faultB (Offset 0) (Codec.encodeHeader (Codec.Header 1 (WSID 1)) <> nextRecord)
        FS.syncFile faultFS faultB
        FS.closeFile faultFS faultB
        Simulated.injectFault faultControl operation occurrence injected
        faulted <- Exception.try (Recovery.prepareStartup faultFS walDirectory) :: IO (Either SomeException Recovery.Startup)
        check "cleanup fault was injected" (either (const True) (const False) faulted)
        Simulated.restart faultControl
        recovered <- Recovery.prepareStartup faultFS walDirectory
        namesAfter <- FS.listDirectory faultFS walDirectory
        check "cleanup restart never promotes rejected successor" (Recovery.startupDurability recovered == WSID 1 && null namesAfter)
        repeated <- Recovery.prepareStartup faultFS walDirectory
        check "cleanup restart remains stable" (Recovery.startupDurability repeated == WSID 1 && null (Recovery.startupRecords repeated))
    (headerOnlyFS, _) <- Simulated.newSimulatedFS
    Metadata.createReclamation headerOnlyFS
    FS.createDirectory headerOnlyFS walDirectory
    headerOnlyFile <- FS.openFile headerOnlyFS (walPath 0) CreateNew
    FS.writeAt headerOnlyFS headerOnlyFile (Offset 0) header0
    FS.syncFile headerOnlyFS headerOnlyFile
    FS.closeFile headerOnlyFS headerOnlyFile
    headerOnlyStartup <- Recovery.prepareStartup headerOnlyFS walDirectory
    check "header-only recovery retains append position" (Recovery.appendTarget headerOnlyStartup == Right (Recovery.ResumeFile 0 36 (WSID 0)))
    (persistedOnlyFS, _) <- Simulated.newSimulatedFS
    Metadata.createReclamation persistedOnlyFS
    persistedOnlyScan <- Metadata.inspectReclamation persistedOnlyFS
    persistedOnlyCursor <- Metadata.stabilize persistedOnlyFS persistedOnlyScan
    _ <- Metadata.forceStartup persistedOnlyFS persistedOnlyCursor (WSID 5)
    FS.createDirectory persistedOnlyFS walDirectory
    persistedOnlyStartup <- Recovery.prepareStartup persistedOnlyFS walDirectory
    check "P-only recovery preserves WSID high-water" (Recovery.startupDurability persistedOnlyStartup == WSID 5 && Recovery.appendTarget persistedOnlyStartup == Right (Recovery.NewFile 0 (WSID 5)))
    (malformedFS, _) <- Simulated.newSimulatedFS
    let malformedPath = FS.root FS.</> either error id (FS.fileName (Codec.filename 0))
    malformedFile <- FS.openFile malformedFS malformedPath CreateNew
    FS.writeAt malformedFS malformedFile (Offset 0) (header0 <> ordinary <> Codec.encodeEOF (WSID 2))
    FS.closeFile malformedFS malformedFile
    malformedDiscovery <- Recovery.discover malformedFS FS.root
    check "mismatching EOF stops at last ordinary frame" (case Recovery.lineage malformedDiscovery of [f] -> not (Recovery.sealed f) && Recovery.validEnd f == 62; _ -> False)
    (failureFS, failureControl) <- Simulated.newSimulatedFS
    Metadata.createReclamation failureFS
    FS.createDirectory failureFS walDirectory
    let failureConfig = WAL.defaultConfig {WAL.preparedFiles = 0}
    failureService <- WAL.start failureFS walDirectory failureConfig (const (pure ())) (const (pure ()))
    let failureWAL = Service.handle failureService
    admittedBeforeFailure <- WAL.submit failureWAL 1 (const "\x01") (const (pure ()))
    check "write admitted before persistence failure" (admittedBeforeFailure == WAL.Submitted (WSID 1))
    Simulated.injectFault failureControl "syncFile" 1 (Simulated.Fail FS.OtherIOError)
    failureJoins <-
        mapM
            ( \worker -> do
                doneVar <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar doneVar)
                pure doneVar
            )
            (Service.workers failureService)
    failedDurability <- Timeout.timeout 5000000 (Exception.try (STM.atomically (WAL.awaitDurable failureWAL (WSID 1))) :: IO (Either SomeException ()))
    check "required persistence failure wakes durability waiter" (case failedDurability of Just (Left _) -> True; _ -> False)
    failureJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar failureJoins)
    check "persistence failure terminates all workers" (case failureJoined of Just results -> any (either (const True) (const False)) results; Nothing -> False)
    (backlogFS, _) <- Simulated.newSimulatedFS
    backlogWrites <- MVar.newMVar (0 :: Int)
    backlogDrained <- MVar.newEmptyMVar
    let observeBacklog file offset bytes = do
            FS.writeAt backlogFS file offset bytes
            when (not (ByteString.null bytes) && ByteString.head bytes == 0x21) $ do
                number <- MVar.modifyMVar backlogWrites (\n -> pure (n + 1, n + 1))
                when (number == 2) (MVar.putMVar backlogDrained ())
        backlogBackend = backlogFS {FS.writeAt = observeBacklog}
    backlogFailure <- STM.newTVarIO Nothing
    backlogQueue <- Queue.new 4 8 (WSID 0)
    backlogPool <- FilePool.new backlogBackend FS.root 0 0 4 backlogFailure
    backlogCompletion <- Completion.new 4 (WSID 0) backlogFailure
    backlogDispatch <- Dispatch.new backlogQueue (Service.handle backlogPool) backlogCompletion (Dispatch.Config 2 60000000 16777216) (WSID 0) backlogFailure
    _ <- Queue.submit backlogQueue 1 (const "\x01") (const (pure ()))
    _ <- Queue.submit backlogQueue 1 (const "\x02") (const (pure ()))
    _ <- Queue.submit backlogQueue 1 (const "\x03") (const (pure ()))
    backlogJoins <-
        mapM
            ( \worker -> do
                doneVar <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar doneVar)
                pure doneVar
            )
            (Service.workers backlogPool ++ Service.workers backlogDispatch)
    drained <- Timeout.timeout 5000000 (MVar.takeMVar backlogDrained)
    check "partial backlog drains without a second batching wait" (case drained of Just () -> True; Nothing -> False)
    STM.atomically (Dispatch.requestStop (Service.handle backlogDispatch))
    stoppedBacklog <- Timeout.timeout 5000000 (STM.atomically (Dispatch.awaitStopped (Service.handle backlogDispatch)))
    check "backlog dispatcher stops" (case stoppedBacklog of Just () -> True; Nothing -> False)
    joinedBacklog <- Timeout.timeout 5000000 (mapM MVar.takeMVar backlogJoins)
    check "backlog workers join" (maybe False (all (either (const False) (const True))) joinedBacklog)
    progressRegistry <- STM.atomically (FileProgress.new 36 (WSID 0) FileProgress.Synced Nothing)
    STM.atomically (FileProgress.register progressRegistry 36 26 (Just (WSID 1)) FileProgress.Records)
    overlap <- Exception.try (STM.atomically (FileProgress.register progressRegistry 36 26 (Just (WSID 2)) FileProgress.Records)) :: IO (Either SomeException ())
    STM.atomically (FileProgress.written progressRegistry 36)
    writtenState <- STM.atomically (FileProgress.snapshot progressRegistry)
    check "file written progress is distinct from durability" (either (const True) (const False) overlap && FileProgress.writtenPosition writtenState == 62 && FileProgress.durablePosition writtenState == 36 && FileProgress.writtenWSID writtenState == WSID 1 && FileProgress.durableWSID writtenState == WSID 0)
    STM.atomically (FileProgress.synced progressRegistry 36)
    STM.atomically (FileProgress.register progressRegistry 62 13 Nothing FileProgress.Seal)
    STM.atomically (FileProgress.written progressRegistry 62)
    sealWritten <- STM.atomically (FileProgress.snapshot progressRegistry)
    STM.atomically (FileProgress.synced progressRegistry 62)
    sealSynced <- STM.atomically (FileProgress.snapshot progressRegistry)
    check "file seal has distinct written and durable states" (FileProgress.sealPhase sealWritten == Just FileProgress.Written && FileProgress.sealPhase sealSynced == Just FileProgress.Synced && FileProgress.durablePosition sealSynced == 75)
    (progressFS, _) <- Simulated.newSimulatedFS
    progressFile <- FS.openFile progressFS path CreateNew
    FS.closeFile progressFS progressFile
    progressSyncEntered <- MVar.newEmptyMVar
    progressSyncRelease <- MVar.newEmptyMVar
    let progressBackend = progressFS {FS.syncFile = \file -> MVar.putMVar progressSyncEntered () >> MVar.takeMVar progressSyncRelease >> FS.syncFile progressFS file}
    progressFailure <- STM.newTVarIO Nothing
    (progressExecutor, progressAssignment) <- STM.atomically (FileExecutor.new 1 progressFailure path)
    liveRegistry <- STM.atomically (FileProgress.new 36 (WSID 0) FileProgress.Synced Nothing)
    STM.atomically $ do
        FileProgress.register liveRegistry 36 26 (Just (WSID 1)) FileProgress.Records
        _ <- FileExecutor.submitWriteWith progressExecutor (Offset 36) ordinary (FileProgress.written liveRegistry 36) (FileProgress.synced liveRegistry 36)
        FileExecutor.finish progressExecutor
    progressDone <- MVar.newEmptyMVar
    _ <- forkFinally (FileExecutor.runAssignment progressBackend progressAssignment) (MVar.putMVar progressDone)
    progressEntered <- Timeout.timeout 5000000 (MVar.takeMVar progressSyncEntered)
    liveWritten <- STM.atomically (FileProgress.snapshot liveRegistry)
    check "executor publishes written before sync" (case progressEntered of Just () -> FileProgress.writtenPosition liveWritten == 62 && FileProgress.durablePosition liveWritten == 36; Nothing -> False)
    MVar.putMVar progressSyncRelease ()
    progressFinished <- Timeout.timeout 5000000 (MVar.takeMVar progressDone)
    liveSynced <- STM.atomically (FileProgress.snapshot liveRegistry)
    check "executor publishes durable progress after sync" (case progressFinished of Just (Right ()) -> FileProgress.durablePosition liveSynced == 62 && FileProgress.durableWSID liveSynced == WSID 1; _ -> False)
    headerRegistry <- STM.atomically (FileProgress.new 0 (WSID 0) FileProgress.InFlight Nothing)
    STM.atomically (FileProgress.register headerRegistry 0 36 Nothing FileProgress.Header >> FileProgress.written headerRegistry 0)
    headerWritten <- STM.atomically (FileProgress.snapshot headerRegistry)
    STM.atomically (FileProgress.synced headerRegistry 0)
    headerSynced <- STM.atomically (FileProgress.snapshot headerRegistry)
    check "header progress distinguishes write and sync" (FileProgress.headerPhase headerWritten == FileProgress.Written && FileProgress.durablePosition headerWritten == 0 && FileProgress.headerPhase headerSynced == FileProgress.Synced && FileProgress.durablePosition headerSynced == 36)
    check "completed file ranges are discarded" (null (FileProgress.ranges sealSynced))
    failedRegistry <- STM.atomically (FileProgress.new 36 (WSID 0) FileProgress.Synced Nothing)
    STM.atomically (FileProgress.register failedRegistry 36 26 (Just (WSID 1)) FileProgress.Records >> FileProgress.written failedRegistry 36 >> FileProgress.failed failedRegistry 36 "sync failure")
    failedSnapshot <- STM.atomically (FileProgress.snapshot failedRegistry)
    check "file progress retains failure diagnostic" (case FileProgress.ranges failedSnapshot of [r] -> FileProgress.rangePhase r == FileProgress.Failed "sync failure" && FileProgress.durablePosition failedSnapshot == 36; _ -> False)
    let lineageCase bytes expectedEnd expectedCount = do
            (caseFS, _) <- Simulated.newSimulatedFS
            caseFile <- FS.openFile caseFS (FS.root FS.</> either error id (FS.fileName (Codec.filename 0))) CreateNew
            FS.writeAt caseFS caseFile (Offset 0) bytes
            FS.closeFile caseFS caseFile
            result <- Recovery.discover caseFS FS.root
            check "malformed lineage stops at structural boundary" (case Recovery.lineage result of [f] -> Recovery.validEnd f == expectedEnd && length (Recovery.scannedRecords f) == expectedCount && not (Recovery.sealed f); _ -> False)
        Right lowRecord = Codec.encodeRecord (WSID 1) 7 "\x01"
    lineageCase (Codec.encodeHeader (Codec.Header 0 (WSID 1)) <> lowRecord) 36 0
    lineageCase (header0 <> ordinary <> ordinary) 62 1
    lineageCase (header0 <> Codec.encodeEOF (WSID 0)) 36 0
    (predecessorFS, _) <- Simulated.newSimulatedFS
    predecessorA <- FS.openFile predecessorFS (FS.root FS.</> either error id (FS.fileName (Codec.filename 0))) CreateNew
    FS.writeAt predecessorFS predecessorA (Offset 0) (header0 <> ordinary <> Codec.encodeEOF (WSID 1))
    FS.closeFile predecessorFS predecessorA
    predecessorB <- FS.openFile predecessorFS (FS.root FS.</> either error id (FS.fileName (Codec.filename 1))) CreateNew
    FS.writeAt predecessorFS predecessorB (Offset 0) (Codec.encodeHeader (Codec.Header 1 (WSID 0)) <> nextRecord)
    FS.closeFile predecessorFS predecessorB
    wrongPredecessor <- Recovery.discover predecessorFS FS.root
    check "successor predecessor mismatch stops lineage" (map Recovery.scannedIndex (Recovery.lineage wrongPredecessor) == [0] && Recovery.excluded wrongPredecessor == [1])
    (gatedReserveFS, _) <- Simulated.newSimulatedFS
    reserveSyncEntered <- MVar.newEmptyMVar
    reserveSyncProceed <- MVar.newEmptyMVar
    let gatedReserveBackend = gatedReserveFS {FS.syncFile = \file -> MVar.putMVar reserveSyncEntered () >> MVar.takeMVar reserveSyncProceed >> FS.syncFile gatedReserveFS file}
    gatedReserveFailure <- STM.newTVarIO Nothing
    gatedReservePool <- FilePool.new gatedReserveBackend FS.root 0 1 4 gatedReserveFailure
    gatedReserveQueue <- Queue.new 1 4 (WSID 0)
    _ <- Queue.submit gatedReserveQueue 1 (const "\x01") (const (pure ()))
    _ <- Queue.submit gatedReserveQueue 1 (const "\x01") (const (pure ()))
    gatedReserveWake <- STM.newEmptyTMVarIO
    _ <- STM.atomically (FilePool.attachQueue (Service.handle gatedReservePool) gatedReserveQueue >> Queue.registerCapacityWakeup gatedReserveQueue gatedReserveWake)
    gatedReserveJoins <-
        mapM
            ( \worker -> do
                doneVar <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar doneVar)
                pure doneVar
            )
            (Service.workers gatedReservePool)
    reserveEntered <- Timeout.timeout 5000000 (MVar.takeMVar reserveSyncEntered)
    reserveBefore <- STM.atomically (STM.tryReadTMVar gatedReserveWake)
    check "reserve waiter remains parked while maintenance is gated" (case reserveEntered of Just () -> isNothing reserveBefore; Nothing -> False)
    MVar.putMVar reserveSyncProceed ()
    reserveAfter <- Timeout.timeout 5000000 (STM.atomically (STM.takeTMVar gatedReserveWake))
    check "reserve waiter wakes after gated maintenance" (case reserveAfter of Just () -> True; Nothing -> False)
    STM.atomically (FilePool.stop (Service.handle gatedReservePool))
    gatedReserveJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar gatedReserveJoins)
    check "gated reserve maintenance joins" (maybe False (all (either (const False) (const True))) gatedReserveJoined)
    (captureFS, _) <- Simulated.newSimulatedFS
    Metadata.createReclamation captureFS
    FS.createDirectory captureFS walDirectory
    captureHandles <- MVar.newMVar []
    captureArmed <- STM.newTVarIO False
    captureCount <- MVar.newMVar (0 :: Int)
    captureFirstEntered <- MVar.newEmptyMVar
    captureFirstProceed <- MVar.newEmptyMVar
    captureSecondEntered <- MVar.newEmptyMVar
    captureSecondProceed <- MVar.newEmptyMVar
    let metadataPath = FS.root FS.</> either error id (FS.fileName "reclamation.dat")
        captureOpen openedPath mode = do
            file <- FS.openFile captureFS openedPath mode
            MVar.modifyMVar_ captureHandles (pure . ((file, openedPath) :))
            pure file
        captureSync file = do
            known <- MVar.readMVar captureHandles
            armed <- STM.readTVarIO captureArmed
            let isMetadata = lookup file known == Just metadataPath
            number <- if armed && isMetadata then MVar.modifyMVar captureCount (\n -> pure (n + 1, n + 1)) else pure 0
            when (number == 1) (MVar.putMVar captureFirstEntered () >> MVar.takeMVar captureFirstProceed)
            when (number == 2) (MVar.putMVar captureSecondEntered () >> MVar.takeMVar captureSecondProceed)
            FS.syncFile captureFS file
        captureBackend = captureFS {FS.openFile = captureOpen, FS.syncFile = captureSync}
        captureConfig = WAL.defaultConfig {WAL.metadataConfig = Metadata.defaultConfig {Metadata.intervalMicros = 1}}
    captureService <- WAL.start captureBackend walDirectory captureConfig (const (pure ())) (const (pure ()))
    let captureWAL = Service.handle captureService
    captureJoins <-
        mapM
            ( \worker -> do
                doneVar <- MVar.newEmptyMVar
                _ <- forkFinally (Service.runWorker worker) (MVar.putMVar doneVar)
                pure doneVar
            )
            (Service.workers captureService)
    _ <- WAL.submit captureWAL 7 (const "\x01") (const (pure ()))
    _ <- WAL.submit captureWAL 7 (const "\x02") (const (pure ()))
    capturedDurable <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitDurable captureWAL (WSID 2)))
    check "metadata capture setup durable" (case capturedDurable of Just () -> True; Nothing -> False)
    STM.atomically (STM.writeTVar captureArmed True >> WAL.reportReadDurable captureWAL 7 (WSID 1))
    captureFirst <- Timeout.timeout 5000000 (MVar.takeMVar captureFirstEntered)
    check "first metadata sync gated" (case captureFirst of Just () -> True; Nothing -> False)
    STM.atomically (WAL.reportReadDurable captureWAL 7 (WSID 2))
    persistedBeforeCapture <- STM.atomically (WAL.readPersisted captureWAL)
    check "metadata waits for captured sync" (persistedBeforeCapture == WSID 0)
    MVar.putMVar captureFirstProceed ()
    captureSecond <- Timeout.timeout 5000000 (MVar.takeMVar captureSecondEntered)
    capturedFirst <- STM.atomically (WAL.readPersisted captureWAL)
    check "metadata publishes captured frontier before next sync" (case captureSecond of Just () -> capturedFirst == WSID 1; Nothing -> False)
    MVar.putMVar captureSecondProceed ()
    capturedSecond <- Timeout.timeout 5000000 (STM.atomically (WAL.readPersisted captureWAL >>= STM.check . (>= WSID 2)))
    check "metadata later publishes advanced frontier" (case capturedSecond of Just () -> True; Nothing -> False)
    STM.atomically (WAL.requestStop captureWAL)
    captureStopped <- Timeout.timeout 5000000 (STM.atomically (WAL.awaitStopped captureWAL))
    check "metadata capture WAL stops" (case captureStopped of Just () -> True; Nothing -> False)
    captureJoined <- Timeout.timeout 5000000 (mapM MVar.takeMVar captureJoins)
    check "metadata capture workers joined" (maybe False (all (either (const False) (const True))) captureJoined)
    recoveredProgress <- STM.atomically (FileProgress.newWithHeader 88 (WSID 4) (WSID 6) FileProgress.Synced Nothing)
    STM.atomically (FileProgress.register recoveredProgress 88 26 (Just (WSID 7)) FileProgress.Records >> FileProgress.written recoveredProgress 88 >> FileProgress.synced recoveredProgress 88)
    recoveredSnapshot <- STM.atomically (FileProgress.snapshot recoveredProgress)
    check "header predecessor survives recovered progress" (FileProgress.headerPredecessor recoveredSnapshot == WSID 4 && FileProgress.durableWSID recoveredSnapshot == WSID 7)
