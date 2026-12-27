-- | WAL file provisioning and the shared file I/O workers.
module ConventDB.WAL.FilePool
    ( FilePool
    , WriteFile (..)
    , new
    , newWithNext
    , resumeTail
    , requestFile
    , activateNext
    , stop
    , setReclaimable
    , setPersisted
    , finishSealing
    , confirmSeal
    , registerRecoveredSealed
    , awaitRetired
    , attachQueue
    , awaitExecutorsClosed
    , retainedCounts
    ) where

import Control.Concurrent.STM (STM, TVar)
import Control.Concurrent.STM qualified as STM
import Control.Exception (SomeException)
import Control.Exception qualified as Exception
import Control.Monad (when)
import ConventDB.FS (FS, Offset (Offset), Path, Size (Size))
import ConventDB.FS qualified as FS
import ConventDB.Service (Service (Service), Worker (Worker))
import ConventDB.WAL.Codec qualified as Codec
import ConventDB.WAL.FileExecutor (FileExecutor, WriteProgress)
import ConventDB.WAL.FileExecutor qualified as FileExecutor
import ConventDB.WAL.FileProgress qualified as FileProgress
import ConventDB.WAL.Queue (FileRef)
import ConventDB.WAL.Queue qualified as Queue
import ConventDB.WSID (WSID (WSID))
import Data.ByteString qualified as ByteString
import Data.Foldable (for_)
import Data.Word (Word64)
import Numeric.Natural (Natural)

data Prepared = Prepared !Word64 !Path

data Tracked = Tracked !Word64 !Path !FileRef !(Maybe FileExecutor) !(TVar (Maybe (WSID, Bool)))
data Maintenance = Provision !Word64 | Retire !Tracked !(Maybe Word64) | Replenish !Queue.Queue | Finalize

data FilePool = FilePool
    { prepared :: !(TVar [Prepared])
    , nextIndex :: !(TVar (Maybe Word64))
    , reserveTarget :: !Int
    , requested :: !(TVar Bool)
    , assignments :: !(STM.TQueue FileExecutor.Assignment)
    , ending :: !(TVar Bool)
    , sharedFailure :: !(TVar (Maybe SomeException))
    , jobBound :: !Natural
    , retained :: !(TVar [Tracked])
    , reclaimable :: !(TVar WSID)
    , persisted :: !(TVar WSID)
    , stagingQueue :: !(TVar (Maybe Queue.Queue))
    }

data WriteFile = WriteFile
    { fileIndex :: !Word64
    , fileExecutor :: !FileExecutor
    , headerProgress :: !(TVar WriteProgress)
    , nextOffset :: !Offset
    , fileRef :: !FileRef
    , sealState :: !(TVar (Maybe (WSID, Bool)))
    }

new :: FS f -> Path -> Word64 -> Int -> Natural -> TVar (Maybe SomeException) -> IO (Service FilePool)
new fs directory first = newWithNext fs directory (Just first)

-- | Nothing denotes exhausted file indices; an existing tail may still resume.
newWithNext :: FS f -> Path -> Maybe Word64 -> Int -> Natural -> TVar (Maybe SomeException) -> IO (Service FilePool)
newWithNext fs directory first reserveCount bound failure
    | reserveCount < 0 || bound == 0 = Exception.throwIO (userError "invalid WAL file pool configuration")
    | otherwise = do
        files <- STM.newTVarIO []
        index <- STM.newTVarIO first
        wanted <- STM.newTVarIO False
        queue <- STM.newTQueueIO
        stopped <- STM.newTVarIO False
        retainedFiles <- STM.newTVarIO []
        q <- STM.newTVarIO (WSID 0)
        p <- STM.newTVarIO (WSID 0)
        staging <- STM.newTVarIO Nothing
        let pool = FilePool files index reserveCount wanted queue stopped failure bound retainedFiles q p staging
        pure $
            Service
                pool
                [ Worker "wal-file-io-1" (ioWorker fs pool)
                , Worker "wal-file-io-2" (ioWorker fs pool)
                , Worker "wal-file-maintenance" (maintenance fs directory pool)
                ]

-- | Commit the on-demand request before waiting for a successor.
requestFile :: FilePool -> STM ()
requestFile pool = do
    checkFailure pool
    stopped <- STM.readTVar (ending pool)
    when stopped (STM.throwSTM (userError "WAL file pool stopped"))
    files <- STM.readTVar (prepared pool)
    when (null files) (STM.writeTVar (requested pool) True)

{- | The caller registers the returned header completion in its ordered stream
in this same transaction. The header's filename is already durable.
-}
activateNext :: FilePool -> WSID -> STM WriteFile
activateNext pool predecessor = do
    checkFailure pool
    stopping <- STM.readTVar (ending pool)
    when stopping (STM.throwSTM (userError "WAL file pool stopped"))
    files <- STM.readTVar (prepared pool)
    case files of
        [] -> STM.retry
        Prepared index path : rest -> do
            (executor, assignment) <- FileExecutor.new (jobBound pool) (sharedFailure pool) path
            ref <- Queue.newFileRefAt path 0 predecessor
            seal <- STM.newTVar Nothing
            STM.modifyTVar' (retained pool) (++ [Tracked index path ref (Just executor) seal])
            let header = Codec.encodeHeader (Codec.Header index predecessor)
            FileProgress.register (Queue.fileProgress ref) 0 (fromIntegral (ByteString.length header)) Nothing FileProgress.Header
            progress <- FileExecutor.submitWriteTracked executor (Offset 0) header (FileProgress.written (Queue.fileProgress ref) 0) (FileProgress.synced (Queue.fileProgress ref) 0) (FileProgress.failed (Queue.fileProgress ref) 0 . show)
            STM.writeTVar (prepared pool) rest
            STM.writeTQueue (assignments pool) assignment
            pure (WriteFile index executor progress (Offset (fromIntegral (ByteString.length header))) ref seal)

stop :: FilePool -> STM ()
stop pool = STM.writeTVar (ending pool) True

-- | Observe closure errors for every executor still owned by the pool.
awaitExecutorsClosed :: FilePool -> STM ()
awaitExecutorsClosed pool = do
    checkFailure pool
    files <- STM.readTVar (retained pool)
    mapM_ awaitFile files
  where
    awaitFile (Tracked _ _ _ executor _) =
        for_ executor (\active -> FileExecutor.awaitClosed active >>= either STM.throwSTM pure)

-- | Physical files and executor references retained by the pool.
retainedCounts :: FilePool -> STM (Int, Int)
retainedCounts pool = do
    files <- STM.readTVar (retained pool)
    pure (length files, length [() | Tracked _ _ _ (Just _) _ <- files])

checkFailure :: FilePool -> STM ()
checkFailure pool = do
    failed <- STM.readTVar (sharedFailure pool)
    for_ failed STM.throwSTM

nextAssignment :: FilePool -> STM (Maybe FileExecutor.Assignment)
nextAssignment pool = do
    checkFailure pool
    (Just <$> STM.readTQueue (assignments pool))
        `STM.orElse` do
            stopped <- STM.readTVar (ending pool)
            STM.check stopped
            pure Nothing

ioWorker :: FS f -> FilePool -> IO ()
ioWorker fs pool = do
    work <- STM.atomically (nextAssignment pool)
    case work of
        Nothing -> pure ()
        Just assignment -> FileExecutor.runAssignment fs assignment >> ioWorker fs pool

maintenance :: FS f -> Path -> FilePool -> IO ()
maintenance fs directory pool = do
    result <- Exception.try loop
    case result of
        Left e -> do
            STM.atomically $ do
                current <- STM.readTVar (sharedFailure pool)
                case current of
                    Nothing -> STM.writeTVar (sharedFailure pool) (Just e)
                    Just _ -> pure ()
            Exception.throwIO (e :: SomeException)
        Right () -> pure ()
  where
    filePath index = directory FS.</> either error id (FS.fileName (Codec.filename index))
    temp = directory FS.</> either error id (FS.fileName ".wal-recycle.tmp")
    loop = do
        action <- STM.atomically $ do
            checkFailure pool
            stopped <- STM.readTVar (ending pool)
            if stopped then pure Nothing else Just <$> (finalize `STM.orElse` retire `STM.orElse` provision `STM.orElse` replenishQueue)
        case action of
            Nothing -> pure ()
            Just Finalize -> loop
            Just (Replenish staging) -> Queue.replenishIfNeeded staging >> loop
            Just (Provision index) -> do
                let path = filePath index
                Exception.mask $ \restore -> do
                    file <- FS.openFile fs path FS.CreateNew
                    restore (FS.syncFile fs file) `Exception.finally` FS.closeFile fs file
                    STM.atomically $ do
                        STM.modifyTVar' (prepared pool) (++ [Prepared index path])
                        STM.writeTVar (nextIndex pool) (successor index)
                        STM.writeTVar (requested pool) False
                loop
            Just (Retire (Tracked _ path _ _ _) destination) -> do
                case destination of
                    Nothing -> FS.removeFile fs path
                    Just index -> do
                        FS.renameFile fs path temp
                        FS.withFile fs temp FS.ReadWrite $ \file -> do
                            FS.setFileSize fs file (Size 0)
                            FS.syncFile fs file
                        FS.renameFile fs temp (filePath index)
                STM.atomically $ do
                    current <- STM.readTVar (retained pool)
                    case current of
                        [] -> STM.throwSTM (userError "WAL retirement lost its oldest file")
                        _ : rest -> STM.writeTVar (retained pool) rest
                    case destination of
                        Nothing -> pure ()
                        Just index -> do
                            STM.modifyTVar' (prepared pool) (++ [Prepared index (filePath index)])
                            STM.writeTVar (nextIndex pool) (successor index)
                loop
    successor index = if index == maxBound then Nothing else Just (index + 1)
    provision = do
        files <- STM.readTVar (prepared pool)
        wanted <- STM.readTVar (requested pool)
        index <- STM.readTVar (nextIndex pool)
        case index of
            Nothing -> do
                STM.check wanted
                STM.throwSTM (userError "WAL file index exhausted")
            Just i -> do
                STM.check (wanted || length files < reserveTarget pool)
                pure (Provision i)
    replenishQueue = do
        staging <- STM.readTVar (stagingQueue pool)
        case staging of
            Nothing -> STM.retry
            Just q -> do
                needed <- Queue.needsReserve q
                STM.check needed
                pure (Replenish q)
    finalize = do
        files <- STM.readTVar (retained pool)
        updated <- finalizeFirst files
        STM.writeTVar (retained pool) updated
        pure Finalize
    finalizeFirst [] = STM.retry
    finalizeFirst (file@(Tracked index path ref executor seal) : rest) =
        case executor of
            Nothing -> (file :) <$> finalizeFirst rest
            Just active -> do
                state <- STM.readTVar seal
                closed <- FileExecutor.isClosed active
                case state of
                    Just (_, True) | closed -> pure (Tracked index path ref Nothing seal : rest)
                    _ -> (file :) <$> finalizeFirst rest
    retire = do
        files <- STM.readTVar (retained pool)
        case files of
            [] -> STM.retry
            file@(Tracked _ _ ref executor seal) : _ -> do
                state <- STM.readTVar seal
                q <- STM.readTVar (reclaimable pool)
                p <- STM.readTVar (persisted pool)
                readers <- STM.readTVar (Queue.fileReaders ref)
                closed <- maybe (pure True) FileExecutor.isClosed executor
                case state of
                    Just (lastWSID, True) -> STM.check (lastWSID < q && lastWSID <= p && readers == 0 && closed)
                    _ -> STM.retry
                STM.writeTVar (Queue.fileRetiring ref) True
                preparedFiles <- STM.readTVar (prepared pool)
                next <- STM.readTVar (nextIndex pool)
                let destination = if length preparedFiles < reserveTarget pool then next else Nothing
                pure (Retire file destination)

{- | Attach a fresh executor to a validated and stabilized unsealed tail.
The header is already durable and must not be rewritten.
-}
resumeTail :: FilePool -> Path -> Word64 -> Word64 -> WSID -> WSID -> STM WriteFile
resumeTail pool path index offset predecessor frontier = do
    checkFailure pool
    stopped <- STM.readTVar (ending pool)
    when stopped (STM.throwSTM (userError "WAL file pool stopped"))
    when (offset < 36) (STM.throwSTM (userError "invalid recovered WAL append offset"))
    (executor, assignment) <- FileExecutor.new (jobBound pool) (sharedFailure pool) path
    progress <- STM.newTVar FileExecutor.Synced
    ref <- Queue.newFileRefWithHeader path offset predecessor frontier
    seal <- STM.newTVar Nothing
    STM.modifyTVar' (retained pool) (++ [Tracked index path ref (Just executor) seal])
    STM.writeTQueue (assignments pool) assignment
    pure (WriteFile index executor progress (Offset offset) ref seal)

-- | Publish independent runtime reclamation eligibility and persisted coverage.
setReclaimable :: FilePool -> WSID -> STM ()
setReclaimable pool target = do
    old <- STM.readTVar (reclaimable pool)
    when (target < old) (STM.throwSTM (userError "WAL reclaimability decreased"))
    STM.writeTVar (reclaimable pool) target

setPersisted :: FilePool -> WSID -> STM ()
setPersisted pool target = do
    old <- STM.readTVar (persisted pool)
    when (target < old) (STM.throwSTM (userError "WAL persisted frontier decreased"))
    STM.writeTVar (persisted pool) target

finishSealing :: WriteFile -> WSID -> STM ()
finishSealing file lastWSID = do
    state <- STM.readTVar (sealState file)
    case state of
        Nothing -> STM.writeTVar (sealState file) (Just (lastWSID, False))
        Just _ -> STM.throwSTM (userError "WAL file already sealing")
    FileExecutor.finish (fileExecutor file)

confirmSeal :: WriteFile -> STM ()
confirmSeal file = do
    state <- STM.readTVar (sealState file)
    case state of
        Just (lastWSID, False) -> STM.writeTVar (sealState file) (Just (lastWSID, True))
        _ -> STM.throwSTM (userError "invalid WAL seal completion")

-- | Install a validated, closed and synchronized recovered sealed file.
registerRecoveredSealed :: FilePool -> Path -> Word64 -> Word64 -> WSID -> WSID -> STM ()
registerRecoveredSealed pool path index coverage predecessor lastWSID = do
    baseRef <- Queue.newFileRefWithHeader path coverage predecessor lastWSID
    registry <- FileProgress.newWithHeader coverage predecessor lastWSID FileProgress.Synced (Just FileProgress.Synced)
    let ref = baseRef {Queue.fileProgress = registry}
    state <- STM.newTVar (Just (lastWSID, True))
    STM.modifyTVar' (retained pool) (++ [Tracked index path ref Nothing state])

-- | Wait until a tracked index has completed durable retirement.
awaitRetired :: FilePool -> Word64 -> STM ()
awaitRetired pool index = do
    checkFailure pool
    files <- STM.readTVar (retained pool)
    STM.check (all (\(Tracked i _ _ _ _) -> i /= index) files)

-- | The serial maintenance worker also replenishes staging reserve blocks.
attachQueue :: FilePool -> Queue.Queue -> STM ()
attachQueue pool q = do
    existing <- STM.readTVar (stagingQueue pool)
    case existing of
        Nothing -> STM.writeTVar (stagingQueue pool) (Just q)
        Just _ -> STM.throwSTM (userError "WAL staging queue already attached")
