{- | WAL startup and service wiring. The caller holds the database lock and
supervises the returned unstarted workers for their entire lifetime.
-}
module ConventDB.WAL
    ( WAL
    , Config (..)
    , defaultConfig
    , Status (..)
    , Queue.Entry (..)
    , EntryDecodeError (..)
    , entryContent
    , Queue.Lease
    , Queue.SubmitResult (..)
    , Recovery.RecoveredRecord (..)
    , start
    , submit
    , registerCapacityWakeup
    , awaitCapacity
    , status
    , awaitDurable
    , readDurable
    , reportReadDurable
    , withRange
    , acquireRange
    , release
    , readPersisted
    , freezeAdmissions
    , awaitReclaimed
    , requestPersist
    , awaitFailure
    , requestStop
    , awaitStopped
    ) where

import Control.Concurrent.STM (STM, TVar)
import Control.Concurrent.STM qualified as STM
import Control.Exception (SomeException)
import Control.Exception qualified as Exception
import Control.Monad (unless)
import ConventDB.FS (FS, Offset (Offset), Path)
import ConventDB.FS qualified as FS
import ConventDB.Metadata qualified as Metadata
import ConventDB.Service (Service (Service), Worker (Worker))
import ConventDB.Service qualified as Service
import ConventDB.WAL.Codec qualified as Codec
import ConventDB.WAL.Completion (Completion)
import ConventDB.WAL.Completion qualified as Completion
import ConventDB.WAL.Dispatch (Dispatch)
import ConventDB.WAL.Dispatch qualified as Dispatch
import ConventDB.WAL.FilePool (FilePool)
import ConventDB.WAL.FilePool qualified as FilePool
import ConventDB.WAL.Queue (Queue)
import ConventDB.WAL.Queue qualified as Queue
import ConventDB.WAL.Recovery (RecoveredRecord)
import ConventDB.WAL.Recovery qualified as Recovery
import ConventDB.WSID (WSID)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Foldable (for_)
import Data.Word (Word64)
import Numeric.Natural (Natural)

data Config = Config
    { queueBlockSlots :: !Int
    , queueCapacity :: !Int
    , maxBatchEntries :: !Int
    , maxBatchDelayMicros :: !Int
    , fileSizeTarget :: !Word64
    , preparedFiles :: !Int
    , maxInFlight :: !Int
    , executorJobs :: !Natural
    , metadataConfig :: !Metadata.Config
    }

defaultConfig :: Config
defaultConfig = Config 256 65536 64 1000 (16 * 1024 * 1024) 1 8 8 Metadata.defaultConfig

data WAL = WAL
    { staging :: !Queue
    , ordering :: !Completion
    , filePool :: !FilePool
    , dispatch :: !Dispatch
    , metadata :: !Metadata.Metadata
    , stopping :: !(TVar Bool)
    , failure :: !(TVar (Maybe SomeException))
    , readFrame :: !(Path -> Word64 -> Int -> IO ByteString)
    }

data Status = Reclaimed | Durable | Admitted | Unknown deriving (Eq, Show)

{- | A retrieved frame is malformed, not an ordinary record, or disagrees
with the metadata carried by its protected entry.
-}
data EntryDecodeError = InvalidEntryFrame | EntryMetadataMismatch deriving (Eq, Show)

-- | Validate the entire frame and return its common storage content.
entryContent :: Queue.Entry -> Either EntryDecodeError ByteString
entryContent entry = case Codec.decodeRecord (Queue.entryFrame entry) of
    Right (Codec.Ordinary wsid suid content, count)
        | count /= ByteString.length (Queue.entryFrame entry) -> Left InvalidEntryFrame
        | wsid /= Queue.entryWSID entry || suid /= Queue.entrySUID entry -> Left EntryMetadataMismatch
        | otherwise -> Right content
    _ -> Left InvalidEntryFrame

{- | Startup discovery and cleanup precede replay, the global SU barrier, and
forced metadata persistence. No worker starts until the caller starts it.
-}
start :: FS f -> Path -> Config -> (RecoveredRecord -> IO ()) -> ([Word64] -> IO ()) -> IO (Service WAL)
start fs directory config apply awaitUnits = do
    unless
        ( queueBlockSlots config > 0
            && queueCapacity config > 0
            && maxBatchEntries config > 0
            && maxBatchDelayMicros config > 0
            && fileSizeTarget config > 0
            && preparedFiles config >= 0
            && maxInFlight config > 0
            && executorJobs config > 0
            && Metadata.intervalMicros (metadataConfig config) > 0
            && Metadata.compactionThreshold (metadataConfig config) > 0
        )
        (Exception.throwIO (userError "invalid WAL configuration"))
    startup <- Recovery.prepareStartup fs directory
    cursor <- Recovery.finishStartup fs startup apply awaitUnits
    target <- either Exception.throwIO pure (Recovery.appendTarget startup)
    let frontier = Metadata.cursorCovered cursor
        (nextIndex, tailInfo) = case target of
            Recovery.NewFile index _ -> (Just index, Nothing)
            Recovery.ResumeFile index offset _ -> (if index == maxBound then Nothing else Just (index + 1), Just (index, offset))
    failed <- STM.newTVarIO Nothing
    stopped <- STM.newTVarIO False
    q <- Queue.new (queueBlockSlots config) (queueCapacity config) frontier
    c <- Completion.new (maxInFlight config) frontier failed
    poolService <- FilePool.newWithNext fs directory nextIndex (preparedFiles config) (executorJobs config) failed
    let pool = Service.handle poolService
        filePath index = directory FS.</> either error id (FS.fileName (Codec.filename index))
    STM.atomically $ do
        FilePool.setReclaimable pool frontier
        FilePool.setPersisted pool frontier
        mapM_
            ( \file -> case (Recovery.sealed file, reverse (Recovery.scannedRecords file)) of
                (True, Recovery.RecoveredRecord lastWSID _ _ : _) ->
                    FilePool.registerRecoveredSealed pool (filePath (Recovery.scannedIndex file)) (Recovery.scannedIndex file) (Recovery.validEnd file) (Codec.previousWSID (Recovery.scannedHeader file)) lastWSID
                _ -> pure ()
            )
            (Recovery.startupSurvivors startup)
    tailFile <- case tailInfo of
        Nothing -> pure Nothing
        Just (index, offset) -> do
            let name = either error id (FS.fileName (Codec.filename index))
            (headerPrevious, physicalLast) <- case reverse (Recovery.startupSurvivors startup) of
                [] -> Exception.throwIO (userError "missing recovered WAL tail")
                file : _ -> do
                    let previous = Codec.previousWSID (Recovery.scannedHeader file)
                        lastWSID = case reverse (Recovery.scannedRecords file) of
                            Recovery.RecoveredRecord wsid _ _ : _ -> wsid
                            [] -> previous
                    pure (previous, lastWSID)
            Just <$> STM.atomically (FilePool.resumeTail pool (directory FS.</> name) index offset headerPrevious physicalLast)
    dispatchService <- Dispatch.newRecovered q pool c (Dispatch.Config (maxBatchEntries config) (maxBatchDelayMicros config) (fileSizeTarget config)) frontier tailFile failed
    let hooks = Metadata.Hooks (Queue.readReclaimed q) (\wsid -> FilePool.setPersisted pool wsid >> Queue.signalReclamation q)
    metadataService <- Metadata.newMetadata fs (metadataConfig config) hooks (STM.readTVar stopped) cursor
    let readBytes path offset len = FS.withFile fs path FS.ReadOnly $ \file -> FS.readExactlyAt fs file (Offset offset) len
        wal = WAL q c pool (Service.handle dispatchService) (Service.handle metadataService) stopped failed readBytes
        workers = Service.workers dispatchService ++ Service.workers poolService ++ Service.workers metadataService
    pure (Service wal (map (supervise wal) workers))

supervise :: WAL -> Worker -> Worker
supervise wal worker = Worker (Service.workerName worker) $ do
    outcome <- Exception.try (Service.runWorker worker)
    case outcome of
        Right () -> pure ()
        Left e -> do
            STM.atomically $ do
                current <- STM.readTVar (failure wal)
                case current of
                    Nothing -> STM.writeTVar (failure wal) (Just e)
                    Just _ -> pure ()
                Queue.stop (staging wal) (show (e :: SomeException))
                STM.writeTVar (stopping wal) True
            Exception.throwIO e

checkFailure :: WAL -> STM ()
checkFailure wal = STM.readTVar (failure wal) >>= (`for_` STM.throwSTM)

awaitFailure :: WAL -> STM SomeException
awaitFailure wal = STM.readTVar (failure wal) >>= maybe STM.retry pure

submit :: WAL -> Word64 -> (WSID -> ByteString) -> (WSID -> STM ()) -> IO Queue.SubmitResult
submit wal suid build hook = Queue.submit (staging wal) suid build (\wsid -> checkFailure wal >> hook wsid)

registerCapacityWakeup :: WAL -> STM.TMVar () -> STM Bool
registerCapacityWakeup wal wake = checkFailure wal >> Queue.registerCapacityWakeup (staging wal) wake

awaitCapacity :: WAL -> STM.TMVar () -> STM ()
awaitCapacity wal wake = checkFailure wal >> STM.readTMVar wake

status :: WAL -> WSID -> STM Status
status wal wsid = do
    checkFailure wal
    reclaimed <- Queue.readReclaimed (staging wal)
    durable <- Completion.readDurable (ordering wal)
    admitted <- Queue.readAdmission (staging wal)
    pure $ if wsid <= reclaimed then Reclaimed else if wsid <= durable then Durable else if wsid <= admitted then Admitted else Unknown

awaitDurable :: WAL -> WSID -> STM ()
awaitDurable wal = Completion.awaitDurable (ordering wal)

readDurable :: WAL -> STM WSID
readDurable wal = checkFailure wal >> Completion.readDurable (ordering wal)

reportReadDurable :: WAL -> Word64 -> WSID -> STM ()
reportReadDurable wal suid upper = do
    durable <- Completion.readDurable (ordering wal)
    unless (upper <= durable) (STM.throwSTM (userError "SU durability exceeds WAL durability"))
    Queue.markReadDurable (staging wal) suid upper
    old <- Queue.readReclaimed (staging wal)
    eligible <- Queue.coveredThrough (staging wal) old
    FilePool.setReclaimable (filePool wal) eligible
    Queue.publishReclaimed (staging wal) eligible
    _ <- Queue.popThrough (staging wal)
    pure ()

{- | Atomically pin the selected slots and files, then resolve durable payloads.
Prefer 'withRange'. Callers of this raw interface must mask asynchronous
exceptions across acquisition and installation of a cleanup handler, and
release the returned lease after the last use of the data.
-}
acquireRange :: WAL -> Word64 -> WSID -> WSID -> IO ([Queue.Entry], Queue.Lease)
acquireRange wal suid lower upper = Exception.mask $ \restore -> do
    (sources, lease) <- STM.atomically $ do
        checkFailure wal
        Queue.acquireSources (staging wal) suid lower upper
    outcome <- Exception.try (restore (mapM readSource sources))
    case outcome of
        Right entries -> pure (entries, lease)
        Left e -> do
            STM.atomically $ do
                Queue.release lease
                case Exception.fromException e :: Maybe Exception.SomeAsyncException of
                    Just _ -> pure ()
                    Nothing -> do
                        current <- STM.readTVar (failure wal)
                        case current of
                            Nothing -> STM.writeTVar (failure wal) (Just e)
                            Just _ -> pure ()
                        Queue.stop (staging wal) (show (e :: SomeException))
                        STM.writeTVar (stopping wal) True
            Exception.throwIO e
  where
    readSource (Queue.MemorySource entry) = pure entry
    readSource (Queue.DiskSource entry ref offset len) = do
        bytes <- readFrame wal (Queue.filePath ref) offset len
        case Codec.decodeRecord bytes of
            Right (Codec.Ordinary wsid target _, count)
                | wsid == Queue.entryWSID entry && target == Queue.entrySUID entry && count == len ->
                    pure (entry {Queue.entryFrame = bytes})
            _ -> Exception.throwIO (userError "invalid durable WAL record during retrieval")

-- | Keep the selected entries protected for the duration of the consumer.
withRange :: WAL -> Word64 -> WSID -> WSID -> ([Queue.Entry] -> IO a) -> IO a
withRange wal suid lower upper action =
    Exception.bracket
        (acquireRange wal suid lower upper)
        (STM.atomically . Queue.release . snd)
        (action . fst)

release :: Queue.Lease -> STM ()
release = Queue.release

readPersisted :: WAL -> STM WSID
readPersisted wal = checkFailure wal >> Metadata.readPersisted (metadata wal)

{- | Atomically bar later admissions, capture the final assigned WSID and wake
the dispatcher so that a partially filled batch does not wait for its timer.
-}
freezeAdmissions :: WAL -> STM WSID
freezeAdmissions wal = do
    checkFailure wal
    Queue.closeAdmissions (staging wal)
    target <- Queue.readAdmission (staging wal)
    Dispatch.requestDrain (dispatch wal)
    pure target

awaitReclaimed :: WAL -> WSID -> STM ()
awaitReclaimed wal target = do
    checkFailure wal
    current <- Queue.readReclaimed (staging wal)
    STM.check (current >= target)

requestPersist :: WAL -> STM ()
requestPersist wal = checkFailure wal >> Metadata.requestPersist (metadata wal)

requestStop :: WAL -> STM ()
requestStop wal = do
    Dispatch.requestStop (dispatch wal)
    STM.writeTVar (stopping wal) True

-- | The caller then joins all workers before releasing the database lock.
awaitStopped :: WAL -> STM ()
awaitStopped wal = checkFailure wal >> Dispatch.awaitStopped (dispatch wal)
