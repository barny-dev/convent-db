-- | WAL dispatch and ordered completion workers.
module ConventDB.WAL.Dispatch
    ( Config (..)
    , Dispatch
    , new
    , newRecovered
    , requestStop
    , awaitStopped
    ) where

import Control.Concurrent.STM (STM, TVar)
import Control.Concurrent.STM qualified as STM
import Control.Exception (SomeException)
import Control.Exception qualified as Exception
import Control.Monad (when)
import ConventDB.FS (Offset (Offset))
import ConventDB.Service (Service (Service), Worker (Worker))
import ConventDB.WAL.Codec qualified as Codec
import ConventDB.WAL.Completion (Completion)
import ConventDB.WAL.Completion qualified as Completion
import ConventDB.WAL.FileExecutor (FileExecutor)
import ConventDB.WAL.FileExecutor qualified as FileExecutor
import ConventDB.WAL.FilePool (FilePool, WriteFile)
import ConventDB.WAL.FilePool qualified as FilePool
import ConventDB.WAL.FileProgress qualified as FileProgress
import ConventDB.WAL.Queue (Entry, Queue)
import ConventDB.WAL.Queue qualified as Queue
import ConventDB.WSID (WSID)
import Data.ByteString qualified as ByteString
import Data.Foldable (for_)
import Data.Word (Word64)
import GHC.Clock (getMonotonicTimeNSec)

data Config = Config
    { batchCount :: !Int
    , batchDelayMicros :: !Int
    , fileSizeTarget :: !Word64
    }
    deriving (Eq, Show)

data Dispatch = Dispatch
    { queue :: !Queue
    , pool :: !FilePool
    , completion :: !Completion
    , config :: !Config
    , stopping :: !(TVar Bool)
    , failure :: !(TVar (Maybe SomeException))
    , dispatchDone :: !(STM.TMVar (Either SomeException ()))
    , completionDone :: !(STM.TMVar (Either SomeException ()))
    , executors :: !(TVar [FileExecutor])
    }

new :: Queue -> FilePool -> Completion -> Config -> WSID -> TVar (Maybe SomeException) -> IO (Service Dispatch)
new q p c cfg predecessor = newRecovered q p c cfg predecessor Nothing

-- | A recovered unsealed file is attached before ordinary admission begins.
newRecovered :: Queue -> FilePool -> Completion -> Config -> WSID -> Maybe WriteFile -> TVar (Maybe SomeException) -> IO (Service Dispatch)
newRecovered q p c cfg predecessor recovered failed
    | batchCount cfg <= 0 || batchDelayMicros cfg <= 0 || fileSizeTarget cfg == 0 =
        Exception.throwIO (userError "invalid WAL dispatch configuration")
    | otherwise = do
        STM.atomically (FilePool.attachQueue p q)
        stopVar <- STM.newTVarIO False
        dispatcherResult <- STM.newEmptyTMVarIO
        completionResult <- STM.newEmptyTMVarIO
        files <- STM.newTVarIO (maybe [] (pure . FilePool.fileExecutor) recovered)
        let initial = fmap (\file -> let Offset offset = FilePool.nextOffset file in (file, offset)) recovered
            d = Dispatch q p c cfg stopVar failed dispatcherResult completionResult files
        pure $
            Service
                d
                [ Worker "wal-dispatch" (supervise d dispatcherResult (startDispatch d initial predecessor))
                , Worker "wal-completion" (supervise d completionResult (Completion.run c))
                ]

requestStop :: Dispatch -> STM ()
requestStop d = do
    Queue.closeAdmissions (queue d)
    STM.writeTVar (stopping d) True

{- | Wait for dispatch and completion, then for every executor to close.
The supervisor still joins the worker threads after stopping the pool.
-}
awaitStopped :: Dispatch -> STM ()
awaitStopped d = do
    awaitResult (dispatchDone d)
    awaitResult (completionDone d)
    files <- STM.readTVar (executors d)
    mapM_ awaitFile files
    FilePool.stop (pool d)
  where
    awaitResult result = STM.readTMVar result >>= either STM.throwSTM pure
    awaitFile executor = FileExecutor.awaitClosed executor >>= either STM.throwSTM pure

supervise :: Dispatch -> STM.TMVar (Either SomeException ()) -> IO () -> IO ()
supervise d result action = Exception.mask $ \restore -> do
    outcome <- Exception.try (restore action)
    STM.atomically $ do
        case outcome of
            Left e -> do
                current <- STM.readTVar (failure d)
                case current of
                    Nothing -> STM.writeTVar (failure d) (Just e)
                    Just _ -> pure ()
                Queue.stop (queue d) (show (e :: SomeException))
            Right () -> pure ()
        STM.putTMVar result outcome
    either Exception.throwIO pure outcome

checkFailure :: Dispatch -> STM ()
checkFailure d = do
    failed <- STM.readTVar (failure d)
    for_ failed STM.throwSTM

nextBatch :: Dispatch -> Bool -> IO (Maybe [Entry])
nextBatch d draining = do
    first <- STM.atomically $ do
        checkFailure d
        item <- Queue.takeDispatch (queue d)
        case item of
            Just entry -> pure (Just entry)
            Nothing -> do
                stopNow <- STM.readTVar (stopping d)
                if stopNow then pure Nothing else STM.retry
    case first of
        Nothing -> pure Nothing
        Just entry -> do
            now <- getMonotonicTimeNSec
            let deadline = toInteger (Queue.entryAdmittedAt entry) + toInteger (batchDelayMicros (config d)) * 1000
                remaining = max 0 ((deadline - toInteger now + 999) `div` 1000)
                micros = fromInteger (min remaining (toInteger (maxBound :: Int)))
            timer <- STM.registerDelay micros
            rest <- STM.atomically $ do
                checkFailure d
                entries <- takeAvailable (batchCount (config d) - 1)
                expired <- STM.readTVar timer
                stopNow <- STM.readTVar (stopping d)
                STM.check (length entries == batchCount (config d) - 1 || expired || stopNow || draining)
                pure entries
            pure (Just (entry : rest))
  where
    takeAvailable 0 = pure []
    takeAvailable n = do
        next <- Queue.takeDispatch (queue d)
        case next of
            Nothing -> pure []
            Just entry -> (entry :) <$> takeAvailable (n - 1)

-- A recovered file already at its soft target is sealed before any successor
-- record can be assigned. A header-only file must never receive an empty seal.
startDispatch :: Dispatch -> Maybe (WriteFile, Word64) -> WSID -> IO ()
startDispatch d active predecessor = case active of
    Just (file, offset) | offset > 36 && offset >= fileSizeTarget (config d) -> do
        let bytes = Codec.encodeEOF predecessor
        when (toInteger offset + toInteger (ByteString.length bytes) > toInteger (maxBound :: Word64)) $
            Exception.throwIO (userError "WAL seal range overflow")
        STM.atomically $ do
            let registry = Queue.fileProgress (FilePool.fileRef file)
            FileProgress.register registry offset (fromIntegral (ByteString.length bytes)) Nothing FileProgress.Seal
            progress <- FileExecutor.submitWriteTracked (FilePool.fileExecutor file) (Offset offset) bytes (FileProgress.written registry offset) (FileProgress.synced registry offset) (FileProgress.failed registry offset . show)
            Completion.registerWith (completion d) (FilePool.fileExecutor file) progress Nothing $ do
                STM.writeTVar (Queue.fileCoverage (FilePool.fileRef file)) (offset + fromIntegral (ByteString.length bytes))
                FilePool.confirmSeal file
            FilePool.finishSealing file predecessor
        dispatchLoop d Nothing predecessor
    _ -> dispatchLoop d active predecessor

dispatchLoop :: Dispatch -> Maybe (WriteFile, Word64) -> WSID -> IO ()
dispatchLoop d = loop False
  where
    loop draining active predecessor = do
        batch <- nextBatch d draining
        case batch of
            Nothing -> STM.atomically $ do
                case active of
                    Nothing -> pure ()
                    Just (file, _) -> FileExecutor.finish (FilePool.fileExecutor file)
                Completion.finish (completion d)
            Just entries -> do
                (active', predecessor') <- dispatchEntries d active predecessor entries
                backlog <- STM.atomically (Queue.hasPending (queue d))
                loop backlog active' predecessor'

dispatchEntries :: Dispatch -> Maybe (WriteFile, Word64) -> WSID -> [Entry] -> IO (Maybe (WriteFile, Word64), WSID)
dispatchEntries _ active predecessor [] = pure (active, predecessor)
dispatchEntries d active predecessor entries = do
    (file, offset) <- case active of
        Just existing -> pure existing
        Nothing -> do
            STM.atomically (FilePool.requestFile (pool d))
            newFile <- STM.atomically $ do
                file <- FilePool.activateNext (pool d) predecessor
                Completion.register (completion d) (FilePool.fileExecutor file) (FilePool.headerProgress file) Nothing
                STM.modifyTVar' (executors d) (FilePool.fileExecutor file :)
                pure file
            let Offset start = FilePool.nextOffset newFile
            pure (newFile, start)
    let (selected, rest, end, seal) = selectChunk (fileSizeTarget (config d)) offset entries
        lastWSID = Queue.entryWSID (last selected)
        pieces = map Queue.entryFrame selected ++ [Codec.encodeEOF lastWSID | seal]
        total = sum (map (toInteger . ByteString.length) pieces)
    when (total > toInteger (maxBound :: Int) || toInteger offset + total > toInteger (maxBound :: Word64)) $
        Exception.throwIO (userError "WAL write range overflow")
    let bytes = ByteString.concat pieces
    _ <- Exception.evaluate (ByteString.length bytes)
    let ref = FilePool.fileRef file
        offsets = scanl (\position entry -> position + fromIntegral (ByteString.length (Queue.entryFrame entry))) offset selected
        locations = zipWith (\entry position -> (Queue.entryWSID entry, ref, position, ByteString.length (Queue.entryFrame entry))) selected offsets
        coveredEnd = offset + fromInteger total
    STM.atomically $ do
        let registry = Queue.fileProgress ref
            recordLength = end - offset
            markWritten = FileProgress.written registry offset >> when seal (FileProgress.written registry end)
            markSynced = FileProgress.synced registry offset >> when seal (FileProgress.synced registry end)
            markFailed e = FileProgress.failed registry offset (show e) >> when seal (FileProgress.failed registry end (show e))
        FileProgress.registerRange registry offset recordLength (Just (Queue.entryWSID (head selected), lastWSID)) FileProgress.Records
        when seal (FileProgress.register registry end (fromIntegral (ByteString.length (Codec.encodeEOF lastWSID))) Nothing FileProgress.Seal)
        progress <- FileExecutor.submitWriteTracked (FilePool.fileExecutor file) (Offset offset) bytes markWritten markSynced markFailed
        Completion.registerWith (completion d) (FilePool.fileExecutor file) progress (Just lastWSID) $ do
            STM.writeTVar (Queue.fileCoverage ref) coveredEnd
            Queue.releaseDurable (queue d) lastWSID
            when seal (FilePool.confirmSeal file)
        Queue.commitDispatchThrough (queue d) lastWSID
        Queue.assignLocations (queue d) locations
        when seal (FilePool.finishSealing file lastWSID)
    let next = if seal then Nothing else Just (file, end)
    dispatchEntries d next lastWSID rest

-- Whole records cross the soft target; the crossing record seals the file.
selectChunk :: Word64 -> Word64 -> [Entry] -> ([Entry], [Entry], Word64, Bool)
selectChunk target start = go [] (toInteger start)
  where
    go selected end [] = (reverse selected, [], fromInteger end, False)
    go selected end allEntries@(entry : rest)
        | end + toInteger (ByteString.length (Queue.entryFrame entry)) > toInteger (maxBound :: Word64) =
            if null selected
                then ([entry], rest, maxBound, True)
                else (reverse selected, allEntries, fromInteger end, False)
        | otherwise =
            let end' = end + toInteger (ByteString.length (Queue.entryFrame entry))
             in if end' >= toInteger target
                    then (reverse (entry : selected), rest, fromInteger end', True)
                    else go (entry : selected) end' rest
