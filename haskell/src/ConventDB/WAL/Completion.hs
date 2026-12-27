-- | Ordered publication of synchronized WAL batches.
module ConventDB.WAL.Completion
    ( Completion
    , new
    , register
    , registerWith
    , finish
    , run
    , advanceOne
    , readDurable
    , awaitDurable
    ) where

import Control.Concurrent.STM (STM, TVar)
import Control.Concurrent.STM qualified as STM
import Control.Exception (SomeException)
import Control.Exception qualified as Exception
import Control.Monad (when)
import ConventDB.WAL.FileExecutor (FileExecutor, WriteProgress)
import ConventDB.WAL.FileExecutor qualified as FileExecutor
import ConventDB.WSID (WSID)
import Data.Foldable (for_)

data CompletionItem = CompletionItem !FileExecutor !(TVar WriteProgress) !(Maybe WSID) !(STM ())

data Completion = Completion
    { completedQueue :: !(STM.TQueue CompletionItem)
    , inFlight :: !(TVar Int)
    , inFlightLimit :: !Int
    , durability :: !(TVar WSID)
    , ending :: !(TVar Bool)
    , failure :: !(TVar (Maybe SomeException))
    }

new :: Int -> WSID -> TVar (Maybe SomeException) -> IO Completion
new bound initial sharedFailure
    | bound <= 0 = Exception.throwIO (userError "invalid WAL in-flight limit")
    | otherwise = do
        queue <- STM.newTQueueIO
        count <- STM.newTVarIO 0
        frontier <- STM.newTVarIO initial
        stopped <- STM.newTVarIO False
        pure (Completion queue count bound frontier stopped sharedFailure)

{- | Register with submission in one STM transaction. Headers use Nothing;
batches use the WSID actually covered by that write and sync.
-}
register :: Completion -> FileExecutor -> TVar WriteProgress -> Maybe WSID -> STM ()
register completion executor progress covered = registerWith completion executor progress covered (pure ())

registerWith :: Completion -> FileExecutor -> TVar WriteProgress -> Maybe WSID -> STM () -> STM ()
registerWith completion executor progress covered onSynced = do
    checkFailure completion
    stopped <- STM.readTVar (ending completion)
    if stopped
        then STM.throwSTM (userError "WAL completion queue finished")
        else do
            count <- STM.readTVar (inFlight completion)
            case covered of
                Nothing -> pure ()
                Just _ -> do
                    STM.check (count < inFlightLimit completion)
                    STM.writeTVar (inFlight completion) (count + 1)
            STM.writeTQueue (completedQueue completion) (CompletionItem executor progress covered onSynced)

finish :: Completion -> STM ()
finish completion = STM.writeTVar (ending completion) True

readDurable :: Completion -> STM WSID
readDurable completion = do
    checkFailure completion
    STM.readTVar (durability completion)

awaitDurable :: Completion -> WSID -> STM ()
awaitDurable completion target = do
    frontier <- readDurable completion
    STM.check (frontier >= target)

checkFailure :: Completion -> STM ()
checkFailure completion = do
    failed <- STM.readTVar (failure completion)
    for_ failed STM.throwSTM

-- | Return False only after finish and complete drainage.
advanceOne :: Completion -> STM Bool
advanceOne completion = do
    checkFailure completion
    item <-
        (Just <$> STM.readTQueue (completedQueue completion))
            `STM.orElse` do
                stopped <- STM.readTVar (ending completion)
                STM.check stopped
                pure Nothing
    case item of
        Nothing -> pure False
        Just (CompletionItem executor progress covered onSynced) -> do
            _ <- FileExecutor.awaitProgress executor progress
            onSynced
            case covered of
                Nothing -> pure ()
                Just target -> do
                    previous <- STM.readTVar (durability completion)
                    if target <= previous
                        then STM.throwSTM (userError "non-increasing WAL durability")
                        else do
                            STM.writeTVar (durability completion) target
                            STM.modifyTVar' (inFlight completion) (subtract 1)
            pure True

run :: Completion -> IO ()
run completion = do
    result <- Exception.try loop
    case result of
        Right () -> pure ()
        Left e -> do
            STM.atomically $ do
                current <- STM.readTVar (failure completion)
                case current of
                    Nothing -> STM.writeTVar (failure completion) (Just e)
                    Just _ -> pure ()
            Exception.throwIO (e :: SomeException)
  where
    loop = do
        advanced <- STM.atomically (advanceOne completion)
        when advanced loop
