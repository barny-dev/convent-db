-- | One writable use of a WAL file, served by a shared I/O worker.
module ConventDB.WAL.FileExecutor
    ( FileExecutor
    , Assignment
    , WriteProgress (..)
    , new
    , submitWrite
    , submitWriteWith
    , submitWriteTracked
    , finish
    , awaitProgress
    , awaitClosed
    , isClosed
    , runAssignment
    ) where

import Control.Concurrent.STM (STM, TVar)
import Control.Concurrent.STM qualified as STM
import Control.Exception (SomeException)
import Control.Exception qualified as Exception
import ConventDB.FS (FS, Offset, Path)
import ConventDB.FS qualified as FS
import Data.ByteString (ByteString)
import Numeric.Natural (Natural)

data WriteProgress = Queued | Written | Synced | WriteFailed SomeException
    deriving (Show)

data Job = Job !Offset !ByteString !(TVar WriteProgress) !(STM ()) !(STM ()) !(SomeException -> STM ())

data FileExecutor = FileExecutor
    { jobs :: !(STM.TBQueue Job)
    , finishing :: !(TVar Bool)
    , closed :: !(STM.TMVar (Either SomeException ()))
    , failure :: !(TVar (Maybe SomeException))
    }

data Assignment = Assignment !Path !FileExecutor

new :: Natural -> TVar (Maybe SomeException) -> Path -> STM (FileExecutor, Assignment)
new bound sharedFailure path
    | bound == 0 = STM.throwSTM (userError "WAL executor queue bound must be positive")
    | otherwise = do
        queue <- STM.newTBQueue bound
        ending <- STM.newTVar False
        result <- STM.newEmptyTMVar
        let executor = FileExecutor queue ending result sharedFailure
        pure (executor, Assignment path executor)

-- | A successful enqueue retains the buffer until the worker completes I/O.
submitWrite :: FileExecutor -> Offset -> ByteString -> STM (TVar WriteProgress)
submitWrite executor offset bytes = submitWriteWith executor offset bytes (pure ()) (pure ())

submitWriteWith :: FileExecutor -> Offset -> ByteString -> STM () -> STM () -> STM (TVar WriteProgress)
submitWriteWith executor offset bytes onWritten onSynced = submitWriteTracked executor offset bytes onWritten onSynced (const (pure ()))

submitWriteTracked :: FileExecutor -> Offset -> ByteString -> STM () -> STM () -> (SomeException -> STM ()) -> STM (TVar WriteProgress)
submitWriteTracked executor offset bytes onWritten onSynced onFailed = do
    ending <- STM.readTVar (finishing executor)
    failed <- STM.readTVar (failure executor)
    case failed of
        Just e -> STM.throwSTM e
        Nothing ->
            if ending
                then STM.throwSTM (userError "WAL executor already finished")
                else do
                    progress <- STM.newTVar Queued
                    STM.writeTBQueue (jobs executor) (Job offset bytes progress onWritten onSynced onFailed)
                    pure progress

finish :: FileExecutor -> STM ()
finish executor = STM.writeTVar (finishing executor) True

-- | Observe the shared terminal failure even if this job never ran.
awaitProgress :: FileExecutor -> TVar WriteProgress -> STM WriteProgress
awaitProgress executor progress = do
    failed <- STM.readTVar (failure executor)
    case failed of
        Just e -> STM.throwSTM e
        Nothing -> do
            current <- STM.readTVar progress
            case current of
                Queued -> STM.retry
                Written -> STM.retry
                WriteFailed e -> STM.throwSTM e
                Synced -> pure Synced

awaitClosed :: FileExecutor -> STM (Either SomeException ())
awaitClosed executor =
    STM.readTMVar (closed executor)
        `STM.orElse` do
            failed <- STM.readTVar (failure executor)
            case failed of
                Nothing -> STM.retry
                Just e -> pure (Left e)

nextJob :: FileExecutor -> STM (Maybe Job)
nextJob executor = do
    failed <- STM.readTVar (failure executor)
    case failed of
        Just e -> STM.throwSTM e
        Nothing ->
            (Just <$> STM.readTBQueue (jobs executor))
                `STM.orElse` do
                    ending <- STM.readTVar (finishing executor)
                    STM.check ending
                    pure Nothing

tryAny :: IO a -> IO (Either SomeException a)
tryAny = Exception.try

{- | Open once, drain accepted jobs in FIFO order, and close once.
Any open, write, sync, or close error sets shared terminal failure.
-}
runAssignment :: FS f -> Assignment -> IO ()
runAssignment fs (Assignment path executor) = Exception.mask $ \restore -> do
    opened <- tryAny (FS.openFile fs path FS.ReadWrite)
    result <- case opened of
        Left e -> pure (Left e)
        Right file -> do
            work <- tryAny (restore (loop file))
            closeResult <- tryAny (FS.closeFile fs file)
            pure $ case work of
                Left e -> Left e
                Right () -> closeResult
    STM.atomically $ do
        case result of
            Left e -> do
                failPending e
                current <- STM.readTVar (failure executor)
                case current of
                    Nothing -> STM.writeTVar (failure executor) (Just e)
                    Just _ -> pure ()
            Right () -> pure ()
        STM.putTMVar (closed executor) result
    either Exception.throwIO pure result
  where
    failPending e = do
        queued <- STM.tryReadTBQueue (jobs executor)
        case queued of
            Nothing -> pure ()
            Just (Job _ _ progress _ _ onFailed) -> do
                STM.writeTVar progress (WriteFailed e)
                onFailed e
                failPending e
    loop file = do
        job <- STM.atomically (nextJob executor)
        case job of
            Nothing -> pure ()
            Just (Job offset bytes progress onWritten onSynced onFailed) -> do
                result <- tryAny $ do
                    FS.writeAt fs file offset bytes
                    STM.atomically (STM.writeTVar progress Written >> onWritten)
                    FS.syncFile fs file
                    STM.atomically (STM.writeTVar progress Synced >> onSynced)
                case result of
                    Left e -> do
                        STM.atomically (STM.writeTVar progress (WriteFailed e) >> onFailed e)
                        Exception.throwIO e
                    Right () -> loop file

-- | Nonblocking close state for lifecycle maintenance.
isClosed :: FileExecutor -> STM Bool
isClosed executor = do
    result <- STM.tryReadTMVar (closed executor)
    case result of
        Nothing -> pure False
        Just (Left e) -> STM.throwSTM e
        Just (Right ()) -> pure True
