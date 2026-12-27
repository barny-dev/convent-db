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
    ) where

import Control.Concurrent.STM (STM, TVar)
import Control.Concurrent.STM qualified as STM
import Control.Exception (SomeException)
import Control.Exception qualified as Exception
import Control.Monad (when)
import ConventDB.FS (FS, Offset (Offset), Path)
import ConventDB.FS qualified as FS
import ConventDB.Service (Service (Service), Worker (Worker))
import ConventDB.WAL.Codec qualified as Codec
import ConventDB.WAL.FileExecutor (FileExecutor, WriteProgress)
import ConventDB.WAL.FileExecutor qualified as FileExecutor
import ConventDB.WAL.Queue (FileRef)
import ConventDB.WAL.Queue qualified as Queue
import ConventDB.WSID (WSID)
import Data.ByteString qualified as ByteString
import Data.Foldable (for_)
import Data.Word (Word64)
import Numeric.Natural (Natural)

data Prepared = Prepared !Word64 !Path

data FilePool = FilePool
    { prepared :: !(TVar [Prepared])
    , nextIndex :: !(TVar (Maybe Word64))
    , reserveTarget :: !Int
    , requested :: !(TVar Bool)
    , assignments :: !(STM.TQueue FileExecutor.Assignment)
    , ending :: !(TVar Bool)
    , sharedFailure :: !(TVar (Maybe SomeException))
    , jobBound :: !Natural
    }

data WriteFile = WriteFile
    { fileIndex :: !Word64
    , fileExecutor :: !FileExecutor
    , headerProgress :: !(TVar WriteProgress)
    , nextOffset :: !Offset
    , fileRef :: !FileRef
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
        let pool = FilePool files index reserveCount wanted queue stopped failure bound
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
            ref <- Queue.newFileRef path 0
            let header = Codec.encodeHeader (Codec.Header index predecessor)
            progress <- FileExecutor.submitWrite executor (Offset 0) header
            STM.writeTVar (prepared pool) rest
            STM.writeTQueue (assignments pool) assignment
            pure (WriteFile index executor progress (Offset (fromIntegral (ByteString.length header))) ref)

stop :: FilePool -> STM ()
stop pool = STM.writeTVar (ending pool) True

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
    loop = do
        next <- STM.atomically $ do
            checkFailure pool
            stopped <- STM.readTVar (ending pool)
            if stopped
                then pure Nothing
                else do
                    files <- STM.readTVar (prepared pool)
                    wanted <- STM.readTVar (requested pool)
                    index <- STM.readTVar (nextIndex pool)
                    case index of
                        Nothing -> do
                            STM.check wanted
                            STM.throwSTM (userError "WAL file index exhausted")
                        Just i -> do
                            STM.check (wanted || length files < reserveTarget pool)
                            pure (Just i)
        case next of
            Nothing -> pure ()
            Just index -> do
                let name = either error id (FS.fileName (Codec.filename index))
                    path = directory FS.</> name
                result <- Exception.try $ Exception.mask $ \restore -> do
                    file <- FS.openFile fs path FS.CreateNew
                    restore (FS.syncFile fs file) `Exception.finally` FS.closeFile fs file
                case result of
                    Left e -> do
                        STM.atomically $ STM.writeTVar (sharedFailure pool) (Just e)
                        Exception.throwIO (e :: SomeException)
                    Right () -> do
                        STM.atomically $ do
                            STM.modifyTVar' (prepared pool) (++ [Prepared index path])
                            STM.writeTVar (nextIndex pool) (if index == maxBound then Nothing else Just (index + 1))
                            STM.writeTVar (requested pool) False
                        loop

{- | Attach a fresh executor to a validated and stabilized unsealed tail.
The header is already durable and must not be rewritten.
-}
resumeTail :: FilePool -> Path -> Word64 -> Word64 -> STM WriteFile
resumeTail pool path index offset = do
    checkFailure pool
    stopped <- STM.readTVar (ending pool)
    when stopped (STM.throwSTM (userError "WAL file pool stopped"))
    when (offset < 36) (STM.throwSTM (userError "invalid recovered WAL append offset"))
    (executor, assignment) <- FileExecutor.new (jobBound pool) (sharedFailure pool) path
    progress <- STM.newTVar FileExecutor.Synced
    ref <- Queue.newFileRef path offset
    STM.writeTQueue (assignments pool) assignment
    pure (WriteFile index executor progress (Offset offset) ref)
