module ConventDB.Metadata.Runtime
    ( Config (..)
    , defaultConfig
    , Hooks (..)
    , Metadata (..)
    , newMetadata
    , persistOnce
    , compactIfDue
    , waitForTickOrStop
    ) where

import Control.Concurrent.STM (STM, TVar)
import Control.Concurrent.STM qualified as STM
import Control.Exception (mask, throwIO)
import Control.Monad (unless, when)
import ConventDB.FS (FS)
import ConventDB.Metadata.Codec
    ( Cursor
    , MetadataError (InvalidConfiguration, InvalidReclamationProgress, WorkerAlreadyRun)
    )
import ConventDB.Metadata.Codec qualified as Codec
import ConventDB.Metadata.Store qualified as Store
import ConventDB.Service (Service (Service), Worker (Worker))
import ConventDB.WSID (WSID)
import Data.Word (Word64)

data Config = Config {intervalMicros :: !Int, compactionThreshold :: !Word64}
    deriving (Eq, Show)
defaultConfig :: Config
defaultConfig = Config 1000000 4096

-- Both hooks must be nonblocking; in particular onPersisted must not retry.
data Hooks = Hooks {readReclaimed :: STM WSID, onPersisted :: WSID -> STM ()}
data Metadata = Metadata
    { readPersisted :: STM WSID
    , requestPersist :: STM ()
    }

persistOnce :: FS f -> Hooks -> TVar WSID -> Cursor -> IO Cursor
persistOnce fs hooks p old = mask $ \restore -> do
    target <- STM.atomically $ do
        r <- readReclaimed hooks
        current <- STM.readTVar p
        unless (current == Codec.covered old && r >= current) (STM.throwSTM InvalidReclamationProgress)
        pure r
    if target == Codec.covered old
        then pure old
        else do
            new <- restore (Store.appendSynced fs Store.reclamationPath old target)
            STM.atomically $ do
                current <- STM.readTVar p
                r <- readReclaimed hooks
                unless
                    (current == Codec.covered old && current < Codec.covered new && Codec.covered new <= r)
                    (STM.throwSTM InvalidReclamationProgress)
                STM.writeTVar p (Codec.covered new)
                onPersisted hooks (Codec.covered new)
            pure new

compactIfDue :: FS f -> Config -> TVar WSID -> Cursor -> IO Cursor
compactIfDue fs config p c = mask $ \restore -> do
    when (Codec.next c < 20 || (Codec.next c - 20) `mod` 12 /= 0) (throwIO InvalidReclamationProgress)
    current <- STM.atomically (STM.readTVar p)
    unless (current == Codec.covered c) (throwIO InvalidReclamationProgress)
    if (Codec.next c - 20) `div` 12 >= compactionThreshold config
        then restore (Store.compact fs current)
        else pure c

newMetadata :: FS f -> Config -> Hooks -> STM Bool -> Cursor -> IO (Service Metadata)
newMetadata fs config hooks stopping initial = do
    when (intervalMicros config <= 0 || compactionThreshold config == 0) (throwIO InvalidConfiguration)
    p <- STM.newTVarIO (Codec.covered initial)
    started <- STM.newTVarIO False
    requested <- STM.newTVarIO False
    let run = mask $ \restore -> do
            STM.atomically $ do
                already <- STM.readTVar started
                when already (STM.throwSTM WorkerAlreadyRun)
                STM.writeTVar started True
            let loop c = do
                    timer <- STM.registerDelay (intervalMicros config)
                    stop <- restore $ STM.atomically $ do
                        stopNow <- stopping
                        if stopNow
                            then pure True
                            else do
                                forced <- STM.readTVar requested
                                tick <- STM.readTVar timer
                                STM.check (forced || tick)
                                STM.writeTVar requested False
                                pure False
                    unless stop $ do
                        c' <- restore (persistOnce fs hooks p c)
                        nowStop <- STM.atomically stopping
                        unless nowStop $ do
                            c'' <- restore (compactIfDue fs config p c')
                            loop c''
            loop initial
    pure (Service (Metadata (STM.readTVar p) (STM.writeTVar requested True)) [Worker "metadata" run])

-- Read stop first in the same transaction so simultaneous readiness stops.
waitForTickOrStop :: STM Bool -> STM Bool -> STM Bool
waitForTickOrStop stopping tick = do
    stopped <- stopping
    if stopped
        then pure True
        else do
            ready <- tick
            STM.check ready
            pure False
