module ConventDB.Metadata.Runtime
  ( Config(..), defaultConfig, Hooks(..), Metadata(..), newMetadata
  , persistOnce, compactIfDue, waitForTickOrStop ) where

import Control.Concurrent.STM
import Control.Exception (mask, throwIO)
import Control.Monad (unless, when)
import Data.Word (Word64)
import ConventDB.FS
import ConventDB.Metadata.Codec
import ConventDB.Metadata.Store
import ConventDB.Service
import ConventDB.WSID

data Config = Config { intervalMicros :: !Int, compactionThreshold :: !Word64 }
  deriving (Eq, Show)
defaultConfig :: Config
defaultConfig = Config 1000000 4096

-- Both hooks must be nonblocking; in particular onPersisted must not retry.
data Hooks = Hooks { readReclaimed :: STM WSID, onPersisted :: WSID -> STM () }
newtype Metadata = Metadata { readPersisted :: STM WSID }

persistOnce :: FS f -> Hooks -> TVar WSID -> Cursor -> IO Cursor
persistOnce fs hooks p old = mask $ \restore -> do
  target <- atomically $ do
    r <- readReclaimed hooks
    current <- readTVar p
    unless (current == covered old && r >= current) (throwSTM InvalidReclamationProgress)
    pure r
  if target == covered old then pure old else do
    new <- restore (appendSynced fs reclamationPath old target)
    atomically $ do
      current <- readTVar p
      r <- readReclaimed hooks
      unless (current == covered old && current < covered new && covered new <= r)
        (throwSTM InvalidReclamationProgress)
      writeTVar p (covered new)
      onPersisted hooks (covered new)
    pure new

compactIfDue :: FS f -> Config -> TVar WSID -> Cursor -> IO Cursor
compactIfDue fs config p c = mask $ \restore -> do
  when (next c < 20 || (next c - 20) `mod` 12 /= 0) (throwIO InvalidReclamationProgress)
  current <- atomically (readTVar p)
  unless (current == covered c) (throwIO InvalidReclamationProgress)
  if (next c - 20) `div` 12 >= compactionThreshold config
    then restore (compact fs current)
    else pure c

newMetadata :: FS f -> Config -> Hooks -> STM Bool -> Cursor -> IO (Service Metadata)
newMetadata fs config hooks stopping initial = do
  when (intervalMicros config <= 0 || compactionThreshold config == 0) (throwIO InvalidConfiguration)
  p <- newTVarIO (covered initial)
  started <- newTVarIO False
  let run = mask $ \restore -> do
        atomically $ do
          already <- readTVar started
          when already (throwSTM WorkerAlreadyRun)
          writeTVar started True
        let loop c = do
              timer <- registerDelay (intervalMicros config)
              stop <- restore $ atomically $ waitForTickOrStop stopping (readTVar timer)
              unless stop $ do
                c' <- restore (persistOnce fs hooks p c)
                nowStop <- atomically stopping
                unless nowStop $ do
                  c'' <- restore (compactIfDue fs config p c')
                  loop c''
        loop initial
  pure (Service (Metadata (readTVar p)) [Worker "metadata" run])

-- Read stop first in the same transaction so simultaneous readiness stops.
waitForTickOrStop :: STM Bool -> STM Bool -> STM Bool
waitForTickOrStop stopping tick = do
  stopped <- stopping
  if stopped then pure True else do
    ready <- tick
    check ready
    pure False
