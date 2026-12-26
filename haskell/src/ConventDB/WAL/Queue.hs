{-# LANGUAGE BangPatterns #-}

-- | Volatile WAL staging. The owner serializes dispatch and reclamation.
module ConventDB.WAL.Queue
    ( Queue
    , Entry (..)
    , SubmitResult (..)
    , new
    , submit
    , replenish
    , registerCapacityWakeup
    , readAdmission
    , takeDispatch
    , stop
    ) where

import Control.Concurrent.STM (STM, TMVar, TVar)
import Control.Concurrent.STM qualified as STM
import Control.Exception qualified as Exception
import ConventDB.WAL.Codec qualified as Codec
import ConventDB.WSID (WSID (WSID))
import Data.Array (Array, (!))
import Data.Array qualified as Array
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Maybe (isJust)
import Data.Word (Word64)

-- The immutable frame is fully evaluated before publication.
data Entry = Entry
    { entryWSID :: !WSID
    , entrySUID :: !Word64
    , entryFrame :: !ByteString
    }
    deriving (Eq, Show)

data Block = Block
    { slots :: !(Array Int (TVar (Maybe Entry)))
    , nextBlock :: !(TVar (Maybe Block))
    }

data Position = Position !Block !Int

data Queue = Queue
    { blockSize :: !Int
    , capacity :: !Int
    , admission :: !(TVar WSID)
    , count :: !(TVar Int)
    , submission :: !(TVar Position)
    , writer :: !(TVar Position)
    , pending :: !(TVar Int)
    , reserve :: !(TVar [Block])
    , wakeups :: !(TVar [TMVar ()])
    , failure :: !(TVar (Maybe String))
    }

data SubmitResult = Submitted !WSID | AtCapacity | AwaitReserve | Exhausted | InvalidContent | Stopped !String
    deriving (Eq, Show)

newBlock :: Int -> IO Block
newBlock size = do
    cells <- mapM (const (STM.newTVarIO Nothing)) [1 .. size]
    link <- STM.newTVarIO Nothing
    pure (Block (Array.listArray (0, size - 1) cells) link)

-- | Capacity is in slots. The initial reserve has one additional block.
new :: Int -> Int -> WSID -> IO Queue
new size bound initial
    | size <= 0 || bound <= 0 = Exception.throwIO (userError "invalid WAL queue configuration")
    | otherwise = do
        first <- newBlock size
        spare <- newBlock size
        a <- STM.newTVarIO initial
        n <- STM.newTVarIO 0
        pos <- STM.newTVarIO (Position first 0)
        writerPosition <- STM.newTVarIO (Position first 0)
        undispatched <- STM.newTVarIO 0
        blocks <- STM.newTVarIO [spare]
        waiting <- STM.newTVarIO []
        failed <- STM.newTVarIO Nothing
        pure (Queue size bound a n pos writerPosition undispatched blocks waiting failed)

readAdmission :: Queue -> STM WSID
readAdmission = STM.readTVar . admission

{- | Return promptly if reserve is temporarily unavailable or the bound is met.
The builder must be pure; the hook must be small and must not retry.
-}
submit :: Queue -> Word64 -> (WSID -> ByteString) -> (WSID -> STM ()) -> IO SubmitResult
submit q suid build hook = Exception.mask_ loop
  where
    loop = do
        choice <- STM.atomically $ do
            failed <- STM.readTVar (failure q)
            current@(WSID w) <- STM.readTVar (admission q)
            n <- STM.readTVar (count q)
            Position _ offset <- STM.readTVar (submission q)
            available <- STM.readTVar (reserve q)
            pure $ case failed of
                Just reason -> Left (Stopped reason)
                Nothing
                    | n >= capacity q -> Left AtCapacity
                    | offset == blockSize q && null available -> Left AwaitReserve
                    | w == maxBound -> Left Exhausted
                    | otherwise -> Right (current, WSID (w + 1))
        case choice of
            Left reason -> pure reason
            Right (previous, candidate) ->
                case Codec.encodeRecord candidate suid (build candidate) of
                    Left _ -> pure InvalidContent
                    Right frame -> do
                        _ <- Exception.evaluate (ByteString.length frame)
                        committed <- STM.atomically $ do
                            failed <- STM.readTVar (failure q)
                            current <- STM.readTVar (admission q)
                            n <- STM.readTVar (count q)
                            Position block offset <- STM.readTVar (submission q)
                            available <- STM.readTVar (reserve q)
                            if isJust failed || current /= previous || n >= capacity q || (offset == blockSize q && null available)
                                then pure False
                                else do
                                    (target, index) <-
                                        if offset == blockSize q
                                            then case available of
                                                [] -> STM.retry
                                                b : rest -> do
                                                    STM.writeTVar (reserve q) rest
                                                    STM.writeTVar (nextBlock block) (Just b)
                                                    pure (b, 0)
                                            else pure (block, offset)
                                    STM.writeTVar (slots target ! index) (Just (Entry candidate suid frame))
                                    STM.writeTVar (submission q) (Position target (index + 1))
                                    STM.writeTVar (count q) (n + 1)
                                    STM.modifyTVar' (pending q) (+ 1)
                                    STM.writeTVar (admission q) candidate
                                    hook candidate
                                    pure True
                        if committed then pure (Submitted candidate) else loop

-- | Allocate outside the publication transaction, then signal parked handlers.
replenish :: Queue -> IO ()
replenish q = do
    block <- newBlock (blockSize q)
    STM.atomically $ do
        blocks <- STM.readTVar (reserve q)
        if null blocks
            then STM.writeTVar (reserve q) [block] >> signal q
            else pure ()

{- | Atomically recheck availability or register a nonblocking scheduler wakeup.
Returns True if the caller should schedule itself immediately.
-}
registerCapacityWakeup :: Queue -> TMVar () -> STM Bool
registerCapacityWakeup q wake = do
    failed <- STM.readTVar (failure q)
    n <- STM.readTVar (count q)
    Position _ offset <- STM.readTVar (submission q)
    blocks <- STM.readTVar (reserve q)
    if isJust failed || n < capacity q && (offset < blockSize q || not (null blocks))
        then pure True
        else STM.modifyTVar' (wakeups q) (wake :) >> pure False

signal :: Queue -> STM ()
signal q = do
    actions <- STM.readTVar (wakeups q)
    STM.writeTVar (wakeups q) []
    mapM_ (\wake -> STM.tryPutTMVar wake () >> pure ()) actions

-- | Advance only the dispatcher cursor; entries stay in their slots.
takeDispatch :: Queue -> STM (Maybe Entry)
takeDispatch q = do
    remaining <- STM.readTVar (pending q)
    if remaining == 0
        then pure Nothing
        else do
            Position current offset <- STM.readTVar (writer q)
            (block, index) <-
                if offset == blockSize q
                    then do
                        successor <- STM.readTVar (nextBlock current)
                        case successor of
                            Nothing -> STM.retry
                            Just b -> pure (b, 0)
                    else pure (current, offset)
            value <- STM.readTVar (slots block ! index)
            case value of
                Nothing -> STM.retry
                Just entry -> do
                    STM.writeTVar (writer q) (Position block (index + 1))
                    STM.writeTVar (pending q) (remaining - 1)
                    pure (Just entry)

-- | Close admission and wake parked handlers so they can observe the failure.
stop :: Queue -> String -> STM ()
stop q reason = do
    STM.writeTVar (failure q) (Just reason)
    signal q
