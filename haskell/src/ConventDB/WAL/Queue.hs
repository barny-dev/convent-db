-- | Volatile WAL staging. The owner serializes dispatch and reclamation.
module ConventDB.WAL.Queue
    ( Queue
    , Entry (..)
    , SubmitResult (..)
    , new
    , submit
    , submitWithCandidateHook
    , replenish
    , replenishIfNeeded
    , needsReserve
    , registerCapacityWakeup
    , readAdmission
    , takeDispatch
    , hasPending
    , commitDispatchThrough
    , FileRef (..)
    , newFileRef
    , newFileRefAt
    , newFileRefWithHeader
    , assignLocations
    , releaseDurable
    , EntrySource (..)
    , acquireSources
    , markReadDurable
    , coveredThrough
    , readReclaimed
    , publishReclaimed
    , awaitReclamationWork
    , signalReclamation
    , popThrough
    , Lease
    , acquireRange
    , release
    , stop
    , closeAdmissions
    ) where

import Control.Concurrent.STM (STM, TVar)
import Control.Concurrent.STM qualified as STM
import Control.Exception qualified as Exception
import Control.Monad (unless, when)
import ConventDB.FS (Path)
import ConventDB.WAL.Codec qualified as Codec
import ConventDB.WAL.FileProgress qualified as FileProgress
import ConventDB.WSID (WSID (WSID))
import Data.Array (Array, (!))
import Data.Array qualified as Array
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Maybe (isJust, isNothing)
import Data.Word (Word64)
import GHC.Clock (getMonotonicTimeNSec)

-- The immutable frame is fully evaluated before publication.
data Entry = Entry
    { entryWSID :: !WSID
    , entrySUID :: !Word64
    , entryFrame :: !ByteString
    , entryAdmittedAt :: !Word64
    }
    deriving (Eq, Show)

data Slot = Slot
    { slotEntry :: !Entry
    , slotPayload :: !(TVar (Maybe ByteString))
    , slotLocation :: !(TVar (Maybe (FileRef, Word64, Int)))
    , slotCovered :: !(TVar Bool)
    , slotClaimed :: !(TVar Bool)
    , slotDispatched :: !(TVar Bool)
    , slotReaders :: !(TVar Int)
    }

-- File references and reader pins are shared with file lifecycle maintenance.
data FileRef = FileRef
    { filePath :: !Path
    , fileCoverage :: !(TVar Word64)
    , fileReaders :: !(TVar Int)
    , fileRetiring :: !(TVar Bool)
    , fileProgress :: !FileProgress.Progress
    }

newFileRef :: Path -> Word64 -> STM FileRef
newFileRef path coverage = newFileRefAt path coverage (WSID 0)

newFileRefAt :: Path -> Word64 -> WSID -> STM FileRef
newFileRefAt path coverage frontier = newFileRefWithHeader path coverage frontier frontier

newFileRefWithHeader :: Path -> Word64 -> WSID -> WSID -> STM FileRef
newFileRefWithHeader path coverage predecessor frontier = do
    progress <- FileProgress.newWithHeader coverage predecessor frontier (if coverage == 0 then FileProgress.InFlight else FileProgress.Synced) Nothing
    FileRef path <$> STM.newTVar coverage <*> STM.newTVar 0 <*> STM.newTVar False <*> pure progress

data EntrySource = MemorySource !Entry | DiskSource !Entry !FileRef !Word64 !Int

data Block = Block
    { slots :: !(Array Int (TVar (Maybe Slot)))
    , nextBlock :: !(TVar (Maybe Block))
    }

data Position = Position !Block !Int

data Queue = Queue
    { blockSize :: !Int
    , capacity :: !Int
    , admission :: !(TVar WSID)
    , count :: !(TVar Int)
    , submission :: !(TVar Position)
    , popPosition :: !(TVar Position)
    , writer :: !(TVar Position)
    , claim :: !(TVar Position)
    , pending :: !(TVar Int)
    , reserve :: !(TVar [Block])
    , wakeups :: !(TVar [STM.TMVar ()])
    , failure :: !(TVar (Maybe String))
    , reclaimed :: !(TVar WSID)
    , reclaimSignal :: !(STM.TMVar ())
    , admissionsClosed :: !(TVar Bool)
    }

data SubmitResult = Submitted !WSID | AtCapacity | AwaitReserve | Exhausted | InvalidContent | Closed | Stopped !String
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
        headPosition <- STM.newTVarIO (Position first 0)
        writerPosition <- STM.newTVarIO (Position first 0)
        claimPosition <- STM.newTVarIO (Position first 0)
        undispatched <- STM.newTVarIO 0
        blocks <- STM.newTVarIO [spare]
        waiting <- STM.newTVarIO []
        failed <- STM.newTVarIO Nothing
        r <- STM.newTVarIO initial
        signalVar <- STM.newEmptyTMVarIO
        Queue size bound a n pos headPosition writerPosition claimPosition undispatched blocks waiting failed r signalVar <$> STM.newTVarIO False

readAdmission :: Queue -> STM WSID
readAdmission = STM.readTVar . admission

{- | Return promptly if reserve is temporarily unavailable or the bound is met.
The builder must be pure; the hook must be small and must not retry.
-}
submit :: Queue -> Word64 -> (WSID -> ByteString) -> (WSID -> STM ()) -> IO SubmitResult
submit q suid build hook = submitWithCandidateHook q suid build hook (pure ())

-- Private deterministic seam for the candidate/commit boundary. The normal
-- submit path supplies a no-op; builders remain pure and hooks remain in STM.
submitWithCandidateHook :: Queue -> Word64 -> (WSID -> ByteString) -> (WSID -> STM ()) -> IO () -> IO SubmitResult
submitWithCandidateHook q suid build hook afterCandidate = Exception.mask_ loop
  where
    loop = do
        choice <- STM.atomically $ do
            failed <- STM.readTVar (failure q)
            closed <- STM.readTVar (admissionsClosed q)
            current@(WSID w) <- STM.readTVar (admission q)
            n <- STM.readTVar (count q)
            Position _ offset <- STM.readTVar (submission q)
            available <- STM.readTVar (reserve q)
            pure $ case failed of
                Just reason -> Left (Stopped reason)
                Nothing
                    | closed -> Left Closed
                    | n >= capacity q -> Left AtCapacity
                    | offset == blockSize q && null available -> Left AwaitReserve
                    | w == maxBound -> Left Exhausted
                    | otherwise -> Right (current, WSID (w + 1))
        case choice of
            Left reason -> pure reason
            Right (previous, candidate) -> do
                timestamp <- getMonotonicTimeNSec
                case Codec.encodeRecord candidate suid (build candidate) of
                    Left _ -> pure InvalidContent
                    Right frame -> do
                        _ <- Exception.evaluate (ByteString.length frame)
                        afterCandidate
                        committed <- STM.atomically $ do
                            failed <- STM.readTVar (failure q)
                            closed <- STM.readTVar (admissionsClosed q)
                            current <- STM.readTVar (admission q)
                            n <- STM.readTVar (count q)
                            Position block offset <- STM.readTVar (submission q)
                            available <- STM.readTVar (reserve q)
                            if isJust failed || closed || current /= previous || n >= capacity q || (offset == blockSize q && null available)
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
                                    payload <- STM.newTVar (Just frame)
                                    location <- STM.newTVar Nothing
                                    covered <- STM.newTVar False
                                    claimed <- STM.newTVar False
                                    dispatched <- STM.newTVar False
                                    readers <- STM.newTVar 0
                                    STM.writeTVar (slots target ! index) (Just (Slot (Entry candidate suid ByteString.empty timestamp) payload location covered claimed dispatched readers))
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
        when (null blocks) $ STM.writeTVar (reserve q) [block] >> signal q

{- | Atomically recheck availability or register a nonblocking scheduler wakeup.
Returns True if the caller should schedule itself immediately.
-}
registerCapacityWakeup :: Queue -> STM.TMVar () -> STM Bool
registerCapacityWakeup q wake = do
    failed <- STM.readTVar (failure q)
    closed <- STM.readTVar (admissionsClosed q)
    n <- STM.readTVar (count q)
    Position _ offset <- STM.readTVar (submission q)
    blocks <- STM.readTVar (reserve q)
    if isJust failed || closed || n < capacity q && (offset < blockSize q || not (null blocks))
        then pure True
        else STM.modifyTVar' (wakeups q) (wake :) >> pure False

signal :: Queue -> STM ()
signal q = do
    actions <- STM.readTVar (wakeups q)
    STM.writeTVar (wakeups q) []
    mapM_ (\wake -> STM.tryPutTMVar wake () >> pure ()) actions

-- | Claim entries for a batch without advancing the dispatched cursor.
takeDispatch :: Queue -> STM (Maybe Entry)
takeDispatch q = do
    remaining <- STM.readTVar (pending q)
    if remaining == 0
        then pure Nothing
        else do
            Position current offset <- STM.readTVar (claim q)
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
                Just slot -> do
                    bytes <- STM.readTVar (slotPayload slot)
                    case bytes of
                        Nothing -> STM.throwSTM (userError "undispatched WAL payload missing")
                        Just frame -> do
                            STM.writeTVar (slotClaimed slot) True
                            STM.writeTVar (claim q) (Position block (index + 1))
                            STM.writeTVar (pending q) (remaining - 1)
                            pure (Just ((slotEntry slot) {entryFrame = frame}))

-- | Close admission and wake parked handlers so they can observe the failure.
stop :: Queue -> String -> STM ()
stop q reason = do
    STM.writeTVar (failure q) (Just reason)
    signal q

-- Resolve a position when another occupied slot is known to exist.
resolve :: Queue -> Position -> STM (Block, Int)
resolve q (Position block offset)
    | offset < blockSize q = pure (block, offset)
    | otherwise = do
        successor <- STM.readTVar (nextBlock block)
        case successor of
            Nothing -> STM.retry
            Just next -> pure (next, 0)

-- Walk exactly the retained slot count; the queue owner supplies a durability
-- report only after the corresponding SU has become read-durable.
markReadDurable :: Queue -> Word64 -> WSID -> STM ()
markReadDurable q suid upper = do
    size <- STM.readTVar (count q)
    start <- STM.readTVar (popPosition q)
    let go 0 _ = pure ()
        go n pos = do
            (block, index) <- resolve q pos
            value <- STM.readTVar (slots block ! index)
            case value of
                Nothing -> STM.retry
                Just slot -> do
                    let entry = slotEntry slot
                    when (entrySUID entry == suid && entryWSID entry <= upper) $
                        STM.writeTVar (slotCovered slot) True
                    go (n - 1) (Position block (index + 1))
    go size start
    signalReclamation q

-- | Find the contiguous covered prefix, independent of persisted metadata.
coveredThrough :: Queue -> WSID -> STM WSID
coveredThrough q base = do
    size <- STM.readTVar (count q)
    start <- STM.readTVar (popPosition q)
    let go 0 _ frontier = pure frontier
        go n pos frontier = do
            (block, index) <- resolve q pos
            value <- STM.readTVar (slots block ! index)
            case value of
                Nothing -> STM.retry
                Just slot -> do
                    covered <- STM.readTVar (slotCovered slot)
                    if covered
                        then go (n - 1) (Position block (index + 1)) (entryWSID (slotEntry slot))
                        else pure frontier
    go size start base

{- | Reclaim covered dispatched entries through the supplied frontier.
Active range leases prevent their slots from being popped.
-}
popThrough :: Queue -> STM (Maybe WSID)
popThrough q = do
    upper <- STM.readTVar (reclaimed q)
    go upper Nothing
  where
    go upper lastPopped = do
        size <- STM.readTVar (count q)
        if size == 0
            then pure lastPopped
            else do
                position@(Position old offset) <- STM.readTVar (popPosition q)
                (block, index) <- resolve q position
                value <- STM.readTVar (slots block ! index)
                case value of
                    Nothing -> STM.retry
                    Just slot -> do
                        covered <- STM.readTVar (slotCovered slot)
                        dispatched <- STM.readTVar (slotDispatched slot)
                        readers <- STM.readTVar (slotReaders slot)
                        let wsid = entryWSID (slotEntry slot)
                        if not covered || not dispatched || readers /= 0 || wsid > upper
                            then pure lastPopped
                            else do
                                when (offset == blockSize q) $ do
                                    Position writerBlock writerOffset <- STM.readTVar (writer q)
                                    when (nextBlock writerBlock == nextBlock old && writerOffset == blockSize q) $
                                        STM.writeTVar (writer q) (Position block 0)
                                    Position claimBlock claimOffset <- STM.readTVar (claim q)
                                    when (nextBlock claimBlock == nextBlock old && claimOffset == blockSize q) $
                                        STM.writeTVar (claim q) (Position block 0)
                                    STM.writeTVar (nextBlock old) Nothing
                                    blocks <- STM.readTVar (reserve q)
                                    when (null blocks) $ STM.writeTVar (reserve q) [old]
                                STM.writeTVar (slots block ! index) Nothing
                                STM.writeTVar (popPosition q) (Position block (index + 1))
                                STM.writeTVar (count q) (size - 1)
                                signal q
                                go upper (Just wsid)

-- | A lease pins selected slots and the files used for disk fallback.
data Lease = Lease !Queue ![Slot] ![FileRef] !(TVar Bool)

acquireSources :: Queue -> Word64 -> WSID -> WSID -> STM ([EntrySource], Lease)
acquireSources q suid lower upper = do
    size <- STM.readTVar (count q)
    frontier <- STM.readTVar (reclaimed q)
    start <- STM.readTVar (popPosition q)
    let effectiveLower = max lower frontier
        go 0 _ selected refs sources = pure (reverse selected, reverse refs, reverse sources)
        go n pos selected refs sources = do
            (block, index) <- resolve q pos
            value <- STM.readTVar (slots block ! index)
            case value of
                Nothing -> STM.retry
                Just slot -> do
                    let entry = slotEntry slot
                    if entrySUID entry == suid && entryWSID entry > effectiveLower && entryWSID entry <= upper
                        then do
                            STM.modifyTVar' (slotReaders slot) (+ 1)
                            payload <- STM.readTVar (slotPayload slot)
                            case payload of
                                Just bytes -> go (n - 1) (Position block (index + 1)) (slot : selected) refs (MemorySource (entry {entryFrame = bytes}) : sources)
                                Nothing -> do
                                    location <- STM.readTVar (slotLocation slot)
                                    case location of
                                        Nothing -> STM.throwSTM (userError "durable WAL payload has no file location")
                                        Just (ref, offset, len) -> do
                                            retiring <- STM.readTVar (fileRetiring ref)
                                            coverage <- STM.readTVar (fileCoverage ref)
                                            when retiring (STM.throwSTM (userError "WAL file is retiring"))
                                            when (toInteger offset + toInteger len > toInteger coverage) (STM.throwSTM (userError "WAL read exceeds completed coverage"))
                                            STM.modifyTVar' (fileReaders ref) (+ 1)
                                            go (n - 1) (Position block (index + 1)) (slot : selected) (ref : refs) (DiskSource entry ref offset len : sources)
                        else go (n - 1) (Position block (index + 1)) selected refs sources
    (selected, refs, sources) <- go size start [] [] []
    released <- STM.newTVar False
    pure (sources, Lease q selected refs released)

-- The in-memory-only helper is useful before durable payload release.
acquireRange :: Queue -> Word64 -> WSID -> WSID -> STM ([Entry], Lease)
acquireRange q suid lower upper = do
    (sources, lease) <- acquireSources q suid lower upper
    entries <- mapM fromMemory sources
    pure (entries, lease)
  where
    fromMemory (MemorySource entry) = pure entry
    fromMemory (DiskSource _ _ _ _) = STM.throwSTM (userError "WAL payload requires disk retrieval")

release :: Lease -> STM ()
release (Lease q selected refs released) = do
    done <- STM.readTVar released
    unless done $ do
        mapM_ (\slot -> STM.modifyTVar' (slotReaders slot) (subtract 1)) selected
        mapM_ (\ref -> STM.modifyTVar' (fileReaders ref) (subtract 1)) refs
        STM.writeTVar released True
        _ <- popThrough q
        signal q
        signalReclamation q

-- | Reclamation publication and retrieval snapshots share this transaction.
readReclaimed :: Queue -> STM WSID
readReclaimed = STM.readTVar . reclaimed

publishReclaimed :: Queue -> WSID -> STM ()
publishReclaimed q target = do
    previous <- STM.readTVar (reclaimed q)
    eligible <- coveredThrough q previous
    if target < previous || target > eligible
        then STM.throwSTM (userError "invalid WAL reclamation frontier")
        else do
            STM.writeTVar (reclaimed q) target
            signalReclamation q

signalReclamation :: Queue -> STM ()
signalReclamation q = do
    _ <- STM.tryPutTMVar (reclaimSignal q) ()
    pure ()

-- | A dedicated maintenance action consumes coalesced cleanup signals.
awaitReclamationWork :: Queue -> STM ()
awaitReclamationWork q = do
    failed <- STM.readTVar (failure q)
    case failed of
        Just e -> STM.throwSTM (userError e)
        Nothing -> STM.takeTMVar (reclaimSignal q)

-- | Graceful shutdown closes admission without discarding staged entries.
closeAdmissions :: Queue -> STM ()
closeAdmissions q = do
    STM.writeTVar (admissionsClosed q) True
    signal q

-- | Publish the actual dispatch cursor with the corresponding file job.
commitDispatchThrough :: Queue -> WSID -> STM ()
commitDispatchThrough q target = do
    start <- STM.readTVar (writer q)
    let go pos = do
            (block, index) <- resolve q pos
            value <- STM.readTVar (slots block ! index)
            case value of
                Nothing -> STM.throwSTM (userError "missing claimed WAL slot")
                Just slot -> do
                    claimed <- STM.readTVar (slotClaimed slot)
                    let wsid = entryWSID (slotEntry slot)
                    unless (claimed && wsid <= target) $
                        STM.throwSTM (userError "invalid WAL dispatch frontier")
                    STM.writeTVar (slotDispatched slot) True
                    let next = Position block (index + 1)
                    STM.writeTVar (writer q) next
                    when (wsid < target) (go next)
    go start

-- | Allocate reserve capacity outside submission only when below its target.
replenishIfNeeded :: Queue -> IO ()
replenishIfNeeded q = do
    needed <- STM.atomically (needsReserve q)
    when needed (replenish q)

needsReserve :: Queue -> STM Bool
needsReserve q = do
    blocks <- STM.readTVar (reserve q)
    n <- STM.readTVar (count q)
    closed <- STM.readTVar (admissionsClosed q)
    failed <- STM.readTVar (failure q)
    pure (null blocks && n < capacity q && not closed && isNothing failed)

-- | Record exact physical locations in the same transaction as dispatch.
assignLocations :: Queue -> [(WSID, FileRef, Word64, Int)] -> STM ()
assignLocations q locations = do
    size <- STM.readTVar (count q)
    start <- STM.readTVar (popPosition q)
    let go _ _ [] = pure ()
        go 0 _ _ = STM.throwSTM (userError "WAL dispatch locations not found")
        go n pos wanted@((target, ref, offset, len) : rest) = do
            (block, index) <- resolve q pos
            value <- STM.readTVar (slots block ! index)
            case value of
                Nothing -> STM.throwSTM (userError "missing WAL slot")
                Just slot -> do
                    let wsid = entryWSID (slotEntry slot)
                    if wsid == target
                        then STM.writeTVar (slotLocation slot) (Just (ref, offset, len)) >> go (n - 1) (Position block (index + 1)) rest
                        else go (n - 1) (Position block (index + 1)) wanted
    go size start locations

-- | Release durable in-memory payloads after their file coverage is published.
releaseDurable :: Queue -> WSID -> STM ()
releaseDurable q upper = do
    size <- STM.readTVar (count q)
    start <- STM.readTVar (popPosition q)
    let go 0 _ = pure ()
        go n pos = do
            (block, index) <- resolve q pos
            value <- STM.readTVar (slots block ! index)
            case value of
                Nothing -> STM.throwSTM (userError "missing WAL slot")
                Just slot -> do
                    when (entryWSID (slotEntry slot) <= upper) $ do
                        location <- STM.readTVar (slotLocation slot)
                        case location of
                            Nothing -> STM.throwSTM (userError "missing durable WAL location")
                            Just (ref, offset, len) -> do
                                coverage <- STM.readTVar (fileCoverage ref)
                                when (toInteger offset + toInteger len > toInteger coverage) (STM.throwSTM (userError "durable WAL coverage missing"))
                                STM.writeTVar (slotPayload slot) Nothing
                    go (n - 1) (Position block (index + 1))
    go size start

-- | Observe undispatched backlog in the dispatcher's STM snapshot.
hasPending :: Queue -> STM Bool
hasPending q = (> 0) <$> STM.readTVar (pending q)
