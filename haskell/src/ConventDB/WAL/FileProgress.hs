-- | Synchronized logical progress for one physical WAL file.
module ConventDB.WAL.FileProgress
    ( Progress
    , Kind (..)
    , Phase (..)
    , Range (..)
    , Snapshot (..)
    , new
    , newWithHeader
    , register
    , registerRange
    , written
    , synced
    , failed
    , snapshot
    ) where

import Control.Concurrent.STM (STM, TVar)
import Control.Concurrent.STM qualified as STM
import Control.Monad (unless, when)
import ConventDB.WSID (WSID)
import Data.Maybe (fromMaybe, isJust)
import Data.Word (Word64)

data Kind = Header | Records | Seal deriving (Eq, Show)
data Phase = InFlight | Written | Synced | Failed !String deriving (Eq, Show)
data Range = Range
    { rangeStart :: !Word64
    , rangeEnd :: !Word64
    , rangeFirstWSID :: !(Maybe WSID)
    , rangeWSID :: !(Maybe WSID)
    , rangeKind :: !Kind
    , rangePhase :: !Phase
    }
    deriving (Eq, Show)
data Snapshot = Snapshot
    { headerPredecessor :: !WSID
    , assignedPosition :: !Word64
    , writtenPosition :: !Word64
    , durablePosition :: !Word64
    , writtenWSID :: !WSID
    , durableWSID :: !WSID
    , headerPhase :: !Phase
    , sealPhase :: !(Maybe Phase)
    , ranges :: ![Range]
    }
    deriving (Eq, Show)
newtype Progress = Progress (TVar Snapshot)

-- | Recovered progress starts at its validated, already synchronized offset.
new :: Word64 -> WSID -> Phase -> Maybe Phase -> STM Progress
new offset frontier = newWithHeader offset frontier frontier

newWithHeader :: Word64 -> WSID -> WSID -> Phase -> Maybe Phase -> STM Progress
newWithHeader offset predecessor frontier header seal = Progress <$> STM.newTVar (Snapshot predecessor offset offset offset frontier frontier header seal [])

-- | Registration is contiguous and prevents overlapping or overflowing ranges.
register :: Progress -> Word64 -> Word64 -> Maybe WSID -> Kind -> STM ()
register progress start lengthBytes wsid = registerRange progress start lengthBytes ((\w -> (w, w)) <$> wsid)

registerRange :: Progress -> Word64 -> Word64 -> Maybe (WSID, WSID) -> Kind -> STM ()
registerRange (Progress state) start lengthBytes wsids kind = do
    s <- STM.readTVar state
    when (lengthBytes == 0 || start /= assignedPosition s || toInteger start + toInteger lengthBytes > toInteger (maxBound :: Word64)) $
        STM.throwSTM (userError "invalid WAL file range")
    when (isJust (sealPhase s)) (STM.throwSTM (userError "WAL file already sealed"))
    case wsids of
        Just (first, lastWSID) -> when (first > lastWSID) (STM.throwSTM (userError "invalid WAL WSID range"))
        Nothing -> pure ()
    let end = start + lengthBytes
        r = Range start end (fst <$> wsids) (snd <$> wsids) kind InFlight
        header = if kind == Header then InFlight else headerPhase s
        seal = if kind == Seal then Just InFlight else Nothing
    STM.writeTVar state s {assignedPosition = end, headerPhase = header, sealPhase = seal, ranges = ranges s ++ [r]}

written :: Progress -> Word64 -> STM ()
written p start = advance p start InFlight Written

synced :: Progress -> Word64 -> STM ()
synced p start = advance p start Written Synced

advance :: Progress -> Word64 -> Phase -> Phase -> STM ()
advance (Progress state) start expected target = do
    s <- STM.readTVar state
    let (before, matching) = break ((== start) . rangeStart) (ranges s)
    case matching of
        [] -> STM.throwSTM (userError "unknown WAL file range")
        r : after -> do
            unless (rangePhase r == expected) (STM.throwSTM (userError "invalid WAL file progress transition"))
            let position = if target == Written then writtenPosition s else durablePosition s
            unless (rangeStart r == position) (STM.throwSTM (userError "noncontiguous WAL file completion"))
            let newRange = r {rangePhase = target}
                header = if rangeKind r == Header then target else headerPhase s
                seal = if rangeKind r == Seal then Just target else sealPhase s
                frontier old = fromMaybe old (rangeWSID r)
                updated =
                    if target == Written
                        then s {writtenPosition = rangeEnd r, writtenWSID = frontier (writtenWSID s)}
                        else s {durablePosition = rangeEnd r, durableWSID = frontier (durableWSID s)}
            let remaining = if target == Synced then before ++ after else before ++ newRange : after
            STM.writeTVar state updated {headerPhase = header, sealPhase = seal, ranges = remaining}

snapshot :: Progress -> STM Snapshot
snapshot (Progress state) = STM.readTVar state

-- | Keep the failed range and its diagnostic available for terminal inspection.
failed :: Progress -> Word64 -> String -> STM ()
failed (Progress state) start diagnostic = do
    s <- STM.readTVar state
    let (before, matching) = break ((== start) . rangeStart) (ranges s)
    case matching of
        [] -> STM.throwSTM (userError "unknown failed WAL file range")
        r : after -> do
            let phase = Failed diagnostic
                header = if rangeKind r == Header then phase else headerPhase s
                seal = if rangeKind r == Seal then Just phase else sealPhase s
            STM.writeTVar state s {headerPhase = header, sealPhase = seal, ranges = before ++ r {rangePhase = phase} : after}
