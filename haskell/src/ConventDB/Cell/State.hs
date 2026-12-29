-- | Pure Cell state transitions. The caller serializes all operations for an identity.
module ConventDB.Cell.State
    ( State
    , Plan
    , Error (..)
    , ReadResult (..)
    , initial
    , restore
    , readSnapshot
    , prepareWrite
    , prepareOverwrite
    , planContent
    , commit
    , closeGate
    , publish
    , selectInstall
    , completeInstall
    , failInstall
    , reportable
    ) where

import ConventDB.Cell.Codec qualified as Codec
import ConventDB.Cell.Recovery (Reconstructed)
import ConventDB.Cell.Recovery qualified as Recovery
import ConventDB.Cell.Types (Binding (Binding), Change (Change), Snapshot (Snapshot))
import ConventDB.Storage.Content (Codec (encodeValue), Content (Data), StorageCodecs (changeCodec))
import ConventDB.Storage.Content qualified as Content
import ConventDB.WSID (WSID)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Maybe (isJust)
import Data.Word (Word64)

data Error = Deleted | Unavailable | TooLarge | VersionMismatch | VersionExhausted | InvalidOrder | InstallInFlight | InvalidCompletion deriving (Eq, Show)
data ReadResult = ReadSnapshot !Snapshot | ReadDeleted | ReadUnavailable deriving (Eq, Show)
data Plan = Plan !Binding !Word64 !Snapshot !ByteString deriving (Eq, Show)
data State = State
    { binding :: !Binding
    , readable :: !(Maybe (Maybe WSID, Snapshot))
    , headSnapshot :: !Snapshot
    , pending :: ![(WSID, Snapshot)]
    , deletedAt :: !(Maybe WSID)
    , inflight :: !(Maybe (WSID, Snapshot))
    , completed :: !(Maybe WSID)
    , createComplete :: !Bool
    , lastAdmission :: !WSID
    }
    deriving (Eq, Show)

initial :: Binding -> WSID -> ByteString -> Either Error State
initial bound@(Binding _ _ creation) wsid bytes
    | wsid /= creation = Left InvalidOrder
    | ByteString.length bytes > 65536 = Left TooLarge
    | otherwise =
        let value = Snapshot 0 (ByteString.copy bytes)
         in Right (State bound Nothing value [(wsid, value)] Nothing Nothing Nothing False wsid)

-- The result comes from protected, validated WAL inputs.
restore :: Binding -> Maybe WSID -> Bool -> Reconstructed -> Either Error State
restore bound persisted catalogDone rebuilt
    | bound /= Recovery.reconstructedBinding rebuilt = Left InvalidOrder
    | maybe False (> Recovery.reconstructedLastAdmission rebuilt) persisted = Left InvalidOrder
    | otherwise =
        Right $
            State
                bound
                (Recovery.reconstructedReadable rebuilt)
                (Recovery.reconstructedHead rebuilt)
                (Recovery.reconstructedPending rebuilt)
                (Recovery.reconstructedCutoff rebuilt)
                Nothing
                persisted
                catalogDone
                (Recovery.reconstructedLastAdmission rebuilt)

readSnapshot :: State -> ReadResult
readSnapshot state = case deletedAt state of
    Just _ -> ReadDeleted
    Nothing -> maybe ReadUnavailable (ReadSnapshot . snd) (readable state)

prepareWrite :: Word64 -> ByteString -> State -> Either Error Plan
prepareWrite expected = prepare (Just expected)

prepareOverwrite :: ByteString -> State -> Either Error Plan
prepareOverwrite = prepare Nothing

prepare :: Maybe Word64 -> ByteString -> State -> Either Error Plan
prepare expected bytes state = do
    case deletedAt state of
        Just _ -> Left Deleted
        Nothing -> Right ()
    if ByteString.length bytes > 65536 then Left TooLarge else Right ()
    let Snapshot version _ = headSnapshot state
    case expected of
        Just wanted | wanted /= version -> Left VersionMismatch
        _ -> Right ()
    if version == maxBound then Left VersionExhausted else Right ()
    let Binding _ suid creation = binding state
        value = Snapshot (version + 1) (ByteString.copy bytes)
        body = encodeValue (changeCodec (Codec.codecs creation)) (Change creation value)
    content <- either (const (Left TooLarge)) Right (Content.encode suid creation (Data body))
    pure (Plan (binding state) version value content)

planContent :: Plan -> ByteString
planContent (Plan _ _ _ content) = content

{- | Commit immediately after successful WAL submission while still holding the
turn. An error here indicates an internal or reconstruction failure; an
already admitted write cannot become an ordinary rejection.
-}
commit :: WSID -> Plan -> State -> Either Error State
commit wsid (Plan bound previous value _) state = do
    let Snapshot current _ = headSnapshot state
    if isJust (deletedAt state) || bound /= binding state || previous /= current || wsid <= lastAdmission state
        then Left InvalidOrder
        else Right state {headSnapshot = value, pending = pending state ++ [(wsid, value)], lastAdmission = wsid}

closeGate :: WSID -> State -> Either Error State
closeGate wsid state =
    if isJust (deletedAt state) || wsid <= lastAdmission state
        then Left InvalidOrder
        else Right state {deletedAt = Just wsid}

-- The supplied boundary includes WAL durability and lifecycle ordering.
publish :: WSID -> State -> State
publish boundary state = case span ((<= boundary) . fst) (pending state) of
    ([], _) -> state
    (ready, remaining) -> state {readable = Just (let (w, v) = last ready in (Just w, v)), pending = remaining}

selectInstall :: State -> Either Error (Maybe ((WSID, Snapshot), State))
selectInstall state = case inflight state of
    Just _ -> Left InstallInFlight
    Nothing -> case readable state of
        Nothing -> Right Nothing
        Just (Nothing, _) -> Right Nothing
        Just (Just wsid, value)
            | maybe False (>= wsid) (completed state) -> Right Nothing
            | otherwise -> let item = (wsid, value) in Right (Just (item, state {inflight = Just item}))

completeInstall :: WSID -> State -> Either Error State
completeInstall wsid state = case inflight state of
    Just (actual, _)
        | actual == wsid && maybe True (< wsid) (completed state) ->
            Right state {inflight = Nothing, completed = Just wsid}
    _ -> Left InvalidCompletion

{- | Clear bookkeeping only for a safely aborted job or isolated recovery/test
bookkeeping. Required or uncertain persistence failure requires the database
supervisor to stop execution; this function does not authorize live retry.
-}
failInstall :: WSID -> State -> Either Error State
failInstall wsid state = case inflight state of
    Just (actual, _) | actual == wsid -> Right state {inflight = Nothing}
    _ -> Left InvalidCompletion

-- The catalog caller controls when CREATE is durably complete.
reportable :: Bool -> State -> (Maybe WSID, State)
reportable catalogDone state =
    let updated = state {createComplete = createComplete state || catalogDone}
     in (if createComplete updated then completed updated else Nothing, updated)
