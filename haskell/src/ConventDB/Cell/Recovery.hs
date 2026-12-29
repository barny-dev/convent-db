-- | Pure startup redo and runtime overlay reconstruction.
module ConventDB.Cell.Recovery
    ( Event (..)
    , Reconstructed
    , reconstructedBinding
    , reconstructedReadable
    , reconstructedPending
    , reconstructedHead
    , reconstructedCutoff
    , reconstructedLastAdmission
    , startup
    , runtime
    ) where

import Control.Monad (foldM, when)
import ConventDB.Cell.Types (Binding (Binding), Change (Change), Snapshot (Snapshot))
import ConventDB.WSID (WSID)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString

data Event = Create !WSID !ByteString | Data !WSID !Change | Delete !WSID deriving (Eq, Show)
data Reconstructed = Reconstructed
    { reconstructedBinding :: !Binding
    , reconstructedReadable :: !(Maybe (Maybe WSID, Snapshot))
    , reconstructedPending :: ![(WSID, Snapshot)]
    , reconstructedHead :: !Snapshot
    , reconstructedCutoff :: !(Maybe WSID)
    , reconstructedLastAdmission :: !WSID
    }
    deriving (Eq, Show)

eventWsid :: Event -> WSID
eventWsid (Create w _) = w
eventWsid (Data w _) = w
eventWsid (Delete w) = w

validate :: Binding -> [Event] -> Either String [Event]
validate (Binding _ _ creation) = fmap reverse . foldM step []
  where
    step prev e = do
        case e of
            Create w bytes -> do
                when (w /= creation || ByteString.length bytes > 65536) (Left "invalid Cell CREATE")
            Data _ (Change c (Snapshot _ bytes)) -> do
                when (c /= creation || ByteString.length bytes > 65536) (Left "invalid Cell DATA")
            Delete _ -> pure ()
        when (eventWsid e < creation) (Left "event precedes CREATE")
        case prev of
            x : _
                | eventWsid e < eventWsid x -> Left "events out of order"
                | eventWsid e == eventWsid x && e /= x -> Left "conflicting events at WSID"
                | e == x -> Right prev
                | isDelete x -> Left "event after Cell DELETE"
            _ -> Right (e : prev)

-- A supplied complete after-image supersedes even a damaged or absent file.
startup :: Binding -> Maybe Snapshot -> [Event] -> Either String Snapshot
startup bound baseline events = do
    valid <- validate bound events
    result <- foldM apply baseline valid
    maybe (Left "no valid Cell state or redo image") Right result
  where
    apply _ (Create _ bytes) = Right (Just (Snapshot 0 (ByteString.copy bytes)))
    apply _ (Data _ (Change _ snapshot)) = Right (Just snapshot)
    apply current (Delete _) = Right current

-- The caller keeps reads blocked until a lost readable pair is restored and
-- eligible publication has caught up through the previously available state.
-- It retains the DELETE cutoff even when DELETE is absent from the input.
-- applied-through is unknown for a lazily loaded file. Only in this runtime
-- path, versions at or below that file version are already represented.
runtime :: Binding -> Maybe (Maybe WSID, Snapshot) -> WSID -> WSID -> Maybe WSID -> [Event] -> Either String Reconstructed
runtime bound baseline durable admitted cutoff events = do
    valid <- validate bound events
    when (any (\event -> not (isDelete event) && eventWsid event > admitted) valid) (Left "event exceeds admission bound")
    let capturedDeletes = [w | Delete w <- valid]
    actualCutoff <- case (cutoff, capturedDeletes) of
        (Nothing, []) -> Right Nothing
        (Just w, []) -> Right (Just w)
        (Nothing, [w]) -> Right (Just w)
        (Just expected, [w]) | expected == w -> Right (Just w)
        _ -> Left "conflicting Cell deletion cutoff"
    when (maybe False (\w -> any (\event -> not (isDelete event) && eventWsid event >= w) valid) actualCutoff) (Left "Cell change is at or after deletion")
    (visible, pending, headValue) <- foldM apply (baseline, [], snd <$> baseline) valid
    finalHead <- maybe (Left "no Cell state for admitted head") Right headValue
    case visible of
        Nothing -> Left "no durable readable baseline"
        Just _ -> Right (Reconstructed bound visible pending finalHead actualCutoff admitted)
  where
    apply (visible, pending, current) e = case e of
        Delete _ -> Right (visible, pending, current)
        Create w bytes -> consume visible pending current w (Snapshot 0 (ByteString.copy bytes))
        Data w (Change _ snapshot) -> consume visible pending current w snapshot
    consume visible pending current w snapshot = do
        let represented = case visible of
                Just (Just applied, _) -> w <= applied
                Just (Nothing, Snapshot version _) -> let Snapshot next _ = snapshot in next <= version
                Nothing -> False
        if represented
            then Right (visible, pending, current)
            else do
                let Snapshot nextVersion _ = snapshot
                case current of
                    Just (Snapshot previousVersion _) | nextVersion <= previousVersion -> Left "Cell version does not advance"
                    _ -> Right ()
                if w <= durable && absent visible
                    then Right (Just (Just w, snapshot), pending, Just snapshot)
                    else Right (visible, pending ++ [(w, snapshot)], Just snapshot)

absent :: Maybe a -> Bool
absent Nothing = True
absent (Just _) = False

isDelete :: Event -> Bool
isDelete (Delete _) = True
isDelete _ = False
