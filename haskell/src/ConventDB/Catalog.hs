-- | Pure admitted catalog. The caller serializes turns and installs successful plans.
module ConventDB.Catalog
    ( Root
    , Plan
    , ReuseEvidence (..)
    , empty
    , recover
    , metaPage
    , pages
    , retainedLookup
    , enumerate
    , lookupVisible
    , enableReuse
    , prepareCreate
    , prepareDelete
    , materialize
    ) where

import Control.Monad (when)
import ConventDB.Catalog.Page (Descriptor (Descriptor, descriptorCreation, descriptorState, descriptorSuid), DescriptorPage, MetaPage, SlotState (Active, Tombstone))
import ConventDB.Catalog.Page qualified as Page
import ConventDB.Storage.Content (CatalogCreate (CatalogCreate), CatalogDelete (CatalogDelete), Content (Create, Delete))
import ConventDB.Storage.Content qualified as Content
import ConventDB.WSID (WSID)
import Data.Bits (clearBit, setBit, testBit)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.List (foldl')
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe)
import Data.Set (Set)
import Data.Set qualified as Set
import Data.Word (Word32, Word64)

type Location = (Word64, Int)
data Root = Root
    { rootMeta :: !MetaPage
    , rootPages :: !(Map Word64 DescriptorPage)
    , rootIndex :: !(Map Word64 Location)
    , rootFree :: !(Map Word64 Word64)
    , rootReusable :: !(Set Location)
    }
    deriving (Eq, Show)

data Plan = CreatePlan !Root !Word64 !Word32 !Word32 !ByteString !Location !Bool | DeletePlan !Root !Word64 !Location

data ReuseEvidence = ReuseEvidence
    { durableTombstone :: !Bool
    , persistedFrontier :: !WSID
    , exclusiveRemovalDurable :: !Bool
    }

metaPage :: Root -> MetaPage
metaPage = rootMeta

pages :: Root -> [DescriptorPage]
pages = Map.elems . rootPages

empty :: Either String Root
empty = do
    meta <- Page.newMeta 2
    page <- Page.newDescriptorPage 1
    recover meta [page]

recover :: MetaPage -> [DescriptorPage] -> Either String Root
recover meta pageList = do
    let count = Page.allocatedPages meta
    when (toInteger (length pageList) /= toInteger count - 1) (Left "descriptor page count mismatch")
    when (map Page.pageId pageList /= [1 .. count - 1]) (Left "descriptor pages out of order")
    (index, free) <- foldl' scanPage (Right (Map.empty, Map.empty)) pageList
    pure (Root meta (Map.fromList [(Page.pageId p, p) | p <- pageList]) index free Set.empty)
  where
    scanPage accumulated page = do
        (index, free) <- accumulated
        (index', mask) <- foldl' (scanSlot (Page.pageId page)) (Right (index, 0)) (zip [0 ..] (Page.descriptors page))
        pure (index', Map.insert (Page.pageId page) mask free)
    scanSlot pid accumulated (slot, entry) = do
        (index, mask) <- accumulated
        case entry of
            Nothing -> Right (index, setBit mask slot)
            Just descriptor ->
                if Map.member (descriptorSuid descriptor) index
                    then Left "duplicate resident SUID"
                    else Right (Map.insert (descriptorSuid descriptor) (pid, slot) index, mask)

at :: Root -> Location -> Maybe Descriptor
at root (pid, slot) = do
    page <- Map.lookup pid (rootPages root)
    case drop slot (Page.descriptors page) of
        descriptor : _ -> descriptor
        [] -> Nothing

retainedLookup :: Word64 -> Root -> Maybe Descriptor
retainedLookup suid root = Map.lookup suid (rootIndex root) >>= at root

-- The frontier supplied by the caller includes both WAL durability and unit readiness.
enumerate :: WSID -> Root -> [Descriptor]
enumerate frontier root = foldr project [] (Map.keys (rootIndex root))
  where
    project suid rest = case retainedLookup suid root of
        Just d | descriptorCreation d <= frontier -> case descriptorState d of
            Active -> d : rest
            Tombstone deletion | deletion > frontier -> d {descriptorState = Active} : rest
            _ -> rest
        _ -> rest

{- | Pure root projection. The caller must also check the authoritative DELETE
gate at the synchronization boundary: the success hook can close it before
the new root is installed. Previously protected reads may complete.
-}
lookupVisible :: Word64 -> WSID -> Root -> Root -> Maybe Descriptor
lookupVisible suid frontier snapshot current = do
    admitted <- retainedLookup suid current
    case descriptorState admitted of
        Tombstone _ -> Nothing
        Active -> do
            descriptor <- retainedLookup suid snapshot
            if descriptorCreation descriptor > frontier
                then Nothing
                else case descriptorState descriptor of
                    Active -> Just descriptor
                    Tombstone deletion | deletion > frontier -> Just descriptor {descriptorState = Active}
                    Tombstone _ -> Nothing

enableReuse :: Word64 -> WSID -> ReuseEvidence -> Root -> Either String Root
enableReuse suid deletion evidence root = do
    location <- maybe (Left "identity not resident") Right (Map.lookup suid (rootIndex root))
    descriptor <- maybe (Left "missing resident descriptor") Right (at root location)
    case descriptorState descriptor of
        Tombstone actual
            | actual == deletion && durableTombstone evidence && persistedFrontier evidence >= actual && exclusiveRemovalDurable evidence ->
                Right root {rootReusable = Set.insert location (rootReusable root)}
        _ -> Left "reuse prerequisites not met or stale cleanup"

prepareCreate :: Word64 -> Word32 -> Word32 -> ByteString -> Root -> Either String Plan
prepareCreate suid typ version payload root
    | Map.member suid (rootIndex root) = Left "duplicate resident SUID"
    | (typ, version) /= (1, 1) && (typ, version) /= (2, 1) = Left "unknown storage type or version"
    | toInteger (ByteString.length payload) + 4102 > toInteger (maxBound :: Word32) = Left "payload too large"
    | otherwise = case available of
        location : _ -> Right (CreatePlan root suid typ version payload location False)
        [] -> do
            when (toInteger (ByteString.length payload) + 8198 > toInteger (maxBound :: Word32)) (Left "payload too large for growth record")
            let pid = Page.allocatedPages (rootMeta root)
            _ <- Page.newDescriptorPage pid
            _ <- Page.newMeta (pid + 1)
            Right (CreatePlan root suid typ version payload (pid, 0) True)
  where
    free = [(pid, slot) | (pid, mask) <- Map.toAscList (rootFree root), slot <- [0 .. 62], testBit mask slot]
    available = free ++ Set.toAscList (rootReusable root)

prepareDelete :: Word64 -> Root -> Either String Plan
prepareDelete suid root = do
    location <- maybe (Left "not found") Right (Map.lookup suid (rootIndex root))
    d <- maybe (Left "not found") Right (at root location)
    case descriptorState d of
        Active -> Right (DeletePlan root suid location)
        Tombstone _ -> Left "not found"

-- Serialize every root mutation, including enableReuse, from preparation through
-- installation or discard. Never install a successor of a stale root. After a
-- capacity wait discard the plan and prepare again against the latest root.
-- The same plan may be evaluated repeatedly. Install only after WAL acceptance.
materialize :: WSID -> Plan -> Either String (ByteString, Root, Content)
materialize wsid plan = case plan of
    CreatePlan root suid typ version payload location@(pid, slot) grow -> do
        page <- if grow then Page.newDescriptorPage pid else maybe (Left "missing page") Right (Map.lookup pid (rootPages root))
        updated <- Page.putDescriptor slot (Descriptor suid typ version wsid Active) page
        meta <- if grow then Just <$> Page.newMeta (pid + 1) else Right Nothing
        let content = Create (CatalogCreate slot updated meta) payload
        bytes <- Content.encode suid wsid content
        next <- install root location updated meta
        pure (bytes, next, content)
    DeletePlan root suid location@(pid, slot) -> do
        descriptor <- maybe (Left "not found") Right (retainedLookup suid root)
        page <- maybe (Left "missing page") Right (Map.lookup pid (rootPages root))
        updated <- Page.putDescriptor slot (descriptor {descriptorState = Tombstone wsid}) page
        let content = Delete (CatalogDelete slot updated)
        bytes <- Content.encode suid wsid content
        next <- install root location updated Nothing
        pure (bytes, next, content)

install :: Root -> Location -> DescriptorPage -> Maybe MetaPage -> Either String Root
install root location@(pid, slot) updated meta = do
    descriptor <- case drop slot (Page.descriptors updated) of
        Just value : _ -> Right value
        _ -> Left "installed slot is not occupied"
    let previous = at root location
        indexWithoutPrevious = maybe (rootIndex root) (\old -> Map.delete (descriptorSuid old) (rootIndex root)) previous
        freeMask = Map.findWithDefault (maxBound `div` 2) pid (rootFree root)
    pure
        root
            { rootMeta = fromMaybe (rootMeta root) meta
            , rootPages = Map.insert pid updated (rootPages root)
            , rootIndex = Map.insert (descriptorSuid descriptor) location indexWithoutPrevious
            , rootFree = Map.insert pid (clearBit freeMask slot) (rootFree root)
            , rootReusable = Set.delete location (rootReusable root)
            }
