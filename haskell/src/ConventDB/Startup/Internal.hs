-- | Exclusive, startup-only creation and recovery of Cell databases.
module ConventDB.Startup.Internal
    ( StartupError (..)
    , Summary (..)
    , create
    , open
    , withCreate
    , withOpen
    , withCreateProtected
    , withOpenProtected
    ) where

import Control.Concurrent.STM qualified as STM
import Control.Exception (Exception, catch, finally, throwIO)
import Control.Monad (foldM, foldM_, unless, when)
import ConventDB.Catalog (Root)
import ConventDB.Catalog qualified as Catalog
import ConventDB.Catalog.Page (Descriptor (descriptorCreation, descriptorState, descriptorSuid, descriptorType, descriptorVersion), SlotState (Active, Tombstone))
import ConventDB.Catalog.Page qualified as Page
import ConventDB.Catalog.Store qualified as CatalogStore
import ConventDB.Cell qualified as Cell
import ConventDB.FS (FS, FSError (LockUnavailable), FSException, Offset (Offset), OpenMode (OpenOrCreate), Path, Size (Size))
import ConventDB.FS qualified as FS
import ConventDB.Metadata (DatabaseIdentity)
import ConventDB.Metadata qualified as Metadata
import ConventDB.Service qualified as Service
import ConventDB.Storage.Content (CatalogCreate (CatalogCreate), CatalogDelete (CatalogDelete), Content (Create, Data, Delete))
import ConventDB.Storage.Content qualified as Content
import ConventDB.WAL qualified as WAL
import ConventDB.WSID (WSID)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.IORef qualified as IORef
import Data.List (isPrefixOf)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (isJust)
import Data.Set qualified as Set
import Data.Word (Word64)

data StartupError = DatabaseInUse | DatabaseAlreadyExists | StartupError String deriving (Eq, Show)
instance Exception StartupError

data Summary = Summary
    { databaseIdentity :: !DatabaseIdentity
    , catalog :: !Root
    , persisted :: !WSID
    }

component :: String -> FS.FileName
component = either error id . FS.fileName

atRoot :: String -> Path
atRoot name = FS.root FS.</> component name

validate :: Either String a -> IO a
validate = either (throwIO . StartupError) pure

withOwnership :: FS f -> IO ByteString -> IO () -> IO a -> IO a
withOwnership fs pid beforeRelease action = FS.withFile fs (atRoot "db.lock") OpenOrCreate $ \lock ->
    ( do
        FS.lockExclusive fs lock `catch` lockError
        bytes <- pid
        FS.setFileSize fs lock (Size 0)
        FS.writeAt fs lock (Offset 0) bytes
        action
    )
        `finally` beforeRelease
  where
    lockError e
        | FS.fsError e == LockUnavailable = throwIO DatabaseInUse
        | otherwise = throwIO (e :: FSException)

-- The root and its parent directory entry must already be durable. The WAL
-- directory is supplied on every invocation and must be the same on reopen.
create :: FS f -> Path -> WAL.Config -> IO ByteString -> IO ByteString -> IO Summary
create fs walDir config pid identitySource = withCreate fs walDir config pid identitySource (\summary _ -> pure summary)

withCreate :: FS f -> Path -> WAL.Config -> IO ByteString -> IO ByteString -> (Summary -> Service.Service WAL.WAL -> IO a) -> IO a
withCreate fs walDir config pid identitySource = withCreateProtected fs walDir config pid identitySource (pure ())

withCreateProtected :: FS f -> Path -> WAL.Config -> IO ByteString -> IO ByteString -> IO () -> (Summary -> Service.Service WAL.WAL -> IO a) -> IO a
withCreateProtected fs walDir config pid identitySource beforeRelease use = withOwnership fs pid beforeRelease $ do
    validateWalDirectory walDir
    names <- FS.listDirectory fs FS.root
    when (component "bootstrap.dat" `elem` names) $ do
        _ <- Metadata.readBootstrap fs
        throwIO DatabaseAlreadyExists
    unless (names == [component "db.lock"]) (throwIO (StartupError "incomplete database creation"))
    ident <- identitySource >>= either throwIO pure . Metadata.identity
    CatalogStore.initialize fs
    FS.createDirectory fs (atRoot "su")
    foldM_ (\parent name -> let child = parent FS.</> name in FS.createDirectory fs child >> pure child) FS.root (FS.pathComponents walDir)
    Metadata.createReclamation fs
    FS.syncDirectory fs FS.root
    Metadata.installBootstrap fs ident
    (summary, service) <- recover fs walDir config ident
    use summary service

open :: FS f -> Path -> WAL.Config -> IO ByteString -> IO Summary
open fs walDir config pid = withOpen fs walDir config pid (\summary _ -> pure summary)

withOpen :: FS f -> Path -> WAL.Config -> IO ByteString -> (Summary -> Service.Service WAL.WAL -> IO a) -> IO a
withOpen fs walDir config pid = withOpenProtected fs walDir config pid (pure ())

withOpenProtected :: FS f -> Path -> WAL.Config -> IO ByteString -> IO () -> (Summary -> Service.Service WAL.WAL -> IO a) -> IO a
withOpenProtected fs walDir config pid beforeRelease use = withOwnership fs pid beforeRelease $ do
    validateWalDirectory walDir
    ident <- Metadata.readBootstrap fs
    (summary, service) <- recover fs walDir config ident
    use summary service

-- Keep the dedicated WAL tree separate from database-owned structures.
validateWalDirectory :: Path -> IO ()
validateWalDirectory directory = case FS.pathComponents directory of
    [] -> throwIO (StartupError "WAL directory must not be the database root")
    first : _ ->
        when (FS.fileNameString first `elem` ["db.lock", "catalog", "su", "bootstrap.dat", "reclamation.dat"] || any (`isPrefixOf` FS.fileNameString first) ["bootstrap.dat.tmp.", "reclamation.dat.tmp."]) $
            throwIO (StartupError "WAL directory overlaps a database structure")

data Event = Initial !WSID !ByteString | Update !WSID !ByteString | Removal !WSID

data History = History !(Maybe Descriptor) ![Event]

data Replay = Replay !(Map Word64 History) !(Maybe Root)

sameBinding :: Descriptor -> Descriptor -> Bool
sameBinding a b = descriptorSuid a == descriptorSuid b && descriptorType a == descriptorType b && descriptorVersion a == descriptorVersion b && descriptorCreation a == descriptorCreation b

target :: Int -> Page.DescriptorPage -> IO Descriptor
target slot page = case drop slot (Page.descriptors page) of
    Just d : _ -> pure d
    _ -> throwIO (StartupError "missing lifecycle target")

insertEvent :: Word64 -> Maybe Descriptor -> Event -> Map Word64 History -> IO (Map Word64 History)
insertEvent suid descriptor event histories = do
    let History old events = Map.findWithDefault (History Nothing []) suid histories
    case (old, descriptor) of
        (Just a, Just b) | not (sameBinding a b) -> throwIO (StartupError "contradictory lifecycle binding")
        _ -> pure ()
    pure (Map.insert suid (History (if isJust descriptor then descriptor else old) (event : events)) histories)

recover :: FS f -> Path -> WAL.Config -> DatabaseIdentity -> IO (Summary, Service.Service WAL.WAL)
recover fs walDir config ident = do
    -- These checks distinguish absent required roots from repairable Cell files.
    _ <- FS.listDirectory fs (atRoot "catalog")
    _ <- FS.listDirectory fs (atRoot "su")
    _ <- FS.listDirectory fs walDir
    state <- IORef.newIORef (Replay Map.empty Nothing)
    let apply (WAL.RecoveredRecord wsid suid bytes) = do
            content <- validate (Content.decode suid wsid bytes)
            (binding, event) <- case content of
                Create (CatalogCreate slot page _) payload -> do
                    d <- target slot page
                    CatalogStore.writeLifecycle fs suid wsid content
                    pure (Just d, Initial wsid (ByteString.copy payload))
                Delete (CatalogDelete slot page) -> do
                    d <- target slot page
                    CatalogStore.writeLifecycle fs suid wsid content
                    pure (Just d, Removal wsid)
                Data payload -> pure (Nothing, Update wsid (ByteString.copy payload))
            Replay histories completed <- IORef.readIORef state
            next <- insertEvent suid binding event histories
            IORef.writeIORef state (Replay next completed)
        barrier affected = do
            Replay histories _ <- IORef.readIORef state
            unless (Set.fromList affected == Map.keysSet histories) (throwIO (StartupError "WAL affected set mismatch"))
            root <- CatalogStore.load fs
            mapM_ (restoreUnit fs ident root) (Map.toAscList histories)
            IORef.writeIORef state (Replay histories (Just root))
    service <- WAL.start fs walDir config apply barrier
    Replay histories completed <- IORef.readIORef state
    root <- case (Map.null histories, completed) of
        (True, Nothing) -> CatalogStore.load fs
        (False, Just root') -> pure root'
        _ -> throwIO (StartupError "missing or unexpected recovery barrier")
    frontier <- STM.atomically (WAL.readPersisted (Service.handle service))
    cleaned <- cleanup fs ident frontier root
    pure (Summary ident cleaned frontier, service)

restoreUnit :: FS f -> DatabaseIdentity -> Root -> (Word64, History) -> IO ()
restoreUnit fs ident root (suid, History captured reversedEvents) = do
    let current = Catalog.retainedLookup suid root
        events = reverse reversedEvents
    descriptor <- case (captured, current) of
        (Just old, Just now) | sameBinding old now -> pure now
        (Just _, Just _) -> throwIO (StartupError "catalog binding changed during replay")
        (Nothing, Just now) -> pure now
        _ -> throwIO (StartupError "missing catalog binding")
    case (current, reverse events) of
        (Just d, Removal w : _) -> unless (descriptorState d == Tombstone w) (throwIO (StartupError "DELETE disagrees with catalog"))
        (Just d, _) | descriptorState d /= Active -> throwIO (StartupError "unexpected tombstone in captured history")
        _ -> pure ()
    bound <- validate (Cell.binding ident descriptor)
    decoded <- mapM (decodeEvent descriptor) events
    let hasImage = any isImage events
    baseline <- if hasImage then pure Nothing else Just <$> Cell.open fs bound
    snapshot <- validate (Cell.startup bound baseline decoded)
    when hasImage (Cell.install fs bound snapshot)
  where
    isImage (Initial _ _) = True
    isImage (Update _ _) = True
    isImage _ = False
    decodeEvent descriptor event = case event of
        Initial w bytes -> do
            payload <- validate (Content.decodeTypedCreate (Cell.codecs (descriptorCreation descriptor)) bytes)
            pure (Cell.Create w (Cell.createBytes payload))
        Update w bytes -> Cell.Data w <$> validate (Content.decodeTypedData (Cell.codecs (descriptorCreation descriptor)) bytes)
        Removal w -> pure (Cell.Delete w)

cleanup :: FS f -> DatabaseIdentity -> WSID -> Root -> IO Root
cleanup fs ident frontier root = foldM step root descriptors
  where
    descriptors = [d | page <- Catalog.pages root, Just d <- Page.descriptors page]
    step current descriptor = case descriptorState descriptor of
        Tombstone deletion | deletion <= frontier && descriptorType descriptor == 1 && descriptorVersion descriptor == 1 -> do
            bound <- validate (Cell.binding ident descriptor)
            Cell.remove fs bound deletion frontier True True
            validate (Catalog.enableReuse (descriptorSuid descriptor) deletion (Catalog.ReuseEvidence True frontier True) current)
        _ -> pure current
