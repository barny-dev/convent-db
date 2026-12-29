-- | Deterministic call-boundary faults and crash recovery for tests.
module ConventDB.FS.Simulated
    ( SimFile
    , SimControl
    , CrashKind (..)
    , Fault (..)
    , SimCrash (..)
    , newSimulatedFS
    , injectFault
    , restart
    ) where

import Control.Concurrent.MVar (MVar)
import Control.Concurrent.MVar qualified as MVar
import Control.Exception (Exception, throwIO)
import Control.Monad (unless, when)
import ConventDB.FS
    ( FS (FS)
    , FSError
        ( AlreadyExists
        , InvalidArgument
        , LockUnavailable
        , NotFound
        , OtherIOError
        , PermissionDenied
        )
    , FSException (FSException)
    , FileName
    , Offset (Offset)
    , OpenMode (CreateNew, ReadOnly, ReadWrite)
    , Path
    , Size (Size)
    )
import ConventDB.FS qualified as FS
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Set (Set)
import Data.Set qualified as Set
import Data.Word (Word64)

data CrashKind = ProcessCrash | PowerLoss deriving (Eq, Show)
data Fault = Fail FSError | CrashBefore CrashKind | CrashAfter CrashKind deriving (Eq, Show)
newtype SimCrash = SimCrash CrashKind deriving (Show)
instance Exception SimCrash

data SimFile = SimFile Int Int deriving (Eq, Show)
data Node = Node {volatileBytes :: ByteString, durableBytes :: ByteString}
data State = State
    { names :: Map Path Int
    , directories :: Set Path
    , nodes :: Map Int Node
    , handles :: Map Int (Int, OpenMode)
    , locks :: Map Int Int
    , nextNode :: Int
    , nextHandle :: Int
    , epoch :: Int
    , crashed :: Bool
    , fault :: Maybe (String, Int, Fault)
    }
newtype SimControl = SimControl (MVar State)

data Outcome a = Success a | Failure FSException | Crashed CrashKind

newSimulatedFS :: IO (FS SimFile, SimControl)
newSimulatedFS = do
    state <- MVar.newMVar (State Map.empty (Set.singleton FS.root) Map.empty Map.empty Map.empty 0 0 0 False Nothing)
    let control = SimControl state
    pure
        ( FS
            (open state)
            (close state)
            (lock state)
            (readFileAt state)
            (writeFileAt state)
            (getSize state)
            (setSize state)
            (sync state)
            (syncDir state)
            (rename state False)
            (rename state True)
            (remove state)
            (listing state)
            (mkdir state)
            (rmdir state)
        , control
        )

call :: MVar State -> String -> Maybe Path -> (State -> Either FSException (State, a)) -> IO a
call state op path f = do
    result <- MVar.modifyMVar state $ \s ->
        if crashed s
            then case op of
                "closeFile" -> case f s of
                    Right (_, a) -> pure (s, Success a)
                    Left _ -> pure (s, Failure (err op path OtherIOError "filesystem has crashed; restart required"))
                _ -> pure (s, Failure (err op path OtherIOError "filesystem has crashed; restart required"))
            else case fault s of
                Just (name, 1, Fail e) | name == op -> pure (s {fault = Nothing}, Failure (err op path e "injected fault"))
                Just (name, 1, CrashBefore k) | name == op -> pure (crash k s {fault = Nothing}, Crashed k)
                pending -> do
                    let s0 = case pending of
                            Just (name, 1, CrashAfter _) | name == op -> s {fault = Nothing}
                            Just (name, n, x) | name == op && n > 1 -> s {fault = Just (name, n - 1, x)}
                            _ -> s
                    case f s0 of
                        Left e -> pure (s0, Failure e)
                        Right (s1, a) -> case pending of
                            Just (name, 1, CrashAfter k) | name == op -> pure (crash k s1 {fault = Nothing}, Crashed k)
                            _ -> pure (s1, Success a)
    case result of { Success a -> pure a; Failure e -> throwIO e; Crashed k -> throwIO (SimCrash k) }
requireParent :: String -> Path -> State -> Either FSException ()
requireParent op p s = case FS.parent p of
    Just x | Set.member x (directories s) -> Right ()
    _ -> Left (err op (Just p) NotFound "parent directory missing")
getHandle :: String -> SimFile -> State -> Either FSException (Int, OpenMode)
getHandle op h@(SimFile e hno) s = case Map.lookup hno (handles s) of
    Just (node, mode) | e == epoch s -> Right (node, mode)
    _ -> Left (err op Nothing InvalidArgument ("invalid handle " ++ show h))
getNode :: String -> Maybe Path -> Int -> State -> Either FSException Node
getNode op p n s = maybe (Left (err op p OtherIOError "missing node")) Right (Map.lookup n (nodes s))
open :: MVar State -> Path -> OpenMode -> IO SimFile
open state p mode = call state "openFile" (Just p) $ \s -> do
    requireParent "openFile" p s
    when (Set.member p (directories s)) (Left (err "openFile" (Just p) InvalidArgument "is a directory"))
    let existing = Map.lookup p (names s)
    when (existing == Nothing && mode `elem` [ReadOnly, ReadWrite]) (Left (err "openFile" (Just p) NotFound "file missing"))
    when (existing /= Nothing && mode == CreateNew) (Left (err "openFile" (Just p) AlreadyExists "file exists"))
    let n = maybe (nextNode s) id existing
        s1 = case existing of
            Just _ -> s
            Nothing -> s {names = Map.insert p n (names s), nodes = Map.insert n (Node ByteString.empty ByteString.empty) (nodes s), nextNode = n + 1}
        h = nextHandle s1
    Right (s1 {handles = Map.insert h (n, mode) (handles s1), nextHandle = h + 1}, SimFile (epoch s1) h)
close :: MVar State -> SimFile -> IO ()
close state h@(SimFile _ hno) = call state "closeFile" Nothing $ \s -> do
    case getHandle "closeFile" h s of
        Left _ | case h of SimFile e _ -> e /= epoch s -> Right (s, ())
        Left e -> Left e
        Right (n, _) -> Right (s {handles = Map.delete hno (handles s), locks = Map.update (\owner -> if owner == hno then Nothing else Just owner) n (locks s)}, ())
lock :: MVar State -> SimFile -> IO ()
lock state h = call state "lockExclusive" Nothing $ \s -> do
    (n, _) <- getHandle "lockExclusive" h s
    let SimFile _ hno = h
    when (Map.member n (locks s) && Map.lookup n (locks s) /= Just hno) (Left (err "lockExclusive" Nothing LockUnavailable "lock held"))
    Right (s {locks = Map.insert n hno (locks s)}, ())
readFileAt :: MVar State -> SimFile -> Offset -> Int -> IO ByteString
readFileAt state h (Offset off) count = call state "readAt" Nothing $ \s -> do
    bounds "readAt" off count
    (n, _) <- getHandle "readAt" h s
    node <- getNode "readAt" Nothing n s
    let bytes = volatileBytes node
        result = if toInteger off >= toInteger (ByteString.length bytes) then ByteString.empty else ByteString.take count (ByteString.drop (fromIntegral off) bytes)
    Right (s, result)
writeFileAt :: MVar State -> SimFile -> Offset -> ByteString -> IO ()
writeFileAt state h (Offset off) bytes = call state "writeAt" Nothing $ \s -> do
    bounds "writeAt" off (ByteString.length bytes)
    (n, mode) <- getHandle "writeAt" h s
    when (mode == ReadOnly) (Left (err "writeAt" Nothing PermissionDenied "read-only handle"))
    node <- getNode "writeAt" Nothing n s
    let old = volatileBytes node
        i = fromIntegral off
        prefix = ByteString.take i old <> ByteString.replicate (max 0 (i - ByteString.length old)) 0
        updated = if ByteString.null bytes then old else prefix <> bytes <> ByteString.drop (i + ByteString.length bytes) old
    Right (s {nodes = Map.insert n node {volatileBytes = updated} (nodes s)}, ())
getSize :: MVar State -> SimFile -> IO Size
getSize state h = call state "getFileSize" Nothing $ \s -> do
    (n, _) <- getHandle "getFileSize" h s
    node <- getNode "getFileSize" Nothing n s
    Right (s, Size (fromIntegral (ByteString.length (volatileBytes node))))
setSize :: MVar State -> SimFile -> Size -> IO ()
setSize state h (Size len) = call state "setFileSize" Nothing $ \s -> do
    bounds "setFileSize" len 0
    (n, mode) <- getHandle "setFileSize" h s
    when (mode == ReadOnly) (Left (err "setFileSize" Nothing PermissionDenied "read-only handle"))
    node <- getNode "setFileSize" Nothing n s
    let old = volatileBytes node
        i = fromIntegral len
        new = ByteString.take i old <> ByteString.replicate (max 0 (i - ByteString.length old)) 0
    Right (s {nodes = Map.insert n node {volatileBytes = new} (nodes s)}, ())
sync :: MVar State -> SimFile -> IO ()
sync state h = call state "syncFile" Nothing $ \s -> do
    (n, _) <- getHandle "syncFile" h s
    node <- getNode "syncFile" Nothing n s
    Right (s {nodes = Map.insert n node {durableBytes = volatileBytes node} (nodes s)}, ())
rename :: MVar State -> Bool -> Path -> Path -> IO ()
rename state replace a b = call state (if replace then "replaceFile" else "renameFile") (Just a) $ \s -> do
    unless (FS.parent a /= Nothing && FS.parent a == FS.parent b) (Left (err "renameFile" (Just a) InvalidArgument "different parent"))
    n <- maybe (Left (err "renameFile" (Just a) NotFound "source missing")) Right (Map.lookup a (names s))
    when (Set.member b (directories s) || (not replace && Map.member b (names s))) (Left (err "renameFile" (Just b) AlreadyExists "destination exists"))
    Right (if a == b then s else s {names = Map.insert b n (Map.delete a (names s))}, ())
remove :: MVar State -> Path -> IO ()
remove state p = call state "removeFile" (Just p) $ \s -> do
    requireParent "removeFile" p s
    when (Set.member p (directories s)) (Left (err "removeFile" (Just p) InvalidArgument "is a directory"))
    Right (s {names = Map.delete p (names s)}, ())
syncDir :: MVar State -> Path -> IO ()
syncDir state p = call state "syncDirectory" (Just p) $ \s -> do
    unless (Set.member p (directories s)) (Left (err "syncDirectory" (Just p) NotFound "directory missing"))
    Right (s, ())

listing :: MVar State -> Path -> IO [FileName]
listing state p = call state "listDirectory" (Just p) $ \s -> do
    unless (Set.member p (directories s)) (Left (err "listDirectory" (Just p) NotFound "directory missing"))
    let children = filter ((== Just p) . FS.parent) (Map.keys (names s) ++ Set.toList (directories s))
    Right (s, map (last . FS.pathComponents) children)
mkdir :: MVar State -> Path -> IO ()
mkdir state p = call state "createDirectory" (Just p) $ \s -> do
    requireParent "createDirectory" p s
    when (Set.member p (directories s) || Map.member p (names s)) (Left (err "createDirectory" (Just p) AlreadyExists "name exists"))
    Right (s {directories = Set.insert p (directories s)}, ())
rmdir :: MVar State -> Path -> IO ()
rmdir state p = call state "removeDirectory" (Just p) $ \s -> do
    requireParent "removeDirectory" p s
    when (Map.member p (names s)) (Left (err "removeDirectory" (Just p) InvalidArgument "is a file"))
    when (any ((== Just p) . FS.parent) (Map.keys (names s) ++ Set.toList (directories s))) (Left (err "removeDirectory" (Just p) OtherIOError "directory not empty"))
    Right (s {directories = Set.delete p (directories s)}, ())

err :: String -> Maybe Path -> FSError -> String -> FSException
err = FSException

bounds :: String -> Word64 -> Int -> Either FSException ()
bounds op off n =
    when (n < 0 || toInteger off + toInteger n > toInteger (maxBound :: Int)) $
        Left (err op Nothing InvalidArgument "range exceeds simulated address space")

crash :: CrashKind -> State -> State
crash kind s =
    s
        { nodes = if kind == PowerLoss then Map.map restore (nodes s) else nodes s
        , handles = Map.empty
        , locks = Map.empty
        , epoch = epoch s + 1
        , crashed = True
        }
  where
    restore n = n {volatileBytes = durableBytes n}

-- | Trigger on the nth subsequent invocation of an operation name.
injectFault :: SimControl -> String -> Int -> Fault -> IO ()
injectFault (SimControl m) op n f
    | n <= 0 = throwIO (err "injectFault" Nothing InvalidArgument "count must be positive")
    | otherwise = MVar.modifyMVar_ m $ \s -> pure s {fault = Just (op, n, f)}

restart :: SimControl -> IO ()
restart (SimControl m) = MVar.modifyMVar_ m $ \s -> pure s {crashed = False, fault = Nothing}
