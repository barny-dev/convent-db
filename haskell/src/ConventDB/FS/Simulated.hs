-- | Deterministic call-boundary faults and crash recovery for tests.
module ConventDB.FS.Simulated
  ( SimFile, SimControl, CrashKind(..), Fault(..), SimCrash(..)
  , newSimulatedFS, injectFault, restart
  ) where

import ConventDB.FS
import Control.Concurrent.MVar
import Control.Exception (Exception, throwIO)
import Control.Monad (unless, when)
import Data.ByteString (ByteString)
import qualified Data.ByteString as B
import qualified Data.Map.Strict as M
import qualified Data.Set as S
import Data.Word (Word64)

data CrashKind = ProcessCrash | PowerLoss deriving (Eq, Show)
data Fault = Fail FSError | CrashBefore CrashKind | CrashAfter CrashKind deriving (Eq, Show)
newtype SimCrash = SimCrash CrashKind deriving (Show)
instance Exception SimCrash

data SimFile = SimFile Int Int deriving (Eq, Show)
data Node = Node { volatileBytes :: ByteString, durableBytes :: ByteString }
data State = State
  { names :: M.Map Path Int, directories :: S.Set Path, nodes :: M.Map Int Node
  , handles :: M.Map Int (Int, OpenMode), locks :: M.Map Int Int
  , nextNode :: Int, nextHandle :: Int, epoch :: Int, crashed :: Bool
  , fault :: Maybe (String, Int, Fault)
  }
newtype SimControl = SimControl (MVar State)

data Outcome a = Success a | Failure FSException | Crashed CrashKind

newSimulatedFS :: IO (FS SimFile, SimControl)
newSimulatedFS = do
  state <- newMVar (State M.empty (S.singleton root) M.empty M.empty M.empty 0 0 0 False Nothing)
  let control = SimControl state
  pure (FS (open state) (close state) (lock state) (readFileAt state) (writeFileAt state)
        (getSize state) (setSize state) (sync state) (rename state False) (rename state True)
        (remove state) (listing state) (mkdir state) (rmdir state), control)

call :: MVar State -> String -> Maybe Path -> (State -> Either FSException (State, a)) -> IO a
call state op path f = do
  result <- modifyMVar state $ \s ->
    if crashed s then case op of
      "closeFile" -> case f s of
        Right (_,a) -> pure (s, Success a)
        Left _ -> pure (s, Failure (err op path OtherIOError "filesystem has crashed; restart required"))
      _ -> pure (s, Failure (err op path OtherIOError "filesystem has crashed; restart required"))
    else case fault s of
      Just (name, 1, Fail e) | name == op -> pure (s {fault=Nothing}, Failure (err op path e "injected fault"))
      Just (name, 1, CrashBefore k) | name == op -> pure (crash k s {fault=Nothing}, Crashed k)
      pending -> do
        let s0 = case pending of
              Just (name,1,CrashAfter _) | name == op -> s {fault=Nothing}
              Just (name,n,x) | name == op && n > 1 -> s {fault=Just (name,n-1,x)}
              _ -> s
        case f s0 of
          Left e -> pure (s0, Failure e)
          Right (s1,a) -> case pending of
            Just (name,1,CrashAfter k) | name == op -> pure (crash k s1 {fault=Nothing}, Crashed k)
            _ -> pure (s1, Success a)
  case result of Success a -> pure a; Failure e -> throwIO e; Crashed k -> throwIO (SimCrash k)
requireParent :: String -> Path -> State -> Either FSException ()
requireParent op p s = case parent p of
  Just x | S.member x (directories s) -> Right ()
  _ -> Left (err op (Just p) NotFound "parent directory missing")
getHandle :: String -> SimFile -> State -> Either FSException (Int, OpenMode)
getHandle op h@(SimFile e hno) s = case M.lookup hno (handles s) of
  Just (node,mode) | e == epoch s -> Right (node,mode)
  _ -> Left (err op Nothing InvalidArgument ("invalid handle " ++ show h))
getNode :: String -> Maybe Path -> Int -> State -> Either FSException Node
getNode op p n s = maybe (Left (err op p OtherIOError "missing node")) Right (M.lookup n (nodes s))
open :: MVar State -> Path -> OpenMode -> IO SimFile
open state p mode = call state "openFile" (Just p) $ \s -> do
  requireParent "openFile" p s
  when (S.member p (directories s)) (Left (err "openFile" (Just p) InvalidArgument "is a directory"))
  let existing = M.lookup p (names s)
  when (existing == Nothing && mode `elem` [ReadOnly,ReadWrite]) (Left (err "openFile" (Just p) NotFound "file missing"))
  when (existing /= Nothing && mode == CreateNew) (Left (err "openFile" (Just p) AlreadyExists "file exists"))
  let n = maybe (nextNode s) id existing
      s1 = case existing of
        Just _ -> s
        Nothing -> s {names=M.insert p n (names s), nodes=M.insert n (Node B.empty B.empty) (nodes s), nextNode=n+1}
      h=nextHandle s1
  Right (s1 {handles=M.insert h (n,mode) (handles s1), nextHandle=h+1}, SimFile (epoch s1) h)
close :: MVar State -> SimFile -> IO ()
close state h@(SimFile _ hno) = call state "closeFile" Nothing $ \s -> do
  case getHandle "closeFile" h s of
    Left _ | case h of SimFile e _ -> e /= epoch s -> Right (s, ())
    Left e -> Left e
    Right (n,_) -> Right (s {handles=M.delete hno (handles s), locks=M.update (\owner -> if owner == hno then Nothing else Just owner) n (locks s)}, ())
lock :: MVar State -> SimFile -> IO ()
lock state h = call state "lockExclusive" Nothing $ \s -> do
  (n,_) <- getHandle "lockExclusive" h s
  let SimFile _ hno = h
  when (M.member n (locks s) && M.lookup n (locks s) /= Just hno) (Left (err "lockExclusive" Nothing LockUnavailable "lock held"))
  Right (s {locks=M.insert n hno (locks s)}, ())
readFileAt :: MVar State -> SimFile -> Offset -> Int -> IO ByteString
readFileAt state h (Offset off) count = call state "readAt" Nothing $ \s -> do
  bounds "readAt" off count
  (n,_) <- getHandle "readAt" h s
  node <- getNode "readAt" Nothing n s
  let bytes=volatileBytes node
      result = if toInteger off >= toInteger (B.length bytes) then B.empty else B.take count (B.drop (fromIntegral off) bytes)
  Right (s,result)
writeFileAt :: MVar State -> SimFile -> Offset -> ByteString -> IO ()
writeFileAt state h (Offset off) bytes = call state "writeAt" Nothing $ \s -> do
  bounds "writeAt" off (B.length bytes)
  (n,mode) <- getHandle "writeAt" h s
  when (mode == ReadOnly) (Left (err "writeAt" Nothing PermissionDenied "read-only handle"))
  node <- getNode "writeAt" Nothing n s
  let old=volatileBytes node; i=fromIntegral off
      prefix=B.take i old <> B.replicate (max 0 (i-B.length old)) 0
      updated=if B.null bytes then old else prefix <> bytes <> B.drop (i+B.length bytes) old
  Right (s {nodes=M.insert n node {volatileBytes=updated} (nodes s)}, ())
getSize :: MVar State -> SimFile -> IO Size
getSize state h = call state "getFileSize" Nothing $ \s -> do
  (n,_) <- getHandle "getFileSize" h s
  node <- getNode "getFileSize" Nothing n s
  Right (s, Size (fromIntegral (B.length (volatileBytes node))))
setSize :: MVar State -> SimFile -> Size -> IO ()
setSize state h (Size len) = call state "setFileSize" Nothing $ \s -> do
  bounds "setFileSize" len 0
  (n,mode) <- getHandle "setFileSize" h s
  when (mode == ReadOnly) (Left (err "setFileSize" Nothing PermissionDenied "read-only handle"))
  node <- getNode "setFileSize" Nothing n s
  let old=volatileBytes node; i=fromIntegral len
      new=B.take i old <> B.replicate (max 0 (i-B.length old)) 0
  Right (s {nodes=M.insert n node {volatileBytes=new} (nodes s)}, ())
sync :: MVar State -> SimFile -> IO ()
sync state h = call state "syncFile" Nothing $ \s -> do
  (n,_) <- getHandle "syncFile" h s
  node <- getNode "syncFile" Nothing n s
  Right (s {nodes=M.insert n node {durableBytes=volatileBytes node} (nodes s)}, ())
rename :: MVar State -> Bool -> Path -> Path -> IO ()
rename state replace a b = call state (if replace then "replaceFile" else "renameFile") (Just a) $ \s -> do
  unless (parent a /= Nothing && parent a == parent b) (Left (err "renameFile" (Just a) InvalidArgument "different parent"))
  n <- maybe (Left (err "renameFile" (Just a) NotFound "source missing")) Right (M.lookup a (names s))
  when (S.member b (directories s) || (not replace && M.member b (names s))) (Left (err "renameFile" (Just b) AlreadyExists "destination exists"))
  Right (if a == b then s else s {names=M.insert b n (M.delete a (names s))}, ())
remove :: MVar State -> Path -> IO ()
remove state p = call state "removeFile" (Just p) $ \s -> do
  requireParent "removeFile" p s
  when (S.member p (directories s)) (Left (err "removeFile" (Just p) InvalidArgument "is a directory"))
  Right (s {names=M.delete p (names s)}, ())
listing :: MVar State -> Path -> IO [FileName]
listing state p = call state "listDirectory" (Just p) $ \s -> do
  unless (S.member p (directories s)) (Left (err "listDirectory" (Just p) NotFound "directory missing"))
  let children = filter ((== Just p) . parent) (M.keys (names s) ++ S.toList (directories s))
  Right (s, map (last . pathComponents) children)
mkdir :: MVar State -> Path -> IO ()
mkdir state p = call state "createDirectory" (Just p) $ \s -> do
  requireParent "createDirectory" p s
  when (S.member p (directories s) || M.member p (names s)) (Left (err "createDirectory" (Just p) AlreadyExists "name exists"))
  Right (s {directories=S.insert p (directories s)}, ())
rmdir :: MVar State -> Path -> IO ()
rmdir state p = call state "removeDirectory" (Just p) $ \s -> do
  requireParent "removeDirectory" p s
  when (M.member p (names s)) (Left (err "removeDirectory" (Just p) InvalidArgument "is a file"))
  when (any ((== Just p) . parent) (M.keys (names s) ++ S.toList (directories s))) (Left (err "removeDirectory" (Just p) OtherIOError "directory not empty"))
  Right (s {directories=S.delete p (directories s)}, ())

err :: String -> Maybe Path -> FSError -> String -> FSException
err = FSException

bounds :: String -> Word64 -> Int -> Either FSException ()
bounds op off n = when (n < 0 || toInteger off + toInteger n > toInteger (maxBound :: Int)) $
  Left (err op Nothing InvalidArgument "range exceeds simulated address space")

crash :: CrashKind -> State -> State
crash kind s = s {nodes=if kind == PowerLoss then M.map restore (nodes s) else nodes s,
                  handles=M.empty, locks=M.empty, epoch=epoch s+1, crashed=True}
  where restore n = n {volatileBytes=durableBytes n}

-- | Trigger on the nth subsequent invocation of an operation name.
injectFault :: SimControl -> String -> Int -> Fault -> IO ()
injectFault (SimControl m) op n f
  | n <= 0 = throwIO (err "injectFault" Nothing InvalidArgument "count must be positive")
  | otherwise = modifyMVar_ m $ \s -> pure s {fault=Just (op,n,f)}

restart :: SimControl -> IO ()
restart (SimControl m) = modifyMVar_ m $ \s -> pure s {crashed=False, fault=Nothing}
