module Main (main) where
import Prelude hiding (readFile)
import ConventDB.FS
import ConventDB.FS.Linux
import ConventDB.FS.Simulated
import Control.Exception
import Control.Monad (unless)
import qualified Data.ByteString.Char8 as B
import qualified System.Directory as D
import System.FilePath ((</>))
import System.Posix.Process (getProcessID)

assertEqual :: (Eq a, Show a) => String -> a -> a -> IO ()
assertEqual label expected actual = unless (expected == actual) (error (label ++ ": expected " ++ show expected ++ ", got " ++ show actual))

name :: String -> FileName
name = either error id . fileName

expectError :: FSError -> IO a -> IO ()
expectError kind action = do
  result <- try (action >> pure ())
  case result of
    Left e -> assertEqual "error category" kind (fsError e)
    Right _ -> error ("expected " ++ show kind)

common :: FS f -> IO ()
common fs = do
 let a=root ConventDB.FS.</> name "a"; b=root ConventDB.FS.</> name "b"
 f <- openFile fs a CreateNew
 writeAt fs f (Offset 4) (B.pack "abc")
 assertEqual "sparse read" (B.pack "\0\0\0\0abc") =<< readAt fs f (Offset 0) 9
 syncFile fs f
 contender <- openFile fs a ReadWrite
 lockExclusive fs f
 expectError LockUnavailable (lockExclusive fs contender)
 closeFile fs contender
 contender2 <- openFile fs a ReadWrite
 expectError LockUnavailable (lockExclusive fs contender2)
 closeFile fs contender2
 setFileSize fs f (Size 2)
 assertEqual "truncate" (Size 2) =<< getFileSize fs f
 closeFile fs f
 other <- openFile fs b CreateNew
 closeFile fs other
 expectError AlreadyExists (renameFile fs a b)
 removeFile fs b
 renameFile fs a b
 assertEqual "rename" (B.pack "\0\0") =<< readEntireFile fs b
 removeFile fs b
 removeFile fs b
 expectError NotFound (openFile fs a ReadOnly)
 let dir = root ConventDB.FS.</> name "dir"
     nested = dir ConventDB.FS.</> name "nested"
 createDirectory fs dir
 inside <- openFile fs nested CreateNew
 closeFile fs inside
 assertEqual "list directory" [name "nested"] =<< listDirectory fs dir
 removeFile fs nested
 removeDirectory fs dir
 removeDirectory fs dir
 old <- openFile fs a CreateNew
 writeAt fs old (Offset 0) (B.pack "old")
 new <- openFile fs b CreateNew
 writeAt fs new (Offset 0) (B.pack "new")
 syncFile fs new
 replaceFile fs b a
 assertEqual "replacement path" (B.pack "new") =<< readEntireFile fs a
 assertEqual "old descriptor retains old inode" (B.pack "old") =<< readAt fs old (Offset 0) 3
 closeFile fs old
 closeFile fs new
 removeFile fs a

sim :: IO ()
sim = do
 (fs,control) <- newSimulatedFS
 common fs
 let p=root ConventDB.FS.</> name "crash"
 f <- openFile fs p CreateNew
 writeAt fs f (Offset 0) (B.pack "old")
 syncFile fs f
 writeAt fs f (Offset 0) (B.pack "new")
 injectFault control "syncFile" 1 (CrashBefore PowerLoss)
 r <- try (syncFile fs f) :: IO (Either SimCrash ())
 case r of Left _ -> pure (); Right _ -> error "expected crash"
 closeFile fs f
 restart control
 assertEqual "power loss before sync" (B.pack "old") =<< readEntireFile fs p
 f2 <- openFile fs p ReadWrite
 writeAt fs f2 (Offset 0) (B.pack "new")
 injectFault control "syncFile" 1 (CrashAfter PowerLoss)
 _ <- try (syncFile fs f2) :: IO (Either SimCrash ())
 restart control
 assertEqual "power loss after sync" (B.pack "new") =<< readEntireFile fs p
 f3 <- openFile fs p ReadWrite
 writeAt fs f3 (Offset 0) (B.pack "tmp")
 injectFault control "getFileSize" 1 (CrashBefore ProcessCrash)
 _ <- try (getFileSize fs f3) :: IO (Either SimCrash Size)
 restart control
 assertEqual "process crash retains cache" (B.pack "tmp") =<< readEntireFile fs p

main :: IO ()
main = do
 sim
 pid <- getProcessID
 tmp <- D.getTemporaryDirectory
 let dir=tmp System.FilePath.</> ("conventdb-fs-" ++ show pid)
 bracket_ (D.createDirectory dir) (D.removePathForcibly dir) $ do
   fs <- newLinuxFS dir
   common fs
 putStrLn "filesystem tests passed"
