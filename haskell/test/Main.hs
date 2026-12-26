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

expectCrash :: CrashKind -> IO a -> IO ()
expectCrash kind action = do
  result <- try (action >> pure ())
  case result of
    Left (SimCrash actual) -> assertEqual "crash kind" kind actual
    Right _ -> error ("expected crash " ++ show kind)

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
 expectCrash PowerLoss (syncFile fs f)
 expectError OtherIOError (listDirectory fs root)
 closeFile fs f
 restart control
 assertEqual "power loss before sync" (B.pack "old") =<< readEntireFile fs p
 f2 <- openFile fs p ReadWrite
 writeAt fs f2 (Offset 0) (B.pack "new")
 injectFault control "syncFile" 1 (CrashAfter PowerLoss)
 expectCrash PowerLoss (syncFile fs f2)
 restart control
 assertEqual "power loss after sync" (B.pack "new") =<< readEntireFile fs p
 f3 <- openFile fs p ReadWrite
 writeAt fs f3 (Offset 0) (B.pack "tmp")
 injectFault control "getFileSize" 1 (CrashBefore ProcessCrash)
 expectCrash ProcessCrash (getFileSize fs f3)
 restart control
 assertEqual "process crash retains cache" (B.pack "tmp") =<< readEntireFile fs p
 expectError InvalidArgument (readAt fs f3 (Offset 0) 3)
 injectFault control "getFileSize" 1 (CrashBefore PowerLoss)
 f4 <- openFile fs p ReadWrite
 expectCrash PowerLoss (getFileSize fs f4)
 restart control
 assertEqual "later power loss discards unsynced data" (B.pack "new") =<< readEntireFile fs p
 injectFault control "openFile" 1 (CrashAfter ProcessCrash)
 expectError NotFound (openFile fs (root ConventDB.FS.</> name "missing") ReadOnly)
 f5 <- openFile fs p ReadWrite
 injectFault control "writeAt" 1 (Fail StorageExhausted)
 expectError StorageExhausted (writeAt fs f5 (Offset 0) (B.pack "bad"))
 assertEqual "failed write unchanged" (B.pack "new") =<< readAt fs f5 (Offset 0) 3
 injectFault control "getFileSize" 2 (CrashBefore ProcessCrash)
 assertEqual "first occurrence succeeds" (Size 3) =<< getFileSize fs f5
 lockExclusive fs f5
 expectCrash ProcessCrash (getFileSize fs f5)
 restart control
 f6 <- openFile fs p ReadWrite
 lockExclusive fs f6
 closeFile fs f6

sparse :: FS f -> IO ()
sparse fs = do
 let p = root ConventDB.FS.</> name "large-sparse"
     offset = 4294967303
     bytes = B.pack "sparse"
 f <- openFile fs p CreateNew
 writeAt fs f (Offset offset) bytes
 syncFile fs f
 assertEqual "large offset read" bytes =<< readAt fs f (Offset offset) (B.length bytes)
 assertEqual "large offset size" (Size (offset + fromIntegral (B.length bytes))) =<< getFileSize fs f
 assertEqual "sparse hole" (B.replicate 8 '\0') =<< readAt fs f (Offset (offset - 8)) 8
 closeFile fs f
 removeFile fs p

main :: IO ()
main = do
 sim
 pid <- getProcessID
 tmp <- D.getTemporaryDirectory
 let dir=tmp System.FilePath.</> ("conventdb-fs-" ++ show pid)
 bracket_ (D.createDirectory dir) (D.removePathForcibly dir) $ do
   fs <- newLinuxFS dir
   common fs
   sparse fs
 putStrLn "filesystem tests passed"
