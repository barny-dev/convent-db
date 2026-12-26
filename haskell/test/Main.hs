module Main (main) where

import Control.Exception (bracket_, try)
import Control.Monad (unless)
import ConventDB.FS
    ( FS
    , FSError
        ( AlreadyExists
        , InvalidArgument
        , LockUnavailable
        , NotFound
        , OtherIOError
        , StorageExhausted
        )
    , FileName
    , Offset (Offset)
    , OpenMode (CreateNew, ReadOnly, ReadWrite)
    , Size (Size)
    )
import ConventDB.FS qualified as FS
import ConventDB.FS.Linux qualified as Linux
import ConventDB.FS.Simulated
    ( CrashKind (PowerLoss, ProcessCrash)
    , Fault (CrashAfter, CrashBefore, Fail)
    , SimCrash (SimCrash)
    )
import ConventDB.FS.Simulated qualified as Simulated
import Data.ByteString.Char8 qualified as ByteString.Char8
import System.Directory qualified as Directory
import System.FilePath qualified as FilePath
import System.Posix.Process (getProcessID)

assertEqual :: (Eq a, Show a) => String -> a -> a -> IO ()
assertEqual label expected actual = unless (expected == actual) (error (label ++ ": expected " ++ show expected ++ ", got " ++ show actual))

name :: String -> FileName
name = either error id . FS.fileName

expectError :: FSError -> IO a -> IO ()
expectError kind action = do
    result <- try (action >> pure ())
    case result of
        Left e -> assertEqual "error category" kind (FS.fsError e)
        Right _ -> error ("expected " ++ show kind)

expectCrash :: CrashKind -> IO a -> IO ()
expectCrash kind action = do
    result <- try (action >> pure ())
    case result of
        Left (SimCrash actual) -> assertEqual "crash kind" kind actual
        Right _ -> error ("expected crash " ++ show kind)

common :: FS f -> IO ()
common fs = do
    let a = FS.root FS.</> name "a"; b = FS.root FS.</> name "b"
    f <- FS.openFile fs a CreateNew
    FS.writeAt fs f (Offset 4) (ByteString.Char8.pack "abc")
    assertEqual "sparse read" (ByteString.Char8.pack "\0\0\0\0abc") =<< FS.readAt fs f (Offset 0) 9
    FS.syncFile fs f
    contender <- FS.openFile fs a ReadWrite
    FS.lockExclusive fs f
    expectError LockUnavailable (FS.lockExclusive fs contender)
    FS.closeFile fs contender
    contender2 <- FS.openFile fs a ReadWrite
    expectError LockUnavailable (FS.lockExclusive fs contender2)
    FS.closeFile fs contender2
    FS.setFileSize fs f (Size 2)
    assertEqual "truncate" (Size 2) =<< FS.getFileSize fs f
    FS.closeFile fs f
    other <- FS.openFile fs b CreateNew
    FS.closeFile fs other
    expectError AlreadyExists (FS.renameFile fs a b)
    FS.removeFile fs b
    FS.renameFile fs a b
    assertEqual "rename" (ByteString.Char8.pack "\0\0") =<< FS.readEntireFile fs b
    FS.removeFile fs b
    FS.removeFile fs b
    expectError NotFound (FS.openFile fs a ReadOnly)
    let dir = FS.root FS.</> name "dir"
        nested = dir FS.</> name "nested"
    FS.createDirectory fs dir
    inside <- FS.openFile fs nested CreateNew
    FS.closeFile fs inside
    assertEqual "list directory" [name "nested"] =<< FS.listDirectory fs dir
    FS.removeFile fs nested
    FS.removeDirectory fs dir
    FS.removeDirectory fs dir
    old <- FS.openFile fs a CreateNew
    FS.writeAt fs old (Offset 0) (ByteString.Char8.pack "old")
    new <- FS.openFile fs b CreateNew
    FS.writeAt fs new (Offset 0) (ByteString.Char8.pack "new")
    FS.syncFile fs new
    FS.replaceFile fs b a
    assertEqual "replacement path" (ByteString.Char8.pack "new") =<< FS.readEntireFile fs a
    assertEqual "old descriptor retains old inode" (ByteString.Char8.pack "old") =<< FS.readAt fs old (Offset 0) 3
    FS.closeFile fs old
    FS.closeFile fs new
    FS.removeFile fs a

sim :: IO ()
sim = do
    (fs, control) <- Simulated.newSimulatedFS
    common fs
    let p = FS.root FS.</> name "crash"
    f <- FS.openFile fs p CreateNew
    FS.writeAt fs f (Offset 0) (ByteString.Char8.pack "old")
    FS.syncFile fs f
    FS.writeAt fs f (Offset 0) (ByteString.Char8.pack "new")
    Simulated.injectFault control "syncFile" 1 (CrashBefore PowerLoss)
    expectCrash PowerLoss (FS.syncFile fs f)
    expectError OtherIOError (FS.listDirectory fs FS.root)
    FS.closeFile fs f
    Simulated.restart control
    assertEqual "power loss before sync" (ByteString.Char8.pack "old") =<< FS.readEntireFile fs p
    f2 <- FS.openFile fs p ReadWrite
    FS.writeAt fs f2 (Offset 0) (ByteString.Char8.pack "new")
    Simulated.injectFault control "syncFile" 1 (CrashAfter PowerLoss)
    expectCrash PowerLoss (FS.syncFile fs f2)
    Simulated.restart control
    assertEqual "power loss after sync" (ByteString.Char8.pack "new") =<< FS.readEntireFile fs p
    f3 <- FS.openFile fs p ReadWrite
    FS.writeAt fs f3 (Offset 0) (ByteString.Char8.pack "tmp")
    Simulated.injectFault control "getFileSize" 1 (CrashBefore ProcessCrash)
    expectCrash ProcessCrash (FS.getFileSize fs f3)
    Simulated.restart control
    assertEqual "process crash retains cache" (ByteString.Char8.pack "tmp") =<< FS.readEntireFile fs p
    expectError InvalidArgument (FS.readAt fs f3 (Offset 0) 3)
    Simulated.injectFault control "getFileSize" 1 (CrashBefore PowerLoss)
    f4 <- FS.openFile fs p ReadWrite
    expectCrash PowerLoss (FS.getFileSize fs f4)
    Simulated.restart control
    assertEqual "later power loss discards unsynced data" (ByteString.Char8.pack "new") =<< FS.readEntireFile fs p
    Simulated.injectFault control "openFile" 1 (CrashAfter ProcessCrash)
    expectError NotFound (FS.openFile fs (FS.root FS.</> name "missing") ReadOnly)
    f5 <- FS.openFile fs p ReadWrite
    Simulated.injectFault control "writeAt" 1 (Fail StorageExhausted)
    expectError StorageExhausted (FS.writeAt fs f5 (Offset 0) (ByteString.Char8.pack "bad"))
    assertEqual "failed write unchanged" (ByteString.Char8.pack "new") =<< FS.readAt fs f5 (Offset 0) 3
    Simulated.injectFault control "getFileSize" 2 (CrashBefore ProcessCrash)
    assertEqual "first occurrence succeeds" (Size 3) =<< FS.getFileSize fs f5
    FS.lockExclusive fs f5
    expectCrash ProcessCrash (FS.getFileSize fs f5)
    Simulated.restart control
    f6 <- FS.openFile fs p ReadWrite
    FS.lockExclusive fs f6
    FS.closeFile fs f6

sparse :: FS f -> IO ()
sparse fs = do
    let p = FS.root FS.</> name "large-sparse"
        offset = 4294967303
        bytes = ByteString.Char8.pack "sparse"
    f <- FS.openFile fs p CreateNew
    FS.writeAt fs f (Offset offset) bytes
    FS.syncFile fs f
    assertEqual "large offset read" bytes =<< FS.readAt fs f (Offset offset) (ByteString.Char8.length bytes)
    assertEqual "large offset size" (Size (offset + fromIntegral (ByteString.Char8.length bytes))) =<< FS.getFileSize fs f
    assertEqual "sparse hole" (ByteString.Char8.replicate 8 '\0') =<< FS.readAt fs f (Offset (offset - 8)) 8
    FS.closeFile fs f
    FS.removeFile fs p

main :: IO ()
main = do
    sim
    pid <- getProcessID
    tmp <- Directory.getTemporaryDirectory
    let dir = tmp FilePath.</> ("conventdb-fs-" ++ show pid)
    bracket_ (Directory.createDirectory dir) (Directory.removePathForcibly dir) $ do
        fs <- Linux.newLinuxFS dir
        common fs
        sparse fs
    putStrLn "filesystem tests passed"
