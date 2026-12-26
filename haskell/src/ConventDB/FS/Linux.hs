module ConventDB.FS.Linux (LinuxFile, newLinuxFS) where

import ConventDB.FS
import qualified ConventDB.FS.Linux.Native as Native
import Control.Exception (IOException, bracket, catch, displayException, mask_, onException, throwIO)
import Control.Monad (unless, when)
import qualified Data.ByteString as BS
import Data.Int (Int64)
import Data.Word (Word64)
import Foreign (allocaBytes, castPtr, plusPtr)
import Foreign.C.Error
import GHC.IO.Exception (IOException(..))
import qualified System.Directory as D
import qualified System.FilePath as FP
import System.IO.Error (isDoesNotExistError)
import qualified System.Posix.Directory as Dir
import qualified System.Posix.Files as Files
import qualified System.Posix.IO as IO
import System.Posix.Types (Fd)
import qualified System.Posix.Unistd as Unix

data LinuxFile = LinuxFile Fd Path

-- All backends expose the same error categories. Inspect errno rather than
-- reducing all Unix exceptions to their broad IOErrorType.
translate :: String -> Path -> IO a -> IO a
translate op p action = action `catch` \e -> do
  let errno = Errno <$> ioe_errno (e :: IOException)
      category
        | errno == Just eNOENT = NotFound
        | errno == Just eEXIST = AlreadyExists
        | errno == Just eACCES || errno == Just ePERM = PermissionDenied
        | errno == Just eNOSPC || errno == Just eDQUOT = StorageExhausted
        | errno == Just eINVAL || errno == Just eNAMETOOLONG = InvalidArgument
        | errno == Just eNOSYS || errno == Just eOPNOTSUPP = UnsupportedOperation
        | op == "lockExclusive" && errno == Just eAGAIN = LockUnavailable
        | otherwise = OtherIOError
  throwIO (FSException op (Just p) category (displayException e))

invalid :: String -> Path -> String -> IO a
invalid op p msg = throwIO (FSException op (Just p) InvalidArgument msg)

maxOffset :: Integer
maxOffset = toInteger (maxBound :: Int64)

range :: String -> Path -> Word64 -> Int -> IO ()
range op p off len = when (len < 0 || toInteger off + toInteger len > maxOffset) $
  invalid op p "offset or length outside signed 64-bit file range"

newLinuxFS :: FilePath -> IO (FS LinuxFile)
newLinuxFS base = do
  absolute <- D.makeAbsolute base
  pure FS { openFile=open absolute, closeFile=close, lockExclusive=lock, readAt=readFileAt
          , writeAt=writeFileAt, getFileSize=size, setFileSize=truncateFile, syncFile=sync
          , renameFile=move absolute False, replaceFile=move absolute True, removeFile=remove absolute False
          , listDirectory=list absolute, createDirectory=mkdir absolute, removeDirectory=remove absolute True }

path :: FilePath -> Path -> FilePath
path base p = foldl (FP.</>) base (map fileNameString (pathComponents p))
dirFlags :: IO.OpenFileFlags
dirFlags = IO.defaultFileFlags { IO.directory=True, IO.cloexec=True }
syncParent :: FilePath -> Path -> IO ()
syncParent base p = bracket (IO.openFd (FP.takeDirectory (path base p)) IO.ReadOnly dirFlags)
                       IO.closeFd Unix.fileSynchronise
open :: FilePath -> Path -> OpenMode -> IO LinuxFile
open base p mode = translate "openFile" p $ mask_ $ do
  let access = if mode == ReadOnly then IO.ReadOnly else IO.ReadWrite
      flags = IO.defaultFileFlags
        { IO.creat = if mode == CreateNew || mode == OpenOrCreate then Just 0o600 else Nothing
        , IO.exclusive = mode == CreateNew, IO.cloexec=True }
  fd <- IO.openFd (path base p) access flags
  (when (mode == CreateNew || mode == OpenOrCreate) (syncParent base p)
    >> pure (LinuxFile fd p)) `onException` IO.closeFd fd
close :: LinuxFile -> IO ()
close (LinuxFile fd p) = translate "closeFile" p (IO.closeFd fd)
lock :: LinuxFile -> IO ()
lock (LinuxFile fd p) = translate "lockExclusive" p (Native.lockExclusive fd)
readFileAt :: LinuxFile -> Offset -> Int -> IO BS.ByteString
readFileAt (LinuxFile fd p) (Offset off) count = translate "readAt" p $ do
  range "readAt" p off count
  if count == 0 then pure BS.empty else allocaBytes count $ \buf -> do
    let loop done
          | done == count = pure done
          | otherwise = do
              let n = min (count-done) 0x7ffff000
              got <- Native.readAt fd (buf `plusPtr` done) n (fromIntegral off + fromIntegral done)
              if got == 0 then pure done else loop (done + got)
    got <- loop 0
    BS.packCStringLen (castPtr buf, got)
writeFileAt :: LinuxFile -> Offset -> BS.ByteString -> IO ()
writeFileAt (LinuxFile fd p) (Offset off) bytes = translate "writeAt" p $ do
  let count = BS.length bytes
  range "writeAt" p off count
  BS.useAsCString bytes $ \buf -> let
    loop done | done == count = pure ()
              | otherwise = do
        let n = min (count-done) 0x7ffff000
        written <- Native.writeAt fd (buf `plusPtr` done) n (fromIntegral off + fromIntegral done)
        if written == 0 then throwIO (FSException "writeAt" (Just p) OtherIOError "write made no progress")
        else loop (done + written)
    in loop 0
size :: LinuxFile -> IO Size
size (LinuxFile fd p) = translate "getFileSize" p $ do
  n <- Files.fileSize <$> Files.getFdStatus fd
  if n < 0 then invalid "getFileSize" p "negative file size" else pure (Size (fromIntegral n))
truncateFile :: LinuxFile -> Size -> IO ()
truncateFile (LinuxFile fd p) (Size n) = translate "setFileSize" p $ do
  when (toInteger n > maxOffset) (invalid "setFileSize" p "size outside signed 64-bit range")
  Files.setFdSize fd (fromIntegral n)
sync :: LinuxFile -> IO ()
sync (LinuxFile fd p) = translate "syncFile" p (Unix.fileSynchronise fd)
move :: FilePath -> Bool -> Path -> Path -> IO ()
move base replace a b = translate (if replace then "replaceFile" else "renameFile") a $ do
  unless (parent a /= Nothing && parent a == parent b) (invalid "rename" a "source and destination must share a parent")
  if replace then Files.rename (path base a) (path base b) else noReplace a (path base a) (path base b)
  syncParent base b
-- EINVAL from renameat2 may also have other causes, but with fixed flags and
-- same-parent paths it can indicate unsupported RENAME_NOREPLACE.
noReplace :: Path -> FilePath -> FilePath -> IO ()
noReplace p a b = Native.renameNoReplace a b `catch` \e ->
  if (Errno <$> ioe_errno (e :: IOException)) == Just eINVAL
    then throwIO (FSException "renameFile" (Just p) UnsupportedOperation (displayException e))
    else throwIO e

remove :: FilePath -> Bool -> Path -> IO ()
remove base isDir p = translate (if isDir then "removeDirectory" else "removeFile") p $ do
  when (parent p == Nothing) (invalid "remove" p "cannot remove root")
  let operation = if isDir then Dir.removeDirectory else Files.removeLink
  operation (path base p) `catch` \e -> if isDoesNotExistError e then pure () else throwIO (e :: IOException)
  syncParent base p
mkdir :: FilePath -> Path -> IO ()
mkdir base p = translate "createDirectory" p $ do
  when (parent p == Nothing) (invalid "createDirectory" p "cannot create root")
  Dir.createDirectory (path base p) 0o700
  syncParent base p
list :: FilePath -> Path -> IO [FileName]
list base p = translate "listDirectory" p $ do
  names <- D.listDirectory (path base p)
  mapM (either (invalid "listDirectory" p) pure . fileName) names
