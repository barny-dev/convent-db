module ConventDB.FS.Linux
    ( LinuxFile
    , newLinuxFS
    ) where

import Control.Exception (bracket, catch, displayException, mask_, onException, throwIO)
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
        , StorageExhausted
        , UnsupportedOperation
        )
    , FSException (FSException)
    , FileName
    , Offset (Offset)
    , OpenMode (CreateNew, OpenOrCreate, ReadOnly)
    , Path
    , Size (Size)
    )
import ConventDB.FS qualified as FS
import ConventDB.FS.Linux.Native qualified as Native
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Int (Int64)
import Data.Word (Word64)
import Foreign (allocaBytes, castPtr, plusPtr)
import Foreign.C.Error (Errno (Errno))
import Foreign.C.Error qualified as Error
import GHC.IO.Exception (IOException (ioe_errno))
import System.Directory qualified as Directory
import System.FilePath qualified as FilePath
import System.IO.Error (isDoesNotExistError)
import System.Posix.Directory qualified as Posix.Directory
import System.Posix.Files qualified as Posix.Files
import System.Posix.IO qualified as Posix.IO
import System.Posix.Types (Fd)
import System.Posix.Unistd qualified as Posix.Unistd

data LinuxFile = LinuxFile Fd Path

-- All backends expose the same error categories. Inspect errno rather than
-- reducing all Unix exceptions to their broad IOErrorType.
translate :: String -> Path -> IO a -> IO a
translate op p action =
    action `catch` \e -> do
        let errno = Errno <$> ioe_errno (e :: IOException)
            category
                | errno == Just Error.eNOENT = NotFound
                | errno == Just Error.eEXIST = AlreadyExists
                | errno == Just Error.eACCES || errno == Just Error.ePERM = PermissionDenied
                | errno == Just Error.eNOSPC || errno == Just Error.eDQUOT = StorageExhausted
                | errno == Just Error.eINVAL || errno == Just Error.eNAMETOOLONG = InvalidArgument
                | errno == Just Error.eNOSYS || errno == Just Error.eOPNOTSUPP = UnsupportedOperation
                | op == "lockExclusive" && errno == Just Error.eAGAIN = LockUnavailable
                | otherwise = OtherIOError
        throwIO (FSException op (Just p) category (displayException e))

invalid :: String -> Path -> String -> IO a
invalid op p msg = throwIO (FSException op (Just p) InvalidArgument msg)

maxOffset :: Integer
maxOffset = toInteger (maxBound :: Int64)

range :: String -> Path -> Word64 -> Int -> IO ()
range op p off len =
    when (len < 0 || toInteger off + toInteger len > maxOffset) $
        invalid op p "offset or length outside signed 64-bit file range"

newLinuxFS :: FilePath -> IO (FS LinuxFile)
newLinuxFS base = do
    absolute <- Directory.makeAbsolute base
    pure
        FS
            { FS.openFile = open absolute
            , FS.closeFile = close
            , FS.lockExclusive = lock
            , FS.readAt = readFileAt
            , FS.writeAt = writeFileAt
            , FS.getFileSize = size
            , FS.setFileSize = truncateFile
            , FS.syncFile = sync
            , FS.syncDirectory = syncDir absolute
            , FS.renameFile = move absolute False
            , FS.replaceFile = move absolute True
            , FS.removeFile = remove absolute False
            , FS.listDirectory = list absolute
            , FS.createDirectory = mkdir absolute
            , FS.removeDirectory = remove absolute True
            }

path :: FilePath -> Path -> FilePath
path base p = foldl (FilePath.</>) base (map FS.fileNameString (FS.pathComponents p))
dirFlags :: Posix.IO.OpenFileFlags
dirFlags = Posix.IO.defaultFileFlags {Posix.IO.directory = True, Posix.IO.cloexec = True}
syncDir :: FilePath -> Path -> IO ()
syncDir base p =
    translate "syncDirectory" p $
        bracket (Posix.IO.openFd (path base p) Posix.IO.ReadOnly dirFlags) Posix.IO.closeFd Posix.Unistd.fileSynchronise

syncParent :: FilePath -> Path -> IO ()
syncParent base p =
    bracket
        (Posix.IO.openFd (FilePath.takeDirectory (path base p)) Posix.IO.ReadOnly dirFlags)
        Posix.IO.closeFd
        Posix.Unistd.fileSynchronise
open :: FilePath -> Path -> OpenMode -> IO LinuxFile
open base p mode = translate "openFile" p $ mask_ $ do
    let access = if mode == ReadOnly then Posix.IO.ReadOnly else Posix.IO.ReadWrite
        flags =
            Posix.IO.defaultFileFlags
                { Posix.IO.creat = if mode == CreateNew || mode == OpenOrCreate then Just 0o600 else Nothing
                , Posix.IO.exclusive = mode == CreateNew
                , Posix.IO.cloexec = True
                }
    fd <- Posix.IO.openFd (path base p) access flags
    ( when (mode == CreateNew || mode == OpenOrCreate) (syncParent base p)
            >> pure (LinuxFile fd p)
        )
        `onException` Posix.IO.closeFd fd
close :: LinuxFile -> IO ()
close (LinuxFile fd p) = translate "closeFile" p (Posix.IO.closeFd fd)
lock :: LinuxFile -> IO ()
lock (LinuxFile fd p) = translate "lockExclusive" p (Native.lockExclusive fd)
readFileAt :: LinuxFile -> Offset -> Int -> IO ByteString
readFileAt (LinuxFile fd p) (Offset off) count = translate "readAt" p $ do
    range "readAt" p off count
    if count == 0
        then pure ByteString.empty
        else allocaBytes count $ \buf -> do
            let loop done
                    | done == count = pure done
                    | otherwise = do
                        let n = min (count - done) 0x7ffff000
                        got <- Native.readAt fd (buf `plusPtr` done) n (fromIntegral off + fromIntegral done)
                        if got == 0 then pure done else loop (done + got)
            got <- loop 0
            ByteString.packCStringLen (castPtr buf, got)
writeFileAt :: LinuxFile -> Offset -> ByteString -> IO ()
writeFileAt (LinuxFile fd p) (Offset off) bytes = translate "writeAt" p $ do
    let count = ByteString.length bytes
    range "writeAt" p off count
    ByteString.useAsCString bytes $ \buf ->
        let
            loop done
                | done == count = pure ()
                | otherwise = do
                    let n = min (count - done) 0x7ffff000
                    written <- Native.writeAt fd (buf `plusPtr` done) n (fromIntegral off + fromIntegral done)
                    if written == 0
                        then throwIO (FSException "writeAt" (Just p) OtherIOError "write made no progress")
                        else loop (done + written)
         in
            loop 0
size :: LinuxFile -> IO Size
size (LinuxFile fd p) = translate "getFileSize" p $ do
    n <- Posix.Files.fileSize <$> Posix.Files.getFdStatus fd
    if n < 0 then invalid "getFileSize" p "negative file size" else pure (Size (fromIntegral n))
truncateFile :: LinuxFile -> Size -> IO ()
truncateFile (LinuxFile fd p) (Size n) = translate "setFileSize" p $ do
    when (toInteger n > maxOffset) (invalid "setFileSize" p "size outside signed 64-bit range")
    Posix.Files.setFdSize fd (fromIntegral n)
sync :: LinuxFile -> IO ()
sync (LinuxFile fd p) = translate "syncFile" p (Posix.Unistd.fileSynchronise fd)
move :: FilePath -> Bool -> Path -> Path -> IO ()
move base replace a b = translate (if replace then "replaceFile" else "renameFile") a $ do
    unless (FS.parent a /= Nothing && FS.parent a == FS.parent b) (invalid "rename" a "source and destination must share a parent")
    if replace then Posix.Files.rename (path base a) (path base b) else noReplace a (path base a) (path base b)
    syncParent base b

-- EINVAL from renameat2 may also have other causes, but with fixed flags and
-- same-parent paths it can indicate unsupported RENAME_NOREPLACE.
noReplace :: Path -> FilePath -> FilePath -> IO ()
noReplace p a b =
    Native.renameNoReplace a b `catch` \e ->
        if (Errno <$> ioe_errno (e :: IOException)) == Just Error.eINVAL
            then throwIO (FSException "renameFile" (Just p) UnsupportedOperation (displayException e))
            else throwIO e

remove :: FilePath -> Bool -> Path -> IO ()
remove base isDir p = translate (if isDir then "removeDirectory" else "removeFile") p $ do
    when (FS.parent p == Nothing) (invalid "remove" p "cannot remove root")
    let operation = if isDir then Posix.Directory.removeDirectory else Posix.Files.removeLink
    operation (path base p) `catch` \e -> if isDoesNotExistError e then pure () else throwIO (e :: IOException)
    syncParent base p
mkdir :: FilePath -> Path -> IO ()
mkdir base p = translate "createDirectory" p $ do
    when (FS.parent p == Nothing) (invalid "createDirectory" p "cannot create root")
    Posix.Directory.createDirectory (path base p) 0o700
    syncParent base p
list :: FilePath -> Path -> IO [FileName]
list base p = translate "listDirectory" p $ do
    names <- Directory.listDirectory (path base p)
    mapM (either (invalid "listDirectory" p) pure . FS.fileName) names
