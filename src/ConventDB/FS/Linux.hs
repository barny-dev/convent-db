{-# LANGUAGE ForeignFunctionInterface #-}
module ConventDB.FS.Linux (LinuxFile, newLinuxFS) where

import Prelude hiding (readFile)
import ConventDB.FS
import Control.Exception (mask_, throwIO, try, IOException, displayException)
import Control.Monad (unless, when)
import qualified Data.ByteString as BS
import Foreign
import Foreign.C
import qualified System.Directory as D
import qualified System.FilePath as FP

foreign import ccall safe "cv_open" c_open :: CString -> CInt -> IO CInt
foreign import ccall safe "cv_close" c_close :: CInt -> IO CInt
foreign import ccall safe "cv_lock" c_lock :: CInt -> IO CInt
foreign import ccall safe "cv_read" c_read :: CInt -> Ptr a -> CSize -> Int64 -> IO Int64
foreign import ccall safe "cv_write" c_write :: CInt -> Ptr a -> CSize -> Int64 -> IO Int64
foreign import ccall safe "cv_size" c_size :: CInt -> Ptr Int64 -> IO CInt
foreign import ccall safe "cv_truncate" c_truncate :: CInt -> Int64 -> IO CInt
foreign import ccall safe "cv_sync" c_sync :: CInt -> IO CInt
foreign import ccall safe "cv_parent_sync" c_parent_sync :: CString -> IO CInt
foreign import ccall safe "cv_rename" c_rename :: CString -> CString -> CInt -> IO CInt
foreign import ccall safe "cv_remove" c_remove :: CString -> CInt -> IO CInt
foreign import ccall safe "cv_mkdir" c_mkdir :: CString -> IO CInt
foreign import ccall unsafe "cv_err_kind" c_err_kind :: CInt -> IO CInt

data LinuxFile = LinuxFile CInt Path

failure :: String -> Path -> CInt -> IO a
failure op p code = do
  k <- c_err_kind (negate code)
  let category = case k of
        1 -> NotFound; 2 -> AlreadyExists; 3 -> PermissionDenied
        4 -> StorageExhausted; 5 -> InvalidArgument; 6 -> UnsupportedOperation
        7 -> LockUnavailable; _ -> OtherIOError
  throwIO (FSException op (Just p) category ("errno " ++ show (negate code)))

check :: String -> Path -> CInt -> IO ()
check op p n = when (n < 0) (failure op p n)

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
  let path p = foldl (FP.</>) absolute (map fileNameString (pathComponents p))
      withPath p k = withCString (path p) k
      open p mode = mask_ $ withPath p $ \s -> do
        let m = case mode of ReadOnly -> 0; ReadWrite -> 1; CreateNew -> 2; OpenOrCreate -> 3
        fd <- c_open s m
        if fd < 0 then failure "openFile" p fd else do
          -- A successful creating open includes the parent barrier. Closing on
          -- failure does not undo a name which may already have been created.
          when (mode == CreateNew || mode == OpenOrCreate) $ do
            result <- c_parent_sync s
            when (result < 0) $ do
              _ <- c_close fd
              failure "openFile: parent sync" p result
          pure (LinuxFile fd p)
      close (LinuxFile fd p) = c_close fd >>= check "closeFile" p
      lock (LinuxFile fd p) = c_lock fd >>= check "lockExclusive" p
      readFileAt (LinuxFile fd p) (Offset off) count = do
        range "readAt" p off count
        if count == 0 then pure BS.empty else allocaBytes count $ \buf -> do
          let loop done
                | done == count = pure done
                | otherwise = do
                    let n = min (count-done) 0x7ffff000
                    got <- c_read fd (buf `plusPtr` done) (fromIntegral n) (fromIntegral off + fromIntegral done)
                    if got < 0 then failure "readAt" p (fromIntegral got)
                    else if got == 0 then pure done else loop (done + fromIntegral got)
          got <- loop 0
          BS.packCStringLen (castPtr buf, got)
      writeFileAt (LinuxFile fd p) (Offset off) bytes = do
        let count = BS.length bytes
        range "writeAt" p off count
        BS.useAsCString bytes $ \buf -> let
          loop done | done == count = pure ()
                    | otherwise = do
              let n = min (count-done) 0x7ffff000
              written <- c_write fd (buf `plusPtr` done) (fromIntegral n) (fromIntegral off + fromIntegral done)
              if written < 0 then failure "writeAt" p (fromIntegral written)
              else if written == 0 then throwIO (FSException "writeAt" (Just p) OtherIOError "write made no progress")
              else loop (done + fromIntegral written)
          in loop 0
      size (LinuxFile fd p) = alloca $ \out -> do
        c_size fd out >>= check "getFileSize" p
        n <- peek out
        if n < 0 then invalid "getFileSize" p "negative file size" else pure (Size (fromIntegral n))
      truncateFile (LinuxFile fd p) (Size n) = do
        when (toInteger n > maxOffset) (invalid "setFileSize" p "size outside signed 64-bit range")
        c_truncate fd (fromIntegral n) >>= check "setFileSize" p
      sync (LinuxFile fd p) = c_sync fd >>= check "syncFile" p
      move replace a b = do
        unless (parent a /= Nothing && parent a == parent b) (invalid "rename" a "source and destination must share a parent")
        withPath a $ \x -> withPath b $ \y -> c_rename x y replace >>= check "rename" a
      remove dir p = case parent p of
        Nothing -> invalid "remove" p "cannot remove root"
        Just _ -> withPath p $ \s -> c_remove s dir >>= check "remove" p
      mkdir p = case parent p of
        Nothing -> invalid "createDirectory" p "cannot create root"
        Just _ -> withPath p $ \s -> c_mkdir s >>= check "createDirectory" p
      list p = do
        result <- try (D.listDirectory (path p))
        case result of
          Left e -> throwIO (FSException "listDirectory" (Just p) OtherIOError (displayException (e :: IOException)))
          Right names -> mapM (either (invalid "listDirectory" p) pure . fileName) names
  pure FS { openFile=open, closeFile=close, lockExclusive=lock, readAt=readFileAt
          , writeAt=writeFileAt, getFileSize=size, setFileSize=truncateFile, syncFile=sync
          , renameFile=move 0, replaceFile=move 1, removeFile=remove 0
          , listDirectory=list, createDirectory=mkdir, removeDirectory=remove 1 }
