{-# LANGUAGE ForeignFunctionInterface #-}

{- | The Linux operations not exposed by the unix package. The C functions
return negative errno so it cannot be lost crossing the FFI boundary.
-}
module ConventDB.FS.Linux.Native
    ( lockExclusive
    , readAt
    , writeAt
    , renameNoReplace
    ) where

import Foreign (Int64, Ptr)
import Foreign.C (CInt (CInt), CSize (CSize), CString, Errno (Errno), errnoToIOError)
import GHC.Foreign qualified as Foreign
import GHC.IO.Encoding (getFileSystemEncoding)
import System.Posix.Types (Fd (Fd))

foreign import ccall safe "cv_lock" c_lock :: CInt -> IO CInt
foreign import ccall safe "cv_read" c_read :: CInt -> Ptr a -> CSize -> Int64 -> IO Int64
foreign import ccall safe "cv_write" c_write :: CInt -> Ptr a -> CSize -> Int64 -> IO Int64
foreign import ccall safe "cv_rename_noreplace" c_rename :: CString -> CString -> IO CInt

check :: (Integral a, Ord a) => String -> a -> IO a
check op result
    | result < 0 = ioError (errnoToIOError op (Errno (fromIntegral (negate result))) Nothing Nothing)
    | otherwise = pure result

lockExclusive :: Fd -> IO ()
lockExclusive (Fd fd) = c_lock fd >>= check "flock" >> pure ()

readAt :: Fd -> Ptr a -> Int -> Int64 -> IO Int
readAt (Fd fd) ptr count off = fromIntegral <$> (c_read fd ptr (fromIntegral count) off >>= check "pread")

writeAt :: Fd -> Ptr a -> Int -> Int64 -> IO Int
writeAt (Fd fd) ptr count off = fromIntegral <$> (c_write fd ptr (fromIntegral count) off >>= check "pwrite")

renameNoReplace :: FilePath -> FilePath -> IO ()
renameNoReplace a b = do
    encoding <- getFileSystemEncoding
    Foreign.withCString encoding a $ \x -> Foreign.withCString encoding b $ \y ->
        c_rename x y >>= check "renameat2" >> pure ()
