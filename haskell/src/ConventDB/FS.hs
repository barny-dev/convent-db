-- | Backend-independent filesystem operations used by ConventDB.
module ConventDB.FS
    ( Offset (..)
    , Size (..)
    , Path
    , FileName
    , root
    , fileName
    , (</>)
    , parent
    , pathComponents
    , fileNameString
    , OpenMode (..)
    , FSError (..)
    , FSException (..)
    , FS (..)
    , withFile
    , withExclusiveLock
    , readExactlyAt
    , readEntireFile
    ) where

import Control.Exception (Exception, bracket, throwIO)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.List (intercalate)
import Data.Word (Word64)

newtype Offset = Offset Word64 deriving (Eq, Ord, Show)
newtype Size = Size Word64 deriving (Eq, Ord, Show)
newtype FileName = FileName String deriving (Eq, Ord)
newtype Path = Path [FileName] deriving (Eq, Ord)

instance Show FileName where show (FileName s) = show s
instance Show Path where show (Path xs) = show (intercalate "/" (map fileNameString xs))

root :: Path
root = Path []

-- | Construct one relative path component. No separators, NUL or dot components.
fileName :: String -> Either String FileName
fileName s
    | null s || s == "." || s == ".." = Left "empty or dot path component"
    | any (`elem` ['/', '\0']) s = Left "separator or NUL in path component"
    | otherwise = Right (FileName s)

infixl 5 </>
(</>) :: Path -> FileName -> Path
Path xs </> x = Path (xs ++ [x])

parent :: Path -> Maybe Path
parent (Path []) = Nothing
parent (Path xs) = Just (Path (init xs))

pathComponents :: Path -> [FileName]
pathComponents (Path xs) = xs

fileNameString :: FileName -> String
fileNameString (FileName s) = s

data OpenMode = ReadOnly | ReadWrite | CreateNew | OpenOrCreate deriving (Eq, Show)
data FSError
    = NotFound
    | AlreadyExists
    | LockUnavailable
    | PermissionDenied
    | StorageExhausted
    | InvalidArgument
    | UnsupportedOperation
    | UnexpectedEOF
    | OtherIOError
    deriving (Eq, Show)

data FSException = FSException
    { fsOperation :: String
    , fsPath :: Maybe Path
    , fsError :: FSError
    , fsDiagnostic :: String
    }
    deriving (Show)
instance Exception FSException

data FS f = FS
    { openFile :: Path -> OpenMode -> IO f
    , closeFile :: f -> IO ()
    , lockExclusive :: f -> IO ()
    , readAt :: f -> Offset -> Int -> IO ByteString
    , writeAt :: f -> Offset -> ByteString -> IO ()
    , getFileSize :: f -> IO Size
    , setFileSize :: f -> Size -> IO ()
    , syncFile :: f -> IO ()
    , syncDirectory :: Path -> IO ()
    , renameFile :: Path -> Path -> IO ()
    , replaceFile :: Path -> Path -> IO ()
    , removeFile :: Path -> IO ()
    , listDirectory :: Path -> IO [FileName]
    , createDirectory :: Path -> IO ()
    , removeDirectory :: Path -> IO ()
    }

withFile :: FS f -> Path -> OpenMode -> (f -> IO a) -> IO a
withFile fs path mode = bracket (openFile fs path mode) (closeFile fs)

withExclusiveLock :: FS f -> Path -> (f -> IO a) -> IO a
withExclusiveLock fs path action = withFile fs path OpenOrCreate $ \f -> do
    lockExclusive fs f
    action f

readExactlyAt :: FS f -> f -> Offset -> Int -> IO ByteString
readExactlyAt fs f off count = do
    bytes <- readAt fs f off count
    if ByteString.length bytes == count
        then pure bytes
        else throwIO (FSException "readExactlyAt" Nothing UnexpectedEOF "short read")

readEntireFile :: FS f -> Path -> IO ByteString
readEntireFile fs path = withFile fs path ReadOnly $ \f -> do
    Size size <- getFileSize fs f
    if toInteger size > toInteger (maxBound :: Int)
        then throwIO (FSException "readEntireFile" (Just path) InvalidArgument "file is too large for a ByteString")
        else readExactlyAt fs f (Offset 0) (fromIntegral size)
