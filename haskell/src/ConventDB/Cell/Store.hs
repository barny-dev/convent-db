-- | Serialized Cell file operations. Callers hold the identity's exclusive file turn.
module ConventDB.Cell.Store
    ( StoreError (..)
    , open
    , install
    , remove
    ) where

import Control.Exception (Exception, catch, throwIO)
import Control.Monad (unless, when)
import ConventDB.Cell.Codec qualified as Codec
import ConventDB.Cell.Types (Binding (Binding), Snapshot)
import ConventDB.FS (FS, FSError (AlreadyExists, NotFound), FSException, Offset (Offset), OpenMode (OpenOrCreate, ReadOnly), Path, Size (Size))
import ConventDB.FS qualified as FS
import ConventDB.WSID (WSID)
import Data.ByteString qualified as ByteString
import Numeric (showHex)

newtype StoreError = StoreError String deriving (Eq, Show)
instance Exception StoreError

component :: String -> FS.FileName
component = either error id . FS.fileName

parentDir :: Path
parentDir = FS.root FS.</> component "su"

unitDir :: Binding -> Path
unitDir (Binding _ suid _) = parentDir FS.</> component (replicate (16 - length hex) '0' ++ hex)
  where
    hex = showHex suid ""

filePath :: Binding -> Path
filePath bound = unitDir bound FS.</> component "state.dat"

ensureDir :: FS f -> Path -> Path -> IO ()
ensureDir fs parent child = do
    FS.createDirectory fs child `catch` \e ->
        if FS.fsError e == AlreadyExists
            then do
                _ <- FS.listDirectory fs child
                FS.syncDirectory fs parent
            else throwIO (e :: FSException)

open :: FS f -> Binding -> IO Snapshot
open fs bound = FS.withFile fs (filePath bound) ReadOnly $ \handle -> do
    Size size <- FS.getFileSize fs handle
    unless (size >= 68 && size <= 65604) (throwIO (StoreError "invalid Cell file size"))
    header <- FS.readExactlyAt fs handle (Offset 0) 64
    n <- either (throwIO . StoreError) pure (Codec.validateFileSize (fromIntegral size) header)
    rest <- FS.readExactlyAt fs handle (Offset 64) (n + 4)
    either (throwIO . StoreError) pure (Codec.decodeFile bound (header <> rest))

-- Caller must serialize and reject stale captured snapshots before invoking this.
install :: FS f -> Binding -> Snapshot -> IO ()
install fs bound snapshot = do
    bytes <- either (throwIO . StoreError) pure (Codec.encodeFile bound snapshot)
    ensureDir fs FS.root parentDir
    ensureDir fs parentDir (unitDir bound)
    FS.withFile fs (filePath bound) OpenOrCreate $ \handle -> do
        FS.writeAt fs handle (Offset 0) bytes
        FS.setFileSize fs handle (Size (fromIntegral (lengthBytes bytes)))
        FS.syncFile fs handle
  where
    lengthBytes = ByteString.length

-- The caller supplies verified durable tombstone and exclusive ownership evidence.
remove :: FS f -> Binding -> WSID -> WSID -> Bool -> Bool -> IO ()
remove fs bound deletion frontier durableTombstone exclusive = do
    unless (frontier >= deletion && durableTombstone && exclusive) (throwIO (StoreError "Cell removal prerequisites not met"))
    parentPresent <- existsDirectory fs parentDir
    if parentPresent
        then do
            present <- existsDirectory fs (unitDir bound)
            when present (FS.removeFile fs (filePath bound))
            FS.removeDirectory fs (unitDir bound)
        else FS.syncDirectory fs FS.root

existsDirectory :: FS f -> Path -> IO Bool
existsDirectory fs dir =
    (FS.listDirectory fs dir >> pure True) `catch` \e ->
        if FS.fsError e /= NotFound
            then throwIO (e :: FSException)
            else case (FS.parent dir, reverse (FS.pathComponents dir)) of
                (Just parent, name : _) -> do
                    names <- FS.listDirectory fs parent
                    if name `elem` names then throwIO e else pure False
                _ -> throwIO e
