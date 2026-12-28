-- | Ordered catalog file effects. The caller serializes WAL-durable jobs by WSID.
module ConventDB.Catalog.Store
    ( CatalogError (..)
    , initialize
    , load
    , writeLifecycle
    ) where

import Control.Exception (Exception, throwIO)
import Control.Monad (unless)
import ConventDB.Catalog (Root)
import ConventDB.Catalog qualified as Catalog
import ConventDB.Catalog.Page qualified as Page
import ConventDB.FS (FS, Offset (Offset), OpenMode (CreateNew, ReadOnly, ReadWrite), Path, Size (Size))
import ConventDB.FS qualified as FS
import ConventDB.Storage.Content (CatalogCreate (CatalogCreate), CatalogDelete (CatalogDelete), Content (Create, Data, Delete))
import ConventDB.Storage.Content qualified as Content
import ConventDB.WSID (WSID)
import Data.Word (Word64)

newtype CatalogError = CatalogError String deriving (Eq, Show)
instance Exception CatalogError

path :: Path
path = FS.root FS.</> component "catalog" FS.</> component "catalog.dat"
  where
    component = either error id . FS.fileName

catalogDirectory :: Path
catalogDirectory = FS.root FS.</> either error id (FS.fileName "catalog")

validate :: Either String a -> IO a
validate = either (throwIO . CatalogError) pure

initialize :: FS f -> IO ()
initialize fs = do
    root <- validate Catalog.empty
    FS.createDirectory fs catalogDirectory
    FS.withFile fs path CreateNew $ \handle -> do
        FS.writeAt fs handle (Offset 0) (Page.metaBytes (Catalog.metaPage root))
        case Catalog.pages root of
            [page] -> FS.writeAt fs handle (Offset 4096) (Page.descriptorBytes page)
            _ -> throwIO (CatalogError "invalid empty catalog")
        FS.syncFile fs handle

load :: FS f -> IO Root
load fs = FS.withFile fs path ReadOnly $ \handle -> do
    Size size <- FS.getFileSize fs handle
    unless (size >= 4096) (throwIO (CatalogError "short META page"))
    meta <- FS.readExactlyAt fs handle (Offset 0) 4096 >>= validate . Page.decodeMeta
    let count = Page.allocatedPages meta
    unless (size >= count * 4096) (throwIO (CatalogError "short allocated extent"))
    let readPage :: Word64 -> IO Page.DescriptorPage
        readPage pid = FS.readExactlyAt fs handle (Offset (pid * 4096)) 4096 >>= validate . Page.decodeDescriptorPage pid
    pages <- mapM readPage [1 .. count - 1]
    validate (Catalog.recover meta pages)

-- Exact WAL images are applied without consulting damaged old pages. File sync
-- completes only the catalog effect; unit durability remains the caller's duty.
writeLifecycle :: FS f -> Word64 -> WSID -> Content -> IO ()
writeLifecycle fs suid wsid content = do
    encoded <- validate (Content.encode content)
    checked <- validate (Content.decode suid wsid encoded)
    (page, meta) <- case checked of
        Create (CatalogCreate _ p m) _ -> pure (p, m)
        Delete (CatalogDelete _ p) -> pure (p, Nothing)
        Data _ -> throwIO (CatalogError "DATA has no catalog effect")
    FS.withFile fs path ReadWrite $ \handle -> do
        FS.writeAt fs handle (Offset (Page.pageId page * 4096)) (Page.descriptorBytes page)
        case meta of
            Nothing -> pure ()
            Just m -> FS.writeAt fs handle (Offset 0) (Page.metaBytes m)
        FS.syncFile fs handle
