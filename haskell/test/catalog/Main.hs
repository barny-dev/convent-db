{-# LANGUAGE OverloadedStrings #-}

module Main (main) where

import Control.Concurrent.STM qualified as STM
import Control.Exception (bracket_, try)
import Control.Monad (foldM, unless)
import ConventDB.CRC32C qualified as CRC32C
import ConventDB.Catalog qualified as Catalog
import ConventDB.Catalog.Page qualified as Page
import ConventDB.Catalog.Store qualified as Store
import ConventDB.FS (FSError (OtherIOError), Offset (Offset))
import ConventDB.FS qualified as FS
import ConventDB.FS.Linux qualified as Linux
import ConventDB.FS.Simulated (Fault (Fail))
import ConventDB.FS.Simulated qualified as Simulated
import ConventDB.Metadata qualified as Metadata
import ConventDB.Service qualified as Service
import ConventDB.Storage.Content (Content (Data))
import ConventDB.Storage.Content qualified as Content
import ConventDB.WAL qualified as WAL
import ConventDB.WSID (WSID (WSID))
import Data.Bits (shiftR)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.IORef qualified as IORef
import Data.Maybe (isJust, isNothing)
import Data.Word (Word32, Word64)
import System.Directory qualified as Directory
import System.FilePath qualified as FilePath
import System.Posix.Process (getProcessID)

assert :: String -> Bool -> IO ()
assert label ok = unless ok (error label)
right :: Either String a -> IO a
right = either error pure
isLeft :: Either a b -> Bool
isLeft (Left _) = True
isLeft _ = False
le32 :: Word32 -> ByteString
le32 n = ByteString.pack [fromIntegral (n `shiftR` (8 * i)) | i <- [0 .. 3]]
le64 :: Word64 -> ByteString
le64 n = ByteString.pack [fromIntegral (n `shiftR` (8 * i)) | i <- [0 .. 7]]
replace :: Int -> ByteString -> ByteString -> ByteString
replace n patch bytes = ByteString.take n bytes <> patch <> ByteString.drop (n + ByteString.length patch) bytes
sealPage :: ByteString -> ByteString
sealPage bytes = replace 60 (le32 (CRC32C.crc32c (ByteString.take 60 bytes <> ByteString.drop 64 bytes))) bytes
create :: Word64 -> Word64 -> Catalog.Root -> IO (ByteString, Catalog.Root, Content)
create suid wsid root = right (Catalog.prepareCreate suid 1 1 "abc" root >>= Catalog.materialize (WSID wsid))

main :: IO ()
main = do
    root <- right Catalog.empty
    let meta = Page.metaBytes (Catalog.metaPage root)
        metaHead = "CVDB-CAT" <> le64 2 <> ByteString.replicate 4076 0
        expectedMeta = metaHead <> le32 (CRC32C.crc32c metaHead)
        descriptorHead = le64 1 <> ByteString.replicate 4088 0
        expectedPage = sealPage descriptorHead
    assert "META independent fixture" (meta == expectedMeta)
    assert "descriptor independent fixture" (map Page.descriptorBytes (Catalog.pages root) == [expectedPage])
    let changed = replace 8 "\1" expectedPage
    assert "header checksum covers left side" (isLeft (Page.decodeDescriptorPage 1 changed))
    assert "checksum covers slots" (isLeft (Page.decodeDescriptorPage 1 (replace 100 "\1" expectedPage)))
    assert "semantic reserved check" (isLeft (Page.decodeDescriptorPage 1 (sealPage changed)))
    (first, r1, c1) <- create 17 1 root
    let descriptorFixture = le64 17 <> le32 1 <> le32 1 <> le64 1 <> le64 0 <> "\1" <> ByteString.replicate 31 0
        createdPage = sealPage (replace 64 descriptorFixture expectedPage)
        createFixture = "\1\0" <> createdPage <> le32 3 <> "abc"
    assert "independent CREATE fixture" (first == createFixture)
    let badType = sealPage (replace 72 (le32 0) createdPage)
        badReserve = sealPage (replace 97 "\1" createdPage)
        badState = sealPage (replace 96 "\4" createdPage)
    assert "zero type rejected" (isLeft (Page.decodeDescriptorPage 1 badType))
    assert "slot reserve rejected" (isLeft (Page.decodeDescriptorPage 1 badReserve))
    assert "unknown state rejected" (isLeft (Page.decodeDescriptorPage 1 badState))
    assert "zero creation rejected" (isLeft (Page.decodeDescriptorPage 1 (sealPage (replace 80 (le64 0) createdPage))))
    assert "active deletion rejected" (isLeft (Page.decodeDescriptorPage 1 (sealPage (replace 88 (le64 2) createdPage))))
    assert "bad placement" (isLeft (Page.decodeDescriptorPage 2 createdPage))
    let badFree = sealPage (replace 64 "\1" expectedPage)
        changedMeta = replace 20 "\1" expectedMeta
        validCrcBadMeta = replace 4092 (le32 (CRC32C.crc32c (ByteString.take 4092 changedMeta))) changedMeta
    assert "FREE must be zero" (isLeft (Page.decodeDescriptorPage 1 badFree))
    let badCount = replace 8 (le64 maxBound) expectedMeta
        badCountCrc = replace 4092 (le32 (CRC32C.crc32c (ByteString.take 4092 badCount))) badCount
    assert "impossible page count" (isLeft (Page.decodeMeta badCountCrc))
    assert "META reserved bytes" (isLeft (Page.decodeMeta validCrcBadMeta))
    assert "META checksum" (isLeft (Page.decodeMeta (replace 100 "\1" expectedMeta)))
    assert "CREATE size" (ByteString.length first == 4105)
    emptyPlan <- right (Catalog.prepareCreate 18 1 1 "" root)
    (emptyBytes, _, emptyContent) <- right (Catalog.materialize (WSID 1) emptyPlan)
    assert "empty CREATE exact fixture" (emptyBytes == "\1\0" <> sealPage (replace 64 (le64 18 <> le32 1 <> le32 1 <> le64 1 <> le64 0 <> "\1" <> ByteString.replicate 31 0) expectedPage) <> le32 0)
    assert "empty CREATE" (ByteString.length emptyBytes == 4102 && Content.decode 18 (WSID 1) emptyBytes == Right emptyContent)
    assert "CREATE tag" (ByteString.take 2 first == "\1\0")
    assert "CREATE roundtrip" (Content.decode 17 (WSID 1) first == Right c1)
    page1 <- case Catalog.pages r1 of
        [page] -> pure page
        _ -> error "expected one descriptor page"
    emptyPage <- right (Page.newDescriptorPage 1)
    let freeCreate = Content.Create (Content.CatalogCreate 0 emptyPage Nothing) ""
        activeDelete = Content.Delete (Content.CatalogDelete 0 page1)
    assert "encode FREE rejected" (isLeft (Content.encode 17 (WSID 1) freeCreate))
    assert "encode ACTIVE delete rejected" (isLeft (Content.encode 17 (WSID 1) activeDelete))
    assert "encode create wrong SUID" (isLeft (Content.encode 18 (WSID 1) c1))
    assert "encode create wrong WSID" (isLeft (Content.encode 17 (WSID 2) c1))
    assert "encode negative slot" (isLeft (Content.encode 17 (WSID 1) (Content.Create (Content.CatalogCreate (-1) page1 Nothing) "")))
    assert "encode large slot" (isLeft (Content.encode 17 (WSID 1) (Content.Create (Content.CatalogCreate 63 page1 Nothing) "")))
    assert "encode create fixture" (Content.encode 17 (WSID 1) c1 == Right first)
    assert "maximum declared payload bounded" (isLeft (Content.decode 17 (WSID 1) (replace 4098 (le32 maxBound) first)))
    let descriptor = Catalog.retainedLookup 17 r1
    case descriptor of
        Nothing -> error "missing fixture"
        Just d -> do
            duplicate <- right (Page.putDescriptor 1 d page1)
            assert "duplicate identities rejected" (isLeft (Catalog.recover (Catalog.metaPage r1) [duplicate]))
    assert "invalid target slot" (isLeft (Content.decode 17 (WSID 1) (replace 1 "\63" first)))
    assert "outer SUID" (isLeft (Content.decode 18 (WSID 1) first))
    assert "outer WSID" (isLeft (Content.decode 17 (WSID 2) first))
    assert "bad length" (isLeft (Content.decode 17 (WSID 1) (ByteString.take 4104 first)))
    assert "bad remainder" (isLeft (Content.decode 17 (WSID 1) (first <> "x")))
    (_second, r2, c2) <- create 5 2 r1
    let plan = Catalog.prepareCreate 6 1 1 "" r2
    p <- right plan
    assert "builder deterministic" (Catalog.materialize (WSID 3) p == Catalog.materialize (WSID 3) p)
    (built3, _, _) <- right (Catalog.materialize (WSID 3) p)
    (built4, _, _) <- right (Catalog.materialize (WSID 4) p)
    assert "builder uses candidate WSID" (built3 /= built4 && isLeft (Content.decode 6 (WSID 4) built3))
    assert "earlier root unchanged" (length (Catalog.enumerate (WSID 99) r1) == 1)
    assert "ordered enumeration" (map Page.descriptorSuid (Catalog.enumerate (WSID 2) r2) == [5, 17])
    dp <- right (Catalog.prepareDelete 17 r2)
    (deleted, r3, cd) <- right (Catalog.materialize (WSID 3) dp)
    let descriptorTombstone = le64 17 <> le32 1 <> le32 1 <> le64 1 <> le64 3 <> "\2" <> ByteString.replicate 31 0
        secondDescriptor = le64 5 <> le32 1 <> le32 1 <> le64 2 <> le64 0 <> "\1" <> ByteString.replicate 31 0
        deletedPage = sealPage (replace 128 secondDescriptor (replace 64 descriptorTombstone expectedPage))
    assert "independent DELETE fixture" (deleted == "\2\0" <> deletedPage)
    tombPage <- case Catalog.pages r3 of
        [page] -> pure page
        _ -> error "expected tombstone page"
    let tombCreate = Content.Create (Content.CatalogCreate 0 tombPage Nothing) ""
    assert "CREATE tombstone rejected" (isLeft (Content.encode 17 (WSID 1) tombCreate))
    assert "DELETE wrong SUID rejected" (isLeft (Content.encode 18 (WSID 3) cd))
    assert "DELETE wrong WSID rejected" (isLeft (Content.encode 17 (WSID 4) cd))
    assert "encode delete fixture" (Content.encode 17 (WSID 3) cd == Right deleted)
    assert "tombstone invalid order" (isLeft (Page.decodeDescriptorPage 1 (sealPage (replace 88 (le64 1) deletedPage))))
    assert "DELETE trailing byte" (isLeft (Content.decode 17 (WSID 3) (deleted <> "x")))
    assert "DELETE size" (ByteString.length deleted == 4098)
    assert "DELETE roundtrip" (Content.decode 17 (WSID 3) deleted == Right cd)
    assert "immediate cutoff" (isNothing (Catalog.lookupVisible 17 (WSID 2) r2 r3))
    assert "retained tombstone" (case Catalog.retainedLookup 17 r3 of Just d -> Page.descriptorState d == Page.Tombstone (WSID 3); _ -> False)
    assert "pending enumeration" (map Page.descriptorSuid (Catalog.enumerate (WSID 2) r3) == [5, 17])
    assert "published enumeration" (map Page.descriptorSuid (Catalog.enumerate (WSID 3) r3) == [5])
    assert "reuse rejected below P" (isLeft (Catalog.enableReuse 17 (WSID 3) (Catalog.ReuseEvidence True (WSID 2) True) r3))
    assert "reuse rejected without cleanup" (isLeft (Catalog.enableReuse 17 (WSID 3) (Catalog.ReuseEvidence True (WSID 3) False) r3))
    reusable <- right (Catalog.enableReuse 17 (WSID 3) (Catalog.ReuseEvidence True (WSID 3) True) r3)
    (_, afterOther, _) <- create 42 4 reusable
    assert "serialized mutation retains reuse and other creation" (isJust (Catalog.retainedLookup 42 afterOther) && isJust (Catalog.retainedLookup 17 afterOther))
    assert "failed cleanup preserves snapshot" (isLeft (Catalog.enableReuse 17 (WSID 4) (Catalog.ReuseEvidence True (WSID 4) True) afterOther) && isJust (Catalog.retainedLookup 42 afterOther))
    assert "stale cleanup" (isLeft (Catalog.enableReuse 17 (WSID 4) (Catalog.ReuseEvidence True (WSID 4) True) reusable))
    r63 <- foldM (\r n -> do (_, next, _) <- create (100 + n) (10 + n) r; pure next) root [0 .. 62]
    deleteFull <- right (Catalog.prepareDelete 100 r63)
    (_, fullDeleted, _) <- right (Catalog.materialize (WSID 99) deleteFull)
    fullReusable <- right (Catalog.enableReuse 100 (WSID 99) (Catalog.ReuseEvidence True (WSID 99) True) fullDeleted)
    (_, reused, _) <- create 999 100 fullReusable
    assert "reuse avoids growth" (Page.allocatedPages (Catalog.metaPage reused) == 2 && isNothing (Catalog.retainedLookup 100 reused))
    assert "new identity in reused slot" (isJust (Catalog.retainedLookup 999 reused))
    otherDelete <- right (Catalog.prepareDelete 101 fullDeleted)
    (_, fullOther, _) <- right (Catalog.materialize (WSID 100) otherDelete)
    fullOtherReusable <- right (Catalog.enableReuse 100 (WSID 99) (Catalog.ReuseEvidence True (WSID 99) True) fullOther)
    (_, reusedAfterOther, _) <- create 997 101 fullOtherReusable
    assert "serialized cleanup and lifecycle retain both changes" (case Catalog.retainedLookup 101 reusedAfterOther of Just retained -> Page.descriptorState retained == Page.Tombstone (WSID 100); _ -> False)
    assert "reuse preserves new identity" (isJust (Catalog.retainedLookup 997 reusedAfterOther) && isNothing (Catalog.retainedLookup 100 reusedAfterOther))
    assert "stale cleanup after reuse" (isLeft (Catalog.enableReuse 100 (WSID 99) (Catalog.ReuseEvidence True (WSID 99) True) reused))
    (growth, r64, growthContent) <- create 1000 100 r63
    assert "growth" (Page.allocatedPages (Catalog.metaPage r64) == 3 && ByteString.length growth == 4105 + 4096)
    wrongMeta <- right (Page.newMeta 4)
    let badGrowth = replace 4105 (Page.metaBytes wrongMeta) growth
    case growthContent of
        Content.Create (Content.CatalogCreate slot pg _) payload ->
            assert "encode growth META mismatch" (isLeft (Content.encode 1000 (WSID 100) (Content.Create (Content.CatalogCreate slot pg (Just wrongMeta)) payload)))
        _ -> error "expected growth CREATE"
    assert "growth META mismatch" (isLeft (Content.decode 1000 (WSID 100) badGrowth))
    let opaqueCodecs = Content.StorageCodecs (Content.Codec id Right) (Content.Codec id Right)
    case Content.decode 1000 (WSID 100) growth of
        Right (Content.Create _ body) -> assert "typed create receives only payload" (Content.decodeTypedCreate opaqueCodecs body == Right "abc")
        _ -> error "expected decoded growth CREATE"
    case Content.decode 0 (WSID 0) "\3xyz" of
        Right (Content.Data body) -> assert "typed data receives only body" (Content.decodeTypedData opaqueCodecs body == Right "xyz")
        _ -> error "expected decoded DATA"
    (fs, control) <- Simulated.newSimulatedFS
    Store.initialize fs
    loaded <- Store.load fs
    assert "initialized" (loaded == root)
    trace <- IORef.newIORef ([] :: [(Word64, ByteString)])
    operationsTrace <- IORef.newIORef ([] :: [String])
    let traced = fs {FS.writeAt = \h (Offset offset) bytes -> IORef.modifyIORef' operationsTrace (++ ["write " ++ show offset]) >> IORef.modifyIORef' trace (++ [(offset, bytes)]) >> FS.writeAt fs h (Offset offset) bytes, FS.syncFile = \h -> IORef.modifyIORef' operationsTrace (++ ["sync"]) >> FS.syncFile fs h}
    invalidLifecycle <- try (Store.writeLifecycle traced 17 (WSID 1) freeCreate) :: IO (Either Store.CatalogError ())
    assert "invalid record rejected" (isLeft invalidLifecycle)
    badIdentity <- try (Store.writeLifecycle traced 18 (WSID 1) c1) :: IO (Either Store.CatalogError ())
    beforeWrites <- IORef.readIORef trace
    assert "reject invalid lifecycle before writing" (isLeft badIdentity && null beforeWrites)
    Store.writeLifecycle traced 17 (WSID 1) c1
    Store.writeLifecycle traced 5 (WSID 2) c2
    writes <- IORef.readIORef trace
    assert "exact retained page writes" (map snd writes == [ByteString.take 4096 (ByteString.drop 2 first), ByteString.take 4096 (ByteString.drop 2 _second)])
    operations <- IORef.readIORef operationsTrace
    assert "ordered page writes" (operations == ["write 4096", "sync", "write 4096", "sync"])
    loaded2 <- Store.load fs
    assert "reopen" (Catalog.enumerate (WSID 2) loaded2 == Catalog.enumerate (WSID 2) r2)
    Simulated.injectFault control "syncFile" 1 (Fail OtherIOError)
    result <- try (Store.writeLifecycle fs 17 (WSID 3) cd) :: IO (Either FS.FSException ())
    assert "sync failure propagated" (isLeft result)
    Store.writeLifecycle fs 17 (WSID 3) cd
    loadedTombstone <- Store.load fs
    assert "reopen retains tombstone" (case Catalog.retainedLookup 17 loadedTombstone of Just d -> Page.descriptorState d == Page.Tombstone (WSID 3); _ -> False)
    filledAfterReopen <- foldM (\r n -> do (_, next, _) <- create (200 + n) (200 + n) r; pure next) loadedTombstone [0 .. 60]
    (_, afterReopenGrowth, _) <- create 500 500 filledAfterReopen
    assert "reopen does not automatically enable reuse" (Page.allocatedPages (Catalog.metaPage afterReopenGrowth) == 3)
    let catalogPath = FS.root FS.</> either error id (FS.fileName "catalog") FS.</> either error id (FS.fileName "catalog.dat")
    FS.withFile fs catalogPath FS.ReadWrite $ \h -> FS.writeAt fs h (Offset 4096) (ByteString.replicate 4096 255)
    corrupted <- try (Store.load fs) :: IO (Either Store.CatalogError Catalog.Root)
    assert "corrupt untouched page rejected" (isLeft corrupted)
    Store.writeLifecycle fs 5 (WSID 2) c2
    repaired <- Store.load fs
    assert "replay repairs damaged page" (Catalog.enumerate (WSID 2) repaired == Catalog.enumerate (WSID 2) r2)
    FS.withFile fs catalogPath FS.ReadWrite $ \h -> FS.setFileSize fs h (FS.Size 4097)
    short <- try (Store.load fs) :: IO (Either Store.CatalogError Catalog.Root)
    assert "short extent rejected" (isLeft short)
    Store.writeLifecycle fs 5 (WSID 2) c2
    FS.withFile fs catalogPath FS.ReadWrite $ \h -> FS.writeAt fs h (Offset 8192) "stale"
    _ <- Store.load fs
    (growthFS, _) <- Simulated.newSimulatedFS
    Store.initialize growthFS
    fullPage <- case Catalog.pages r63 of
        [page] -> pure page
        _ -> error "expected one full descriptor page"
    FS.withFile growthFS catalogPath FS.ReadWrite $ \h -> do
        FS.writeAt growthFS h (Offset 4096) (Page.descriptorBytes fullPage)
        FS.writeAt growthFS h (Offset 0) (ByteString.replicate 4096 255)
        FS.writeAt growthFS h (Offset 8192) (ByteString.replicate 4096 255)
    growthTrace <- IORef.newIORef ([] :: [String])
    growthWrites <- IORef.newIORef ([] :: [(Word64, ByteString)])
    let tracedGrowth = growthFS {FS.writeAt = \h (Offset offset) bytes -> IORef.modifyIORef' growthTrace (++ ["write " ++ show offset]) >> IORef.modifyIORef' growthWrites (++ [(offset, bytes)]) >> FS.writeAt growthFS h (Offset offset) bytes, FS.syncFile = \h -> IORef.modifyIORef' growthTrace (++ ["sync"]) >> FS.syncFile growthFS h}
    Store.writeLifecycle tracedGrowth 1000 (WSID 100) growthContent
    growthOperations <- IORef.readIORef growthTrace
    assert "growth ordering" (growthOperations == ["write 8192", "write 0", "sync"])
    writtenGrowth <- IORef.readIORef growthWrites
    assert "exact growth bytes" (writtenGrowth == [(8192, ByteString.take 4096 (ByteString.drop 2 growth)), (0, ByteString.drop 4105 growth)])
    recoveredGrowth <- Store.load growthFS
    assert "growth replay repairs META and descriptor" (Catalog.enumerate (WSID 100) recoveredGrowth == Catalog.enumerate (WSID 100) r64)
    directory <- Directory.getTemporaryDirectory
    pid <- getProcessID
    let linuxPath = directory FilePath.</> ("convent-catalog-" ++ show pid)
    bracket_ (Directory.createDirectory linuxPath) (Directory.removePathForcibly linuxPath) $ do
        linuxFS <- Linux.newLinuxFS linuxPath
        Store.initialize linuxFS
        Store.writeLifecycle linuxFS 17 (WSID 1) c1
        linuxRoot <- Store.load linuxFS
        assert "Linux reopen" (Catalog.enumerate (WSID 1) linuxRoot == Catalog.enumerate (WSID 1) r1)
    (walFS, _) <- Simulated.newSimulatedFS
    Metadata.createReclamation walFS
    let walPath = FS.root FS.</> either error id (FS.fileName "wal")
    FS.createDirectory walFS walPath
    service <- WAL.start walFS walPath (WAL.defaultConfig {WAL.queueCapacity = 3}) (const (pure ())) (const (pure ()))
    let wal = Service.handle service
    hook <- STM.newTVarIO Nothing
    walPlan <- right (Catalog.prepareCreate 17 1 1 "abc" root)
    let builder w = case Catalog.materialize w walPlan of
            Right (frame, _, _) -> frame
            Left err -> error err
    submitted <- WAL.submit wal 17 builder (STM.writeTVar hook . Just)
    assert "WAL builder accepted" (submitted == WAL.Submitted (WSID 1))
    observed <- STM.readTVarIO hook
    assert "WAL success hook" (observed == Just (WSID 1))
    (_, installed, _) <- right (Catalog.materialize (WSID 1) walPlan)
    assert "install after acceptance" (isJust (Catalog.retainedLookup 17 installed))
    secondPlan <- right (Catalog.prepareCreate 5 1 1 "abc" installed)
    let secondBuilder w = case Catalog.materialize w secondPlan of
            Right (frame, _, _) -> frame
            Left err -> error err
    secondResult <- WAL.submit wal 5 secondBuilder (const (pure ()))
    assert "second WAL admission" (secondResult == WAL.Submitted (WSID 2))
    (firstBytes, _, firstContent) <- right (Catalog.materialize (WSID 1) walPlan)
    (secondBytes, installed2, secondContent) <- right (Catalog.materialize (WSID 2) secondPlan)
    firstEntries <- WAL.withRange wal 17 (WSID 0) (WSID 2) pure
    secondEntries <- WAL.withRange wal 5 (WSID 0) (WSID 2) pure
    let contentOf entry = ByteString.take (ByteString.length (WAL.entryFrame entry) - 25) (ByteString.drop 21 (WAL.entryFrame entry))
    assert "retained WAL bytes equal ordered store images" (firstBytes == first && secondBytes == _second)
    assert "first actual WAL content" (map contentOf firstEntries == [firstBytes])
    assert "second actual WAL content" (map contentOf secondEntries == [secondBytes])
    assert "first WAL decoded image" (map (Content.decode 17 (WSID 1) . contentOf) firstEntries == [Right firstContent])
    assert "second WAL decoded image" (map (Content.decode 5 (WSID 2) . contentOf) secondEntries == [Right secondContent])
    case (firstContent, secondContent) of
        (Content.Create (Content.CatalogCreate _ firstPage _) _, Content.Create (Content.CatalogCreate _ secondPage _) _) -> do
            assert "first retained image contains first only" (map (fmap Page.descriptorSuid) (take 2 (Page.descriptors firstPage)) == [Just 17, Nothing])
            assert "second retained image contains both" (map (fmap Page.descriptorSuid) (take 2 (Page.descriptors secondPage)) == [Just 17, Just 5])
        _ -> error "expected admitted CREATE records"
    assert "first root remains unchanged" (isNothing (Catalog.retainedLookup 5 installed) && isJust (Catalog.retainedLookup 17 installed2) && isJust (Catalog.retainedLookup 5 installed2))
    deletePlan <- right (Catalog.prepareDelete 17 installed2)
    gate <- STM.newTVarIO False
    let deleteBuilder w = case Catalog.materialize w deletePlan of
            Right (frame, _, _) -> frame
            Left err -> error err
    deleteResult <- WAL.submit wal 17 deleteBuilder (const (STM.writeTVar gate True))
    gateClosed <- STM.readTVarIO gate
    assert "DELETE success hook closes gate" (deleteResult == WAL.Submitted (WSID 3) && gateClosed)
    let gatedLookup closed = if closed then Nothing else Catalog.lookupVisible 17 (WSID 2) installed2 installed2
    assert "closed gate hides old root before install" (isNothing (gatedLookup gateClosed) && isJust (Catalog.lookupVisible 17 (WSID 2) installed2 installed2))
    (_, deletedRoot, _) <- right (Catalog.materialize (WSID 3) deletePlan)
    assert "DELETE installed after hook" (isNothing (Catalog.lookupVisible 17 (WSID 2) installed2 deletedRoot))
    growthPlan <- right (Catalog.prepareCreate 1000 1 1 "abc" r63)
    rejectedHook <- STM.newTVarIO False
    let growthBuilder w = case Catalog.materialize w growthPlan of
            Right (frame, _, _) -> frame
            Left err -> error err
    rejected <- WAL.submit wal 1000 growthBuilder (const (STM.writeTVar rejectedHook True))
    rejectedCalled <- STM.readTVarIO rejectedHook
    invalidHook <- STM.newTVarIO False
    let rejectedPreparation = Catalog.prepareCreate 17 1 1 "duplicate" installed2
    case rejectedPreparation of
        Left _ -> pure ()
        Right invalidPlan -> do
            _ <- WAL.submit wal 17 (either error (\(bytes, _, _) -> bytes) . (`Catalog.materialize` invalidPlan)) (const (STM.writeTVar invalidHook True))
            pure ()
    invalidCalled <- STM.readTVarIO invalidHook
    assert "invalid admission rejected before success hook" (isLeft rejectedPreparation && not invalidCalled && isJust (Catalog.retainedLookup 17 installed2))
    rejectedEntries <- WAL.withRange wal 1000 (WSID 0) (WSID 4) pure
    rejectedStatus <- STM.atomically (WAL.status wal (WSID 4))
    assert "rejected growth has no WAL entry" (null rejectedEntries)
    assert "rejected growth does not assign WSID" (rejectedStatus == WAL.Unknown)
    assert "rejected growth preserves state and gate" (rejected == WAL.AtCapacity && not rejectedCalled && Page.allocatedPages (Catalog.metaPage r63) == 2)
    assert "DATA golden" (Content.encode 0 (WSID 0) (Data "xyz") == Right "\3xyz" && Content.decode 0 (WSID 0) "\3xyz" == Right (Data "xyz"))
    assert "unknown tag" (isLeft (Content.decode 0 (WSID 0) "\0"))
    putStrLn "catalog tests passed"
