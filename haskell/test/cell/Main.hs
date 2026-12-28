module Main (main) where

import Control.Concurrent.STM qualified as STM
import Control.Exception (bracket, try)
import Control.Monad (unless)
import ConventDB.CRC32C qualified as CRC32C
import ConventDB.Catalog.Page (Descriptor (Descriptor), SlotState (Active))
import ConventDB.Cell (Event (Create, Data, Delete))
import ConventDB.Cell qualified as Cell
import ConventDB.FS (FSError (OtherIOError), FSException, Offset (Offset), OpenMode (ReadWrite), Size (Size))
import ConventDB.FS qualified as FS
import ConventDB.FS.Linux qualified as Linux
import ConventDB.FS.Simulated (Fault (Fail))
import ConventDB.FS.Simulated qualified as Simulated
import ConventDB.Metadata qualified as Metadata
import ConventDB.Service qualified as Service
import ConventDB.Storage.Content (Codec (decodeValue, encodeValue), StorageCodecs (changeCodec, createCodec))
import ConventDB.Storage.Content qualified as Content
import ConventDB.WAL qualified as WAL
import ConventDB.WSID (WSID (WSID))
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Maybe (isNothing)
import Data.Word (Word32, Word64)
import System.Directory qualified as Directory
import System.FilePath qualified as FilePath
import System.Posix.Process qualified as Process

check :: String -> Bool -> IO ()
check name result = unless result (fail name)

right :: (Show e) => Either e a -> IO a
right = either (fail . show) pure

bad :: Either a b -> Bool
bad = either (const True) (const False)

le :: (Integral a) => Int -> a -> ByteString
le n value = ByteString.pack [fromIntegral (value `div` (256 ^ i)) | i <- [0 .. n - 1]]

cellValue :: Word64 -> ByteString -> Cell.Snapshot
cellValue version = either error id . Cell.snapshot version

main :: IO ()
main = do
    ident <- right (Metadata.identity (ByteString.pack [0 .. 15]))
    bound <- right (Cell.binding ident (Descriptor 12 1 1 (WSID 1) Active))
    let bytes = ByteString.pack [0, 3, 0]
        snapshot = cellValue 0 bytes
        body = ByteString.pack [67, 86, 68, 77, 89, 48, 48, 49] <> le 4 (0 :: Word32) <> le 4 (1 :: Word32) <> le 4 (1 :: Word32) <> le 4 (3 :: Word32) <> ByteString.pack [0 .. 15] <> le 8 (12 :: Word64) <> le 8 (1 :: Word64) <> le 8 (0 :: Word64) <> bytes
        fixture = body <> le 4 (CRC32C.crc32c body)
        codecs = Cell.codecs (WSID 1)
        change = Cell.change (WSID 1) (cellValue 8 bytes)
        dataFixture = le 8 (1 :: Word64) <> le 8 (8 :: Word64) <> le 4 (3 :: Word32) <> bytes
    encoded <- right (Cell.encodeFile bound snapshot)
    check "independent file fixture" (encoded == fixture && Cell.decodeFile bound fixture == Right snapshot)
    check "independent DATA fixture" (encodeValue (changeCodec codecs) change == dataFixture && decodeValue (changeCodec codecs) dataFixture == Right change)
    create <- right (Cell.createPayload bytes)
    check "CREATE raw bytes" (encodeValue (createCodec codecs) create == bytes && decodeValue (createCodec codecs) bytes == Right create)
    let reseal image = let payload = ByteString.take (ByteString.length image - 4) image in payload <> le 4 (CRC32C.crc32c payload)
        replace offset value image = ByteString.take offset image <> value <> ByteString.drop (offset + ByteString.length value) image
        wrong offset value = Cell.decodeFile bound (reseal (replace offset value fixture))
    check "wrong magic" (bad (wrong 0 (ByteString.singleton 0)))
    check "reserved bytes" (bad (wrong 8 (ByteString.singleton 1)))
    check "wrong type" (bad (wrong 12 (le 4 (2 :: Word32))))
    check "wrong type version" (bad (wrong 16 (le 4 (2 :: Word32))))
    check "wrong length" (bad (wrong 20 (le 4 (2 :: Word32))))
    check "wrong database" (bad (wrong 24 (ByteString.singleton 255)))
    check "wrong SUID" (bad (wrong 40 (le 8 (13 :: Word64))))
    check "wrong creation" (bad (wrong 48 (le 8 (2 :: Word64))))
    check "wrong CRC" (bad (Cell.decodeFile bound (replace 64 (ByteString.singleton 255) fixture)))
    check "corrupt file" (bad (Cell.decodeFile bound (ByteString.snoc encoded 0)))
    check "oversize" (bad (Cell.snapshot 0 (ByteString.replicate 65537 0)))
    let maximumValue = cellValue 42 (ByteString.replicate 65536 0)
    maxBytes <- right (Cell.encodeFile bound maximumValue)
    check "maximum CREATE" (not (bad (Cell.createPayload (ByteString.replicate 65536 0))) && bad (Cell.createPayload (ByteString.replicate 65537 0)))
    check "maximum payload" (ByteString.length maxBytes == 65604 && Cell.decodeFile bound maxBytes == Right maximumValue)
    check "DATA wrong creation" (bad (decodeValue (changeCodec codecs) (le 8 (2 :: Word64) <> ByteString.drop 8 dataFixture)))
    state <- right (Cell.initial bound (WSID 1) bytes)
    let ready = Cell.publish (WSID 1) state
    emptyCreate <- right (Cell.createPayload ByteString.empty)
    check "empty value codec" (decodeValue (createCodec codecs) ByteString.empty == Right emptyCreate)
    check "maximum DATA content size" (ByteString.length (encodeValue (changeCodec codecs) (Cell.change (WSID 1) maximumValue)) + 1 == 65557)
    identicalPlan <- right (Cell.prepareWrite 0 bytes ready)
    identicalState <- right (Cell.commit (WSID 2) identicalPlan ready)
    check "identical bytes still increment" (Cell.readSnapshot (Cell.publish (WSID 2) identicalState) == Cell.ReadSnapshot (cellValue 1 bytes))
    plan <- right (Cell.prepareWrite 0 (ByteString.singleton 1) ready)
    check "plan includes exactly one DATA tag" (Cell.planContent plan == ByteString.cons 3 (le 8 (1 :: Word64) <> le 8 (1 :: Word64) <> le 4 (1 :: Word32) <> ByteString.singleton 1))
    admitted <- right (Cell.commit (WSID 2) plan ready)
    check "same expected version rejected" (case Cell.prepareWrite 0 bytes admitted of Left Cell.VersionMismatch -> True; _ -> False)
    check "rejected submission leaves state unchanged" (case Cell.prepareWrite 0 bytes ready of Right _ -> True; _ -> False)
    plan2 <- right (Cell.prepareOverwrite bytes admitted)
    admitted2 <- right (Cell.commit (WSID 3) plan2 admitted)
    let first = Cell.publish (WSID 2) admitted2
        second = Cell.publish (WSID 3) first
    check "visibility first" (Cell.readSnapshot first == Cell.ReadSnapshot (cellValue 1 (ByteString.singleton 1)))
    check "visibility second" (Cell.readSnapshot second == Cell.ReadSnapshot (cellValue 2 bytes))
    ((coverage, _), inFlight) <- maybe (fail "missing install") pure =<< right (Cell.selectInstall second)
    completed <- right (Cell.completeInstall coverage inFlight)
    check "catalog gates report" (isNothing (fst (Cell.reportable False completed)) && fst (Cell.reportable True completed) == Just (WSID 3))
    closed <- right (Cell.closeGate (WSID 4) completed)
    check "deletion closes old reference" (Cell.readSnapshot closed == Cell.ReadDeleted && Cell.readSnapshot second == Cell.ReadSnapshot (cellValue 2 bytes))
    let e1 = Create (WSID 1) bytes
        e2 = Data (WSID 2) (Cell.change (WSID 1) (cellValue 1 (ByteString.singleton 1)))
        e3 = Data (WSID 3) (Cell.change (WSID 1) (cellValue 2 bytes))
    check "startup DATA only" (Cell.startup bound Nothing [e2, e3] == Right (cellValue 2 bytes))
    check "startup CREATE DATA DELETE" (Cell.startup bound Nothing [e1, e2, e3, Delete (WSID 4)] == Right (cellValue 2 bytes))
    check "startup missing input" (bad (Cell.startup bound Nothing []))
    check "conflicting WSID" (bad (Cell.startup bound Nothing [e2, Data (WSID 2) change]))
    rebuilt <- right (Cell.runtime bound (Just (Nothing, cellValue 0 bytes)) (WSID 2) (WSID 3) Nothing [e1, e2, e3])
    restored <- right (Cell.restore bound Nothing False rebuilt)
    check "reconstruction does not publish durable successor" (Cell.readSnapshot restored == Cell.ReadSnapshot (cellValue 0 bytes))
    check "volatile suffix is admitted" (case Cell.prepareWrite 0 bytes restored of Left Cell.VersionMismatch -> True; _ -> False)
    reconstructedDeleted <- right (Cell.runtime bound (Just (Just (WSID 2), cellValue 1 (ByteString.singleton 1))) (WSID 2) (WSID 4) Nothing [e3, Delete (WSID 4)])
    restoredDeleted <- right (Cell.restore bound Nothing False reconstructedDeleted)
    check "reconstruction retains observed DELETE" (Cell.readSnapshot restoredDeleted == Cell.ReadDeleted)
    globalAhead <- right (Cell.runtime bound (Just (Just (WSID 2), cellValue 1 (ByteString.singleton 1))) (WSID 100) (WSID 3) (Just (WSID 4)) [e3])
    globalState <- right (Cell.restore bound Nothing False globalAhead)
    check "global durable frontier and DELETE may exceed last data admission" (Cell.readSnapshot globalState == Cell.ReadDeleted)
    check "volatile only without baseline" (bad (Cell.runtime bound Nothing (WSID 1) (WSID 3) Nothing [e2, e3]))
    seven <- right (Cell.runtime bound (Just (Just (WSID 7), cellValue 7 bytes)) (WSID 7) (WSID 7) Nothing [])
    sevenState <- right (Cell.restore bound Nothing False seven)
    eightPlan <- right (Cell.prepareWrite 7 (ByteString.singleton 8) sevenState)
    eight <- right (Cell.commit (WSID 8) eightPlan sevenState)
    check "two writes expect seven" (case Cell.prepareWrite 7 bytes eight of Left Cell.VersionMismatch -> True; _ -> False)
    ninePlan <- right (Cell.prepareOverwrite (ByteString.singleton 9) eight)
    nine <- right (Cell.commit (WSID 9) ninePlan eight)
    check "read remains seven before publish" (Cell.readSnapshot nine == Cell.ReadSnapshot (cellValue 7 bytes))
    check "first visibility" (Cell.readSnapshot (Cell.publish (WSID 8) nine) == Cell.ReadSnapshot (cellValue 8 (ByteString.singleton 8)))
    let nineVisible = Cell.publish (WSID 9) nine
    check "second visibility" (Cell.readSnapshot nineVisible == Cell.ReadSnapshot (cellValue 9 (ByteString.singleton 9)))
    ((lastCovered, _), selected) <- maybe (fail "missing coverage") pure =<< right (Cell.selectInstall nineVisible)
    check "flush covers both" (lastCovered == WSID 9)
    check "only one install" (case Cell.selectInstall selected of Left Cell.InstallInFlight -> True; _ -> False)
    check "cannot complete wrong job" (case Cell.completeInstall (WSID 8) selected of Left Cell.InvalidCompletion -> True; _ -> False)
    failedJob <- right (Cell.failInstall (WSID 9) selected)
    check "failed file job is retryable" (case Cell.selectInstall failedJob of Right (Just _) -> True; _ -> False)
    deletedPending <- right (Cell.closeGate (WSID 10) nine)
    check "pending deletion blocks fresh reads" (Cell.readSnapshot deletedPending == Cell.ReadDeleted)
    check "pending deletion preserves earlier publication" (Cell.readSnapshot (Cell.publish (WSID 9) deletedPending) == Cell.ReadDeleted)
    exhausted <- right (Cell.runtime bound (Just (Just (WSID 7), cellValue maxBound bytes)) (WSID 7) (WSID 7) Nothing [])
    exhaustedState <- right (Cell.restore bound Nothing False exhausted)
    check "counter exhaustion" (case Cell.prepareOverwrite bytes exhaustedState of Left Cell.VersionExhausted -> True; _ -> False)
    let knownEvents = [Data (WSID 8) (Cell.change (WSID 1) (cellValue 8 bytes)), Data (WSID 9) (Cell.change (WSID 1) (cellValue 9 bytes))]
    known <- right (Cell.runtime bound (Just (Just (WSID 8), cellValue 8 bytes)) (WSID 8) (WSID 9) Nothing knownEvents)
    unknown <- right (Cell.runtime bound (Just (Nothing, cellValue 8 bytes)) (WSID 8) (WSID 9) Nothing knownEvents)
    knownState <- right (Cell.restore bound Nothing False known)
    unknownState <- right (Cell.restore bound Nothing False unknown)
    check "known and unknown baselines preserve admitted head" (case (Cell.prepareWrite 8 bytes knownState, Cell.prepareWrite 8 bytes unknownState) of (Left Cell.VersionMismatch, Left Cell.VersionMismatch) -> True; _ -> False)
    check "startup consumes DATA even over newer baseline" (Cell.startup bound (Just (cellValue 99 bytes)) [e2] == Right (cellValue 1 (ByteString.singleton 1)))
    check "replaying same complete records is idempotent" (Cell.startup bound (Just (cellValue 2 bytes)) [e2, e3] == Right (cellValue 2 bytes))
    (fs, control) <- Simulated.newSimulatedFS
    Cell.install fs bound maximumValue
    Cell.install fs bound snapshot
    Cell.open fs bound >>= check "reopen after shrink" . (== snapshot)
    Simulated.injectFault control "syncFile" 1 (Fail OtherIOError)
    failed <- try (Cell.install fs bound maximumValue) :: IO (Either FSException ())
    check "sync failure returned" (bad failed)
    Cell.install fs bound snapshot
    let component = either error id . FS.fileName
        statePath = FS.root FS.</> component "su" FS.</> component "000000000000000c" FS.</> component "state.dat"
    FS.withFile fs statePath ReadWrite $ \file -> do
        FS.writeAt fs file (Offset 0) (ByteString.take 20 fixture)
        FS.setFileSize fs file (Size 20)
        FS.syncFile fs file
    broken <- try (Cell.open fs bound) :: IO (Either Cell.StoreError Cell.Snapshot)
    check "seeded torn file fails validation" (bad broken)
    recovered <- right (Cell.startup bound Nothing [e2, e3])
    Cell.install fs bound recovered
    Cell.open fs bound >>= check "DATA redo overwrites torn file" . (== cellValue 2 bytes)
    Simulated.injectFault control "syncDirectory" 1 (Fail OtherIOError)
    namespaceFailure <- try (Cell.install fs bound snapshot) :: IO (Either FSException ())
    check "directory retry barrier failure" (bad namespaceFailure)
    Cell.install fs bound snapshot
    deniedRemoval <- try (Cell.remove fs bound (WSID 4) (WSID 3) True True) :: IO (Either Cell.StoreError ())
    check "reclamation frontier required" (bad deniedRemoval)
    deniedTombstone <- try (Cell.remove fs bound (WSID 4) (WSID 4) False True) :: IO (Either Cell.StoreError ())
    check "durable tombstone required" (bad deniedTombstone)
    deniedExclusive <- try (Cell.remove fs bound (WSID 4) (WSID 4) True False) :: IO (Either Cell.StoreError ())
    check "exclusive ownership required" (bad deniedExclusive)
    Cell.open fs bound >>= check "denied removal preserves file" . (== snapshot)
    Simulated.injectFault control "removeDirectory" 1 (Fail OtherIOError)
    removalFailure <- try (Cell.remove fs bound (WSID 4) (WSID 4) True True) :: IO (Either FSException ())
    check "retry after unlink" (bad removalFailure)
    Cell.remove fs bound (WSID 4) (WSID 4) True True
    Cell.remove fs bound (WSID 4) (WSID 4) True True
    (walFS, _) <- Simulated.newSimulatedFS
    Metadata.createReclamation walFS
    let walPath = FS.root FS.</> either error id (FS.fileName "wal")
    FS.createDirectory walFS walPath
    service <- WAL.start walFS walPath (WAL.defaultConfig {WAL.queueCapacity = 2}) (const (pure ())) (const (pure ()))
    let wal = Service.handle service
    firstAdmission <- WAL.submit wal 12 (const (ByteString.singleton 1)) (const (pure ()))
    check "seed WAL admission" (firstAdmission == WAL.Submitted (WSID 1))
    submitPlan <- right (Cell.prepareWrite 0 bytes ready)
    submitted <- WAL.submit wal 12 (const (Cell.planContent submitPlan)) (const (pure ()))
    walState <- case submitted of
        WAL.Submitted wsid -> right (Cell.commit wsid submitPlan ready)
        _ -> fail "Cell submission rejected unexpectedly"
    entries <- WAL.withRange wal 12 (WSID 1) (WSID 2) pure
    let frameContent entry = ByteString.take (ByteString.length (WAL.entryFrame entry) - 25) (ByteString.drop 21 (WAL.entryFrame entry))
    check "actual framed WAL content" (map (Content.decode 12 (WSID 2) . frameContent) entries == [Right (Content.Data (ByteString.drop 1 (Cell.planContent submitPlan)))])
    secondPlan <- right (Cell.prepareWrite 1 bytes walState)
    hook <- STM.newTVarIO False
    rejected <- WAL.submit wal 12 (const (Cell.planContent secondPlan)) (const (STM.writeTVar hook True))
    ranHook <- STM.readTVarIO hook
    check "capacity rejection does not assign version" (rejected /= WAL.Submitted (WSID 3) && not ranHook && case Cell.prepareWrite 1 bytes walState of Right _ -> True; _ -> False)
    temp <- Directory.getTemporaryDirectory
    pid <- Process.getProcessID
    let linuxPath = temp FilePath.</> ("conventdb-cell-" ++ show pid)
    bracket (Directory.createDirectory linuxPath >> pure linuxPath) Directory.removePathForcibly $ \dir -> do
        linux <- Linux.newLinuxFS dir
        Cell.install linux bound maximumValue
        Cell.install linux bound snapshot
        Cell.open linux bound >>= check "Linux reopen after shrink" . (== snapshot)
        Cell.remove linux bound (WSID 4) (WSID 4) True True
    putStrLn "Cell tests passed"
