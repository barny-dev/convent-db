module Main (main) where

import Control.Concurrent.STM qualified as STM
import Control.Exception (bracket, throwIO, try)
import Control.Monad (unless, when)
import ConventDB.CRC32C qualified as CRC32C
import ConventDB.Catalog.Page (Descriptor (Descriptor), SlotState (Active))
import ConventDB.Cell (Event (Create, Data, Delete))
import ConventDB.Cell qualified as Cell
import ConventDB.FS (FSError (OtherIOError, PermissionDenied), FSException (FSException), Offset (Offset), OpenMode (ReadWrite), Size (Size))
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
import Data.IORef qualified as IORef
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
    maxCreate <- right (Cell.createPayload (ByteString.replicate 65536 0))
    let maxCreateBytes = encodeValue (createCodec codecs) maxCreate
    check "maximum CREATE" (ByteString.length maxCreateBytes == 65536 && decodeValue (createCodec codecs) maxCreateBytes == Right maxCreate && bad (Cell.createPayload (ByteString.replicate 65537 0)))
    check "maximum payload" (ByteString.length maxBytes == 65604 && Cell.decodeFile bound maxBytes == Right maximumValue)
    check "DATA wrong creation" (bad (decodeValue (changeCodec codecs) (le 8 (2 :: Word64) <> ByteString.drop 8 dataFixture)))
    state <- right (Cell.initial bound (WSID 1) bytes)
    let ready = Cell.publish (WSID 1) state
    emptyCreate <- right (Cell.createPayload ByteString.empty)
    check "empty value codec" (decodeValue (createCodec codecs) ByteString.empty == Right emptyCreate)
    let maxBody = encodeValue (changeCodec codecs) (Cell.change (WSID 1) maximumValue)
        emptyBody = encodeValue (changeCodec codecs) (Cell.change (WSID 1) (cellValue 0 ByteString.empty))
        dataWithLength n = ByteString.take 16 dataFixture <> le 4 n <> ByteString.drop 20 dataFixture
    maxContent <- right (Content.encode 12 (WSID 9) (Content.Data maxBody))
    check "maximum DATA round trip" (ByteString.length maxContent == 65557 && Content.decode 12 (WSID 9) maxContent == Right (Content.Data maxBody) && decodeValue (changeCodec codecs) maxBody == Right (Cell.change (WSID 1) maximumValue))
    check "empty DATA round trip" (ByteString.length emptyBody == 20 && decodeValue (changeCodec codecs) emptyBody == Right (Cell.change (WSID 1) (cellValue 0 ByteString.empty)))
    check "short DATA fields" (all (bad . decodeValue (changeCodec codecs) . (`ByteString.take` dataFixture)) [0 .. 19])
    check "DATA invalid lengths" (all (bad . decodeValue (changeCodec codecs) . dataWithLength) ([0, 2, 4, 65537, maxBound] :: [Word32]))
    check "DATA trailing" (bad (decodeValue (changeCodec codecs) (ByteString.snoc dataFixture 0)))
    emptyFile <- right (Cell.encodeFile bound (cellValue 0 ByteString.empty))
    check "empty file exact length" (ByteString.length emptyFile == 68 && Cell.decodeFile bound emptyFile == Right (cellValue 0 ByteString.empty))
    check "truncated file" (all (bad . Cell.decodeFile bound . (`ByteString.take` fixture)) [0, 20, 63, 64, 66, 70])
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
    check "failed file job cannot report or complete" (isNothing (fst (Cell.reportable True failedJob)) && bad (Cell.completeInstall (WSID 9) failedJob))
    check "isolated bookkeeping can select again" (case Cell.selectInstall failedJob of Right (Just _) -> True; _ -> False)
    deletedPending <- right (Cell.closeGate (WSID 10) nine)
    check "pending deletion blocks fresh reads" (Cell.readSnapshot deletedPending == Cell.ReadDeleted)
    check "pending deletion preserves earlier publication" (Cell.readSnapshot (Cell.publish (WSID 9) deletedPending) == Cell.ReadDeleted)
    -- Hold the older file job while a nonconsecutive successor becomes visible.
    olderPlan <- right (Cell.prepareWrite 7 (ByteString.singleton 8) sevenState)
    olderAdmitted <- right (Cell.commit (WSID 11) olderPlan sevenState)
    let olderVisible = Cell.publish (WSID 11) olderAdmitted
    ((olderWSID, olderSnapshot), olderInFlight) <- maybe (fail "missing older install") pure =<< right (Cell.selectInstall olderVisible)
    newerPlan <- right (Cell.prepareOverwrite (ByteString.singleton 9) olderInFlight)
    newerAdmitted <- right (Cell.commit (WSID 17) newerPlan olderInFlight)
    closedWithPending <- right (Cell.closeGate (WSID 20) newerAdmitted)
    let newerVisible = Cell.publish (WSID 17) closedWithPending
    check "delete blocks new access and writes" (Cell.readSnapshot newerVisible == Cell.ReadDeleted && bad (Cell.prepareOverwrite bytes newerVisible))
    check "protected snapshot survives delete" (olderSnapshot == cellValue 8 (ByteString.singleton 8))
    check "older file remains exclusive" (case Cell.selectInstall newerVisible of Left Cell.InstallInFlight -> True; _ -> False)
    check "wrong completion rejected" (bad (Cell.completeInstall (WSID 17) newerVisible))
    olderDone <- right (Cell.completeInstall olderWSID newerVisible)
    check "catalog still gates old completion" (isNothing (fst (Cell.reportable False olderDone)))
    let (oldReport, olderReported) = Cell.reportable True olderDone
    check "old completion report" (oldReport == Just (WSID 11))
    ((newerWSID, _), newerInFlight) <- maybe (fail "missing newer install") pure =<< right (Cell.selectInstall olderReported)
    newerDone <- right (Cell.completeInstall newerWSID newerInFlight)
    check "new completion and stale rejection" (newerWSID == WSID 17 && fst (Cell.reportable True newerDone) == Just (WSID 17) && bad (Cell.completeInstall olderWSID newerDone) && bad (Cell.completeInstall newerWSID newerDone))
    check "no stale initialization" (Cell.selectInstall newerDone == Right Nothing)
    let durableImages = [Data (WSID 11) (Cell.change (WSID 1) (cellValue 8 (ByteString.singleton 8))), Data (WSID 17) (Cell.change (WSID 1) (cellValue 9 (ByteString.singleton 9))), Data (WSID 23) (Cell.change (WSID 1) (cellValue 10 bytes))]
    lost <- right (Cell.runtime bound Nothing (WSID 17) (WSID 23) Nothing durableImages)
    lostState <- right (Cell.restore bound Nothing True lost)
    check "lost state restores first durable image and admitted head" (Cell.readSnapshot lostState == Cell.ReadSnapshot (cellValue 8 (ByteString.singleton 8)) && bad (Cell.prepareWrite 9 bytes lostState) && not (bad (Cell.prepareWrite 10 bytes lostState)))
    let caughtUp = Cell.publish (WSID 17) lostState
    check "reconstruction publishes eligible successor separately" (Cell.readSnapshot caughtUp == Cell.ReadSnapshot (cellValue 9 (ByteString.singleton 9)))
    ((recoveredWSID, _), recoveredInFlight) <- maybe (fail "missing recovered install") pure =<< right (Cell.selectInstall caughtUp)
    recoveredDone <- right (Cell.completeInstall recoveredWSID recoveredInFlight)
    check "reconstructed completion reports durable image" (recoveredWSID == WSID 17 && fst (Cell.reportable True recoveredDone) == Just (WSID 17))
    volatileOnly <- right (Cell.runtime bound (Just (Nothing, cellValue 8 bytes)) (WSID 11) (WSID 23) Nothing [Data (WSID 23) (Cell.change (WSID 1) (cellValue 9 bytes))])
    volatileState <- right (Cell.restore bound Nothing True volatileOnly)
    check "stored baseline with volatile suffix" (Cell.readSnapshot volatileState == Cell.ReadSnapshot (cellValue 8 bytes) && not (bad (Cell.prepareWrite 9 bytes volatileState)) && Cell.selectInstall volatileState == Right Nothing)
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
    replayed <- right (Cell.startup bound (Just recovered) [e2, e3])
    Cell.install fs bound replayed
    Cell.open fs bound >>= check "repeated startup install" . (== cellValue 2 bytes)
    (emptyFS, _) <- Simulated.newSimulatedFS
    Cell.install emptyFS bound recovered
    Cell.open emptyFS bound >>= check "startup installs absent file" . (== cellValue 2 bytes)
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
    -- These wrappers model a namespace change followed by a failed parent
    -- barrier. They test call ordering, not torn writes or hardware crashes.
    let suPath = FS.root FS.</> component "su"
        unitPath = suPath FS.</> component "000000000000000c"
        barrierError path = FSException "parent sync" (Just path) OtherIOError "injected after namespace mutation"
        namespaceScenario target expectedParent = do
            (baseFS, _) <- Simulated.newSimulatedFS
            armed <- IORef.newIORef True
            trace <- IORef.newIORef []
            let record op path = IORef.modifyIORef' trace (++ [(op, path)])
                wrapped =
                    baseFS
                        { FS.createDirectory = \path -> do
                            record "create" path
                            FS.createDirectory baseFS path
                            fire <- IORef.readIORef armed
                            when (fire && path == target) $
                                IORef.writeIORef armed False >> throwIO (barrierError expectedParent)
                        , FS.listDirectory = \path -> record "list" path >> FS.listDirectory baseFS path
                        , FS.syncDirectory = \path -> record "sync" path >> FS.syncDirectory baseFS path
                        }
            failure <- try (Cell.install wrapped bound snapshot) :: IO (Either FSException ())
            check "create followed by barrier failure" (bad failure)
            IORef.writeIORef trace []
            Cell.install wrapped bound snapshot
            operations <- IORef.readIORef trace
            let expected = [("create", target), ("list", target), ("sync", expectedParent)]
                contains [] _ = True
                contains _ [] = False
                contains wanted@(x : xs) (y : ys) = if x == y then contains xs ys else contains wanted ys
            check "retry verifies existing directory and syncs its parent" (contains expected operations)
    namespaceScenario suPath FS.root
    namespaceScenario unitPath suPath
    (cleanupFS, _) <- Simulated.newSimulatedFS
    Cell.install cleanupFS bound snapshot
    cleanupArmed <- IORef.newIORef True
    cleanupCalls <- IORef.newIORef []
    let cleanupWrapper =
            cleanupFS
                { FS.removeDirectory = \path -> do
                    IORef.modifyIORef' cleanupCalls (++ [path])
                    FS.removeDirectory cleanupFS path
                    fire <- IORef.readIORef cleanupArmed
                    when fire $ IORef.writeIORef cleanupArmed False >> throwIO (barrierError suPath)
                }
    cleanupFailure <- try (Cell.remove cleanupWrapper bound (WSID 4) (WSID 4) True True) :: IO (Either FSException ())
    check "remove succeeded before barrier failure" (bad cleanupFailure)
    Cell.remove cleanupWrapper bound (WSID 4) (WSID 4) True True
    calls <- IORef.readIORef cleanupCalls
    check "missing unit removal retried through backend" (calls == [unitPath, unitPath])
    (unlinkFS, _) <- Simulated.newSimulatedFS
    Cell.install unlinkFS bound snapshot
    unlinkArmed <- IORef.newIORef True
    unlinkCalls <- IORef.newIORef []
    let unlinkWrapper =
            unlinkFS
                { FS.removeFile = \path -> do
                    IORef.modifyIORef' unlinkCalls (++ [path])
                    FS.removeFile unlinkFS path
                    fire <- IORef.readIORef unlinkArmed
                    when fire $ IORef.writeIORef unlinkArmed False >> throwIO (barrierError unitPath)
                }
    unlinkFailure <- try (Cell.remove unlinkWrapper bound (WSID 4) (WSID 4) True True) :: IO (Either FSException ())
    check "unlink succeeded before barrier failure" (bad unlinkFailure)
    Cell.remove unlinkWrapper bound (WSID 4) (WSID 4) True True
    unlinks <- IORef.readIORef unlinkCalls
    check "missing file removal retried through backend" (unlinks == [statePath, statePath])
    (deniedFS, _) <- Simulated.newSimulatedFS
    let permissionFS = deniedFS {FS.createDirectory = \path -> throwIO (FSException "create" (Just path) PermissionDenied "injected")}
    permissionResult <- try (Cell.install permissionFS bound snapshot) :: IO (Either FSException ())
    check "permission failure is not absence" (case permissionResult of Left e -> FS.fsError e == PermissionDenied; _ -> False)
    (notDirectoryFS, _) <- Simulated.newSimulatedFS
    FS.withFile notDirectoryFS suPath FS.CreateNew (const (pure ()))
    notDirectory <- try (Cell.install notDirectoryFS bound snapshot) :: IO (Either FSException ())
    check "existing file is not accepted as a directory" (bad notDirectory)
    (missingParentFS, _) <- Simulated.newSimulatedFS
    syncCalls <- IORef.newIORef []
    let missingParentWrapper = missingParentFS {FS.syncDirectory = \path -> IORef.modifyIORef' syncCalls (++ [path]) >> FS.syncDirectory missingParentFS path}
    Cell.remove missingParentWrapper bound (WSID 4) (WSID 4) True True
    missingSyncs <- IORef.readIORef syncCalls
    check "missing parent retry synchronizes root" (missingSyncs == [FS.root])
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
    WAL.withRange wal 12 (WSID 1) (WSID 2) $ \entries -> case entries of
        [entry] -> do
            content <- right (WAL.entryContent entry)
            decoded <- right (Content.decode (WAL.entrySUID entry) (WAL.entryWSID entry) content)
            decodedChange <- case decoded of
                Content.Data bodyBytes -> right (decodeValue (changeCodec codecs) bodyBytes)
                _ -> fail "expected Cell DATA"
            overlay <- right (Cell.runtime bound (Just (Just (WSID 1), cellValue 0 bytes)) (WSID 1) (WSID 2) Nothing [Data (WAL.entryWSID entry) decodedChange])
            reconstructed <- right (Cell.restore bound Nothing False overlay)
            check "actual WAL reconstruction pending" (Cell.readSnapshot reconstructed == Cell.ReadSnapshot (cellValue 0 bytes) && bad (Cell.prepareWrite 0 bytes reconstructed))
            check "actual WAL reconstruction publication" (Cell.readSnapshot (Cell.publish (WSID 2) reconstructed) == Cell.ReadSnapshot (cellValue 1 bytes))
            let frame = WAL.entryFrame entry
                eofPrefix = ByteString.singleton 0x2e <> le 8 (2 :: Word64)
                eofFrame = eofPrefix <> le 4 (CRC32C.crc32c eofPrefix)
            check "WAL helper rejects truncated frame" (bad (WAL.entryContent entry {WAL.entryFrame = ByteString.take 10 frame}))
            check "WAL helper rejects CRC corruption" (bad (WAL.entryContent entry {WAL.entryFrame = ByteString.init frame <> ByteString.singleton (ByteString.last frame + 1)}))
            check "WAL helper rejects trailing bytes" (bad (WAL.entryContent entry {WAL.entryFrame = ByteString.snoc frame 0}))
            check "WAL helper rejects EOF" (bad (WAL.entryContent entry {WAL.entryFrame = eofFrame}))
            check "WAL helper rejects wrong WSID" (bad (WAL.entryContent entry {WAL.entryWSID = WSID 3}))
            check "WAL helper rejects wrong SUID" (bad (WAL.entryContent entry {WAL.entrySUID = 13}))
        _ -> fail "expected one protected Cell entry"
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
