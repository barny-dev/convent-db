{-# LANGUAGE OverloadedStrings #-}

module Main (main) where

import Control.Concurrent (forkFinally)
import Control.Concurrent.MVar qualified as MVar
import Control.Concurrent.STM qualified as STM
import Control.Exception (SomeException, throwIO, try)
import Control.Monad (unless)
import ConventDB.Catalog qualified as Catalog
import ConventDB.Catalog.Store qualified as CatalogStore
import ConventDB.Cell qualified as Cell
import ConventDB.FS qualified as FS
import ConventDB.FS.Simulated qualified as Simulated
import ConventDB.Metadata qualified as Metadata
import ConventDB.Runtime.Internal qualified as Runtime
import ConventDB.Startup qualified as Startup
import ConventDB.WAL qualified as WAL
import ConventDB.WSID (WSID (WSID))
import Data.ByteString qualified as ByteString
import System.Timeout qualified as Timeout

check :: String -> Bool -> IO ()
check label value = unless value (fail label)

right :: Show e => Either e a -> IO a
right = either (fail . show) pure

await :: String -> IO a -> IO a
await label action = Timeout.timeout 5000000 action >>= maybe (fail ("timeout: " ++ label)) pure

walDir :: FS.Path
walDir = FS.root FS.</> either error id (FS.fileName "wal")

main :: IO ()
main = do
    (fs, _) <- Simulated.newSimulatedFS
    let config = WAL.defaultConfig {WAL.maxBatchDelayMicros = 60000000, WAL.metadataConfig = Metadata.defaultConfig {Metadata.intervalMicros = 60000000}}
        pid = pure "123"
        identity = pure (ByteString.pack [0 .. 15])
    paths <- MVar.newMVar []
    armed <- STM.newTVarIO False
    walGate <- STM.newTVarIO False
    cellGate <- STM.newTVarIO False
    metadataGate <- STM.newTVarIO False
    lockGate <- STM.newTVarIO False
    walEntered <- MVar.newEmptyMVar
    walRelease <- MVar.newEmptyMVar
    cellEntered <- MVar.newEmptyMVar
    cellRelease <- MVar.newEmptyMVar
    metadataEntered <- MVar.newEmptyMVar
    metadataRelease <- MVar.newEmptyMVar
    lockEntered <- MVar.newEmptyMVar
    lockRelease <- MVar.newEmptyMVar
    let file name = either error id (FS.fileName name)
        lockPath = FS.root FS.</> file "db.lock"
        metadataPath = FS.root FS.</> file "reclamation.dat"
        cellPath = FS.root FS.</> file "su" FS.</> file "0000000000000001" FS.</> file "state.dat"
        claim gate = STM.atomically $ do
            enabled <- STM.readTVar armed
            taken <- STM.readTVar gate
            if enabled && not taken then STM.writeTVar gate True >> pure True else pure False
        tracked = fs
            { FS.openFile = \path mode -> do
                handle <- FS.openFile fs path mode
                MVar.modifyMVar_ paths (pure . ((handle, path) :))
                pure handle
            , FS.closeFile = \handle -> do
                current <- MVar.readMVar paths
                if lookup handle current == Just lockPath then do
                    shouldWait <- claim lockGate
                    if shouldWait then MVar.putMVar lockEntered () >> MVar.takeMVar lockRelease else pure ()
                  else pure ()
                FS.closeFile fs handle
                MVar.modifyMVar_ paths (pure . filter ((/= handle) . fst))
            , FS.syncFile = \handle -> do
                current <- MVar.readMVar paths
                let path = lookup handle current
                FS.Size size <- FS.getFileSize fs handle
                let wait gate entered release = do
                        shouldWait <- claim gate
                        if shouldWait then MVar.putMVar entered () >> MVar.takeMVar release else pure ()
                if path == Just cellPath then wait cellGate cellEntered cellRelease else pure ()
                if path == Just metadataPath then wait metadataGate metadataEntered metadataRelease else pure ()
                if maybe False (\p -> FS.parent p == Just walDir) path && size > 36
                    then wait walGate walEntered walRelease else pure ()
                FS.syncFile fs handle
            }
    session <- Runtime.create tracked walDir config pid identity
    STM.atomically (STM.writeTVar armed True)
    admitted <- MVar.newEmptyMVar
    durable <- MVar.newEmptyMVar
    proceed <- MVar.newEmptyMVar
    fixtureDone <- MVar.newEmptyMVar
    closeDone <- MVar.newEmptyMVar
    _ <- forkFinally
        (Runtime.withUse session $ \summary wal -> do
            plan <- right (Catalog.prepareCreate 1 1 1 "initial" (Startup.catalog summary))
            let build wsid = case Catalog.materialize wsid plan of
                    Right (bytes, _, _) -> bytes
                    Left err -> error err
            result <- Runtime.handoff session 1 build (const (pure ())) $ \wsid -> do
                (_, root, content) <- right (Catalog.materialize wsid plan)
                descriptor <- maybe (fail "missing descriptor") pure (Catalog.retainedLookup 1 root)
                bound <- right (Cell.binding (Startup.databaseIdentity summary) descriptor)
                state <- right (Cell.initial bound wsid "initial")
                MVar.putMVar admitted (wal, wsid, content, bound, state)
            check "fixture submitted" (result == WAL.Submitted (WSID 1))
            (wal', wsid, content, bound, state) <- MVar.readMVar admitted
            STM.atomically (WAL.awaitDurable wal' wsid)
            check "initial state becomes readable" (case Cell.readSnapshot (Cell.publish wsid state) of Cell.ReadSnapshot value -> Cell.snapshotBytes value == "initial"; _ -> False)
            MVar.putMVar durable ()
            MVar.takeMVar proceed
            CatalogStore.writeLifecycle tracked 1 wsid content
            value <- right (Cell.snapshot 0 "initial")
            Cell.install tracked bound value
            STM.atomically (WAL.reportReadDurable wal' 1 wsid)
        ) (MVar.putMVar fixtureDone)
    (wal, _, _, _, _) <- await "admission" (MVar.readMVar admitted)
    _ <- forkFinally (Runtime.close session) (MVar.putMVar closeDone)
    await "freeze" (STM.atomically (Runtime.awaitClosing session))
    rejected <- WAL.submit wal 1 (const "later") (const (pure ()))
    check "freeze rejects later admission" (rejected == WAL.Closed)
    await "WAL record sync" (MVar.takeMVar walEntered)
    beforeSync <- STM.atomically (WAL.readPersisted wal)
    check "P remains unchanged before WAL sync" (beforeSync == WSID 0)
    MVar.putMVar walRelease ()
    await "forced WAL batch" (MVar.takeMVar durable)
    persistedBefore <- STM.atomically (WAL.readPersisted wal)
    premature <- MVar.tryReadMVar closeDone
    check "close waits for actual storage durability" (persistedBefore == WSID 0 && maybe True (const False) premature)
    MVar.putMVar proceed ()
    await "Cell sync" (MVar.takeMVar cellEntered)
    atCell <- MVar.tryReadMVar closeDone
    check "close waits during Cell sync" (maybe True (const False) atCell)
    MVar.putMVar cellRelease ()
    fixture <- await "fixture completion" (MVar.takeMVar fixtureDone)
    either (throwIO :: SomeException -> IO ()) pure fixture
    await "metadata sync" (MVar.takeMVar metadataEntered)
    duringMetadata <- STM.atomically (WAL.readPersisted wal)
    atMetadata <- MVar.tryReadMVar closeDone
    check "P is unpublished during metadata sync" (duringMetadata == WSID 0 && maybe True (const False) atMetadata)
    MVar.putMVar metadataRelease ()
    await "lock finalizer" (MVar.takeMVar lockEntered)
    contested <- try (Startup.open fs walDir config (pure "different")) :: IO (Either Startup.StartupError Startup.Summary)
    check "ownership retained through finalizer" (case contested of Left Startup.DatabaseInUse -> True; _ -> False)
    MVar.putMVar lockRelease ()
    closed <- await "close" (MVar.takeMVar closeDone)
    either (throwIO :: SomeException -> IO ()) pure closed
    scan <- Metadata.inspectReclamation fs
    check "close forced P before reopen" (Metadata.scanCovered scan == WSID 1)
    summary <- Startup.open fs walDir config pid
    descriptor <- maybe (fail "reopened descriptor missing") pure (Catalog.retainedLookup 1 (Startup.catalog summary))
    bound <- right (Cell.binding (Startup.databaseIdentity summary) descriptor)
    value <- Cell.open fs bound
    check "real Cell survives reopen" (Cell.snapshotBytes value == "initial")
    putStrLn "runtime tests passed"
