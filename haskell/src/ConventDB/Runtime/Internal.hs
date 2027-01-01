-- | Supervision and ownership for a single live database execution.
module ConventDB.Runtime.Internal
    ( Session
    , create
    , open
    , close
    , withCreate
    , withOpen
    , readSummary
    , withUse
    , handoff
    , awaitClosing
    , Extension (..)
    , ExtensionWorker (..)
    , createWith
    , openWith
    , guarded
    , createWithLaunchHook
    , createWithFactoryAndLaunchHook
    , failExecution
    ) where

import Control.Concurrent (ThreadId, forkIOWithUnmask, killThread)
import Control.Concurrent.STM (STM, TVar)
import Control.Concurrent.STM qualified as STM
import Control.Exception (SomeException)
import Control.Exception qualified as Exception
import Control.Monad (forM_, unless, void)
import ConventDB.FS (FS, Path)
import ConventDB.Service (Service)
import ConventDB.Service qualified as Service
import ConventDB.Startup.Internal (Summary)
import ConventDB.Startup.Internal qualified as Startup
import ConventDB.WAL (WAL)
import ConventDB.WAL qualified as WAL
import ConventDB.WSID (WSID)
import Data.ByteString (ByteString)
import Data.IORef qualified as IORef
import Data.Maybe (isJust)
import Data.Word (Word64)

data Session = Session
    { sessionSummary :: !Summary
    , sessionWAL :: !WAL
    , closeTarget :: !(TVar (Maybe WSID))
    , users :: !(TVar Int)
    , cleanupErrors :: !(TVar [SomeException])
    , finished :: !(STM.TMVar (Either SomeException ()))
    , extensions :: ![Extension]
    }

-- Factories build handles and unstarted workers only. Hooks must not perform
-- IO; freeze and stop must commit without retrying.
-- A normal extension exit is valid only after the worker itself acknowledges
-- the committed stop. Do not pass the acknowledgement to another thread.
-- The final IO action is a private supervision test seam.
data ExtensionWorker = ExtensionWorker String (STM () -> IO ()) (IO ())

data Extension = Extension
    { extensionWorkers :: [ExtensionWorker]
    , extensionFreeze :: STM ()
    , extensionDrain :: WSID -> STM ()
    , extensionStop :: STM ()
    }

type ExtensionFactory = Summary -> WAL -> IO [Extension]

data Running = Running !ThreadId !(STM.TMVar (Either SomeException ()))

data WorkerFailure = WorkerFailure String SomeException deriving (Show)
instance Exception.Exception WorkerFailure

data CleanupFailure = CleanupFailure SomeException [SomeException] deriving (Show)
instance Exception.Exception CleanupFailure

data PrimaryFailure = PrimaryFailure SomeException deriving (Show)
instance Exception.Exception PrimaryFailure

data AbortState = AbortOpen | AbortPending | AbortSealed

type OwnedStartup = IO () -> (Summary -> Service WAL -> IO ()) -> IO ()

create :: FS f -> Path -> WAL.Config -> IO ByteString -> IO ByteString -> IO Session
create fs directory config pid identity = start (Startup.withCreateProtected fs directory config pid identity)

open :: FS f -> Path -> WAL.Config -> IO ByteString -> IO Session
open fs directory config pid = start (Startup.withOpenProtected fs directory config pid)

createWith :: FS f -> Path -> WAL.Config -> IO ByteString -> IO ByteString -> ExtensionFactory -> IO Session
createWith fs directory config pid identity = startWith (Startup.withCreateProtected fs directory config pid identity)

createWithLaunchHook :: FS f -> Path -> WAL.Config -> IO ByteString -> IO ByteString -> (Int -> IO ()) -> IO Session
createWithLaunchHook fs directory config pid identity =
    startWithHook (Startup.withCreateProtected fs directory config pid identity) (\_ _ -> pure [])

createWithFactoryAndLaunchHook :: FS f -> Path -> WAL.Config -> IO ByteString -> IO ByteString -> ExtensionFactory -> (Int -> IO ()) -> IO Session
createWithFactoryAndLaunchHook fs directory config pid identity =
    startWithHook (Startup.withCreateProtected fs directory config pid identity)

openWith :: FS f -> Path -> WAL.Config -> IO ByteString -> ExtensionFactory -> IO Session
openWith fs directory config pid = startWith (Startup.withOpenProtected fs directory config pid)

withCreate :: FS f -> Path -> WAL.Config -> IO ByteString -> IO ByteString -> (Session -> IO a) -> IO a
withCreate fs directory config pid identity = Exception.bracket (create fs directory config pid identity) close

withOpen :: FS f -> Path -> WAL.Config -> IO ByteString -> (Session -> IO a) -> IO a
withOpen fs directory config pid = Exception.bracket (open fs directory config pid) close

-- The owner publishes completion only after the lock's close finalizer.
start :: OwnedStartup -> IO Session
start startup = startWith startup (\_ _ -> pure [])

startWith :: OwnedStartup -> ExtensionFactory -> IO Session
startWith startup makeExtensions = startWithHook startup makeExtensions (const (pure ()))

startWithHook :: OwnedStartup -> ExtensionFactory -> (Int -> IO ()) -> IO Session
startWithHook startup makeExtensions afterLaunch = Exception.mask $ \restore -> do
    ready <- STM.newEmptyTMVarIO
    done <- STM.newEmptyTMVarIO
    abortState <- STM.newTVarIO AbortOpen
    abortSent <- STM.newEmptyTMVarIO
    -- Once teardown starts, prevent new aborts and acknowledge any already
    -- claimed sender before joining workers or releasing the lock. Only the
    -- sender's interrupt can reach this private owner during that handshake.
    let seal = Exception.mask_ $ do
            pending <- STM.atomically $ do
                state <- STM.readTVar abortState
                case state of
                    AbortOpen -> STM.writeTVar abortState AbortSealed >> pure False
                    AbortPending -> pure True
                    AbortSealed -> pure False
            let awaitSender = STM.atomically (STM.readTMVar abortSent) `Exception.catch` ignoreAbort
                ignoreAbort :: Exception.SomeAsyncException -> IO ()
                ignoreAbort _ = awaitSender
            whenPending pending awaitSender
        whenPending True action = action
        whenPending False _ = pure ()
    owner <- forkIOWithUnmask $ \unmask -> do
        result <- Exception.try (unmask (startup seal (runOwned seal ready done makeExtensions afterLaunch)))
        STM.atomically $ do
            void (STM.tryPutTMVar ready (const (Left (Exception.toException (userError "owner stopped before readiness"))) =<< result))
            STM.putTMVar done result
    let abandon = do
            send <- STM.atomically $ do
                state <- STM.readTVar abortState
                case state of
                    AbortOpen -> STM.writeTVar abortState AbortPending >> pure True
                    _ -> pure False
            -- The sender outlives a repeatedly cancelled opener; seal waits
            -- for it before the owner can release any owned resource.
            whenPending send $ void $ forkIOWithUnmask $ \_ -> do
                killThread owner
                STM.atomically (STM.putTMVar abortSent ())
            void (STM.atomically (STM.readTMVar done))
    outcome <- restore (STM.atomically (STM.readTMVar ready)) `Exception.onException` abandon
    either Exception.throwIO pure outcome

runOwned :: IO () -> STM.TMVar (Either SomeException Session) -> STM.TMVar (Either SomeException ()) -> ExtensionFactory -> (Int -> IO ()) -> Summary -> Service WAL -> IO ()
runOwned seal ready done makeExtensions afterLaunch summary service = Exception.mask $ \restore -> do
    target <- STM.newTVarIO Nothing
    active <- STM.newTVarIO 0
    secondary <- STM.newTVarIO []
    stopping <- STM.newTVarIO False
    started <- IORef.newIORef []
    let wal = Service.handle service
    extra <- restore (makeExtensions summary wal)
    let session = Session summary wal target active secondary done extra
        cancelStarted = do
            workers <- IORef.readIORef started
            senders <-
                mapM
                    ( \(Running tid _) -> do
                        sent <- STM.newEmptyTMVarIO
                        _ <- forkIOWithUnmask $ \_ -> killThread tid `Exception.finally` STM.atomically (STM.putTMVar sent ())
                        pure sent
                    )
                    workers
            forM_ senders $ \sent -> STM.atomically (STM.readTMVar sent)
            forM_ workers $ \(Running _ joined) -> void (STM.atomically (STM.readTMVar joined))
            STM.atomically (STM.readTVar active >>= STM.check . (== 0))
        launch (worker, observedStop, afterReturn) = do
            joined <- STM.newEmptyTMVarIO
            tid <- forkIOWithUnmask $ \unmask -> do
                result <- Exception.try (unmask (Service.runWorker worker >> afterReturn))
                STM.atomically $ do
                    expected <- maybe (STM.readTVar stopping) STM.readTVar observedStop
                    case result of
                        Left err -> do
                            previous <- (Just <$> WAL.awaitFailure wal) `STM.orElse` pure Nothing
                            let detail = Exception.toException (WorkerFailure (Service.workerName worker) err)
                            case (previous, Exception.fromException err :: Maybe Exception.SomeAsyncException) of
                                (Just _, Nothing) -> STM.modifyTVar' secondary (detail :)
                                _ -> pure ()
                            WAL.failExecution wal detail
                        Right () -> unless expected $ WAL.failExecution wal (Exception.toException (userError ("worker exited: " ++ Service.workerName worker)))
                    STM.putTMVar joined result
            IORef.modifyIORef' started (Running tid joined :)
        execute = do
            STM.atomically $ do
                checkTerminal session
                STM.putTMVar ready (Right session)
            cutoff <- STM.atomically $ guarded session $ do
                current <- STM.readTVar target
                maybe STM.retry pure current
            STM.atomically (guarded session (WAL.awaitDurable wal cutoff))
            STM.atomically (guarded session (mapM_ (\extension -> extensionDrain extension cutoff) extra))
            STM.atomically (guarded session (STM.readTVar active >>= STM.check . (== 0)))
            STM.atomically (guarded session (WAL.awaitReclaimed wal cutoff))
            STM.atomically (guarded session (WAL.requestPersist wal))
            STM.atomically (guarded session (WAL.readPersisted wal >>= STM.check . (>= cutoff)))
            STM.atomically $ guarded session $ do
                STM.writeTVar stopping True
                mapM_ extensionStop extra
                WAL.requestStop wal
            STM.atomically (guarded session (WAL.awaitStopped wal))
            workers <- IORef.readIORef started
            forM_ workers $ \(Running _ joined) -> do
                result <- STM.atomically (guarded session (STM.readTMVar joined))
                either Exception.throwIO pure result
            STM.atomically (checkTerminal session)
    ( do
            extensionActions <-
                mapM
                    ( \(ExtensionWorker name action afterReturn) -> do
                        observed <- STM.newTVarIO False
                        let acknowledge = do
                                STM.readTVar stopping >>= STM.check
                                STM.writeTVar observed True
                            worker = Service.Worker name (action acknowledge)
                        pure (worker, Just observed, afterReturn)
                    )
                    (concatMap extensionWorkers extra)
            let walActions = map (\worker -> (worker, Nothing, pure ())) (Service.workers service)
            forM_ (zip [1 ..] (walActions ++ extensionActions)) $ \(index, worker) -> do
                launch worker
                restore (afterLaunch index)
            restore execute
        )
        `Exception.catch` \err -> do
            seal
            STM.atomically (WAL.failExecution wal err)
            cancelStarted
            Exception.throwIO (PrimaryFailure err)

checkTerminal :: Session -> STM ()
checkTerminal session = do
    (WAL.awaitFailure (sessionWAL session) >>= STM.throwSTM) `STM.orElse` pure ()

guarded :: Session -> STM a -> STM a
guarded session action = checkTerminal session >> action

failExecution :: Session -> SomeException -> STM ()
failExecution session = WAL.failExecution (sessionWAL session)

awaitClosing :: Session -> STM ()
awaitClosing session = STM.readTVar (closeTarget session) >>= STM.check . isJust

{- | Admission is frozen in the same commit that captures the final WSID.
The dedicated owner finishes cleanup even if this caller is cancelled.
-}
close :: Session -> IO ()
close session = do
    STM.atomically $ do
        current <- STM.readTVar (closeTarget session)
        case current of
            Just _ -> pure ()
            Nothing -> do
                result <- STM.tryReadTMVar (finished session)
                case result of
                    Just _ -> pure ()
                    Nothing -> do
                        ( do
                                cutoff <- guarded session (WAL.freezeAdmissions (sessionWAL session))
                                mapM_ extensionFreeze (extensions session)
                                STM.writeTVar (closeTarget session) (Just cutoff)
                            )
                            `STM.catchSTM` ignoreTerminal
    outcome <- STM.atomically (STM.readTMVar (finished session))
    case outcome of
        Right () -> pure ()
        Left err -> do
            (first, later) <- STM.atomically $ do
                cause <- (Just <$> WAL.awaitFailure (sessionWAL session)) `STM.orElse` pure Nothing
                errors <- STM.readTVar (cleanupErrors session)
                pure (cause, reverse errors)
            case first of
                Just cause -> do
                    let errors = case Exception.fromException err :: Maybe PrimaryFailure of
                            Just _ -> later
                            Nothing -> later ++ [err]
                    if null errors then Exception.throwIO cause else Exception.throwIO (CleanupFailure cause errors)
                Nothing -> Exception.throwIO err
  where
    ignoreTerminal :: SomeException -> STM ()
    ignoreTerminal = WAL.failExecution (sessionWAL session)

readSummary :: Session -> STM Summary
readSummary session = do
    checkTerminal session
    result <- STM.tryReadTMVar (finished session)
    case result of
        Just (Left err) -> STM.throwSTM err
        Just (Right ()) -> STM.throwSTM (userError "database is closed")
        Nothing -> pure ()
    current <- STM.readTVar (closeTarget session)
    case current of
        Nothing -> pure (sessionSummary session)
        Just _ -> STM.throwSTM (userError "database is closing")

-- Protected users may complete work after freeze. New users cannot enter.
-- WAL access must not escape this scope; blocking users must observe terminal
-- failure so that failed teardown can wait for them before releasing ownership.
withUse :: Session -> (Summary -> WAL -> IO a) -> IO a
withUse session action = Exception.mask $ \restore -> do
    STM.atomically $ do
        checkTerminal session
        closing <- STM.readTVar (closeTarget session)
        case closing of
            Just _ -> STM.throwSTM (userError "database is closing")
            Nothing -> STM.modifyTVar' (users session) (+ 1)
    restore (action (sessionSummary session) (sessionWAL session))
        `Exception.finally` STM.atomically (STM.modifyTVar' (users session) (subtract 1))

-- The successful submission is owned through local installation. A failure
-- after submission is terminal, never converted into an ordinary rejection.
-- The caller must register any remaining durable obligation before releasing
-- ownership of the successful submission.
handoff :: Session -> Word64 -> (WSID -> ByteString) -> (WSID -> STM ()) -> (WSID -> IO ()) -> IO WAL.SubmitResult
handoff session suid build hook install = Exception.mask $ \restore -> do
    result <- WAL.submit (sessionWAL session) suid build (\wsid -> checkTerminal session >> hook wsid)
    case result of
        WAL.Submitted wsid -> do
            installed <- Exception.try (restore (install wsid))
            case installed of
                Left err -> do
                    STM.atomically (failExecution session err)
                    Exception.throwIO (err :: SomeException)
                Right () -> pure result
        _ -> pure result
