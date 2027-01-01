{- | Database metadata. The caller must hold exclusive database ownership.
A scan is read-only and cannot be used as a cursor until stabilized.
-}
module ConventDB.Metadata
    ( DatabaseIdentity
    , identity
    , identityBytes
    , MetadataError (..)
    , Cursor
    , cursorCovered
    , Scan
    , scanCovered
    , scanObserved
    , scanAcceptedOffset
    , Config (..)
    , defaultConfig
    , Hooks (..)
    , Metadata (..)
    , readBootstrap
    , installBootstrap
    , createReclamation
    , inspectReclamation
    , stabilize
    , forceStartup
    , newMetadata
    ) where

import ConventDB.Metadata.Codec
    ( Cursor
    , DatabaseIdentity
    , MetadataError
        ( InvalidBootstrap
        , InvalidConfiguration
        , InvalidReclamationHeader
        , InvalidReclamationProgress
        , OffsetOverflow
        , UnexpectedReclamationLength
        , UnsupportedDatabaseVersion
        , WorkerAlreadyRun
        )
    , Scan
    , identity
    , identityBytes
    )
import ConventDB.Metadata.Codec qualified as Codec
import ConventDB.Metadata.Runtime
    ( Config (Config, compactionThreshold, intervalMicros)
    , Hooks (Hooks, onPersisted, readReclaimed)
    , Metadata (Metadata, readPersisted, requestPersist)
    , defaultConfig
    , newMetadata
    )
import ConventDB.Metadata.Store
    ( createReclamation
    , forceStartup
    , inspectReclamation
    , installBootstrap
    , readBootstrap
    , stabilize
    )
import ConventDB.WSID (WSID)
import Data.Word (Word64)

cursorCovered :: Cursor -> WSID
cursorCovered = Codec.covered
scanCovered :: Scan -> WSID
scanCovered = Codec.covered . Codec.accepted
scanObserved :: Scan -> Word64
scanObserved = Codec.observed
scanAcceptedOffset :: Scan -> Word64
scanAcceptedOffset = Codec.next . Codec.accepted
