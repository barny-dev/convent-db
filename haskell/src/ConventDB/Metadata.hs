-- | Database metadata. The caller must hold exclusive database ownership.
-- A scan is read-only and cannot be used as a cursor until stabilized.
module ConventDB.Metadata
  ( DatabaseIdentity, identity, identityBytes, MetadataError(..)
  , Cursor, cursorCovered, Scan, scanCovered, scanObserved, scanAcceptedOffset
  , Config(..), defaultConfig, Hooks(..), Metadata(..)
  , readBootstrap, installBootstrap, createReclamation, inspectReclamation
  , stabilize, forceStartup, newMetadata ) where

import Data.Word (Word64)
import ConventDB.Metadata.Codec
import ConventDB.Metadata.Store
import ConventDB.Metadata.Runtime
import ConventDB.WSID (WSID)

cursorCovered :: Cursor -> WSID
cursorCovered = covered
scanCovered :: Scan -> WSID
scanCovered = covered . accepted
scanObserved :: Scan -> Word64
scanObserved = observed
scanAcceptedOffset :: Scan -> Word64
scanAcceptedOffset = next . accepted
