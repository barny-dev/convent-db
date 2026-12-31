-- | A single supervised, exclusively owned in-process database session.
module ConventDB.Runtime
    ( Session
    , create
    , open
    , close
    , withCreate
    , withOpen
    , readSummary
    ) where

import ConventDB.Runtime.Internal (Session, close, create, open, readSummary, withCreate, withOpen)
