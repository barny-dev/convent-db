{- | A single supervised, exclusively owned in-process database session.

Prefer 'withCreate' and 'withOpen' for scoped ownership. Callers using 'create'
or 'open' directly must mask asynchronous exceptions during acquisition and
install a 'close' handler before restoring interruptibility. Otherwise an
exception at the return boundary can leave the owner running without a handle.
-}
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
