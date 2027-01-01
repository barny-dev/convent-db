-- | Exclusive, startup-only creation and recovery of Cell databases.
module ConventDB.Startup
    ( StartupError (..)
    , Summary (..)
    , create
    , open
    ) where

import ConventDB.Startup.Internal (StartupError (DatabaseAlreadyExists, DatabaseInUse, StartupError), Summary (Summary, catalog, databaseIdentity, persisted), create, open)
