-- | Minimal records for a service and its unstarted worker actions.
module ConventDB.Service
    ( Service (..)
    , Worker (..)
    ) where

data Service a = Service
    { handle :: a
    , workers :: [Worker]
    }

data Worker = Worker
    { workerName :: String
    , runWorker :: IO ()
    }
