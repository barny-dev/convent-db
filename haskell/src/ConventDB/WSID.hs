-- | A write sequence identifier. Allocation and overflow handling belong to WAL.
module ConventDB.WSID (WSID (..)) where

import Data.Word (Word64)

newtype WSID = WSID Word64 deriving (Eq, Ord, Show)
