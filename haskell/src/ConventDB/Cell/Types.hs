-- | Internal Cell value constructors. Public construction validates payloads.
module ConventDB.Cell.Types
    ( Binding (Binding)
    , Snapshot (Snapshot)
    , Change (Change)
    ) where

import ConventDB.Metadata (DatabaseIdentity)
import ConventDB.WSID (WSID)
import Data.ByteString (ByteString)
import Data.Word (Word64)

data Binding = Binding !DatabaseIdentity !Word64 !WSID deriving (Eq, Show)
data Snapshot = Snapshot !Word64 !ByteString deriving (Eq, Show)
data Change = Change !WSID !Snapshot deriving (Eq, Show)
