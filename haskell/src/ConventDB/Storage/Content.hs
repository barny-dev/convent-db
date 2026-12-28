-- | Common WAL content envelopes. Storage-specific payloads remain opaque.
module ConventDB.Storage.Content
    ( CatalogCreate (..)
    , CatalogDelete (..)
    , Content (..)
    , Codec (..)
    , StorageCodecs (..)
    , encode
    , decode
    , decodeTypedCreate
    , decodeTypedData
    ) where

import Control.Monad (when)
import ConventDB.Catalog.Page (Descriptor (descriptorCreation, descriptorState, descriptorSuid), DescriptorPage, MetaPage, SlotState (Active, Tombstone))
import ConventDB.Catalog.Page qualified as Page
import ConventDB.WSID (WSID)
import Data.Bits (Bits, shiftL, shiftR)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Word (Word32, Word64, Word8)

data CatalogCreate = CatalogCreate !Int !DescriptorPage !(Maybe MetaPage) deriving (Eq, Show)
data CatalogDelete = CatalogDelete !Int !DescriptorPage deriving (Eq, Show)
data Content = Create !CatalogCreate !ByteString | Delete !CatalogDelete | Data !ByteString deriving (Eq, Show)
data Codec a = Codec {encodeValue :: a -> ByteString, decodeValue :: ByteString -> Either String a}
data StorageCodecs create change = StorageCodecs {createCodec :: Codec create, changeCodec :: Codec change}

encode32 :: Word32 -> ByteString
encode32 value = ByteString.pack [fromIntegral (value `shiftR` (8 * i)) | i <- [0 .. 3]]

wordAt :: (Num a, Bits a) => Int -> Int -> ByteString -> a
wordAt offset count bytes = sum [fromIntegral (ByteString.index bytes (offset + i)) `shiftL` (8 * i) | i <- [0 .. count - 1]]

encode :: Content -> Either String ByteString
encode (Data bytes) = Right (ByteString.cons 3 bytes)
encode (Delete (CatalogDelete slot page)) = lifecyclePrefix 2 slot page
encode (Create (CatalogCreate slot page meta) payload)
    | toInteger (ByteString.length payload) > toInteger (maxBound :: Word32) = Left "CREATE payload too large"
    | otherwise = do
        prefix <- lifecyclePrefix 1 slot page
        case meta of
            Just m | Page.pageId page /= Page.allocatedPages m - 1 -> Left "growth page does not match META"
            _ -> pure ()
        pure (prefix <> encode32 (fromIntegral (ByteString.length payload)) <> payload <> maybe ByteString.empty Page.metaBytes meta)

lifecyclePrefix :: Word8 -> Int -> DescriptorPage -> Either String ByteString
lifecyclePrefix tag slot page
    | slot < 0 || slot >= 63 = Left "invalid target slot"
    | otherwise = Right (ByteString.pack [tag, fromIntegral slot] <> Page.descriptorBytes page)

decode :: Word64 -> WSID -> ByteString -> Either String Content
decode suid wsid bytes = case ByteString.uncons bytes of
    Nothing -> Left "empty content"
    Just (3, body) -> Right (Data body)
    Just (tag, _) | tag == 1 || tag == 2 -> do
        when (ByteString.length bytes < 4098) (Left "truncated lifecycle page")
        let slot = fromIntegral (ByteString.index bytes 1)
            image = ByteString.take 4096 (ByteString.drop 2 bytes)
            ident = wordAt 0 8 image :: Word64
        when (slot >= 63) (Left "invalid target slot")
        page <- Page.decodeDescriptorPage ident image
        descriptor <- case drop slot (Page.descriptors page) of
            Just value : _ -> Right value
            _ -> Left "target slot is FREE"
        when (descriptorSuid descriptor /= suid) (Left "target SUID mismatch")
        case (tag, descriptorState descriptor) of
            (1, Active) | descriptorCreation descriptor == wsid -> decodeCreate slot page
            (2, Tombstone deletion)
                | deletion == wsid ->
                    if ByteString.length bytes == 4098 then Right (Delete (CatalogDelete slot page)) else Left "incorrect DELETE length"
            _ -> Left "target lifecycle WSID or state mismatch"
    Just _ -> Left "unknown content tag"
  where
    decodeCreate slot page = do
        when (ByteString.length bytes < 4102) (Left "truncated CREATE length")
        let n = wordAt 4098 4 bytes :: Word32
            remaining = ByteString.length bytes - 4102
        when (toInteger n > toInteger remaining) (Left "truncated CREATE payload")
        let payload = ByteString.take (fromIntegral n) (ByteString.drop 4102 bytes)
            suffix = ByteString.drop (4102 + fromIntegral n) bytes
        meta <- case ByteString.length suffix of
            0 -> Right Nothing
            4096 -> Just <$> Page.decodeMeta suffix
            _ -> Left "invalid CREATE remainder"
        case meta of
            Just m | Page.pageId page /= Page.allocatedPages m - 1 -> Left "growth page does not match META"
            _ -> pure ()
        pure (Create (CatalogCreate slot page meta) payload)

decodeTypedCreate :: StorageCodecs a b -> ByteString -> Either String a
decodeTypedCreate codecs = decodeValue (createCodec codecs)

decodeTypedData :: StorageCodecs a b -> ByteString -> Either String b
decodeTypedData codecs = decodeValue (changeCodec codecs)
