-- | Version 1 packed catalog pages. Constructors for validated images are private.
module ConventDB.Catalog.Page
    ( MetaPage
    , DescriptorPage
    , Descriptor (..)
    , SlotState (..)
    , decodeMeta
    , decodeDescriptorPage
    , newMeta
    , newDescriptorPage
    , putDescriptor
    , metaBytes
    , descriptorBytes
    , allocatedPages
    , pageId
    , descriptors
    ) where

import ConventDB.CRC32C qualified as CRC32C
import ConventDB.WSID (WSID (WSID))
import Data.Bits (shiftL, shiftR)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Either (fromRight)
import Data.Word (Word32, Word64)

newtype MetaPage = MetaPage ByteString deriving (Eq, Show)
newtype DescriptorPage = DescriptorPage ByteString deriving (Eq, Show)

data SlotState = Active | Tombstone WSID deriving (Eq, Show)
data Descriptor = Descriptor
    { descriptorSuid :: !Word64
    , descriptorType :: !Word32
    , descriptorVersion :: !Word32
    , descriptorCreation :: !WSID
    , descriptorState :: !SlotState
    }
    deriving (Eq, Show)

metaBytes :: MetaPage -> ByteString
metaBytes (MetaPage bytes) = bytes

descriptorBytes :: DescriptorPage -> ByteString
descriptorBytes (DescriptorPage bytes) = bytes

allocatedPages :: MetaPage -> Word64
allocatedPages = word64At 8 . metaBytes

pageId :: DescriptorPage -> Word64
pageId = word64At 0 . descriptorBytes

-- These helpers are used only after a length check or on internally constructed pages.
word64At :: Int -> ByteString -> Word64
word64At offset bytes = sum [fromIntegral (ByteString.index bytes (offset + i)) `shiftL` (8 * i) | i <- [0 .. 7]]

word32At :: Int -> ByteString -> Word32
word32At offset bytes = sum [fromIntegral (ByteString.index bytes (offset + i)) `shiftL` (8 * i) | i <- [0 .. 3]]

encode64 :: Word64 -> ByteString
encode64 value = ByteString.pack [fromIntegral (value `shiftR` (8 * i)) | i <- [0 .. 7]]

encode32 :: Word32 -> ByteString
encode32 value = ByteString.pack [fromIntegral (value `shiftR` (8 * i)) | i <- [0 .. 3]]

zeros :: Int -> ByteString
zeros = (`ByteString.replicate` 0)

allZero :: ByteString -> Bool
allZero = ByteString.all (== 0)

replace :: Int -> ByteString -> ByteString -> ByteString
replace offset value bytes = ByteString.take offset bytes <> value <> ByteString.drop (offset + ByteString.length value) bytes

sealMeta :: ByteString -> MetaPage
sealMeta bytes = MetaPage (replace 4092 (encode32 (CRC32C.crc32c (ByteString.take 4092 bytes))) bytes)

sealDescriptor :: ByteString -> DescriptorPage
sealDescriptor bytes = DescriptorPage (replace 60 (encode32 checksum) bytes)
  where
    checksum = CRC32C.crc32c (ByteString.take 60 bytes <> ByteString.drop 64 bytes)

newMeta :: Word64 -> Either String MetaPage
newMeta count
    | count < 2 = Left "catalog must contain at least two pages"
    | count > maxBound `div` 4096 = Left "catalog extent overflows"
    | otherwise = Right (sealMeta (ByteString.pack [67, 86, 68, 66, 45, 67, 65, 84] <> encode64 count <> zeros 4080))

newDescriptorPage :: Word64 -> Either String DescriptorPage
newDescriptorPage ident
    | ident == 0 = Left "descriptor page cannot be META"
    | ident >= maxBound `div` 4096 = Left "catalog page offset overflows"
    | otherwise = Right (sealDescriptor (encode64 ident <> zeros 4088))

decodeMeta :: ByteString -> Either String MetaPage
decodeMeta bytes
    | ByteString.length bytes /= 4096 = Left "incorrect META page size"
    | word32At 4092 bytes /= CRC32C.crc32c (ByteString.take 4092 bytes) = Left "bad META checksum"
    | ByteString.take 8 bytes /= ByteString.pack [67, 86, 68, 66, 45, 67, 65, 84] = Left "bad META signature"
    | not (allZero (ByteString.take 4076 (ByteString.drop 16 bytes))) = Left "nonzero META reserved bytes"
    | word64At 8 bytes < 2 = Left "invalid META page count"
    | word64At 8 bytes > maxBound `div` 4096 = Left "catalog extent overflows"
    | otherwise = Right (MetaPage bytes)

decodeDescriptorPage :: Word64 -> ByteString -> Either String DescriptorPage
decodeDescriptorPage expected bytes
    | ByteString.length bytes /= 4096 = Left "incorrect descriptor page size"
    | word32At 60 bytes /= CRC32C.crc32c (ByteString.take 60 bytes <> ByteString.drop 64 bytes) = Left "bad descriptor checksum"
    | expected == 0 || expected >= maxBound `div` 4096 = Left "invalid descriptor position"
    | word64At 0 bytes /= expected = Left "descriptor page position mismatch"
    | not (allZero (ByteString.take 52 (ByteString.drop 8 bytes))) = Left "nonzero descriptor header reserved bytes"
    | otherwise = do
        mapM_ (decodeSlot . slotBytes bytes) [0 .. 62]
        Right (DescriptorPage bytes)

slotBytes :: ByteString -> Int -> ByteString
slotBytes bytes slot = ByteString.take 64 (ByteString.drop (64 + 64 * slot) bytes)

decodeSlot :: ByteString -> Either String (Maybe Descriptor)
decodeSlot bytes
    | state == 0 = if allZero bytes then Right Nothing else Left "nonzero FREE slot"
    | state /= 1 && state /= 2 = Left "unknown descriptor state"
    | not (allZero (ByteString.drop 33 bytes)) = Left "nonzero slot reserved bytes"
    | typ == 0 || version == 0 = Left "reserved type or version"
    | created == 0 = Left "zero creation WSID"
    | state == 1 && deleted /= 0 = Left "ACTIVE slot has deletion WSID"
    | state == 2 && deleted <= created = Left "invalid deletion WSID"
    | otherwise = Right (Just (Descriptor suid typ version (WSID created) lifecycle))
  where
    suid = word64At 0 bytes
    typ = word32At 8 bytes
    version = word32At 12 bytes
    created = word64At 16 bytes
    deleted = word64At 24 bytes
    state = ByteString.index bytes 32
    lifecycle = if state == 1 then Active else Tombstone (WSID deleted)

descriptors :: DescriptorPage -> [Maybe Descriptor]
descriptors page = map decode [0 .. 62]
  where
    decode i = fromRight Nothing (decodeSlot (slotBytes (descriptorBytes page) i))

putDescriptor :: Int -> Descriptor -> DescriptorPage -> Either String DescriptorPage
putDescriptor slot descriptor page
    | slot < 0 || slot >= 63 = Left "invalid slot"
    | otherwise = do
        _ <- decodeSlot encoded
        Right (sealDescriptor (replace (64 + 64 * slot) encoded (descriptorBytes page)))
  where
    WSID created = descriptorCreation descriptor
    (state, deleted) = case descriptorState descriptor of
        Active -> (1, 0)
        Tombstone (WSID value) -> (2, value)
    encoded = encode64 (descriptorSuid descriptor) <> encode32 (descriptorType descriptor) <> encode32 (descriptorVersion descriptor) <> encode64 created <> encode64 deleted <> ByteString.singleton state <> zeros 31
