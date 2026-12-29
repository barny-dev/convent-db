-- | Cell v1 WAL payload and complete state-file encodings.
module ConventDB.Cell.Codec
    ( Binding
    , Snapshot
    , Change
    , CreatePayload
    , createPayload
    , createBytes
    , binding
    , snapshot
    , change
    , snapshotVersion
    , snapshotBytes
    , codecs
    , encodeFile
    , decodeFile
    , validateFileSize
    ) where

import Control.Monad (when)
import ConventDB.CRC32C qualified as CRC32C
import ConventDB.Catalog.Page (Descriptor (descriptorCreation, descriptorSuid, descriptorType, descriptorVersion))
import ConventDB.Cell.Types (Binding (Binding), Change (Change), Snapshot (Snapshot))
import ConventDB.Metadata (DatabaseIdentity)
import ConventDB.Metadata qualified as Metadata
import ConventDB.Storage.Content (Codec (Codec), StorageCodecs (StorageCodecs))
import ConventDB.WSID (WSID (WSID))
import Data.Bits (shiftL, shiftR)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Word (Word32, Word64)

newtype CreatePayload = CreatePayload ByteString deriving (Eq, Show)

createPayload :: ByteString -> Either String CreatePayload
createPayload bytes = CreatePayload <$> checkPayload bytes

createBytes :: CreatePayload -> ByteString
createBytes (CreatePayload bytes) = bytes

binding :: DatabaseIdentity -> Descriptor -> Either String Binding
binding ident descriptor
    | descriptorType descriptor /= 1 || descriptorVersion descriptor /= 1 = Left "unsupported Cell type or version"
    | otherwise = Right (Binding ident (descriptorSuid descriptor) (descriptorCreation descriptor))

snapshot :: Word64 -> ByteString -> Either String Snapshot
snapshot version bytes = Snapshot version <$> checkPayload bytes

change :: WSID -> Snapshot -> Change
change = Change

snapshotVersion :: Snapshot -> Word64
snapshotVersion (Snapshot version _) = version

snapshotBytes :: Snapshot -> ByteString
snapshotBytes (Snapshot _ bytes) = bytes

limit :: Int
limit = 65536

checkPayload :: ByteString -> Either String ByteString
checkPayload bytes
    | ByteString.length bytes > limit = Left "Cell payload exceeds 65536 bytes"
    | otherwise = Right (ByteString.copy bytes)

encode32 :: Word32 -> ByteString
encode32 x = ByteString.pack [fromIntegral (x `shiftR` (8 * i)) | i <- [0 .. 3]]

encode64 :: Word64 -> ByteString
encode64 x = ByteString.pack [fromIntegral (x `shiftR` (8 * i)) | i <- [0 .. 7]]

word32 :: Int -> ByteString -> Word32
word32 offset bytes = sum [fromIntegral (ByteString.index bytes (offset + i)) `shiftL` (8 * i) | i <- [0 .. 3]]

word64 :: Int -> ByteString -> Word64
word64 offset bytes = sum [fromIntegral (ByteString.index bytes (offset + i)) `shiftL` (8 * i) | i <- [0 .. 7]]

encodeChange :: Change -> ByteString
encodeChange (Change (WSID creation) (Snapshot version payload)) =
    encode64 creation <> encode64 version <> encode32 (fromIntegral (ByteString.length payload)) <> payload

decodeChange :: WSID -> ByteString -> Either String Change
decodeChange expected bytes = do
    when (ByteString.length bytes < 20) (Left "truncated Cell DATA")
    let creation = WSID (word64 0 bytes)
        n = word32 16 bytes
    when (creation /= expected) (Left "Cell creation WSID mismatch")
    when (n > fromIntegral limit || toInteger n + 20 /= toInteger (ByteString.length bytes)) (Left "invalid Cell DATA length")
    payload <- checkPayload (ByteString.drop 20 bytes)
    pure (Change creation (Snapshot (word64 8 bytes) payload))

-- Encode inputs must have been checked with the corresponding decoder before submission.
codecs :: WSID -> StorageCodecs CreatePayload Change
codecs creation = StorageCodecs (Codec createBytes createPayload) (Codec encodeChange (decodeChange creation))

encodeFile :: Binding -> Snapshot -> Either String ByteString
encodeFile (Binding ident suid (WSID creation)) (Snapshot version payload) = do
    owned <- checkPayload payload
    let header =
            ByteString.pack [67, 86, 68, 77, 89, 48, 48, 49]
                <> ByteString.replicate 4 0
                <> encode32 1
                <> encode32 1
                <> encode32 (fromIntegral (ByteString.length owned))
                <> Metadata.identityBytes ident
                <> encode64 suid
                <> encode64 creation
                <> encode64 version
        body = header <> owned
    pure (body <> encode32 (CRC32C.crc32c body))

validateFileSize :: Int -> ByteString -> Either String Int
validateFileSize size header = do
    when (size < 68 || size > 65604 || ByteString.length header /= 64) (Left "invalid Cell file size")
    let n = word32 20 header
    when (n > fromIntegral limit || toInteger n + 68 /= toInteger size) (Left "invalid Cell payload length")
    pure (fromIntegral n)

decodeFile :: Binding -> ByteString -> Either String Snapshot
decodeFile (Binding ident suid (WSID creation)) bytes = do
    let size = ByteString.length bytes
    n <- validateFileSize size (ByteString.take 64 bytes)
    when (word32 (size - 4) bytes /= CRC32C.crc32c (ByteString.take (size - 4) bytes)) (Left "invalid Cell checksum")
    when (ByteString.take 8 bytes /= ByteString.pack [67, 86, 68, 77, 89, 48, 48, 49]) (Left "invalid Cell magic")
    when (word32 8 bytes /= 0 || word32 12 bytes /= 1 || word32 16 bytes /= 1) (Left "invalid Cell format")
    when (ByteString.take 16 (ByteString.drop 24 bytes) /= Metadata.identityBytes ident || word64 40 bytes /= suid || word64 48 bytes /= creation) (Left "Cell binding mismatch")
    payload <- checkPayload (ByteString.take n (ByteString.drop 64 bytes))
    pure (Snapshot (word64 56 bytes) payload)
