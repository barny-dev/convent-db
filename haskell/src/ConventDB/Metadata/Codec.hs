{-# LANGUAGE OverloadedStrings #-}

module ConventDB.Metadata.Codec
    ( DatabaseIdentity
    , identity
    , identityBytes
    , MetadataError (..)
    , Cursor (..)
    , Scan (..)
    , encodeBootstrap
    , decodeBootstrap
    , encodeHeader
    , decodeHeader
    , encodeEntry
    , decodeEntry
    , prepareEntry
    ) where

import Control.Exception (Exception)
import ConventDB.CRC32C qualified as CRC32C
import ConventDB.WSID (WSID (WSID))
import Data.Binary.Get qualified as Get
import Data.Binary.Put (Put)
import Data.Binary.Put qualified as Put
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.ByteString.Lazy qualified as ByteString.Lazy
import Data.Word (Word32, Word64)

newtype DatabaseIdentity = DatabaseIdentity ByteString deriving (Eq, Show)
identity :: ByteString -> Either MetadataError DatabaseIdentity
identity b
    | ByteString.length b == 16 = Right (DatabaseIdentity b)
    | otherwise = Left InvalidBootstrap
identityBytes :: DatabaseIdentity -> ByteString
identityBytes (DatabaseIdentity b) = b

data MetadataError
    = InvalidBootstrap
    | UnsupportedDatabaseVersion Word32
    | InvalidReclamationHeader
    | UnexpectedReclamationLength Word64 Word64
    | InvalidReclamationProgress
    | OffsetOverflow
    | InvalidConfiguration
    | WorkerAlreadyRun
    deriving (Eq, Show)
instance Exception MetadataError

data Cursor = Cursor {covered :: !WSID, chain :: !Word32, next :: !Word64}
    deriving (Eq, Show)
data Scan = Scan {accepted :: !Cursor, observed :: !Word64}
    deriving (Eq, Show)

strictPut :: Put -> ByteString
strictPut = ByteString.Lazy.toStrict . Put.runPut
wordBytes :: WSID -> Put
wordBytes (WSID w) = Put.putWord64le w
withCRC :: ByteString -> ByteString
withCRC b = b <> strictPut (Put.putWord32le (CRC32C.crc32c b))

encodeBootstrap :: DatabaseIdentity -> ByteString
encodeBootstrap i = withCRC $ strictPut $ do
    Put.putByteString "CVDBROOT"
    Put.putWord32le 1
    Put.putByteString (identityBytes i)

decodeBootstrap :: ByteString -> Either MetadataError DatabaseIdentity
decodeBootstrap b
    | ByteString.length b /= 32 = Left InvalidBootstrap
    | magic /= "CVDBROOT" || checksum /= CRC32C.crc32c (ByteString.take 28 b) = Left InvalidBootstrap
    | version /= 1 = Left (UnsupportedDatabaseVersion version)
    | otherwise = identity ident
  where
    (magic, version, ident, checksum) = Get.runGet getFields (ByteString.Lazy.fromStrict b)
    getFields = (,,,) <$> Get.getByteString 8 <*> Get.getWord32le <*> Get.getByteString 16 <*> Get.getWord32le

encodeHeader :: WSID -> ByteString
encodeHeader w = withCRC $ strictPut $ Put.putByteString "CVDBRECL" >> wordBytes w

decodeHeader :: ByteString -> Either MetadataError Cursor
decodeHeader b
    | ByteString.length b /= 20 = Left InvalidReclamationHeader
    | magic /= "CVDBRECL" || check /= CRC32C.crc32c (ByteString.take 16 b) = Left InvalidReclamationHeader
    | otherwise = Right (Cursor (WSID base) check 20)
  where
    (magic, base, check) = Get.runGet ((,,) <$> Get.getByteString 8 <*> Get.getWord64le <*> Get.getWord32le) (ByteString.Lazy.fromStrict b)

entryCRC :: Cursor -> WSID -> Word32
entryCRC c target = CRC32C.crc32c $ strictPut $ wordBytes (covered c) >> Put.putWord32le (chain c) >> wordBytes target
encodeEntry :: Cursor -> WSID -> ByteString
encodeEntry c target = strictPut $ wordBytes target >> Put.putWord32le (entryCRC c target)

decodeEntry :: Cursor -> ByteString -> Maybe Cursor
decodeEntry c b
    | ByteString.length b /= 12 || target <= covered c || check /= entryCRC c target = Nothing
    | next c > maxBound - 12 = Nothing
    | otherwise = Just (Cursor target check (next c + 12))
  where
    (target, check) = Get.runGet ((,) <$> (WSID <$> Get.getWord64le) <*> Get.getWord32le) (ByteString.Lazy.fromStrict b)

prepareEntry :: Cursor -> WSID -> Either MetadataError (ByteString, Cursor)
prepareEntry c target
    | target <= covered c = Left InvalidReclamationProgress
    | next c > maxBound - 12 = Left OffsetOverflow
    | otherwise =
        let check = entryCRC c target
         in Right (encodeEntry c target, Cursor target check (next c + 12))
