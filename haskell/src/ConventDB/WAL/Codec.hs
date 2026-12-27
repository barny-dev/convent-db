{-# LANGUAGE OverloadedStrings #-}

-- | Version 1 WAL framing. These functions do not establish file lineage.
module ConventDB.WAL.Codec
    ( Header (..)
    , Record (..)
    , DecodeError (..)
    , encodeHeader
    , decodeHeader
    , encodeRecord
    , encodeEOF
    , decodeRecord
    , filename
    , parseFilename
    ) where

import ConventDB.CRC32C qualified as CRC32C
import ConventDB.WSID (WSID (WSID))
import Data.Binary.Get qualified as Get
import Data.Binary.Put (Put)
import Data.Binary.Put qualified as Put
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.ByteString.Lazy qualified as ByteString.Lazy
import Data.Char (digitToInt, isDigit)
import Data.Word (Word32, Word64)
import Numeric (showHex)

data Header = Header {fileIndex :: !Word64, previousWSID :: !WSID}
    deriving (Eq, Show)

data Record = Ordinary !WSID !Word64 !ByteString | EOF !WSID
    deriving (Eq, Show)

data DecodeError = InvalidHeader | UnsupportedVersion !Word32 | InvalidRecord | InvalidLength
    deriving (Eq, Show)

strictPut :: Put -> ByteString
strictPut = ByteString.Lazy.toStrict . Put.runPut

withCRC :: ByteString -> ByteString
withCRC bytes = bytes <> strictPut (Put.putWord32le (CRC32C.crc32c bytes))

putWSID :: WSID -> Put
putWSID (WSID w) = Put.putWord64le w

encodeHeader :: Header -> ByteString
encodeHeader (Header index previous) = withCRC $ strictPut $ do
    Put.putByteString "CVDBWAL\0"
    Put.putWord32le 1
    Put.putWord64le index
    Put.putWord32le 0
    putWSID previous

decodeHeader :: Word64 -> ByteString -> Either DecodeError Header
decodeHeader expected bytes
    | ByteString.length bytes /= 36 = Left InvalidHeader
    | magic /= "CVDBWAL\0" || index /= expected = Left InvalidHeader
    | check /= CRC32C.crc32c (ByteString.take 32 bytes) = Left InvalidHeader
    | version /= 1 = Left (UnsupportedVersion version)
    | reserved /= 0 = Left InvalidHeader
    | otherwise = Right (Header index (WSID previous))
  where
    (magic, version, index, reserved, previous, check) = Get.runGet fields (ByteString.Lazy.fromStrict bytes)
    fields = (,,,,,) <$> Get.getByteString 8 <*> Get.getWord32le <*> Get.getWord64le <*> Get.getWord32le <*> Get.getWord64le <*> Get.getWord32le

encodeRecord :: WSID -> Word64 -> ByteString -> Either DecodeError ByteString
encodeRecord wsid suid content
    | ByteString.null content || toInteger (ByteString.length content) > toInteger (maxBound :: Word32) = Left InvalidLength
    | otherwise = Right $ withCRC $ strictPut $ do
        Put.putWord8 0x21
        putWSID wsid
        Put.putWord64le suid
        Put.putWord32le (fromIntegral (ByteString.length content))
        Put.putByteString content

encodeEOF :: WSID -> ByteString
encodeEOF wsid = withCRC $ strictPut $ Put.putWord8 0x2e >> putWSID wsid

-- | Decode one complete frame from the start of the supplied buffer.
decodeRecord :: ByteString -> Either DecodeError (Record, Int)
decodeRecord bytes
    | ByteString.null bytes = Left InvalidRecord
    | ByteString.head bytes == 0x2e = decodeEOF
    | ByteString.head bytes /= 0x21 || ByteString.length bytes < 21 = Left InvalidRecord
    | lengthWord == 0 = Left InvalidLength
    | totalInteger > toInteger (ByteString.length bytes) = Left InvalidRecord
    | not (validCRC total) = Left InvalidRecord
    | otherwise = Right (Ordinary (WSID wsid) suid (ByteString.take (fromIntegral lengthWord) (ByteString.drop 21 bytes)), total)
  where
    decodeEOF
        | ByteString.length bytes < 13 || not (validCRC 13) = Left InvalidRecord
        | otherwise = Right (EOF (WSID (word64 1)), 13)
    word64 offset = Get.runGet Get.getWord64le (ByteString.Lazy.fromStrict (ByteString.take 8 (ByteString.drop offset bytes)))
    wsid = word64 1
    suid = word64 9
    lengthWord = Get.runGet Get.getWord32le (ByteString.Lazy.fromStrict (ByteString.take 4 (ByteString.drop 17 bytes)))
    totalInteger = 25 + toInteger lengthWord
    total = fromInteger totalInteger
    validCRC size =
        let prefix = ByteString.take (size - 4) bytes
            check = Get.runGet Get.getWord32le (ByteString.Lazy.fromStrict (ByteString.take 4 (ByteString.drop (size - 4) bytes)))
         in check == CRC32C.crc32c prefix

filename :: Word64 -> String
filename index = replicate (16 - length digits) '0' <> digits <> ".wal"
  where
    digits = showHex index ""

parseFilename :: String -> Maybe Word64
parseFilename name
    | length name /= 20 || drop 16 name /= ".wal" || not (all hexDigit digits) = Nothing
    | otherwise = Just (foldl (\n c -> n * 16 + fromIntegral (digitToInt c)) 0 digits)
  where
    digits = take 16 name
    hexDigit c = isDigit c || c >= 'a' && c <= 'f'
