{-# LANGUAGE OverloadedStrings #-}
module ConventDB.Metadata.Codec
  ( DatabaseIdentity, identity, identityBytes, MetadataError(..)
  , Cursor(..), Scan(..), encodeBootstrap, decodeBootstrap
  , encodeHeader, decodeHeader, encodeEntry, decodeEntry, prepareEntry
  ) where

import Control.Exception (Exception)
import Data.Binary.Get
import Data.Binary.Put
import Data.ByteString (ByteString)
import qualified Data.ByteString as B
import qualified Data.ByteString.Lazy as L
import Data.Word
import ConventDB.CRC32C
import ConventDB.WSID

newtype DatabaseIdentity = DatabaseIdentity ByteString deriving (Eq, Show)
identity :: ByteString -> Either MetadataError DatabaseIdentity
identity b | B.length b == 16 = Right (DatabaseIdentity b)
           | otherwise = Left InvalidBootstrap
identityBytes :: DatabaseIdentity -> ByteString
identityBytes (DatabaseIdentity b) = b

data MetadataError = InvalidBootstrap | UnsupportedDatabaseVersion Word32
  | InvalidReclamationHeader | UnexpectedReclamationLength Word64 Word64
  | InvalidReclamationProgress | OffsetOverflow | InvalidConfiguration
  | WorkerAlreadyRun deriving (Eq, Show)
instance Exception MetadataError

data Cursor = Cursor { covered :: !WSID, chain :: !Word32, next :: !Word64 }
  deriving (Eq, Show)
data Scan = Scan { accepted :: !Cursor, observed :: !Word64 }
  deriving (Eq, Show)

strictPut :: Put -> ByteString
strictPut = L.toStrict . runPut
wordBytes :: WSID -> Put
wordBytes (WSID w) = putWord64le w
withCRC :: ByteString -> ByteString
withCRC b = b <> strictPut (putWord32le (crc32c b))

encodeBootstrap :: DatabaseIdentity -> ByteString
encodeBootstrap i = withCRC $ strictPut $ do
  putByteString "CVDBROOT"
  putWord32le 1
  putByteString (identityBytes i)

decodeBootstrap :: ByteString -> Either MetadataError DatabaseIdentity
decodeBootstrap b
  | B.length b /= 32 = Left InvalidBootstrap
  | magic /= "CVDBROOT" || checksum /= crc32c (B.take 28 b) = Left InvalidBootstrap
  | version /= 1 = Left (UnsupportedDatabaseVersion version)
  | otherwise = identity ident
  where
    (magic, version, ident, checksum) = runGet getFields (L.fromStrict b)
    getFields = (,,,) <$> getByteString 8 <*> getWord32le <*> getByteString 16 <*> getWord32le

encodeHeader :: WSID -> ByteString
encodeHeader w = withCRC $ strictPut $ putByteString "CVDBRECL" >> wordBytes w

decodeHeader :: ByteString -> Either MetadataError Cursor
decodeHeader b
  | B.length b /= 20 = Left InvalidReclamationHeader
  | magic /= "CVDBRECL" || check /= crc32c (B.take 16 b) = Left InvalidReclamationHeader
  | otherwise = Right (Cursor (WSID base) check 20)
  where
    (magic,base,check) = runGet ((,,) <$> getByteString 8 <*> getWord64le <*> getWord32le) (L.fromStrict b)

entryCRC :: Cursor -> WSID -> Word32
entryCRC c target = crc32c $ strictPut $ wordBytes (covered c) >> putWord32le (chain c) >> wordBytes target
encodeEntry :: Cursor -> WSID -> ByteString
encodeEntry c target = strictPut $ wordBytes target >> putWord32le (entryCRC c target)

decodeEntry :: Cursor -> ByteString -> Maybe Cursor
decodeEntry c b
  | B.length b /= 12 || target <= covered c || check /= entryCRC c target = Nothing
  | next c > maxBound - 12 = Nothing
  | otherwise = Just (Cursor target check (next c + 12))
  where
    (target,check) = runGet ((,) <$> (WSID <$> getWord64le) <*> getWord32le) (L.fromStrict b)

prepareEntry :: Cursor -> WSID -> Either MetadataError (ByteString, Cursor)
prepareEntry c target
  | target <= covered c = Left InvalidReclamationProgress
  | next c > maxBound - 12 = Left OffsetOverflow
  | otherwise = let check = entryCRC c target
                in Right (encodeEntry c target, Cursor target check (next c + 12))
