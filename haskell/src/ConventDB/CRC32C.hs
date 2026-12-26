{-# LANGUAGE BangPatterns #-}

-- | Castagnoli CRC32C, shared with the future WAL implementation.
module ConventDB.CRC32C (crc32c) where

import Data.Bits (shiftR, xor, (.&.))
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Word (Word32, Word8)

crc32c :: ByteString -> Word32
crc32c bytes = ByteString.foldl' step 0xffffffff bytes `xor` 0xffffffff
  where
    step :: Word32 -> Word8 -> Word32
    step !crc byte = bits 8 (crc `xor` fromIntegral byte)
    bits :: Int -> Word32 -> Word32
    bits 0 !crc = crc
    bits n !crc =
        bits (n - 1) $
            if crc .&. 1 == 1
                then (crc `shiftR` 1) `xor` 0x82f63b78
                else crc `shiftR` 1
