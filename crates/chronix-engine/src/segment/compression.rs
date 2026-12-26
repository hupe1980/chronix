//! Block compression, for the blocks that hold text.
//!
//! Pcodec's output has no redundancy left for a general compressor, so
//! numeric blocks are never offered to one.

use chronix_core::config::CompressionCodec;

use crate::segment::error::{Result, SegmentError};
use crate::segment::metadata::Compressed;

/// A block must shrink by more than this share, in percent: every later read
/// pays for the decompression.
const MIN_SAVING_PERCENT: usize = 5;

/// Compress `data`, unless that does not make it at least 5 % smaller.
///
/// `level` applies to Zstandard.
///
/// # Errors
///
/// Returns an error if the codec fails.
pub fn compress(
    data: &[u8],
    codec: CompressionCodec,
    level: i32,
) -> Result<Option<(Vec<u8>, Compressed)>> {
    let Ok(encoded_length) = u32::try_from(data.len()) else {
        return Ok(None);
    };
    let (bytes, zstd) = match codec {
        CompressionCodec::None => return Ok(None),
        CompressionCodec::Lz4 => (lz4_flex::block::compress(data), false),
        CompressionCodec::Zstd => (zstd::bulk::compress(data, level)?, true),
    };
    let worth_it = bytes.len() * 100 < data.len() * (100 - MIN_SAVING_PERCENT);
    Ok(worth_it.then_some((
        bytes,
        Compressed {
            zstd,
            encoded_length,
        },
    )))
}

/// Undo [`compress`].
///
/// # Errors
///
/// Returns an error if `data` does not decompress to the recorded length.
pub fn decompress(data: &[u8], compressed: Compressed) -> Result<Vec<u8>> {
    let length = compressed.encoded_length as usize;
    let corrupt = |e: &dyn std::fmt::Display| SegmentError::CorruptFile {
        detail: format!("a block does not decompress: {e}"),
    };
    let bytes = if compressed.zstd {
        zstd::bulk::decompress(data, length).map_err(|e| corrupt(&e))?
    } else {
        lz4_flex::block::decompress(data, length).map_err(|e| corrupt(&e))?
    };
    if bytes.len() != length {
        return Err(corrupt(&format!("{} bytes, not {length}", bytes.len())));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_shrinks_and_comes_back() {
        let data = b"temperature within range; ".repeat(400);
        for codec in [CompressionCodec::Lz4, CompressionCodec::Zstd] {
            let (bytes, how) = compress(&data, codec, 3).unwrap().unwrap();
            assert!(bytes.len() * 10 < data.len());
            assert_eq!(decompress(&bytes, how).unwrap(), data);
            assert!(decompress(&bytes[..bytes.len() / 2], how).is_err());
            let wrong = Compressed {
                encoded_length: how.encoded_length + 1,
                ..how
            };
            assert!(decompress(&bytes, wrong).is_err());
        }
    }

    #[test]
    fn a_block_that_would_not_shrink_is_left_alone() {
        // The high bits of a xorshift generator.
        let mut state = 1u64;
        let noise: Vec<u8> = (0..4_096)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 56) as u8
            })
            .collect();
        for codec in [CompressionCodec::Lz4, CompressionCodec::Zstd] {
            assert!(compress(&noise, codec, 3).unwrap().is_none());
            assert!(compress(&[], codec, 3).unwrap().is_none());
        }
        let text = [b'a'; 4_096];
        assert!(
            compress(&text, CompressionCodec::None, 3)
                .unwrap()
                .is_none()
        );
    }
}
