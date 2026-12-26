//! # chronix-encoding
//!
//! The lossless column codecs of the Chronix segment format.
//!
//! | Values | Codec | Why |
//! |---|---|---|
//! | `f64`, `i64`, `u64`, time | [Pcodec](https://arxiv.org/abs/2502.06112) | Finds the decimal, integer or step structure of a column by itself and entropy-codes what is left |
//! | `i128` decimals | Pcodec over the 64-bit halves | A mantissa that fits an `i64` costs what the integer costs |
//! | Text and opaque bytes | Dictionary, or concatenated | Lengths and indices are integer columns, so they go through Pcodec too |
//!
//! Each `encode_*` returns a [`Block`]: the bytes and the [`Encoding`] that
//! says how to read them. A column that Pcodec or a dictionary would not make
//! at least 5 % smaller is stored plain.
//!
//! A block carries no value count. The caller stores it — a segment has it in
//! its metadata — and passes it back to decode. The count sizes every
//! allocation; nothing inside a block does.
//!
//! ```
//! use chronix_encoding::{decode_numbers, encode_numbers};
//!
//! let volts: Vec<f64> = (0..1_000).map(|i| f64::from(2_300 + i % 7) / 10.0).collect();
//! let block = encode_numbers(&volts)?;
//! assert!(block.bytes.len() * 10 < volts.len() * 8);
//! assert_eq!(decode_numbers::<f64>(block.encoding, &block.bytes, 1_000)?, volts);
//! # Ok::<(), chronix_encoding::EncodingError>(())
//! ```

#![warn(missing_docs)]
#![forbid(unsafe_code)]

mod decimal;
mod error;
mod number;
mod strings;

pub use decimal::{decode_decimals, encode_decimals};
pub use error::{EncodingError, Result};
pub use number::{Number, decode_numbers, encode_numbers};
pub use strings::{Strings, decode_strings, encode_strings};

/// The most values one block may hold.
///
/// A flipped bit in a stored count must end in an error and not in an
/// allocation that kills the process.
pub const MAX_BLOCK_VALUES: usize = 1 << 24;

/// A codec must save more than this share of the plain size, in percent, to be
/// worth decoding.
const MIN_SAVING_PERCENT: usize = 5;

/// How a block's bytes are to be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Encoding {
    /// The values as they are: little-endian numbers, or concatenated strings.
    Plain = 0,
    /// Pcodec.
    Pco = 1,
    /// Distinct strings, and one index into them per value.
    Dictionary = 2,
}

impl Encoding {
    /// Every encoding.
    pub const ALL: [Self; 3] = [Self::Plain, Self::Pco, Self::Dictionary];

    /// The byte that stands for this encoding on disk.
    #[must_use]
    pub const fn tag(self) -> u8 {
        self as u8
    }

    /// The encoding a stored byte stands for.
    ///
    /// # Errors
    ///
    /// Returns [`EncodingError::UnknownEncoding`] for any other byte.
    pub fn from_tag(tag: u8) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|e| e.tag() == tag)
            .ok_or(EncodingError::UnknownEncoding(tag))
    }
}

impl std::fmt::Display for Encoding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Plain => "plain",
            Self::Pco => "pco",
            Self::Dictionary => "dictionary",
        })
    }
}

/// An encoded column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Block {
    /// How to read `bytes`.
    pub encoding: Encoding,
    /// The encoded values.
    pub bytes: Vec<u8>,
}

fn saves_enough(encoded: usize, plain: usize) -> bool {
    encoded * 100 < plain * (100 - MIN_SAVING_PERCENT)
}

/// Refuse to encode a block no reader would accept.
fn check_len(values: usize) -> Result<()> {
    if values == 0 || values > MAX_BLOCK_VALUES {
        return Err(EncodingError::BlockSize(values));
    }
    Ok(())
}

fn corrupt(detail: impl Into<String>) -> EncodingError {
    EncodingError::Corrupt(detail.into())
}

/// Append `part` behind its length, for a block made of several.
fn push_part(out: &mut Vec<u8>, part: &[u8]) -> Result<()> {
    let len = u32::try_from(part.len()).map_err(|_| EncodingError::BlockSize(part.len()))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(part);
    Ok(())
}

/// Split off what [`push_part`] appended.
fn take_part(bytes: &[u8]) -> Result<(&[u8], &[u8])> {
    let (len, rest) = take_u32(bytes)?;
    rest.split_at_checked(len as usize)
        .ok_or_else(|| corrupt("a part runs past the end of its block"))
}

fn take_u32(bytes: &[u8]) -> Result<(u32, &[u8])> {
    let (head, rest) = bytes
        .split_first_chunk::<4>()
        .ok_or_else(|| corrupt("a block ends inside a length"))?;
    Ok((u32::from_le_bytes(*head), rest))
}
