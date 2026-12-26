//! Numeric columns: Pcodec, or plain.

use pco::ChunkConfig;
use pco::standalone::{simple_compress, simple_decompress_into};

use crate::{
    Block, Encoding, EncodingError, MAX_BLOCK_VALUES, Result, check_len, corrupt, saves_enough,
};

mod sealed {
    pub trait Sealed {}
}

/// A type [`encode_numbers`] stores: `f64`, `i64` or `u64`.
pub trait Number: sealed::Sealed + pco::data_types::Number + Default {
    #[doc(hidden)]
    fn write_plain(values: &[Self], out: &mut Vec<u8>);
    #[doc(hidden)]
    fn read_plain(bytes: &[u8]) -> Vec<Self>;
}

macro_rules! number {
    ($($t:ty),+) => {$(
        impl sealed::Sealed for $t {}
        impl Number for $t {
            fn write_plain(values: &[Self], out: &mut Vec<u8>) {
                out.extend(values.iter().flat_map(|v| v.to_le_bytes()));
            }
            fn read_plain(bytes: &[u8]) -> Vec<Self> {
                let (values, _) = bytes.as_chunks();
                values.iter().map(|v| Self::from_le_bytes(*v)).collect()
            }
        }
    )+};
}
number!(f64, i64, u64);

/// Encode a numeric column. Timestamps are `i64`.
///
/// # Errors
///
/// Returns [`EncodingError::BlockSize`] for no values or too many.
pub fn encode_numbers<T: Number>(values: &[T]) -> Result<Block> {
    check_len(values.len())?;
    let plain = std::mem::size_of_val(values);
    let bytes = compress(values)?;
    if saves_enough(bytes.len(), plain) {
        return Ok(Block {
            encoding: Encoding::Pco,
            bytes,
        });
    }
    let mut bytes = Vec::with_capacity(plain);
    T::write_plain(values, &mut bytes);
    Ok(Block {
        encoding: Encoding::Plain,
        bytes,
    })
}

/// Decode the `rows` values of a numeric column.
///
/// # Errors
///
/// Returns an error if the block does not hold exactly `rows` values of type
/// `T`, or `rows` is not a block's size.
pub fn decode_numbers<T: Number>(encoding: Encoding, bytes: &[u8], rows: usize) -> Result<Vec<T>> {
    match encoding {
        Encoding::Pco => decompress(bytes, rows),
        Encoding::Plain => {
            check_len(rows)?;
            if bytes.len() != rows * size_of::<T>() {
                return Err(corrupt(format!(
                    "{} bytes for {rows} plain numbers",
                    bytes.len()
                )));
            }
            Ok(T::read_plain(bytes))
        }
        Encoding::Dictionary => Err(corrupt("a numeric column stored as strings")),
    }
}

/// Pcodec with its default level, 8: the highest that is not disproportionately
/// slower to write. The level does not affect decoding speed.
pub(crate) fn compress<T: pco::data_types::Number>(values: &[T]) -> Result<Vec<u8>> {
    simple_compress(values, &ChunkConfig::default()).map_err(|e| corrupt(format!("pco: {e}")))
}

/// The counterpart of [`compress`].
///
/// Pcodec's file states its own counts. They are not trusted for an
/// allocation: it writes into a buffer of `rows` values, and a file that holds
/// another number of them is corrupt.
pub(crate) fn decompress<T: pco::data_types::Number + Default>(
    bytes: &[u8],
    rows: usize,
) -> Result<Vec<T>> {
    if rows == 0 || rows > MAX_BLOCK_VALUES {
        return Err(EncodingError::BlockSize(rows));
    }
    let mut out = vec![T::default(); rows];
    let progress =
        simple_decompress_into(bytes, &mut out).map_err(|e| corrupt(format!("pco: {e}")))?;
    if progress.n_processed != rows || !progress.finished {
        return Err(corrupt(format!("pco: not a block of {rows} values")));
    }
    Ok(out)
}
