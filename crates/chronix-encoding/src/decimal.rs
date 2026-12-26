//! Exact decimal columns: `i128` mantissas, whose scale the column records.
//!
//! ```text
//! [length of high: u32][high: pco i64][low: pco]
//! ```
//!
//! Nearly every column's mantissas fit an `i64`. Then `high` is empty and
//! `low` holds them; otherwise the two are the halves of the mantissa.

use crate::number::{compress, decompress};
use crate::{Block, Encoding, Result, check_len, corrupt, push_part, take_part};

/// Encode a column of decimal mantissas.
///
/// # Errors
///
/// Returns [`BlockSize`](crate::EncodingError::BlockSize) for no values or too
/// many.
pub fn encode_decimals(values: &[i128]) -> Result<Block> {
    check_len(values.len())?;
    let narrow: Option<Vec<i64>> = values.iter().map(|&v| i64::try_from(v).ok()).collect();
    let mut bytes = Vec::new();
    if let Some(narrow) = narrow {
        push_part(&mut bytes, &[])?;
        bytes.extend(compress(&narrow)?);
    } else {
        #[allow(clippy::cast_possible_truncation)] // the halves, on purpose
        let (high, low): (Vec<i64>, Vec<i64>) =
            values.iter().map(|&v| ((v >> 64) as i64, v as i64)).unzip();
        push_part(&mut bytes, &compress(&high)?)?;
        bytes.extend(compress(&low)?);
    }
    Ok(Block {
        encoding: Encoding::Pco,
        bytes,
    })
}

/// Decode the `rows` mantissas of a decimal column.
///
/// # Errors
///
/// Returns an error if the block does not hold exactly `rows` of them.
pub fn decode_decimals(encoding: Encoding, bytes: &[u8], rows: usize) -> Result<Vec<i128>> {
    if encoding != Encoding::Pco {
        return Err(corrupt(format!("a decimal column stored as {encoding}")));
    }
    let (high, low) = take_part(bytes)?;
    let low: Vec<i64> = decompress(low, rows)?;
    if high.is_empty() {
        return Ok(low.into_iter().map(i128::from).collect());
    }
    let high: Vec<i64> = decompress(high, rows)?;
    Ok(high
        .into_iter()
        .zip(low)
        .map(|(high, low)| i128::from(high) << 64 | i128::from(low.cast_unsigned()))
        .collect())
}
