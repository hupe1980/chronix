//! Columns of strings and opaque bytes.
//!
//! ```text
//! dictionary: [length of indices: u32][indices: pco u32][entries: u32][strings]
//! plain:      [strings]
//! strings:    [length of lengths: u32][lengths: pco u32][the strings, concatenated]
//! ```
//!
//! The concatenated bytes are left to the segment's block compression.

use std::collections::HashMap;

use crate::number::{compress, decompress};
use crate::{
    Block, Encoding, EncodingError, Result, check_len, corrupt, push_part, take_part, take_u32,
};

/// Decoded strings, laid out as Arrow does: value `i` is
/// `bytes[offsets[i]..offsets[i + 1]]`.
///
/// The bytes are as they were stored; that they are text is for the caller to
/// check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Strings {
    /// One more offset than there are values, starting at 0.
    pub offsets: Vec<i32>,
    /// The values, concatenated.
    pub bytes: Vec<u8>,
}

/// Encode a column of strings or opaque bytes.
///
/// # Errors
///
/// Returns [`EncodingError::BlockSize`] for no values or too many, and
/// [`EncodingError::StringsTooLarge`] if they exceed 2 GiB.
pub fn encode_strings<'a>(
    values: impl ExactSizeIterator<Item = &'a [u8]> + Clone,
) -> Result<Block> {
    let rows = values.len();
    check_len(rows)?;
    let total: usize = values.clone().map(<[u8]>::len).sum();
    if i32::try_from(total).is_err() {
        return Err(EncodingError::StringsTooLarge);
    }
    if let Some((entries, indices)) = dictionary(values.clone()) {
        let mut bytes = Vec::new();
        push_part(&mut bytes, &compress(&indices)?)?;
        #[allow(clippy::cast_possible_truncation)] // at most `MAX_BLOCK_VALUES`
        bytes.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        push_strings(&mut bytes, entries.iter().copied())?;
        // Stored plain, a value costs its bytes and, compressed, about one more.
        if saves(bytes.len(), total + rows) {
            return Ok(Block {
                encoding: Encoding::Dictionary,
                bytes,
            });
        }
    }
    let mut bytes = Vec::with_capacity(total + rows);
    push_strings(&mut bytes, values)?;
    Ok(Block {
        encoding: Encoding::Plain,
        bytes,
    })
}

fn saves(encoded: usize, plain: usize) -> bool {
    crate::saves_enough(encoded, plain)
}

/// The distinct values in order of appearance and each value's index, or
/// `None` once more than half the column is distinct.
fn dictionary<'a>(
    values: impl ExactSizeIterator<Item = &'a [u8]>,
) -> Option<(Vec<&'a [u8]>, Vec<u32>)> {
    let most = values.len().div_ceil(2);
    let mut known: HashMap<&[u8], u32> = HashMap::new();
    let mut entries: Vec<&[u8]> = Vec::new();
    let mut indices: Vec<u32> = Vec::with_capacity(values.len());
    for value in values {
        // Values repeat in runs: compare before hashing.
        let index = match indices.last() {
            Some(&last) if entries[last as usize] == value => last,
            _ => *known.entry(value).or_insert_with(|| {
                entries.push(value);
                #[allow(clippy::cast_possible_truncation)] // at most `MAX_BLOCK_VALUES`
                let index = (entries.len() - 1) as u32;
                index
            }),
        };
        if entries.len() > most {
            return None;
        }
        indices.push(index);
    }
    Some((entries, indices))
}

/// Decode the `rows` values of a string column.
///
/// # Errors
///
/// Returns an error if the block does not hold exactly `rows` of them, or if
/// they exceed 2 GiB.
pub fn decode_strings(encoding: Encoding, bytes: &[u8], rows: usize) -> Result<Strings> {
    check_len(rows)?;
    match encoding {
        Encoding::Plain => {
            let (offsets, text) = take_strings(bytes, rows)?;
            Ok(Strings {
                offsets,
                bytes: text.to_vec(),
            })
        }
        Encoding::Dictionary => {
            let (indices, rest) = take_part(bytes)?;
            let indices: Vec<u32> = decompress(indices, rows)?;
            let (entries, rest) = take_u32(rest)?;
            if entries as usize > rows {
                return Err(corrupt("a dictionary larger than its column"));
            }
            let (entry_offsets, text) = take_strings(rest, entries as usize)?;
            let mut offsets = Vec::with_capacity(rows + 1);
            offsets.push(0);
            let mut total = 0i32;
            for &index in &indices {
                let range = entry(&entry_offsets, index)
                    .ok_or_else(|| corrupt("an index outside the dictionary"))?;
                total = i32::try_from(range.len())
                    .ok()
                    .and_then(|len| total.checked_add(len))
                    .ok_or(EncodingError::StringsTooLarge)?;
                offsets.push(total);
            }
            let mut out = Vec::new();
            // A dictionary expands: ask rather than abort if memory is short.
            out.try_reserve_exact(total.unsigned_abs() as usize)
                .map_err(|_| EncodingError::StringsTooLarge)?;
            for &index in &indices {
                if let Some(range) = entry(&entry_offsets, index) {
                    out.extend_from_slice(&text[range]);
                }
            }
            Ok(Strings {
                offsets,
                bytes: out,
            })
        }
        Encoding::Pco => Err(corrupt("a string column stored as numbers")),
    }
}

/// Where dictionary entry `index` is in the entries' text.
fn entry(offsets: &[i32], index: u32) -> Option<std::ops::Range<usize>> {
    let start = *offsets.get(index as usize)?;
    let end = *offsets.get(index as usize + 1)?;
    Some(start.unsigned_abs() as usize..end.unsigned_abs() as usize)
}

fn push_strings<'a>(
    out: &mut Vec<u8>,
    values: impl ExactSizeIterator<Item = &'a [u8]> + Clone,
) -> Result<()> {
    let lengths = values
        .clone()
        .map(|v| u32::try_from(v.len()).map_err(|_| EncodingError::StringsTooLarge))
        .collect::<Result<Vec<_>>>()?;
    push_part(out, &compress(&lengths)?)?;
    for value in values {
        out.extend_from_slice(value);
    }
    Ok(())
}

/// The offsets of `count` strings, and their bytes, which end the block.
fn take_strings(bytes: &[u8], count: usize) -> Result<(Vec<i32>, &[u8])> {
    let (lengths, text) = take_part(bytes)?;
    let lengths: Vec<u32> = decompress(lengths, count)?;
    let mut offsets = Vec::with_capacity(count + 1);
    offsets.push(0i32);
    let mut total = 0i32;
    for length in lengths {
        total = i32::try_from(length)
            .ok()
            .and_then(|length| total.checked_add(length))
            .ok_or(EncodingError::StringsTooLarge)?;
        offsets.push(total);
    }
    if total.unsigned_abs() as usize != text.len() {
        return Err(corrupt(format!(
            "{} bytes for strings of {total}",
            text.len()
        )));
    }
    Ok((offsets, text))
}
