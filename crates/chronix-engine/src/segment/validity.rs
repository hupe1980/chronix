//! Validity bitmaps: which rows of a block have a value.
//!
//! The bitmap is Arrow's own: one bit for each row, least significant first,
//! set where there is a value. A block without nulls — the common case —
//! stores none.

use arrow::buffer::{BooleanBuffer, NullBuffer};

/// Number of bytes needed to hold `len` validity bits.
#[must_use]
pub const fn bitmap_len(len: usize) -> usize {
    len.div_ceil(8)
}

/// The bitmap to store for a column block, or `None` when it has no nulls —
/// the common case — so that a dense block stores none.
#[must_use]
pub fn stored_bitmap(nulls: Option<&NullBuffer>) -> Option<Vec<u8>> {
    let nulls = nulls.filter(|n| n.null_count() > 0)?;
    Some(packed_bits(nulls.inner()))
}

/// Bits packed as Arrow does, starting at a byte and zero after the last.
#[must_use]
pub fn packed_bits(bits: &BooleanBuffer) -> Vec<u8> {
    let mut bytes = bits.sliced().as_slice()[..bitmap_len(bits.len())].to_vec();
    if let (Some(last), rest @ 1..) = (bytes.last_mut(), bits.len() % 8) {
        *last &= (1 << rest) - 1;
    }
    bytes
}

/// Rebuild an Arrow [`NullBuffer`] from a stored bitmap.
///
/// `bytes` must hold at least [`bitmap_len(len)`](bitmap_len) bytes; extra
/// trailing bytes are ignored. Returns `None` if the bitmap marks every row
/// valid, which lets the caller skip attaching a null buffer entirely.
#[must_use]
pub fn null_buffer_from_bytes(bytes: &[u8], len: usize) -> Option<NullBuffer> {
    if len == 0 || bytes.len() < bitmap_len(len) {
        return None;
    }
    let buffer = BooleanBuffer::new(bytes[..bitmap_len(len)].to_vec().into(), 0, len);
    let nulls = NullBuffer::new(buffer);
    if nulls.null_count() == 0 {
        None
    } else {
        Some(nulls)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dense_block_stores_no_bitmap() {
        assert!(stored_bitmap(None).is_none());
        assert!(stored_bitmap(Some(&NullBuffer::new_valid(100))).is_none());
    }

    /// A row group is a slice, so its bitmap may start in the middle of a byte.
    #[test]
    fn a_sliced_pattern_round_trips() {
        let pattern: Vec<bool> = (0..137).map(|i| i % 3 != 0).collect();
        let all = NullBuffer::from(pattern.clone());
        for (offset, len) in [(0, 137), (8, 129), (5, 64), (131, 6), (1, 136)] {
            let bytes = stored_bitmap(Some(&all.slice(offset, len))).unwrap();
            assert_eq!(bytes.len(), bitmap_len(len));
            let nulls = null_buffer_from_bytes(&bytes, len).unwrap();
            assert!(
                nulls
                    .iter()
                    .eq(pattern[offset..offset + len].iter().copied())
            );
            if !len.is_multiple_of(8) {
                assert_eq!(bytes[len / 8] >> (len % 8), 0, "bits past the last row");
            }
        }
    }

    #[test]
    fn a_short_bitmap_is_refused() {
        assert!(null_buffer_from_bytes(&[0xFF], 100).is_none());
        assert!(null_buffer_from_bytes(&[], 0).is_none());
        assert!(null_buffer_from_bytes(&[0xFF], 8).is_none());
    }
}
