#![allow(clippy::unwrap_used)] // test code may unwrap
//! Bytes that no encoder wrote end in an error: no panic, and no allocation
//! that the bytes chose the size of. A flipped bit on a gateway's flash is
//! enough to get here.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use chronix_encoding::{
    Block, Encoding, decode_decimals, decode_numbers, decode_strings, encode_decimals,
    encode_numbers, encode_strings,
};
use proptest::prelude::*;

thread_local! {
    static LARGEST: Cell<usize> = const { Cell::new(0) };
}

struct Watching;

// SAFETY: every call is forwarded to `System` unchanged; only sizes are noted.
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Watching {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = LARGEST.try_with(|m| m.set(m.get().max(layout.size())));
        // SAFETY: the caller upholds the contract for `layout`.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` came from `System.alloc` with this `layout`.
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let _ = LARGEST.try_with(|m| m.set(m.get().max(new_size)));
        // SAFETY: `ptr` came from `System` with this `layout`.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOC: Watching = Watching;

/// Give `bytes` to every decoder; the largest allocation any of them made, and
/// which one it was.
fn decode_all(bytes: &[u8], rows: usize) -> (usize, String) {
    let mut worst = (0, String::new());
    for encoding in Encoding::ALL {
        let decoders: [(&str, &dyn Fn()); 5] = [
            ("f64", &|| {
                drop(decode_numbers::<f64>(encoding, bytes, rows))
            }),
            ("i64", &|| {
                drop(decode_numbers::<i64>(encoding, bytes, rows))
            }),
            ("u64", &|| {
                drop(decode_numbers::<u64>(encoding, bytes, rows))
            }),
            ("decimal", &|| drop(decode_decimals(encoding, bytes, rows))),
            ("text", &|| drop(decode_strings(encoding, bytes, rows))),
        ];
        for (name, decode) in decoders {
            LARGEST.with(|m| m.set(0));
            decode();
            let largest = LARGEST.with(Cell::get);
            if largest > worst.0 {
                worst = (largest, format!("{name}, {encoding:?}"));
            }
        }
    }
    worst
}

fn valid_blocks() -> Vec<Block> {
    let floats: Vec<f64> = (0..1_000).map(|i| f64::from(i % 400) / 100.0).collect();
    let wide: Vec<i128> = (0..1_000).map(|i| i << 70).collect();
    vec![
        encode_numbers(&floats).unwrap(),
        encode_decimals(&wide).unwrap(),
        encode_strings((0..1_000).map(|i| if i % 3 == 0 { &b"on"[..] } else { b"off" })).unwrap(),
        encode_strings((0u32..1_000).map(|i| &b"abcdefghijklmnopqrstuvwxyz"[..i as usize % 26]))
            .unwrap(),
    ]
}

/// Pcodec's working memory for a thousand values is well under this.
const TOLERANCE: usize = 4 << 20;

#[test]
fn a_damaged_block_cannot_choose_an_allocation() {
    for block in valid_blocks() {
        for i in 0..block.bytes.len().min(300) {
            for patch in [0x00, 0x7F, 0x80, 0xFF] {
                let mut bytes = block.bytes.clone();
                bytes[i] = patch;
                let (largest, decoder) = decode_all(&bytes, 1_000);
                assert!(
                    largest < TOLERANCE,
                    "byte {i} = {patch:#04x}: {largest} bytes in {decoder}"
                );
            }
        }
        for cut in 0..block.bytes.len() {
            assert!(decode_all(&block.bytes[..cut], 1_000).0 < TOLERANCE);
        }
    }
}

#[test]
fn a_wrong_row_count_is_an_error() {
    let values: Vec<i64> = (0..100).collect();
    let block = encode_numbers(&values).unwrap();
    let text = encode_strings((0..100).map(|_| &b"x"[..])).unwrap();
    for rows in [1, 99, 101] {
        assert!(decode_numbers::<i64>(block.encoding, &block.bytes, rows).is_err());
        assert!(decode_strings(text.encoding, &text.bytes, rows).is_err());
    }
}

proptest! {
    #[test]
    fn arbitrary_bytes_do_not_panic(bytes in prop::collection::vec(any::<u8>(), 0..512), rows in 0usize..600) {
        decode_all(&bytes, rows);
    }
}
