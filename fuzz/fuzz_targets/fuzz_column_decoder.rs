#![no_main]
//! Arbitrary bytes through every column decoder. A panic is a bug.

use chronix_encoding::{Encoding, decode_decimals, decode_numbers, decode_strings};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|input: (u16, &[u8])| {
    let (rows, bytes) = (usize::from(input.0), input.1);
    for encoding in Encoding::ALL {
        let _ = decode_numbers::<f64>(encoding, bytes, rows);
        let _ = decode_numbers::<i64>(encoding, bytes, rows);
        let _ = decode_numbers::<u64>(encoding, bytes, rows);
        let _ = decode_decimals(encoding, bytes, rows);
        let _ = decode_strings(encoding, bytes, rows);
    }
});
