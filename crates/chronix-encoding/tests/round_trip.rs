#![allow(clippy::unwrap_used)] // test code may unwrap
//! What an encoder writes, its decoder reads back bit for bit.

use chronix_encoding::{
    Block, Encoding, EncodingError, MAX_BLOCK_VALUES, decode_decimals, decode_numbers,
    decode_strings, encode_decimals, encode_numbers, encode_strings,
};
use proptest::prelude::*;

fn strings(values: &[Vec<u8>]) -> Block {
    encode_strings(values.iter().map(Vec::as_slice)).unwrap()
}

fn read_strings(block: &Block, rows: usize) -> Vec<Vec<u8>> {
    let decoded = decode_strings(block.encoding, &block.bytes, rows).unwrap();
    decoded
        .offsets
        .windows(2)
        .map(|w| decoded.bytes[w[0] as usize..w[1] as usize].to_vec())
        .collect()
}

proptest! {
    #[test]
    fn floats(bits in prop::collection::vec(any::<u64>(), 1..300)) {
        // From bits, so that every NaN and both zeros take part.
        let values: Vec<f64> = bits.iter().map(|&b| f64::from_bits(b)).collect();
        let block = encode_numbers(&values).unwrap();
        let read: Vec<f64> = decode_numbers(block.encoding, &block.bytes, values.len()).unwrap();
        prop_assert_eq!(read.iter().map(|v| v.to_bits()).collect::<Vec<_>>(), bits);
    }

    #[test]
    fn integers(values in prop::collection::vec(any::<i64>(), 1..300), step in 0i64..5_000) {
        let unsigned: Vec<u64> = values.iter().map(|&v| v.cast_unsigned()).collect();
        let regular: Vec<i64> = (0..values.len() as i64).map(|i| 1_700_000_000 + i * step).collect();
        for values in [&values, &regular] {
            let block = encode_numbers(values).unwrap();
            prop_assert_eq!(&decode_numbers::<i64>(block.encoding, &block.bytes, values.len()).unwrap(), values);
        }
        let block = encode_numbers(&unsigned).unwrap();
        prop_assert_eq!(decode_numbers::<u64>(block.encoding, &block.bytes, unsigned.len()).unwrap(), unsigned);
    }

    #[test]
    fn decimals(wide in prop::collection::vec(any::<i128>(), 1..200), narrow in prop::collection::vec(any::<i64>(), 1..200)) {
        for values in [wide, narrow.into_iter().map(i128::from).collect()] {
            let block = encode_decimals(&values).unwrap();
            prop_assert_eq!(decode_decimals(block.encoding, &block.bytes, values.len()).unwrap(), values);
        }
    }

    #[test]
    fn text_and_bytes(
        distinct in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..40), 1..20),
        picks in prop::collection::vec(any::<prop::sample::Index>(), 1..200),
    ) {
        let repeated: Vec<Vec<u8>> = picks.iter().map(|p| p.get(&distinct).clone()).collect();
        for values in [distinct, repeated] {
            prop_assert_eq!(read_strings(&strings(&values), values.len()), values);
        }
    }
}

#[test]
fn a_repeating_column_takes_a_dictionary_and_a_unique_one_does_not() {
    let hosts: Vec<Vec<u8>> = (0..10_000)
        .map(|i| format!("host-{}", i % 5).into())
        .collect();
    let block = strings(&hosts);
    assert_eq!(block.encoding, Encoding::Dictionary);
    assert!(block.bytes.len() < 10_000 / 3, "{}", block.bytes.len());
    assert_eq!(read_strings(&block, hosts.len()), hosts);

    let ids: Vec<Vec<u8>> = (0..1_000).map(|i| format!("id-{i}").into()).collect();
    assert_eq!(strings(&ids).encoding, Encoding::Plain);
}

/// Ingest accepts strings of up to 64 KiB, and a row group may hold more of
/// them than the 32 MiB a decoder once stopped at.
#[test]
fn a_block_of_long_strings_reads_back() {
    let long = vec![b'x'; 65_535];
    let values: Vec<&[u8]> = vec![&long; 1_000];
    let block = encode_strings(values.iter().copied()).unwrap();
    let read = decode_strings(block.encoding, &block.bytes, 1_000).unwrap();
    assert_eq!(read.bytes.len(), 65_535_000);
}

#[test]
fn a_block_holds_at_least_one_value_and_at_most_the_limit() {
    let too_many = MAX_BLOCK_VALUES + 1;
    assert_eq!(
        encode_numbers(&vec![0i64; too_many]).map(drop),
        Err(EncodingError::BlockSize(too_many))
    );
    let empty = Err(EncodingError::BlockSize(0));
    assert_eq!(encode_numbers::<f64>(&[]).map(drop), empty);
    assert_eq!(encode_decimals(&[]).map(drop), empty);
    assert_eq!(encode_strings([].into_iter()).map(drop), empty);
    for (encoding, rows) in Encoding::ALL
        .into_iter()
        .flat_map(|e| [(e, 0), (e, too_many)])
    {
        assert!(decode_numbers::<f64>(encoding, &[], rows).is_err());
        assert!(decode_strings(encoding, &[], rows).is_err());
    }
}

/// The sizes the documentation promises, in bytes per value for a full row
/// group.
#[test]
fn real_shapes_stay_small() {
    const ROWS: usize = 65_536;
    // Reproducible noise: SplitMix64.
    let noise = |i: usize, range: i64| {
        let mut z = (i as u64)
            .wrapping_add(1)
            .wrapping_mul(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)).cast_signed().rem_euclid(range)
    };
    let time = |jitter: i64| -> Vec<i64> {
        (0..ROWS)
            .map(|i| {
                1_700_000_000_000_000_000 + i as i64 * 1_000_000_000 + noise(i, jitter) * 1_000_000
            })
            .collect()
    };
    let bytes = |block: Block| block.bytes.len() as f64 / ROWS as f64;
    let cases = [
        (
            "regular time",
            bytes(encode_numbers(&time(1)).unwrap()),
            0.01,
        ),
        (
            "time with 10 ms jitter",
            bytes(encode_numbers(&time(10)).unwrap()),
            0.55,
        ),
        (
            "volts to a tenth",
            bytes(
                encode_numbers(
                    &(0..ROWS)
                        .map(|i| (2_270 + noise(i, 60)) as f64 / 10.0)
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            ),
            0.80,
        ),
        (
            "a decimal register",
            bytes(
                encode_decimals(
                    &(0..ROWS)
                        .map(|i| i128::from(i as i64 * 2_500 + noise(i, 100)))
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            ),
            1.05,
        ),
        (
            "a flag as text",
            bytes(
                encode_strings((0..ROWS).map(|i| {
                    if i % 100 == 0 {
                        &b"open"[..]
                    } else {
                        b"closed"
                    }
                }))
                .unwrap(),
            ),
            0.02,
        ),
    ];
    for (name, bytes, at_most) in cases {
        println!("{name}: {bytes:.3} bytes per value");
        assert!(bytes <= at_most, "{name}: {bytes:.3} > {at_most}");
    }
}
