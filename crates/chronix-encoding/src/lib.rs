//! # chronix-encoding
//!
//! Column-oriented encoding and compression for the Chronix time-series database.
//!
//! Type-specific, lossless encoders for time-series columns. Pcodec (pco) is
//! the default for timestamps and floats; the others compete per block.
//!
//! | Column type | Encoder | Typical ratio |
//! |-------------|---------|---------------|
//! | Timestamps | [`PcoEncoder`] — mode recovery + delta + binned ANS | 2.7–1092× |
//! | Timestamps | [`DeltaOfDeltaEncoder`] — delta-of-delta + bit-packing | 0.9–63× |
//! | Floats | [`PcoEncoder`] — mode recovery + delta + binned ANS | 5–29× |
//! | Floats | [`AlpEncoder`] — decimal reconstruction + FOR bit-packing | 4–20× |
//! | Floats | [`ChimpEncoder`] / [`GorillaEncoder`] — XOR-based | 1.3–4× |
//! | Integers | [`IntegerEncoder`] — delta + ZigZag + bit-packing | 4–16× |
//! | Integers | [`ForEncoder`] — Frame-of-Reference (narrow range) | 4–32× |
//! | Decimals | [`DecimalEncoder`] — `i128` mantissa over the integer stack | 4–1000× |
//! | Strings | [`DictionaryEncoder`] — string table + index | 4–64× |
//! | Booleans | [`BitmapEncoder`] — 1 bit per value | 8× |
//! | Any | [`PlainEncoder`] — uncompressed fallback | 1× |
//!
//! ## Unified API
//!
//! [`ColumnEncoder`] / [`ColumnDecoder`] auto-select the best encoding per
//! column type and transparently fall back to plain when a specialized
//! encoder cannot achieve sufficient compression.
//!
//! ## Adaptive Selection
//!
//! [`AdaptiveSelector`] samples values at write time and classifies the data
//! distribution (`Constant`, `SlowlyVarying`, `Periodic`, `Random`) to pick
//! the optimal encoder. The choice is stored in column metadata for the decoder.
//!
//! ## Design Principles
//!
//! 1. **Lossless** — every encoder guarantees bitwise-exact roundtrip.
//! 2. **Zero-copy** — decoders operate on byte slices where possible.
//! 3. **Auto-selection** — the unified API picks the best encoder per column.
//! 4. **Fallback** — plain encoding is used when compression is not beneficial.

#![warn(missing_docs)]
#![forbid(unsafe_code)]
#![allow(clippy::module_name_repetitions)]
#![allow(clippy::cast_possible_truncation)]
#![allow(clippy::cast_sign_loss)]
#![allow(clippy::cast_lossless)]
#![allow(clippy::cast_possible_wrap)]

pub mod adaptive;
pub mod alp;
pub mod bitmap;
pub mod chimp;
pub(crate) mod coding;
pub mod decimal;
pub mod delta;
pub mod dictionary;
pub mod error;
pub mod for_encoding;
pub mod gorilla;
pub mod integer;
pub mod patas;
pub mod pco;
pub mod plain;
pub mod rle;
pub(crate) mod simd;
pub mod unified;

pub use adaptive::{AdaptiveSelector, FloatPattern, IntegerPattern, StringPattern};
pub use alp::{AlpDecoder, AlpEncoder};
pub use bitmap::{BitmapDecoder, BitmapEncoder};
pub use chimp::{Chimp128Decoder, Chimp128Encoder, ChimpDecoder, ChimpEncoder};
pub use decimal::{DecimalDecoder, DecimalEncoder};
pub use delta::{DeltaOfDeltaDecoder, DeltaOfDeltaEncoder};
pub use dictionary::{DictionaryDecoder, DictionaryEncoder};
pub use error::EncodingError;
pub use for_encoding::{ForDecoder, ForEncoder};
pub use gorilla::{GorillaDecoder, GorillaEncodeScratch, GorillaEncoder};
pub use integer::{IntegerDecoder, IntegerEncoder, VarintDecoder, VarintEncoder};
pub use patas::{PatasDecoder, PatasEncoder};
pub use pco::{PcoDecoder, PcoEncoder};
pub use plain::{PlainDecoder, PlainEncoder};
pub use rle::{RleDecoder, RleEncoder};
pub use unified::{
    ColumnDecoder, ColumnEncoder, DecodedColumn, EncodedBlock, EncodingType, TimestampEncoding,
};
