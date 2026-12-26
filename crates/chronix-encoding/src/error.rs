//! Encoding error types.

use thiserror::Error;

/// Errors that can occur during encoding or decoding.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum EncodingError {
    /// A block holds no value, or more than a reader accepts.
    #[error("a block of {0} values: it must hold 1 to {max}", max = crate::MAX_BLOCK_VALUES)]
    BlockSize(usize),

    /// The bytes are not what an encoder wrote.
    #[error("corrupt encoded data: {0}")]
    Corrupt(String),

    /// No encoding has this tag.
    #[error("unknown encoding tag {0}")]
    UnknownEncoding(u8),

    /// The strings of one block exceed what 32-bit offsets address.
    #[error("the strings of one block add up to more than 2 GiB")]
    StringsTooLarge,
}

/// A specialized `Result` type for encoding operations.
pub type Result<T> = std::result::Result<T, EncodingError>;
