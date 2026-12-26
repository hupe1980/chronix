//! Background merging of segments.
//!
//! - [`CompactionPicker`] chooses which segments to merge, by age and size
//! - [`CompactionTask`] is one such merge
//! - [`CompactionExecutor`] runs it: a k-way merge that deduplicates and
//!   drops deleted rows

#![warn(missing_docs)]
#![deny(unsafe_code)]

pub mod error;
pub mod executor;
pub mod picker;

pub use error::CompactionError;
pub use executor::CompactionExecutor;
pub use picker::{CompactionPicker, CompactionTask};
