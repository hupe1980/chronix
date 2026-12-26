//! The last-value cache: the most recent point of each series, in memory.

#![warn(missing_docs)]
#![deny(unsafe_code)]

pub mod lvc;

pub use lvc::LastValueCache;
