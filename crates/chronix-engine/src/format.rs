//! The on-disk format versions, and the one rule for checking them.
//!
//! Chronix writes four durable formats — `.csx` segments, the WAL, the catalog
//! snapshot and the `.series` sidecar — and checks all four the same way.
//!
//! # The rule
//!
//! **A format version is checked for equality, in both directions, and a
//! mismatch is its own error — never corruption.** Corruption means the bytes
//! are damaged and the answer is a restore; a version mismatch means the
//! software and the directory disagree about the layout, and the answer is to
//! match them up. There is no migration.
//!
//! # Version 1
//!
//! All four formats are version 1. Before chronix 1.0 the layout changes in
//! place, and `CHANGELOG.md` says when; from 1.0 on it is frozen, and a change
//! to the bytes takes a new version.
//!
//! An incompatible change in place takes new magic bytes. The number alone
//! cannot tell such files apart, and the bytes of the old ones move to
//! `is_older`.

/// `.csx` segment files.
pub const SEGMENT_FORMAT_VERSION: u16 = 1;

/// Write-ahead log files.
pub const WAL_FORMAT_VERSION: u16 = 1;

/// The catalog: its snapshot and its log.
pub const CATALOG_FORMAT_VERSION: u32 = 1;

/// The per-segment `.series` sidecar.
pub const SERIES_INDEX_FORMAT_VERSION: u8 = 1;

/// What to tell somebody whose directory this build cannot read.
///
/// It names the thing, both versions and what to do, because it is the first
/// message an operator sees after an upgrade.
#[must_use]
pub fn version_mismatch(what: &str, found: u64, expected: u64) -> String {
    format!(
        "{what} is format version {found}, and this build of chronix reads \
         version {expected}. {REMEDY}"
    )
}

/// [`version_mismatch`] for a file whose layout predates the header that
/// carries the version.
#[must_use]
pub fn older_layout(what: &str) -> String {
    format!(
        "{what} was written by an older chronix, in a layout this build does not read. {REMEDY}"
    )
}

/// Whether these are the magic bytes of a layout an earlier release wrote.
///
/// Chronix up to 0.13 began segments, logs and sidecars with these.
pub(crate) fn is_older(magic: &[u8]) -> bool {
    [b"CXSG", b"CXWL", b"CXSI"].iter().any(|old| magic == *old)
}

const REMEDY: &str = "There is no on-disk migration: either run the chronix that wrote it, or \
                      start a new data directory and re-ingest into it.";

/// Check a format version, returning the message to report on a mismatch.
///
/// Equality in both directions: see the module documentation for why an
/// older file is refused as firmly as a newer one.
#[must_use]
pub fn check(what: &str, found: u64, expected: u64) -> Option<String> {
    (found != expected).then(|| version_mismatch(what, found, expected))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_exact_match_passes() {
        assert!(check("a segment", 2, 2).is_none());
    }

    #[test]
    fn an_older_version_is_refused_as_firmly_as_a_newer_one() {
        // Both directions are a mismatch: there is no reader for an older one.
        assert!(check("a catalog", 1, 2).is_some());
        assert!(check("a catalog", 3, 2).is_some());
    }

    #[test]
    fn the_message_names_the_remedy_not_just_the_number() {
        let mismatch = check("the WAL", 2, 1).expect("mismatch");
        assert!(mismatch.contains("version 2"), "{mismatch}");
        assert!(mismatch.contains("version 1"), "{mismatch}");
        for m in [mismatch, older_layout("the catalog log")] {
            assert!(m.contains("re-ingest"), "{m}");
        }
    }
}
