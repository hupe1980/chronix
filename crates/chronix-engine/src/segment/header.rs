//! Segment file header and footer.
//!
//! A `.csx` file starts with a [`SegmentHeader`] and ends with a
//! [`SegmentFooter`]. The footer locates the metadata section, and its
//! checksum covers everything that is read when a segment is opened: header,
//! metadata and the footer itself. Each block has a checksum of its own, in
//! the metadata, which is checked when the block is read.
//!
//! The format version is checked for equality. Two layouts can differ in a
//! way no tolerant reader bridges, so a file this build did not write is
//! refused rather than guessed at.

use crate::segment::error::{Result, SegmentError};
use crate::segment::to_array;

/// Segment file magic bytes: `CHXS`.
pub const MAGIC: [u8; 4] = *b"CHXS";

/// Current segment format version.
pub const VERSION: u16 = crate::format::SEGMENT_FORMAT_VERSION;

/// Size of the serialized header in bytes.
pub const HEADER_SIZE: usize = 4 + 2 + 2 + 4 + 8 + 8 + 8 + 8;
// magic + version + column_count + series_count + created_at + min_ts
// + max_ts + row_count

/// Size of the serialized footer in bytes.
pub const FOOTER_SIZE: usize = 8 + 4 + 4 + 4;
// metadata_offset + row_group_count + checksum + magic

/// Segment file header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentHeader {
    /// Format version.
    pub version: u16,
    /// Creation timestamp (nanoseconds since epoch).
    pub created_at: i64,
    /// Minimum timestamp across all rows in the segment.
    pub min_timestamp: i64,
    /// Maximum timestamp across all rows in the segment.
    pub max_timestamp: i64,
    /// Total number of rows in the segment.
    pub row_count: u64,
    /// Number of columns (including timestamp).
    pub column_count: u16,
    /// Number of unique series in the segment.
    pub series_count: u32,
}

impl SegmentHeader {
    /// Serialize the header to bytes (always [`HEADER_SIZE`] bytes).
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(HEADER_SIZE);
        buf.extend_from_slice(&MAGIC);
        buf.extend_from_slice(&self.version.to_le_bytes());
        buf.extend_from_slice(&self.column_count.to_le_bytes());
        buf.extend_from_slice(&self.series_count.to_le_bytes());
        buf.extend_from_slice(&self.created_at.to_le_bytes());
        buf.extend_from_slice(&self.min_timestamp.to_le_bytes());
        buf.extend_from_slice(&self.max_timestamp.to_le_bytes());
        buf.extend_from_slice(&self.row_count.to_le_bytes());
        buf
    }

    /// Deserialize a header from bytes.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentError::InvalidMagic`] if magic bytes don't match,
    /// or [`SegmentError::UnsupportedVersion`] if version is not supported.
    pub fn from_bytes(data: &[u8]) -> Result<Self> {
        if data.len() < HEADER_SIZE {
            return Err(SegmentError::CorruptFile {
                detail: format!(
                    "header too short: expected {HEADER_SIZE}, got {}",
                    data.len()
                ),
            });
        }

        if crate::format::is_older(&data[..4]) {
            return Err(SegmentError::UnsupportedVersion {
                version: None,
                detail: crate::format::older_layout("this `.csx` segment"),
            });
        }
        if data[..4] != MAGIC {
            return Err(SegmentError::InvalidMagic);
        }

        let version = u16::from_le_bytes([data[4], data[5]]);
        if version != VERSION {
            return Err(SegmentError::UnsupportedVersion {
                version: Some(version),
                detail: crate::format::version_mismatch(
                    "this `.csx` segment",
                    u64::from(version),
                    u64::from(VERSION),
                ),
            });
        }

        let column_count = u16::from_le_bytes([data[6], data[7]]);
        let series_count = u32::from_le_bytes(to_array!(data[8..12], "header series_count")?);
        let created_at = i64::from_le_bytes(to_array!(data[12..20], "header created_at")?);
        let min_timestamp = i64::from_le_bytes(to_array!(data[20..28], "header min_timestamp")?);
        let max_timestamp = i64::from_le_bytes(to_array!(data[28..36], "header max_timestamp")?);
        let row_count = u64::from_le_bytes(to_array!(data[36..44], "header row_count")?);

        Ok(Self {
            version,
            created_at,
            min_timestamp,
            max_timestamp,
            row_count,
            column_count,
            series_count,
        })
    }
}

/// Segment file footer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentFooter {
    /// Byte offset where column metadata section begins.
    pub metadata_offset: u64,
    /// Number of row groups in the segment.
    pub row_group_count: u32,
    /// CRC-32C of the header, the metadata section and the two fields above.
    pub checksum: u32,
}

impl SegmentFooter {
    /// The checksum of a footer with these fields, for `header` and `metadata`
    /// as they are in the file.
    #[must_use]
    pub fn checksum(
        metadata_offset: u64,
        row_group_count: u32,
        header: &[u8],
        metadata: &[u8],
    ) -> u32 {
        [
            header,
            metadata,
            &metadata_offset.to_le_bytes(),
            &row_group_count.to_le_bytes(),
        ]
        .into_iter()
        .fold(0, crc32c::crc32c_append)
    }

    /// Serialize the footer to bytes (always [`FOOTER_SIZE`] bytes).
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(FOOTER_SIZE);
        buf.extend_from_slice(&self.metadata_offset.to_le_bytes());
        buf.extend_from_slice(&self.row_group_count.to_le_bytes());
        buf.extend_from_slice(&self.checksum.to_le_bytes());
        buf.extend_from_slice(&MAGIC);
        buf
    }

    /// Deserialize a footer from bytes.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentError::InvalidMagic`] if trailing magic bytes don't
    /// match, or [`SegmentError::CorruptFile`] if the data is too short.
    pub fn from_bytes(data: &[u8]) -> Result<Self> {
        if data.len() < FOOTER_SIZE {
            return Err(SegmentError::CorruptFile {
                detail: format!(
                    "footer too short: expected {FOOTER_SIZE}, got {}",
                    data.len()
                ),
            });
        }

        let metadata_offset = u64::from_le_bytes(to_array!(data[..8], "footer metadata_offset")?);
        let row_group_count = u32::from_le_bytes(to_array!(data[8..12], "footer row_group_count")?);
        let checksum = u32::from_le_bytes(to_array!(data[12..16], "footer checksum")?);
        if data[16..20] != MAGIC {
            return Err(SegmentError::InvalidMagic);
        }

        Ok(Self {
            metadata_offset,
            row_group_count,
            checksum,
        })
    }
}

/// What a segment file's header and footer say, read without mapping it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentFileMeta {
    /// The header at the start of the file.
    pub header: SegmentHeader,
    /// The footer at the end of the file.
    pub footer: SegmentFooter,
    /// The file's size on disk.
    pub byte_size: u64,
}

/// Read a segment's header and footer with two positioned reads.
///
/// Neither the file nor its metadata section is mapped or decoded, so this
/// costs the same for a 1 KiB segment as for a 1 GiB one, and it is what an
/// offline inspection of a data directory reads per segment.
///
/// # Errors
///
/// [`SegmentError::UnsupportedVersion`] (carrying the version found) for a
/// file of another format version, [`SegmentError::InvalidMagic`] or
/// [`SegmentError::CorruptFile`] for a file that is not a whole segment, and
/// [`SegmentError::Io`] if it cannot be read.
pub fn read_meta(path: &std::path::Path) -> Result<SegmentFileMeta> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path)?;
    let byte_size = file.metadata()?.len();
    if byte_size < (HEADER_SIZE + FOOTER_SIZE) as u64 {
        return Err(SegmentError::CorruptFile {
            detail: format!(
                "{byte_size} bytes is shorter than a header and a footer ({} bytes)",
                HEADER_SIZE + FOOTER_SIZE
            ),
        });
    }
    let mut head = [0u8; HEADER_SIZE];
    file.read_exact(&mut head)?;
    let header = SegmentHeader::from_bytes(&head)?;
    let mut tail = [0u8; FOOTER_SIZE];
    file.seek(SeekFrom::End(-(FOOTER_SIZE as i64)))?;
    file.read_exact(&mut tail)?;
    let footer = SegmentFooter::from_bytes(&tail)?;
    Ok(SegmentFileMeta {
        header,
        footer,
        byte_size,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_meta_reads_header_and_footer_only() {
        let header = SegmentHeader {
            version: VERSION,
            created_at: 7,
            min_timestamp: 100,
            max_timestamp: 200,
            row_count: 3,
            column_count: 2,
            series_count: 1,
        };
        let footer = SegmentFooter {
            metadata_offset: HEADER_SIZE as u64 + 16,
            row_group_count: 4,
            checksum: 0,
        };
        let mut bytes = header.to_bytes();
        bytes.extend_from_slice(&[0xAB; 16]); // a body nothing decodes
        bytes.extend_from_slice(&footer.to_bytes());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.csx");
        std::fs::write(&path, &bytes).unwrap();

        let meta = read_meta(&path).unwrap();
        assert_eq!(meta.header, header);
        assert_eq!(meta.footer, footer);
        assert_eq!(meta.byte_size, bytes.len() as u64);

        // Another version is reported with the version it carries.
        bytes[4..6].copy_from_slice(&(VERSION + 1).to_le_bytes());
        std::fs::write(&path, &bytes).unwrap();
        match read_meta(&path) {
            Err(SegmentError::UnsupportedVersion { version, .. }) => {
                assert_eq!(version, Some(VERSION + 1));
            }
            other => panic!("expected UnsupportedVersion, got {other:?}"),
        }

        std::fs::write(&path, b"CHXS").unwrap();
        assert!(matches!(
            read_meta(&path),
            Err(SegmentError::CorruptFile { .. })
        ));
    }

    #[test]
    fn header_roundtrip() {
        let header = SegmentHeader {
            version: VERSION,
            created_at: 1_700_000_000_000_000_000,
            min_timestamp: 1_000_000,
            max_timestamp: 2_000_000,
            row_count: 10_000,
            column_count: 5,
            series_count: 42,
        };
        let bytes = header.to_bytes();
        assert_eq!(bytes.len(), HEADER_SIZE);
        let recovered = SegmentHeader::from_bytes(&bytes).unwrap();
        assert_eq!(header, recovered);
    }

    #[test]
    fn header_invalid_magic() {
        let mut bytes = SegmentHeader {
            version: VERSION,
            created_at: 0,
            min_timestamp: 0,
            max_timestamp: 0,
            row_count: 0,
            column_count: 0,
            series_count: 0,
        }
        .to_bytes();
        bytes[0] = b'X';
        assert!(matches!(
            SegmentHeader::from_bytes(&bytes),
            Err(SegmentError::InvalidMagic)
        ));
    }

    #[test]
    fn footer_roundtrip() {
        let footer = SegmentFooter {
            metadata_offset: 1024,
            row_group_count: 3,
            checksum: 0xDEAD_BEEF,
        };
        let bytes = footer.to_bytes();
        assert_eq!(bytes.len(), FOOTER_SIZE);
        let recovered = SegmentFooter::from_bytes(&bytes).unwrap();
        assert_eq!(footer, recovered);
    }

    #[test]
    fn footer_invalid_magic() {
        let mut bytes = SegmentFooter {
            metadata_offset: 0,
            row_group_count: 0,
            checksum: 0,
        }
        .to_bytes();
        let len = bytes.len();
        bytes[len - 1] = b'X';
        assert!(matches!(
            SegmentFooter::from_bytes(&bytes),
            Err(SegmentError::InvalidMagic)
        ));
    }

    #[test]
    fn header_too_short() {
        assert!(SegmentHeader::from_bytes(&[0; 10]).is_err());
    }

    #[test]
    fn footer_too_short() {
        assert!(SegmentFooter::from_bytes(&[0; 5]).is_err());
    }

    /// The version check is equality, so it refuses in **both** directions.
    ///
    /// 0 is also what a zeroed header reads as.
    #[test]
    fn header_version_is_refused_in_both_directions() {
        let header = SegmentHeader {
            version: VERSION,
            created_at: 0,
            min_timestamp: 0,
            max_timestamp: 0,
            row_count: 0,
            column_count: 0,
            series_count: 0,
        };
        for wrong in [VERSION - 1, VERSION + 1, 999] {
            let mut bytes = header.to_bytes();
            bytes[4..6].copy_from_slice(&wrong.to_le_bytes());
            assert!(
                matches!(
                    SegmentHeader::from_bytes(&bytes),
                    Err(SegmentError::UnsupportedVersion { .. })
                ),
                "version {wrong} must be refused, not read as {VERSION}"
            );
        }
    }
}
