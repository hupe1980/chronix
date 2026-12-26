//! Writing a segment and reading it back.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{Decimal128Type, Float64Type, Int64Type, UInt64Type};
use chronix_core::{CompressionCodec, Decimal, FieldValue, Point, SeriesKey};
use proptest::prelude::*;

use super::*;
use crate::segment::header::{FOOTER_SIZE, HEADER_SIZE};

/// A row as a map: the time, then every tag and field that has a value.
type Row = (i64, BTreeMap<String, String>);

fn point(tags: &[(&str, &str)], fields: &[(&str, FieldValue)], time: i64) -> Point {
    let own = |(name, value): &(&str, &str)| ((*name).to_string(), (*value).to_string());
    let key = SeriesKey::new("m", tags.iter().map(own).collect()).unwrap();
    let fields = fields
        .iter()
        .map(|(name, value)| ((*name).to_string(), value.clone()))
        .collect();
    Point::new(key, fields, time).unwrap()
}

fn text(value: &FieldValue) -> String {
    match value {
        FieldValue::F64(v) => format!("{:x}", v.to_bits()),
        FieldValue::I64(v) => v.to_string(),
        FieldValue::U64(v) => v.to_string(),
        FieldValue::Bool(v) => v.to_string(),
        FieldValue::String(v) => v.clone(),
        FieldValue::Decimal(v) => v.mantissa().to_string(),
        FieldValue::Histogram(_) => unreachable!("not used here"),
    }
}

fn has(point: &Point, field: &str) -> bool {
    point.fields().iter().any(|(name, _)| **name == *field)
}

fn expected(point: &Point) -> Row {
    let tags = point.series_key().tags().iter();
    let tags = tags.map(|(k, v)| (k.to_string(), v.to_string()));
    let fields = point.fields().iter().map(|(k, v)| (k.to_string(), text(v)));
    (point.timestamp(), tags.chain(fields).collect())
}

fn rows(batch: &RecordBatch) -> Vec<Row> {
    use arrow::datatypes::DataType;
    let schema = batch.schema();
    let times = batch["_time"].as_primitive::<Int64Type>();
    (0..batch.num_rows())
        .map(|row| {
            let values = schema.fields().iter().zip(batch.columns());
            let values = values
                .filter(|(field, column)| field.name() != "_time" && column.is_valid(row))
                .map(|(field, column)| {
                    let value = match field.data_type() {
                        DataType::Float64 => {
                            let value = column.as_primitive::<Float64Type>().value(row);
                            text(&FieldValue::F64(value))
                        }
                        DataType::Int64 => {
                            column.as_primitive::<Int64Type>().value(row).to_string()
                        }
                        DataType::UInt64 => {
                            column.as_primitive::<UInt64Type>().value(row).to_string()
                        }
                        DataType::Boolean => column.as_boolean().value(row).to_string(),
                        DataType::Decimal128(..) => column
                            .as_primitive::<Decimal128Type>()
                            .value(row)
                            .to_string(),
                        _ => column.as_string::<i32>().value(row).to_string(),
                    };
                    (field.name().clone(), value)
                });
            (times.value(row), values.collect())
        })
        .collect()
}

const HOSTS: [&str; 4] = ["a", "b", "c", ""];

/// Points over a few series, some without a `host`, with every field optional.
fn points() -> impl Strategy<Value = Vec<Point>> {
    let one = (
        0..HOSTS.len(),
        0..3usize,
        0..200i64,
        any::<[bool; 5]>(),
        any::<i64>(),
        "[a-c]{0,3}",
    );
    prop::collection::vec(one, 1..150).prop_map(|all| {
        let mut points = BTreeMap::new();
        for (host, unit, time, has, n, s) in all {
            let unit = unit.to_string();
            let mut tags = vec![("unit", unit.as_str())];
            if !HOSTS[host].is_empty() {
                tags.push(("host", HOSTS[host]));
            }
            let candidates = [
                ("f", FieldValue::F64(n as f64 / 100.0)),
                ("i", FieldValue::I64(n)),
                ("u", FieldValue::U64(n.unsigned_abs())),
                ("b", FieldValue::Bool(n % 2 == 0)),
                ("d", FieldValue::Decimal(Decimal::new(n.into(), 2).unwrap())),
            ];
            let mut fields = vec![("s", FieldValue::from(s.as_str()))];
            fields.extend(
                candidates
                    .into_iter()
                    .zip(has)
                    .filter(|(_, h)| *h)
                    .map(|(f, _)| f),
            );
            let point = point(&tags, &fields, time);
            let key = (point.series_key().canonical_form().to_string(), time);
            points.insert(key, point);
        }
        points.into_values().collect()
    })
}

fn write(dir: &Path, row_group_size: usize, points: &[Point]) -> SegmentReader {
    let path = dir.join("s.csx");
    let config = SegmentWriterConfig {
        row_group_size,
        ..Default::default()
    };
    write_points(&path, config, points);
    SegmentReader::open(&path).unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Whatever is asked for, a read returns what a filter over the points
    /// does, in series and time order, however the rows fall into row groups.
    #[test]
    fn a_read_returns_what_a_filter_does(
        points in points(),
        size in 1usize..60,
        host in prop::option::of(0..HOSTS.len()),
        unit in prop::option::of(0..4usize),
        range in prop::option::of((-10..210i64, 0..100i64)),
        need_f in any::<bool>(),
    ) {
        let dir = tempfile::tempdir().unwrap();
        let reader = write(dir.path(), size, &points);
        reader.verify().unwrap();
        let unit = unit.map(|u| u.to_string());
        let mut tags = Vec::new();
        tags.extend(host.map(|h| ("host", HOSTS[h])));
        tags.extend(unit.as_deref().map(|u| ("unit", u)));
        let time_range = range.map(|(start, len)| (start, start + len));
        let has_f = points.iter().any(|p| has(p, "f"));
        let presence: &[&str] = if need_f && has_f { &["f"] } else { &[] };
        let read = reader
            .read(&SegmentRead { tags: &tags, time_range, presence, sole_source: true, ..Default::default() })
            .unwrap();
        let wanted: Vec<Row> = points
            .iter()
            .filter(|p| {
                tags.iter().all(|(name, value)| p.series_key().tag(name) == Some(*value))
                    && time_range.is_none_or(|(a, b)| (a..=b).contains(&p.timestamp()))
                    && presence.iter().all(|name| has(p, name))
            })
            .map(expected)
            .collect();
        prop_assert_eq!(rows(&read), wanted);
    }

    #[test]
    fn the_series_and_their_runs_cover_every_row(points in points(), size in 1usize..60) {
        let dir = tempfile::tempdir().unwrap();
        let reader = write(dir.path(), size, &points);
        let keys = reader.series_keys("m").unwrap();
        let mut found = Vec::new();
        for group in 0..reader.row_groups().len() {
            let batch = reader.read_row_group(group).unwrap();
            let times = batch["_time"].as_primitive::<Int64Type>();
            for run in reader.series_runs(group, &keys).unwrap() {
                found.extend(run.rows.map(|row| (run.key.clone(), times.value(row))));
            }
        }
        let wanted: Vec<_> = points.iter().map(|p| (p.series_key().clone(), p.timestamp())).collect();
        prop_assert_eq!(found, wanted);
        let distinct: BTreeSet<_> = points.iter().map(|p| p.series_key().canonical_form()).collect();
        prop_assert_eq!(keys.len(), distinct.len());
    }
}

fn sample(rows: i64) -> Vec<Point> {
    (0..rows)
        .map(|i| {
            let host = if i < rows / 2 { "a" } else { "b" };
            let mut fields = vec![("n", FieldValue::I64(i)), ("t", FieldValue::from("ok"))];
            if i % 2 == 0 {
                fields.push(("v", FieldValue::F64(i as f64)));
            }
            point(&[("host", host)], &fields, i)
        })
        .collect()
}

#[test]
fn only_the_columns_asked_for_come_back_and_always_the_time() {
    let dir = tempfile::tempdir().unwrap();
    let reader = write(dir.path(), 7, &sample(20));
    let names = |columns: &[&str]| -> Vec<String> {
        let batch = reader
            .read(&SegmentRead {
                columns,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(batch.num_rows(), 20);
        batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    };
    assert_eq!(names(&["v"]), ["_time", "v"]);
    assert_eq!(names(&["v", "host", "_time"]), ["v", "host", "_time"]);
    assert_eq!(names(&[]), ["_time", "host", "n", "t", "v"]);
    let unknown = SegmentRead {
        columns: &["w"],
        ..Default::default()
    };
    assert!(matches!(
        reader.read(&unknown),
        Err(SegmentError::ColumnNotFound { .. })
    ));
    // A tag filter on what is no tag here matches no series.
    for name in ["w", "t"] {
        let none = SegmentRead {
            tags: &[(name, "ok")],
            ..Default::default()
        };
        assert_eq!(reader.read(&none).unwrap().num_rows(), 0);
    }
    assert!(matches!(
        reader.read_row_group(3),
        Err(SegmentError::RowGroupOutOfRange { index: 3, max: 2 })
    ));
}

/// A field range rules out row groups only where no newer version of a row can
/// be elsewhere.
#[test]
fn field_ranges_skip_row_groups_of_a_sole_source_only() {
    let dir = tempfile::tempdir().unwrap();
    let reader = write(dir.path(), 5, &sample(20));
    let above = [FieldPredicate {
        column: "n".into(),
        op: StatsOp::Gt,
        value: 12.0,
    }];
    let count = |sole_source| {
        let read = SegmentRead {
            field_predicates: &above,
            sole_source,
            ..Default::default()
        };
        reader.read(&read).unwrap().num_rows()
    };
    assert_eq!((count(true), count(false)), (10, 20));
}

/// Every byte of the file is covered by a checksum: those that say what is
/// where when it is opened, those of a block when that is read.
#[test]
fn any_flipped_bit_is_noticed() {
    let dir = tempfile::tempdir().unwrap();
    let reader = write(dir.path(), 7, &sample(20));
    let path = reader.path().to_path_buf();
    let sound = std::fs::read(&path).unwrap();
    let metadata = sound.len() - FOOTER_SIZE;
    let blocks =
        HEADER_SIZE..u64::from_le_bytes(sound[metadata..metadata + 8].try_into().unwrap()) as usize;
    assert!(!blocks.is_empty());
    drop(reader);
    for i in 0..sound.len() {
        let mut bytes = sound.clone();
        bytes[i] ^= 1 << (i % 8);
        std::fs::write(&path, &bytes).unwrap();
        let opened = SegmentReader::open(&path);
        if blocks.contains(&i) {
            let reader = opened.expect("a damaged block does not keep the segment from opening");
            assert!(reader.verify().is_err(), "byte {i}");
            assert!(reader.read_all().is_err(), "byte {i}");
        } else {
            assert!(opened.is_err(), "byte {i}");
        }
    }
    for len in 0..sound.len() {
        std::fs::write(&path, &sound[..len]).unwrap();
        assert!(SegmentReader::open(&path).is_err(), "cut to {len}");
    }
}

/// A query for one column does not pay for the others, nor fail with them.
#[test]
fn a_damaged_column_leaves_the_others_readable() {
    let dir = tempfile::tempdir().unwrap();
    let reader = write(dir.path(), 100, &sample(20));
    let index = reader
        .column_metadata()
        .iter()
        .position(|c| c.name == "n")
        .unwrap();
    let offset = reader.row_groups()[0].column(index).unwrap().block.offset as usize;
    let path = reader.path().to_path_buf();
    drop(reader);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[offset] ^= 1;
    std::fs::write(&path, bytes).unwrap();
    let reader = SegmentReader::open(&path).unwrap();
    let read = |columns| {
        reader.read(&SegmentRead {
            columns,
            ..Default::default()
        })
    };
    assert_eq!(read(&["v"]).unwrap().num_rows(), 20);
    assert!(read(&["n"]).is_err());
}

#[test]
fn text_is_compressed_with_the_codec_asked_for_and_numbers_never_are() {
    let dir = tempfile::tempdir().unwrap();
    let long = "the pump stopped and was started again; ".repeat(4);
    let points: Vec<Point> = (0..500i64)
        .map(|i| {
            let note = FieldValue::from(format!("{long}{i}").as_str());
            point(&[], &[("note", note), ("v", FieldValue::F64(i as f64))], i)
        })
        .collect();
    let mut sizes = Vec::new();
    for codec in [
        CompressionCodec::None,
        CompressionCodec::Lz4,
        CompressionCodec::Zstd,
    ] {
        let path = dir.path().join(format!("{codec:?}.csx"));
        let config = SegmentWriterConfig {
            compression_codec: codec,
            ..Default::default()
        };
        sizes.push(write_points(&path, config, &points).byte_size);
        let reader = SegmentReader::open(&path).unwrap();
        assert_eq!(
            rows(&reader.read_all().unwrap()),
            points.iter().map(expected).collect::<Vec<_>>()
        );
        for block in &reader.row_groups()[0].columns {
            let name = &reader.column_metadata()[usize::from(block.column)].name;
            let text = name == "note" && codec != CompressionCodec::None;
            assert_eq!(
                block.block.compressed.is_some(),
                text,
                "{name} with {codec:?}"
            );
        }
    }
    assert!(sizes[1] * 5 < sizes[0] && sizes[2] < sizes[1], "{sizes:?}");
}

/// A tag costs the segment one value for each series, not for each row.
#[test]
fn tags_cost_nothing_per_row() {
    let dir = tempfile::tempdir().unwrap();
    let size = |rows: i64, tag: &str| {
        let points: Vec<Point> = (0..rows)
            .map(|i| point(&[("site", tag)], &[("v", FieldValue::I64(1))], i))
            .collect();
        let path = dir.path().join("t.csx");
        write_points(&path, SegmentWriterConfig::default(), &points).byte_size
    };
    let tag = "a-site-with-a-rather-long-name";
    assert!(size(50_000, tag) - size(50_000, "s") <= tag.len() as u64 + 2);
}

#[cfg(feature = "field-encryption")]
mod encrypted {
    use std::sync::Arc;

    use super::*;

    fn write_encrypted(dir: &Path) -> std::path::PathBuf {
        let mut encryption = FieldEncryptionConfig::default();
        encryption.encrypt_column("v", FieldEncryptionKey::new("k", [7; 32]));
        let config = SegmentWriterConfig {
            row_group_size: 5,
            field_encryption: encryption,
            ..Default::default()
        };
        let path = dir.join("e.csx");
        write_points(&path, config, &sample(20));
        path
    }

    fn open_with(path: &Path, key: [u8; 32]) -> SegmentReader {
        let mut keys = StaticKeyProvider::new();
        keys.add_key("k", key);
        let mut reader = SegmentReader::open(path).unwrap();
        reader.set_key_provider(Arc::new(keys));
        reader
    }

    #[test]
    fn the_right_key_reads_values_and_nulls_and_no_other_key_does() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_encrypted(dir.path());
        let all = open_with(&path, [7; 32]).read_all().unwrap();
        assert_eq!(
            rows(&all),
            sample(20).iter().map(expected).collect::<Vec<_>>()
        );
        assert!(open_with(&path, [8; 32]).read_all().is_err());
        let reader = SegmentReader::open(&path).unwrap();
        assert!(matches!(
            reader.read_all(),
            Err(SegmentError::MissingEncryptionKey { .. })
        ));
        reader.verify().expect("checking for damage needs no key");
    }

    #[test]
    fn the_file_does_not_tell_what_the_values_are() {
        let dir = tempfile::tempdir().unwrap();
        let reader = SegmentReader::open(write_encrypted(dir.path())).unwrap();
        let index = reader
            .column_metadata()
            .iter()
            .position(|c| c.name == "v")
            .unwrap();
        let column = &reader.column_metadata()[index];
        assert_eq!(column.key_id.as_deref(), Some("k"));
        assert_eq!(column.stats, ColumnStats::empty());
        for group in reader.row_groups() {
            assert_eq!(group.column(index).unwrap().stats, ColumnStats::empty());
        }
        // Nothing is known of the range, so nothing is skipped for it.
        let above = [FieldPredicate {
            column: "v".into(),
            op: StatsOp::Gt,
            value: 1e9,
        }];
        let read = SegmentRead {
            columns: &["n"],
            field_predicates: &above,
            sole_source: true,
            ..Default::default()
        };
        assert_eq!(reader.read(&read).unwrap().num_rows(), 20);
    }

    #[test]
    fn presence_needs_no_key() {
        let dir = tempfile::tempdir().unwrap();
        let reader = SegmentReader::open(write_encrypted(dir.path())).unwrap();
        let read = |sole_source| {
            let read = SegmentRead {
                columns: &["n"],
                presence: &["v"],
                sole_source,
                ..Default::default()
            };
            reader.read(&read).unwrap()
        };
        let present = read(true);
        assert_eq!((present.num_rows(), present["v"].null_count()), (10, 0));
        let all = read(false);
        assert_eq!((all.num_rows(), all["v"].null_count()), (20, 10));
    }
}
