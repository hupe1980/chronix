#![allow(clippy::unwrap_used)] // benches may unwrap
//! Benchmarks for writing and reading segments.

use std::collections::BTreeMap;

use criterion::{Criterion, criterion_group, criterion_main};
use std::hint::black_box;
use tempfile::TempDir;

use chronix_core::CompressionCodec;
use chronix_core::types::{FieldValue, Point, SeriesKey};
use chronix_engine::memtable::{MeasurementBatch, Memtable};
use chronix_engine::segment::reader::{SegmentRead, SegmentReader};
use chronix_engine::segment::writer::{SegmentWriter, SegmentWriterConfig};

fn generate_points(n: usize) -> Vec<Point> {
    (0..n)
        .map(|i| {
            let tags: BTreeMap<String, String> = [("host".to_string(), format!("host-{}", i % 10))]
                .into_iter()
                .collect();
            let series_key = SeriesKey::new("cpu".to_string(), tags).unwrap();
            let fields: BTreeMap<String, FieldValue> = [
                (
                    "usage".to_string(),
                    FieldValue::F64(20.0 + (i as f64) * 0.01),
                ),
                ("count".to_string(), FieldValue::I64(i as i64)),
            ]
            .into_iter()
            .collect();
            let ts = 1_700_000_000_000_000_000_i64 + (i as i64) * 1_000_000_000;
            Point::new(series_key, fields, ts).unwrap()
        })
        .collect()
}

fn generate_rows(n: usize) -> MeasurementBatch {
    let memtable = Memtable::new();
    memtable.insert_batch(&generate_points(n)).unwrap();
    memtable.to_record_batches().unwrap().remove(0)
}

fn write(path: &std::path::Path, compression_codec: CompressionCodec, rows: &MeasurementBatch) {
    let config = SegmentWriterConfig {
        compression_codec,
        ..Default::default()
    };
    let mut writer =
        SegmentWriter::create(path, config, &rows.measurement, &rows.batch.schema()).unwrap();
    writer.write(black_box(&rows.batch)).unwrap();
    black_box(writer.finish().unwrap());
}

fn bench_segment_write(c: &mut Criterion) {
    let rows = generate_rows(10_000);
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("bench.csx");
    for (name, codec) in [
        ("segment_write_10K", CompressionCodec::Lz4),
        ("segment_write_uncompressed_10K", CompressionCodec::None),
    ] {
        c.bench_function(name, |b| b.iter(|| write(&path, codec, &rows)));
    }
}

fn bench_segment_read(c: &mut Criterion) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("bench_read.csx");
    write(&path, CompressionCodec::Lz4, &generate_rows(10_000));

    c.bench_function("segment_read_all_10K", |b| {
        b.iter(|| {
            let reader = SegmentReader::open(black_box(&path)).unwrap();
            black_box(reader.read_all().unwrap());
        });
    });

    c.bench_function("segment_read_column_10K", |b| {
        b.iter(|| {
            let reader = SegmentReader::open(black_box(&path)).unwrap();
            black_box(
                reader
                    .read(&SegmentRead {
                        columns: &["usage"],
                        ..SegmentRead::default()
                    })
                    .unwrap(),
            );
        });
    });
}

criterion_group!(benches, bench_segment_write, bench_segment_read);
criterion_main!(benches);
