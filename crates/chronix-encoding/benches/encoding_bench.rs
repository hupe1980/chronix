#![allow(clippy::unwrap_used)] // benches may unwrap
//! Encoding and decoding one full row group per column type.

use std::hint::black_box;

use chronix_encoding::{Number, decode_numbers, decode_strings, encode_numbers, encode_strings};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};

const ROWS: usize = 65_536;

fn numbers<T: Number>(c: &mut Criterion, name: &str, values: &[T]) {
    let block = encode_numbers(values).unwrap();
    let mut group = c.benchmark_group(name);
    group.throughput(Throughput::Elements(ROWS as u64));
    group.bench_function("encode", |b| {
        b.iter(|| encode_numbers(black_box(values)).unwrap());
    });
    group.bench_function("decode", |b| {
        b.iter(|| decode_numbers::<T>(block.encoding, black_box(&block.bytes), ROWS).unwrap());
    });
    group.finish();
}

fn benches(c: &mut Criterion) {
    let scatter = |i: usize| (i.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 33) as i64;
    let time: Vec<i64> = (0..ROWS)
        .map(|i| 1_700_000_000_000_000_000 + i as i64 * 1_000_000_000 + scatter(i) % 10_000_000)
        .collect();
    numbers(c, "time", &time);
    let volts: Vec<f64> = (0..ROWS)
        .map(|i| (22_700 + scatter(i) % 600) as f64 / 100.0)
        .collect();
    numbers(c, "float", &volts);
    let counter: Vec<u64> = (0..ROWS)
        .map(|i| i as u64 * 1_500 + scatter(i) as u64 % 700)
        .collect();
    numbers(c, "counter", &counter);

    let states: Vec<String> = (0..ROWS)
        .map(|i| format!("state-{}", scatter(i) % 40))
        .collect();
    let values = || states.iter().map(String::as_bytes);
    let block = encode_strings(values()).unwrap();
    let mut group = c.benchmark_group("text");
    group.throughput(Throughput::Elements(ROWS as u64));
    group.bench_function("encode", |b| b.iter(|| encode_strings(values()).unwrap()));
    group.bench_function("decode", |b| {
        b.iter(|| decode_strings(block.encoding, black_box(&block.bytes), ROWS).unwrap());
    });
    group.finish();
}

criterion_group!(all, benches);
criterion_main!(all);
