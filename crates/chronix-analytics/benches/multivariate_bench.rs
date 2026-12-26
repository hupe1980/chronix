#![allow(clippy::unwrap_used)] // benches may unwrap
//! Benchmarks for multivariate analysis.

use chronix_analytics::multivariate::{
    ColumnarMatrix, CrossCorrelationMatrix, MahalanobisDetector, MultiSeriesContext,
    MultivariateAnomalyDetector, MultivariateForecastModel, RollingCorrelation, VarModel,
};
use criterion::{Criterion, criterion_group, criterion_main};
use std::hint::black_box;

fn make_context(n: usize, k: usize) -> MultiSeriesContext {
    let data: Vec<Vec<f64>> = (0..k)
        .map(|s| {
            (0..n)
                .map(|i| (i as f64 * 0.01 + s as f64).sin() * 10.0 + 50.0)
                .collect()
        })
        .collect();
    let ts: Vec<i64> = (0..n as i64).map(|i| i * 1_000_000_000).collect();
    let ids: Vec<String> = (0..k).map(|s| format!("s{s}")).collect();
    MultiSeriesContext {
        matrix: ColumnarMatrix {
            data,
            timestamps: ts,
            series_ids: ids,
        },
    }
}

fn bench_rolling_pearson_1m(c: &mut Criterion) {
    let n = 1_000_000;
    let x: Vec<f64> = (0..n).map(|i| (i as f64 * 0.01).sin()).collect();
    let y: Vec<f64> = (0..n).map(|i| (i as f64 * 0.01).cos()).collect();
    let rc = RollingCorrelation::new(100);

    c.bench_function("rolling_pearson_1m", |b| {
        b.iter(|| rc.compute(black_box(&x), black_box(&y)).unwrap())
    });
}

fn bench_cross_correlation_100(c: &mut Criterion) {
    let n = 10_000;
    let k = 100;
    let series: Vec<Vec<f64>> = (0..k)
        .map(|s| (0..n).map(|i| (i as f64 * 0.01 + s as f64).sin()).collect())
        .collect();
    let refs: Vec<&[f64]> = series.iter().map(std::vec::Vec::as_slice).collect();

    c.bench_function("cross_correlation_100x10k", |b| {
        b.iter(|| CrossCorrelationMatrix::compute(black_box(&refs)).unwrap())
    });
}

fn bench_mahalanobis_50x10k(c: &mut Criterion) {
    let ctx = make_context(10_000, 50);
    let mut det = MahalanobisDetector::new(None, None);
    det.fit(&ctx).unwrap();

    c.bench_function("mahalanobis_50x10k", |b| {
        b.iter(|| det.detect(black_box(&ctx)).unwrap())
    });
}

fn bench_var_10x1k(c: &mut Criterion) {
    let ctx = make_context(1_000, 10);
    let mut model = VarModel::new(Some(10));
    model.fit(&ctx, 0).unwrap();

    c.bench_function("var_10x1k_predict", |b| {
        b.iter(|| model.predict(black_box(24)).unwrap())
    });
}

criterion_group!(
    benches,
    bench_rolling_pearson_1m,
    bench_cross_correlation_100,
    bench_mahalanobis_50x10k,
    bench_var_10x1k,
);
criterion_main!(benches);
