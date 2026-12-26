//! Parallel batch anomaly detection.
//!
//! Fits and scores many series at once, one task per series.

use crate::par;

use crate::anomaly::error::AnomalyError;
use crate::anomaly::traits::{AnomalyDetector, AnomalyScore};

/// Fit multiple detectors on multiple series in parallel.
///
/// Each detector is fitted on its corresponding series. The number of
/// detectors must equal the number of series.
///
/// Returns one `Result` per series in the same order.
///
/// # Errors
///
/// Returns a single-element vec with `AnomalyError` if slice lengths differ.
pub fn batch_fit<D: AnomalyDetector + Send>(
    detectors: &mut [D],
    data: &[(&[i64], &[f64])],
) -> Vec<Result<(), AnomalyError>> {
    if detectors.len() != data.len() {
        return vec![Err(AnomalyError::InvalidInput(format!(
            "detectors.len() ({}) != data.len() ({})",
            detectors.len(),
            data.len()
        )))];
    }
    let _start = std::time::Instant::now();
    let results = par::map_zip_mut(detectors, data, |det, (ts, vals)| det.fit(ts, vals));
    metrics::histogram!("chronix_anomaly_batch_fit_duration_seconds")
        .record(_start.elapsed().as_secs_f64());
    results
}

/// Detect anomalies across multiple series in parallel using fitted detectors.
///
/// Each detector must already be fitted. Returns one `Vec<AnomalyScore>` per
/// series in the same order.
///
/// # Errors
///
/// Returns a single-element vec with `AnomalyError` if slice lengths differ.
pub fn batch_detect<D: AnomalyDetector + Send>(
    detectors: &mut [D],
    data: &[(&[i64], &[f64])],
) -> Vec<Result<Vec<AnomalyScore>, AnomalyError>> {
    if detectors.len() != data.len() {
        return vec![Err(AnomalyError::InvalidInput(format!(
            "detectors.len() ({}) != data.len() ({})",
            detectors.len(),
            data.len()
        )))];
    }
    let _start = std::time::Instant::now();
    let results = par::map_zip_mut(detectors, data, |det, (ts, vals)| det.detect(ts, vals));
    metrics::histogram!("chronix_anomaly_batch_detect_duration_seconds")
        .record(_start.elapsed().as_secs_f64());
    results
}

/// Parallel batch IQR anomaly detection.
///
/// Uses rayon parallelism with sorted-based IQR computation per series;
/// the parallel outer loop provides significant speedup for many-series
/// workloads.
///
/// # Arguments
///
/// * `data` — slice of `(timestamps, values)` per series
/// * `k` — IQR multiplier for fence computation (default: 1.5 if `None`)
pub fn batch_detect_iqr(
    data: &[(&[i64], &[f64])],
    k: Option<f64>,
) -> Vec<Result<Vec<AnomalyScore>, AnomalyError>> {
    let k = k.unwrap_or(1.5);
    let _start = std::time::Instant::now();

    let results = par::map(data, |(ts, vals)| detect_iqr_batch(ts, vals, k));

    metrics::histogram!("chronix_anomaly_batch_detect_iqr_duration_seconds")
        .record(_start.elapsed().as_secs_f64());
    results
}

/// Detect anomalies across many series using their **fitted** detectors.
///
/// # Why there is no fast path
///
/// [`batch_detect_iqr`] is not a faster implementation of this — it
/// computes a *different* statistic. It re-derives the baseline from the
/// series it is scoring and takes the threshold from an argument, so a
/// detector fitted on a healthy window and pointed at a series that has since
/// shifted by 1000σ flags **nothing**: relative to itself, the shifted series
/// is ordinary. Dispatching to it on [`AnomalyDetector::detector_type`] silently discards both the fitted
/// state and the configured threshold.
///
/// Detecting against a stored baseline and detecting against the batch's own
/// distribution are two different jobs. This function does the first (and is
/// exactly [`batch_detect`]); [`batch_detect_iqr`] does the second.
pub fn batch_detect_auto<D: AnomalyDetector + Send>(
    detectors: &mut [D],
    data: &[(&[i64], &[f64])],
) -> Vec<Result<Vec<AnomalyScore>, AnomalyError>> {
    batch_detect(detectors, data)
}

/// Compute IQR anomaly detection for a single series, self-calibrated.
///
/// Delegates to [`IqrDetector`] rather than reimplementing the fences: the
/// second copy scored constant data by absolute distance from the median
/// (`inf` for anything off-median) while the detector scored it against a
/// floored IQR, so the same input got two different answers from two
/// functions documented as doing the same thing.
fn detect_iqr_batch(
    timestamps: &[i64],
    values: &[f64],
    k: f64,
) -> Result<Vec<AnomalyScore>, AnomalyError> {
    let mut det = crate::anomaly::iqr::IqrDetector::new(Some(k));
    det.fit(timestamps, values)?;
    det.detect(timestamps, values)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::anomaly::iqr::IqrDetector;
    use crate::anomaly::zscore::ZScoreDetector;

    fn make_normal_series(n: usize) -> (Vec<i64>, Vec<f64>) {
        let ts: Vec<i64> = (0..n as i64).map(|i| i * 1_000_000_000).collect();
        let vals: Vec<f64> = (0..n)
            .map(|i| ((i as f64 * 0.1).sin() * 5.0) + 50.0)
            .collect();
        (ts, vals)
    }

    fn make_series_with_outliers(
        n: usize,
        outlier_indices: &[usize],
        outlier_val: f64,
    ) -> (Vec<i64>, Vec<f64>) {
        let mut s = make_normal_series(n);
        for &idx in outlier_indices {
            if idx < n {
                s.1[idx] = outlier_val;
            }
        }
        s
    }

    // ── batch_fit ────────────────────────────────────────────

    #[test]
    fn batch_fit_all_succeed() {
        let s1 = make_normal_series(100);
        let s2 = make_normal_series(100);
        let data: Vec<(&[i64], &[f64])> = vec![(&s1.0, &s1.1), (&s2.0, &s2.1)];
        let mut dets = vec![ZScoreDetector::new(None), ZScoreDetector::new(None)];
        let results = batch_fit(&mut dets, &data);
        assert!(results.iter().all(Result::is_ok));
    }

    #[test]
    fn batch_fit_partial_failure() {
        let good = make_normal_series(100);
        let bad_ts: Vec<i64> = vec![0, 1];
        let bad_vals: Vec<f64> = vec![1.0, 2.0];
        let data: Vec<(&[i64], &[f64])> = vec![(&good.0, &good.1), (&bad_ts, &bad_vals)];
        let mut dets = vec![ZScoreDetector::new(None), ZScoreDetector::new(None)];
        let results = batch_fit(&mut dets, &data);
        assert!(results[0].is_ok());
        assert!(results[1].is_err()); // needs 3 points
    }

    // ── batch_detect ─────────────────────────────────────────

    #[test]
    fn batch_detect_multiple_series() {
        let s1 = make_series_with_outliers(200, &[50], 500.0);
        let s2 = make_series_with_outliers(200, &[150], 500.0);
        let data: Vec<(&[i64], &[f64])> = vec![(&s1.0, &s1.1), (&s2.0, &s2.1)];
        let mut dets = vec![
            ZScoreDetector::new(Some(3.0)),
            ZScoreDetector::new(Some(3.0)),
        ];
        batch_fit(&mut dets, &data);
        let results = batch_detect(&mut dets, &data);
        assert_eq!(results.len(), 2);
        assert!(results[0].as_ref().unwrap()[50].is_anomaly);
        assert!(results[1].as_ref().unwrap()[150].is_anomaly);
    }

    // ── batch_detect_iqr ─────────────────────────────────────

    #[test]
    fn batch_detect_iqr_basic() {
        let s = make_series_with_outliers(100, &[10], 5000.0);
        let data: Vec<(&[i64], &[f64])> = vec![(&s.0, &s.1)];
        let results = batch_detect_iqr(&data, None);
        assert_eq!(results.len(), 1);
        assert!(results[0].as_ref().unwrap()[10].is_anomaly);
    }

    #[test]
    fn batch_detect_iqr_multiple() {
        let s1 = make_series_with_outliers(100, &[50], 5000.0);
        let s2 = make_normal_series(100);
        let data: Vec<(&[i64], &[f64])> = vec![(&s1.0, &s1.1), (&s2.0, &s2.1)];
        let results = batch_detect_iqr(&data, Some(1.5));
        assert!(results[0].as_ref().unwrap()[50].is_anomaly);
    }

    #[test]
    fn batch_detect_iqr_matches_detector() {
        let s = make_series_with_outliers(200, &[100], 5000.0);
        let k = 1.5;

        // Batch path
        let batch_results = batch_detect_iqr(&[(&s.0, &s.1)], Some(k));
        let batch_scores = batch_results[0].as_ref().unwrap();

        // IqrDetector path
        let mut det = IqrDetector::new(Some(k));
        det.fit(&s.0, &s.1).unwrap();
        let det_scores = det.detect(&s.0, &s.1).unwrap();

        for (i, (b, d)) in batch_scores.iter().zip(det_scores.iter()).enumerate() {
            assert_eq!(
                b.is_anomaly, d.is_anomaly,
                "IQR anomaly flag mismatch at index {i}"
            );
        }
    }

    #[test]
    fn batch_detect_iqr_insufficient_data() {
        let data: Vec<(&[i64], &[f64])> = vec![(&[0, 1, 2], &[1.0, 2.0, 3.0])];
        let results = batch_detect_iqr(&data, None);
        assert!(results[0].is_err());
    }

    // ── Metrics emitted ──────────────────────────────────────

    #[test]
    fn metrics_no_panic() {
        let s = make_normal_series(50);
        let data: Vec<(&[i64], &[f64])> = vec![(&s.0, &s.1)];
        let _ = batch_detect_iqr(&data, None);
    }
}
