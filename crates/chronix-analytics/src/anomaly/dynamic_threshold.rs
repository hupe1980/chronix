//! Dynamic Threshold anomaly detector.
//!
//! Uses a rolling window to compute adaptive mean and standard deviation
//! so the threshold follows changes in the data distribution.
//!
//! When a `period` is configured, the detector groups historical data by
//! time-of-day bucket (hour of day for period ≤ 24, or bucket index for
//! larger periods) and compares each new point against the statistics of
//! its matching bucket — making the detector seasonally aware.

use crate::anomaly::error::AnomalyError;
use crate::anomaly::seasonal_baseline::Welford;
use crate::anomaly::traits::{
    AnomalyDetector, AnomalyScore, DetectorType, scale_floor, validate_lengths,
};
use crate::compute::{simd_mean, simd_population_variance};

/// Anomaly detector with an adaptive rolling threshold.
///
/// Supports optional seasonal awareness via hour-of-day bucketing.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct DynamicThresholdDetector {
    k: f64,
    lookback: usize,
    /// Optional period (number of data points per cycle). When set,
    /// the detector uses per-bucket (hour-of-day) statistics.
    period: Option<usize>,
    // Fitted baseline stats (used for detect_point)
    baseline_mean: f64,
    baseline_std: f64,
    /// The last `lookback` points, oldest at `ring_pos`.
    ring: Vec<f64>,
    ring_pos: usize,
    /// Seasonal phase offset: the number of training data points mod period.
    /// Used by `detect_point` to select the correct seasonal bucket.
    seasonal_phase: usize,
    // Seasonal buckets: per-bucket mean and std
    seasonal_means: Vec<f64>,
    seasonal_stds: Vec<f64>,
    fitted: bool,
    /// Number of points since last refit of the baseline.
    points_since_refit: usize,
    /// Refit the baseline from the ring buffer every N points.
    /// Default: 10 × lookback. 0 disables automatic refit.
    refit_interval: usize,
}

impl DynamicThresholdDetector {
    /// Creates a new detector.
    ///
    /// - `lookback` — rolling window size (default 100).
    /// - `k` — number of standard deviations for the threshold (default 3.0).
    ///
    /// A zero `lookback` is silently clamped to 1 to prevent modulo-by-zero.
    pub fn new(lookback: Option<usize>, k: Option<f64>) -> Self {
        let lb = lookback.unwrap_or(100).max(1);
        Self {
            k: k.unwrap_or(3.0),
            lookback: lb,
            period: None,
            baseline_mean: 0.0,
            baseline_std: 0.0,
            ring: vec![0.0; lb],
            ring_pos: 0,
            seasonal_phase: 0,
            seasonal_means: Vec::new(),
            seasonal_stds: Vec::new(),
            fitted: false,
            points_since_refit: 0,
            refit_interval: lb * 10,
        }
    }

    /// Creates a new detector with seasonal awareness.
    ///
    /// - `lookback` — rolling window size (default 100).
    /// - `k` — number of standard deviations for the threshold (default 3.0).
    /// - `period` — number of data points per seasonal cycle (e.g. 24 for hourly
    ///   data with daily seasonality). When set, the detector computes
    ///   per-bucket statistics (same position within each cycle) and compares
    ///   new points against their matching bucket.
    pub fn with_period(lookback: Option<usize>, k: Option<f64>, period: usize) -> Self {
        let mut det = Self::new(lookback, k);
        det.period = Some(period);
        det
    }

    /// Build per-bucket seasonal statistics from training data.
    fn build_seasonal_stats(&mut self, values: &[f64]) {
        if let Some(period) = self.period {
            let mut buckets = vec![Welford::default(); period];
            for (i, &v) in values.iter().enumerate() {
                buckets[i % period].update(v, 1.0);
            }
            (self.seasonal_means, self.seasonal_stds) = buckets
                .iter()
                .map(|b| {
                    if b.weight > 0.0 {
                        (b.mean, b.stddev())
                    } else {
                        (self.baseline_mean, self.baseline_std)
                    }
                })
                .unzip();
        }
    }

    /// Mean and standard deviation of one window, taken from its values each
    /// time: running sums of squares lose the variance of a series that sits
    /// on a large offset, and keep the rounding error of a spike for ever.
    fn window_stats(window: &[f64]) -> (f64, f64) {
        let mean = simd_mean(window);
        (mean, simd_population_variance(window, mean).sqrt())
    }

    fn zscore(value: f64, mean: f64, std: f64) -> f64 {
        ((value - mean) / scale_floor(std, mean)).abs()
    }

    #[inline]
    fn normalize(raw: f64, threshold: f64) -> f64 {
        let x = (raw - threshold) * 2.0;
        1.0 / (1.0 + (-x).exp())
    }
}

impl AnomalyDetector for DynamicThresholdDetector {
    #[tracing::instrument(skip_all, level = "debug")]
    fn fit(&mut self, _timestamps: &[i64], values: &[f64]) -> Result<(), AnomalyError> {
        let _start = std::time::Instant::now();
        if values.len() < self.lookback {
            return Err(AnomalyError::InsufficientData {
                min: self.lookback,
                got: values.len(),
            });
        }

        // Compute baseline from full training data
        (self.baseline_mean, self.baseline_std) = Self::window_stats(values);

        self.ring = values[values.len() - self.lookback..].to_vec();
        self.ring_pos = 0;
        // Build per-bucket seasonal statistics when period is configured
        self.build_seasonal_stats(values);

        // Track seasonal phase for detect_point's bucket selection
        if let Some(p) = self.period {
            self.seasonal_phase = values.len() % p;
        }

        self.fitted = true;
        metrics::histogram!("chronix_anomaly_fit_duration_seconds", "method" => "dynamic_threshold").record(_start.elapsed().as_secs_f64());
        Ok(())
    }

    #[tracing::instrument(skip_all, level = "debug")]
    fn detect(
        &mut self,
        timestamps: &[i64],
        values: &[f64],
    ) -> Result<Vec<AnomalyScore>, AnomalyError> {
        let _start = std::time::Instant::now();
        validate_lengths(timestamps, values)?;
        if !self.fitted {
            return Err(AnomalyError::NotFitted);
        }

        let use_seasonal = self.period.is_some() && !self.seasonal_means.is_empty();
        let mut scores = Vec::with_capacity(values.len());

        for (i, &v) in values.iter().enumerate() {
            // Determine reference mean/std: prefer per-bucket seasonal stats
            let (mean, std) = if use_seasonal {
                let b = self
                    .period
                    .map(|p| (self.seasonal_phase + i) % p)
                    .unwrap_or(0);
                (self.seasonal_means[b], self.seasonal_stds[b])
            } else {
                // The window before the current point, so that the point does
                // not dilute its own score. A partial window is a worse
                // estimator, not a smaller one (one sample has no variance at
                // all), so the fitted baseline stands in until it is full.
                match i.checked_sub(self.lookback) {
                    Some(start) => Self::window_stats(&values[start..i]),
                    None => (self.baseline_mean, self.baseline_std),
                }
            };

            let raw = Self::zscore(v, mean, std);
            let is_anomaly = raw > self.k;
            scores.push(AnomalyScore {
                timestamp: timestamps[i],
                value: v,
                score: Self::normalize(raw, self.k),
                is_anomaly,
                method: DetectorType::DynamicThreshold,
                threshold: self.k,
                details: format!("rolling_mean={mean:.2} rolling_std={std:.4} z={raw:.4}"),
            });
        }
        let anomaly_count = scores.iter().filter(|s| s.is_anomaly).count();
        metrics::counter!("chronix_anomaly_detected_total", "method" => "dynamic_threshold")
            .increment(anomaly_count as u64);
        metrics::histogram!("chronix_anomaly_detect_duration_seconds", "method" => "dynamic_threshold").record(_start.elapsed().as_secs_f64());

        // Advance seasonal phase so consecutive detect() calls use the correct offset.
        if let Some(period) = self.period
            && period > 0
        {
            self.seasonal_phase = (self.seasonal_phase + values.len()) % period;
        }

        Ok(scores)
    }

    fn detect_point(&mut self, timestamp: i64, value: f64) -> Result<AnomalyScore, AnomalyError> {
        if !self.fitted {
            return Err(AnomalyError::NotFitted);
        }

        // When seasonal period is configured, use per-bucket statistics
        let (mean, std) = if let Some(period) = self.period {
            if !self.seasonal_means.is_empty() {
                let b = self.seasonal_phase % period;
                (self.seasonal_means[b], self.seasonal_stds[b])
            } else {
                (self.baseline_mean, self.baseline_std)
            }
        } else {
            // `fit` leaves the window full; its order does not matter here.
            Self::window_stats(&self.ring)
        };

        let raw = Self::zscore(value, mean, std);
        let score = AnomalyScore {
            timestamp,
            value,
            score: Self::normalize(raw, self.k),
            is_anomaly: raw > self.k,
            method: DetectorType::DynamicThreshold,
            threshold: self.k,
            details: format!("rolling_mean={mean:.2} rolling_std={std:.4} z={raw:.4}"),
        };

        // Advance seasonal phase for next streaming call.
        if let Some(period) = self.period
            && period > 0
        {
            self.seasonal_phase = (self.seasonal_phase + 1) % period;
        }

        self.ring[self.ring_pos] = value;
        self.ring_pos = (self.ring_pos + 1) % self.lookback;

        // The baseline follows the stream, so that it does not go stale.
        self.points_since_refit += 1;
        if self.refit_interval > 0 && self.points_since_refit >= self.refit_interval {
            (self.baseline_mean, self.baseline_std) = Self::window_stats(&self.ring);
            self.points_since_refit = 0;
        }

        Ok(score)
    }

    fn detector_type(&self) -> DetectorType {
        DetectorType::DynamicThreshold
    }
}

#[cfg(test)]
mod tests {

    /// A detector must not report an anomaly because its window is still
    /// filling.
    ///
    /// With one prior sample the rolling variance is exactly zero, so any
    /// second value that differs at all scored `z = inf` — every series, every
    /// time. It reached users: the bundled example printed
    /// `rolling_std=0.0000 z=inf` as its first detection on ordinary data,
    /// three points before anything unusual happened.
    #[test]
    fn a_filling_window_does_not_manufacture_anomalies() {
        let n = 120;
        let timestamps: Vec<i64> = (0..n).map(|i| i as i64 * 1_000_000_000).collect();
        // Smooth, entirely unremarkable data with one genuine spike at the end.
        let mut values: Vec<f64> = (0..n)
            .map(|i| 20.0 + ((i as f64) * 0.05).sin() * 0.5)
            .collect();
        values[100] = 200.0;

        let mut d = DynamicThresholdDetector::new(Some(30), Some(3.0));
        d.fit(&timestamps, &values).unwrap();
        let scores = d.detect(&timestamps, &values).unwrap();

        for s in &scores {
            assert!(
                s.score.is_finite(),
                "score must be finite, got {} at ts={} ({})",
                s.score,
                s.timestamp,
                s.details
            );
            assert!(
                !s.details.contains("z=inf"),
                "a z-score of infinity reached the caller: {}",
                s.details
            );
        }

        let flagged: Vec<i64> = scores
            .iter()
            .filter(|s| s.is_anomaly)
            .map(|s| s.timestamp)
            .collect();
        assert_eq!(
            flagged,
            vec![timestamps[100]],
            "only the injected spike is anomalous"
        );
    }
    use super::*;

    /// The same readings on a large offset give the same verdicts, in batch,
    /// point by point and per season.
    #[test]
    fn an_offset_does_not_change_a_verdict() {
        let run = |offset: f64, period: Option<usize>| {
            let ts: Vec<i64> = (0..400).collect();
            let mut vals: Vec<f64> = (0..400)
                .map(|i| offset + 0.01 * f64::from((i * 7) % 11))
                .collect();
            vals[300] += 0.2;
            let mut det = DynamicThresholdDetector::new(Some(40), Some(3.0));
            det.period = period;
            det.fit(&ts[..200], &vals[..200]).unwrap();
            let points: Vec<bool> = ts[200..]
                .iter()
                .zip(&vals[200..])
                .map(|(&t, &v)| det.detect_point(t, v).unwrap().is_anomaly)
                .collect();
            let batch: Vec<bool> = det
                .detect(&ts, &vals)
                .unwrap()
                .iter()
                .map(|s| s.is_anomaly)
                .collect();
            (points, batch)
        };
        for period in [None, Some(4)] {
            let plain = run(0.0, period);
            assert!(plain.0[100] && plain.1[300]);
            assert_eq!(plain.0.iter().filter(|a| **a).count(), 1);
            assert!(run(1e7, period) == plain, "period {period:?}");
        }
    }

    #[test]
    fn adapts_to_changing_baseline() {
        // Data: 100 points at ~50, then 100 points at ~150
        let ts: Vec<i64> = (0..200).map(|i| i * 1_000_000_000).collect();
        let mut vals: Vec<f64> = vec![50.0; 100];
        vals.extend(vec![150.0; 100]);

        let mut det = DynamicThresholdDetector::new(Some(50), Some(3.0));
        det.fit(&ts, &vals).unwrap();
        let scores = det.detect(&ts, &vals).unwrap();

        // After adaptation, the later stable region should NOT be anomalous
        let late_anomalies = scores[150..200].iter().filter(|s| s.is_anomaly).count();
        assert!(
            late_anomalies < 5,
            "after adaptation, late anomalies should be low: {late_anomalies}"
        );
    }

    #[test]
    fn detect_point_spike() {
        let ts: Vec<i64> = (0..200).map(|i| i * 1_000_000_000).collect();
        let vals: Vec<f64> = vec![50.0; 200];
        let mut det = DynamicThresholdDetector::new(Some(100), None);
        det.fit(&ts, &vals).unwrap();
        let normal = det.detect_point(999, 50.0).unwrap();
        assert!(!normal.is_anomaly);
        let spike = det.detect_point(1000, 500.0).unwrap();
        assert!(spike.is_anomaly);
    }

    #[test]
    fn insufficient_data() {
        let mut det = DynamicThresholdDetector::new(Some(100), None);
        let ts: Vec<i64> = (0..50).collect();
        let vals: Vec<f64> = vec![1.0; 50];
        assert!(det.fit(&ts, &vals).is_err());
    }

    #[test]
    fn seasonal_awareness() {
        // Create data with strong daily seasonality: period = 24
        // Even-bucket values ≈ 10, odd-bucket values ≈ 100
        let period = 24;
        let n_cycles = 10; // 10 full cycles for training
        let n = period * n_cycles;
        let ts: Vec<i64> = (0..n as i64).collect();
        let vals: Vec<f64> = (0..n)
            .map(|i| if i % period < 12 { 10.0 } else { 100.0 })
            .collect();

        let mut det = DynamicThresholdDetector::with_period(Some(50), Some(3.0), period);
        det.fit(&ts, &vals).unwrap();

        // In-season values should NOT be anomalous regardless of position
        let test_ts: Vec<i64> = (n as i64..n as i64 + period as i64).collect();
        let test_vals: Vec<f64> = (0..period)
            .map(|i| if i < 12 { 10.0 } else { 100.0 })
            .collect();
        let scores = det.detect(&test_ts, &test_vals).unwrap();
        let false_positives = scores.iter().filter(|s| s.is_anomaly).count();
        assert_eq!(
            false_positives, 0,
            "seasonally normal values should not be flagged: got {false_positives}"
        );

        // Out-of-season value in a low bucket should be anomalous
        let spike = det.detect_point(9999, 500.0).unwrap();
        assert!(spike.is_anomaly, "out-of-season spike should be flagged");
    }

    #[test]
    fn ring_buffer_rolling_stats_converge() {
        // Verify that detect_point's ring-buffer rolling mean converges to the
        // streaming values, not to a frozen initial state (eviction is
        // read-after-write).
        let ts: Vec<i64> = (0..200).map(|i| i * 1_000_000_000).collect();
        let vals: Vec<f64> = vec![50.0; 200];
        let mut det = DynamicThresholdDetector::new(Some(20), Some(3.0));
        det.fit(&ts, &vals).unwrap();

        // Feed 50 points at value=50 to fill the ring buffer
        for i in 0..50 {
            det.detect_point(200 + i, 50.0).unwrap();
        }

        // Now shift to value=200 for 50 more points
        for i in 0..50 {
            det.detect_point(250 + i, 200.0).unwrap();
        }

        // After 50 points at 200 (with lookback=20), the rolling mean should
        // have fully converged to ~200. A value of 200 should not be anomalous.
        let score = det.detect_point(300, 200.0).unwrap();
        assert!(
            !score.is_anomaly,
            "after 50 points at 200 with lookback=20, 200.0 should be normal, \
             but got score={:.3} is_anomaly={}",
            score.score, score.is_anomaly
        );
    }

    #[test]
    fn seasonal_bucket_bessel_correction() {
        // period=4, 25 full cycles → 25 observations per bucket
        // Bucket 0 values alternate: 10, 20, 30, 10, 20, 30, ...
        // With 25 values: 9×10 + 8×20 + 8×30 = 90 + 160 + 240 = 490, mean = 19.6
        // Compute expected Bessel-corrected std manually below.
        //
        // Simpler: use 3 full cycles (12 values) with lookback=12
        // bucket 0: [10, 20, 30] → mean=20, sample_var = 100, std=10
        let period = 4;
        let lookback = 12;
        let mut det = DynamicThresholdDetector::with_period(Some(lookback), Some(3.0), period);
        // 3 complete cycles, exactly 12 values — no leftover padding in bucket 0
        let values = vec![
            10.0, 50.0, 50.0, 50.0, // cycle 0: bucket0=10
            20.0, 50.0, 50.0, 50.0, // cycle 1: bucket0=20
            30.0, 50.0, 50.0, 50.0, // cycle 2: bucket0=30
        ];
        let ts: Vec<i64> = (0..values.len() as i64).collect();
        det.fit(&ts, &values).unwrap();

        // Bessel-corrected std for bucket 0: sqrt(100) = 10.0
        let bucket0_std = det.seasonal_stds[0];
        assert!(
            (bucket0_std - 10.0).abs() < 1e-9,
            "expected Bessel-corrected std ~10.0, got {bucket0_std:.6}"
        );
    }
}
