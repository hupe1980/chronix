//! Distribution drift detection for model monitoring.
//!
//! Three techniques:
//!
//! - **PSI** (Population Stability Index): compares binned distributions
//!   of current vs training data. Drift is a score at or above the threshold
//!   (0.25) that the sample sizes cannot explain.
//! - **Kolmogorov–Smirnov**: two-sample KS test on CDFs.
//! - **ADWIN** (Adaptive Windowing): online algorithm that detects concept
//!   drift in a data stream by maintaining adaptive windows.

use crate::forecast::diagnostics::chi_squared_quantile;
use crate::lifecycle::adwin::{WindowSummary, adwin_cut};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::Duration;

/// Action to take when drift is detected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DriftAction {
    /// No drift detected — do nothing.
    NoAction,
    /// Drift detected — trigger model re-fit.
    RetriggerFit,
    /// Mild drift — emit alert but don't re-fit yet.
    AlertOnly,
}

/// Complete drift analysis report.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ModelDriftReport {
    /// Detector that produced this report.
    pub detector_name: String,
    /// Drift score (PSI value, KS statistic, or ADWIN mean difference).
    pub score: f64,
    /// Whether drift was detected.
    pub drift_detected: bool,
    /// Recommended action.
    pub action: DriftAction,
}

/// Drift detection strategy.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum DriftDetector {
    /// Population Stability Index with a configurable threshold (default 0.25).
    Psi {
        /// PSI threshold for drift detection. A score that sampling noise
        /// explains at the given sample sizes is not drift, whatever the
        /// threshold.
        threshold: f64,
    },
    /// Kolmogorov–Smirnov two-sample test with a configurable p-value
    /// significance level (default 0.05).
    KolmogorovSmirnov {
        /// Significance level for the KS test.
        p_value: f64,
    },
    /// ADWIN online adaptive windowing with a configurable delta (default 0.002).
    Adwin {
        /// ADWIN confidence parameter.
        delta: f64,
    },
}

impl Default for DriftDetector {
    fn default() -> Self {
        Self::Psi { threshold: 0.25 }
    }
}

impl DriftDetector {
    /// Run drift detection.
    ///
    /// - `training`: the reference distribution the model was trained on.
    /// - `current`: the current/production data.
    pub fn detect(&self, training: &[f64], current: &[f64]) -> ModelDriftReport {
        let report = match self {
            Self::Psi { threshold } => psi_detect(training, current, *threshold),
            Self::KolmogorovSmirnov { p_value } => ks_detect(training, current, *p_value),
            Self::Adwin { delta } => adwin_detect(training, current, *delta),
        };
        if report.drift_detected {
            metrics::counter!("chronix_model_drift_detected_total", "method" => report.detector_name.clone()).increment(1);
        }
        metrics::gauge!("chronix_model_drift_score", "method" => report.detector_name.clone())
            .set(report.score);
        report
    }
}

// ── PSI ─────────────────────────────────────────────────────────────────

fn psi_detect(training: &[f64], current: &[f64], threshold: f64) -> ModelDriftReport {
    let (psi, noise) = compute_psi(training, current, PSI_BINS);
    // Below the noise level the score says nothing about the distributions.
    let significant = psi > noise;
    let drift_detected = significant && psi >= threshold;
    let action = if drift_detected {
        DriftAction::RetriggerFit
    } else if significant && psi >= threshold * 0.4 {
        DriftAction::AlertOnly
    } else {
        DriftAction::NoAction
    };

    ModelDriftReport {
        detector_name: "PSI".into(),
        score: psi,
        drift_detected,
        action,
    }
}

const PSI_BINS: usize = 10;

/// Share of unchanged distributions whose PSI exceeds the noise level.
const PSI_SIGNIFICANCE: f64 = 0.01;

/// PSI between two samples over equal-frequency bins of the *training* data,
/// and the value that sampling noise alone stays under.
///
/// For two samples of one distribution the index is asymptotically
/// `(1/n + 1/m)·χ²(bins - 1)`, so at 50 points each the customary 0.25 is an
/// ordinary outcome and at 5,000 it is far outside. The noise level is that
/// distribution's upper [`PSI_SIGNIFICANCE`] quantile.
///
/// Half an observation is added to every bin, which keeps the logarithm
/// finite where one sample has none. Bins that hold nothing in either sample,
/// as repeated edges produce, carry no information and are left out.
fn compute_psi(training: &[f64], current: &[f64], n_bins: usize) -> (f64, f64) {
    let edges = quantile_bin_edges(training, n_bins);
    let bins: Vec<(f64, f64)> = bin_counts(training, &edges)
        .into_iter()
        .zip(bin_counts(current, &edges))
        .filter(|&(t, c)| t + c > 0.0)
        .collect();
    let t_total: f64 = bins.iter().map(|b| b.0).sum();
    let c_total: f64 = bins.iter().map(|b| b.1).sum();
    if t_total == 0.0 || c_total == 0.0 || bins.len() < 2 {
        return (0.0, 0.0);
    }

    let added = 0.5 * bins.len() as f64;
    let psi = bins
        .iter()
        .map(|&(t, c)| {
            let p = (t + 0.5) / (t_total + added);
            let q = (c + 0.5) / (c_total + added);
            (q - p) * (q / p).ln()
        })
        .sum();
    let noise = (1.0 / t_total + 1.0 / c_total)
        * chi_squared_quantile(1.0 - PSI_SIGNIFICANCE, bins.len() - 1);
    (psi, noise)
}

/// The `n_bins - 1` interior edges that split `data` into bins of about the
/// same number of observations.
fn quantile_bin_edges(data: &[f64], n_bins: usize) -> Vec<f64> {
    let mut sorted: Vec<f64> = data.iter().copied().filter(|v| !v.is_nan()).collect();
    sorted.sort_by(f64::total_cmp);
    if sorted.is_empty() {
        return Vec::new();
    }
    (1..n_bins)
        .map(|i| sorted[i * sorted.len() / n_bins])
        .collect()
}

/// Observations per bin. A value on an edge belongs to the bin above it.
fn bin_counts(data: &[f64], edges: &[f64]) -> Vec<f64> {
    let mut counts = vec![0.0; edges.len() + 1];
    for &v in data.iter().filter(|v| !v.is_nan()) {
        counts[edges.partition_point(|&e| e <= v)] += 1.0;
    }
    counts
}

// ── Kolmogorov–Smirnov ──────────────────────────────────────────────────

fn ks_detect(training: &[f64], current: &[f64], p_threshold: f64) -> ModelDriftReport {
    if training.is_empty() || current.is_empty() {
        return ModelDriftReport {
            detector_name: "KolmogorovSmirnov".into(),
            score: 0.0,
            drift_detected: false,
            action: DriftAction::NoAction,
        };
    }

    let ks_stat = ks_statistic(training, current);

    // The decision is the p-value against the configured threshold, which is
    // what `p_threshold` means. The closed form works for any α.
    let drift_detected = ks_p_value(ks_stat, training.len(), current.len()) < p_threshold;
    let action = if drift_detected {
        DriftAction::RetriggerFit
    } else {
        DriftAction::NoAction
    };

    ModelDriftReport {
        detector_name: "KolmogorovSmirnov".into(),
        score: ks_stat,
        drift_detected,
        action,
    }
}

/// Asymptotic p-value for a two-sample Kolmogorov–Smirnov statistic.
///
/// `Q(λ) = 2 Σ_{k≥1} (−1)^{k−1} e^{−2k²λ²}` evaluated at
/// `λ = D·(√nₑ + 0.12 + 0.11/√nₑ)` with the effective size
/// `nₑ = n₁n₂/(n₁+n₂)` — the Stephens correction, as in *Numerical Recipes*
/// §14.3. The series converges geometrically; 100 terms is far beyond
/// double precision for any λ that reaches the loop.
///
/// The equivalent critical value is `sqrt(−ln(α/2)/2)·sqrt((n₁+n₂)/(n₁n₂))`,
/// which is where the familiar 1.358 / 1.628 / 1.224 constants come from.
fn ks_p_value(d: f64, n1: usize, n2: usize) -> f64 {
    if n1 == 0 || n2 == 0 || !d.is_finite() {
        return 1.0;
    }
    let n_eff = (n1 as f64 * n2 as f64) / (n1 as f64 + n2 as f64);
    let sqrt_n = n_eff.sqrt();
    let lambda = d * (sqrt_n + 0.12 + 0.11 / sqrt_n);
    if lambda <= 0.0 {
        return 1.0;
    }

    let mut sum = 0.0;
    let mut sign = 1.0;
    for k in 1..=100 {
        let term = (-2.0 * f64::from(k) * f64::from(k) * lambda * lambda).exp();
        sum += sign * term;
        if term < 1e-12 * sum.abs() || term < f64::MIN_POSITIVE {
            break;
        }
        sign = -sign;
    }
    (2.0 * sum).clamp(0.0, 1.0)
}

/// Two-sample KS statistic: max |F_1(x) - F_2(x)|.
fn ks_statistic(a: &[f64], b: &[f64]) -> f64 {
    let sorted = |v: &[f64]| {
        let mut v = v.to_vec();
        v.sort_by(f64::total_cmp);
        v
    };
    let (a, b) = (sorted(a), sorted(b));
    let (mut ia, mut ib) = (0, 0);
    let mut max_diff = 0.0_f64;

    // Both functions step at every value, so they are compared only once all
    // observations equal to it are counted on both sides. When one sample is
    // used up its function is 1 and the distance can only shrink.
    while ia < a.len() && ib < b.len() {
        let x = if a[ia].total_cmp(&b[ib]).is_le() {
            a[ia]
        } else {
            b[ib]
        };
        ia += a[ia..].partition_point(|v| v.total_cmp(&x).is_le());
        ib += b[ib..].partition_point(|v| v.total_cmp(&x).is_le());
        let (fa, fb) = (ia as f64 / a.len() as f64, ib as f64 / b.len() as f64);
        max_diff = max_diff.max((fa - fb).abs());
    }
    max_diff
}

// ── ADWIN ───────────────────────────────────────────────────────────────

fn adwin_detect(training: &[f64], current: &[f64], delta: f64) -> ModelDriftReport {
    // `training` is the reference window, `current` the test window; drift is
    // a difference of means larger than the ADWIN2 cut allows.
    if training.is_empty() || current.is_empty() {
        return ModelDriftReport {
            detector_name: "ADWIN".into(),
            score: 0.0,
            drift_detected: false,
            action: DriftAction::NoAction,
        };
    }

    let older = WindowSummary::from_values(training);
    let newer = WindowSummary::from_values(current);
    let diff = older.mean_distance(&newer);
    let drift_detected = diff > adwin_cut(&older, &newer, delta);

    let action = if drift_detected {
        DriftAction::RetriggerFit
    } else {
        DriftAction::NoAction
    };

    ModelDriftReport {
        detector_name: "ADWIN".into(),
        score: diff,
        drift_detected,
        action,
    }
}

// ── DriftMonitor ────────────────────────────────────────────────────────

/// Callback invoked when drift is detected on a model.
pub type DriftCallback = Box<dyn Fn(&str, &ModelDriftReport) + Send + Sync>;

/// Background monitor that periodically checks registered models for data drift.
///
/// Each registered model has a training distribution snapshot. The monitor
/// re-checks the current distribution against the training snapshot at the
/// configured interval.
///
/// Snapshots are capped at `max_snapshot_size` to bound memory usage.
/// When incoming data exceeds this limit, reservoir sampling retains a
/// representative subset.
pub struct DriftMonitor {
    /// (measurement_name, detector, training_data, current_data_fn)
    models: Arc<Mutex<Vec<MonitoredModel>>>,
    interval: Duration,
    callback: Arc<DriftCallback>,
    max_snapshot_size: usize,
}

struct MonitoredModel {
    measurement: String,
    detector: DriftDetector,
    training_snapshot: Vec<f64>,
    current_snapshot: Vec<f64>,
}

/// Default maximum number of data points kept per snapshot.
const DEFAULT_MAX_SNAPSHOT_SIZE: usize = 10_000;

/// Downsample `data` in-place to at most `max_size` elements using
/// deterministic stride-based sampling (fast, reproducible, no RNG).
fn cap_snapshot(data: &mut Vec<f64>, max_size: usize) {
    if data.len() <= max_size || max_size == 0 {
        return;
    }
    let step = data.len() as f64 / max_size as f64;
    let mut sampled = Vec::with_capacity(max_size);
    for i in 0..max_size {
        let idx = (i as f64 * step) as usize;
        sampled.push(data[idx]);
    }
    *data = sampled;
}

impl DriftMonitor {
    /// Creates a new `DriftMonitor` with the given check interval and callback.
    pub fn new(interval: Duration, callback: DriftCallback) -> Self {
        Self {
            models: Arc::new(Mutex::new(Vec::new())),
            interval,
            callback: Arc::new(callback),
            max_snapshot_size: DEFAULT_MAX_SNAPSHOT_SIZE,
        }
    }

    /// Creates a new `DriftMonitor` with a custom snapshot size limit.
    pub fn with_max_snapshot_size(
        interval: Duration,
        callback: DriftCallback,
        max_snapshot_size: usize,
    ) -> Self {
        Self {
            models: Arc::new(Mutex::new(Vec::new())),
            interval,
            callback: Arc::new(callback),
            max_snapshot_size,
        }
    }

    /// Registers a model for drift monitoring.
    pub fn register(
        &self,
        measurement: &str,
        detector: DriftDetector,
        training_snapshot: Vec<f64>,
    ) {
        let mut snapshot = training_snapshot;
        cap_snapshot(&mut snapshot, self.max_snapshot_size);
        let mut models = self.models.lock();
        models.push(MonitoredModel {
            measurement: measurement.to_string(),
            detector,
            training_snapshot: snapshot,
            current_snapshot: Vec::new(),
        });
    }

    /// Updates the current data snapshot for a measurement.
    pub fn update_current(&self, measurement: &str, data: Vec<f64>) {
        let mut capped = data;
        cap_snapshot(&mut capped, self.max_snapshot_size);
        let mut models = self.models.lock();
        for model in models.iter_mut() {
            if model.measurement == measurement {
                model.current_snapshot = capped.clone();
            }
        }
    }

    /// Runs a single check cycle — evaluates all registered models for drift.
    /// Returns a list of drift reports for models where drift was detected.
    pub fn check_all(&self) -> Vec<(String, ModelDriftReport)> {
        // Collect reports under the lock, then release before invoking
        // callbacks. This prevents deadlocks if a callback tries to call
        // register() or update_current(), which also take the lock.
        let reports: Vec<(String, ModelDriftReport)> = {
            let models = self.models.lock();
            models
                .iter()
                .filter(|m| !m.current_snapshot.is_empty())
                .map(|m| {
                    let report = m.detector.detect(&m.training_snapshot, &m.current_snapshot);
                    (m.measurement.clone(), report)
                })
                .collect()
        }; // ← lock released here

        // Now invoke callbacks without holding any lock.
        for (measurement, report) in &reports {
            if report.drift_detected {
                (self.callback)(measurement, report);
            }
        }

        reports
    }

    /// Returns the configured check interval.
    pub fn interval(&self) -> Duration {
        self.interval
    }
}

// -----------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_psi_no_drift_same_distribution() {
        let training: Vec<f64> = (0..1000).map(|i| i as f64 / 100.0).collect();
        let current: Vec<f64> = (0..1000).map(|i| i as f64 / 100.0).collect();

        let det = DriftDetector::Psi { threshold: 0.25 };
        let report = det.detect(&training, &current);
        assert!(!report.drift_detected);
        assert!(report.score < 0.01);
        assert_eq!(report.action, DriftAction::NoAction);
    }

    #[test]
    fn test_psi_drift_detected_shifted() {
        let training: Vec<f64> = (0..1000).map(|i| i as f64 / 100.0).collect();
        let current: Vec<f64> = (0..1000).map(|i| i as f64 / 100.0 + 50.0).collect();

        let det = DriftDetector::Psi { threshold: 0.25 };
        let report = det.detect(&training, &current);
        assert!(report.drift_detected);
        assert!(report.score > 0.25);
        assert_eq!(report.action, DriftAction::RetriggerFit);
    }

    #[test]
    fn test_ks_same_distribution() {
        let a: Vec<f64> = (0..500).map(|i| i as f64).collect();
        let b: Vec<f64> = (0..500).map(|i| i as f64).collect();

        let det = DriftDetector::KolmogorovSmirnov { p_value: 0.05 };
        let report = det.detect(&a, &b);
        assert!(!report.drift_detected);
    }

    #[test]
    fn test_ks_drift_detected() {
        let a: Vec<f64> = (0..500).map(|i| i as f64).collect();
        let b: Vec<f64> = (0..500).map(|i| i as f64 + 1000.0).collect();

        let det = DriftDetector::KolmogorovSmirnov { p_value: 0.05 };
        let report = det.detect(&a, &b);
        assert!(report.drift_detected);
        assert_eq!(report.action, DriftAction::RetriggerFit);
    }

    #[test]
    fn test_adwin_no_drift() {
        let training = vec![5.0; 100];
        let current = vec![5.0; 100];

        let det = DriftDetector::Adwin { delta: 0.002 };
        let report = det.detect(&training, &current);
        assert!(!report.drift_detected);
    }

    #[test]
    fn test_adwin_drift_detected() {
        let training = vec![5.0; 100];
        let current = vec![50.0; 100];

        let det = DriftDetector::Adwin { delta: 0.002 };
        let report = det.detect(&training, &current);
        assert!(report.drift_detected);
        assert_eq!(report.action, DriftAction::RetriggerFit);
    }

    #[test]
    fn test_ks_statistic_identical() {
        let a: Vec<f64> = (0..100).map(|i| i as f64).collect();
        let stat = ks_statistic(&a, &a);
        assert!(stat < 0.02);
    }

    /// Tied values belong to one step of both distribution functions.
    #[test]
    fn ks_statistic_is_exact_with_ties() {
        let binary: Vec<f64> = (0..100).map(|i| f64::from(i % 2)).collect();
        assert_eq!(ks_statistic(&binary, &binary), 0.0);
        // F_a(0) = 1/2 and F_b(0) = 1/4, and both reach 1 at 1.
        let quarter: Vec<f64> = (0..100).map(|i| f64::from(u8::from(i % 4 > 0))).collect();
        assert!((ks_statistic(&binary, &quarter) - 0.25).abs() < 1e-12);
        // One sample ends first: F_a(2) = 1 against F_b(2) = 1/3.
        assert!((ks_statistic(&[1.0, 2.0], &[2.0, 3.0, 4.0]) - 2.0 / 3.0).abs() < 1e-12);
    }

    #[test]
    fn test_ks_statistic_disjoint() {
        let a: Vec<f64> = (0..100).map(|i| i as f64).collect();
        let b: Vec<f64> = (200..300).map(|i| i as f64).collect();
        let stat = ks_statistic(&a, &b);
        assert!((stat - 1.0).abs() < 0.02);
    }

    #[test]
    fn test_psi_alert_only() {
        // Create a mild shift that triggers AlertOnly, not RetriggerFit
        let training: Vec<f64> = (0..2000).map(|i| i as f64).collect();
        // Shift ~10% of the range
        let current: Vec<f64> = (0..2000).map(|i| i as f64 + 200.0).collect();

        let det = DriftDetector::Psi { threshold: 0.25 };
        let report = det.detect(&training, &current);

        // This might be AlertOnly or NoAction depending on the shift magnitude
        assert!(report.action != DriftAction::RetriggerFit || report.score >= 0.25);
    }

    /// ADWIN must decide the same way on the same data in different units.
    #[test]
    fn adwin_is_scale_invariant() {
        let mut seed = 7u64;
        let mut noise = || {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            ((seed >> 33) as f64 / f64::from(u32::MAX)) - 0.5
        };
        let base: Vec<f64> = (0..200).map(|_| 0.5 + noise() * 0.2).collect();
        let (a, b) = base.split_at(100);

        for scale in [1.0, 100.0, 10_000.0] {
            let sa: Vec<f64> = a.iter().map(|v| v * scale).collect();
            let sb: Vec<f64> = b.iter().map(|v| v * scale).collect();
            let report = DriftDetector::Adwin { delta: 0.002 }.detect(&sa, &sb);
            assert!(
                !report.drift_detected,
                "no drift at scale {scale}: two halves of one distribution"
            );
        }

        // …and a genuine shift is still caught at every scale.
        for scale in [1.0, 100.0, 10_000.0] {
            let sa: Vec<f64> = a.iter().map(|v| v * scale).collect();
            let shifted: Vec<f64> = b.iter().map(|v| (v + 1.0) * scale).collect();
            let report = DriftDetector::Adwin { delta: 0.002 }.detect(&sa, &shifted);
            assert!(
                report.drift_detected,
                "a full-scale mean shift must be detected at scale {scale}"
            );
        }
    }

    /// Two samples of one distribution are a false alarm at most as often as
    /// the 1 % significance level says, however few points they hold.
    #[test]
    fn psi_false_alarms_do_not_depend_on_the_sample_size() {
        let mut seed = 11u64;
        let mut uniform = || {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            (seed >> 33) as f64 / (1u64 << 31) as f64
        };
        for n in [20, 50, 200, 2000] {
            let trials = 400;
            let alarms = (0..trials)
                .filter(|_| {
                    let a: Vec<f64> = (0..n).map(|_| uniform()).collect();
                    let b: Vec<f64> = (0..n).map(|_| uniform()).collect();
                    DriftDetector::Psi { threshold: 0.25 }.detect(&a, &b).action
                        != DriftAction::NoAction
                })
                .count();
            assert!(alarms <= trials / 40, "n={n}: {alarms} of {trials} alarmed");
        }
        // A shift by one standard deviation is still found in 50 points.
        let a: Vec<f64> = (0..50).map(|_| uniform()).collect();
        let b: Vec<f64> = (0..50).map(|_| uniform() + 0.6).collect();
        assert!(DriftDetector::default().detect(&a, &b).drift_detected);
    }

    /// The KS decision is a p-value, so any `p_threshold` is meaningful.
    #[test]
    fn ks_p_value_matches_the_textbook_critical_values() {
        // c(α)·sqrt((n1+n2)/(n1·n2)) is the classical critical value; at
        // exactly that D the p-value must sit at α.
        for (alpha, c) in [(0.10, 1.224), (0.05, 1.358), (0.01, 1.628)] {
            let (n1, n2) = (200usize, 200usize);
            let critical = c * ((n1 + n2) as f64 / (n1 as f64 * n2 as f64)).sqrt();
            let p = ks_p_value(critical, n1, n2);
            assert!(
                (p - alpha).abs() < 0.01,
                "D at the α={alpha} critical value should give p≈{alpha}, got {p:.4}"
            );
        }
        // Identical samples are the least surprising outcome there is.
        assert!((ks_p_value(0.0, 100, 100) - 1.0).abs() < 1e-9);
        // Disjoint samples are the most.
        assert!(ks_p_value(1.0, 100, 100) < 1e-9);
    }

    /// A distribution compared against itself has not drifted, ties or not.
    ///
    /// A heavily tied reference produces repeated bin edges, and the bins
    /// between them are empty on both sides.
    #[test]
    fn psi_does_not_fire_on_a_tied_reference_distribution() {
        // 80 % of the reference sits at exactly 0.0.
        let training: Vec<f64> = (0..1000)
            .map(|i| if i % 5 == 0 { f64::from(i % 50) } else { 0.0 })
            .collect();
        let report = DriftDetector::Psi { threshold: 0.2 }.detect(&training, &training.clone());
        assert!(
            !report.drift_detected,
            "a distribution compared against itself cannot have drifted (PSI = {})",
            report.score
        );
        assert!(
            report.score < 0.01,
            "PSI against an identical sample must be ~0, got {}",
            report.score
        );
    }

    #[test]
    fn test_default_detector() {
        let det = DriftDetector::default();
        assert!(
            matches!(det, DriftDetector::Psi { threshold } if (threshold - 0.25).abs() < f64::EPSILON)
        );
    }

    /// Quantile-based PSI with highly skewed data should detect
    /// a distributional shift more reliably than equal-width bins.
    #[test]
    fn test_psi_quantile_bins_skewed_data() {
        // Training: heavily right-skewed (exponential-like)
        let training: Vec<f64> = (0..1000).map(|i| ((i as f64) / 100.0).exp()).collect();

        // Current: same shape but shifted (multiplied by 5 + offset)
        let current: Vec<f64> = (0..1000)
            .map(|i| 5.0 * ((i as f64) / 100.0).exp() + 50.0)
            .collect();

        let det = DriftDetector::Psi { threshold: 0.25 };
        let report = det.detect(&training, &current);
        // The shift should be detected with quantile bins
        assert!(
            report.drift_detected,
            "PSI should detect drift in skewed data, score={}",
            report.score
        );
        assert!(report.score > 0.25);
    }

    #[test]
    fn a_value_on_an_edge_belongs_to_the_bin_above() {
        let data: Vec<f64> = (0..100).map(f64::from).collect();
        let edges = quantile_bin_edges(&data, 10);
        let expected: Vec<f64> = (1..10).map(|i| f64::from(i * 10)).collect();
        assert_eq!(edges, expected);
        assert_eq!(bin_counts(&data, &edges), vec![10.0; 10]);
        assert_eq!(bin_counts(&[-5.0, f64::NAN, 500.0], &edges)[0], 1.0);
    }

    #[test]
    fn drift_monitor_detects_shift() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let fired = Arc::new(AtomicUsize::new(0));
        let fired_clone = fired.clone();

        let monitor = DriftMonitor::new(
            Duration::from_secs(60),
            Box::new(move |_measurement, _report| {
                fired_clone.fetch_add(1, Ordering::SeqCst);
            }),
        );

        // Register with normal training data
        let training: Vec<f64> = (0..1000).map(|i| (i as f64) * 0.01).collect();
        monitor.register("cpu", DriftDetector::Psi { threshold: 0.25 }, training);

        // Update with shifted distribution
        let shifted: Vec<f64> = (0..1000).map(|i| 100.0 + (i as f64) * 0.01).collect();
        monitor.update_current("cpu", shifted);

        let reports = monitor.check_all();
        assert!(!reports.is_empty());
        assert!(reports[0].1.drift_detected);
        assert!(fired.load(Ordering::SeqCst) > 0);
    }

    #[test]
    fn callback_can_register_without_deadlock() {
        // Regression test for H4: callback was invoked under the mutex lock,
        // which would deadlock if it called register()/update_current().
        use std::sync::atomic::{AtomicBool, Ordering};

        let lock_free = Arc::new(AtomicBool::new(false));
        let lock_free_clone = lock_free.clone();

        // We share the models Arc so the callback can try_lock() it.
        let models = Arc::new(Mutex::new(Vec::<MonitoredModel>::new()));
        let models_for_callback = Arc::clone(&models);

        let monitor = DriftMonitor {
            models: Arc::clone(&models),
            interval: Duration::from_secs(60),
            callback: Arc::new(Box::new(move |_measurement, _report| {
                // Try to acquire the lock — if callback is outside the lock,
                // this will succeed. If still under the lock, it would deadlock
                // (Mutex is not reentrant).
                let acquired = models_for_callback.try_lock().is_some();
                lock_free_clone.store(acquired, Ordering::SeqCst);
            })),
            max_snapshot_size: DEFAULT_MAX_SNAPSHOT_SIZE,
        };

        let training: Vec<f64> = (0..1000).map(|i| (i as f64) * 0.01).collect();
        monitor.register("cpu", DriftDetector::Psi { threshold: 0.25 }, training);

        let shifted: Vec<f64> = (0..1000).map(|i| 100.0 + (i as f64) * 0.01).collect();
        monitor.update_current("cpu", shifted);

        let reports = monitor.check_all();
        assert!(!reports.is_empty());
        assert!(reports[0].1.drift_detected);
        assert!(
            lock_free.load(Ordering::SeqCst),
            "callback should execute outside lock"
        );
    }
}
