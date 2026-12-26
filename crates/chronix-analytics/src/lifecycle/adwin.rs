//! ADWIN (ADaptive WINdowing) streaming change detection.
//!
//! Implements the algorithm from Bifet & Gavaldà (2007) with
//! exponential histogram compression, providing:
//!
//! - O(log W) amortised cost per observation
//! - O(log W) memory
//! - Automatic window shrinking when concept drift is detected
//!
//! # Example
//!
//! ```no_run
//! use chronix_analytics::lifecycle::adwin::Adwin;
//!
//! let mut adwin = Adwin::new(0.002);
//!
//! // Stable phase — no drift expected.
//! for _ in 0..200 {
//!     assert!(!adwin.add(5.0));
//! }
//!
//! // Sudden shift — drift should be detected.
//! let mut detected = false;
//! for _ in 0..50 {
//!     if adwin.add(15.0) {
//!         detected = true;
//!         break;
//!     }
//! }
//! assert!(detected, "ADWIN should detect mean shift from 5 to 15");
//! ```

/// Maximum number of buckets per row in the exponential histogram.
/// More buckets per row → finer granularity but more memory.
const MAX_BUCKETS_PER_ROW: usize = 5;

/// Fewest observations on either side of a cut that is tested.
const MIN_SIDE: usize = 5;

/// Count, mean, spread and range of a set of observations.
///
/// Merging two summaries gives the summary of their union, so the statistics
/// of any part of a window come from additions alone and keep their precision
/// when the values sit on a large offset.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WindowSummary {
    count: usize,
    mean: f64,
    /// Sum of squared deviations from `mean`.
    m2: f64,
    min: f64,
    max: f64,
}

impl WindowSummary {
    const EMPTY: Self = Self {
        count: 0,
        mean: 0.0,
        m2: 0.0,
        min: f64::INFINITY,
        max: f64::NEG_INFINITY,
    };

    fn of(value: f64) -> Self {
        Self {
            count: 1,
            mean: value,
            m2: 0.0,
            min: value,
            max: value,
        }
    }

    pub(crate) fn from_values(values: &[f64]) -> Self {
        values
            .iter()
            .fold(Self::EMPTY, |acc, &v| acc.merge(&Self::of(v)))
    }

    fn merge(&self, other: &Self) -> Self {
        let count = self.count + other.count;
        if count == 0 {
            return Self::EMPTY;
        }
        let share = other.count as f64 / count as f64;
        let delta = other.mean - self.mean;
        Self {
            count,
            mean: delta.mul_add(share, self.mean),
            m2: self.m2 + other.m2 + delta * delta * self.count as f64 * share,
            min: self.min.min(other.min),
            max: self.max.max(other.max),
        }
    }

    fn variance(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.m2 / self.count as f64
        }
    }

    pub(crate) fn mean_distance(&self, other: &Self) -> f64 {
        (self.mean - other.mean).abs()
    }
}

/// The ADWIN2 cut threshold of Bifet & Gavaldà, *Learning from Time-Changing
/// Data with Adaptive Windowing*, SDM 2007, §3.2:
///
/// ```text
/// m  = 1 / (1/n0 + 1/n1)          harmonic mean of the two window sizes
/// δ' = δ / n                       shared over the n cut points
/// ε  = sqrt( (2/m)·σ²_W·ln(2/δ') ) + (2/(3m))·R·ln(2/δ')
/// ```
///
/// `σ²_W` and `R` are the variance and range of both windows together. The
/// paper states the bound for values in `[0, 1]`; `R` carries it to any unit.
/// A mean difference strictly above the threshold is drift.
pub(crate) fn adwin_cut(older: &WindowSummary, newer: &WindowSummary, delta: f64) -> f64 {
    let all = older.merge(newer);
    let inverse_m = 1.0 / older.count as f64 + 1.0 / newer.count as f64;
    let delta_prime = (delta / all.count as f64).clamp(f64::MIN_POSITIVE, 1.0);
    let ln_term = (2.0 / delta_prime).ln();
    (2.0 * inverse_m * all.variance() * ln_term).sqrt()
        + 2.0 / 3.0 * inverse_m * (all.max - all.min) * ln_term
}

/// ADWIN streaming change detector.
///
/// Maintains a variable-length window of recent observations using an
/// exponential histogram.  After each [`add`](Self::add) call the
/// algorithm checks whether any sub-window split shows a statistically
/// significant mean difference (the ADWIN2 bound at confidence `1 - δ`).
/// If so it shrinks the window to the more recent portion and reports
/// drift.
///
/// # Parameters
///
/// - `delta` — confidence parameter (smaller = fewer false positives,
///   slower reaction).  Typical value: 0.002.
#[derive(Debug, Clone)]
pub struct Adwin {
    /// Confidence parameter δ.
    delta: f64,
    /// Exponential histogram: `rows[i]` contains buckets of size `2^i`,
    /// oldest first.
    rows: Vec<Vec<WindowSummary>>,
}

impl Adwin {
    /// Create a new ADWIN detector with the given confidence parameter.
    ///
    /// Lower `delta` values make the detector less sensitive (fewer false
    /// positives).  `0.002` is a common choice.
    #[must_use]
    pub fn new(delta: f64) -> Self {
        Self {
            delta: delta.max(1e-15),
            rows: Vec::new(),
        }
    }

    /// Add a new observation and check for drift.
    ///
    /// Returns `true` if drift is detected (the window was shrunk).
    ///
    /// Non-finite values (`NaN`, `±Inf`) are rejected and the method returns
    /// `false` without modifying the window: one of them would leave the mean
    /// and variance undefined for as long as it stayed inside.
    pub fn add(&mut self, value: f64) -> bool {
        if !value.is_finite() {
            return false;
        }

        if self.rows.is_empty() {
            self.rows.push(Vec::new());
        }
        self.rows[0].push(WindowSummary::of(value));
        self.compress();
        self.detect_drift()
    }

    /// Current window mean, `0.0` when the window is empty.
    #[must_use]
    pub fn mean(&self) -> f64 {
        self.window().mean
    }

    /// Current window size (number of observations).
    #[must_use]
    pub fn window_size(&self) -> usize {
        self.rows.iter().flatten().map(|b| b.count).sum()
    }

    /// Current estimated standard deviation of the window.
    #[must_use]
    pub fn std_dev(&self) -> f64 {
        self.window().variance().sqrt()
    }

    /// Reset the detector to its initial state.
    pub fn reset(&mut self) {
        self.rows.clear();
    }

    // ── Internals ──────────────────────────────────────────────────

    fn window(&self) -> WindowSummary {
        self.rows
            .iter()
            .flatten()
            .fold(WindowSummary::EMPTY, |acc, b| acc.merge(b))
    }

    /// Merge the two oldest buckets of every overfull row into the next row.
    fn compress(&mut self) {
        for i in 0..self.rows.len() {
            if self.rows[i].len() > MAX_BUCKETS_PER_ROW + 1 {
                let merged = self.rows[i][0].merge(&self.rows[i][1]);
                self.rows[i].drain(..2);
                if i + 1 >= self.rows.len() {
                    self.rows.push(Vec::new());
                }
                self.rows[i + 1].push(merged);
            }
        }
    }

    /// Test every bucket boundary, oldest first, and drop everything older
    /// than the first one where the two sides disagree.
    fn detect_drift(&mut self) -> bool {
        let buckets: Vec<WindowSummary> = self.rows.iter().rev().flatten().copied().collect();
        // `newer[k]` summarises the buckets after the first `k`.
        let mut newer = vec![WindowSummary::EMPTY; buckets.len() + 1];
        for k in (0..buckets.len()).rev() {
            newer[k] = buckets[k].merge(&newer[k + 1]);
        }

        let mut older = WindowSummary::EMPTY;
        for (k, bucket) in buckets.iter().enumerate() {
            older = older.merge(bucket);
            let rest = &newer[k + 1];
            if older.count < MIN_SIDE || rest.count < MIN_SIDE {
                continue;
            }
            if older.mean_distance(rest) > adwin_cut(&older, rest, self.delta) {
                self.remove_oldest(k + 1);
                return true;
            }
        }
        false
    }

    fn remove_oldest(&mut self, mut buckets: usize) {
        for row in self.rows.iter_mut().rev() {
            let n = buckets.min(row.len());
            row.drain(..n);
            buckets -= n;
        }
        while self.rows.last().is_some_and(Vec::is_empty) {
            self.rows.pop();
        }
    }
}

// ── Tests ──────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_drift_on_stable_stream() {
        let mut adwin = Adwin::new(0.002);
        for i in 0..500 {
            let v = 10.0 + 0.1 * ((i * 7 + 3) % 11) as f64;
            assert!(!adwin.add(v), "unexpected drift at step {i}");
        }
        assert!(adwin.window_size() > 400);
    }

    /// The unit a series is recorded in, and the offset it sits on, do not
    /// change when its shift is found.
    #[test]
    fn detection_does_not_depend_on_the_unit() {
        let detected_at = |scale: f64, offset: f64| {
            let mut adwin = Adwin::new(0.002);
            (0..600).position(|i| {
                let noise = f64::from((i * 7 + 3) % 11) / 11.0;
                let level = if i < 300 { 0.0 } else { 1.0 };
                adwin.add(offset + scale * (level + noise))
            })
        };
        let at = detected_at(1.0, 0.0);
        assert!(at.is_some_and(|i| (300..340).contains(&i)), "{at:?}");
        assert_eq!(detected_at(1024.0, 0.0), at);
        assert_eq!(detected_at(1e3, 0.0), at);
        assert_eq!(detected_at(1e-3, 0.0), at);
        assert_eq!(detected_at(1.0, 1e9), at);
    }

    #[test]
    fn detects_mean_shift() {
        let mut adwin = Adwin::new(0.002);
        for _ in 0..300 {
            adwin.add(5.0);
        }
        let mut detected = false;
        for _ in 0..100 {
            if adwin.add(50.0) {
                detected = true;
                break;
            }
        }
        assert!(detected, "should detect shift from 5 to 50");
    }

    #[test]
    fn window_shrinks_after_drift() {
        let mut adwin = Adwin::new(0.002);
        for _ in 0..300 {
            adwin.add(0.0);
        }
        let size_before = adwin.window_size();

        // Introduce drift.
        for _ in 0..200 {
            adwin.add(100.0);
        }
        // The old data should have been dropped.
        assert!(
            adwin.window_size() < size_before,
            "window should shrink: was {size_before}, now {}",
            adwin.window_size()
        );
    }

    #[test]
    fn mean_tracks_current_distribution() {
        let mut adwin = Adwin::new(0.002);
        for _ in 0..500 {
            adwin.add(10.0);
        }
        assert!((adwin.mean() - 10.0).abs() < 0.01);

        // Shift distribution.
        for _ in 0..500 {
            adwin.add(20.0);
        }
        // Mean should be close to 20 since old data was dropped.
        assert!(
            adwin.mean() > 15.0,
            "mean after shift should be near 20, got {}",
            adwin.mean()
        );
    }

    #[test]
    fn reset_clears_state() {
        let mut adwin = Adwin::new(0.002);
        for _ in 0..100 {
            adwin.add(5.0);
        }
        adwin.reset();
        assert_eq!(adwin.window_size(), 0);
        assert_eq!(adwin.mean(), 0.0);
    }

    #[test]
    fn lower_delta_is_less_sensitive() {
        // More conservative (lower delta) should need more evidence.
        let mut adwin_sensitive = Adwin::new(0.5);
        let mut adwin_conservative = Adwin::new(0.0001);

        let mut sensitive_detected_at = None;
        let mut conservative_detected_at = None;

        for _ in 0..200 {
            adwin_sensitive.add(1.0);
            adwin_conservative.add(1.0);
        }

        for i in 0..200 {
            if sensitive_detected_at.is_none() && adwin_sensitive.add(5.0) {
                sensitive_detected_at = Some(i);
            } else if sensitive_detected_at.is_some() {
                adwin_sensitive.add(5.0);
            }
            if conservative_detected_at.is_none() && adwin_conservative.add(5.0) {
                conservative_detected_at = Some(i);
            } else if conservative_detected_at.is_some() {
                adwin_conservative.add(5.0);
            }
        }

        if let (Some(s), Some(c)) = (sensitive_detected_at, conservative_detected_at) {
            assert!(
                s <= c,
                "sensitive (δ=0.5) detected at {s}, conservative (δ=0.0001) at {c}"
            );
        }
    }

    #[test]
    fn std_dev_reasonable() {
        let mut adwin = Adwin::new(0.002);
        for i in 0..1000 {
            adwin.add((i % 10) as f64);
        }
        let sd = adwin.std_dev();
        assert!(sd > 0.0 && sd < 5.0, "std_dev = {sd}");
    }

    #[test]
    fn gradual_drift_eventually_detected() {
        let mut adwin = Adwin::new(0.01);
        // Start with baseline.
        for _ in 0..200 {
            adwin.add(0.0);
        }
        // Gradual increase.
        let mut detected = false;
        for i in 0..2000 {
            let v = i as f64 * 0.1;
            if adwin.add(v) {
                detected = true;
                break;
            }
        }
        assert!(detected, "should detect gradual drift");
    }

    #[test]
    fn nan_rejected_without_poisoning() {
        let mut adwin = Adwin::new(0.002);
        for _ in 0..50 {
            adwin.add(1.0);
        }
        let mean_before = adwin.mean();

        // NaN must be rejected.
        assert!(!adwin.add(f64::NAN));
        assert_eq!(adwin.mean(), mean_before);
        assert_eq!(adwin.window_size(), 50);
    }

    #[test]
    fn infinity_rejected() {
        let mut adwin = Adwin::new(0.002);
        assert!(!adwin.add(f64::INFINITY));
        assert!(!adwin.add(f64::NEG_INFINITY));
        assert_eq!(adwin.window_size(), 0);
    }
}
