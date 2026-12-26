//! Temporal feature extraction functions for time-series data.
//!
//! All functions operate on `&[f64]` slices and return `Vec<f64>`,
//! using `f64::NAN` where values cannot be computed (e.g. boundary rows).

/// Lag: value `offset` rows earlier. Returns NAN for first `offset` rows.
///
/// When `offset >= values.len()`, all output values are NAN (the entire
/// series is shifted beyond the available data).
#[inline]
pub fn lag(values: &[f64], offset: usize) -> Vec<f64> {
    let n = values.len();
    let mut out = vec![f64::NAN; n];
    if offset < n {
        out[offset..n].copy_from_slice(&values[..(n - offset)]);
    }
    out
}

/// N-th order differencing.
///
/// `order = 1`: `diff[i] = values[i] - values[i-1]`.
/// `order = 2`: second-difference, etc.  Leading `order` elements are NAN.
pub fn diff(values: &[f64], order: usize) -> Vec<f64> {
    if order == 0 {
        return values.to_vec();
    }
    let mut prev = values.to_vec();
    for _ in 0..order {
        let mut cur = vec![f64::NAN; prev.len()];
        for i in 1..prev.len() {
            cur[i] = prev[i] - prev[i - 1];
        }
        prev = cur;
    }
    prev
}

/// Percentage change: `(values[i] - values[i-1]) / values[i-1]`.
/// First element is NAN.  Returns NAN when `values[i-1]` is zero.
pub fn pct_change(values: &[f64]) -> Vec<f64> {
    let n = values.len();
    let mut out = vec![f64::NAN; n];
    for i in 1..n {
        let prev = values[i - 1];
        out[i] = if prev.abs() < f64::EPSILON {
            f64::NAN
        } else {
            (values[i] - prev) / prev
        };
    }
    out
}

/// Mean and sum of squared deviations of the **non-NULL** values, by Welford.
///
/// Running sums of `x` and `x²` would lose every digit on a counter near 1e9
/// with a variance near 1. A NULL (NaN) is not an observation, which matches
/// `AVG(v) OVER (ROWS n PRECEDING)` in the same `SELECT`.
///
/// Values are only ever added and [merged](Window::merge), never removed:
/// taking a spike of 1e12 out again leaves its rounding error behind.
#[derive(Debug, Default, Clone, Copy)]
struct Moments {
    n: usize,
    mean: f64,
    m2: f64,
}

/// An aggregate that [`rolling`] can slide.
trait Window: Copy + Default {
    /// The input of one row.
    type Row: Copy;
    /// Take in one row.
    fn add(&mut self, row: Self::Row);
    /// The aggregate over the rows of both sides (Chan, Golub and LeVeque).
    fn merge(self, other: Self) -> Self;
}

impl Window for Moments {
    type Row = f64;

    fn add(&mut self, x: f64) {
        if !x.is_finite() {
            return;
        }
        self.n += 1;
        let d = x - self.mean;
        self.mean += d / self.n as f64;
        self.m2 += d * (x - self.mean);
    }

    fn merge(self, other: Self) -> Self {
        if self.n == 0 {
            return other;
        }
        if other.n == 0 {
            return self;
        }
        let n = self.n + other.n;
        let share = other.n as f64 / n as f64;
        let d = other.mean - self.mean;
        Self {
            n,
            mean: self.mean + d * share,
            m2: self.m2 + other.m2 + d * d * share * self.n as f64,
        }
    }
}

impl Moments {
    /// Mean, `NaN` with no observation.
    fn mean(&self) -> f64 {
        if self.n == 0 { f64::NAN } else { self.mean }
    }

    /// Sample standard deviation, `NaN` with fewer than two observations.
    fn sample_std(&self) -> f64 {
        if self.n < 2 {
            return f64::NAN;
        }
        (self.m2 / (self.n - 1) as f64).sqrt()
    }
}

/// `result` of every full trailing window of `window` rows; NAN before the
/// first one.
///
/// The rows are cut into blocks of `window`. A window is then a suffix of one
/// block and a prefix of the next, so it is one merge of two aggregates that
/// hold nothing but its own rows (van Herk, Gil and Werman). Three operations
/// a row whatever the window, and nothing is subtracted.
fn rolling<W: Window>(
    n: usize,
    window: usize,
    row: impl Fn(usize) -> W::Row,
    result: impl Fn(&W) -> f64,
) -> Vec<f64> {
    let mut out = vec![f64::NAN; n];
    if window == 0 || window > n {
        return out;
    }
    // `suffix[k]` covers rows `k..window` of the block before the current one.
    let mut suffix = vec![W::default(); window];
    for start in (0..n).step_by(window) {
        let mut prefix = W::default();
        for k in 0..window.min(n - start) {
            prefix.add(row(start + k));
            if k + 1 == window {
                out[start + k] = result(&prefix);
            } else if start > 0 {
                out[start + k] = result(&suffix[k + 1].merge(prefix));
            }
        }
        if start + window < n {
            let mut acc = W::default();
            for k in (0..window).rev() {
                acc.add(row(start + k));
                suffix[k] = acc;
            }
        }
    }
    out
}

/// Rolling arithmetic mean of the non-NULL values in a trailing window.
///
/// Outputs NAN for the first `window - 1` rows — there is no full window yet
/// — and thereafter the mean of whatever the window holds, which is NAN only
/// if the window holds nothing. `AVG(v) OVER (ROWS window - 1 PRECEDING)`
/// answers the same question with the same NULL rule.
#[must_use]
pub fn rolling_mean(values: &[f64], window: usize) -> Vec<f64> {
    rolling(values.len(), window, |i| values[i], Moments::mean)
}

/// Rolling sample standard deviation of the non-NULL values in a trailing
/// window.
///
/// Outputs NAN for the first `window - 1` rows and wherever the window holds
/// fewer than two values (including `window == 1`): one reading has no
/// measurable spread, which is what NULL says.
#[must_use]
pub fn rolling_std(values: &[f64], window: usize) -> Vec<f64> {
    rolling(values.len(), window, |i| values[i], Moments::sample_std)
}

/// Co-moments of the pairs where **both** sides are non-NULL —
/// pairwise-complete, as `PearsonCorrelation::compute` is over a whole
/// partition.
#[derive(Debug, Default, Clone, Copy)]
struct CoMoments {
    n: usize,
    mx: f64,
    my: f64,
    m2x: f64,
    m2y: f64,
    cxy: f64,
}

impl Window for CoMoments {
    type Row = (f64, f64);

    fn add(&mut self, (x, y): (f64, f64)) {
        if !x.is_finite() || !y.is_finite() {
            return;
        }
        self.n += 1;
        let nf = self.n as f64;
        let dx = x - self.mx;
        let dy = y - self.my;
        self.mx += dx / nf;
        self.my += dy / nf;
        self.m2x += dx * (x - self.mx);
        self.m2y += dy * (y - self.my);
        self.cxy += dx * (y - self.my);
    }

    fn merge(self, other: Self) -> Self {
        if self.n == 0 {
            return other;
        }
        if other.n == 0 {
            return self;
        }
        let n = self.n + other.n;
        let share = other.n as f64 / n as f64;
        let weight = share * self.n as f64;
        let dx = other.mx - self.mx;
        let dy = other.my - self.my;
        Self {
            n,
            mx: self.mx + dx * share,
            my: self.my + dy * share,
            m2x: self.m2x + other.m2x + dx * dx * weight,
            m2y: self.m2y + other.m2y + dy * dy * weight,
            cxy: self.cxy + other.cxy + dx * dy * weight,
        }
    }
}

impl CoMoments {
    /// Pearson correlation, `NaN` with fewer than two pairs or when either
    /// side has no spread — `0.0` there would assert "uncorrelated" where
    /// the truth is "there is nothing to correlate".
    fn correlation(&self) -> f64 {
        let denom = self.m2x.sqrt() * self.m2y.sqrt();
        if self.n < 2 || denom == 0.0 {
            return f64::NAN;
        }
        (self.cxy / denom).clamp(-1.0, 1.0)
    }
}

/// Rolling Pearson correlation over a trailing window, pairwise-complete.
///
/// Outputs NAN for the first `window - 1` rows and wherever the window holds
/// fewer than two complete pairs.
#[must_use]
pub fn rolling_corr(a: &[f64], b: &[f64], window: usize) -> Vec<f64> {
    rolling(
        a.len().min(b.len()),
        window,
        |i| (a[i], b[i]),
        CoMoments::correlation,
    )
}

/// Z-score normalisation against the partition's own mean and sample
/// standard deviation.
///
/// The statistics are taken over the non-NULL values; a NULL row stays NULL
/// without making the rest of the partition NULL. Returns all-NAN when fewer
/// than two values are present or the spread is zero. Uses the sample
/// standard deviation (`n-1`), consistent with `crate::compute::simd_std_dev`.
#[must_use]
pub fn zscore(values: &[f64]) -> Vec<f64> {
    let n = values.len();
    let mut m = Moments::default();
    values.iter().for_each(|&v| m.add(v));
    let std = m.sample_std();
    if !std.is_finite() || std == 0.0 {
        return vec![f64::NAN; n];
    }
    values
        .iter()
        .map(|v| {
            if v.is_finite() {
                (v - m.mean) / std
            } else {
                f64::NAN
            }
        })
        .collect()
}

/// Exponentially weighted mean with smoothing factor `alpha ∈ (0, 1]`.
///
/// `ewm[i] = alpha * values[i] + (1 - alpha) * ewm[i-1]`, seeded with the
/// first non-NULL value. A NULL contributes no observation: the state carries
/// across it unchanged and is what the row reports, as `rolling_mean` does.
///
/// Matches pandas' `ewm(alpha=…, adjust=False, ignore_na=True).mean()`.
#[must_use]
pub fn ewm(values: &[f64], alpha: f64) -> Vec<f64> {
    let n = values.len();
    let alpha = alpha.clamp(f64::EPSILON, 1.0);
    let mut out = vec![f64::NAN; n];
    let mut state: Option<f64> = None;
    for i in 0..n {
        let v = values[i];
        if v.is_finite() {
            state = Some(match state {
                None => v,
                Some(prev) => alpha * v + (1.0 - alpha) * prev,
            });
        }
        // Before the first sample there is no state and the row is NULL;
        // after it, a NULL row reports the state unchanged.
        if let Some(cur) = state {
            out[i] = cur;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx(a: f64, b: f64, eps: f64) -> bool {
        if a.is_nan() && b.is_nan() {
            return true;
        }
        (a - b).abs() < eps
    }

    #[test]
    fn test_lag_basic() {
        let v = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let l = lag(&v, 2);
        assert!(l[0].is_nan());
        assert!(l[1].is_nan());
        assert_eq!(l[2], 1.0);
        assert_eq!(l[3], 2.0);
        assert_eq!(l[4], 3.0);
    }

    #[test]
    fn test_lag_zero_offset() {
        let v = vec![10.0, 20.0];
        let l = lag(&v, 0);
        assert_eq!(l, v);
    }

    #[test]
    fn test_diff_order_1() {
        let v = vec![1.0, 3.0, 6.0, 10.0];
        let d = diff(&v, 1);
        assert!(d[0].is_nan());
        assert_eq!(d[1], 2.0);
        assert_eq!(d[2], 3.0);
        assert_eq!(d[3], 4.0);
    }

    #[test]
    fn test_diff_order_2() {
        let v = vec![1.0, 3.0, 6.0, 10.0, 15.0];
        let d = diff(&v, 2);
        assert!(d[0].is_nan());
        assert!(d[1].is_nan());
        assert_eq!(d[2], 1.0); // second-difference of quadratic-like
        assert_eq!(d[3], 1.0);
        assert_eq!(d[4], 1.0);
    }

    #[test]
    fn test_diff_order_0() {
        let v = vec![1.0, 2.0, 3.0];
        assert_eq!(diff(&v, 0), v);
    }

    #[test]
    fn test_pct_change() {
        let v = vec![100.0, 110.0, 99.0];
        let p = pct_change(&v);
        assert!(p[0].is_nan());
        assert!(approx(p[1], 0.1, 1e-9));
        assert!(approx(p[2], -0.1, 1e-9));
    }

    #[test]
    fn test_pct_change_zero_denominator() {
        let v = vec![0.0, 5.0];
        let p = pct_change(&v);
        assert!(p[1].is_nan());
    }

    #[test]
    fn test_rolling_std() {
        let v = vec![2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0];
        let r = rolling_std(&v, 3);
        assert!(r[0].is_nan());
        assert!(r[1].is_nan());
        // std({2,4,4}) = sqrt(((2-10/3)^2+(4-10/3)^2+(4-10/3)^2)/2)
        let expected: f64 = ((2.0_f64 - 10.0 / 3.0).powi(2)
            + (4.0_f64 - 10.0 / 3.0).powi(2)
            + (4.0_f64 - 10.0 / 3.0).powi(2))
            / 2.0;
        assert!(approx(r[2], expected.sqrt(), 1e-9));
    }

    /// A window that holds no spike answers as if there had never been one,
    /// at every row and for every block alignment.
    #[test]
    fn a_spike_leaves_no_trace_in_later_windows() {
        let wave = |i: usize| (i * 7 % 11) as f64 * 0.1;
        let clean: Vec<f64> = (0..200).map(wave).collect();
        let other: Vec<f64> = (0..200).map(|i| (i * 5 % 13) as f64 * 0.1).collect();
        for window in [2, 3, 7, 10, 64] {
            for at in [0, 9, 20, 77] {
                let mut spiked = clean.clone();
                spiked[at] = 1e15;
                let after = at + window;
                assert_eq!(
                    rolling_mean(&spiked, window)[after..],
                    rolling_mean(&clean, window)[after..]
                );
                assert_eq!(
                    rolling_std(&spiked, window)[after..],
                    rolling_std(&clean, window)[after..]
                );
                assert_eq!(
                    rolling_corr(&spiked, &other, window)[after..],
                    rolling_corr(&clean, &other, window)[after..]
                );
            }
        }
    }

    /// Every window equals the same aggregate computed on its own.
    #[test]
    fn rolling_matches_each_window_computed_alone() {
        let v: Vec<f64> = (0..97)
            .map(|i| match i % 9 {
                4 => f64::NAN,
                _ => 1e9 + (i * 7 % 11) as f64,
            })
            .collect();
        for window in [1, 2, 5, 32, 96, 97] {
            let std = rolling_std(&v, window);
            let mean = rolling_mean(&v, window);
            for end in 0..v.len() {
                if end + 1 < window {
                    assert!(mean[end].is_nan() && std[end].is_nan());
                    continue;
                }
                let w: Vec<f64> = v[end + 1 - window..=end]
                    .iter()
                    .copied()
                    .filter(|x| x.is_finite())
                    .collect();
                let n = w.len() as f64;
                let m = w.iter().map(|x| x - 1e9).sum::<f64>() / n;
                let s = (w.iter().map(|x| (x - 1e9 - m).powi(2)).sum::<f64>() / (n - 1.0)).sqrt();
                if w.is_empty() {
                    assert!(mean[end].is_nan());
                } else {
                    assert!((mean[end] - 1e9 - m).abs() < 1e-5);
                }
                if w.len() < 2 {
                    assert!(std[end].is_nan());
                } else {
                    assert!((std[end] - s).abs() < 1e-6, "{window} {end}");
                }
            }
        }
    }

    /// The unit a series is recorded in does not decide whether it has spread.
    #[test]
    fn small_units_are_not_constant() {
        let v: Vec<f64> = (0..50).map(|i| (i * 7 % 11) as f64).collect();
        let tiny: Vec<f64> = v.iter().map(|x| x * 1e-20).collect();
        for (a, b) in [
            (zscore(&v), zscore(&tiny)),
            (rolling_corr(&v, &v, 5), rolling_corr(&tiny, &tiny, 5)),
        ] {
            for (x, y) in a.iter().zip(&b) {
                assert!(
                    (x - y).abs() < 1e-9 || (x.is_nan() && y.is_nan()),
                    "{x} {y}"
                );
            }
        }
        assert!(
            rolling_corr(&[0.1; 9], &v[..9], 4)
                .iter()
                .all(|c| c.is_nan())
        );
        assert!(zscore(&[0.1; 9]).iter().all(|z| z.is_nan()));
    }

    #[test]
    fn test_rolling_std_window_one() {
        // A sample standard deviation of one observation divides by `n - 1 = 0`:
        // undefined, not zero — as pandas' `.rolling(1).std()` and
        // `numpy.std(ddof=1)` answer.
        let v = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let r = rolling_std(&v, 1);
        assert_eq!(r.len(), v.len());
        for val in &r {
            assert!(
                val.is_nan(),
                "rolling_std with window=1 is undefined, got {val}"
            );
        }
    }

    #[test]
    fn test_rolling_corr_perfect() {
        let a = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let b = vec![2.0, 4.0, 6.0, 8.0, 10.0];
        let r = rolling_corr(&a, &b, 3);
        assert!(r[0].is_nan());
        assert!(r[1].is_nan());
        for &v in &r[2..] {
            assert!(approx(v, 1.0, 1e-9));
        }
    }

    #[test]
    fn test_rolling_corr_negative() {
        let a = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let b = vec![5.0, 4.0, 3.0, 2.0, 1.0];
        let r = rolling_corr(&a, &b, 3);
        for &v in &r[2..] {
            assert!(approx(v, -1.0, 1e-9));
        }
    }

    #[test]
    fn test_zscore() {
        let v = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let z = zscore(&v);
        assert_eq!(z.len(), 5);
        // mean=3, sample_std=sqrt(2.5) (Bessel's correction: variance=10/4=2.5)
        let std_dev = 2.5_f64.sqrt();
        assert!(approx(z[0], -2.0 / std_dev, 1e-9));
        assert!(approx(z[2], 0.0, 1e-9));
        assert!(approx(z[4], 2.0 / std_dev, 1e-9));
    }

    #[test]
    fn test_zscore_constant() {
        let v = vec![5.0, 5.0, 5.0];
        let z = zscore(&v);
        assert!(z.iter().all(|v| v.is_nan()));
    }

    #[test]
    fn test_ewm() {
        let v = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let e = ewm(&v, 0.5);
        assert_eq!(e[0], 1.0);
        assert!(approx(e[1], 1.5, 1e-9)); // 0.5*2 + 0.5*1
        assert!(approx(e[2], 2.25, 1e-9)); // 0.5*3 + 0.5*1.5
    }

    #[test]
    fn test_ewm_alpha_one() {
        let v = vec![1.0, 10.0, 100.0];
        let e = ewm(&v, 1.0);
        // alpha=1 means no smoothing — just pass-through
        assert_eq!(e, v);
    }

    #[test]
    fn test_ewm_empty() {
        let e = ewm(&[], 0.5);
        assert!(e.is_empty());
    }
}
