//! Multi-series context: time-aligned columnar matrix of multiple series.

use crate::multivariate::error::MultivariateError;

/// Column-major matrix for aligned multi-series data.
///
/// Layout: `data[series_idx][time_idx]` — each inner Vec is one series.
#[derive(Debug, Clone)]
pub struct ColumnarMatrix {
    /// One row per series, contiguous for SIMD-friendly access.
    pub data: Vec<Vec<f64>>,
    /// Common aligned timestamps.
    pub timestamps: Vec<i64>,
    /// Series identifiers (measurement + tags).
    pub series_ids: Vec<String>,
}

impl ColumnarMatrix {
    /// Number of series (columns in the conceptual layout).
    pub fn n_series(&self) -> usize {
        self.data.len()
    }

    /// Number of time points.
    pub fn n_timestamps(&self) -> usize {
        self.timestamps.len()
    }

    /// Get a single series by index.
    pub fn series(&self, idx: usize) -> Option<&[f64]> {
        self.data.get(idx).map(std::vec::Vec::as_slice)
    }

    /// Get a single series by name.
    pub fn series_by_name(&self, name: &str) -> Option<&[f64]> {
        self.series_ids
            .iter()
            .position(|s| s == name)
            .and_then(|idx| self.series(idx))
    }
}

/// Time-aligned context for multi-series analysis.
///
/// Constructed by providing raw per-series data possibly at different sampling
/// rates; the context resamples and aligns them to a common timeline.
#[derive(Debug, Clone)]
pub struct MultiSeriesContext {
    /// Aligned columnar data matrix.
    pub matrix: ColumnarMatrix,
}

impl MultiSeriesContext {
    /// Builds a context from individual series data.
    ///
    /// Each entry in `series` is (id, timestamps, values), in time order.
    /// Every series is linearly interpolated onto one grid, spaced by the
    /// finest interval found in any of them and spanning the time that all of
    /// them cover: outside it a row would have no value for some series.
    /// Non-finite values are treated as missing samples.
    ///
    /// `max_points` overrides the default resampling cap (1 000 000). Pass
    /// `None` to use the default.
    pub fn build(
        series: Vec<(String, Vec<i64>, Vec<f64>)>,
        max_series: Option<usize>,
    ) -> Result<Self, MultivariateError> {
        Self::build_with_max_points(series, max_series, None)
    }

    /// Like [`build`](Self::build) but with a configurable resampling cap.
    ///
    /// # Errors
    ///
    /// Fails if there are no series or too many, if a series has a different
    /// number of timestamps and values or no finite value, if the series have
    /// no time in common, or if the grid would exceed the cap.
    pub fn build_with_max_points(
        series: Vec<(String, Vec<i64>, Vec<f64>)>,
        max_series: Option<usize>,
        max_points: Option<usize>,
    ) -> Result<Self, MultivariateError> {
        if series.is_empty() {
            return Err(MultivariateError::InsufficientData { min: 1, got: 0 });
        }
        let max = max_series.unwrap_or(100);
        if series.len() > max {
            return Err(MultivariateError::InvalidParameter(format!(
                "too many series: {} > max {}",
                series.len(),
                max
            )));
        }

        let mut samples = Vec::with_capacity(series.len());
        let mut start = i64::MIN;
        let mut end = i64::MAX;
        let mut finest_interval = i64::MAX;
        for (id, ts, vals) in series {
            if ts.len() != vals.len() {
                return Err(MultivariateError::DimensionMismatch {
                    expected: ts.len(),
                    got: vals.len(),
                });
            }
            let (ts, vals): (Vec<i64>, Vec<f64>) = ts
                .into_iter()
                .zip(vals)
                .filter(|(_, v)| v.is_finite())
                .unzip();
            let (Some(&first), Some(&last)) = (ts.first(), ts.last()) else {
                return Err(MultivariateError::InvalidParameter(format!(
                    "series '{id}' has no finite value"
                )));
            };
            start = start.max(first);
            end = end.min(last);
            for w in ts.windows(2) {
                let delta = w[1] - w[0];
                if delta > 0 {
                    finest_interval = finest_interval.min(delta);
                }
            }
            samples.push((id, ts, vals));
        }
        if start > end {
            return Err(MultivariateError::InvalidParameter(
                "the series have no time range in common".into(),
            ));
        }
        if finest_interval == i64::MAX {
            finest_interval = 1_000_000_000; // every series is a single sample
        }

        // Build common timeline
        let n_points = ((end - start) / finest_interval + 1) as usize;
        // Reject instead of silently truncating at the safety cap.
        // The cap is configurable; defaults to 1M if not specified.
        const DEFAULT_MAX_POINTS: usize = 1_000_000;
        let cap = max_points.unwrap_or(DEFAULT_MAX_POINTS);
        if n_points > cap {
            return Err(MultivariateError::InvalidParameter(format!(
                "resampled timeline would produce {n_points} points (max {cap}); \
                 reduce the time range or increase the sampling interval"
            )));
        }
        let timestamps: Vec<i64> = (0..n_points)
            .map(|i| start + i as i64 * finest_interval)
            .collect();

        let (series_ids, data) = samples
            .into_iter()
            .map(|(id, ts, vals)| {
                let aligned = linear_interpolate(&ts, &vals, &timestamps);
                (id, aligned)
            })
            .unzip();

        Ok(Self {
            matrix: ColumnarMatrix {
                data,
                timestamps,
                series_ids,
            },
        })
    }
}

/// Linear interpolation of `(ts, vals)` at each of `target_ts`, which are
/// ascending and lie within the range of `ts`.
fn linear_interpolate(ts: &[i64], vals: &[f64], target_ts: &[i64]) -> Vec<f64> {
    let mut j = 0;
    target_ts
        .iter()
        .map(|&t| {
            while j + 1 < ts.len() && ts[j + 1] <= t {
                j += 1;
            }
            if j + 1 >= ts.len() || ts[j] == t {
                return vals[j];
            }
            let frac = (t - ts[j]) as f64 / (ts[j + 1] - ts[j]) as f64;
            frac.mul_add(vals[j + 1] - vals[j], vals[j])
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_aligned_context() {
        let s1 = (
            "cpu".to_string(),
            vec![0, 1_000_000_000, 2_000_000_000],
            vec![10.0, 20.0, 30.0],
        );
        let s2 = (
            "mem".to_string(),
            vec![0, 2_000_000_000],
            vec![100.0, 200.0],
        );
        let ctx = MultiSeriesContext::build(vec![s1, s2], None).unwrap();
        assert_eq!(ctx.matrix.n_series(), 2);
        assert!(ctx.matrix.n_timestamps() >= 2);
    }

    /// Only the interval every series covers has a value for each of them.
    #[test]
    fn the_grid_is_the_interval_all_series_cover() {
        let line = |from: i64, to: i64| -> (Vec<i64>, Vec<f64>) {
            (from..=to).map(|t| (t, t as f64 * 2.0)).unzip()
        };
        let (ta, a) = line(0, 10);
        let (tb, b) = line(4, 20);
        let ctx = MultiSeriesContext::build(vec![("a".into(), ta, a), ("b".into(), tb, b)], None)
            .unwrap();
        assert_eq!(ctx.matrix.timestamps, (4..=10).collect::<Vec<i64>>());
        for series in &ctx.matrix.data {
            assert_eq!(
                *series,
                (4..=10).map(|t| t as f64 * 2.0).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn series_that_never_overlap_are_refused() {
        let series = vec![
            ("a".to_string(), vec![0, 1, 2], vec![1.0; 3]),
            ("b".to_string(), vec![10, 11], vec![1.0; 2]),
        ];
        assert!(MultiSeriesContext::build(series, None).is_err());
        let empty = vec![
            ("a".to_string(), vec![0, 1, 2], vec![1.0; 3]),
            ("b".to_string(), vec![], vec![]),
        ];
        assert!(MultiSeriesContext::build(empty, None).is_err());
    }

    #[test]
    fn a_missing_sample_is_interpolated_over() {
        let series = vec![
            (
                "a".to_string(),
                vec![0, 1, 2, 3],
                vec![0.0, f64::NAN, 4.0, 6.0],
            ),
            ("b".to_string(), vec![0, 1, 2, 3], vec![1.0; 4]),
        ];
        let ctx = MultiSeriesContext::build(series, None).unwrap();
        assert_eq!(ctx.matrix.data[0], vec![0.0, 2.0, 4.0, 6.0]);
    }

    #[test]
    fn a_series_with_more_timestamps_than_values_is_refused() {
        let series = vec![("a".to_string(), vec![0, 1, 2], vec![1.0])];
        assert!(MultiSeriesContext::build(series, None).is_err());
    }

    #[test]
    fn series_by_name() {
        let s1 = ("cpu".to_string(), vec![0, 1_000_000_000], vec![10.0, 20.0]);
        let ctx = MultiSeriesContext::build(vec![s1], None).unwrap();
        assert!(ctx.matrix.series_by_name("cpu").is_some());
        assert!(ctx.matrix.series_by_name("missing").is_none());
    }

    #[test]
    fn too_many_series() {
        let series: Vec<_> = (0..200)
            .map(|i| (format!("s{i}"), vec![0i64, 1], vec![0.0, 1.0]))
            .collect();
        assert!(MultiSeriesContext::build(series, Some(100)).is_err());
    }

    #[test]
    fn interpolation_correctness() {
        let ts = vec![0i64, 10];
        let vals = vec![0.0, 100.0];
        let target = vec![0, 5, 10];
        let result = linear_interpolate(&ts, &vals, &target);
        assert!((result[0] - 0.0).abs() < 1e-6);
        assert!((result[1] - 50.0).abs() < 1e-6);
        assert!((result[2] - 100.0).abs() < 1e-6);
    }
}
