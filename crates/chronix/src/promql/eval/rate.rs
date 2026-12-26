//! `rate`, `increase`, `delta` and their instant forms, over floats and
//! native histograms.
//!
//! Follows Prometheus's `extrapolatedRate`: the change observed between the
//! first and the last sample covers almost never the whole range, so it is
//! scaled up to the range's edges — by at most half a sample interval where
//! the gap says the series was not there, and never back past the point where
//! a counter would have been zero.

use chronix_core::histogram::{Histogram, ResetHint};

use super::selector::RangeWindow;
use super::value::{Value, without_name};
use crate::promql::ast::{HistogramSample, Sample, Series};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Change {
    /// Per second, over a counter.
    Rate,
    /// Over the range, over a counter.
    Increase,
    /// Over the range, over a gauge.
    Delta,
}

/// The change over `window` for each series that has two samples in it.
pub(crate) fn extrapolated(window: &RangeWindow, change: Change, output_ts: i64) -> Vec<Series> {
    window
        .series
        .iter()
        .filter_map(|s| {
            let value = match (s.samples.as_slice(), s.histograms.as_slice()) {
                ([first, .., last], []) => {
                    let mut value = float_change(&s.samples, change != Change::Delta);
                    value *= factor(
                        window,
                        change,
                        (first.timestamp, last.timestamp),
                        s.samples.len(),
                        (first.value, value),
                    )?;
                    Value::Float(value)
                }
                ([], [first, .., last]) => {
                    let mut value = histogram_change(&s.histograms, change != Change::Delta)?;
                    value.scale(factor(
                        window,
                        change,
                        (first.timestamp, last.timestamp),
                        s.histograms.len(),
                        (first.histogram.count, value.count),
                    )?);
                    Value::Histogram(Box::new(value))
                }
                // Fewer than two samples, or a metric that changed type.
                _ => return None,
            };
            Some(value.into_series(without_name(&s.labels), output_ts))
        })
        .collect()
}

/// The change between the last two samples: per second over a counter
/// (`irate`), or as it is over a gauge (`idelta`).
pub(crate) fn instant(series: &[Series], per_second: bool, output_ts: i64) -> Vec<Series> {
    series
        .iter()
        .filter_map(|s| {
            let (mut value, prev, last) = match (s.samples.as_slice(), s.histograms.as_slice()) {
                ([.., prev, last], []) => (
                    Value::Float(float_change(&[*prev, *last], per_second)),
                    prev.timestamp,
                    last.timestamp,
                ),
                ([], [.., prev, last]) => {
                    let pair = &s.histograms[s.histograms.len() - 2..];
                    (
                        Value::Histogram(Box::new(histogram_change(pair, per_second)?)),
                        prev.timestamp,
                        last.timestamp,
                    )
                }
                _ => return None,
            };
            if per_second {
                let elapsed = (last - prev) as f64 / 1e9;
                if elapsed <= 0.0 {
                    return None;
                }
                match &mut value {
                    Value::Float(v) => *v /= elapsed,
                    Value::Histogram(h) => h.scale(1.0 / elapsed),
                }
            }
            Some(value.into_series(without_name(&s.labels), output_ts))
        })
        .collect()
}

/// Last minus first; over a counter, a drop is a restart from zero.
fn float_change(samples: &[Sample], counter: bool) -> f64 {
    let mut change = samples[samples.len() - 1].value - samples[0].value;
    if counter {
        for w in samples.windows(2) {
            if w[1].value < w[0].value {
                change += w[0].value;
            }
        }
    }
    change
}

/// `None` when the bucket boundaries changed on the way: there is no
/// distribution that is the difference of two unrelated ones.
fn histogram_change(samples: &[HistogramSample], counter: bool) -> Option<Histogram> {
    let mut change = (*samples[samples.len() - 1].histogram).clone();
    change.subtract(&samples[0].histogram).ok()?;
    if counter {
        for w in samples.windows(2) {
            if w[1].histogram.is_reset_after(&w[0].histogram) {
                change.merge(&w[0].histogram).ok()?;
            }
        }
    }
    change.reset_hint = ResetHint::Gauge;
    Some(change)
}

/// What the observed change is multiplied by.
///
/// `sampled` is the first and last sample's timestamps, `level` the first
/// value (of a histogram, its count) and the change that was observed in it.
fn factor(
    window: &RangeWindow,
    change: Change,
    sampled: (i64, i64),
    samples: usize,
    level: (f64, f64),
) -> Option<f64> {
    let secs = |ns: i64| ns as f64 / 1e9;
    let interval = secs(sampled.1 - sampled.0);
    if interval <= 0.0 {
        return None;
    }
    let mean_gap = interval / (samples - 1) as f64;
    let reach = |gap: f64| {
        if gap >= mean_gap * 1.1 {
            mean_gap / 2.0
        } else {
            gap
        }
    };
    let mut to_start = reach(secs(sampled.0 - window.range_start));
    let to_end = reach(secs(window.range_end - sampled.1));
    let (first, observed) = level;
    if change != Change::Delta && observed > 0.0 && first >= 0.0 {
        to_start = to_start.min(interval * (first / observed));
    }
    let factor = (interval + to_start + to_end) / interval;
    Some(if change == Change::Rate {
        factor / window.range_secs
    } else {
        factor
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: i64 = 1_000_000_000;

    fn window(points: &[(i64, f64)], start: i64, end: i64) -> RangeWindow {
        let samples = points
            .iter()
            .map(|&(t, value)| Sample {
                timestamp: t * S,
                value,
            })
            .collect();
        RangeWindow {
            series: vec![Series::floats(vec![], samples)],
            range_start: start * S,
            range_end: end * S,
            range_secs: (end - start) as f64,
        }
    }

    fn one(w: &RangeWindow, change: Change) -> f64 {
        extrapolated(w, change, 0)[0].samples[0].value
    }

    #[test]
    fn an_evenly_scraped_counter_recovers_its_slope() {
        // +10 every 15 s, seen at 15..60 of a minute: 30 observed over 45 s.
        let w = window(&[(15, 100.0), (30, 110.0), (45, 120.0), (60, 130.0)], 0, 60);
        assert!((one(&w, Change::Rate) - 10.0 / 15.0).abs() < 1e-9);
        assert!((one(&w, Change::Increase) - 40.0).abs() < 1e-9);
        assert!((one(&w, Change::Delta) - 40.0).abs() < 1e-9);
    }

    #[test]
    fn a_counter_is_not_extrapolated_back_past_zero() {
        let w = window(&[(5, 0.0), (15, 100.0)], 0, 15);
        assert!((one(&w, Change::Increase) - 100.0).abs() < 1e-9);
        assert!((one(&w, Change::Delta) - 150.0).abs() < 1e-9, "a gauge is");
    }

    #[test]
    fn a_wide_gap_is_crossed_by_half_an_interval() {
        // Samples 10 s apart, 40 s short of the end.
        let w = window(&[(0, 50.0), (10, 60.0), (20, 70.0)], 0, 60);
        assert!((one(&w, Change::Delta) - 25.0).abs() < 1e-9);
    }

    #[test]
    fn a_drop_is_a_restart_for_a_counter_only() {
        let w = window(&[(0, 100.0), (10, 50.0)], 0, 10);
        assert!((one(&w, Change::Increase) - 50.0).abs() < 1e-9);
        assert!((one(&w, Change::Delta) + 50.0).abs() < 1e-9);
        let irate = instant(&w.series, true, 7);
        assert!((irate[0].samples[0].value - 5.0).abs() < 1e-9);
        assert_eq!(irate[0].samples[0].timestamp, 7);
        assert!((instant(&w.series, false, 7)[0].samples[0].value + 50.0).abs() < 1e-9);
    }

    #[test]
    fn one_sample_is_no_change() {
        let w = window(&[(5, 1.0)], 0, 10);
        assert!(extrapolated(&w, Change::Rate, 0).is_empty());
        assert!(instant(&w.series, true, 0).is_empty());
    }
}
