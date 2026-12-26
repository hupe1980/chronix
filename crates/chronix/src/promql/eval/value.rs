//! What one sample of an instant vector holds.

use chronix_core::histogram::Histogram;

use crate::promql::ast::{HistogramSample, Sample, Series};

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Value {
    Float(f64),
    Histogram(Box<Histogram>),
}

impl Value {
    /// The value an instant vector's series holds.
    pub(crate) fn of(series: &Series) -> Option<Self> {
        match (series.histograms.first(), series.samples.first()) {
            (Some(h), _) => Some(Self::Histogram(h.histogram.clone())),
            (None, Some(s)) => Some(Self::Float(s.value)),
            (None, None) => None,
        }
    }

    pub(crate) fn into_series(self, labels: Vec<(String, String)>, timestamp: i64) -> Series {
        match self {
            Self::Float(value) => Series::floats(labels, vec![Sample { timestamp, value }]),
            Self::Histogram(histogram) => Series::histograms(
                labels,
                vec![HistogramSample {
                    timestamp,
                    histogram,
                }],
            ),
        }
    }
}

/// The labels of a value that is no longer a sample of the metric.
pub(crate) fn without_name(labels: &[(String, String)]) -> Vec<(String, String)> {
    labels
        .iter()
        .filter(|(k, _)| k != "__name__")
        .cloned()
        .collect()
}
