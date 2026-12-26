//! Multi-series analysis.
//!
//! ## Capabilities
//!
//! | Feature | Key Types |
//! |---------|-----------|
//! | Series alignment | [`MultiSeriesContext`], [`ColumnarMatrix`] |
//! | Correlation | [`PearsonCorrelation`], [`SpearmanCorrelation`], [`KendallTau`] |
//! | Rolling / lag correlation | [`RollingCorrelation`], [`LagCorrelation`] |
//! | Correlation matrix | [`CrossCorrelationMatrix`] |
//! | Anomaly detection | [`MahalanobisDetector`], [`IsolationForestDetector`], [`PcaAnomalyDetector`] |
//! | Forecasting | [`MultiLinearRegression`], [`VarModel`] |
//! | Derived series | [`ArithmeticExpr`], [`LogReturnExpr`] |
//!
//! ## Overview
//!
//! [`MultiSeriesContext`] aligns multiple time-series to a common time grid
//! by linear interpolation, producing a [`ColumnarMatrix`] that
//! feeds into correlation, anomaly detection, and forecasting APIs.
//!
//! All multivariate anomaly detectors implement [`MultivariateAnomalyDetector`]
//! and produce [`MultivariateAnomalyScore`] for uniform consumption.

#![warn(missing_docs)]
#![deny(unsafe_code)]

mod context;
mod correlation;
mod derived;
mod error;
mod mv_anomaly;
mod mv_forecast;

pub use context::{ColumnarMatrix, MultiSeriesContext};
pub use correlation::{
    CorrelationMethod, CrossCorrelationMatrix, KendallTau, LagCorrelation, PearsonCorrelation,
    RollingCorrelation, SpearmanCorrelation,
};
pub use derived::{ArithOp, ArithmeticExpr, DerivedSeriesExpr, LogReturnExpr};
pub use error::MultivariateError;
pub use mv_anomaly::{
    IsolationForestDetector, MahalanobisDetector, MultivariateAnomalyDetector,
    MultivariateAnomalyScore, PcaAnomalyDetector,
};
pub use mv_forecast::{
    GrangerCausalityResult, MultiLinearRegression, MultivariateForecastModel,
    MultivariateForecastResult, VarModel,
};
