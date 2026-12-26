+++
title = "Forecast and detect anomalies"
description = "Forecast a series and find anomalies inside Chronix from Rust or SQL: choosing a model, intervals, detectors, multivariate checks and drift."
weight = 50
aliases = ["/docs/analytics/"]
+++

Forecast a series, find its anomalies and compare several series where the data is: in SQL, from Rust, or with a [detector the database keeps](@/learn/gateway.md). If you do not know which model you need, start with [`auto_forecast`](#automatic-model-selection). To use a model of your own, [register a forecast provider](@/guides/forecast-provider.md).

## Forecast Models

| Model | Best for |
|-------|----------|
| **SES**, simple exponential smoothing | No trend, no season |
| **Holt** | A linear trend |
| **Holt-Winters** | Trend and season |
| **ARIMA** | Dependence on recent values |
| **SARIMA** | ARIMA with a season |
| **Linear regression** | A plain trend line |

### SQL Interface

`forecast` is an **aggregate** function returning a `LIST(DOUBLE)` of
predicted values. A forecast is not a property of any existing row — it is
`horizon` new values that come *after* the last one — so it produces one list
per group, and `unnest` expands it:

```sql
-- 24 points ahead, per host
SELECT host, unnest(forecast(usage, _time, 24)) AS predicted
FROM cpu_usage
WHERE _time > now() - INTERVAL '7 days'
GROUP BY host;
```

The `_time` argument is not decoration: an aggregate sees rows in whatever order
the plan delivers them, so the accumulator sorts by the timestamp column it is
given. Passing a constant, or a column that is not time, forecasts a shuffled
series.

The SQL model is simple exponential smoothing — the right default for a metric
with no declared seasonality. Choosing a model needs orders, a period and a
seasonal flag, so it is done from Rust.

`multivariate_forecast(target, predictor, _time, horizon)` has the same shape
and returns a regression forecast of `target`.

### Rust API

```rust
use chronix_analytics::forecast::{SesModel, ForecastModel};

let mut model = SesModel::new(Some(0.3));
model.fit(&timestamps, &values)?;
let forecast = model.predict(24)?;
```

#### Automatic model selection

`auto_forecast` detects the seasonal period, picks a differencing order with a
KPSS unit-root test and a *seasonal* differencing order from STL seasonal
strength (the same measure and 0.64 threshold R's `nsdiffs` uses by default),
searches an ARIMA order, and scores every eligible candidate by rolling-origin
cross-validation **at the horizon asked for** — the only comparison that
transfers across model families. The winner is refitted on the whole window.

`stl_trend`, `stl_seasonal`, `stl_residual` and `stl_decompose` take an
optional `robust` flag, and `StlConfig::robust()` is the same thing in Rust:
it runs Cleveland's outer loop so that an outlier is left in the residual
rather than spread across every cycle.

The decomposition under that measure is Cleveland et al. (1990) STL with the
paper's defaults: a seasonal smoother of 7 **cycles**, a trend smoother of
`1.5·period / (1 − 1.5/7)` and a low-pass of `period`, each rounded up to the
next odd number. Components match statsmodels' `STL` to three decimals.

The candidate set is deliberately small: a wider search lets a candidate win
the folds and lose out of sample, which measures worse. See
[Model Selection](@/explanation/forecast-intervals-and-selection.md) for the numbers.

```rust
use chronix_analytics::forecast::{auto_forecast, AutoForecastOptions};

let chosen = auto_forecast(&timestamps, &values, 24, &AutoForecastOptions::default())?;
println!("{} — {} {:.3}", chosen.selection.label,
         chosen.selection.metric, chosen.selection.score);
for c in &chosen.selection.candidates {
    println!("  {:<32} {:.3}", c.label, c.score);
}
for (label, reason) in &chosen.selection.rejected {
    println!("  {label:<32} not considered: {reason}");
}
```

The same thing through the database, over a stored window:

```rust
let chosen = db.auto_forecast(
    "energy_usage", "kwh", &[("building", "HQ")],
    start, end, 24, None,
)?;
```

The report lists what was *not* scored as well as what lost: "SARIMA was not
considered" and "SARIMA lost" are different answers to "why is my forecast not
seasonal?". See [Model Selection](@/explanation/forecast-intervals-and-selection.md) for why
the winner is chosen by out-of-sample error rather than by an information
criterion.

#### Prediction interval levels

Every parametric model computes a 95 % interval, and
`ForecastResult::with_confidence(level)` rescales it — exact, for a symmetric
normal interval. `ForecastConfig::confidence` routes through it.

```rust
let wide = model.predict(24)?.with_confidence(0.99)?;
```

For an asymmetric or bounded interval, learned from the residuals rather than
assumed Gaussian, use `QuantileForecaster`.

#### SARIMA Configuration

Complex models like SARIMA use a dedicated config struct to avoid
positional parameter ambiguity:

```rust
use chronix_analytics::forecast::{SarimaModel, SarimaConfig, ForecastModel};

let model = SarimaModel::from_config(SarimaConfig {
    p: 1, d: 1, q: 1,   // Non-seasonal ARIMA orders
    sp: 1, sd: 1, sq: 0, // Seasonal orders
    m: 12,                // Seasonal period
});
```

## Anomaly Detection

### Available Detectors

| Detector | Method | Best For |
|----------|--------|----------|
| **Z-Score** | Statistical deviation | Gaussian-distributed metrics |
| **Modified Z-Score** | MAD-based robust z-score | Metrics with outliers |
| **IQR** (Interquartile Range) | Quartile-based fencing | Skewed distributions (handles zero-IQR gracefully) |
| **Isolation Forest** | Random partitioning | High-dimensional data |
| **Dynamic Threshold** | Rolling window adaptive | Non-stationary baselines |
| **Forecast Residual** | Walk-forward forecast residuals | Trend/seasonal series with forecastable patterns |
| **MA Residual** | Moving-average residuals | Stationary series with short-term deviations |
| **CUSUM** | Cumulative sum control chart | Detecting mean shifts in process data |

### CUSUM Configuration

The CUSUM detector supports two reset modes via `reset_after_alarm`:

- **`true`** (default) — Western Electric convention: the cumulative sum resets
  to zero after an alarm, tracking fresh deviations from that point.
- **`false`** — Page (1954) convention: the cumulative sum continues accumulating
  after an alarm, reporting sustained shifts.

By default the decision threshold *h* is 4σ and the slack *k* 0.5σ of the training
data. `CusumDetector::new(h, k)` sets them in the unit of the data, and
`with_sigma_threshold` sets *h* as a multiple of σ. In streaming detection the
configured `threshold` is that multiple.

### Walk-Forward Residuals (Forecast Residual Detector)

The Forecast Residual detector uses strict **walk-forward one-step-ahead
residuals** for both `fit()` and `detect()`, eliminating future data leakage:

1. **`fit()`**: Computes walk-forward residuals over the training data,
   producing the baseline `residual_mean` and `residual_std`.
2. **`detect()`**: Recomputes walk-forward residuals on the detection window
   using the same algorithm. Each point is predicted using only prior
   observations (SES alpha smoothing, Holt Linear level+trend, or fallback
   lag-1 residuals depending on the fitted model type).
3. Z-scores are computed as `|residual - mean| / std` against the training
   baseline, and points exceeding the configured threshold are flagged.

This design ensures consistent behavior between training and inference —
the detector never uses information from future time steps.

### SQL Interface

`anomaly_score(value, threshold)` is a **window** function. It takes each
point's Z-score against the mean and standard deviation of its *partition* and
maps it into (0, 1): **0.5 at the threshold**, close to 1 well above it. A point
beyond the threshold is one with a score above 0.5.

```sql
SELECT * FROM (
  SELECT _time, host, usage,
         anomaly_score(usage, 3.0) OVER (PARTITION BY host ORDER BY _time) AS score
  FROM cpu_usage
  WHERE _time > now() - INTERVAL '1 hour'
) WHERE score > 0.5
ORDER BY score DESC;
```

`PARTITION BY host` keeps one host's spike out of another host's baseline, and
`ORDER BY _time` is what makes "previous point" mean anything. Both are
required: a window function without an `OVER` clause fails to plan.

The other detectors (MAD, IQR, CUSUM, forecast-residual, dynamic threshold)
are Rust-API types, because each carries its own configuration.

## Multivariate Analysis

`MultiSeriesContext` puts several series on one time grid: the finest interval
among them, over the time they all cover.

```rust
use chronix_analytics::multivariate::{
    MultiSeriesContext, MultivariateForecastModel, PearsonCorrelation, VarModel,
};

let r = PearsonCorrelation::compute(&cpu, &memory)?; // −1 to 1

let ctx = MultiSeriesContext::build(
    vec![("cpu".into(), t.clone(), cpu), ("memory".into(), t, memory)],
    None,
)?;
```

Spearman, Kendall, rolling and lagged correlation work the same way. To find
moments where the combination is unusual although each value alone is not, use
`MahalanobisDetector`, `IsolationForestDetector` or `PcaAnomalyDetector`.

### Forecast several series together

A vector autoregression (VAR) predicts each series from the recent values of
all of them:

```rust
let mut var = VarModel::new(Some(2)); // two lags
var.fit(&ctx, 0)?;                    // series 0 is the target
let forecast = var.predict(24)?;
let cpu_next = forecast.target_forecast();

// Which series help to predict which?
let causes = var.granger_causality(&ctx)?;
```

[Multivariate analysis](@/explanation/multivariate.md) explains the methods, and
[`multivariate_analysis.rs`](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/multivariate_analysis.rs)
runs them all.

## Drift: when to refit a model

A model is as good as the data it was fitted on. Compare that data with recent
data:

```rust
use chronix_analytics::lifecycle::{DriftAction, DriftDetector};

let report = DriftDetector::Psi { threshold: 0.25 }.detect(&training, &recent);
if report.action == DriftAction::RetriggerFit {
    // fit again
}
```

| Detector | Compares |
|---|---|
| `Psi { threshold }` | The two distributions, in ten bins of equal share. 0.25 is the customary limit; a difference that small samples explain is not drift |
| `KolmogorovSmirnov { p_value }` | The largest gap between the two distributions |
| `Adwin { delta }` | The means, over a window that adapts |

`AccuracyTracker` watches the forecast error instead, which answers the question
directly once the actual values are known.
