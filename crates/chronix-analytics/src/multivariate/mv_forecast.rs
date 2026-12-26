//! Multivariate forecasting: Multi-Linear Regression and VAR models.

use crate::compute::{ComputeEngine, CpuEngine};

use crate::multivariate::context::MultiSeriesContext;
use crate::multivariate::error::MultivariateError;

/// Result of a multivariate forecast.
#[derive(Debug, Clone)]
pub struct MultivariateForecastResult {
    /// Forecast timestamps (nanoseconds since epoch).
    pub timestamps: Vec<i64>,
    /// The series each row of `predictions` belongs to, in the same order.
    ///
    /// The implementors return different numbers of rows:
    /// [`MultiLinearRegression`] is many-predictors-to-one-target and returns one
    /// row; [`VarModel`] fits every equation and returns one row per series. Look
    /// a series up here rather than assuming `predictions[0]`.
    pub series: Vec<String>,
    /// Predicted values, one row per entry of [`series`](Self::series).
    pub predictions: Vec<Vec<f64>>,
    /// The series named by `target_idx` at [`fit`](MultivariateForecastModel::fit).
    ///
    /// Prefer [`target_forecast`](Self::target_forecast) to indexing
    /// `predictions` directly.
    pub target: String,
    /// Per-predictor importance / coefficients.
    pub predictor_importance: Vec<(String, f64)>,
}

impl MultivariateForecastResult {
    /// The forecast for one named series, if this model produced it.
    #[must_use]
    pub fn for_series(&self, name: &str) -> Option<&[f64]> {
        let i = self.series.iter().position(|s| s == name)?;
        self.predictions.get(i).map(Vec::as_slice)
    }

    /// The forecast for the series the caller asked `fit` for.
    ///
    /// Correct for every implementor, which is the point: it is what
    /// `predictions[0]` was reached for and only sometimes was.
    #[must_use]
    pub fn target_forecast(&self) -> Option<&[f64]> {
        self.for_series(&self.target)
    }
}

/// Multivariate forecast model contract.
pub trait MultivariateForecastModel: Send + Sync {
    /// Fit the model.
    ///
    /// - `ctx` — aligned multi-series context.
    /// - `target_idx` — the series the caller wants forecast.
    ///
    /// A model that forecasts the **whole system** — [`VarModel`] fits one
    /// equation per series — still records `target_idx` and still returns
    /// every series it fitted. It is recorded in
    /// [`MultivariateForecastResult::target`] so that
    /// [`target_forecast`](MultivariateForecastResult::target_forecast)
    /// answers correctly whichever model produced the result. `target_idx`
    /// selects what the caller asked for; it does not promise to be the only
    /// row that comes back.
    fn fit(&mut self, ctx: &MultiSeriesContext, target_idx: usize)
    -> Result<(), MultivariateError>;

    /// Predict `horizon` steps ahead.
    fn predict(&self, horizon: usize) -> Result<MultivariateForecastResult, MultivariateError>;

    /// Whether the model supports incremental online learning.
    fn supports_online_learning(&self) -> bool;
}

/// A least-squares fit of one target on several predictors.
struct LinearFit {
    intercept: f64,
    coefficients: Vec<f64>,
    /// Residual sum of squares.
    rss: f64,
}

/// Ridge on the correlation matrix of the predictors. It only settles how
/// collinear predictors share an effect; elsewhere it is below rounding of
/// any measured input.
const RIDGE: f64 = 1e-10;

/// Least squares with an intercept.
///
/// Predictors are centred and scaled to unit variance before the normal
/// equations are formed, so a large offset costs no precision and the ridge
/// means the same in every unit. A constant predictor explains nothing and
/// gets the coefficient 0.
fn fit_linear(predictors: &[&[f64]], y: &[f64]) -> Result<LinearFit, MultivariateError> {
    let n = y.len() as f64;
    let mean = |v: &[f64]| v.iter().sum::<f64>() / n;
    let y_mean = mean(y);
    let mut means = Vec::with_capacity(predictors.len());
    let mut scales = Vec::with_capacity(predictors.len());
    let mut columns: Vec<Vec<f64>> = Vec::with_capacity(predictors.len());
    for x in predictors {
        let m = mean(x);
        let sd = (x.iter().map(|v| (v - m).powi(2)).sum::<f64>() / n).sqrt();
        let scale = if sd <= m.abs() * 1e-12 { 0.0 } else { 1.0 / sd };
        columns.push(x.iter().map(|v| (v - m) * scale).collect());
        means.push(m);
        scales.push(scale);
    }

    let dot = |a: &[f64], b: &[f64]| a.iter().zip(b).map(|(a, b)| a * b).sum::<f64>() / n;
    let centred: Vec<f64> = y.iter().map(|v| v - y_mean).collect();
    let k = columns.len();
    let mut gram = vec![0.0; k * k];
    for i in 0..k {
        for j in i..k {
            gram[i * k + j] = dot(&columns[i], &columns[j]);
            gram[j * k + i] = gram[i * k + j];
        }
        gram[i * k + i] += RIDGE;
    }
    let rhs: Vec<f64> = columns.iter().map(|c| dot(c, &centred)).collect();
    let beta = if k == 0 {
        Vec::new()
    } else {
        CpuEngine::default()
            .batch_matrix_solve(&gram, &rhs, k)
            .map_err(|e| MultivariateError::Compute(e.to_string()))?
    };

    let rss = (0..y.len())
        .map(|t| {
            let fitted: f64 = beta.iter().zip(&columns).map(|(b, c)| b * c[t]).sum();
            (centred[t] - fitted).powi(2)
        })
        .sum();
    let coefficients: Vec<f64> = beta.iter().zip(&scales).map(|(b, s)| b * s).collect();
    let shift: f64 = coefficients.iter().zip(&means).map(|(c, m)| c * m).sum();
    Ok(LinearFit {
        intercept: y_mean - shift,
        coefficients,
        rss,
    })
}

/// The regressors of a VAR(`p`) equation for the rows `p..n`: every series at
/// lag 1, then every series at lag 2, and so on, without `exclude`.
fn lagged(ctx: &MultiSeriesContext, p: usize, exclude: Option<usize>) -> Vec<&[f64]> {
    let n = ctx.matrix.n_timestamps();
    (1..=p)
        .flat_map(|l| {
            ctx.matrix
                .data
                .iter()
                .enumerate()
                .filter(move |(s, _)| exclude != Some(*s))
                .map(move |(_, series)| &series[p - l..n - l])
        })
        .collect()
}

// ─── Multi-Linear Regression ────────────────────────────────────────

/// OLS regression: multiple predictors → single target.
pub struct MultiLinearRegression {
    coefficients: Vec<f64>,
    intercept: f64,
    r_squared: f64,
    target_idx: usize,
    /// Name of the target series, so the result can name its one row.
    target_name: String,
    predictor_names: Vec<String>,
    /// Last observed predictor values — used for persistence forecasting.
    last_predictors: Vec<f64>,
    last_ts: i64,
    interval_ns: i64,
    fitted: bool,
}

impl MultiLinearRegression {
    /// Creates a new unfitted multi-linear regression model.
    pub fn new() -> Self {
        Self {
            coefficients: Vec::new(),
            intercept: 0.0,
            r_squared: 0.0,
            target_idx: 0,
            target_name: String::new(),
            predictor_names: Vec::new(),
            last_predictors: Vec::new(),
            last_ts: 0,
            interval_ns: 1_000_000_000,
            fitted: false,
        }
    }
}

impl Default for MultiLinearRegression {
    fn default() -> Self {
        Self::new()
    }
}

impl MultivariateForecastModel for MultiLinearRegression {
    fn fit(
        &mut self,
        ctx: &MultiSeriesContext,
        target_idx: usize,
    ) -> Result<(), MultivariateError> {
        let k = ctx.matrix.n_series();
        let n = ctx.matrix.n_timestamps();
        if target_idx >= k {
            return Err(MultivariateError::InvalidParameter(format!(
                "target_idx {target_idx} >= n_series {k}"
            )));
        }
        let n_pred = k - 1;
        if n < n_pred + 2 {
            return Err(MultivariateError::InsufficientData {
                min: n_pred + 2,
                got: n,
            });
        }

        self.target_idx = target_idx;
        self.target_name = ctx.matrix.series_ids[target_idx].clone();
        self.predictor_names = ctx
            .matrix
            .series_ids
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != target_idx)
            .map(|(_, name)| name.clone())
            .collect();

        let y = &ctx.matrix.data[target_idx];
        let predictors: Vec<&[f64]> = ctx
            .matrix
            .data
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != target_idx)
            .map(|(_, series)| series.as_slice())
            .collect();
        let fit = fit_linear(&predictors, y)?;
        let y_mean = y.iter().sum::<f64>() / n as f64;
        let ss_tot: f64 = y.iter().map(|&v| (v - y_mean).powi(2)).sum();
        self.r_squared = if ss_tot > 0.0 {
            1.0 - fit.rss / ss_tot
        } else {
            1.0
        };
        self.intercept = fit.intercept;
        self.coefficients = fit.coefficients;

        // Store last observed predictor values for persistence forecasting
        self.last_predictors = Vec::with_capacity(n_pred);
        let last_t = n - 1;
        for s in 0..k {
            if s != target_idx {
                self.last_predictors.push(ctx.matrix.data[s][last_t]);
            }
        }

        // Timing
        self.last_ts = ctx
            .matrix
            .timestamps
            .last()
            .copied()
            .ok_or(MultivariateError::InsufficientData { min: 1, got: 0 })?;
        if ctx.matrix.timestamps.len() >= 2 {
            let ts = &ctx.matrix.timestamps;
            let mut deltas: Vec<i64> = ts.windows(2).map(|w| w[1] - w[0]).collect();
            deltas.sort_unstable();
            self.interval_ns = deltas[deltas.len() / 2];
        }

        self.fitted = true;
        Ok(())
    }

    fn predict(&self, horizon: usize) -> Result<MultivariateForecastResult, MultivariateError> {
        if !self.fitted {
            return Err(MultivariateError::NotFitted);
        }
        // For multi-linear regression, we need predictor values for future timestamps.
        // Since we don't have them, we use the last known predictor values (persistence forecast).
        let timestamps: Vec<i64> = (1..=horizon as i64)
            .map(|h| {
                self.last_ts
                    .saturating_add(h.saturating_mul(self.interval_ns))
            })
            .collect();

        // Compute prediction using intercept + coefficients × last known predictor values
        let pred_val = self.intercept
            + self
                .coefficients
                .iter()
                .zip(self.last_predictors.iter())
                .map(|(c, x)| c * x)
                .sum::<f64>();
        let predictions = vec![vec![pred_val; horizon]];

        let importance: Vec<(String, f64)> = self
            .predictor_names
            .iter()
            .zip(self.coefficients.iter())
            .map(|(name, &coef)| (name.clone(), coef.abs()))
            .collect();

        Ok(MultivariateForecastResult {
            timestamps,
            series: vec![self.target_name.clone()],
            predictions,
            target: self.target_name.clone(),
            predictor_importance: importance,
        })
    }

    fn supports_online_learning(&self) -> bool {
        true
    }
}

// ─── VAR (Vector AutoRegression) ────────────────────────────────────

/// Spectral radius (largest eigenvalue modulus) of a row-major `n×n` matrix,
/// from Gelfand's formula `ρ(A) = lim ‖A^m‖^(1/m)` along `m = 2^s`.
///
/// Squaring needs no eigenvalues, so complex, repeated and defective ones are
/// not special cases. The matrix is rescaled to norm 1 at every step and the
/// logarithm of the norm carried separately, which keeps the powers in range.
fn spectral_radius(a: &[f64], n: usize) -> f64 {
    /// A defective matrix converges as `ln(m)/m`; 40 squarings put that
    /// below 1e-10.
    const SQUARINGS: i32 = 40;

    // Rescales `m` to Frobenius norm 1 and returns the logarithm of its norm.
    let rescale = |m: &mut [f64]| {
        let norm = m.iter().map(|v| v * v).sum::<f64>().sqrt();
        for v in m {
            *v /= norm;
        }
        norm.ln()
    };

    let mut power = a.to_vec();
    let mut log_norm = rescale(&mut power);
    for _ in 0..SQUARINGS {
        if log_norm == f64::NEG_INFINITY {
            return 0.0; // some power is the zero matrix
        }
        let mut squared = vec![0.0; n * n];
        for i in 0..n {
            for l in 0..n {
                let factor = power[i * n + l];
                for j in 0..n {
                    squared[i * n + j] += factor * power[l * n + j];
                }
            }
        }
        log_norm = 2.0 * log_norm + rescale(&mut squared);
        power = squared;
    }
    (log_norm / f64::from(SQUARINGS).exp2()).exp()
}

/// Vector autoregression: every series regressed on the last `lag_order`
/// values of all of them.
///
/// After fitting, the model verifies that the VAR companion matrix has
/// a spectral radius below [`stability_threshold`](Self::new_with_stability_threshold)
/// (default: 1.05). Models exceeding this are rejected as unstable.
/// Callers can override the threshold via
/// [`new_with_stability_threshold()`](Self::new_with_stability_threshold).
pub struct VarModel {
    lag_order: usize,
    /// Coefficient matrices: lag_order matrices of k×k each (row-major).
    coefficients: Vec<Vec<f64>>,
    intercepts: Vec<f64>,
    k: usize,
    last_values: Vec<Vec<f64>>, // last `lag_order` observations, each of length k
    last_ts: i64,
    interval_ns: i64,
    series_names: Vec<String>,
    /// The series the caller asked `fit` for. A VAR fits every equation, so
    /// this selects what the caller wanted out of what the model produced —
    /// it was `_target_idx` and thrown away, which made `predictions[0]`
    /// silently mean series 0 rather than the requested one.
    target_name: String,
    fitted: bool,
    /// Maximum allowed spectral radius for stability check.
    stability_threshold: f64,
}

impl VarModel {
    /// Creates a VAR model with the given lag order (default: 1).
    pub fn new(lag_order: Option<usize>) -> Self {
        Self::new_with_stability_threshold(lag_order, None)
    }

    /// Creates a VAR model with a custom stability threshold.
    ///
    /// The `stability_threshold` controls the maximum allowed spectral
    /// radius of the VAR companion matrix (default: 1.05). Set to a
    /// value > 1.0 to tolerate near-unit-root processes, or closer to
    /// 1.0 for stricter stability enforcement.
    pub fn new_with_stability_threshold(
        lag_order: Option<usize>,
        stability_threshold: Option<f64>,
    ) -> Self {
        Self {
            lag_order: lag_order.unwrap_or(1),
            coefficients: Vec::new(),
            intercepts: Vec::new(),
            k: 0,
            last_values: Vec::new(),
            last_ts: 0,
            interval_ns: 1_000_000_000,
            series_names: Vec::new(),
            target_name: String::new(),
            fitted: false,
            stability_threshold: stability_threshold.unwrap_or(1.05),
        }
    }

    /// Spectral radius of the companion matrix, `pk × pk` for `k` series and
    /// `p` lags. The VAR is stable iff it is below 1.
    fn compute_spectral_radius(&self) -> f64 {
        let k = self.k;
        let p = self.lag_order;
        let n = p * k;
        if n == 0 {
            return 0.0;
        }

        // Build companion matrix A of size n×n (row-major):
        //
        //   A = [ A_1  A_2  ...  A_p ]
        //       [  I    0   ...   0  ]
        //       [  0    I   ...   0  ]
        //       [ ...             0  ]
        //
        // where A_l(i,j) = coefficients[i][l*k + j]
        let mut h = vec![0.0; n * n];

        // First k rows: the VAR coefficient matrices
        for i in 0..k {
            for l in 0..p {
                for j in 0..k {
                    h[i * n + l * k + j] = self.coefficients[i][l * k + j];
                }
            }
        }

        // Identity sub-diagonals: rows k..n
        for i in k..n {
            h[i * n + (i - k)] = 1.0;
        }

        spectral_radius(&h, n)
    }
}

impl MultivariateForecastModel for VarModel {
    fn fit(
        &mut self,
        ctx: &MultiSeriesContext,
        target_idx: usize,
    ) -> Result<(), MultivariateError> {
        let k = ctx.matrix.n_series();
        let n = ctx.matrix.n_timestamps();
        let p = self.lag_order;

        if target_idx >= k {
            return Err(MultivariateError::InvalidParameter(format!(
                "target_idx {target_idx} >= n_series {k}"
            )));
        }
        self.target_name = ctx.matrix.series_ids[target_idx].clone();

        if n <= p + 1 {
            return Err(MultivariateError::InsufficientData { min: p + 2, got: n });
        }

        self.k = k;
        self.series_names = ctx.matrix.series_ids.clone();

        // For each equation i: y_i(t) = c_i + Σ_{l=1..p} Σ_{j=1..k} A_l(i,j) * y_j(t-l)
        // Solved via OLS per equation.
        self.intercepts = Vec::with_capacity(k);
        self.coefficients = Vec::with_capacity(k);
        let lags = lagged(ctx, p, None);
        for eq in 0..k {
            let fit = fit_linear(&lags, &ctx.matrix.data[eq][p..])?;
            self.intercepts.push(fit.intercept);
            self.coefficients.push(fit.coefficients);
        }

        // Store last p observations for prediction
        self.last_values = Vec::with_capacity(p);
        for l in 0..p {
            let t = n - p + l;
            let obs: Vec<f64> = (0..k).map(|s| ctx.matrix.data[s][t]).collect();
            self.last_values.push(obs);
        }

        // Timing
        self.last_ts = ctx
            .matrix
            .timestamps
            .last()
            .copied()
            .ok_or(MultivariateError::InsufficientData { min: 1, got: 0 })?;
        if ctx.matrix.timestamps.len() >= 2 {
            let ts = &ctx.matrix.timestamps;
            let mut deltas: Vec<i64> = ts.windows(2).map(|w| w[1] - w[0]).collect();
            deltas.sort_unstable();
            self.interval_ns = deltas[deltas.len() / 2];
        }

        self.fitted = true;

        // VAR stability check — verify spectral radius < threshold.
        // An unstable VAR produces exponentially diverging forecasts.
        let stability_threshold = self.stability_threshold;
        let spectral_radius = self.compute_spectral_radius();
        if spectral_radius >= stability_threshold {
            tracing::warn!(
                spectral_radius = spectral_radius,
                "VAR model is unstable (spectral radius >= {stability_threshold}) — forecasts may diverge"
            );
            return Err(MultivariateError::InvalidParameter(format!(
                "VAR model is unstable: spectral radius {spectral_radius:.4} >= {stability_threshold}; \
                 try increasing regularization, reducing lag order, or differencing the data"
            )));
        } else if spectral_radius >= 1.0 {
            tracing::warn!(
                spectral_radius = spectral_radius,
                "VAR model is near unit-root (spectral radius close to 1.0) — \
                 forecasts may drift; consider differencing"
            );
        }

        Ok(())
    }

    fn predict(&self, horizon: usize) -> Result<MultivariateForecastResult, MultivariateError> {
        if !self.fitted {
            return Err(MultivariateError::NotFitted);
        }

        let k = self.k;
        let p = self.lag_order;
        let mut history = self.last_values.clone();
        let mut predictions = vec![Vec::with_capacity(horizon); k];
        let timestamps: Vec<i64> = (1..=horizon as i64)
            .map(|h| {
                self.last_ts
                    .saturating_add(h.saturating_mul(self.interval_ns))
            })
            .collect();

        for _ in 0..horizon {
            let mut new_obs = vec![0.0; k];
            #[allow(clippy::needless_range_loop)]
            for eq in 0..k {
                let mut val = self.intercepts[eq];
                #[allow(clippy::needless_range_loop)]
                for l in 0..p {
                    let lag_idx = history.len() - 1 - l;
                    if lag_idx < history.len() {
                        for s in 0..k {
                            val += self.coefficients[eq][l * k + s] * history[lag_idx][s];
                        }
                    }
                }
                new_obs[eq] = val;
            }
            for eq in 0..k {
                predictions[eq].push(new_obs[eq]);
            }
            history.push(new_obs);
        }

        // Importance: average absolute coefficient per series
        let mut importance = Vec::with_capacity(k);
        for s in 0..k {
            let avg: f64 = (0..k)
                .flat_map(|eq| (0..p).map(move |l| self.coefficients[eq][l * k + s].abs()))
                .sum::<f64>()
                / (k * p) as f64;
            importance.push((self.series_names[s].clone(), avg));
        }

        Ok(MultivariateForecastResult {
            timestamps,
            series: self.series_names.clone(),
            predictions,
            target: self.target_name.clone(),
            predictor_importance: importance,
        })
    }

    fn supports_online_learning(&self) -> bool {
        false
    }
}

// ─── Granger Causality ──────────────────────────────────────────────

/// Result of a pairwise Granger causality test.
#[derive(Debug, Clone)]
pub struct GrangerCausalityResult {
    /// Name of the "cause" series (whose lags were excluded in H₀).
    pub cause: String,
    /// Name of the "effect" series being predicted.
    pub effect: String,
    /// Lag order used for the test.
    pub lag_order: usize,
    /// F-statistic.
    pub f_statistic: f64,
    /// Raw (unadjusted) p-value from the F-distribution.
    pub p_value: f64,
    /// Benjamini-Hochberg adjusted p-value.
    /// Controls the false discovery rate across all pairwise tests.
    pub adjusted_p_value: f64,
    /// Whether H₀ is rejected after BH correction at α = 0.05.
    pub significant: bool,
    /// RSS of the unrestricted model (all lags included).
    pub rss_unrestricted: f64,
    /// RSS of the restricted model (cause lags excluded).
    pub rss_restricted: f64,
}

impl VarModel {
    /// Perform pairwise Granger causality tests for all series pairs.
    ///
    /// For each pair (cause → effect), fits an unrestricted VAR equation
    /// (with all series' lags) and a restricted equation (excluding the
    /// cause's lags), then compares RSS via an F-test.
    ///
    /// **Requires** the model to be fitted first via `fit()`.
    ///
    /// # F-test
    ///
    /// $$F = \frac{(RSS_r - RSS_u) / p}{RSS_u / (T - k_{full})}$$
    ///
    /// where $p$ = lag order (number of excluded regressors),
    /// $T$ = number of usable observations, and $k_{full}$ = number of
    /// regressors in the unrestricted equation (1 + p × k).
    pub fn granger_causality(
        &self,
        ctx: &MultiSeriesContext,
    ) -> Result<Vec<GrangerCausalityResult>, MultivariateError> {
        if !self.fitted {
            return Err(MultivariateError::NotFitted);
        }

        let k = self.k;
        let p = self.lag_order;
        let n = ctx.matrix.n_timestamps();
        let t = n - p; // usable observations

        if t <= 1 + p * k {
            return Err(MultivariateError::InsufficientData {
                min: 2 + p * k,
                got: t,
            });
        }

        let dim_full = 1 + p * k; // unrestricted: intercept + p lags × k series

        let mut results = Vec::with_capacity(k * (k - 1));

        let all_lags = lagged(ctx, p, None);
        for effect_eq in 0..k {
            let effect = &ctx.matrix.data[effect_eq][p..];
            let rss_u = fit_linear(&all_lags, effect)?.rss;
            for cause_s in 0..k {
                if cause_s == effect_eq {
                    continue;
                }
                let rss_r = fit_linear(&lagged(ctx, p, Some(cause_s)), effect)?.rss;

                // ── F-test ──
                let df1 = p as f64; // numerator df
                let df2 = (t - dim_full) as f64; // denominator df
                let f_stat = if rss_u.abs() < 1e-30 {
                    0.0
                } else {
                    ((rss_r - rss_u) / df1) / (rss_u / df2)
                };

                // p-value from F(df1, df2) using the regularized incomplete
                // beta function: P(F > f) = 1 - I_{x}(a, b) where
                // x = df2 / (df2 + df1 * f), a = df2/2, b = df1/2.
                let p_value = f_distribution_sf(f_stat, df1, df2);

                results.push(GrangerCausalityResult {
                    cause: self.series_names[cause_s].clone(),
                    effect: self.series_names[effect_eq].clone(),
                    lag_order: p,
                    f_statistic: f_stat,
                    p_value,
                    adjusted_p_value: p_value, // will be corrected below
                    significant: false,        // will be set after BH
                    rss_unrestricted: rss_u,
                    rss_restricted: rss_r,
                });
            }
        }

        // Benjamini-Hochberg FDR correction for multiple comparisons.
        // Sort by p-value ascending, apply BH threshold:
        //   threshold_i = α × rank_i / m
        let m = results.len();
        if m > 0 {
            let alpha = 0.05;
            let mut indices: Vec<usize> = (0..m).collect();
            indices.sort_by(|&a, &b| {
                results[a]
                    .p_value
                    .partial_cmp(&results[b].p_value)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });

            // Compute BH-adjusted p-values (step-up procedure).
            // adjusted_p[i] = min(p[i] * m / rank, min of adjusted_p[j] for j > i)
            let mut adj_p = vec![0.0; m];
            for (rank, &idx) in indices.iter().enumerate() {
                adj_p[idx] = (results[idx].p_value * m as f64 / (rank + 1) as f64).min(1.0);
            }
            // Enforce monotonicity: walk backwards through rank order
            let mut running_min = 1.0;
            for &idx in indices.iter().rev() {
                adj_p[idx] = adj_p[idx].min(running_min);
                running_min = adj_p[idx];
            }
            for (i, p_adj) in adj_p.into_iter().enumerate() {
                results[i].adjusted_p_value = p_adj;
                results[i].significant = p_adj < alpha;
            }
        }

        Ok(results)
    }
}

/// Survival function of the F-distribution: P(F > f) for F ~ F(d1, d2).
///
/// Uses the regularized incomplete beta function relation:
/// P(F > f) = I_{x}(d2/2, d1/2) where x = d2 / (d2 + d1 * f).
fn f_distribution_sf(f: f64, d1: f64, d2: f64) -> f64 {
    if f <= 0.0 || d1 <= 0.0 || d2 <= 0.0 {
        return 1.0;
    }
    let z = d2 / (d2 + d1 * f);
    regularized_incomplete_beta(z, d2 / 2.0, d1 / 2.0)
}

/// Regularized incomplete beta function I_x(a, b) via continued fraction
/// (Lentz's method).  Accurate to ~1e-10 for typical F-test parameters.
fn regularized_incomplete_beta(x: f64, a: f64, b: f64) -> f64 {
    if x <= 0.0 {
        return 0.0;
    }
    if x >= 1.0 {
        return 1.0;
    }

    // Use the symmetry relation when x > (a+1)/(a+b+2) for faster
    // convergence of the continued fraction.
    if x > (a + 1.0) / (a + b + 2.0) {
        return 1.0 - regularized_incomplete_beta(1.0 - x, b, a);
    }

    let ln_prefix = a * x.ln() + b * (1.0 - x).ln() - ln_beta(a, b) - a.ln();
    let prefix = ln_prefix.exp();

    // Lentz's continued fraction
    let max_iter = 200;
    let eps = 1e-14;
    let tiny = 1e-30;

    let mut c = 1.0;
    let mut d = 1.0 - (a + b) * x / (a + 1.0);
    if d.abs() < tiny {
        d = tiny;
    }
    d = 1.0 / d;
    let mut h = d;

    for m in 1..=max_iter {
        let m_f64 = m as f64;

        // Even step: d_{2m}
        let num_even = m_f64 * (b - m_f64) * x / ((a + 2.0 * m_f64 - 1.0) * (a + 2.0 * m_f64));
        d = 1.0 + num_even * d;
        if d.abs() < tiny {
            d = tiny;
        }
        c = 1.0 + num_even / c;
        if c.abs() < tiny {
            c = tiny;
        }
        d = 1.0 / d;
        h *= d * c;

        // Odd step: d_{2m+1}
        let num_odd =
            -((a + m_f64) * (a + b + m_f64)) * x / ((a + 2.0 * m_f64) * (a + 2.0 * m_f64 + 1.0));
        d = 1.0 + num_odd * d;
        if d.abs() < tiny {
            d = tiny;
        }
        c = 1.0 + num_odd / c;
        if c.abs() < tiny {
            c = tiny;
        }
        d = 1.0 / d;
        let delta = d * c;
        h *= delta;

        if (delta - 1.0).abs() < eps {
            break;
        }
    }

    prefix * h
}

/// Log of the Beta function: ln B(a,b) = ln Γ(a) + ln Γ(b) − ln Γ(a+b).
fn ln_beta(a: f64, b: f64) -> f64 {
    use crate::forecast::diagnostics::ln_gamma;
    ln_gamma(a) + ln_gamma(b) - ln_gamma(a + b)
}
#[cfg(test)]
mod tests {
    use super::*;

    fn simple_ctx() -> MultiSeriesContext {
        let n = 100;
        let ts: Vec<i64> = (0..n as i64).map(|i| i * 1_000_000_000).collect();
        // Use independent predictors: x1 = linear, x2 = sinusoidal
        let x1: Vec<f64> = (0..n).map(|i| i as f64).collect();
        let x2: Vec<f64> = (0..n).map(|i| (i as f64 * 0.1).sin() * 10.0).collect();
        // y = 2*x1 + 3*x2 + 5
        let y: Vec<f64> = (0..n)
            .map(|i| 2.0 * (i as f64) + 3.0 * (i as f64 * 0.1).sin() * 10.0 + 5.0)
            .collect();
        MultiSeriesContext::build(
            vec![
                ("y".to_string(), ts.clone(), y),
                ("x1".to_string(), ts.clone(), x1),
                ("x2".to_string(), ts, x2),
            ],
            None,
        )
        .unwrap()
    }

    #[test]
    fn multi_linear_regression_fit() {
        let ctx = simple_ctx();
        let mut model = MultiLinearRegression::new();
        model.fit(&ctx, 0).unwrap();
        assert!(model.r_squared > 0.99, "R²={}", model.r_squared);
        // Coefficients should be close to [2.0, 3.0]
        assert!((model.coefficients[0] - 2.0).abs() < 0.5);
        assert!((model.coefficients[1] - 3.0).abs() < 0.5);
    }

    #[test]
    fn multi_linear_regression_predict() {
        let ctx = simple_ctx();
        let mut model = MultiLinearRegression::new();
        model.fit(&ctx, 0).unwrap();
        let result = model.predict(5).unwrap();
        assert_eq!(result.predictions[0].len(), 5);
        assert_eq!(result.timestamps.len(), 5);
        // With y = 2*x1 + 3*x2 + 5, predictions should use last known predictor values.
        // Last x1 = 99.0, last x2 = sin(9.9)*10 ≈ -4.56; expected ≈ 2*99 + 3*(-4.56) + 5 ≈ 189.3
        let pred = result.predictions[0][0];
        assert!(
            pred > 100.0,
            "prediction {} should reflect learned coefficients, not just intercept",
            pred
        );
    }

    /// Matrices whose eigenvalues are known by construction.
    #[test]
    fn spectral_radius_of_known_matrices() {
        let rotation = |r: f64, angle: f64| {
            let (s, c) = angle.sin_cos();
            [r * c, -r * s, r * s, r * c]
        };
        // Two complex pairs of different modulus, mixed by the orthogonal
        // Q = I - vvᵀ/2 with v = (1, 1, 1, 1).
        let (big, small) = (rotation(0.9, 0.7), rotation(0.5, 2.0));
        let mut blocks = [0.0; 16];
        for i in 0..2 {
            for j in 0..2 {
                blocks[i * 4 + j] = big[i * 2 + j];
                blocks[(i + 2) * 4 + j + 2] = small[i * 2 + j];
            }
        }
        let q = |i: usize, j: usize| f64::from(u8::from(i == j)) - 0.5;
        let mut mixed = vec![0.0; 16];
        for i in 0..4 {
            for j in 0..4 {
                for k in 0..4 {
                    for l in 0..4 {
                        mixed[i * 4 + j] += q(i, k) * blocks[k * 4 + l] * q(l, j);
                    }
                }
            }
        }
        for (what, a, n, expected) in [
            ("zero", vec![0.0; 9], 3, 0.0),
            ("nilpotent", vec![0.0, 1.0, 0.0, 0.0], 2, 0.0),
            ("scalar", vec![-0.75], 1, 0.75),
            ("complex pair", rotation(0.9, 1.1).to_vec(), 2, 0.9),
            ("defective", vec![0.5, 1.0, 0.0, 0.5], 2, 0.5),
            // Companion of z² = 0.45 z + 0.475, roots 0.95 and -0.5.
            ("companion", vec![0.45, 0.475, 1.0, 0.0], 2, 0.95),
            ("opposite signs", vec![0.0, 1.0, 1.0, 0.0], 2, 1.0),
            ("two complex pairs", mixed, 4, 0.9),
            // Companion of z³ = 0.512, three roots of modulus 0.8.
            (
                "cube roots",
                vec![0.0, 0.0, 0.512, 1.0, 0.0, 0.0, 0.0, 1.0, 0.0],
                3,
                0.8,
            ),
        ] {
            let got = spectral_radius(&a, n);
            assert!((got - expected).abs() < 1e-6, "{what}: {got} != {expected}");
        }
    }

    fn context(data: Vec<Vec<f64>>) -> MultiSeriesContext {
        MultiSeriesContext {
            matrix: crate::multivariate::ColumnarMatrix {
                timestamps: (0..data[0].len() as i64).collect(),
                series_ids: (0..data.len()).map(|i| format!("s{i}")).collect(),
                data,
            },
        }
    }

    /// An exact linear relation is recovered whatever unit and offset the
    /// predictors are recorded in.
    #[test]
    fn linear_regression_is_exact_in_any_unit() {
        for (scale, offset) in [(1.0, 0.0), (1e-6, 0.0), (1e6, 0.0), (1e-2, 1e6)] {
            let shape = |i: usize, f: f64| (i as f64 * f).sin();
            let x1: Vec<f64> = (0..50).map(|i| offset + scale * shape(i, 0.7)).collect();
            let x2: Vec<f64> = (0..50).map(|i| shape(i, 0.31)).collect();
            let y: Vec<f64> = (0..50)
                .map(|i| 5.0 + 3.0 * shape(i, 0.7) - 2.0 * shape(i, 0.31))
                .collect();
            let expected = y[49];
            let mut m = MultiLinearRegression::new();
            m.fit(&context(vec![y, x1, x2]), 0).unwrap();
            let got = m.predict(1).unwrap().predictions[0][0];
            assert!(
                (got - expected).abs() < 1e-6,
                "scale {scale} offset {offset}: {got} != {expected}"
            );
            assert!((m.coefficients[1] + 2.0).abs() < 1e-6);
            assert!((m.r_squared - 1.0).abs() < 1e-9);
        }
    }

    /// A noiseless VAR(1) around a large mean continues exactly.
    #[test]
    fn var_continues_a_noiseless_system_exactly() {
        let mean = [1e5, 0.02];
        let unit = [10.0, 1e-3];
        let mut state = [[1.0, 0.0]; 41];
        for t in 1..41 {
            let [a, b] = state[t - 1];
            state[t] = [0.9 * a - 0.3 * b, 0.3 * a + 0.9 * b];
        }
        let series = |s: usize, range: std::ops::Range<usize>| -> Vec<f64> {
            range.map(|t| mean[s] + unit[s] * state[t][s]).collect()
        };
        let mut m = VarModel::new(Some(1));
        m.fit(&context(vec![series(0, 0..36), series(1, 0..36)]), 0)
            .unwrap();
        let r = m.predict(5).unwrap();
        for s in 0..2 {
            for (got, want) in r.predictions[s].iter().zip(series(s, 36..41)) {
                assert!(
                    (got - want).abs() < 1e-5 * unit[s],
                    "series {s}: {got} != {want}"
                );
            }
        }
    }

    #[test]
    fn var_fit_and_predict() {
        let n = 200;
        let ts: Vec<i64> = (0..n as i64).map(|i| i * 1_000_000_000).collect();
        let s1: Vec<f64> = (0..n)
            .map(|i| (i as f64 * 0.05).sin() * 10.0 + 50.0)
            .collect();
        let s2: Vec<f64> = (0..n)
            .map(|i| (i as f64 * 0.05).cos() * 10.0 + 50.0)
            .collect();
        let ctx = MultiSeriesContext::build(
            vec![
                ("s1".to_string(), ts.clone(), s1),
                ("s2".to_string(), ts, s2),
            ],
            None,
        )
        .unwrap();

        let mut model = VarModel::new(Some(2));
        model.fit(&ctx, 0).unwrap();
        let result = model.predict(10).unwrap();
        assert_eq!(result.predictions.len(), 2); // both series
        assert_eq!(result.predictions[0].len(), 10);
        assert_eq!(result.predictions[1].len(), 10);
    }

    #[test]
    fn var_predictor_importance() {
        let n = 200;
        let ts: Vec<i64> = (0..n as i64).map(|i| i * 1_000_000_000).collect();
        let s1: Vec<f64> = (0..n).map(|i| i as f64).collect();
        let s2: Vec<f64> = (0..n).map(|i| i as f64 * 2.0).collect();
        let ctx = MultiSeriesContext::build(
            vec![
                ("s1".to_string(), ts.clone(), s1),
                ("s2".to_string(), ts, s2),
            ],
            None,
        )
        .unwrap();

        let mut model = VarModel::new(Some(1));
        model.fit(&ctx, 0).unwrap();
        let result = model.predict(5).unwrap();
        assert_eq!(result.predictor_importance.len(), 2);
    }

    #[test]
    fn granger_causality_detects_cause() {
        // s2(t) = 0.8 * s1(t-1) + noise → s1 Granger-causes s2
        let n = 300;
        let ts: Vec<i64> = (0..n as i64).map(|i| i * 1_000_000_000).collect();
        // Simple deterministic "pseudo-random" via LCG
        let mut rng_state: u64 = 42;
        let mut pseudo_rand = || -> f64 {
            rng_state = rng_state.wrapping_mul(6364136223846793005).wrapping_add(1);
            ((rng_state >> 33) as f64 / (1u64 << 31) as f64 - 0.5) * 0.5
        };

        let s1: Vec<f64> = (0..n).map(|i| (i as f64 * 0.1).sin() * 5.0).collect();
        let mut s2 = vec![0.0; n];
        for i in 1..n {
            s2[i] = 0.8 * s1[i - 1] + pseudo_rand();
        }

        let ctx = MultiSeriesContext::build(
            vec![
                ("s1".to_string(), ts.clone(), s1),
                ("s2".to_string(), ts, s2),
            ],
            None,
        )
        .unwrap();

        let mut model = VarModel::new(Some(2));
        model.fit(&ctx, 0).unwrap();

        let results = model.granger_causality(&ctx).unwrap();
        assert_eq!(results.len(), 2); // s1→s2 and s2→s1

        let s1_causes_s2 = results
            .iter()
            .find(|r| r.cause == "s1" && r.effect == "s2")
            .unwrap();
        assert!(
            s1_causes_s2.significant,
            "s1 should Granger-cause s2: F={:.3}, p={:.4}",
            s1_causes_s2.f_statistic, s1_causes_s2.p_value
        );
        assert!(s1_causes_s2.f_statistic > 1.0);
        assert!(s1_causes_s2.p_value < 0.05);
    }

    #[test]
    fn granger_requires_fitted_model() {
        let n = 100;
        let ts: Vec<i64> = (0..n as i64).map(|i| i * 1_000_000_000).collect();
        let s1: Vec<f64> = (0..n).map(|i| i as f64).collect();
        let s2: Vec<f64> = (0..n).map(|i| (i as f64).sqrt()).collect();
        let ctx = MultiSeriesContext::build(
            vec![
                ("s1".to_string(), ts.clone(), s1),
                ("s2".to_string(), ts, s2),
            ],
            None,
        )
        .unwrap();

        let model = VarModel::new(Some(1));
        let err = model.granger_causality(&ctx);
        assert!(err.is_err());
    }

    // ── The F-distribution survival function, against ground truth ──
    //
    // `f_distribution_sf` decides every Granger p-value. These assert against
    // closed forms rather than another implementation: for these parameter pairs
    // the survival function is an elementary expression, so the assertion is
    // ground truth with no third-party install. Comparing against the regularised
    // incomplete beta would be circular — that is what the code computes.

    /// `F(2, d₂)`: `sf(x) = (1 + 2x/d₂)^(−d₂/2)`, from `I_z(a,1) = z^a`.
    #[test]
    fn f_distribution_sf_matches_the_closed_form_for_d1_eq_2() {
        for d2 in [1.0_f64, 2.0, 3.0, 5.0, 10.0, 30.0, 100.0, 500.0] {
            for x in [0.01_f64, 0.1, 0.5, 1.0, 2.0, 3.5, 5.0, 10.0, 50.0, 1000.0] {
                let expected = (1.0 + 2.0 * x / d2).powf(-d2 / 2.0);
                let got = f_distribution_sf(x, 2.0, d2);
                assert!(
                    (got - expected).abs() < 1e-9,
                    "F(2, {d2}) at {x}: got {got:.12}, closed form {expected:.12}"
                );
            }
        }
    }

    /// `F(d₁, 2)`: `sf(x) = 1 − (d₁x/(2 + d₁x))^(d₁/2)`, from `I_z(1,b) = 1−(1−z)^b`.
    #[test]
    fn f_distribution_sf_matches_the_closed_form_for_d2_eq_2() {
        for d1 in [1.0_f64, 2.0, 3.0, 5.0, 10.0, 30.0, 100.0] {
            for x in [0.01_f64, 0.1, 0.5, 1.0, 2.0, 3.5, 5.0, 10.0, 50.0, 1000.0] {
                let expected = 1.0 - (d1 * x / (2.0 + d1 * x)).powf(d1 / 2.0);
                let got = f_distribution_sf(x, d1, 2.0);
                assert!(
                    (got - expected).abs() < 1e-9,
                    "F({d1}, 2) at {x}: got {got:.12}, closed form {expected:.12}"
                );
            }
        }
    }

    /// `F(1,1)` is the square of a standard Cauchy: `sf(x) = 1 − (2/π)·atan(√x)`.
    #[test]
    fn f_distribution_sf_matches_the_closed_form_for_one_and_one() {
        for x in [0.001_f64, 0.01, 0.1, 0.5, 1.0, 2.0, 7.0, 100.0, 10_000.0] {
            let expected = 1.0 - 2.0 / std::f64::consts::PI * x.sqrt().atan();
            let got = f_distribution_sf(x, 1.0, 1.0);
            assert!(
                (got - expected).abs() < 1e-9,
                "F(1, 1) at {x}: got {got:.12}, closed form {expected:.12}"
            );
        }
    }

    /// `sf_{F(d₁,d₂)}(x) = 1 − sf_{F(d₂,d₁)}(1/x)`.
    ///
    /// The reciprocal of an `F(d₁,d₂)` variate is `F(d₂,d₁)`. This holds for every
    /// parameter pair, so it covers the region the closed forms cannot reach and
    /// exercises the argument-swapping branch of the continued fraction.
    #[test]
    fn f_distribution_sf_is_consistent_under_reciprocal() {
        for d1 in [1.0_f64, 3.0, 7.0, 12.0, 40.0] {
            for d2 in [1.0_f64, 3.0, 7.0, 12.0, 40.0] {
                for x in [0.05_f64, 0.3, 1.0, 2.5, 9.0, 60.0] {
                    let a = f_distribution_sf(x, d1, d2);
                    let b = 1.0 - f_distribution_sf(1.0 / x, d2, d1);
                    assert!(
                        (a - b).abs() < 1e-9,
                        "F({d1},{d2}) at {x}: {a:.12} vs reciprocal identity {b:.12}"
                    );
                }
            }
        }
    }

    /// A survival function is in `[0, 1]` and non-increasing.
    #[test]
    fn f_distribution_sf_is_a_survival_function() {
        for d1 in [1.0_f64, 2.0, 5.0, 17.0] {
            for d2 in [1.0_f64, 2.0, 5.0, 17.0] {
                let mut previous = f64::INFINITY;
                for k in 0..200 {
                    let x = f64::from(k) * 0.25 + 0.01;
                    let v = f_distribution_sf(x, d1, d2);
                    assert!((0.0..=1.0).contains(&v), "F({d1},{d2}) at {x}: {v}");
                    assert!(v <= previous + 1e-12, "F({d1},{d2}) increased at {x}");
                    previous = v;
                }
            }
        }
    }

    #[test]
    fn f_distribution_sf_matches_scipy() {
        // `scipy.stats.f.sf`, generated with the venv in this repository.
        // Ground-truth closed forms cover d1=2, d2=2 and (1,1); this table
        // covers the parameter pairs that have no elementary form, which is
        // where the continued fraction actually earns its place.
        const SCIPY: &[(f64, f64, f64, f64)] = &[
            (0.05_f64, 1.0, 1.0, 8.599_513_039_068_979e-1),
            (0.5_f64, 1.0, 1.0, 6.081_734_479_693_929e-1),
            (1.0_f64, 1.0, 1.0, 5.000_000_000_000_001e-1),
            (2.5_f64, 1.0, 1.0, 3.590_170_359_713_762e-1),
            (5.0_f64, 1.0, 1.0, 2.677_204_728_012_301e-1),
            (20.0_f64, 1.0, 1.0, 1.400_486_960_931_020_5e-1),
            (200.0_f64, 1.0, 1.0, 4.494_101_372_651_411e-2),
            (0.05_f64, 1.0, 3.0, 8.374_248_972_889_173e-1),
            (0.5_f64, 1.0, 3.0, 5.304_777_709_329_569e-1),
            (1.0_f64, 1.0, 3.0, 3.910_022_189_557_707e-1),
            (2.5_f64, 1.0, 3.0, 2.119_854_426_726_486_8e-1),
            (5.0_f64, 1.0, 3.0, 1.113_671_547_140_838_7e-1),
            (20.0_f64, 1.0, 3.0, 2.083_515_119_618_485e-2),
            (200.0_f64, 1.0, 3.0, 7.658_843_583_400_378e-4),
            (0.05_f64, 1.0, 5.0, 8.319_122_479_866_876e-1),
            (0.5_f64, 1.0, 5.0, 5.110_840_804_302_803e-1),
            (1.0_f64, 1.0, 5.0, 3.632_174_676_491_225_5e-1),
            (2.5_f64, 1.0, 5.0, 1.746_878_142_641_194_2e-1),
            (5.0_f64, 1.0, 5.0, 7.558_681_842_161_245e-2),
            (20.0_f64, 1.0, 5.0, 6.566_271_827_563_008e-3),
            (200.0_f64, 1.0, 5.0, 3.182_292_826_705_155e-5),
            (0.05_f64, 1.0, 7.0, 8.294_489_446_380_614e-1),
            (0.5_f64, 1.0, 7.0, 5.023_540_170_799_178e-1),
            (1.0_f64, 1.0, 7.0, 3.506_166_628_202_073_7e-1),
            (2.5_f64, 1.0, 7.0, 1.578_593_227_958_298_7e-1),
            (5.0_f64, 1.0, 7.0, 6.042_742_018_442_884e-2),
            (20.0_f64, 1.0, 7.0, 2.893_495_120_607_208e-3),
            (200.0_f64, 1.0, 7.0, 2.097_359_711_842_887e-6),
            (0.05_f64, 1.0, 10.0, 8.275_651_592_009_66e-1),
            (0.5_f64, 1.0, 10.0, 4.956_475_043_831_195_5e-1),
            (1.0_f64, 1.0, 10.0, 3.408_931_323_020_597_5e-1),
            (2.5_f64, 1.0, 10.0, 1.449_276_054_040_804_8e-1),
            (5.0_f64, 1.0, 10.0, 4.933_219_563_992_176_4e-2),
            (20.0_f64, 1.0, 10.0, 1.193_466_830_020_324_4e-3),
            (200.0_f64, 1.0, 10.0, 6.149_001_368_036_42e-8),
            (0.05_f64, 1.0, 30.0, 8.245_790_072_177_894e-1),
            (0.5_f64, 1.0, 30.0, 4.849_569_686_830_377e-1),
            (1.0_f64, 1.0, 30.0, 3.253_086_154_260_302_3e-1),
            (2.5_f64, 1.0, 30.0, 1.243_334_200_465_653_3e-1),
            (5.0_f64, 1.0, 30.0, 3.293_630_592_563_78e-2),
            (20.0_f64, 1.0, 30.0, 1.029_210_178_637_816_9e-4),
            (200.0_f64, 1.0, 30.0, 8.298_453_462_587_944e-15),
            (0.05_f64, 1.0, 100.0, 8.235_194_441_364_071e-1),
            (0.5_f64, 1.0, 100.0, 4.811_446_769_857_403_7e-1),
            (1.0_f64, 1.0, 100.0, 3.197_241_557_841_232e-1),
            (2.5_f64, 1.0, 100.0, 1.170_041_896_091_983_8e-1),
            (5.0_f64, 1.0, 100.0, 2.756_960_066_604_534_4e-2),
            (20.0_f64, 1.0, 100.0, 2.049_634_555_794_899_3e-5),
            (200.0_f64, 1.0, 100.0, 1.351_242_379_602_169_4e-25),
            (0.05_f64, 1.0, 500.0, 8.231_546_038_971_818e-1),
            (0.5_f64, 1.0, 500.0, 4.798_295_396_595_345_7e-1),
            (1.0_f64, 1.0, 500.0, 3.177_942_072_606_256e-1),
            (2.5_f64, 1.0, 500.0, 1.144_786_392_733_747_5e-1),
            (5.0_f64, 1.0, 500.0, 2.578_771_199_599_521_8e-2),
            (20.0_f64, 1.0, 500.0, 9.592_901_087_300_635e-6),
            (200.0_f64, 1.0, 500.0, 1.950_412_009_179_663e-38),
            (0.05_f64, 3.0, 1.0, 9.791_648_488_038_152e-1),
            (0.5_f64, 3.0, 1.0, 7.477_845_036_444_957e-1),
            (1.0_f64, 3.0, 1.0, 6.089_977_810_442_295e-1),
            (2.5_f64, 3.0, 1.0, 4.279_966_192_993_59e-1),
            (5.0_f64, 3.0, 1.0, 3.149_623_575_257_075e-1),
            (20.0_f64, 3.0, 1.0, 1.625_751_027_110_831_4e-1),
            (200.0_f64, 3.0, 1.0, 5.192_211_792_598_956e-2),
            (0.05_f64, 3.0, 3.0, 9.826_133_295_298_128e-1),
            (0.5_f64, 3.0, 3.0, 7.082_085_942_090_715e-1),
            (1.0_f64, 3.0, 3.0, 5.000_000_000_000_001e-1),
            (2.5_f64, 3.0, 3.0, 2.357_618_226_542_65e-1),
            (5.0_f64, 3.0, 3.0, 1.095_510_187_085_240_3e-1),
            (20.0_f64, 3.0, 3.0, 1.738_667_047_018_715_6e-2),
            (200.0_f64, 3.0, 3.0, 5.948_473_159_638_333e-4),
            (0.05_f64, 3.0, 5.0, 9.835_627_319_613_537e-1),
            (0.5_f64, 3.0, 5.0, 6.984_526_373_049_242e-1),
            (1.0_f64, 3.0, 5.0, 4.648_547_899_936_353_3e-1),
            (2.5_f64, 3.0, 5.0, 1.739_276_579_365_1e-1),
            (5.0_f64, 3.0, 5.0, 5.766_888_562_243_733e-2),
            (20.0_f64, 3.0, 5.0, 3.250_005_065_191_810_5e-3),
            (200.0_f64, 3.0, 5.0, 1.261_190_950_980_022_2e-5),
            (0.05_f64, 3.0, 7.0, 9.840_063_156_479_888e-1),
            (0.5_f64, 3.0, 7.0, 6.940_363_875_688_136e-1),
            (1.0_f64, 3.0, 7.0, 4.470_796_134_684_835e-1),
            (2.5_f64, 3.0, 7.0, 1.435_094_562_789_392_7e-1),
            (5.0_f64, 3.0, 7.0, 3.667_335_421_818_645e-2),
            (20.0_f64, 3.0, 7.0, 8.225_792_466_075_144e-4),
            (200.0_f64, 3.0, 7.0, 3.817_227_678_744_054_4e-7),
            (0.05_f64, 3.0, 10.0, 9.843_549_357_040_79e-1),
            (0.5_f64, 3.0, 10.0, 6.906_222_455_335_574e-1),
            (1.0_f64, 3.0, 10.0, 4.323_372_030_216_968e-1),
            (2.5_f64, 3.0, 10.0, 1.190_395_626_582_781_6e-1),
            (5.0_f64, 3.0, 10.0, 2.261_392_275_109_628_4e-2),
            (20.0_f64, 3.0, 10.0, 1.511_650_265_860_084_4e-4),
            (200.0_f64, 3.0, 10.0, 3.183_148_174_576_168_7e-9),
            (0.05_f64, 3.0, 30.0, 9.849_263_153_922_542e-1),
            (0.5_f64, 3.0, 30.0, 6.851_195_412_952_075e-1),
            (1.0_f64, 3.0, 30.0, 4.063_572_668_729_493e-1),
            (2.5_f64, 3.0, 30.0, 7.847_395_791_463_87e-2),
            (5.0_f64, 3.0, 30.0, 6.254_870_601_873_435e-3),
            (20.0_f64, 3.0, 30.0, 2.587_600_271_284_227e-7),
            (200.0_f64, 3.0, 30.0, 6.425_629_332_909_392e-20),
            (0.05_f64, 3.0, 100.0, 9.851_351_172_793_991e-1),
            (0.5_f64, 3.0, 100.0, 6.831_325_288_938_818e-1),
            (1.0_f64, 3.0, 100.0, 3.961_862_496_180_044e-1),
            (2.5_f64, 3.0, 100.0, 6.383_295_997_908_654e-2),
            (5.0_f64, 3.0, 100.0, 2.844_573_100_886_653e-3),
            (20.0_f64, 3.0, 100.0, 3.112_606_226_774_384_6e-10),
            (200.0_f64, 3.0, 100.0, 4.144_844_518_612_426e-42),
            (0.05_f64, 3.0, 500.0, 9.852_077_993_840_09e-1),
            (0.5_f64, 3.0, 500.0, 6.824_432_968_133_542e-1),
            (1.0_f64, 3.0, 500.0, 3.925_476_468_585_115_7e-1),
            (2.5_f64, 3.0, 500.0, 5.881_163_820_983_985e-2),
            (5.0_f64, 3.0, 500.0, 2.001_302_671_949_856e-3),
            (20.0_f64, 3.0, 500.0, 2.948_423_715_311_517_2e-12),
            (200.0_f64, 3.0, 500.0, 3.277_206_998_069_135e-85),
            (0.05_f64, 5.0, 1.0, 9.934_337_281_724_37e-1),
            (0.5_f64, 5.0, 1.0, 7.835_627_707_303_144e-1),
            (1.0_f64, 5.0, 1.0, 6.367_825_323_508_775e-1),
            (2.5_f64, 5.0, 1.0, 4.451_217_169_436_3e-1),
            (5.0_f64, 5.0, 1.0, 3.265_715_644_624_462_3e-1),
            (20.0_f64, 5.0, 1.0, 1.680_877_520_133_123e-1),
            (200.0_f64, 5.0, 1.0, 5.363_087_276_333_012e-2),
            (0.05_f64, 5.0, 3.0, 9.967_499_949_348_082e-1),
            (0.5_f64, 5.0, 3.0, 7.673_760_819_999_214e-1),
            (1.0_f64, 5.0, 3.0, 5.351_452_100_063_651e-1),
            (2.5_f64, 5.0, 3.0, 2.405_360_338_406_623_6e-1),
            (5.0_f64, 5.0, 3.0, 1.078_163_782_679_175_8e-1),
            (20.0_f64, 5.0, 3.0, 1.643_726_803_864_62e-2),
            (200.0_f64, 5.0, 3.0, 5.539_101_145_966_495e-4),
            (0.05_f64, 5.0, 5.0, 9.974_477_392_801_275e-1),
            (0.5_f64, 5.0, 5.0, 7.674_886_808_696_213e-1),
            (1.0_f64, 5.0, 5.0, 5.000_000_000_000_001e-1),
            (2.5_f64, 5.0, 5.0, 1.686_841_555_429_12e-1),
            (5.0_f64, 5.0, 5.0, 5.096_973_941_492_917_4e-2),
            (20.0_f64, 5.0, 5.0, 2.552_260_719_872_432_3e-3),
            (200.0_f64, 5.0, 5.0, 9.433_866_982_533_933e-6),
            (0.05_f64, 5.0, 7.0, 9.977_457_456_693_496e-1),
            (0.5_f64, 5.0, 7.0, 7.685_843_297_279_157e-1),
            (1.0_f64, 5.0, 7.0, 4.812_939_129_582_055e-1),
            (2.5_f64, 5.0, 7.0, 1.320_062_236_078_406_7e-1),
            (5.0_f64, 5.0, 7.0, 2.874_617_655_405_799e-2),
            (20.0_f64, 5.0, 7.0, 5.139_310_327_531_792e-4),
            (200.0_f64, 5.0, 7.0, 2.155_804_614_637_414e-7),
            (0.05_f64, 5.0, 10.0, 9.979_679_819_314_153e-1),
            (0.5_f64, 5.0, 10.0, 7.700_248_806_501_017e-1),
            (1.0_f64, 5.0, 10.0, 4.651_194_265_378_001_4e-1),
            (2.5_f64, 5.0, 10.0, 1.020_022_766_442_697_7e-1),
            (5.0_f64, 5.0, 10.0, 1.486_880_040_811_298_2e-2),
            (20.0_f64, 5.0, 10.0, 6.472_349_610_750_509e-5),
            (200.0_f64, 5.0, 10.0, 1.102_329_910_570_809e-9),
            (0.05_f64, 5.0, 30.0, 9.983_102_236_198_341e-1),
            (0.5_f64, 5.0, 30.0, 7.737_335_937_035_952e-1),
            (1.0_f64, 5.0, 30.0, 4.346_488_763_398_733e-1),
            (2.5_f64, 5.0, 30.0, 5.244_410_472_445_027_6e-2),
            (5.0_f64, 5.0, 30.0, 1.896_967_469_088_041_7e-3),
            (20.0_f64, 5.0, 30.0, 9.581_174_502_890_943e-9),
            (200.0_f64, 5.0, 30.0, 4.352_520_121_551_445e-22),
            (0.05_f64, 5.0, 100.0, 9.984_286_736_809_271e-1),
            (0.5_f64, 5.0, 100.0, 7.755_895_192_354_815e-1),
            (1.0_f64, 5.0, 100.0, 4.218_298_943_719_714_4e-1),
            (2.5_f64, 5.0, 100.0, 3.544_824_945_021_782e-2),
            (5.0_f64, 5.0, 100.0, 3.953_080_102_324_142_3e-4),
            (20.0_f64, 5.0, 100.0, 8.923_890_603_183_405e-14),
            (200.0_f64, 5.0, 100.0, 2.043_831_493_329_358_6e-50),
            (0.05_f64, 5.0, 500.0, 9.984_690_929_254_346e-1),
            (0.5_f64, 5.0, 500.0, 7.763_082_744_903_42e-1),
            (1.0_f64, 5.0, 500.0, 4.170_943_401_351_524e-1),
            (2.5_f64, 5.0, 500.0, 2.989_775_590_717_396_3e-2),
            (5.0_f64, 5.0, 500.0, 1.764_704_885_541_849_8e-4),
            (20.0_f64, 5.0, 500.0, 3.364_299_050_353_227e-18),
            (200.0_f64, 5.0, 500.0, 8.577_660_241_290_851e-117),
            (0.05_f64, 7.0, 1.0, 9.971_065_048_793_928e-1),
            (0.5_f64, 7.0, 1.0, 7.997_999_258_337_599e-1),
            (1.0_f64, 7.0, 1.0, 6.493_833_371_797_926e-1),
            (2.5_f64, 7.0, 1.0, 4.528_161_585_563_629e-1),
            (5.0_f64, 7.0, 1.0, 3.317_689_599_284_96e-1),
            (20.0_f64, 7.0, 1.0, 1.705_510_553_619_384_6e-1),
            (200.0_f64, 7.0, 1.0, 5.439_421_527_116_384e-2),
            (0.05_f64, 7.0, 3.0, 9.991_774_207_533_924e-1),
            (0.5_f64, 7.0, 3.0, 7.973_063_575_133_491e-1),
            (1.0_f64, 7.0, 3.0, 5.529_203_865_315_162e-1),
            (2.5_f64, 7.0, 3.0, 2.424_975_282_447_001e-1),
            (5.0_f64, 7.0, 3.0, 1.068_320_443_375_101_9e-1),
            (20.0_f64, 7.0, 3.0, 1.599_368_435_201_107_8e-2),
            (200.0_f64, 7.0, 3.0, 5.354_274_210_490_03e-4),
            (0.05_f64, 7.0, 5.0, 9.994_860_689_672_468e-1),
            (0.5_f64, 7.0, 5.0, 8.043_267_551_331_769e-1),
            (1.0_f64, 7.0, 5.0, 5.187_060_870_417_941e-1),
            (2.5_f64, 7.0, 5.0, 1.651_665_724_962_968_2e-1),
            (5.0_f64, 7.0, 5.0, 4.758_354_977_857_251_5e-2),
            (20.0_f64, 7.0, 5.0, 2.254_254_330_650_468e-3),
            (200.0_f64, 7.0, 5.0, 8.156_429_888_424_49e-6),
            (0.05_f64, 7.0, 7.0, 9.996_005_787_903_773e-1),
            (0.5_f64, 7.0, 7.0, 8.096_434_091_615_682e-1),
            (1.0_f64, 7.0, 7.0, 4.999_999_999_999_998_3e-1),
            (2.5_f64, 7.0, 7.0, 1.248_783_321_232_528_3e-1),
            (5.0_f64, 7.0, 7.0, 2.493_361_528_444_257_3e-2),
            (20.0_f64, 7.0, 7.0, 3.994_212_096_226_762_7e-4),
            (200.0_f64, 7.0, 7.0, 1.602_201_087_428_974_8e-7),
            (0.05_f64, 7.0, 10.0, 9.996_785_729_851_23e-1),
            (0.5_f64, 7.0, 10.0, 8.150_431_465_936_292e-1),
            (1.0_f64, 7.0, 10.0, 4.834_025_108_823_465e-1),
            (2.5_f64, 7.0, 10.0, 9.167_374_844_440_98e-2),
            (5.0_f64, 7.0, 10.0, 1.146_120_704_541_107_4e-2),
            (20.0_f64, 7.0, 10.0, 4.017_926_806_906_255e-5),
            (200.0_f64, 7.0, 10.0, 6.221_655_538_495_649e-10),
            (0.05_f64, 7.0, 30.0, 9.997_853_615_351_379e-1),
            (0.5_f64, 7.0, 30.0, 8.269_609_583_211_951e-1),
            (1.0_f64, 7.0, 30.0, 4.505_706_879_613_486e-1),
            (2.5_f64, 7.0, 30.0, 3.777_766_128_993_187_4e-2),
            (5.0_f64, 7.0, 30.0, 7.711_805_851_010_107e-4),
            (20.0_f64, 7.0, 30.0, 1.100_187_450_229_647_2e-9),
            (200.0_f64, 7.0, 30.0, 2.202_044_443_436_217_8e-23),
            (0.05_f64, 7.0, 100.0, 9.998_183_096_039_113e-1),
            (0.5_f64, 7.0, 100.0, 8.325_416_801_853_718e-1),
            (1.0_f64, 7.0, 100.0, 4.359_080_275_908_213_7e-1),
            (2.5_f64, 7.0, 100.0, 2.075_541_485_050_993e-2),
            (5.0_f64, 7.0, 100.0, 6.953_028_285_653_315e-5),
            (20.0_f64, 7.0, 100.0, 1.522_620_759_402_403_3e-16),
            (200.0_f64, 7.0, 100.0, 7.676_461_532_132_527e-56),
            (0.05_f64, 7.0, 500.0, 9.998_290_563_503_065e-1),
            (0.5_f64, 7.0, 500.0, 8.346_733_652_780_742e-1),
            (1.0_f64, 7.0, 500.0, 4.303_267_111_651_259e-1),
            (2.5_f64, 7.0, 500.0, 1.564_022_931_445_676_8e-2),
            (5.0_f64, 7.0, 500.0, 1.724_493_926_108_725_2e-5),
            (20.0_f64, 7.0, 500.0, 1.105_913_154_993_826_2e-23),
            (200.0_f64, 7.0, 500.0, 1.602_972_532_619_707_2e-140),
            (0.05_f64, 10.0, 1.0, 9.988_065_331_699_797e-1),
            (0.5_f64, 10.0, 1.0, 8.123_301_291_303_971e-1),
            (1.0_f64, 10.0, 1.0, 6.591_068_676_979_402e-1),
            (2.5_f64, 10.0, 1.0, 4.587_204_829_251_881e-1),
            (5.0_f64, 10.0, 1.0, 3.357_485_282_688_647_5e-1),
            (20.0_f64, 10.0, 1.0, 1.724_348_407_990_325e-1),
            (200.0_f64, 10.0, 1.0, 5.497_784_197_229_169e-2),
            (0.05_f64, 10.0, 3.0, 9.998_488_349_734_14e-1),
            (0.5_f64, 10.0, 3.0, 8.219_925_926_248_246e-1),
            (1.0_f64, 10.0, 3.0, 5.676_627_969_783_027e-1),
            (2.5_f64, 10.0, 3.0, 2.439_174_274_603_792_3e-1),
            (5.0_f64, 10.0, 3.0, 1.059_818_885_792_791_2e-1),
            (20.0_f64, 10.0, 3.0, 1.564_506_429_592_112_5e-2),
            (200.0_f64, 10.0, 3.0, 5.211_599_742_799_054e-4),
            (0.05_f64, 10.0, 5.0, 9.999_352_765_038_925e-1),
            (0.5_f64, 10.0, 5.0, 8.358_050_491_002_612e-1),
            (1.0_f64, 10.0, 5.0, 5.348_805_734_621_997e-1),
            (2.5_f64, 10.0, 5.0, 1.618_347_415_219_576_2e-1),
            (5.0_f64, 10.0, 5.0, 4.480_822_975_357_040_5e-2),
            (20.0_f64, 10.0, 5.0, 2.032_018_068_584_613e-3),
            (200.0_f64, 10.0, 5.0, 7.234_158_868_087_465e-6),
            (0.05_f64, 10.0, 7.0, 9.999_598_207_319_309e-1),
            (0.5_f64, 10.0, 7.0, 8.454_966_997_285_922e-1),
            (1.0_f64, 10.0, 7.0, 5.165_974_891_176_535e-1),
            (2.5_f64, 10.0, 7.0, 1.183_060_618_644_493_1e-1),
            (5.0_f64, 10.0, 7.0, 2.191_557_852_489_411_6e-2),
            (20.0_f64, 10.0, 7.0, 3.214_270_148_770_766e-4),
            (200.0_f64, 10.0, 7.0, 1.246_086_026_245_263_5e-7),
            (0.05_f64, 10.0, 10.0, 9.999_737_541_172_163e-1),
            (0.5_f64, 10.0, 10.0, 8.551_541_939_744_957e-1),
            (1.0_f64, 10.0, 10.0, 5.000_000_000_000_001e-1),
            (2.5_f64, 10.0, 10.0, 8.225_366_322_272_007e-2),
            (5.0_f64, 10.0, 10.0, 8.950_061_601_381_901e-3),
            (20.0_f64, 10.0, 10.0, 2.624_588_278_370_414_6e-5),
            (200.0_f64, 10.0, 10.0, 3.777_237_977_079_334e-10),
            (0.05_f64, 10.0, 30.0, 9.999_886_383_739_246e-1),
            (0.5_f64, 10.0, 30.0, 8.763_612_630_739_956e-1),
            (1.0_f64, 10.0, 30.0, 4.654_242_904_944_112e-1),
            (2.5_f64, 10.0, 30.0, 2.556_200_682_455_132e-2),
            (5.0_f64, 10.0, 30.0, 2.814_713_926_752_866e-4),
            (20.0_f64, 10.0, 30.0, 1.238_523_030_227_409_6e-10),
            (200.0_f64, 10.0, 30.0, 1.283_889_691_329_897_6e-24),
            (0.05_f64, 10.0, 100.0, 9.999_921_314_059_984e-1),
            (0.5_f64, 10.0, 100.0, 8.863_503_911_530_737e-1),
            (1.0_f64, 10.0, 100.0, 4.488_172_795_604_992e-1),
            (2.5_f64, 10.0, 100.0, 1.009_520_838_004_780_5e-2),
            (5.0_f64, 10.0, 100.0, 7.203_294_285_246_187e-6),
            (20.0_f64, 10.0, 100.0, 9.052_974_736_110_621e-20),
            (200.0_f64, 10.0, 100.0, 2.023_087_478_925_676_3e-61),
            (0.05_f64, 10.0, 500.0, 9.999_931_479_117_107e-1),
            (0.5_f64, 10.0, 500.0, 8.901_834_974_380_145e-1),
            (1.0_f64, 10.0, 500.0, 4.422_289_394_076_182_6e-1),
            (2.5_f64, 10.0, 500.0, 6.181_310_892_451_748e-3),
            (5.0_f64, 10.0, 500.0, 6.122_346_115_150_638e-7),
            (20.0_f64, 10.0, 500.0, 3.451_499_099_408_449_6e-31),
            (200.0_f64, 10.0, 500.0, 1.260_108_905_566_712_7e-167),
            (0.05_f64, 20.0, 1.0, 9.997_665_525_652_514e-1),
            (0.5_f64, 20.0, 1.0, 8.273_216_960_128_282e-1),
            (1.0_f64, 20.0, 1.0, 6.707_434_228_282_909e-1),
            (2.5_f64, 20.0, 1.0, 4.657_462_675_288_914e-1),
            (5.0_f64, 20.0, 1.0, 3.404_734_867_967_272_3e-1),
            (20.0_f64, 20.0, 1.0, 1.746_685_268_748_851_8e-1),
            (200.0_f64, 20.0, 1.0, 5.566_968_855_192_703e-2),
            (0.05_f64, 20.0, 3.0, 9.999_968_983_502_592e-1),
            (0.5_f64, 20.0, 3.0, 8.535_611_969_133_787e-1),
            (1.0_f64, 20.0, 3.0, 5.867_480_859_375_398e-1),
            (2.5_f64, 20.0, 3.0, 2.455_033_268_956_120_8e-1),
            (5.0_f64, 20.0, 3.0, 1.048_551_121_300_250_3e-1),
            (20.0_f64, 20.0, 3.0, 1.521_997_452_120_014_3e-2),
            (200.0_f64, 20.0, 3.0, 5.040_490_534_002_49e-4),
            (0.05_f64, 20.0, 5.0, 9.999_996_332_912_71e-1),
            (0.5_f64, 20.0, 5.0, 8.774_927_553_181_574e-1),
            (1.0_f64, 20.0, 5.0, 5.569_748_153_151_206e-1),
            (2.5_f64, 20.0, 5.0, 1.569_969_392_108_339e-1),
            (5.0_f64, 20.0, 5.0, 4.128_835_849_042_164e-2),
            (20.0_f64, 20.0, 5.0, 1.774_850_437_874_341_7e-3),
            (200.0_f64, 20.0, 5.0, 6.198_937_506_367_039e-6),
            (0.05_f64, 20.0, 7.0, 9.999_999_022_681_04e-1),
            (0.5_f64, 20.0, 7.0, 8.939_292_004_628_931e-1),
            (1.0_f64, 20.0, 7.0, 5.401_531_821_063_319e-1),
            (2.5_f64, 20.0, 7.0, 1.089_237_236_633_195_4e-1),
            (5.0_f64, 20.0, 7.0, 1.823_902_806_509_197_8e-2),
            (20.0_f64, 20.0, 7.0, 2.396_075_955_539_662_8e-4),
            (200.0_f64, 20.0, 7.0, 8.920_495_843_834_883e-8),
            (0.05_f64, 20.0, 10.0, 9.999_999_726_576_813e-1),
            (0.5_f64, 20.0, 10.0, 9.102_172_851_562_5e-1),
            (1.0_f64, 20.0, 10.0, 5.244_995_315_671_086e-1),
            (2.5_f64, 20.0, 10.0, 6.897_514_678_237_858e-2),
            (5.0_f64, 20.0, 10.0, 6.161_513_123_423_422e-3),
            (20.0_f64, 20.0, 10.0, 1.437_064_754_200_605_2e-5),
            (200.0_f64, 20.0, 10.0, 1.895_016_442_662_043_3e-10),
            (0.05_f64, 20.0, 30.0, 9.999_999_984_214_671e-1),
            (0.5_f64, 20.0, 30.0, 9.453_350_776_055_7e-1),
            (1.0_f64, 20.0, 30.0, 4.890_801_931_489_531e-1),
            (2.5_f64, 20.0, 30.0, 1.132_846_370_347_176_2e-2),
            (5.0_f64, 20.0, 30.0, 4.132_575_555_705_573e-5),
            (20.0_f64, 20.0, 30.0, 3.214_720_610_769_998e-12),
            (200.0_f64, 20.0, 30.0, 1.466_612_714_077_889e-26),
            (0.05_f64, 20.0, 100.0, 9.999_999_996_344_979e-1),
            (0.5_f64, 20.0, 100.0, 9.610_073_391_512_228e-1),
            (1.0_f64, 20.0, 100.0, 4.692_089_598_227_433e-1),
            (2.5_f64, 20.0, 100.0, 1.499_776_663_571_476_4e-3),
            (5.0_f64, 20.0, 100.0, 2.632_416_051_112_641_8e-8),
            (20.0_f64, 20.0, 100.0, 1.985_975_732_417_538e-26),
            (200.0_f64, 20.0, 100.0, 2.319_515_191_433_788e-71),
            (0.05_f64, 20.0, 500.0, 9.999_999_997_993_518e-1),
            (0.5_f64, 20.0, 500.0, 9.667_241_763_563_634e-1),
            (1.0_f64, 20.0, 500.0, 4.603_768_778_460_684_6e-1),
            (2.5_f64, 20.0, 500.0, 3.614_471_679_365_32e-4),
            (5.0_f64, 20.0, 500.0, 2.419_896_115_024_529_5e-11),
            (20.0_f64, 20.0, 500.0, 1.351_873_364_707_244e-51),
            (200.0_f64, 20.0, 500.0, 1.201_843_864_451_444_3e-223),
            (0.05_f64, 50.0, 1.0, 9.999_553_080_801_258e-1),
            (0.5_f64, 50.0, 1.0, 8.365_038_281_044_941e-1),
            (1.0_f64, 50.0, 1.0, 6.778_743_548_997_557e-1),
            (2.5_f64, 50.0, 1.0, 4.700_290_002_323_09e-1),
            (5.0_f64, 50.0, 1.0, 3.433_477_708_108_625_4e-1),
            (20.0_f64, 50.0, 1.0, 1.760_256_107_265_665_6e-1),
            (200.0_f64, 50.0, 1.0, 5.608_990_729_137_773e-2),
            (0.05_f64, 50.0, 3.0, 9.999_999_881_840_26e-1),
            (0.5_f64, 50.0, 3.0, 8.740_579_417_973_806e-1),
            (1.0_f64, 50.0, 3.0, 5.993_767_746_957_155e-1),
            (2.5_f64, 50.0, 3.0, 2.464_112_141_782_734e-1),
            (5.0_f64, 50.0, 3.0, 1.041_029_960_001_185_8e-1),
            (20.0_f64, 50.0, 3.0, 1.495_494_664_972_292_7e-2),
            (200.0_f64, 50.0, 3.0, 4.935_306_370_114_788e-4),
            (0.05_f64, 50.0, 5.0, 9.999_999_999_331_19e-1),
            (0.5_f64, 50.0, 5.0, 9.052_470_979_699_002e-1),
            (1.0_f64, 50.0, 5.0, 5.725_055_335_833_61e-1),
            (2.5_f64, 50.0, 5.0, 1.534_912_727_528_461_3e-1),
            (5.0_f64, 50.0, 5.0, 3.901_818_940_991_427e-2),
            (20.0_f64, 50.0, 5.0, 1.621_991_784_701_261_1e-3),
            (200.0_f64, 50.0, 5.0, 5.599_778_288_513_24e-6),
            (0.05_f64, 50.0, 7.0, 9.999_999_999_982_813e-1),
            (0.5_f64, 50.0, 7.0, 9.263_825_817_270_023e-1),
            (1.0_f64, 50.0, 7.0, 5.575_369_842_173_838e-1),
            (2.5_f64, 50.0, 7.0, 1.021_853_712_134_265_7e-1),
            (5.0_f64, 50.0, 7.0, 1.596_566_743_101_228_8e-2),
            (20.0_f64, 50.0, 7.0, 1.955_206_109_766_565e-4),
            (200.0_f64, 50.0, 7.0, 7.102_024_313_914_767e-8),
            (0.05_f64, 50.0, 10.0, 9.999_999_999_999_66e-1),
            (0.5_f64, 50.0, 10.0, 9.468_123_117_221_907e-1),
            (1.0_f64, 50.0, 10.0, 5.436_430_945_196_307e-1),
            (2.5_f64, 50.0, 10.0, 5.958_672_931_842_764e-2),
            (5.0_f64, 50.0, 10.0, 4.615_101_165_139_315e-3),
            (20.0_f64, 50.0, 10.0, 9.266_790_041_201_036e-6),
            (200.0_f64, 50.0, 10.0, 1.158_252_031_677_620_7e-10),
            (0.05_f64, 50.0, 30.0, 9.999_999_999_999_999e-1),
            (0.5_f64, 50.0, 30.0, 9.852_667_345_044_902e-1),
            (1.0_f64, 50.0, 30.0, 5.108_974_983_279_239e-1),
            (2.5_f64, 50.0, 30.0, 4.393_558_041_015_697_4e-3),
            (5.0_f64, 50.0, 30.0, 5.660_692_594_295_936e-6),
            (20.0_f64, 50.0, 30.0, 1.192_477_741_574_441_5e-13),
            (200.0_f64, 50.0, 30.0, 3.224_186_055_438_517_6e-28),
            (0.05_f64, 50.0, 100.0, 9.999_999_999_999_999e-1),
            (0.5_f64, 50.0, 100.0, 9.961_734_860_330_544e-1),
            (1.0_f64, 50.0, 100.0, 4.891_205_078_079_293e-1),
            (2.5_f64, 50.0, 100.0, 5.068_369_209_338_273_5e-5),
            (5.0_f64, 50.0, 100.0, 4.192_942_714_416_357e-12),
            (20.0_f64, 50.0, 100.0, 1.590_676_925_542_226_2e-34),
            (200.0_f64, 50.0, 100.0, 8.434_051_290_315_383e-82),
            (0.05_f64, 50.0, 500.0, 9.999_999_999_999_999e-1),
            (0.5_f64, 50.0, 500.0, 9.984_090_605_193_361e-1),
            (1.0_f64, 50.0, 500.0, 4.771_617_689_801_394e-1),
            (2.5_f64, 50.0, 500.0, 2.900_216_183_887_641_3e-7),
            (5.0_f64, 50.0, 500.0, 7.588_419_680_838_374e-22),
            (20.0_f64, 50.0, 500.0, 5.990_923_934_343_106e-90),
            (200.0_f64, 50.0, 500.0, 1.590_323_134_507_893_6e-297),
        ];
        for &(f, d1, d2, expected) in SCIPY {
            let got = f_distribution_sf(f, d1, d2);
            let tol = 1e-11_f64.max(expected.abs() * 1e-9);
            assert!(
                (got - expected).abs() < tol,
                "F({d1},{d2}) sf({f}): got {got:.17e}, scipy {expected:.17e}"
            );
        }
    }
}
