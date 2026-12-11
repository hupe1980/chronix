//! Adapts a caller-owned inference provider to the named forecast registry.
use std::sync::Arc;

use super::{ForecastError, ForecastModel, ForecastResult, ModelParams, ModelType};

/// A caller-owned predictor, such as a local model runtime or a service client.
///
/// A call receives the selected observations, horizon and requested interval confidence. Implementations own
/// transport, credentials, deadlines and any consent required to send data.
/// Register explicitly with [`PluginRegistry::register_forecast_provider`](crate::registry::PluginRegistry::register_forecast_provider).
pub trait ForecastProvider: Send + Sync {
    /// Predict exactly `horizon` future steps from chronological observations.
    fn forecast(
        &self,
        timestamps: &[i64],
        values: &[f64],
        horizon: usize,
        confidence: f64,
    ) -> Result<ForecastResult, ForecastError>;
}

pub(crate) struct ProviderModel {
    provider: Arc<dyn ForecastProvider>,
    timestamps: Vec<i64>,
    values: Vec<f64>,
    params: ModelParams,
}

impl ProviderModel {
    pub(crate) fn new(name: &str, provider: Arc<dyn ForecastProvider>) -> Self {
        Self {
            provider,
            timestamps: Vec::new(),
            values: Vec::new(),
            params: ModelParams::Custom {
                name: name.into(),
                data: Vec::new(),
            },
        }
    }
}

impl ForecastModel for ProviderModel {
    fn fit(&mut self, timestamps: &[i64], values: &[f64]) -> Result<(), ForecastError> {
        super::util::validate_input(timestamps, values)?;
        if timestamps.windows(2).any(|w| w[0] >= w[1]) {
            return Err(ForecastError::InvalidInput("provider training timestamps must strictly increase; select one series or bucket the data".into()));
        }
        self.timestamps.clear();
        self.values.clear();
        self.timestamps.extend_from_slice(timestamps);
        self.values.extend_from_slice(values);
        Ok(())
    }

    fn predict(&self, horizon: usize) -> Result<ForecastResult, ForecastError> {
        self.predict_at_confidence(horizon, 0.95)
    }

    fn predict_at_confidence(
        &self,
        horizon: usize,
        confidence: f64,
    ) -> Result<ForecastResult, ForecastError> {
        if !(confidence > 0.0 && confidence < 1.0) {
            return Err(ForecastError::InvalidInput(
                "forecast confidence must be strictly between zero and one".into(),
            ));
        }
        let last = *self.timestamps.last().ok_or(ForecastError::NotFitted)?;
        if horizon == 0 {
            return Err(ForecastError::InvalidInput(
                "forecast horizon must be positive".into(),
            ));
        }
        let result = self
            .provider
            .forecast(&self.timestamps, &self.values, horizon, confidence)?;
        result.validate_prediction(last, horizon)?;
        result.at_native_confidence(confidence)
    }

    fn update(&mut self, timestamp: i64, value: f64) -> Result<(), ForecastError> {
        if !value.is_finite()
            || self
                .timestamps
                .last()
                .is_some_and(|&last| timestamp <= last)
        {
            return Err(ForecastError::InvalidInput(
                "provider update needs a newer timestamp and a finite value".into(),
            ));
        }
        self.timestamps.push(timestamp);
        self.values.push(value);
        Ok(())
    }

    fn params(&self) -> &ModelParams {
        &self.params
    }

    fn model_type(&self) -> ModelType {
        match &self.params {
            ModelParams::Custom { name, .. } => ModelType::Custom(name.clone()),
            _ => unreachable!("provider parameters are always custom"),
        }
    }
}
