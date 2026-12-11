//! Compare an explicitly registered local provider with built-in SES on held-out days.
use chronix::{Chronix, ForecastConfig, fields, prelude::*, tags};
use chronix_analytics::forecast::{
    ForecastError, ForecastProvider, ForecastResult,
    diagnostics::{mae, rmse},
};
use chronix_analytics::registry::{PluginInfo, global_registry};
use std::sync::Arc;

const HOUR: i64 = 3_600_000_000_000;

struct Yesterday;
impl ForecastProvider for Yesterday {
    fn forecast(
        &self,
        ts: &[i64],
        y: &[f64],
        horizon: usize,
        confidence: f64,
    ) -> Result<ForecastResult, ForecastError> {
        if y.len() < 48 || ts.windows(2).any(|w| w[1] - w[0] != HOUR) {
            return Err(ForecastError::InvalidInput(
                "need at least two days of hourly readings".into(),
            ));
        }
        let mut errors: Vec<f64> = y[24..].iter().zip(y).map(|(a, b)| a - b).collect();
        errors.sort_by(f64::total_cmp);
        let last = ts[ts.len() - 1];
        let values: Vec<_> = (0..horizon).map(|i| y[y.len() - 24 + i % 24]).collect();
        let tail = (1.0 - confidence) / 2.0;
        let quantile =
            |probability: f64| errors[(probability * (errors.len() - 1) as f64).round() as usize];
        let lower = quantile(tail).min(0.0);
        let upper = quantile(1.0 - tail).max(0.0);
        Ok(ForecastResult {
            timestamps: (1..=horizon).map(|i| last + i as i64 * HOUR).collect(),
            confidence_lower: values.iter().map(|v| v + lower).collect(),
            confidence_upper: values.iter().map(|v| v + upper).collect(),
            values,
            confidence_level: confidence,
        })
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    global_registry()
        .register_forecast_provider(PluginInfo::new("yesterday"), Arc::new(Yesterday))?;
    let dir = tempfile::tempdir()?;
    let db = Chronix::open(ChronixConfig::small(dir.path()))?;
    let key = SeriesKey::new("load", tags! {"meter"=>"A"})?;
    let watts: Vec<_> = (0..8 * 24)
        .map(|i| {
            250.0
                + 100.0 * (std::f64::consts::TAU * (i % 24) as f64 / 24.0).sin()
                + 0.1 * i as f64
                + ((i * 37) % 11) as f64
        })
        .collect();
    let points = watts
        .iter()
        .enumerate()
        .map(|(i, &w)| Point::new(key.clone(), fields! {"watts"=>w}, i as i64 * HOUR))
        .collect::<Result<Vec<_>, _>>()?;
    db.insert_batch(&points)?.into_complete()?;
    for model in ["ses", "yesterday"] {
        let mut actual = Vec::new();
        let mut predicted = Vec::new();
        for day in 3..8 {
            let from = day * 24;
            let fit = db.forecast(
                "load",
                "watts",
                &[("meter", "A")],
                0,
                (from as i64 - 1) * HOUR,
                24,
                Some(ForecastConfig {
                    model: Some(model.into()),
                    ..Default::default()
                }),
            )?;
            let heldout: Vec<_> = (from..from + 24).map(|i| i as i64 * HOUR).collect();
            if fit.timestamps != heldout {
                return Err("forecast timestamps do not match holdout".into());
            }
            actual.extend_from_slice(&watts[from..from + 24]);
            predicted.extend(fit.values);
        }
        println!(
            "{model}  n={}  MAE={:.3} W  RMSE={:.3} W",
            actual.len(),
            mae(&actual, &predicted).ok_or("invalid holdout")?,
            rmse(&actual, &predicted).ok_or("invalid holdout")?
        );
    }
    db.close()?;
    Ok(())
}
