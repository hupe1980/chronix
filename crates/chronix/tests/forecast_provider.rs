//! 054-umbrella-edge-contract/SR-007
use chronix::{ForecastConfig, prelude::*};
use chronix_analytics::forecast::{ForecastError, ForecastProvider, ForecastResult};
use chronix_analytics::registry::{PluginInfo, global_registry};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

struct Probe(AtomicUsize);
impl ForecastProvider for Probe {
    fn forecast(
        &self,
        timestamps: &[i64],
        values: &[f64],
        horizon: usize,
        confidence: f64,
    ) -> Result<ForecastResult, ForecastError> {
        assert_eq!(confidence.to_bits(), 0.8f64.to_bits());
        assert_eq!(timestamps, &(1..=64).collect::<Vec<_>>());
        assert_eq!(values, &(1..=64).map(f64::from).collect::<Vec<_>>());
        let mut result = ForecastResult {
            values: vec![4.0; horizon],
            confidence_lower: vec![3.0; horizon],
            confidence_upper: vec![9.0; horizon],
            timestamps: (65..).take(horizon).collect(),
            confidence_level: confidence,
        };
        match self.0.fetch_add(1, Ordering::Relaxed) {
            0 => {}
            1 => {
                result.values.pop();
            }
            2 => result.values[0] = f64::NAN,
            3 => result.timestamps[0] = 64,
            4 => result.timestamps[1] = 65,
            5 => result.confidence_upper[0] = 2.0,
            6 => result.confidence_level = 0.5,
            7 => result.confidence_level = f64::NAN,
            _ => unreachable!("unexpected provider invocation"),
        }
        Ok(result)
    }
}

#[test]
fn explicit_provider_preserves_native_intervals_and_rejects_malformed_results()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let mut limits = ChronixConfig::small(dir.path());
    limits.analytics.max_training_points = 64;
    limits.analytics.max_forecast_horizon = 3;
    let db = Chronix::open(limits)?;
    let name = "probe_contract";
    let probe = Arc::new(Probe(AtomicUsize::new(0)));
    global_registry().register_forecast_provider(PluginInfo::new(name), probe.clone())?;
    for tag in ["selected", "unselected"] {
        let key = SeriesKey::new("load", tags! {"meter"=>tag})?;
        let rows = (0..=70)
            .map(|i| {
                Point::new(
                    key.clone(),
                    fields! {"w"=> if tag=="selected" {f64::from(i)} else {-1.0}},
                    i64::from(i),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        db.insert_batch(&rows)?.into_complete()?;
    }
    let tags = &[("meter", "selected")];
    let request = |cfg| db.forecast("load", "w", tags, 0, 64, 3, cfg);
    request(None)?;
    db.auto_forecast("load", "w", tags, 0, 64, 3, None)?;
    let config = ForecastConfig {
        model: Some(name.into()),
        confidence: 0.8,
        ..Default::default()
    };
    assert!(
        request(Some(ForecastConfig {
            confidence: f64::NAN,
            ..config.clone()
        }))
        .is_err()
    );
    assert_eq!(probe.0.load(Ordering::Relaxed), 0);
    assert!(
        db.forecast("load", "w", tags, 0, 64, 4, Some(config.clone()))
            .is_err()
    );
    assert_eq!(probe.0.load(Ordering::Relaxed), 0);
    let ok = request(Some(config.clone()))?;
    assert_eq!(ok.confidence_level.to_bits(), 0.8f64.to_bits());
    assert_eq!(ok.confidence_upper, vec![9.0; 3]);
    assert_eq!(ok.confidence_lower, vec![3.0; 3]);
    for _ in 1..=7 {
        assert!(request(Some(config.clone())).is_err());
    }
    assert_eq!(probe.0.load(Ordering::Relaxed), 8);
    assert!(global_registry().unregister_model(name).is_some());
    db.close()?;
    Ok(())
}
