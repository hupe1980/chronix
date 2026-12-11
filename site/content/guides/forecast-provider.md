+++
title = "Compare a forecast provider"
description = "Select a caller-owned predictor and compare its forecasts with built-in exponential smoothing on held-out household load."
weight = 52
+++

An embedded application can supply a local inference runtime or call a service it controls. Implement `chronix_analytics::forecast::ForecastProvider`, register it once at process startup and select its name in `ForecastConfig`. The built-in default uses simple exponential smoothing (SES). Automatic selection and the MCP forecast tool use built-in models.

```rust
use chronix::ForecastConfig;
use chronix::chronix_analytics::registry::{global_registry, PluginInfo};

global_registry().register_forecast_provider(PluginInfo::new("my_load_model"), provider)?;
let result = db.forecast("load", "watts", &[("meter", "A")], start, end, 24,
    Some(ForecastConfig { model: Some("my_load_model".into()), ..Default::default() }))?;
```

The registered `Arc<dyn ForecastProvider>` can receive concurrent requests. Each call gets chronological nanosecond timestamps, finite values, a horizon and a confidence level. Select one series or bucket observations that share timestamps. The embedded limits are `analytics.max_forecast_horizon` and `analytics.max_training_points`.

Return one future timestamp, value and interval per step. Timestamps must strictly increase. Bounds must be finite, contain the prediction and represent the requested confidence. Chronix preserves asymmetric intervals and returns an error for invalid output.

A remote provider owns its transport, credentials, deadlines and retries. The operator chooses which measurements may leave the device.

## Run the comparison

```sh
cargo run --locked -p chronix --no-default-features --features analytics --example forecast_provider
```

The example uses eight days of synthetic hourly load. At five successive midnights, each model trains on the same history and predicts the next 24 hours. The previous-day provider repeats yesterday’s values and estimates intervals from earlier residuals. Scores cover the same 120 unseen observations.

| Predictor | Held-out readings | MAE | RMSE |
| --- | ---: | ---: | ---: |
| Built-in SES | 120 | 65.329 W | 75.381 W |
| Local previous-day provider | 120 | 3.213 W | 5.395 W |

The fixture, provider and scoring code are in `crates/chronix/examples/forecast_provider.rs`.
