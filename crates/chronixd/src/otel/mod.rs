//! Distributed tracing configuration and initialization for Chronix.
//!
//! Provides a configurable tracing setup that integrates structured
//! logging with optional OpenTelemetry trace export via OTLP.
//!
//! # Features
//!
//! - **Structured logging** via `tracing-subscriber` with `EnvFilter`
//! - **JSON log format** for production deployments
//! - **OpenTelemetry integration** (feature-gated `otlp`):
//!   - One span per request, continuing the caller's W3C trace
//!   - OTLP gRPC export to an OpenTelemetry Collector
//!   - Configurable sampling (ratio-based with always-on for errors)
//!   - Trace-log correlation (trace/span IDs embedded in log output)
//!
//! # Quick Start
//!
//! ```rust,no_run
//! use chronixd::otel::{TracingConfig, init_tracing};
//!
//! # async fn example() {
//! let config = TracingConfig {
//!     service_name: "chronixd".into(),
//!     log_format: chronixd::otel::LogFormat::Json,
//!     ..Default::default()
//! };
//! let _guard = init_tracing(&config).expect("tracing init");
//! # }
//! ```

#![warn(missing_docs)]
#![deny(unsafe_code)]

mod config;
mod init;
mod request_span;

pub use config::{LogFormat, OtlpConfig, SamplingStrategy, TracingConfig};
pub use init::{TracingGuard, init_tracing, update_log_filter};
pub(crate) use request_span::{rpc_span, trace_http};
