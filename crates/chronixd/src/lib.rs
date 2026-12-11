//! # chronixd
//!
//! The Chronix time-series database server daemon.
//!
//! Provides REST, gRPC, and Arrow Flight SQL endpoints backed by the
//! embedded [`chronix`] database engine. Supports InfluxDB Line Protocol
//! ingestion, Prometheus metrics export, TLS, and graceful shutdown.
//!
//! ## Endpoints
//!
//! | Protocol    | Default Port | Description                          |
//! |-------------|-------------|--------------------------------------|
//! | HTTP/REST   | 8086        | JSON write/query/management API      |
//! | gRPC        | 8087        | Protobuf write/query/schema API      |
//! | Flight SQL  | 8817        | Arrow columnar data transfer         |
//! | Prometheus  | 8086        | `/metrics` endpoint on HTTP server   |

#![warn(missing_docs)]
#![forbid(unsafe_code)]

// ── The server's security surface is not optional ───────────────────────
//
// `chronix`'s `security`, `streaming` and `pipeline` features are off by
// default, because an embedded consumer that opens a database and writes to
// it needs none of them and should not carry a JWT library, Cedar and a TLS
// stack for the privilege. A *server* is the opposite case: a `chronixd`
// built without authentication, authorization and the audit trail is not
// something anybody should be able to produce by accident.
//
// `Cargo.toml` names the features on the dependency. This is what stops that
// line being edited away in silence: clearing one breaks the build here,
// beside this comment, rather than producing a server that cannot
// authenticate anyone.
const _: () = {
    #[allow(unused_imports)]
    use chronix::Pipeline as _the_realtime_pipeline_is_compiled_in;
    #[allow(unused_imports)]
    use chronix::chronix_security as _authn_authz_and_audit_are_compiled_in;
    #[allow(unused_imports)]
    use chronix::chronix_streaming as _cdc_and_signals_are_compiled_in;
};

pub mod admin;
pub mod audit;
pub mod auth;
pub mod cli;
pub mod config;
pub mod connector;
#[cfg(feature = "console")]
pub mod console;
pub mod demo;
pub mod error;
pub mod flight;
pub mod grpc;
pub mod http;
pub mod http_metrics;
pub mod influx;
pub mod inspect_cmd;
pub mod kafka;
#[cfg(feature = "mcp")]
pub mod mcp;
pub mod mqtt;
pub mod namespace;
pub mod openapi;
pub mod otel;
pub mod query_slots;
pub mod rate_limit;
pub mod request_id;
pub mod server;
pub mod tls;
pub mod tls_watcher;
pub mod util;

/// Generated protobuf types and gRPC service trait.
#[allow(missing_docs)]
#[allow(clippy::result_large_err)] // tonic::Status is large by design
pub mod proto {
    tonic::include_proto!("chronix.v1");

    /// File descriptor set for gRPC reflection.
    pub const FILE_DESCRIPTOR_SET: &[u8] =
        tonic::include_file_descriptor_set!("chronix_descriptor");
}

/// Prometheus remote write/read protobuf types.
#[allow(missing_docs)]
pub mod prom_proto {
    include!(concat!(env!("OUT_DIR"), "/prometheus.rs"));
}

/// Prometheus Remote Write 2.0 protobuf types.
///
/// A separate message set from [`prom_proto`], not a superset: 2.0 interns
/// every label into a per-request symbol table, so its `TimeSeries` has no
/// labels of its own to share.
#[allow(missing_docs)]
pub mod prom_proto_v2 {
    include!(concat!(env!("OUT_DIR"), "/io.prometheus.write.v2.rs"));
}

/// OpenTelemetry OTLP protobuf types.
#[allow(missing_docs)]
pub mod otlp {
    include!(concat!(env!("OUT_DIR"), "/otlp.rs"));
}

pub mod wire;
