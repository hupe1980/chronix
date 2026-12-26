//! # Chronix Audit — Structured Audit Logging
//!
//! Captures security-relevant operations as structured audit events with
//! pluggable sinks (memory, file, tracing) and queryable storage.
//!
//! ## Architecture
//!
//! ```text
//! Authorization Decision  ──┐
//! Authentication Event    ──┤
//! Admin Operation         ──┤──→ AuditLogger ──→ AuditSink(s)
//! Signal / Trigger Event  ──┘       │               ├── MemorySink (queryable)
//!                                   │               ├── WriterSink (JSON lines)
//!                                   │               └── TracingSink (structured logs)
//!                                   │
//!                                   └── Sequence numbers + metrics
//! ```
//!
//! ## SIEM Integration
//!
//! - **File and agent**: a [`FileSink`] writes JSON lines that a log shipper
//!   (Vector, Fluent Bit, Filebeat) forwards. The trail is durable whether or
//!   not the network is up.
//! - **Tracing**: a [`TracingSink`] puts events in the structured log.
//! - **Your own**: implement [`AuditSink`].
//!
//! ## Example
//!
//! ```no_run
//! use chronix_security::audit::{AuditLogger, AuditEvent, AuditAction, AuditDecision, MemorySink};
//! use std::sync::Arc;
//!
//! // Create logger with memory sink
//! let sink = Arc::new(MemorySink::new(10_000));
//! let mut logger = AuditLogger::new();
//!
//! // Log an authorization decision
//! let event = AuditEvent::new("alice", AuditAction::Write, "cpu", AuditDecision::Allow)
//!     .with_source_ip("10.0.0.1")
//!     .with_request_id("req-001");
//! // logger.log(event);
//! ```

#![warn(missing_docs)]
#![deny(unsafe_code)]

pub mod error;
mod logger;
mod model;

pub use error::AuditError;
pub use logger::{
    AuditLogger, AuditSink, FileSink, MemorySink, TracingSink, WriterSink, last_event, read_events,
};
pub use model::{
    AuditAction, AuditDecision, AuditEvent, verify_chain_from, verify_hash_chain,
    verify_hash_chain_with_key,
};
