#![forbid(unsafe_code)]
//! # Chronix Security
//!
//! The consolidated security layer for Chronix:
//!
//! - [`auth`] — who a caller is: API keys, JWT and OIDC. Also the AES-256-GCM
//!   used for encryption at rest.
//! - [`authz`] — what a caller may do: Cedar policies, checked against a
//!   schema, denied by default, reloadable.
//! - [`audit`] — what was done: a hash-chained trail that shows tampering,
//!   written to a file, the log or a sink of your own.
//! - [`tenant`] — the namespaces and their quotas.
//!
//! All submodules are independent; embedded deployments that need none of
//! this simply never construct the types.

pub mod audit;
pub mod auth;
pub mod authz;
pub mod tenant;
