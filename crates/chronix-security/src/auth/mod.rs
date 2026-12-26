//! # Authentication
//!
//! - **API keys**: random secrets stored as SHA-256 digests, with a grant and
//!   an optional expiry
//! - **JWT**: signature, issuer, audience and expiry, against a configured key
//!   or the keys an OIDC issuer publishes
//! - **Encryption at rest**: AES-256-GCM
//!
//! An [`Authenticator`] turns a bearer token into an [`AuthContext`], which
//! every gate behind it reads.

#![warn(missing_docs)]
#![deny(unsafe_code)]

pub mod api_key;
pub mod authenticator;
pub mod encryption;
pub mod error;
pub mod jwt;
mod oidc;

/// Fill `dest` from the operating system's random source.
///
/// One definition for every secret this crate generates — nonces, data keys
/// and API keys. `rand` 0.10 renamed the OS generator to
/// `SysRng` and made it fallible, and a failure here means the kernel has no
/// entropy source: there is no safe fallback, so it panics rather than
/// returning a key nobody should trust.
pub(crate) fn fill_random(dest: &mut [u8]) {
    use rand::TryRng;
    rand::rngs::SysRng
        .try_fill_bytes(dest)
        .expect("the operating system random source must be available");
}

pub use api_key::{ApiKeyEntry, ApiKeyStore, KeyGrant, KeyHash};
pub use authenticator::{ALL_NAMESPACES, AuthContext, AuthMethod, Authenticator, bearer_token};
pub use encryption::{EncryptionService, KeyProvider, SecretKey};
pub use error::AuthError;
pub use jwt::{JwtConfig, JwtValidator};
