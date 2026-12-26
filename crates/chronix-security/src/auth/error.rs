//! Authentication errors.

/// Errors that can occur during authentication or encryption operations.
#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    /// The token is not a known API key.
    #[error("unknown api key")]
    InvalidApiKey,

    /// An API key of this name exists.
    #[error("an API key named {0:?} already exists")]
    KeyExists(String),

    /// API key has expired.
    #[error("api key expired: {0}")]
    ExpiredApiKey(String),

    /// Invalid JWT token.
    #[error("invalid jwt: {0}")]
    InvalidJwt(String),

    /// JWT token has expired.
    #[error("jwt expired")]
    ExpiredJwt,

    /// No authentication provided.
    #[error("no authentication provided")]
    NoAuth,

    /// Encryption error.
    #[error("encryption error: {0}")]
    Encryption(String),

    /// Decryption error.
    #[error("decryption error: {0}")]
    Decryption(String),

    /// Key not found.
    #[error("key not found: {0}")]
    KeyNotFound(String),

    /// A credential that names no namespaces, on a multi-tenant server.
    #[error("credential of {0:?} names no namespaces, which this multi-tenant server requires")]
    Unconfined(String),

    /// The token issuer's keys cannot be fetched.
    #[error("token issuer unavailable: {0}")]
    IssuerUnavailable(String),

    /// Configuration error.
    #[error("auth config error: {0}")]
    Config(String),
}

impl AuthError {
    /// Returns a generic, client-safe error message that does not
    /// expose internal configuration details.  Use `Display` (the
    /// `#[error(...)]` messages) for server-side logging only.
    #[must_use]
    pub fn client_message(&self) -> &'static str {
        match self {
            Self::InvalidApiKey | Self::InvalidJwt(_) | Self::Unconfined(_) => {
                "invalid credentials"
            }
            Self::ExpiredApiKey(_) | Self::ExpiredJwt => "credentials expired",
            Self::NoAuth => "authentication required",
            Self::Encryption(_) | Self::Decryption(_) | Self::KeyNotFound(_) => "internal error",
            Self::KeyExists(_) => "key exists",
            Self::IssuerUnavailable(_) => "token issuer unavailable",
            Self::Config(_) => "service misconfigured",
        }
    }

    /// Whether the credential was judged and refused, as opposed to not
    /// judged at all.
    #[must_use]
    pub fn is_auth_failure(&self) -> bool {
        matches!(
            self,
            Self::InvalidApiKey
                | Self::InvalidJwt(_)
                | Self::Unconfined(_)
                | Self::ExpiredApiKey(_)
                | Self::ExpiredJwt
                | Self::NoAuth
        )
    }
}
