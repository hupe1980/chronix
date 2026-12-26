//! One authenticator for every protocol: an API key or a JWT, presented as a
//! bearer token.

use percent_encoding::percent_decode_str;

use crate::auth::api_key::ApiKeyStore;
use crate::auth::error::AuthError;
use crate::auth::jwt::JwtValidator;

/// The entry of a credential's namespaces that stands for every one.
pub const ALL_NAMESPACES: &str = "*";

/// The authentication method that was used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthMethod {
    /// Authenticated via API key.
    ApiKey,
    /// Authenticated via JWT.
    Jwt,
}

/// Authentication context attached to each request.
#[derive(Debug, Clone)]
pub struct AuthContext {
    /// The principal name (a key's name or a token's subject).
    pub principal: String,
    /// Which authentication method was used.
    pub method: AuthMethod,
    /// Whether this credential may perform administrative operations.
    ///
    /// Carried on the credential rather than derived from a policy engine,
    /// because the policy engine is optional and "no policy" must not mean
    /// "everyone is an admin".
    pub admin: bool,
    /// Cedar roles this credential carries, as `Chronix::Role` memberships.
    ///
    /// Resolved once, here, from whichever credential authenticated — a key's
    /// `roles` list or the JWT claim named by `auth.jwt.role_claim` — so an
    /// administrative gate and a namespace policy see the same roles.
    pub roles: Vec<String>,
    /// Namespaces this credential may act in, `*` being every one. Empty is
    /// also every one, on a server without multi-tenancy; one with it refuses
    /// the credential.
    ///
    /// Authentication answers *who is calling*; this answers *whose data
    /// they may touch*, so a header alone cannot reach another tenant.
    pub namespaces: Vec<String>,
}

impl AuthContext {
    /// Whether this credential may act in `namespace`.
    #[must_use]
    pub fn allows_namespace(&self, namespace: &str) -> bool {
        self.namespaces.is_empty()
            || self
                .namespaces
                .iter()
                .any(|n| n == namespace || n == ALL_NAMESPACES)
    }

    /// The Cedar principal for this credential.
    ///
    /// **The only producer.** Every gate builds its principal from here, so
    /// none of them can be looking at a different identity or a different
    /// role set from the others.
    #[must_use]
    pub fn principal(&self) -> crate::authz::ChronixPrincipal {
        crate::authz::ChronixPrincipal::new(&self.principal).with_roles(self.roles.clone())
    }
}

/// Decides who a request comes from.
///
/// HTTP, gRPC and Flight SQL share one instance, so a key minted or revoked at
/// run time is minted or revoked on all of them at once.
#[derive(Debug)]
pub struct Authenticator {
    /// The API keys.
    pub keys: parking_lot::RwLock<ApiKeyStore>,
    jwt: Option<JwtValidator>,
    exempt_paths: Vec<String>,
    multi_tenant: bool,
}

impl Authenticator {
    /// Create an authenticator.
    ///
    /// With `multi_tenant`, a credential has to say which namespaces it is
    /// for: leaving that out opens every tenant's data, and nothing in normal
    /// operation would show it.
    #[must_use]
    pub fn new(
        keys: ApiKeyStore,
        jwt: Option<JwtValidator>,
        exempt_paths: Vec<String>,
        multi_tenant: bool,
    ) -> Self {
        Self {
            keys: parking_lot::RwLock::new(keys),
            jwt,
            exempt_paths,
            multi_tenant,
        }
    }

    /// Check if a path is exempt from authentication.
    ///
    /// Uses **segment-boundary matching** instead of raw prefix matching
    /// to prevent bypass via path manipulation (e.g., `/healthz`,
    /// `/health/../api/v1/write`, `/health%2F..`).
    ///
    /// Percent-decodes the path before normalization to prevent
    /// bypass via `%2F` (/) and `%2E` (.) encoded characters.
    ///
    /// A path matches an exempt entry if it is either an exact match
    /// or the exempt path is a proper directory prefix (path starts with
    /// `exempt + "/"`).
    #[must_use]
    pub fn is_exempt(&self, path: &str) -> bool {
        // Strip query string and normalize the path.
        let path = path.split('?').next().unwrap_or(path);
        let normalized = Self::normalize_path(path);
        self.exempt_paths
            .iter()
            .any(|exempt| normalized == *exempt || normalized.starts_with(&format!("{exempt}/")))
    }

    /// Normalize a URL path by resolving `.`, `..`, and double-slash
    /// segments. Returns a canonical path that starts with `/`.
    ///
    /// Percent-decodes the path first, so `%2F` → `/` and
    /// `%2E` → `.` are resolved before segment matching.
    fn normalize_path(path: &str) -> String {
        // Decode percent-encoded characters first
        let decoded = percent_decode_str(path).decode_utf8_lossy();
        let mut segments: Vec<&str> = Vec::new();
        for seg in decoded.split('/') {
            match seg {
                "" | "." => {}
                ".." => {
                    segments.pop();
                }
                s => segments.push(s),
            }
        }
        format!("/{}", segments.join("/"))
    }

    /// Who a bearer token belongs to.
    ///
    /// The keys are asked first: they match a token exactly or not at all.
    /// Anything else is a JWT when those are configured, and its verdict is
    /// final.
    ///
    /// # Errors
    ///
    /// Returns why the token is refused, or an error that is not an
    /// [authentication failure](AuthError::is_auth_failure) if it cannot be
    /// judged, as when the issuer's keys are unavailable.
    pub async fn authenticate(&self, bearer_token: Option<&str>) -> Result<AuthContext, AuthError> {
        let token = bearer_token.ok_or(AuthError::NoAuth)?;
        let by_key = self.keys.read().authenticate(token);
        let ctx = match (by_key, &self.jwt) {
            (Err(AuthError::InvalidApiKey), Some(jwt)) => jwt.authenticate(token).await?,
            (result, _) => result?,
        };
        if self.multi_tenant && ctx.namespaces.is_empty() {
            return Err(AuthError::Unconfined(ctx.principal));
        }
        Ok(ctx)
    }

    /// Fetch the issuer's published keys now, when the tokens are judged by
    /// those.
    ///
    /// # Errors
    ///
    /// Returns an error if they cannot be fetched or none is usable.
    pub async fn load_issuer_keys(&self) -> Result<(), AuthError> {
        match &self.jwt {
            Some(jwt) => jwt.load_issuer_keys().await,
            None => Ok(()),
        }
    }
}

/// The token of an `Authorization: Bearer …` header value. The scheme is
/// case-insensitive (RFC 9110).
#[must_use]
pub fn bearer_token(header: &str) -> Option<&str> {
    let (scheme, token) = header.split_once(' ')?;
    scheme
        .eq_ignore_ascii_case("bearer")
        .then(|| token.trim_start())
        .filter(|token| !token.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exempting(paths: &[&str]) -> Authenticator {
        let paths = paths.iter().map(ToString::to_string).collect();
        Authenticator::new(ApiKeyStore::new(), None, paths, false)
    }

    #[test]
    fn a_bearer_scheme_is_case_insensitive() {
        for header in ["Bearer t", "bearer t", "BEARER  t"] {
            assert_eq!(bearer_token(header), Some("t"), "{header}");
        }
        for header in ["", "Bearer", "Bearer ", "Basic t", "ü t"] {
            assert_eq!(bearer_token(header), None, "{header}");
        }
    }

    #[test]
    fn only_whole_segments_are_exempt() {
        let auth = exempting(&["/health", "/metrics"]);
        for path in [
            "/health",
            "/health/live",
            "/health?x=1",
            "//health",
            "/a/../metrics",
        ] {
            assert!(auth.is_exempt(path), "{path}");
        }
        for path in [
            "/healthz",
            "/health/../api/v1/write",
            "/health/%2e%2e/api/v1/write",
            "/health%2F..%2Fapi/v1/write",
            "/api/health",
        ] {
            assert!(!auth.is_exempt(path), "{path}");
        }
    }

    #[tokio::test]
    async fn without_a_credential_nobody_gets_in() {
        let auth = exempting(&[]);
        assert!(matches!(
            auth.authenticate(None).await,
            Err(AuthError::NoAuth)
        ));
        assert!(matches!(
            auth.authenticate(Some("a token nobody issued")).await,
            Err(AuthError::InvalidApiKey)
        ));
    }

    #[tokio::test]
    async fn a_tenant_credential_names_its_namespaces() {
        let mut keys = ApiKeyStore::new();
        let mut mint = |name: &str, namespaces: &[&str]| {
            let grant = crate::auth::KeyGrant {
                namespaces: namespaces.iter().map(ToString::to_string).collect(),
                ..Default::default()
            };
            keys.mint(name, None, grant).unwrap().0
        };
        let (unconfined, one, all) = (mint("u", &[]), mint("o", &["a"]), mint("all", &["*"]));
        let auth = Authenticator::new(keys, None, Vec::new(), true);
        assert!(matches!(
            auth.authenticate(Some(&unconfined)).await,
            Err(AuthError::Unconfined(name)) if name == "u"
        ));
        let one = auth.authenticate(Some(&one)).await.unwrap();
        assert!(one.allows_namespace("a") && !one.allows_namespace("b"));
        assert!(
            auth.authenticate(Some(&all))
                .await
                .unwrap()
                .allows_namespace("b")
        );
    }
}
