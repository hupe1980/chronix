//! The keys an OIDC issuer publishes, cached.
//!
//! Issuers rotate their keys, normally by publishing the next one before
//! signing with it. A token signed with a key the cache does not know
//! therefore causes a fetch, at most every 30 seconds; otherwise the set is
//! renewed hourly. While the issuer is unreachable the last set keeps working
//! for a day.
//!
//! The connection is verified against the operating system's trust store, so
//! an issuer behind an internal CA needs that CA installed on the host, and a
//! container image needs its `ca-certificates`.

use std::time::{Duration, Instant};

use jsonwebtoken::jwk::{AlgorithmParameters, EllipticCurve, Jwk, KeyAlgorithm, PublicKeyUse};
use jsonwebtoken::{Algorithm, DecodingKey};
use parking_lot::RwLock;
use serde::Deserialize;

use crate::auth::error::AuthError;

const HTTP_TIMEOUT: Duration = Duration::from_secs(10);
/// How old the set gets before it is renewed.
const RENEW_AFTER: Duration = Duration::from_secs(3600);
/// How old it gets before it is no longer trusted.
const TRUST_FOR: Duration = Duration::from_secs(24 * 3600);
/// The least time between two attempts to fetch it.
const RETRY_AFTER: Duration = Duration::from_secs(30);

/// The TLS configuration for this crate's outbound HTTPS requests.
///
/// **This is a library, so it does not install a process-global provider.**
/// `CryptoProvider::install_default` sets process-wide state and silently
/// loses to whoever called it first: a crate that installs `ring` on its first
/// webhook would make a later `install_default(aws_lc_rs)` in the embedding
/// application fail, and the application would get a provider it did not
/// choose with no error to read. `chronix` is published for other people to
/// embed, so that is not a theoretical objection.
///
/// Instead the provider the application installed is *used* if there is one,
/// and AWS-LC is the fallback only when nobody has chosen. `chronixd`
/// installs one at startup, so under the server this resolves to the server's
/// choice.
///
/// Trust anchors come from the platform verifier, matching what `reqwest`
/// would have built on its own.
fn tls_config() -> Result<rustls::ClientConfig, rustls::Error> {
    use rustls_platform_verifier::BuilderVerifierExt;

    let provider = rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider()));

    Ok(rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_platform_verifier()?
        .with_no_client_auth())
}

fn unavailable(e: impl std::fmt::Display) -> AuthError {
    AuthError::IssuerUnavailable(e.to_string())
}

/// Where an issuer publishes its keys.
#[derive(Debug, Clone)]
enum Source {
    /// The key set itself.
    Url(String),
    /// The issuer, whose discovery document names the key set.
    Issuer(String),
}

/// The part of a discovery document read here.
#[derive(Deserialize)]
struct Discovery {
    issuer: String,
    jwks_uri: String,
}

/// A key set, each key still unparsed: one key of a kind this library does
/// not know must not cost the others.
#[derive(Deserialize)]
struct KeySet {
    keys: Vec<serde_json::Value>,
}

/// One published key.
#[derive(Clone)]
pub(crate) struct PublishedKey {
    kid: Option<String>,
    pub(crate) algorithm: Algorithm,
    pub(crate) key: DecodingKey,
}

impl PublishedKey {
    /// Read a JWK, or `None` if it is not for verifying signatures.
    fn from_jwk(jwk: serde_json::Value, configured: Option<Algorithm>) -> Option<Self> {
        let jwk: Jwk = serde_json::from_value(jwk).ok()?;
        if jwk
            .common
            .public_key_use
            .as_ref()
            .is_some_and(|usage| *usage != PublicKeyUse::Signature)
        {
            return None;
        }
        Some(Self {
            algorithm: algorithm_of(&jwk, configured)?,
            key: DecodingKey::from_jwk(&jwk).ok()?,
            kid: jwk.common.key_id,
        })
    }
}

/// The algorithm a key verifies: what it says, else what its type implies.
/// Only an RSA key leaves a choice, which `configured` makes. A symmetric key
/// has no business in a public document.
fn algorithm_of(jwk: &Jwk, configured: Option<Algorithm>) -> Option<Algorithm> {
    use Algorithm::{ES256, ES384, EdDSA, PS256, PS384, PS512, RS256, RS384, RS512};

    let stated = match jwk.common.key_algorithm {
        None => None,
        Some(KeyAlgorithm::RS256) => Some(RS256),
        Some(KeyAlgorithm::RS384) => Some(RS384),
        Some(KeyAlgorithm::RS512) => Some(RS512),
        Some(KeyAlgorithm::PS256) => Some(PS256),
        Some(KeyAlgorithm::PS384) => Some(PS384),
        Some(KeyAlgorithm::PS512) => Some(PS512),
        Some(KeyAlgorithm::ES256) => Some(ES256),
        Some(KeyAlgorithm::ES384) => Some(ES384),
        Some(KeyAlgorithm::EdDSA) => Some(EdDSA),
        Some(_) => return None,
    };
    let rsa = |a: &Algorithm| matches!(a, RS256 | RS384 | RS512 | PS256 | PS384 | PS512);
    match &jwk.algorithm {
        AlgorithmParameters::RSA(_) => stated.or(configured).filter(rsa).or(Some(RS256)),
        AlgorithmParameters::EllipticCurve(params) => match params.curve {
            EllipticCurve::P256 => Some(ES256),
            EllipticCurve::P384 => Some(ES384),
            _ => None,
        },
        AlgorithmParameters::OctetKeyPair(_) => Some(EdDSA),
        _ => None,
    }
}

#[derive(Default)]
struct State {
    keys: Vec<PublishedKey>,
    fetched_at: Option<Instant>,
    attempted_at: Option<Instant>,
    last_error: Option<String>,
}

/// An issuer's published keys.
pub(crate) struct JwksCache {
    source: Source,
    algorithm: Option<Algorithm>,
    client: reqwest::Client,
    retry_after: Duration,
    state: RwLock<State>,
    /// Held while fetching, so that one request does it for all.
    fetching: tokio::sync::Mutex<()>,
}

impl std::fmt::Debug for JwksCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JwksCache")
            .field("source", &self.source)
            .field("keys", &self.state.read().keys.len())
            .finish_non_exhaustive()
    }
}

impl JwksCache {
    /// Keys published at `url`.
    pub(crate) fn from_url(url: String, algorithm: Option<Algorithm>) -> Result<Self, AuthError> {
        Self::new(Source::Url(url), algorithm)
    }

    /// Keys published where `issuer`'s discovery document says.
    pub(crate) fn from_issuer(
        issuer: String,
        algorithm: Option<Algorithm>,
    ) -> Result<Self, AuthError> {
        Self::new(Source::Issuer(issuer), algorithm)
    }

    fn new(source: Source, algorithm: Option<Algorithm>) -> Result<Self, AuthError> {
        let tls = tls_config().map_err(|e| AuthError::Config(format!("TLS: {e}")))?;
        let client = reqwest::Client::builder()
            .timeout(HTTP_TIMEOUT)
            .use_preconfigured_tls(tls)
            .build()
            .map_err(|e| AuthError::Config(format!("HTTP client: {e}")))?;
        Ok(Self {
            source,
            algorithm,
            client,
            retry_after: RETRY_AFTER,
            state: RwLock::default(),
            fetching: tokio::sync::Mutex::default(),
        })
    }

    /// Fetch the keys now.
    pub(crate) async fn load(&self) -> Result<(), AuthError> {
        let _guard = self.fetching.lock().await;
        self.fetch().await
    }

    /// The keys a token naming `kid` may be signed with.
    pub(crate) async fn keys_for(&self, kid: Option<&str>) -> Result<Vec<PublishedKey>, AuthError> {
        let found = self.lookup(kid);
        if !found.is_empty() {
            // Usable as it is: whoever gets the lock renews it, nobody waits.
            if self.due(RENEW_AFTER)
                && let Ok(_guard) = self.fetching.try_lock()
                && self.due(RENEW_AFTER)
            {
                // The failure is recorded; these keys are still trusted.
                let _ = self.fetch().await;
                return Ok(self.lookup(kid));
            }
            return Ok(found);
        }

        let _guard = self.fetching.lock().await;
        let found = self.lookup(kid);
        if !found.is_empty() {
            return Ok(found);
        }
        if self.due(Duration::ZERO) {
            self.fetch().await?;
            return Ok(self.lookup(kid));
        }
        match &self.state.read().last_error {
            Some(e) => Err(unavailable(e)),
            None => Ok(found),
        }
    }

    /// The trusted keys that match `kid`. A key without one matches any.
    fn lookup(&self, kid: Option<&str>) -> Vec<PublishedKey> {
        let state = self.state.read();
        if state.fetched_at.is_none_or(|at| at.elapsed() >= TRUST_FOR) {
            return Vec::new();
        }
        let matches = |key: &&PublishedKey| match (kid, key.kid.as_deref()) {
            (Some(wanted), Some(kid)) => wanted == kid,
            _ => true,
        };
        state.keys.iter().filter(matches).cloned().collect()
    }

    /// Whether the set is older than `age` and may be fetched again.
    fn due(&self, age: Duration) -> bool {
        let state = self.state.read();
        state.fetched_at.is_none_or(|at| at.elapsed() >= age)
            && state
                .attempted_at
                .is_none_or(|at| at.elapsed() >= self.retry_after)
    }

    /// Replace the set. The caller holds `fetching`.
    async fn fetch(&self) -> Result<(), AuthError> {
        let result = self.request().await;
        let mut state = self.state.write();
        state.attempted_at = Some(Instant::now());
        match result {
            Ok(keys) => {
                tracing::debug!(keys = keys.len(), source = ?self.source, "issuer keys fetched");
                state.keys = keys;
                state.fetched_at = state.attempted_at;
                state.last_error = None;
                Ok(())
            }
            Err(e) => {
                tracing::warn!(source = ?self.source, error = %e, "cannot fetch the issuer's keys");
                state.last_error = Some(e.clone());
                Err(unavailable(e))
            }
        }
    }

    async fn request(&self) -> Result<Vec<PublishedKey>, String> {
        let url = match &self.source {
            Source::Url(url) => url.clone(),
            Source::Issuer(issuer) => {
                let base = issuer.trim_end_matches('/');
                let discovery: Discovery = self
                    .get(&format!("{base}/.well-known/openid-configuration"))
                    .await?;
                // OIDC Discovery §4.3: the document must be the issuer's own.
                if discovery.issuer.trim_end_matches('/') != base {
                    return Err(format!(
                        "the discovery document of {issuer} is about {}",
                        discovery.issuer
                    ));
                }
                discovery.jwks_uri
            }
        };
        let set: KeySet = self.get(&url).await?;
        let published = set.keys.len();
        let keys: Vec<_> = set
            .keys
            .into_iter()
            .filter_map(|jwk| PublishedKey::from_jwk(jwk, self.algorithm))
            .collect();
        if keys.is_empty() {
            return Err(format!(
                "none of the {published} keys at {url} verifies signatures"
            ));
        }
        Ok(keys)
    }

    async fn get<T: serde::de::DeserializeOwned>(&self, url: &str) -> Result<T, String> {
        let fail = |e: reqwest::Error| format!("GET {url}: {e}");
        self.client
            .get(url)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(fail)?
            .json()
            .await
            .map_err(fail)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde_json::{Value, json};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::auth::jwt::tests::{ec_jwk, ec_token};
    use crate::auth::jwt::{JwtConfig, JwtValidator};

    /// An issuer serving whatever document it is given; `None` is a 500.
    struct Issuer {
        url: String,
        keys: Arc<RwLock<Option<Value>>>,
        requests: Arc<AtomicUsize>,
    }

    impl Issuer {
        async fn start(keys: Value) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let keys = Arc::new(RwLock::new(Some(keys)));
            let requests = Arc::new(AtomicUsize::new(0));
            let (base, served, counter) = (url.clone(), keys.clone(), requests.clone());
            tokio::spawn(async move {
                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut request = vec![0; 4096];
                    let n = socket.read(&mut request).await.unwrap();
                    let discovery = request[..n].starts_with(b"GET /.well-known/");
                    let body = if discovery {
                        Some(json!({"issuer": base, "jwks_uri": format!("{base}/jwks")}))
                    } else {
                        counter.fetch_add(1, Ordering::SeqCst);
                        served.read().clone().map(|keys| json!({"keys": keys}))
                    };
                    let status = if body.is_some() { "200 OK" } else { "500 Oops" };
                    let body = body.unwrap_or_default().to_string();
                    let response = format!(
                        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\n\
                         content-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    socket.write_all(response.as_bytes()).await.unwrap();
                }
            });
            Self {
                url,
                keys,
                requests,
            }
        }

        fn cache(&self, retry_after: Duration) -> JwksCache {
            let mut cache = JwksCache::from_url(format!("{}/jwks", self.url), None).unwrap();
            cache.retry_after = retry_after;
            cache
        }
    }

    #[tokio::test]
    async fn an_issuer_is_all_the_configuration_it_takes() {
        let issuer = Issuer::start(json!([ec_jwk(&json!({"kid": "1"}))])).await;
        let validator = JwtValidator::new(JwtConfig {
            issuer: Some(issuer.url.clone()),
            ..Default::default()
        })
        .unwrap();
        validator.load_issuer_keys().await.unwrap();
        for kid in [Some("1"), None] {
            let token = ec_token(kid, json!({"sub": "a", "iss": issuer.url}));
            assert_eq!(validator.authenticate(&token).await.unwrap().principal, "a");
        }
        let stranger = ec_token(Some("2"), json!({"sub": "a", "iss": issuer.url}));
        let refused = validator.authenticate(&stranger).await.unwrap_err();
        assert!(refused.is_auth_failure(), "{refused}");
    }

    #[tokio::test]
    async fn a_rotated_key_is_fetched_and_a_flood_of_strange_ones_is_not() {
        let issuer = Issuer::start(json!([ec_jwk(&json!({"kid": "old"}))])).await;
        let cache = issuer.cache(Duration::from_millis(50));
        cache.load().await.unwrap();
        *issuer.keys.write() = Some(json!([ec_jwk(&json!({"kid": "new"}))]));

        for _ in 0..20 {
            assert!(cache.keys_for(Some("strange")).await.unwrap().is_empty());
        }
        assert!(issuer.requests.load(Ordering::SeqCst) < 5);

        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(cache.keys_for(Some("new")).await.unwrap().len(), 1);
        assert!(cache.keys_for(Some("old")).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_outage_leaves_known_keys_working_and_is_not_the_tokens_fault() {
        let issuer = Issuer::start(json!([ec_jwk(&json!({"kid": "1"}))])).await;
        let cache = issuer.cache(Duration::ZERO);
        cache.load().await.unwrap();
        *issuer.keys.write() = None;

        let unknown = cache.keys_for(Some("2")).await.err().unwrap();
        assert!(!unknown.is_auth_failure(), "{unknown}");
        assert_eq!(cache.keys_for(Some("1")).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn one_unusable_key_does_not_cost_the_others() {
        let mut signing = ec_jwk(&json!({"kid": "sig", "use": "sig", "alg": "ES256"}));
        signing["x5t#S256"] = json!("ignored");
        let issuer = Issuer::start(json!([
            ec_jwk(&json!({"kid": "enc", "use": "enc"})),
            {"kty": "AKP", "kid": "post-quantum", "alg": "ML-DSA-44", "pub": "AA"},
            {"kty": "oct", "kid": "symmetric", "alg": "HS256", "k": "c2VjcmV0"},
            signing,
        ]))
        .await;
        let cache = issuer.cache(Duration::ZERO);
        cache.load().await.unwrap();
        assert_eq!(cache.keys_for(None).await.unwrap().len(), 1);

        *issuer.keys.write() = Some(json!([]));
        assert!(cache.load().await.is_err(), "an empty set replaces nothing");
        assert_eq!(cache.keys_for(Some("sig")).await.unwrap().len(), 1);
    }

    #[test]
    fn a_key_without_an_algorithm_gets_the_one_its_type_implies() {
        let algorithm = |jwk: Value, configured| {
            algorithm_of(&serde_json::from_value(jwk).unwrap(), configured)
        };
        let rsa = json!({"kty": "RSA", "n": "AQAB", "e": "AQAB"});
        assert_eq!(algorithm(rsa.clone(), None), Some(Algorithm::RS256));
        let pss = Some(Algorithm::PS384);
        assert_eq!(algorithm(rsa, pss), pss);
        assert_eq!(algorithm(ec_jwk(&json!({})), pss), Some(Algorithm::ES256));
    }
}
