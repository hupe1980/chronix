//! JWT validation, against a configured key or an OIDC issuer's published
//! ones.
//!
//! Supports the HMAC (`HS*`), RSA (`RS*`, `PS*`), elliptic-curve (`ES*`) and
//! Edwards-curve (`EdDSA`) families.
//!
//! # Example
//!
//! ```no_run
//! use chronix_security::auth::jwt::{JwtConfig, JwtValidator};
//! use zeroize::Zeroizing;
//!
//! let validator = JwtValidator::new(JwtConfig {
//!     secret: Some(Zeroizing::new("my-secret-key-at-least-32-bytes!".to_string())),
//!     issuer: Some("https://auth.example.com".to_string()),
//!     audience: Some("chronix".to_string()),
//!     ..Default::default()
//! })
//! .unwrap();
//! ```

use std::collections::HashMap;

use jsonwebtoken::errors::ErrorKind;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use serde::Deserialize;
use zeroize::Zeroizing;

use crate::auth::authenticator::{AuthContext, AuthMethod};
use crate::auth::error::AuthError;
use crate::auth::oidc::JwksCache;

/// JWT validation configuration.
///
/// The keys come from exactly one place: `secret`, `public_key_pem`,
/// `jwks_url`, or — when none of those is set — the discovery document of
/// `issuer`.
#[derive(Clone, Default)]
pub struct JwtConfig {
    /// Secret for the HMAC family, at least 32 bytes.
    pub secret: Option<Zeroizing<String>>,
    /// Public key for the asymmetric families.
    pub public_key_pem: Option<String>,
    /// Where the issuer publishes its keys.
    pub jwks_url: Option<String>,
    /// The signature algorithm. Defaults to `HS256` with a `secret` and is
    /// read from each published key otherwise; a `public_key_pem` needs it.
    pub algorithm: Option<String>,
    /// Required `iss`. Unset, the issuer is not checked.
    pub issuer: Option<String>,
    /// Required `aud`. Unset, the audience is not checked, and a token the
    /// issuer made for another service is accepted.
    pub audience: Option<String>,
    /// Claim name or dot-separated path roles are read from (default:
    /// `roles`), such as `realm_access.roles` or `https://example.com/roles`.
    pub role_claim: Option<String>,
}

impl std::fmt::Debug for JwtConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JwtConfig")
            .field("secret", &self.secret.as_ref().map(|_| "[REDACTED]"))
            .field("jwks_url", &self.jwks_url)
            .field("algorithm", &self.algorithm)
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .field("role_claim", &self.role_claim)
            .finish_non_exhaustive()
    }
}

/// Resolve a dot-separated claim path against a claim map.
///
/// `realm_access.roles` is Keycloak, `https://example.com/roles` is Auth0 —
/// the second contains dots that are not path separators, so a path that
/// looks like a URI is treated as one key.
#[must_use]
pub fn resolve_claim_path<'a>(
    claims: &'a HashMap<String, serde_json::Value>,
    path: &str,
) -> Option<&'a serde_json::Value> {
    if !path.contains('.') || path.contains("://") {
        return claims.get(path);
    }
    let mut segments = path.split('.');
    let first = claims.get(segments.next()?)?;
    segments.try_fold(first, |value, segment| value.get(segment))
}

/// The strings of a claim that is a list, or a list an identity provider
/// flattened to its only element. A string is not split: `"data science"` is
/// one role.
fn strings(claim: Option<&serde_json::Value>) -> Vec<String> {
    match claim {
        Some(serde_json::Value::Array(items)) => items
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect(),
        Some(serde_json::Value::String(one)) => vec![one.clone()],
        _ => Vec::new(),
    }
}

/// The claims read here. The registered ones that decide validity are checked
/// by [`Validation`].
#[derive(Deserialize)]
struct Claims {
    sub: Option<String>,
    #[serde(flatten)]
    other: HashMap<String, serde_json::Value>,
}

/// Where verification keys come from.
enum Keys {
    Configured(Algorithm, Box<DecodingKey>),
    Published(JwksCache),
}

/// Validates JWTs and reads what they grant.
pub struct JwtValidator {
    keys: Keys,
    validation: Validation,
    role_claim: String,
}

impl std::fmt::Debug for JwtValidator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut f = f.debug_struct("JwtValidator");
        match &self.keys {
            Keys::Configured(algorithm, _) => f.field("algorithm", algorithm),
            Keys::Published(cache) => f.field("keys", cache),
        };
        f.field("role_claim", &self.role_claim)
            .finish_non_exhaustive()
    }
}

impl JwtValidator {
    /// Create a validator.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError::Config`] for anything that could never verify a
    /// token: key material from no place or from several, an unknown
    /// algorithm, or a key of another family than the algorithm's.
    pub fn new(config: JwtConfig) -> Result<Self, AuthError> {
        let algorithm = config
            .algorithm
            .as_deref()
            .map(parse_algorithm)
            .transpose()?;
        let bad = |message: String| Err(AuthError::Config(message));

        let keys = match (config.secret, config.public_key_pem, config.jwks_url) {
            (Some(secret), None, None) => {
                let algorithm = algorithm.unwrap_or(Algorithm::HS256);
                if !is_hmac(algorithm) {
                    return bad(format!(
                        "{algorithm:?} verifies with a public key, not a secret"
                    ));
                }
                // NIST SP 800-107: the key is at least as long as the hash.
                if secret.len() < 32 {
                    return bad("the JWT secret must be at least 32 bytes".into());
                }
                let key = DecodingKey::from_secret(secret.as_bytes());
                Keys::Configured(algorithm, Box::new(key))
            }
            (None, Some(pem), None) => {
                let Some(algorithm) = algorithm else {
                    return bad("a JWT public key needs `algorithm`, such as RS256".into());
                };
                Keys::Configured(algorithm, Box::new(public_key(algorithm, &pem)?))
            }
            (None, None, jwks_url) => {
                if algorithm.is_some_and(is_hmac) {
                    return bad("published keys are public; HS* needs `secret`".into());
                }
                Keys::Published(match (jwks_url, &config.issuer) {
                    (Some(url), _) => JwksCache::from_url(url, algorithm)?,
                    (None, Some(issuer)) => JwksCache::from_issuer(issuer.clone(), algorithm)?,
                    (None, None) => {
                        return bad("no JWT key: set a secret, a public key, a JWKS URL or an \
                                    issuer to discover it from"
                            .into());
                    }
                })
            }
            _ => {
                return bad("set only one of a JWT secret, a public key and a JWKS URL".into());
            }
        };

        // The algorithm is set per key, from what the key is.
        let mut validation = Validation::new(Algorithm::HS256);
        validation.validate_nbf = true;
        // Checking a claim's value does not make it required.
        let mut required = vec!["exp"];
        if let Some(issuer) = &config.issuer {
            validation.set_issuer(&[issuer]);
            required.push("iss");
        }
        if let Some(audience) = &config.audience {
            validation.set_audience(&[audience]);
            required.push("aud");
        } else {
            validation.validate_aud = false;
        }
        validation.set_required_spec_claims(&required);

        Ok(Self {
            keys,
            validation,
            role_claim: config.role_claim.unwrap_or_else(|| "roles".into()),
        })
    }

    /// Fetch the issuer's keys now, if they are published ones.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError::IssuerUnavailable`] if there are none to be had.
    pub async fn load_issuer_keys(&self) -> Result<(), AuthError> {
        match &self.keys {
            Keys::Configured(..) => Ok(()),
            Keys::Published(cache) => cache.load().await,
        }
    }

    /// Validate a token and read what it grants.
    ///
    /// # Errors
    ///
    /// Returns why the token is refused, or [`AuthError::IssuerUnavailable`]
    /// if it cannot be judged.
    pub async fn authenticate(&self, token: &str) -> Result<AuthContext, AuthError> {
        let claims = match &self.keys {
            Keys::Configured(algorithm, key) => self.verify(token, *algorithm, key)?,
            Keys::Published(cache) => {
                let header =
                    decode_header(token).map_err(|e| AuthError::InvalidJwt(e.to_string()))?;
                let mut refusal =
                    AuthError::InvalidJwt("no published key matches the token".into());
                let mut verified = None;
                for key in cache.keys_for(header.kid.as_deref()).await? {
                    if key.algorithm != header.alg {
                        continue;
                    }
                    match self.verify(token, key.algorithm, &key.key) {
                        Ok(claims) => verified = Some(claims),
                        Err(e) => refusal = e,
                    }
                    // An expired token was signed with this key.
                    if verified.is_some() || matches!(refusal, AuthError::ExpiredJwt) {
                        break;
                    }
                }
                verified.ok_or(refusal)?
            }
        };

        Ok(AuthContext {
            principal: claims
                .sub
                .filter(|sub| !sub.is_empty())
                .ok_or_else(|| AuthError::InvalidJwt("the token names no `sub`".into()))?,
            method: AuthMethod::Jwt,
            admin: claims
                .other
                .get("admin")
                .and_then(serde_json::Value::as_bool)
                == Some(true),
            roles: strings(resolve_claim_path(&claims.other, &self.role_claim)),
            namespaces: strings(claims.other.get("namespaces")),
        })
    }

    fn verify(
        &self,
        token: &str,
        algorithm: Algorithm,
        key: &DecodingKey,
    ) -> Result<Claims, AuthError> {
        let mut validation = self.validation.clone();
        validation.algorithms = vec![algorithm];
        decode(token, key, &validation)
            .map(|data| data.claims)
            .map_err(|e| match e.kind() {
                ErrorKind::ExpiredSignature => AuthError::ExpiredJwt,
                _ => AuthError::InvalidJwt(e.to_string()),
            })
    }
}

fn is_hmac(algorithm: Algorithm) -> bool {
    matches!(
        algorithm,
        Algorithm::HS256 | Algorithm::HS384 | Algorithm::HS512
    )
}

fn public_key(algorithm: Algorithm, pem: &str) -> Result<DecodingKey, AuthError> {
    let pem = pem.as_bytes();
    match algorithm {
        Algorithm::RS256
        | Algorithm::RS384
        | Algorithm::RS512
        | Algorithm::PS256
        | Algorithm::PS384
        | Algorithm::PS512 => DecodingKey::from_rsa_pem(pem),
        Algorithm::ES256 | Algorithm::ES384 => DecodingKey::from_ec_pem(pem),
        Algorithm::EdDSA => DecodingKey::from_ed_pem(pem),
        _ => {
            return Err(AuthError::Config(format!(
                "{algorithm:?} verifies with a secret, not a public key"
            )));
        }
    }
    .map_err(|e| AuthError::Config(format!("not a public key for {algorithm:?}: {e}")))
}

fn parse_algorithm(name: &str) -> Result<Algorithm, AuthError> {
    name.parse()
        .map_err(|_| AuthError::Config(format!("unknown JWT algorithm {name:?}")))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use jsonwebtoken::{EncodingKey, Header, encode};
    use serde_json::json;

    /// A throwaway P-256 key pair, used nowhere else.
    const EC_PRIVATE_PEM: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgftsCo6PP58Bktonn\nIQQdJB0xhCZr5vaXReMirLL6vfmhRANCAATI63Cp8AxIz8oL4Sfzwp/1r5j8o5v5\nQ2O3+N41eKFkFT/bk1oF8zP6Zz6OaOU7nfw77Pcn+DZz9GFp3ISD9rJK\n-----END PRIVATE KEY-----";
    const EC_PUBLIC_PEM: &str = "-----BEGIN PUBLIC KEY-----\nMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEyOtwqfAMSM/KC+En88Kf9a+Y/KOb\n+UNjt/jeNXihZBU/25NaBfMz+mc+jmjlO538O+z3J/g2c/RhadyEg/aySg==\n-----END PUBLIC KEY-----";
    const SECRET: &str = "a-secret-of-at-least-32-bytes!!!";

    /// The public half as a JWK, with whatever else a provider puts in one.
    pub(crate) fn ec_jwk(extra: &serde_json::Value) -> serde_json::Value {
        let mut jwk = json!({
            "kty": "EC",
            "crv": "P-256",
            "x": "yOtwqfAMSM_KC-En88Kf9a-Y_KOb-UNjt_jeNXihZBU",
            "y": "P9uTWgXzM_pnPo5o5Tud_Dvs9yf4NnP0YWnchIP2sko",
        });
        jwk.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        jwk
    }

    fn with_expiry(mut claims: serde_json::Value) -> serde_json::Value {
        let exp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 3600;
        claims
            .as_object_mut()
            .unwrap()
            .entry("exp")
            .or_insert(json!(exp));
        claims
    }

    pub(crate) fn ec_token(kid: Option<&str>, claims: serde_json::Value) -> String {
        let mut header = Header::new(Algorithm::ES256);
        header.kid = kid.map(str::to_owned);
        let key = EncodingKey::from_ec_pem(EC_PRIVATE_PEM.as_bytes()).unwrap();
        encode(&header, &with_expiry(claims), &key).unwrap()
    }

    fn hs_token(claims: serde_json::Value) -> String {
        let key = EncodingKey::from_secret(SECRET.as_bytes());
        encode(&Header::default(), &with_expiry(claims), &key).unwrap()
    }

    fn hs_config() -> JwtConfig {
        JwtConfig {
            secret: Some(Zeroizing::new(SECRET.into())),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn a_token_carries_its_grant_however_often_it_is_used() {
        let validator = JwtValidator::new(JwtConfig {
            role_claim: Some("realm_access.roles".into()),
            ..hs_config()
        })
        .unwrap();
        // A `jti` identifies the token; it does not make it single-use.
        let token = hs_token(json!({
            "sub": "alice", "jti": "1", "admin": true, "namespaces": "a",
            "realm_access": {"roles": ["reader", "data science"]},
        }));
        for _ in 0..3 {
            let ctx = validator.authenticate(&token).await.unwrap();
            assert_eq!((ctx.principal.as_str(), ctx.admin), ("alice", true));
            assert_eq!(ctx.namespaces, ["a"]);
            assert_eq!(ctx.roles, ["reader", "data science"]);
        }
    }

    #[tokio::test]
    async fn a_token_that_proves_less_than_is_asked_is_refused() {
        let validator = JwtValidator::new(JwtConfig {
            issuer: Some("https://auth.example.com".into()),
            audience: Some("chronix".into()),
            ..hs_config()
        })
        .unwrap();
        let good = json!({"sub": "a", "iss": "https://auth.example.com", "aud": ["x", "chronix"]});
        validator
            .authenticate(&hs_token(good.clone()))
            .await
            .unwrap();

        for (claim, value) in [
            ("sub", None),
            ("sub", Some(json!(""))),
            ("iss", None),
            ("iss", Some(json!("https://evil.example"))),
            ("aud", None),
            ("aud", Some(json!("another-service"))),
            ("exp", Some(json!(1))),
            ("exp", Some(json!("never"))),
            ("nbf", Some(json!(32_503_680_000_u64))),
        ] {
            let mut claims = good.clone();
            let map = claims.as_object_mut().unwrap();
            match value.clone() {
                Some(v) => map.insert(claim.into(), v),
                None => map.remove(claim),
            };
            let result = validator.authenticate(&hs_token(claims)).await;
            assert!(result.is_err(), "{claim} = {value:?} was accepted");
        }
    }

    #[tokio::test]
    async fn an_ec_key_verifies_only_its_own_algorithm() {
        let validator = JwtValidator::new(JwtConfig {
            algorithm: Some("ES256".into()),
            public_key_pem: Some(EC_PUBLIC_PEM.into()),
            ..Default::default()
        })
        .unwrap();
        let ctx = validator
            .authenticate(&ec_token(None, json!({"sub": "a"})))
            .await;
        assert_eq!(ctx.unwrap().principal, "a");
        let forged = hs_token(json!({"sub": "a"}));
        assert!(validator.authenticate(&forged).await.is_err());
    }

    #[test]
    fn a_configuration_that_verifies_nothing_does_not_start() {
        let pem = || Some(EC_PUBLIC_PEM.to_owned());
        let url = || Some("https://auth.example.com/jwks".to_owned());
        let alg = |name: &str| Some(name.to_owned());
        for (why, config) in [
            ("no key", JwtConfig::default()),
            (
                "two keys",
                JwtConfig {
                    public_key_pem: pem(),
                    ..hs_config()
                },
            ),
            (
                "two sources",
                JwtConfig {
                    jwks_url: url(),
                    ..hs_config()
                },
            ),
            (
                "secret for RSA",
                JwtConfig {
                    algorithm: alg("RS256"),
                    ..hs_config()
                },
            ),
            (
                "unknown algorithm",
                JwtConfig {
                    algorithm: alg("none"),
                    ..hs_config()
                },
            ),
            (
                "short secret",
                JwtConfig {
                    secret: Some(Zeroizing::new("short".into())),
                    ..Default::default()
                },
            ),
            (
                "PEM, no algorithm",
                JwtConfig {
                    public_key_pem: pem(),
                    ..Default::default()
                },
            ),
            (
                "PEM for HMAC",
                JwtConfig {
                    public_key_pem: pem(),
                    algorithm: alg("HS256"),
                    ..Default::default()
                },
            ),
            (
                "PEM of another family",
                JwtConfig {
                    public_key_pem: pem(),
                    algorithm: alg("RS256"),
                    ..Default::default()
                },
            ),
            (
                "HMAC from a JWKS",
                JwtConfig {
                    jwks_url: url(),
                    algorithm: alg("HS256"),
                    ..Default::default()
                },
            ),
        ] {
            assert!(
                matches!(JwtValidator::new(config), Err(AuthError::Config(_))),
                "{why} was accepted"
            );
        }
    }

    #[test]
    fn a_claim_path_follows_objects_and_leaves_uris_whole() {
        let claims: HashMap<String, serde_json::Value> = serde_json::from_value(json!({
            "roles": ["r"],
            "realm_access": {"roles": ["k"]},
            "https://example.com/roles": ["u"],
        }))
        .unwrap();
        let at = |path| strings(resolve_claim_path(&claims, path));
        assert_eq!(at("roles"), ["r"]);
        assert_eq!(at("realm_access.roles"), ["k"]);
        assert_eq!(at("https://example.com/roles"), ["u"]);
        for missing in ["nope", "realm_access.nope", "roles.x", "a.b.c"] {
            assert!(at(missing).is_empty(), "{missing}");
        }
    }
}
