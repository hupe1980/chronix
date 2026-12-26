//! API keys: random secrets, stored as SHA-256 digests.
//!
//! A key is not a password. One minted here carries 256 random bits, so there
//! is nothing for a slow hash to slow down, and looking a digest up costs the
//! same for a stranger's token as for a known one. No lockout is needed, and
//! nobody can trigger one for somebody else.
//!
//! # Example
//!
//! ```no_run
//! use chronix_security::auth::api_key::{ApiKeyStore, KeyGrant};
//!
//! let mut store = ApiKeyStore::new();
//! let (raw_key, _entry) = store.mint("ingest", None, KeyGrant::default()).unwrap();
//! assert_eq!(store.authenticate(&raw_key).unwrap().principal, "ingest");
//! ```

use std::collections::{BTreeMap, HashMap};
use std::time::{SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};

use crate::auth::authenticator::{AuthContext, AuthMethod};
use crate::auth::error::AuthError;

/// The shortest secret accepted. A shorter one could be guessed online.
pub const MIN_KEY_LEN: usize = 16;

/// The stored form of a key: `sha256:` and 64 hexadecimal digits.
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct KeyHash([u8; 32]);

impl KeyHash {
    const PREFIX: &'static str = "sha256:";

    /// Hash a raw key.
    #[must_use]
    pub fn of(raw_key: &str) -> Self {
        Self(Sha256::digest(raw_key.as_bytes()).into())
    }

    /// Whether `text` claims to be a stored hash rather than a raw key.
    #[must_use]
    pub fn is_hash(text: &str) -> bool {
        text.starts_with(Self::PREFIX)
    }
}

impl TryFrom<String> for KeyHash {
    type Error = AuthError;

    fn try_from(text: String) -> Result<Self, AuthError> {
        let invalid = || {
            AuthError::Config(
                "an API key hash is `sha256:` followed by the 64 hexadecimal digits of the \
                 key's SHA-256"
                    .into(),
            )
        };
        let hex = text.strip_prefix(Self::PREFIX).ok_or_else(invalid)?;
        if hex.len() != 64 || !hex.is_ascii() {
            return Err(invalid());
        }
        let mut digest = [0u8; 32];
        for (i, byte) in digest.iter_mut().enumerate() {
            let pair = &hex[2 * i..2 * i + 2];
            // `from_str_radix` would also take a sign.
            if !pair.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(invalid());
            }
            *byte = u8::from_str_radix(pair, 16).map_err(|_| invalid())?;
        }
        Ok(Self(digest))
    }
}

impl From<KeyHash> for String {
    fn from(hash: KeyHash) -> Self {
        use std::fmt::Write;
        let mut text = Self::from(KeyHash::PREFIX);
        for byte in hash.0 {
            let _ = write!(text, "{byte:02x}");
        }
        text
    }
}

/// What a key may do.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct KeyGrant {
    /// Namespaces the key may act in, `*` being every one. Empty is also
    /// every one, except to a multi-tenant server, which refuses the key.
    #[serde(default)]
    pub namespaces: Vec<String>,
    /// Whether the key may perform administrative operations. Checked even
    /// when no Cedar policy engine is configured.
    #[serde(default)]
    pub admin: bool,
    /// Cedar roles the key carries, as `Chronix::Role` memberships.
    #[serde(default)]
    pub roles: Vec<String>,
}

/// A stored key.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ApiKeyEntry {
    /// Human-readable name; the principal of every request made with the key.
    pub name: String,
    /// The key's digest.
    pub hash: KeyHash,
    /// When the key stops working, in Unix seconds.
    pub expires_at: Option<u64>,
    /// When the key was created, in Unix seconds.
    pub created_at: u64,
    /// What the key may do.
    #[serde(flatten)]
    pub grant: KeyGrant,
}

impl ApiKeyEntry {
    /// An entry for a raw key somebody else chose.
    ///
    /// # Errors
    ///
    /// Returns an error if the key is shorter than [`MIN_KEY_LEN`].
    pub fn from_raw(name: &str, raw_key: &str, grant: KeyGrant) -> Result<Self, AuthError> {
        if raw_key.len() < MIN_KEY_LEN {
            return Err(AuthError::Config(format!(
                "API key {name:?} is shorter than {MIN_KEY_LEN} characters and could be guessed; \
                 generate one, for example with `openssl rand -hex 32`"
            )));
        }
        Ok(Self::from_hash(name, KeyHash::of(raw_key), grant))
    }

    /// An entry for a key known only by its digest.
    #[must_use]
    pub fn from_hash(name: &str, hash: KeyHash, grant: KeyGrant) -> Self {
        Self {
            name: name.to_owned(),
            hash,
            expires_at: None,
            created_at: unix_now(),
            grant,
        }
    }
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// The keys a server accepts.
#[derive(Debug, Clone, Default)]
pub struct ApiKeyStore {
    by_name: BTreeMap<String, ApiKeyEntry>,
    /// Digest → name. The map never sees a secret, so how long a lookup takes
    /// says nothing about one.
    by_hash: HashMap<KeyHash, String>,
}

impl ApiKeyStore {
    /// Create an empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Generate a key and store it, returning the raw key and its entry.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError::KeyExists`] if the name is taken.
    pub fn mint(
        &mut self,
        name: &str,
        expires_at: Option<u64>,
        grant: KeyGrant,
    ) -> Result<(String, ApiKeyEntry), AuthError> {
        use base64::Engine;

        if self.by_name.contains_key(name) {
            return Err(AuthError::KeyExists(name.to_owned()));
        }
        let mut secret = [0u8; 32];
        super::fill_random(&mut secret);
        let raw_key = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(secret);
        let mut entry = ApiKeyEntry::from_hash(name, KeyHash::of(&raw_key), grant);
        entry.expires_at = expires_at;
        self.insert(entry.clone())?;
        Ok((raw_key, entry))
    }

    /// Store an entry, replacing the one of the same name.
    ///
    /// # Errors
    ///
    /// Returns an error if a key of another name has the same secret: a
    /// request could not be attributed to either.
    pub fn insert(&mut self, entry: ApiKeyEntry) -> Result<(), AuthError> {
        if let Some(other) = self.by_hash.get(&entry.hash)
            && *other != entry.name
        {
            return Err(AuthError::Config(format!(
                "API keys {other:?} and {:?} are the same secret",
                entry.name
            )));
        }
        self.remove(&entry.name);
        self.by_hash.insert(entry.hash.clone(), entry.name.clone());
        self.by_name.insert(entry.name.clone(), entry);
        Ok(())
    }

    /// Remove a key, returning what was stored.
    pub fn remove(&mut self, name: &str) -> Option<ApiKeyEntry> {
        let entry = self.by_name.remove(name)?;
        self.by_hash.remove(&entry.hash);
        Some(entry)
    }

    /// The stored entry of a name.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&ApiKeyEntry> {
        self.by_name.get(name)
    }

    /// Every key name, sorted.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.by_name.keys().map(String::as_str)
    }

    /// What a raw key grants.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError::InvalidApiKey`] for an unknown key and
    /// [`AuthError::ExpiredApiKey`] for one past its expiry.
    pub fn authenticate(&self, raw_key: &str) -> Result<AuthContext, AuthError> {
        let entry = self
            .by_hash
            .get(&KeyHash::of(raw_key))
            .and_then(|name| self.by_name.get(name))
            .ok_or(AuthError::InvalidApiKey)?;
        if entry.expires_at.is_some_and(|at| unix_now() >= at) {
            return Err(AuthError::ExpiredApiKey(entry.name.clone()));
        }
        Ok(AuthContext {
            principal: entry.name.clone(),
            method: AuthMethod::ApiKey,
            admin: entry.grant.admin,
            roles: entry.grant.roles.clone(),
            namespaces: entry.grant.namespaces.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_minted_key_authenticates_with_its_grant_until_removed() {
        let mut store = ApiKeyStore::new();
        let grant = KeyGrant {
            namespaces: vec!["a".into()],
            admin: true,
            roles: vec!["writer".into()],
        };
        let (raw, _) = store.mint("k", None, grant).unwrap();
        // However often: a key is not a token to be used up.
        for _ in 0..100 {
            let ctx = store.authenticate(&raw).unwrap();
            assert_eq!(
                (ctx.principal.as_str(), ctx.admin, ctx.method),
                ("k", true, AuthMethod::ApiKey)
            );
            assert_eq!(
                (ctx.namespaces, ctx.roles),
                (vec!["a".into()], vec!["writer".into()])
            );
        }
        assert!(matches!(
            store.mint("k", None, KeyGrant::default()),
            Err(AuthError::KeyExists(_))
        ));
        store.remove("k").unwrap();
        assert!(store.authenticate(&raw).is_err());
    }

    #[test]
    fn strangers_cannot_lock_a_key_out() {
        let mut store = ApiKeyStore::new();
        let (raw, _) = store.mint("k", None, KeyGrant::default()).unwrap();
        for i in 0..1_000 {
            assert!(store.authenticate(&format!("guess number {i}")).is_err());
        }
        assert!(store.authenticate(&raw).is_ok());
    }

    #[test]
    fn a_replaced_key_loses_its_old_secret() {
        let mut store = ApiKeyStore::new();
        for raw in ["first-secret-value", "second-secret-value"] {
            let entry = ApiKeyEntry::from_raw("k", raw, KeyGrant::default()).unwrap();
            store.insert(entry).unwrap();
        }
        assert!(store.authenticate("first-secret-value").is_err());
        assert!(store.authenticate("second-secret-value").is_ok());
        let twin = ApiKeyEntry::from_raw("twin", "second-secret-value", KeyGrant::default());
        assert!(store.insert(twin.unwrap()).is_err());
    }

    #[test]
    fn an_expired_key_is_refused() {
        let mut store = ApiKeyStore::new();
        let (raw, _) = store.mint("k", Some(1), KeyGrant::default()).unwrap();
        assert!(matches!(
            store.authenticate(&raw),
            Err(AuthError::ExpiredApiKey(name)) if name == "k"
        ));
    }

    #[test]
    fn a_hash_round_trips_and_anything_else_is_refused() {
        let hash = KeyHash::of("some secret of enough length");
        let text = String::from(hash.clone());
        assert!(KeyHash::is_hash(&text));
        assert_eq!(KeyHash::try_from(text).unwrap(), hash);
        for bad in [
            "",
            "sha256:",
            "sha256:zz",
            "$argon2id$v=19$m=1,t=1,p=1$c2FsdA$aGFzaA",
        ] {
            assert!(KeyHash::try_from(bad.to_owned()).is_err(), "{bad}");
        }
        assert!(ApiKeyEntry::from_raw("k", "short", KeyGrant::default()).is_err());
    }
}
