//! Identity tokens as whoever authenticates a person would sign them.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{json, Value};

/// A key that signs identity tokens, and how a node is told to trust it.
pub struct Signer {
    pub kid: String,
    pub key: EncodingKey,
    pub trusted: String,
}

impl Signer {
    pub fn new(kid: &str) -> Self {
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
        let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
        let x = URL_SAFE_NO_PAD.encode(pair.public_key().as_ref());
        Self {
            kid: kid.into(),
            key: EncodingKey::from_ed_der(pkcs8.as_ref()),
            trusted: format!("{kid}={x}"),
        }
    }

    /// A token for `identity` in `teams`, of `tenant`, expiring `in_secs`
    /// from now (or before, if negative).
    pub fn token(&self, tenant: &str, identity: &str, teams: &[&str], in_secs: i64) -> String {
        self.signed(&claims(tenant, identity, teams, in_secs))
    }

    pub fn signed(&self, claims: &Value) -> String {
        let header = Header {
            kid: Some(self.kid.clone()),
            ..Header::new(Algorithm::EdDSA)
        };
        jsonwebtoken::encode(&header, claims, &self.key).unwrap()
    }
}

pub fn claims(tenant: &str, identity: &str, teams: &[&str], in_secs: i64) -> Value {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    json!({
        "aud": "vellev",
        "tenant": tenant,
        "identity_id": identity,
        "teams": teams,
        "iat": now,
        "exp": now + in_secs,
    })
}
