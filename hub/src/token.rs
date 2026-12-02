//! Subscriber tokens.
//!
//! A token is `base64url(payload_json) + "." + base64url(HMAC-SHA256(secret, base64url(payload_json)))`,
//! with no padding. The payload is `{v: 1, t: [topics], exp: unix seconds, sub?, name?, p?, jti?}`.
//! Grav mints them in PHP with the subscriber secret; the hub only verifies.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

/// Longest token the hub will look at. A token for 32 long topics is well under this.
pub const MAX_TOKEN_LEN: usize = 16 * 1024;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Claims {
    pub v: u8,
    pub t: Vec<String>,
    pub exp: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sub: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p: Option<bool>,
    /// Random id of this token. Guests have no `sub`, so presence limits
    /// count their entries by this instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jti: Option<String>,
}

impl Claims {
    pub fn allows(&self, topic: &str) -> bool {
        self.t.iter().any(|t| t == topic)
    }

    pub fn presence_allowed(&self) -> bool {
        self.p == Some(true)
    }

    /// Who presence entries and posts count against: the signed-in user, or
    /// for a guest this token (by its `jti`, or its signature when it has none).
    pub fn holder(&self, token: &str) -> String {
        match (&self.sub, &self.jti) {
            (Some(sub), _) if !sub.is_empty() => format!("sub:{sub}"),
            (_, Some(jti)) if !jti.is_empty() => format!("jti:{jti}"),
            _ => format!("sig:{}", token.rsplit_once('.').map(|(_, sig)| sig).unwrap_or(token)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenError {
    Malformed,
    BadSignature,
    Expired,
    UnsupportedVersion,
}

impl TokenError {
    pub fn message(self) -> &'static str {
        match self {
            TokenError::Malformed => "malformed token",
            TokenError::BadSignature => "invalid token signature",
            TokenError::Expired => "token expired",
            TokenError::UnsupportedVersion => "unsupported token version",
        }
    }
}

/// Mint a token. The hub never needs this at runtime; tests, the load
/// example and other tooling do.
pub fn sign(secret: &[u8], claims: &Claims) -> String {
    let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).expect("claims serialize"));
    let mut mac = HmacSha256::new_from_slice(secret).expect("hmac accepts any key length");
    mac.update(payload.as_bytes());
    let sig = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    format!("{payload}.{sig}")
}

/// Check the signature (in constant time), the version and the expiry.
/// Topic scope is checked by the caller with `Claims::allows`.
pub fn verify(secret: &[u8], token: &str, now_secs: u64) -> Result<Claims, TokenError> {
    if token.is_empty() || token.len() > MAX_TOKEN_LEN {
        return Err(TokenError::Malformed);
    }
    let (payload, sig) = token.split_once('.').ok_or(TokenError::Malformed)?;
    let sig = URL_SAFE_NO_PAD.decode(sig).map_err(|_| TokenError::Malformed)?;
    let mut mac = HmacSha256::new_from_slice(secret).expect("hmac accepts any key length");
    mac.update(payload.as_bytes());
    // verify_slice compares in constant time.
    mac.verify_slice(&sig).map_err(|_| TokenError::BadSignature)?;

    let json = URL_SAFE_NO_PAD.decode(payload).map_err(|_| TokenError::Malformed)?;
    let claims: Claims = serde_json::from_slice(&json).map_err(|_| TokenError::Malformed)?;
    if claims.v != 1 {
        return Err(TokenError::UnsupportedVersion);
    }
    if claims.exp <= now_secs {
        return Err(TokenError::Expired);
    }
    Ok(claims)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &[u8] = b"subscriber-secret-for-tests-0123456789";

    fn claims(topics: &[&str], exp: u64) -> Claims {
        Claims {
            v: 1,
            t: topics.iter().map(|s| s.to_string()).collect(),
            exp,
            sub: Some("andy".into()),
            name: Some("Andy".into()),
            p: Some(true),
            jti: None,
        }
    }

    #[test]
    fn round_trip() {
        let c = claims(&["comments-pro:blog/post"], 2_000);
        let token = sign(SECRET, &c);
        assert_eq!(verify(SECRET, &token, 1_000), Ok(c));
    }

    #[test]
    fn expired_is_rejected() {
        let token = sign(SECRET, &claims(&["a"], 1_000));
        assert_eq!(verify(SECRET, &token, 1_000), Err(TokenError::Expired));
        assert_eq!(verify(SECRET, &token, 5_000), Err(TokenError::Expired));
    }

    #[test]
    fn wrong_secret_is_rejected() {
        let token = sign(b"another-secret", &claims(&["a"], 2_000));
        assert_eq!(verify(SECRET, &token, 1_000), Err(TokenError::BadSignature));
    }

    #[test]
    fn tampered_payload_is_rejected() {
        let token = sign(SECRET, &claims(&["a"], 2_000));
        let (_, sig) = token.split_once('.').unwrap();
        // Same signature, payload widened to another topic.
        let forged = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims(&["a", "b"], 2_000)).unwrap());
        assert_eq!(verify(SECRET, &format!("{forged}.{sig}"), 1_000), Err(TokenError::BadSignature));
        // Flipped signature byte.
        let mut bad = token.clone();
        let last = bad.pop().unwrap();
        bad.push(if last == 'A' { 'B' } else { 'A' });
        assert!(verify(SECRET, &bad, 1_000).is_err());
    }

    #[test]
    fn malformed_tokens_are_rejected() {
        for t in ["", "abc", "abc.", ".abc", "!!!.###", &"a".repeat(MAX_TOKEN_LEN + 1)] {
            assert!(verify(SECRET, t, 1).is_err(), "{t:?} should not verify");
        }
    }

    #[test]
    fn version_must_be_one() {
        let mut c = claims(&["a"], 2_000);
        c.v = 2;
        assert_eq!(verify(SECRET, &sign(SECRET, &c), 1_000), Err(TokenError::UnsupportedVersion));
    }

    #[test]
    fn topic_scope() {
        let c = claims(&["comments-pro:a", "comments-pro:a:typing"], 2_000);
        assert!(c.allows("comments-pro:a"));
        assert!(c.allows("comments-pro:a:typing"));
        assert!(!c.allows("comments-pro:b"));
        assert!(!c.allows("comments-pro:"));
        assert!(!c.allows(""));
    }

    #[test]
    fn matches_php_minting() {
        // Minted by PHP the way HubClient::mintToken() does (json_encode with
        // JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE, base64url, hash_hmac)
        // for exp 2000, so the two sides can't drift apart.
        let token = "eyJ2IjoxLCJ0IjpbImNvbW1lbnRzLXBybzpibG9nL3Bvc3QiXSwiZXhwIjoyMDAwLCJzdWIiOiJhbmR5IiwibmFtZSI6IkFuZHkgTWlsbGVyIiwicCI6dHJ1ZX0.fvvw20meC_Kiksvr2eq70K2m2saypyOkLuFiHZM6H-U";
        let c = verify(SECRET, token, 1_000).unwrap();
        assert_eq!(c.t, vec!["comments-pro:blog/post".to_string()]);
        assert_eq!(c.sub.as_deref(), Some("andy"));
        assert_eq!(c.name.as_deref(), Some("Andy Miller"));
        assert!(c.presence_allowed());
    }

    #[test]
    fn holder_comes_from_signed_claims() {
        let mut c = claims(&["a"], 2_000);
        assert_eq!(c.holder("x.sig"), "sub:andy");
        c.sub = None;
        c.jti = Some("r4nd0m".into());
        assert_eq!(c.holder("x.sig"), "jti:r4nd0m");
        c.jti = None;
        assert_eq!(c.holder("payload.sig"), "sig:sig");
    }

    #[test]
    fn php_tokens_with_a_jti_verify() {
        // HubClient::mintToken() output for a guest, exp 2000, jti "abc".
        let token = "eyJ2IjoxLCJ0IjpbImEiXSwiZXhwIjoyMDAwLCJwIjp0cnVlLCJqdGkiOiJhYmMifQ.65h4_9nwTRfjXjFAblv7KbXYV73W0ALUwOhDlgabPLo";
        let c = verify(SECRET, token, 1_000).unwrap();
        assert_eq!(c.jti.as_deref(), Some("abc"));
        assert_eq!(c.holder(token), "jti:abc");
    }
}
