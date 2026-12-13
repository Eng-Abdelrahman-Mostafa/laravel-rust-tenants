//! Compact HMAC-SHA256 signed tokens: `base64url(payload) "." base64url(mac)`.
//!
//! Used for the OAuth `state` parameter (see [`SignedStateResolver`](crate::resolver::SignedStateResolver))
//! and impersonation links. Payloads carry an `exp` Unix timestamp; expired tokens are rejected.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use serde_json::{Map, Value};
use sha2::Sha256;

use crate::error::TenancyError;

type HmacSha256 = Hmac<Sha256>;

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

fn mac(key: &[u8]) -> Result<HmacSha256, TenancyError> {
    if key.len() < 16 {
        return Err(TenancyError::Config(
            "the signing key must be at least 16 bytes".into(),
        ));
    }
    HmacSha256::new_from_slice(key).map_err(|_| TenancyError::Config("invalid signing key".into()))
}

/// Sign `claims` (an object; `exp` is added) for `ttl`.
///
/// # Errors
///
/// Fails when the key is shorter than 16 bytes.
pub fn sign(
    key: &[u8],
    mut claims: Map<String, Value>,
    ttl: Duration,
) -> Result<String, TenancyError> {
    claims.insert("exp".into(), Value::from(now() + ttl.as_secs()));
    let payload = URL_SAFE_NO_PAD.encode(Value::Object(claims).to_string());
    let mut mac = mac(key)?;
    mac.update(payload.as_bytes());
    let signature = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    Ok(format!("{payload}.{signature}"))
}

/// Verify a token and return its claims.
///
/// # Errors
///
/// Returns [`TenancyError::InvalidSignature`] for a malformed, forged or expired token.
pub fn verify(key: &[u8], token: &str) -> Result<Map<String, Value>, TenancyError> {
    let (payload, signature) = token
        .split_once('.')
        .ok_or(TenancyError::InvalidSignature)?;
    let signature = URL_SAFE_NO_PAD
        .decode(signature)
        .map_err(|_| TenancyError::InvalidSignature)?;
    let mut mac = mac(key)?;
    mac.update(payload.as_bytes());
    mac.verify_slice(&signature)
        .map_err(|_| TenancyError::InvalidSignature)?;
    let payload = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| TenancyError::InvalidSignature)?;
    let Ok(Value::Object(claims)) = serde_json::from_slice::<Value>(&payload) else {
        return Err(TenancyError::InvalidSignature);
    };
    match claims.get("exp").and_then(Value::as_u64) {
        Some(exp) if exp >= now() => Ok(claims),
        _ => Err(TenancyError::InvalidSignature),
    }
}

/// The key for signing: `TenancyConfig::signing_key`, decoding a `base64:` prefix like `APP_KEY`.
///
/// # Errors
///
/// Fails when no key is configured.
pub fn key(config: &crate::TenancyConfig) -> Result<Vec<u8>, TenancyError> {
    let key = config
        .signing_key
        .as_deref()
        .ok_or_else(|| TenancyError::Config("set TENANCY_SIGNING_KEY or APP_KEY".into()))?;
    Ok(match key.strip_prefix("base64:") {
        Some(encoded) => base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|_| TenancyError::Config("the signing key isn't valid base64".into()))?,
        None => key.as_bytes().to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &[u8] = b"0123456789abcdef0123456789abcdef";

    #[test]
    fn round_trips() {
        let mut claims = Map::new();
        claims.insert("t".into(), Value::from(42));
        let token = sign(KEY, claims, Duration::from_secs(60)).unwrap();
        assert_eq!(verify(KEY, &token).unwrap()["t"], 42);
    }

    #[test]
    fn rejects_tampering_and_other_keys() {
        let token = sign(KEY, Map::new(), Duration::from_secs(60)).unwrap();
        let (payload, signature) = token.split_once('.').unwrap();
        let forged = format!(
            "{}.{signature}",
            URL_SAFE_NO_PAD.encode(r#"{"t":1,"exp":99999999999}"#)
        );
        assert!(verify(KEY, &forged).is_err());
        assert!(verify(b"another-key-another-key-another", &token).is_err());
        assert!(verify(KEY, payload).is_err());
    }

    #[test]
    fn rejects_expired_tokens() {
        let mut claims = Map::new();
        claims.insert("exp".into(), Value::from(1));
        let payload = URL_SAFE_NO_PAD.encode(Value::Object(claims).to_string());
        let mut mac = mac(KEY).unwrap();
        mac.update(payload.as_bytes());
        let token = format!(
            "{payload}.{}",
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        );
        assert!(verify(KEY, &token).is_err());
    }
}
