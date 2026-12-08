//! Payload signatures: `Tide-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256>`.
//!
//! The MAC covers `"{t}.{body}"` with the subscription secret (the full `whsec_...`
//! string as UTF-8). Receivers recompute it, compare in constant time, and reject
//! timestamps outside their tolerance to stop replays.

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

fn mac(secret: &str, timestamp: i64, body: &[u8]) -> HmacSha256 {
    // HMAC accepts keys of any length.
    let mut m = <HmacSha256 as KeyInit>::new_from_slice(secret.as_bytes())
        .unwrap_or_else(|_| unreachable_hmac());
    m.update(timestamp.to_string().as_bytes());
    m.update(b".");
    m.update(body);
    m
}

#[cold]
fn unreachable_hmac() -> HmacSha256 {
    // new_from_slice never fails for HMAC; fall back to an empty key rather than panic.
    <HmacSha256 as KeyInit>::new(&Default::default())
}

/// The `Tide-Signature` header value.
pub fn sign(secret: &str, timestamp: i64, body: &[u8]) -> String {
    let tag = mac(secret, timestamp, body).finalize().into_bytes();
    format!("t={timestamp},v1={}", hex::encode(tag))
}

/// Verifies a `Tide-Signature` header. `now` and `tolerance_secs` bound the timestamp.
pub fn verify(secret: &str, header: &str, body: &[u8], now: i64, tolerance_secs: i64) -> bool {
    let mut t = None;
    let mut sigs = Vec::new();
    for part in header.split(',') {
        match part.trim().split_once('=') {
            Some(("t", v)) => t = v.parse::<i64>().ok(),
            Some(("v1", v)) => sigs.extend(hex::decode(v).ok()),
            _ => {}
        }
    }
    let Some(t) = t else { return false };
    if (now - t).abs() > tolerance_secs {
        return false;
    }
    sigs.iter()
        .any(|s| mac(secret, t, body).verify_slice(s).is_ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_and_verify() {
        let h = sign("whsec_abc", 1_700_000_000, b"{\"a\":1}");
        assert!(h.starts_with("t=1700000000,v1="));
        assert!(verify("whsec_abc", &h, b"{\"a\":1}", 1_700_000_100, 300));
        assert!(!verify("whsec_abc", &h, b"{\"a\":2}", 1_700_000_100, 300));
        assert!(!verify("whsec_abd", &h, b"{\"a\":1}", 1_700_000_100, 300));
        assert!(!verify("whsec_abc", &h, b"{\"a\":1}", 1_700_001_000, 300));
        assert!(!verify("whsec_abc", "v1=00", b"", 0, 300));
    }

    #[test]
    fn known_vector() {
        // echo -n '1.{}' | openssl dgst -sha256 -hmac key
        assert_eq!(
            sign("key", 1, b"{}"),
            "t=1,v1=1ba6b8171186efc613e8bcc0cbdab2748f24984d7c5a84faa2637afa0e40d224"
        );
    }
}
