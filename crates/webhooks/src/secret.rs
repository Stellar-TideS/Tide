//! Webhook signing secrets: generation and encryption at rest.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use rand::RngCore;
use tide_store::EncryptedSecret;

const PREFIX: &str = "whsec_";

#[derive(Debug, thiserror::Error)]
pub enum SecretError {
    #[error("server key must be 32 bytes as 64 hex characters or base64")]
    BadKey,
    #[error("cannot decrypt webhook secret: wrong server key or corrupt row")]
    Decrypt,
    #[error("cannot encrypt webhook secret")]
    Encrypt,
}

/// Encrypts and decrypts webhook secrets with the server key (ChaCha20-Poly1305).
#[derive(Clone)]
pub struct SecretBox {
    cipher: ChaCha20Poly1305,
}

impl std::fmt::Debug for SecretBox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SecretBox(..)")
    }
}

impl SecretBox {
    pub fn new(key: [u8; 32]) -> Self {
        Self {
            cipher: ChaCha20Poly1305::new(&Key::from(key)),
        }
    }

    /// Parses a key given as 64 hex characters or base64 of 32 bytes.
    pub fn from_text(s: &str) -> Result<Self, SecretError> {
        let s = s.trim();
        let bytes = hex::decode(s)
            .ok()
            .or_else(|| base64::engine::general_purpose::STANDARD.decode(s).ok())
            .or_else(|| URL_SAFE_NO_PAD.decode(s).ok())
            .ok_or(SecretError::BadKey)?;
        let key: [u8; 32] = bytes.try_into().map_err(|_| SecretError::BadKey)?;
        Ok(Self::new(key))
    }

    pub fn encrypt(&self, secret: &str) -> Result<EncryptedSecret, SecretError> {
        let mut nonce = [0u8; 12];
        rand::rng().fill_bytes(&mut nonce);
        let ciphertext = self
            .cipher
            .encrypt(&Nonce::from(nonce), secret.as_bytes())
            .map_err(|_| SecretError::Encrypt)?;
        Ok(EncryptedSecret {
            ciphertext,
            nonce: nonce.to_vec(),
        })
    }

    pub fn decrypt(&self, s: &EncryptedSecret) -> Result<String, SecretError> {
        let nonce: [u8; 12] = s
            .nonce
            .as_slice()
            .try_into()
            .map_err(|_| SecretError::Decrypt)?;
        let plain = self
            .cipher
            .decrypt(&Nonce::from(nonce), s.ciphertext.as_slice())
            .map_err(|_| SecretError::Decrypt)?;
        String::from_utf8(plain).map_err(|_| SecretError::Decrypt)
    }
}

/// A new random signing secret, `whsec_` plus 32 random bytes in URL-safe base64.
pub fn generate() -> String {
    let mut b = [0u8; 32];
    rand::rng().fill_bytes(&mut b);
    format!("{PREFIX}{}", URL_SAFE_NO_PAD.encode(b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_wrong_key() {
        let b = SecretBox::new([7; 32]);
        let s = generate();
        assert!(s.starts_with("whsec_") && s.len() == 6 + 43);
        let enc = b.encrypt(&s).unwrap();
        assert_ne!(enc.ciphertext, s.as_bytes());
        assert_eq!(b.decrypt(&enc).unwrap(), s);
        assert!(SecretBox::new([8; 32]).decrypt(&enc).is_err());
        // Fresh nonce per encryption.
        assert_ne!(b.encrypt(&s).unwrap().nonce, enc.nonce);
    }

    #[test]
    fn keys_parse_from_hex_or_base64() {
        assert!(SecretBox::from_text(&"ab".repeat(32)).is_ok());
        let b64 = base64::engine::general_purpose::STANDARD.encode([1u8; 32]);
        assert!(SecretBox::from_text(&b64).is_ok());
        assert!(SecretBox::from_text("short").is_err());
        assert!(SecretBox::from_text(&"ab".repeat(31)).is_err());
    }
}
