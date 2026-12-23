//! Shared-token authentication.
//!
//! The token itself never crosses the wire. Each side sends a random nonce and proves knowledge of
//! the token with an HMAC-SHA256 over both nonces, the stream's role, and (over TLS/QUIC) keying
//! material exported from the TLS session. Binding to the TLS session means a proof captured by a
//! machine-in-the-middle cannot be replayed onto a different session.
//!
//! The server proves itself too, so a client never hands a file to a peer that lacks the token.

use crate::error::TransferError;
use ring::hmac;
use ring::rand::{SecureRandom, SystemRandom};

/// Token shipped in old sample configs. Public, therefore worthless; servers refuse it.
pub const DEFAULT_AUTH_TOKEN: &str = "shift_default_token";
/// Tokens shorter than this can plausibly be brute-forced offline from a captured handshake.
pub const RECOMMENDED_TOKEN_LEN: usize = 16;

pub const NONCE_LEN: usize = 32;
pub const PROOF_LEN: usize = 32;
/// Exported TLS keying material, or all zeroes on a plaintext connection.
pub type ChannelBinding = [u8; 32];

/// Everything a proof commits to.
pub struct Transcript<'a> {
    pub role: u8,
    pub transfer_id: &'a [u8; 16],
    pub client_nonce: &'a [u8; NONCE_LEN],
    pub server_nonce: &'a [u8; NONCE_LEN],
    pub binding: &'a ChannelBinding,
}

#[derive(Clone, Copy)]
pub enum Side {
    Client,
    Server,
}

impl Side {
    fn label(self) -> &'static [u8] {
        match self {
            Side::Client => b"shift-v2-client",
            Side::Server => b"shift-v2-server",
        }
    }
}

impl Transcript<'_> {
    // Every field after the (equal-length) label is fixed size, so concatenation is unambiguous.
    fn message(&self, side: Side) -> Vec<u8> {
        let mut m = side.label().to_vec();
        m.push(self.role);
        m.extend_from_slice(self.transfer_id);
        m.extend_from_slice(self.client_nonce);
        m.extend_from_slice(self.server_nonce);
        m.extend_from_slice(self.binding);
        m
    }
}

/// HMAC key derived from the configured token.
#[derive(Clone)]
pub struct AuthKey(hmac::Key);

impl AuthKey {
    pub fn new(token: &str) -> Self {
        Self(hmac::Key::new(hmac::HMAC_SHA256, token.as_bytes()))
    }

    pub fn prove(&self, side: Side, t: &Transcript<'_>) -> [u8; PROOF_LEN] {
        let tag = hmac::sign(&self.0, &t.message(side));
        let mut out = [0u8; PROOF_LEN];
        out.copy_from_slice(tag.as_ref());
        out
    }

    /// Constant-time verification.
    pub fn verify(&self, side: Side, t: &Transcript<'_>, proof: &[u8; PROOF_LEN]) -> bool {
        hmac::verify(&self.0, &t.message(side), proof).is_ok()
    }
}

pub fn random_bytes<const N: usize>() -> Result<[u8; N], TransferError> {
    let mut out = [0u8; N];
    SystemRandom::new()
        .fill(&mut out)
        .map_err(|_| TransferError::ConfigError("system random generator failed".into()))?;
    Ok(out)
}

pub fn generate_token() -> Result<String, TransferError> {
    Ok(crate::utils::to_hex(&random_bytes::<32>()?))
}

/// Decide whether a server may start with this token. `Ok(None)` means "mTLS only".
pub fn validate_server_token(
    token: &str,
    has_mtls: bool,
    allow_default: bool,
) -> Result<Option<String>, TransferError> {
    match token {
        "" if has_mtls => Ok(None),
        "" => Err(TransferError::ConfigError(
            "no auth token configured: set security.auth_token or SHIFT_AUTH_TOKEN, or use --tls".into(),
        )),
        DEFAULT_AUTH_TOKEN if !allow_default => Err(TransferError::ConfigError(
            "refusing to start with the public default auth token; set security.auth_token or \
             SHIFT_AUTH_TOKEN (for local development only: --allow-default-token)"
                .into(),
        )),
        t => Ok(Some(t.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proof_binds_token_side_role_and_channel() {
        let (id, cn, sn, b) = ([1; 16], [2; 32], [3; 32], [4; 32]);
        let t = Transcript { role: 0, transfer_id: &id, client_nonce: &cn, server_nonce: &sn, binding: &b };
        let key = AuthKey::new("secret");
        let proof = key.prove(Side::Client, &t);
        assert!(key.verify(Side::Client, &t, &proof));
        assert!(!key.verify(Side::Server, &t, &proof));
        assert!(!AuthKey::new("other").verify(Side::Client, &t, &proof));
        assert!(!key.verify(Side::Client, &Transcript { role: 1, ..t }, &proof));
        let other = [9; 32];
        let t2 = Transcript { role: 0, transfer_id: &id, client_nonce: &cn, server_nonce: &sn, binding: &other };
        assert!(!key.verify(Side::Client, &t2, &proof));
    }

    #[test]
    fn server_token_policy_fails_closed() {
        assert!(validate_server_token("", false, true).is_err());
        assert!(validate_server_token(DEFAULT_AUTH_TOKEN, false, false).is_err());
        assert!(validate_server_token(DEFAULT_AUTH_TOKEN, true, false).is_err());
        assert!(validate_server_token(DEFAULT_AUTH_TOKEN, false, true).is_ok());
        assert_eq!(validate_server_token("", true, false).unwrap(), None);
    }
}
