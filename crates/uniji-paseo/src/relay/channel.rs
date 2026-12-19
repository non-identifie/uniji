//! `TweetNaCl`'s `box` with the nonce carried in front, as Paseo's relay seals:
//! `nonce(24) ‖ MAC(16) ‖ ciphertext`.

use crypto_box::aead::{Aead, AeadCore, OsRng};
use crypto_box::{Nonce, PublicKey, SalsaBox, SecretKey};
use curve25519_dalek::montgomery::MontgomeryPoint;

const NONCE: usize = 24;

/// A relay frame that did not open.
#[derive(Debug, thiserror::Error)]
#[error("a relay frame did not open with this pairing's key")]
pub struct ChannelError;

/// A low-order key makes the shared secret all zeros, readable by anyone;
/// Paseo's `packages/relay/src/crypto.ts` refuses it too.
#[derive(Debug, thiserror::Error)]
#[error("the daemon's key would let anyone read the channel; pair again (`paseo daemon pair`)")]
pub struct UnsafeKey;

/// One pairing's sealed channel.
pub struct Channel(SalsaBox);

impl std::fmt::Debug for Channel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Channel").finish_non_exhaustive()
    }
}

impl Channel {
    /// The channel between the daemon's public key and this client's secret.
    ///
    /// # Errors
    ///
    /// When the daemon's key would make the shared secret readable by anyone.
    pub fn new(peer_public: &[u8; 32], own_secret: &[u8; 32]) -> Result<Self, UnsafeKey> {
        let shared = MontgomeryPoint(*peer_public).mul_clamped(*own_secret);
        if shared.as_bytes().iter().all(|byte| *byte == 0) {
            return Err(UnsafeKey);
        }
        Ok(Self(SalsaBox::new(
            &PublicKey::from(*peer_public),
            &SecretKey::from(*own_secret),
        )))
    }

    /// `nonce ‖ MAC ‖ ciphertext` for `plaintext`.
    pub fn seal(&self, plaintext: &[u8]) -> Vec<u8> {
        let nonce = SalsaBox::generate_nonce(&mut OsRng);
        let mut bundle = nonce.to_vec();
        // Encrypting into a Vec only fails on a plaintext past `u32::MAX` bytes,
        // which the 32 MiB frame cap rules out.
        bundle.extend(self.0.encrypt(&nonce, plaintext).unwrap_or_default());
        bundle
    }

    /// The plaintext of a bundle `seal` or Paseo's relay produced.
    ///
    /// # Errors
    ///
    /// When the bundle is short or was not sealed with this pairing's key.
    pub fn open(&self, bundle: &[u8]) -> Result<Vec<u8>, ChannelError> {
        if bundle.len() < NONCE {
            return Err(ChannelError);
        }
        let (nonce, sealed) = bundle.split_at(NONCE);
        self.0
            .decrypt(Nonce::from_slice(nonce), sealed)
            .map_err(|_| ChannelError)
    }
}
