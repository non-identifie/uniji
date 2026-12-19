//! The pairing offer `paseo daemon pair` prints, as a link.

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use serde::Deserialize;

const OFFER_FRAGMENT: &str = "#offer=";

/// What a pairing link carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Offer {
    /// The daemon's identity at the relay.
    pub server_id: String,
    /// The key its messages are sealed to.
    pub daemon_public_key: [u8; 32],
    /// `host:port`, without a scheme.
    pub endpoint: String,
    /// Whether the relay is reached over `wss://`.
    pub use_tls: bool,
}

/// Why a pairing link is not one Uniji can use.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum OfferError {
    /// The link carries no `#offer=` fragment.
    #[error("not a Paseo pairing link: `paseo daemon pair` prints one ending in #offer=…")]
    NotAnOfferLink,
    /// The fragment is not base64 of a JSON offer.
    #[error("the pairing link's offer is unreadable")]
    Unreadable,
    /// The offer is of a version Uniji does not read.
    #[error("the pairing link is for offer version {0}; Uniji reads version 2")]
    Version(u64),
    /// The daemon's key is not 32 bytes.
    #[error("the pairing link's daemon key is not a 32-byte key")]
    Key,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Wire {
    v: u64,
    server_id: String,
    daemon_public_key_b64: String,
    relay: WireRelay,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireRelay {
    endpoint: String,
    use_tls: Option<bool>,
}

impl Offer {
    /// The offer a link printed by `paseo daemon pair` carries.
    ///
    /// # Errors
    ///
    /// When the link is not an offer link, or its offer is unreadable, of another
    /// version, or carries a daemon key of the wrong size.
    pub fn parse(link: &str) -> Result<Self, OfferError> {
        let encoded = link
            .trim()
            .split_once(OFFER_FRAGMENT)
            .map(|(_, offer)| offer.trim_end_matches('='))
            .ok_or(OfferError::NotAnOfferLink)?;
        let json = URL_SAFE_NO_PAD
            .decode(encoded)
            .map_err(|_| OfferError::Unreadable)?;
        let wire: Wire = serde_json::from_slice(&json).map_err(|_| OfferError::Unreadable)?;
        if wire.v != 2 {
            return Err(OfferError::Version(wire.v));
        }
        let daemon_public_key = STANDARD
            .decode(&wire.daemon_public_key_b64)
            .ok()
            .and_then(|key| <[u8; 32]>::try_from(key).ok())
            .ok_or(OfferError::Key)?;
        Ok(Self {
            server_id: wire.server_id,
            daemon_public_key,
            endpoint: wire.relay.endpoint,
            use_tls: wire.relay.use_tls.unwrap_or(true),
        })
    }

    /// The client's socket; the relay assigns the connection id.
    pub fn client_url(&self) -> String {
        let scheme = if self.use_tls { "wss" } else { "ws" };
        format!(
            "{scheme}://{}/ws?serverId={}&role=client&v=2",
            self.endpoint,
            percent_encoding::utf8_percent_encode(
                &self.server_id,
                percent_encoding::NON_ALPHANUMERIC
            )
        )
    }
}
