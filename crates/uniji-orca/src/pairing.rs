//! The `orca://pair?code=` link `orca pair --json` prints. The Orca backend page § Pairing

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Deserialize;

use crate::e2ee::{Bytes32, decode32};

/// What a pairing link carries: where the host listens, the token it issued and the key it holds.
#[derive(Clone, PartialEq, Eq)]
pub struct Pairing {
    /// The `ws://` address the host listens on.
    pub endpoint: String,
    pub(crate) device_token: String,
    pub(crate) host_key: Bytes32,
}

impl std::fmt::Debug for Pairing {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Pairing")
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

/// Why a pairing link does not read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum PairingError {
    /// Something other than what `orca pair --json` prints under `pairingUrl`.
    #[error("not an orca://pair link")]
    NotALink,
    /// The code is not the base64url JSON Orca writes.
    #[error("the pairing code does not read: {0}")]
    Unreadable(String),
    /// Only v2 links exist at the version this crate was read against.
    #[error("pairing link version {0} is not 2")]
    Version(u64),
    /// The relay needs the host signed in to Orca's account, which this crate does not speak.
    #[error("the link dials {0}, not a direct ws:// address")]
    NotDirect(String),
    /// The code Orca shows for its own phone app: the host blanks prompts and cuts outputs for it.
    #[error(
        "the link pairs Orca's own phone app; run `orca pair --address` for one that pairs Uniji"
    )]
    PhoneScope,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Code {
    v: u64,
    endpoint: String,
    device_token: String,
    public_key_b64: String,
    scope: Option<String>,
}

impl Pairing {
    /// The address a client keeps for the host, `orca+ws://host:port`, which carries no secret.
    pub fn address(&self) -> String {
        format!("orca+{}", self.endpoint)
    }

    /// Reads `link`, as `orca pair --json` prints it under `pairingUrl`.
    ///
    /// # Errors
    ///
    /// [`PairingError`] naming what does not read.
    pub fn parse(link: &str) -> Result<Self, PairingError> {
        let query = after_scheme(link.trim(), "orca")
            .and_then(|rest| rest.strip_prefix("pair?"))
            .ok_or(PairingError::NotALink)?;
        let code = query
            .split('&')
            .find_map(|pair| pair.strip_prefix("code="))
            .ok_or_else(|| PairingError::Unreadable("no code".into()))?;
        let json = URL_SAFE_NO_PAD
            .decode(code.trim_end_matches('='))
            .map_err(|error| PairingError::Unreadable(error.to_string()))?;
        let code: Code = serde_json::from_slice(&json)
            .map_err(|error| PairingError::Unreadable(error.to_string()))?;
        if code.scope.as_deref() == Some("mobile") {
            return Err(PairingError::PhoneScope);
        }
        if code.v != 2 {
            return Err(PairingError::Version(code.v));
        }
        let Some(host) = after_scheme(&code.endpoint, "ws") else {
            return Err(PairingError::NotDirect(code.endpoint));
        };
        if code.device_token.is_empty() {
            return Err(PairingError::Unreadable("deviceToken".into()));
        }
        let host_key = decode32(&code.public_key_b64)
            .ok_or_else(|| PairingError::Unreadable("publicKeyB64".into()))?;
        Ok(Self {
            // The WebSocket client dials a lower-case `ws` alone.
            endpoint: format!("ws://{host}"),
            device_token: code.device_token,
            host_key,
        })
    }
}

/// What follows `scheme://`, the scheme in any case.
fn after_scheme<'a>(url: &'a str, scheme: &str) -> Option<&'a str> {
    let (found, rest) = url.split_once("://")?;
    found.eq_ignore_ascii_case(scheme).then_some(rest)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn link(json: &str) -> String {
        format!("orca://pair?code={}", URL_SAFE_NO_PAD.encode(json))
    }

    /// The app's `OrcaPairingTests` reads the same table.
    #[test]
    fn every_link_of_the_shared_table_reads_as_it_says() {
        let table: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../tests/fixtures/pairing-links.json"))
                .expect("the table");
        for row in table {
            let case = &row["case"];
            match Pairing::parse(row["link"].as_str().expect("a link")) {
                Ok(pairing) => assert_eq!(row["endpoint"], pairing.endpoint.as_str(), "{case}"),
                Err(error) => assert_eq!(row["refused"], refusal(&error), "{case}"),
            }
        }
    }

    fn refusal(error: &PairingError) -> &'static str {
        match error {
            PairingError::NotALink => "notALink",
            PairingError::Unreadable(_) => "unreadable",
            PairingError::Version(_) => "version",
            PairingError::NotDirect(_) => "notDirect",
            PairingError::PhoneScope => "phoneApp",
        }
    }

    #[test]
    fn a_link_reads_its_endpoint_token_and_key() {
        let pairing = Pairing::parse(&link(
            r#"{"v":2,"endpoint":"ws://100.64.0.1:6768","deviceToken":"ab12","publicKeyB64":"D6poTtKIZ7l/Smot7l34zpdOdrcBjj8iocTPJnhXDyA=","scope":"runtime"}"#,
        ))
        .expect("reads");

        assert_eq!(pairing.endpoint, "ws://100.64.0.1:6768");
        assert_eq!(pairing.address(), "orca+ws://100.64.0.1:6768");
        assert_eq!(pairing.device_token, "ab12");
        assert!(
            !format!("{pairing:?}").contains("ab12"),
            "the token stays out of logs"
        );
    }

    #[test]
    fn a_link_for_orcas_phone_app_is_refused_naming_the_command_that_pairs() {
        let refused = Pairing::parse(&link(
            r#"{"v":2,"endpoint":"ws://100.64.0.1:6768","deviceToken":"ab12","publicKeyB64":"D6poTtKIZ7l/Smot7l34zpdOdrcBjj8iocTPJnhXDyA=","scope":"mobile"}"#,
        ))
        .expect_err("refused");

        assert_eq!(refused, PairingError::PhoneScope);
        assert!(refused.to_string().contains("orca pair --address"));
    }

    #[test]
    fn a_relay_link_is_refused() {
        assert_eq!(
            Pairing::parse(&link(
                r#"{"v":2,"endpoint":"wss://relay.example","deviceToken":"ab","publicKeyB64":"D6poTtKIZ7l/Smot7l34zpdOdrcBjj8iocTPJnhXDyA="}"#
            )),
            Err(PairingError::NotDirect("wss://relay.example".into()))
        );
    }
}
