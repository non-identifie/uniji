//! Reaching a client that is not connected, and saying a person is looking. The protocol
//! specification's *Push* page states the rules.

use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// What a client can ask to be reached for.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum PushEvent {
    /// The session waits on a person.
    NeedsUser,
    /// The session's work ended, background work included.
    Finished,
    /// The session's turn ended in an error; sent instead of `finished`.
    Failed,
    /// The session's agent was lost.
    Lost,
    /// A name this version does not know, kept as received and never bound.
    #[serde(untagged)]
    Other(String),
}

/// `_sh.uniji/push/register`'s params: binds a push endpoint for the events the client asks for.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PushRegisterRequest {
    /// Where the server posts: `https`, or `http` to a loopback host, with no query or fragment.
    pub push_url: String,
    /// The binding's identity; registering it again replaces the binding.
    pub send_token: String,
    /// The events the client asks for.
    pub events: Vec<PushEvent>,
    /// With it, each push carries its detail sealed to this key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<PushKey>,
}

/// The client's half of RFC 8291 for one binding, each base64url without padding.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PushKey {
    /// The uncompressed P-256 public key, 65 bytes.
    pub p256dh: String,
    /// The auth secret, 16 bytes.
    pub auth: String,
}

impl std::fmt::Debug for PushKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PushKey").finish_non_exhaustive()
    }
}

/// The token and key are credentials, and this type reaches `tracing`.
impl std::fmt::Debug for PushRegisterRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PushRegisterRequest")
            .field("push_url", &self.push_url)
            .field("events", &self.events)
            .finish_non_exhaustive()
    }
}

/// `_sh.uniji/push/register`'s result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PushRegisterResponse {
    /// The events bound: those asked for, without the names the server does
    /// not know.
    pub events: Vec<PushEvent>,
}

/// `_sh.uniji/client/presence`: a client saying whether it is on screen, which
/// lets a server hold back a push while a person is looking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ClientPresenceNotification {
    /// Whether the client is on screen.
    pub visible: bool,
    /// Milliseconds since a person last did something in the client, when it is sent.
    pub since_activity: u64,
}

/// The longest a visible client leaves between two `_sh.uniji/client/presence`, past
/// which a server counts it absent.
pub const MAX_PRESENCE_INTERVAL: Duration = Duration::from_secs(60);

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn push_verbs_take_camel_case_and_their_debug_hides_the_credentials() {
        let params: PushRegisterRequest = serde_json::from_value(json!({
            "pushUrl": "https://push.example",
            "sendToken": "secret-token",
            "events": ["needsUser", "finished", "failed", "lost"],
            "key": { "p256dh": "secret-point", "auth": "secret-auth" },
        }))
        .expect("decodes");
        assert_eq!(params.events.len(), 4);
        let shown = format!("{params:?}");
        assert!(!shown.contains("secret"), "{shown}");
        let key = params.key.expect("a key");
        assert!(!format!("{key:?}").contains("secret"));
    }

    #[test]
    fn a_register_naming_an_event_this_version_does_not_know_decodes() {
        let params: PushRegisterRequest = serde_json::from_value(json!({
            "pushUrl": "https://push.example",
            "sendToken": "t",
            "events": ["lost", "mentioned"],
        }))
        .expect("one unknown event does not fail the request");
        assert_eq!(
            params.events,
            [PushEvent::Lost, PushEvent::Other("mentioned".to_string())]
        );
    }

    #[test]
    fn presence_reads_its_wire_names() {
        let presence: ClientPresenceNotification =
            serde_json::from_value(json!({"visible": true, "sinceActivity": 12})).expect("decodes");
        assert!(presence.visible);
        assert_eq!(presence.since_activity, 12);
    }
}
