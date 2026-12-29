//! The backends a server reaches its agents through, and the state of its link to each. The
//! protocol specification's *Servers* page states the rules.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::initialize::AgentCapabilities;

/// One backend, as listed under [`key::BACKENDS`](crate::meta::key::BACKENDS); a server lists
/// itself first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AdvertisedBackend {
    /// Unique in the server's list; what an agent's `backend` names.
    pub id: String,
    /// What a person is shown for it.
    pub name: String,
    /// What it is, for a client that marks one kind apart from another.
    pub kind: String,
    /// The server's link to it.
    pub link: BackendLink,
    /// Unix epoch milliseconds of when it stopped being live; absent while it is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<u64>,
    /// Why it is not live, for a person.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// It is down because it is closed, and nothing is wrong; the server still looks for it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub away: bool,
    /// The id of the backend it is reached through; absent when the server reaches it itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub via: Option<String>,
    /// What the server serves of this backend's sessions and agents; absent on the server's own
    /// entry, whose are the connection's, and on a backend not reached yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Box<AgentCapabilities>>,
}

impl AdvertisedBackend {
    /// A live backend the server reaches itself.
    pub fn new(id: impl Into<String>, name: impl Into<String>, kind: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            kind: kind.into(),
            link: BackendLink::Live,
            since: None,
            reason: None,
            away: false,
            via: None,
            capabilities: None,
        }
    }
}

/// The state of a server's link to a backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum BackendLink {
    /// Its sessions are current.
    Live,
    /// The server is trying to reach it.
    Reconnecting,
    /// It said it is stopping, and may come back.
    Restarting,
    /// Not reached, or a state this build does not know.
    #[serde(other)]
    Down,
}

/// `_sh.uniji/backend/changed`: a backend, as it now stands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BackendChangedNotification {
    /// The backend's whole current state.
    pub backend: AdvertisedBackend,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_live_backend_carries_no_optional_member() {
        let wire = json!({"id": "relay", "name": "Relay", "kind": "example", "link": "live"});
        let backend = AdvertisedBackend::new("relay", "Relay", "example");
        assert_eq!(serde_json::to_value(&backend).expect("encodes"), wire);
        assert_eq!(
            serde_json::from_value::<AdvertisedBackend>(wire).expect("decodes"),
            backend
        );
    }

    #[test]
    fn a_link_state_this_build_does_not_know_reads_as_down() {
        let links: Vec<BackendLink> = serde_json::from_value(json!([
            "live",
            "reconnecting",
            "restarting",
            "down",
            "hibernating"
        ]))
        .expect("decodes");
        assert_eq!(
            links,
            [
                BackendLink::Live,
                BackendLink::Reconnecting,
                BackendLink::Restarting,
                BackendLink::Down,
                BackendLink::Down,
            ]
        );
    }
}
