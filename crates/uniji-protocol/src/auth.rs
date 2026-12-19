//! Whether an agent is signed in, and signing it in and out. The protocol specification's
//! *Accounts* page states the rules, § An agent's sign-in.

use agent_client_protocol_schema::v2;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::sequence::Seq;

/// `_sh.uniji/auth/status`: asks one agent whether it is signed in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentAuthStatusRequest {
    /// The agent, as `sh.uniji/agents` names it.
    pub agent: String,
}

/// What an agent says of its sign-in, and how it can be signed in and out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AgentAuthStatusResponse {
    /// The agent's reading; `unknown` when it has no live connection or serves none.
    pub state: v2::AuthState,
    /// The accounts the agent has configured, for display. Absent when it does not say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accounts: Option<Vec<v2::AuthAccount>>,
    /// The ways the agent can be signed in; empty when it has no live connection.
    pub methods: Vec<AgentAuthMethod>,
    /// Whether `_sh.uniji/auth/logout` is served for this agent.
    pub sign_out: bool,
    /// The place on the `auth` topic the reading reflects.
    pub seq: Seq,
}

/// One way to sign an agent in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AgentAuthMethod {
    /// What `_sh.uniji/auth/login` names.
    pub method_id: String,
    /// The method's display name.
    pub name: String,
    /// More about the method, for a person.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// How the method runs.
    pub kind: AuthMethodKind,
}

/// How a sign-in method runs. A client offers none it does not know.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum AuthMethodKind {
    /// The agent signs itself in, asking what it needs of the client that called
    /// `_sh.uniji/auth/login`.
    Agent,
    /// The agent's own program signs it in, in a terminal.
    Terminal,
    /// A kind this build does not know.
    #[serde(untagged)]
    Other(String),
}

/// `_sh.uniji/auth/login`: signs one agent in. Answered once the agent is, or has refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AgentLoginRequest {
    /// The agent, as `sh.uniji/agents` names it.
    pub agent: String,
    /// One of the `methods` its status lists.
    pub method_id: String,
}

/// The agent is signed in.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentLoginResponse {}

/// `_sh.uniji/auth/logout`: signs one agent out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentLogoutRequest {
    /// The agent, as `sh.uniji/agents` names it.
    pub agent: String,
}

/// The agent is signed out.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentLogoutResponse {}

/// `_sh.uniji/auth/changed`: an agent read its sign-in again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentAuthChangedNotification {
    /// The agent, as `sh.uniji/agents` names it.
    pub agent: String,
    /// The agent's reading.
    pub state: v2::AuthState,
    /// The accounts the agent has configured, whole. Absent when it does not say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accounts: Option<Vec<v2::AuthAccount>>,
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    #[test]
    fn a_status_round_trips_with_a_kind_this_build_does_not_know() {
        let wire = json!({
            "state": "unauthenticated",
            "methods": [
                {"methodId": "browser", "name": "Browser", "kind": "agent"},
                {"methodId": "cli", "name": "Terminal", "description": "Runs the CLI",
                 "kind": "terminal"},
                {"methodId": "qr", "name": "QR code", "kind": "qrCode"},
            ],
            "signOut": true,
            "seq": 4,
        });
        let status: AgentAuthStatusResponse =
            serde_json::from_value(wire.clone()).expect("decodes");
        assert_eq!(status.methods[0].kind, AuthMethodKind::Agent);
        assert_eq!(status.methods[1].kind, AuthMethodKind::Terminal);
        assert_eq!(
            status.methods[2].kind,
            AuthMethodKind::Other("qrCode".to_string())
        );
        assert_eq!(serde_json::to_value(&status).expect("encodes"), wire);
    }

    #[test]
    fn accounts_known_to_be_none_differ_from_accounts_not_said() {
        let read = |accounts: Option<Value>| {
            let mut wire = json!({"agent": "a", "state": "authenticated"});
            if let Some(accounts) = accounts {
                wire["accounts"] = accounts;
            }
            serde_json::from_value::<AgentAuthChangedNotification>(wire)
                .expect("decodes")
                .accounts
        };
        assert_eq!(read(None), None);
        assert_eq!(read(Some(json!([]))), Some(Vec::new()));
    }
}
