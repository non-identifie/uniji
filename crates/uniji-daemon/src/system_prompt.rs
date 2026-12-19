//! A client's `systemPrompt`, carried between its v2 spelling and the agent's v1.
//!
//! The protocol specification's *Session setup* page states the rules.

use agent_client_protocol::v1::schema as v1;
use uniji_protocol::RpcError;
use uniji_protocol::session::{
    SessionSystemPromptCapabilities, SessionSystemPromptModeCapabilities,
    SessionSystemPromptOverrideCapabilities, SystemPrompt,
};

/// The daemon relays both modes; each session is held to what its own agent offers.
pub(crate) fn relayed() -> SessionSystemPromptCapabilities {
    SessionSystemPromptCapabilities::new().mode(
        SessionSystemPromptModeCapabilities::new()
            .override_(SessionSystemPromptOverrideCapabilities::new()),
    )
}

/// What the agent's `initialize` offers, in the spelling a client is checked against.
pub(crate) fn offered(declared: &v1::AgentCapabilities) -> Option<SessionSystemPromptCapabilities> {
    let offered = declared.session_capabilities.system_prompt.as_ref()?;
    serde_json::to_value(offered)
        .and_then(serde_json::from_value)
        .ok()
}

/// `prompt` as the agent's `session/new`, `load`, `resume` and `fork` carry it.
pub(crate) fn for_agent(prompt: Option<&SystemPrompt>) -> Option<v1::SystemPrompt> {
    serde_json::to_value(prompt?)
        .and_then(serde_json::from_value)
        .ok()
}

/// A restored session holds no `systemPrompt`, servers or roots, so any sent to a
/// host's held session is a replacement its agent cannot take without a rebind.
pub(crate) fn outlived_its_daemon() -> RpcError {
    RpcError::system_prompt_bound(
        "the session's agent outlived the daemon and keeps the systemPrompt it was bound with",
    )
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_prompt_reaches_the_agent_as_the_client_spelled_it() {
        let spelled =
            json!({"mode": "override", "content": [{"type": "text", "text": "be brief"}]});
        let prompt: SystemPrompt = serde_json::from_value(spelled.clone()).expect("decodes");
        let sent = for_agent(Some(&prompt)).expect("converts");
        assert_eq!(serde_json::to_value(sent).expect("encodes"), spelled);
    }

    #[test]
    fn an_agent_offering_override_is_read_as_offering_it() {
        let declared: v1::AgentCapabilities = serde_json::from_value(
            json!({"sessionCapabilities": {"systemPrompt": {"mode": {"override": {}}}}}),
        )
        .expect("decodes");
        let offered = offered(&declared).expect("offered");
        assert!(offered.mode.and_then(|mode| mode.override_).is_some());
        assert_eq!(offered_by(&json!({})), None);
    }

    fn offered_by(capabilities: &serde_json::Value) -> Option<SessionSystemPromptCapabilities> {
        let declared: v1::AgentCapabilities =
            serde_json::from_value(capabilities.clone()).expect("decodes");
        offered(&declared)
    }
}
