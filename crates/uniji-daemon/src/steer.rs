//! The `_session/steering` extension, as `claude-code-acp` ships it —
//! how a prompt delivered as a steer reaches the one adapter that offers it.
//!
//! ACP defines no steering of its own; the shape here is the adapter's
//! (`src/acp-agent.ts`, `STEER_METHOD` and `steer()`, read 2026-09-25):
//!
//! - advertised at **top-level** `InitializeResponse._meta.steering.supported`,
//!   a sibling of `agentCapabilities` rather than a field inside it, which is
//!   why `advertised` reads `meta` and not the capabilities struct;
//! - requested with the relevant subset of a `session/prompt` — `sessionId`
//!   and `prompt` content blocks — plus a `_meta.steering.idleBehavior` the
//!   host opts into;
//! - answered with one of three outcomes, a [`SteeringResponse`].
//!
//! The daemon always opts into `promptRequired`. Without it the adapter's idle
//! fallback is to start a *detached* turn with the message: one the daemon's
//! turn loop never sent a prompt for, whose output would stream into a
//! session the daemon reads as idle. With it, a steer that loses the race against
//! the turn ending is handed back untouched, and the daemon runs it as a prompt of its own.

use agent_client_protocol::v1::schema::{ContentBlock, InitializeResponse};
use agent_client_protocol::{JsonRpcRequest, JsonRpcResponse};
use serde::{Deserialize, Serialize};

/// The one `idleBehavior` the adapter accepts, and the one the daemon asks for.
pub const PROMPT_REQUIRED: &str = "promptRequired";

/// Whether an adapter's `initialize` reply says it serves `_session/steering`.
///
/// Read off `_meta` rather than `agent_capabilities`: the extension is not
/// an ACP capability, and the adapter puts the flag beside them, not inside.
#[must_use]
pub(crate) fn advertised(initialized: &InitializeResponse) -> bool {
    initialized
        .meta
        .as_ref()
        .and_then(|meta| meta.get("steering"))
        .and_then(|steering| steering.get("supported"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
}

/// `_session/steering`, and its reply.
///
/// `camelCase` because it goes *out* to the adapter, as a
/// `session/set_config_option` does.
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "_session/steering", response = SteeringResponse)]
#[serde(rename_all = "camelCase")]
pub struct SteeringRequest {
    /// The ACP session id, without the daemon's adapter prefix.
    pub session_id: String,
    /// The message to inject, as content blocks.
    pub prompt: Vec<ContentBlock>,
    /// The request-level options.
    #[serde(rename = "_meta")]
    pub meta: SteerMeta,
}

impl SteeringRequest {
    /// A steer of `prompt` into `acp_session_id`, opting into the host-owned
    /// idle fallback.
    #[must_use]
    pub(crate) fn new(acp_session_id: String, prompt: Vec<ContentBlock>) -> Self {
        Self {
            session_id: acp_session_id,
            prompt,
            meta: SteerMeta {
                steering: SteeringOptions {
                    idle_behavior: Some(PROMPT_REQUIRED.to_string()),
                },
            },
        }
    }
}

/// The request-level options under `_meta`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SteerMeta {
    /// The options under `steering`.
    #[serde(default)]
    pub steering: SteeringOptions,
}

/// The steering options a request carries.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SteeringOptions {
    /// What the adapter does when no turn is running: [`PROMPT_REQUIRED`]
    /// hands the steer back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_behavior: Option<String>,
}

impl SteerMeta {
    /// Whether the request asked to be handed back rather than run detached
    /// when no turn is running.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn opts_into_prompt_required(&self) -> bool {
        self.steering.idle_behavior.as_deref() == Some(PROMPT_REQUIRED)
    }
}

/// What the adapter answered, in its own spelling.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonRpcResponse)]
#[serde(tag = "outcome", rename_all = "camelCase")]
#[non_exhaustive]
pub enum SteeringResponse {
    /// The message joined the running turn.
    Injected,
    /// No turn was running, and the adapter started one with the message.
    StartedNewTurn,
    /// No turn was running, and the message is handed back to be sent as a prompt.
    PromptRequired {
        /// The adapter's reason, when it gives one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

#[cfg(test)]
mod tests {
    use agent_client_protocol::schema::ProtocolVersion;
    use serde_json::json;

    use super::*;

    /// The flag lives beside `agentCapabilities`, not inside it — pinned
    /// because the obvious place to look is the wrong one, and a read of
    /// `agent_capabilities` would answer false for every adapter forever.
    #[test]
    fn the_capability_is_read_off_top_level_meta() {
        let advertising: InitializeResponse = serde_json::from_value(json!({
            "protocolVersion": 1,
            "agentCapabilities": {},
            "_meta": {"steering": {"supported": true}},
        }))
        .expect("decodes");
        assert!(advertised(&advertising));

        let silent = InitializeResponse::new(ProtocolVersion::V1);
        assert!(!advertised(&silent));

        let declining: InitializeResponse = serde_json::from_value(json!({
            "protocolVersion": 1,
            "_meta": {"steering": {"supported": false}},
        }))
        .expect("decodes");
        assert!(!advertised(&declining));
    }

    /// What goes out: the adapter's own field names, a text block, and the
    /// opt-in — the three things it validates before doing anything.
    #[test]
    fn a_steer_carries_the_prompt_shape_and_the_opt_in() {
        let request = SteeringRequest::new("acp-1".to_string(), vec!["and the tests".into()]);
        assert_eq!(
            serde_json::to_value(&request).expect("serializes"),
            json!({
                "sessionId": "acp-1",
                "prompt": [{"type": "text", "text": "and the tests"}],
                "_meta": {"steering": {"idleBehavior": "promptRequired"}},
            })
        );
        assert!(request.meta.opts_into_prompt_required());
    }

    /// Each reply, in the adapter's spelling.
    #[test]
    fn every_reply_decodes() {
        for (wire, reply) in [
            (json!({"outcome": "injected"}), SteeringResponse::Injected),
            (
                json!({"outcome": "startedNewTurn"}),
                SteeringResponse::StartedNewTurn,
            ),
            (
                json!({"outcome": "promptRequired", "reason": "noRunningTurn"}),
                SteeringResponse::PromptRequired {
                    reason: Some("noRunningTurn".to_string()),
                },
            ),
        ] {
            let decoded: SteeringResponse = serde_json::from_value(wire).expect("decodes");
            assert_eq!(decoded, reply);
        }
    }
}
