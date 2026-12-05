//! ACP v2's `terminal/cancel`, typed for the v1 connection the daemon holds to
//! its adapters. The SDK types it only under `unstable_protocol_v2`.

use agent_client_protocol::{JsonRpcRequest, JsonRpcResponse};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

/// The params ACP v2 names `CancelTerminalRequest`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "terminal/cancel", response = TerminalCancelReply)]
#[serde(rename_all = "camelCase")]
pub struct TerminalCancelRequest {
    /// The adapter's id of the session that owns the terminal.
    pub session_id: String,
    /// The terminal its `terminal_update` names.
    pub terminal_id: String,
}

// docs/protocol/tool-calls.md#cancelling-a-terminal
/// The acknowledgement ACP v2 names `CancelTerminalResponse`, carrying nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, JsonRpcResponse)]
pub struct TerminalCancelReply {}

/// Reads `null` as `{}`, as the SDK's `CancelTerminalResponse` does (`default_on_null!`,
/// agent-client-protocol-schema 1.21.2 `src/v2/agent.rs`).
impl<'de> Deserialize<'de> for TerminalCancelReply {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Option::<Map<String, Value>>::deserialize(deserializer)?;
        Ok(Self {})
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::TerminalCancelReply;

    #[test]
    fn an_acknowledgement_reads_from_null_an_empty_object_or_meta() {
        for reply in [json!(null), json!({}), json!({"_meta": {"x": 1}})] {
            assert_eq!(
                serde_json::from_value::<TerminalCancelReply>(reply.clone()).ok(),
                Some(TerminalCancelReply {}),
                "{reply}"
            );
        }
    }

    #[test]
    fn a_reply_that_is_not_an_object_is_refused() {
        assert!(serde_json::from_value::<TerminalCancelReply>(json!("ok")).is_err());
    }
}
