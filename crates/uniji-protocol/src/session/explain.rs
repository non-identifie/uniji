//! Having a model explain a shell command. The protocol specification's *Tool calls* page states
//! the rules.

use agent_client_protocol_schema::v2::ToolCallId;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::SessionId;
use crate::envelope::{RpcError, capability_reason};

/// `_sh.uniji/session/explain` is served.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExplainCapability {}

/// `_sh.uniji/session/explain`'s params: the shell command to explain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ExplainRequest {
    /// The session whose agent ran the command, or asks to.
    pub session_id: SessionId,
    /// The `execute` call holding the command.
    pub tool_call_id: ToolCallId,
}

impl ExplainRequest {
    /// An explanation of the command `tool_call_id` holds.
    #[must_use]
    pub fn new(session_id: impl Into<SessionId>, tool_call_id: impl Into<ToolCallId>) -> Self {
        Self {
            session_id: session_id.into(),
            tool_call_id: tool_call_id.into(),
        }
    }
}

/// `_sh.uniji/session/explain`'s result. Empty: the explanation arrives as updates of the call,
/// in [`crate::tool_call::ToolCallMeta::explanation`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExplainResponse {}

/// `-32602`, reason `explainUnsupported`: no agent may explain a command of session `session_id`.
#[must_use]
pub fn explain_unsupported(session_id: &str) -> RpcError {
    RpcError::invalid_params(format!(
        "session {session_id} has no agent to explain a command"
    ))
    .with_reason(capability_reason::EXPLAIN)
}
