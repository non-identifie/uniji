//! What an agent asks of a person beside `needsUser`, and a person putting it aside. The protocol
//! specification's *Session state* and *Session setup* pages state the rules.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::SessionId;

/// What a session's `needsUser` was raised with, which a person can dismiss.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AttentionRequest {
    /// What to read before acting, as Markdown; absent when the reason says it all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<String>,
}

/// `_sh.uniji/session/dismiss_attention`'s params: a person puts a request aside.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DismissAttentionRequest {
    /// The session whose request is dismissed.
    pub session_id: SessionId,
    /// The `needsUser` dismissed. One the session no longer holds changes nothing.
    pub reason: String,
}

/// The answer to `_sh.uniji/session/dismiss_attention`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DismissAttentionResponse {}
