//! An archive that waits on the session's turn, and a person keeping the session. The protocol
//! specification's *Session state* and *Session setup* pages state the rules.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::SessionId;

/// An archive asked for that has not landed, because the session's turn is running.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum PendingArchive {
    /// The session archives when its turn ends normally.
    Armed,
    /// A guard has the session's agent check first, and nothing is armed yet.
    Checking,
    /// A value this build does not know, kept as received. Read as no archive pending.
    #[serde(untagged)]
    Other(String),
}

/// `_sh.uniji/session/disarm_archive`'s params: a person keeps an armed session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DisarmArchiveRequest {
    /// The session to keep. One that is not armed is left as it is.
    pub session_id: SessionId,
}

/// The answer to `_sh.uniji/session/disarm_archive`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DisarmArchiveResponse {}
