//! What Uniji adds to `session/archive`: `force`, and the answer to a guard that asked the
//! agent to check first.

use agent_client_protocol_schema::v2::{ArchiveSessionRequest, ArchiveSessionResponse};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::meta::{self, key};

/// What Uniji adds to `session/archive`, under [`key::SESSION_ARCHIVE`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SessionArchiveMeta {
    /// Skips the guards of `PreArchive`, never what removing a worktree protects.
    /// Absent means false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force: Option<bool>,
}

/// What Uniji adds to the answer of `session/archive`, under [`key::SESSION_ARCHIVE`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SessionArchiveResponseMeta {
    /// The session is not archived yet: a guard asked its agent to check first, which archives it
    /// once it has, or its running turn has still to end. Absent means false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checking: Option<bool>,
}

/// Marks `request` as forced, which skips the guards.
#[must_use]
pub fn forced_archive(mut request: ArchiveSessionRequest) -> ArchiveSessionRequest {
    meta::update(
        &mut request.meta,
        key::SESSION_ARCHIVE,
        |held: &mut SessionArchiveMeta| held.force = Some(true),
    );
    request
}

/// Whether `request` is forced.
#[must_use]
pub fn is_forced_archive(request: &ArchiveSessionRequest) -> bool {
    meta::get::<SessionArchiveMeta>(request.meta.as_ref(), key::SESSION_ARCHIVE)
        .and_then(|held| held.force)
        .unwrap_or(false)
}

/// The answer to `session/archive` of a session not archived yet: its agent checks first, or its
/// turn has still to end.
#[must_use]
pub fn archive_checking() -> ArchiveSessionResponse {
    let mut response = ArchiveSessionResponse::new();
    meta::put(
        &mut response.meta,
        key::SESSION_ARCHIVE,
        &SessionArchiveResponseMeta {
            checking: Some(true),
        },
    );
    response
}

/// Whether `response` says its session is not archived yet.
#[must_use]
pub fn is_archive_checking(response: &ArchiveSessionResponse) -> bool {
    meta::get::<SessionArchiveResponseMeta>(response.meta.as_ref(), key::SESSION_ARCHIVE)
        .and_then(|held| held.checking)
        .unwrap_or(false)
}

/// Whether `result`, answering a close, an archive or a delete, ended its session's activity on
/// the connection: an archive still checking ended nothing.
#[must_use]
pub fn ends_activity(result: &Value) -> bool {
    !ArchiveSessionResponse::deserialize(result)
        .is_ok_and(|response| is_archive_checking(&response))
}
