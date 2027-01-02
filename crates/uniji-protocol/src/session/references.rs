//! What a session's transcript names or holds, as one list. The protocol specification's
//! *Session references* page states the rules.

use std::path::PathBuf;

use agent_client_protocol_schema::v2::Meta;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::SessionId;
use crate::entry::EntryId;

/// `_sh.uniji/session/references`'s params.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionReferencesRequest {
    /// The session whose references are listed.
    pub session_id: SessionId,
    /// The `revision` of an earlier answer: say whether it is `outdated`, and send no list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check: Option<String>,
}

impl SessionReferencesRequest {
    /// The whole list of `session_id`.
    #[must_use]
    pub fn new(session_id: impl Into<SessionId>) -> Self {
        Self {
            session_id: session_id.into(),
            check: None,
        }
    }
}

/// `_sh.uniji/session/references`'s result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct SessionReferencesResponse {
    /// Names this answer, for a later `check`. Opaque.
    pub revision: String,
    /// To a `check`: whether the list has changed since that revision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outdated: Option<bool>,
    /// One per thing, the last named first. Absent from the answer to a `check`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references: Option<Vec<Reference>>,
    /// The oldest mentions were left out of `references`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

/// One thing a session's transcript names or holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Reference {
    /// What it is.
    pub kind: ReferenceKind,
    /// The words to draw it by.
    pub label: String,
    /// The name of the mark to draw beside it. Absent where none is known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub glyph: Option<String>,
    /// Its address: `http` or `https` for an external link, and what `_sh.uniji/file/fetch` or a
    /// file link takes for a file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    /// The session a `session` is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    /// A file's absolute path. Absent where the server does not know it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<PathBuf>,
    /// The 1-based line a file was last named at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    /// A file's type, where the server read it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    /// An attached file's bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    /// The transcript entry that last named it, or that holds it. Absent where none does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_id: Option<EntryId>,
    /// When it was last named, or posted, in Unix milliseconds. Absent where the server does not
    /// know.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<u64>,
    /// What an extension of the server says of it.
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<serde_json::Map<String, serde_json::Value>>")]
    pub meta: Option<Meta>,
}

impl Reference {
    /// A `kind` of thing drawn as `label`, with nothing else said.
    #[must_use]
    pub fn new(kind: ReferenceKind, label: impl Into<String>) -> Self {
        Self {
            kind,
            label: label.into(),
            glyph: None,
            uri: None,
            session_id: None,
            path: None,
            line: None,
            mime_type: None,
            size: None,
            entry_id: None,
            at: None,
            meta: None,
        }
    }
}

/// What a reference is.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ReferenceKind {
    /// A file the agent handed to the user.
    AttachedFile,
    /// An address in another system.
    ExternalLink,
    /// Another session.
    Session,
    /// A file an agent named.
    File,
    /// A kind this build does not know, or one an extension of the server adds. A client leaves
    /// out a reference whose kind it does not know.
    #[serde(untagged)]
    Other(String),
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn the_answer_to_a_check_carries_no_list() {
        let wire = json!({"revision": "r1", "outdated": false});
        let read: SessionReferencesResponse =
            serde_json::from_value(wire.clone()).expect("decodes");
        assert_eq!(read.references, None);
        assert_eq!(serde_json::to_value(read).expect("serializes"), wire);
    }

    #[test]
    fn a_kind_this_build_does_not_know_is_kept() {
        let wire = json!({
            "revision": "r1",
            "references": [{"kind": "poll", "label": "Lunch", "_meta": {"example/poll": {"id": 1}}}],
        });
        let read: SessionReferencesResponse =
            serde_json::from_value(wire.clone()).expect("decodes");
        let listed = read.references.as_ref().expect("a list");
        assert_eq!(listed[0].kind, ReferenceKind::Other("poll".into()));
        assert_eq!(serde_json::to_value(read).expect("serializes"), wire);
    }
}
