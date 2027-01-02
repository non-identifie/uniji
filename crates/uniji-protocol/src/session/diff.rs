//! What a session's worktree changed. The protocol specification's *Session diff* page states the
//! rules.

use std::path::PathBuf;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::SessionId;

/// What a session's files can be compared with.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum DiffComparison {
    /// Where the branch parted from the repository's default one.
    #[default]
    Base,
    /// The files as they were when the last prompt was sent.
    LastTurn,
    /// A comparison this build does not know.
    #[serde(untagged)]
    Other(String),
}

/// `_sh.uniji/session/diff`'s params: what to compare a session's files with, and how much of the
/// answer to send.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionDiffRequest {
    /// The session whose files are compared.
    pub session_id: SessionId,
    /// One of the comparisons the server `offers`; absent for `base`. One it does not offer is
    /// answered as `base`, which `compared` says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comparison: Option<DiffComparison>,
    /// Answer with this file alone, by its `path` in an earlier answer, with its changes even
    /// where they were held back `on_request`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// The `revision` of an earlier answer: say whether it is `outdated`, and send no file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check: Option<String>,
}

impl SessionDiffRequest {
    /// The whole of what `session_id` changed since its base.
    #[must_use]
    pub fn new(session_id: impl Into<SessionId>) -> Self {
        Self {
            session_id: session_id.into(),
            comparison: None,
            path: None,
            check: None,
        }
    }
}

/// `_sh.uniji/session/diff`'s result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct SessionDiffResponse {
    /// The comparisons the session can be asked for now. Empty for one whose directory is in no
    /// git repository, which has no diff and no other member.
    pub offers: Vec<DiffComparison>,
    /// What the files were compared with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compared: Option<Compared>,
    /// The absolute path every file's `path` is relative to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<PathBuf>,
    /// Names this answer, for a later `check`. Opaque.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    /// To a `check`: whether the diff has changed since that revision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outdated: Option<bool>,
    /// The files that changed, by path. Absent from the answer to a `check`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<ChangedFile>>,
    /// More files changed than `files` holds.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

/// What the files of an answer were compared with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Compared {
    /// The kind of point it is.
    pub kind: ComparedKind,
    /// The branch the base was found from, such as `main`, or `origin/main` for a session on the
    /// default branch itself. Absent where no branch was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The full hash of the commit. Absent where the point is no commit, and from a server that
    /// does not learn it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
}

/// The kind of point an answer's files were compared with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ComparedKind {
    /// The commit where the branch parted from another.
    Base,
    /// The last commit, as no base was found: only what is not committed is in the answer.
    Uncommitted,
    /// The files as they were when the last prompt was sent.
    LastTurn,
    /// A kind this build does not know.
    #[serde(untagged)]
    Other(String),
}

/// One file that changed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ChangedFile {
    /// Where it is, or was when it was deleted, relative to `root`.
    pub path: String,
    /// Where a renamed file was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_path: Option<String>,
    /// What happened to it.
    pub status: ChangedFileStatus,
    /// Lines added. Absent for a binary file, and from a server that does not count them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub additions: Option<u64>,
    /// Lines removed. Absent where `additions` is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletions: Option<u64>,
    /// It is no text, and has no `patch`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub binary: bool,
    /// A binary file's bytes, a deleted one's as it was. Absent from a server that does not
    /// learn it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    /// A tool wrote it, such as a lock file.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub generated: bool,
    /// Why a text file has no `patch`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_back: Option<HeldBack>,
    /// Its changes: the hunks of a unified diff, from the first `@@`, with no file header. Empty
    /// where no line changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch: Option<String>,
}

impl ChangedFile {
    /// A file at `path` and what happened to it, with nothing else said.
    #[must_use]
    pub fn new(path: impl Into<String>, status: ChangedFileStatus) -> Self {
        Self {
            path: path.into(),
            previous_path: None,
            status,
            additions: None,
            deletions: None,
            binary: false,
            size: None,
            generated: false,
            held_back: None,
            patch: None,
        }
    }
}

/// What happened to a file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ChangedFileStatus {
    /// It is new.
    Added,
    /// It was there and differs.
    Modified,
    /// It is gone.
    Deleted,
    /// It moved, whether or not it differs.
    Renamed,
    /// A status this build does not know, to read as `modified`.
    #[serde(untagged)]
    Other(String),
}

/// Why a text file's changes were left out of an answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum HeldBack {
    /// They are long: a request naming the file's `path` answers them.
    OnRequest,
    /// The server cannot send them.
    Unavailable,
    /// A reason this build does not know, to read as `unavailable`.
    #[serde(untagged)]
    Other(String),
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn an_answer_with_no_diff_is_its_empty_offers() {
        let none = json!({"offers": []});
        let read: SessionDiffResponse = serde_json::from_value(none.clone()).expect("decodes");
        assert_eq!(read, SessionDiffResponse::default());
        assert_eq!(serde_json::to_value(read).expect("serializes"), none);
    }

    #[test]
    fn a_word_this_build_does_not_know_is_kept() {
        let wire = json!({
            "offers": ["base", "last_commit"],
            "compared": {"kind": "last_commit"},
            "files": [{"path": "a", "status": "copied", "heldBack": "private"}],
        });
        let read: SessionDiffResponse = serde_json::from_value(wire.clone()).expect("decodes");
        assert_eq!(read.offers[1], DiffComparison::Other("last_commit".into()));
        assert_eq!(serde_json::to_value(read).expect("serializes"), wire);
    }
}
