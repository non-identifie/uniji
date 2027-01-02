//! A host's session summaries as Uniji session rows.

use std::path::PathBuf;

use ahp_types::state::{SessionStatus, SessionSummary};
use uniji_protocol::prompt::{PromptCapabilities, PromptImageCapabilities};
use uniji_protocol::session::{
    RewindCapability, RewindDuringTurn, RewindMode, SessionInfo, SessionInfoCapabilities,
    SessionInfoMeta, SessionState,
};
use uniji_protocol::time::millis;
use uniji_server::percent::encode;
use uniji_server::state::bound_status;

pub(crate) fn row(summary: &SessionSummary) -> SessionInfo {
    let status = SessionStatus::from_bits(summary.status);
    let archived = is_archived(summary);
    let modified_at = millis(&summary.modified_at);
    let state = match bound_status(
        has(status, SessionStatus::InputNeeded),
        has(status, SessionStatus::InProgress),
    ) {
        SessionState::Idle if archived => SessionState::Asleep,
        state => state,
    };
    uniji_server::grants::bound_only(SessionInfo {
        id: summary.resource.clone(),
        title: summary.title.clone(),
        cwd: summary
            .working_directories
            .as_ref()
            .and_then(|directories| directories.first())
            .and_then(|uri| path(uri)),
        updated_at: Some(summary.modified_at.clone()),
        archived: Some(archived),
        additional_directories: summary
            .working_directories
            .iter()
            .flatten()
            .skip(1)
            .filter_map(|uri| path(uri))
            .collect(),
        uniji: SessionInfoMeta {
            adapter: summary.provider.clone(),
            created_at: millis(&summary.created_at)
                .or(modified_at)
                .unwrap_or_default(),
            state: Some(state),
            headline: summary.activity.clone(),
            capabilities: SessionInfoCapabilities {
                rewind: Some(rewind_capability()),
                ..SessionInfoCapabilities::bound(true)
            },
            prompt_capabilities: Box::new(prompt_capabilities()),
            archived_at: archived.then_some(modified_at).flatten(),
            unread_since: (!has(status, SessionStatus::IsRead))
                .then_some(modified_at)
                .flatten(),
            ..SessionInfoMeta::default()
        },
        extensions: serde_json::Map::new(),
    })
}

pub(crate) fn is_archived(summary: &SessionSummary) -> bool {
    has(
        SessionStatus::from_bits(summary.status),
        SessionStatus::IsArchived,
    )
}

pub(crate) fn set_archived(summary: &mut SessionSummary, is_archived: bool) {
    let flag = SessionStatus::IsArchived.bits();
    if is_archived {
        summary.status |= flag;
    } else {
        summary.status &= !flag;
    }
}

/// AHP truncates the conversation alone, and drops a running turn as it does.
pub(crate) fn rewind_capability() -> RewindCapability {
    RewindCapability {
        modes: vec![RewindMode::Conversation],
        during_turn: RewindDuringTurn::Stop,
    }
}

fn has(status: SessionStatus, flag: SessionStatus) -> bool {
    status.bits() & flag.bits() == flag.bits()
}

/// `path` as a `file://` URI, every byte but the unreserved ones and `/` percent-encoded.
pub(crate) fn file_uri(path: &std::path::Path) -> String {
    let path = path.to_string_lossy();
    let segments: Vec<String> = path.split('/').map(encode).collect();
    format!("file://{}", segments.join("/"))
}

/// A `file://` URI's path, percent-decoded; any other scheme names no local path.
pub(crate) fn path(uri: &str) -> Option<PathBuf> {
    let encoded = uri.strip_prefix("file://")?;
    let bytes = encoded.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        let escaped = (bytes[at] == b'%')
            .then(|| encoded.get(at + 1..at + 3))
            .flatten()
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        if let Some(byte) = escaped {
            decoded.push(byte);
            at += 3;
        } else {
            decoded.push(bytes[at]);
            at += 1;
        }
    }
    String::from_utf8(decoded).ok().map(PathBuf::from)
}

/// An image rides a message as an embedded attachment.
pub(crate) fn prompt_capabilities() -> PromptCapabilities {
    PromptCapabilities::new().image(PromptImageCapabilities::new())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_uri_is_a_decoded_path_and_another_scheme_none() {
        assert_eq!(path("file:///a%20b/c"), Some(PathBuf::from("/a b/c")));
        assert_eq!(path("vscode-remote://x/y"), None);
    }

    #[test]
    fn a_path_round_trips_through_its_file_uri() {
        let odd = std::path::Path::new("/a b/%c#d/é");
        assert_eq!(path(&file_uri(odd)).as_deref(), Some(odd));
    }
}
