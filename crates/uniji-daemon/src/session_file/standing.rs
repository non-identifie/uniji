//! The records that change what the session list says of a session, rather than its
//! transcript.

use super::{Record, persist, persist_record};
use crate::state::SharedState;
use crate::stored::StoredMark;
use uniji_protocol::session::SessionMark;

/// Persists a close or a resume. The caller holds the session-list lock, for
/// [`record_rename`](super::record_rename)'s reason.
pub(crate) async fn record_closed(state: &SharedState, session_id: &str, archived_at: Option<u64>) {
    let record = match archived_at {
        Some(archived_at) => Record::Archived { archived_at },
        None => Record::Unarchived,
    };
    let _ = persist_record(state, session_id, record).await;
}

/// Persists a mark change. The caller holds the session-list lock, for
/// [`record_rename`](super::record_rename)'s reason.
pub(crate) async fn record_mark(state: &SharedState, session_id: &str, mark: &SessionMark) {
    let record = StoredMark::of(mark).map(|mark| Record::Marked { mark });
    let _ = persist(state, session_id, record, None).await;
}

/// Persists what a person is awaited for. The caller holds the session-list
/// lock, for [`record_rename`](super::record_rename)'s reason.
pub(crate) async fn record_needs_user(
    state: &SharedState,
    session_id: &str,
    reason: Option<String>,
) {
    let _ = persist_record(state, session_id, Record::NeedsUser { reason }).await;
}

/// Persists whether the session archives when its turn ends. The caller holds
/// the session-list lock, for [`record_rename`](super::record_rename)'s reason.
pub(crate) async fn record_archive_armed(state: &SharedState, session_id: &str, armed: bool) {
    let _ = persist_record(state, session_id, Record::ArchiveArmed { armed }).await;
}

/// Persists the earliest unread turn end. The caller holds the session-list
/// lock, for [`record_rename`](super::record_rename)'s reason.
pub(crate) async fn record_unread(state: &SharedState, session_id: &str, since: Option<u64>) {
    let _ = persist_record(state, session_id, Record::Unread { since }).await;
}

/// Persists a person's takeover of the session's worktree. The caller holds the
/// session-list lock, for [`record_rename`](super::record_rename)'s reason.
pub(crate) async fn record_worktree_released(state: &SharedState, session_id: &str) {
    let _ = persist_record(state, session_id, Record::WorktreeReleased).await;
}

/// Persists the branch the session's worktree has checked out. The caller holds the
/// session-list lock, for [`record_rename`](super::record_rename)'s reason.
pub(crate) async fn record_worktree_branch(state: &SharedState, session_id: &str, branch: String) {
    let _ = persist_record(state, session_id, Record::WorktreeBranch { branch }).await;
}

/// Persists why the session's worktree was kept, or that nothing holds it now.
pub(crate) async fn record_worktree_kept(
    state: &SharedState,
    session_id: &str,
    reason: Option<String>,
) {
    let _ = persist_record(state, session_id, Record::WorktreeKept { reason }).await;
}

/// Persists the worktree a fork was made in. The caller holds the session-list
/// lock, for [`record_rename`](super::record_rename)'s reason.
pub(crate) async fn record_worktree_source(
    state: &SharedState,
    session_id: &str,
    source: crate::worktree::SourceWorktree,
) {
    let _ = persist_record(state, session_id, Record::WorktreeSource(source)).await;
}

/// Persists the session's live background tasks. The caller holds the
/// session-list lock, for [`record_rename`](super::record_rename)'s reason.
pub(crate) async fn record_background(
    state: &SharedState,
    session_id: &str,
    tasks: Vec<crate::air_tasks::KeptTask>,
) {
    let _ = persist_record(state, session_id, Record::Background { tasks }).await;
}

/// Persists a chunk of a sub-agent's report, before the adapter host is told it is
/// kept. The caller holds the session-list lock, for [`record_rename`](super::record_rename)'s reason.
pub(crate) async fn record_child_report(
    state: &SharedState,
    session_id: &str,
    chunk: crate::air_tasks::ReportChunk,
) {
    let _ = persist_record(state, session_id, Record::ChildReport(chunk)).await;
}
