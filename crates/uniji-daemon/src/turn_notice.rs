//! What a bind leaves for the session's next turn to say, each recorded once after its prompt.

use std::sync::Arc;

use uniji_protocol::entry;

use crate::session_file::{Transcript, record_entry};
use crate::state::SharedState;

/// Records, in this order, that the agent could not resume its own session, that the
/// worktree's deleted branch was recut, and that the rebuilt worktree lacks its archived
/// changes: whichever the bind left pending.
pub(crate) async fn record_pending(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
) {
    let (context_lost, recut, unrestored) = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        (
            entry.pending_context_lost.take(),
            entry.pending_worktree_recut.take(),
            entry.pending_worktree_unrestored.take(),
        )
    };
    if let Some(refusal) = context_lost {
        let message = format!(
            "The agent could not resume its own session ({refusal}); it starts this turn without the earlier conversation."
        );
        record(state, session_id, transcript, entry::CONTEXT_LOST, message).await;
    }
    if let Some(branch) = recut {
        let message = format!(
            "This session's worktree and its branch `{branch}` had been deleted; `{branch}` was recut from the main checkout's HEAD, so commits made on the old branch are not in it."
        );
        record(
            state,
            session_id,
            transcript,
            entry::WORKTREE_RECUT,
            message,
        )
        .await;
    }
    if let Some(crate::worktree::Unapplied { why, kept_on }) = unrestored {
        let message = format!(
            "This session's worktree was rebuilt without the changes it was archived with ({why}); they are kept on `{kept_on}`."
        );
        record(
            state,
            session_id,
            transcript,
            entry::WORKTREE_UNRESTORED,
            message,
        )
        .await;
    }
}

async fn record(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
    code: &str,
    message: String,
) {
    record_entry(state, session_id, transcript, move |_| {
        entry::EntryBody::Error(entry::ErrorBody {
            message,
            code: Some(code.to_string()),
            failure: None,
        })
    })
    .await;
}
