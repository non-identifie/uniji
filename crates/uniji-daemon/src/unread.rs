//! The earliest turn end no client has read: stamped when a turn ends, cleared
//! when a client marks the session read.

use std::sync::Arc;

use serde_json::Value;
use uniji_protocol::{
    RpcError,
    session::{MarkReadRequest, MarkReadResponse, SessionId},
};

use crate::ipc::encode_result;
use crate::session_file::{now_ms, record_unread};
use crate::session_view::publish_session_changed;
use crate::state::{SessionEntry, SharedState};

/// For a caller already holding the session list that cannot await under it; the stamp is
/// persisted with [`persist_stamp`] once the lock is released.
pub(crate) fn stamp(entry: &mut SessionEntry) -> Option<u64> {
    if entry.unread_since.is_some() || entry.archived_at.is_some() {
        return None;
    }
    let since = now_ms();
    entry.unread_since = Some(since);
    Some(since)
}

/// Skipped when a `mark_read` or a close took the stamp first, so its record stays the last.
pub(crate) async fn persist_stamp(state: &SharedState, session_id: &SessionId, since: u64) {
    let sessions = state.sessions.lock().await;
    if sessions
        .get(session_id)
        .is_some_and(|entry| entry.unread_since == Some(since))
    {
        record_unread(state, session_id, Some(since)).await;
    }
}

/// Clears the unread stamp, recording and publishing the change only when
/// there was one to clear; an unknown session is refused.
pub(crate) async fn mark_read(
    params: MarkReadRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let cleared = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(&params.session_id) else {
            return Err(RpcError::unknown_session(&params.session_id));
        };
        let cleared = entry.unread_since.take().is_some();
        if cleared {
            record_unread(state, &params.session_id, None).await;
        }
        cleared
    };
    if cleared {
        publish_session_changed(state, &params.session_id).await;
    }
    encode_result(&MarkReadResponse::default())
}
