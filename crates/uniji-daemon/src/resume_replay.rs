//! What a `session/resume` sends of a session before it answers.

use std::sync::Arc;

use uniji_protocol::RpcError;

use crate::session_view::summary_of;
use crate::state::SharedState;

/// What the resume sends, and what of the live stream it reflects: a state-only
/// replay reflects no transcript. `RESOURCE_NOT_FOUND` for a session gone by the time it is read.
/// `session_id`'s transcript from the start and its row. The row is read first, so the state
/// may reflect fewer events than the transcript, read under its lock.
pub(crate) async fn history(
    session_id: &str,
    state: &Arc<SharedState>,
) -> Result<uniji_server::backend::Replayed, RpcError> {
    let session_id = &session_id.to_owned();
    let state_through = state.numbered.last();
    let checkpoints = crate::cursors::checkpoints(state, session_id).await;
    let summary = {
        let sessions = state.sessions.lock().await;
        let entry = sessions
            .get(session_id)
            .ok_or_else(|| RpcError::unknown_session(session_id))?;
        summary_of(state, session_id, entry).await
    };
    #[cfg(test)]
    state.stalls.replay.wait(session_id).await;
    let sessions = state.sessions.lock().await;
    let entry = sessions
        .get(session_id)
        .ok_or_else(|| RpcError::unknown_session(session_id))?;
    let entries = entry.transcript.lock().await;
    let transcript_through = state.numbered.last();
    let cursors = crate::cursors::before_prompts(entry, &entries, &checkpoints, &entries);
    Ok(uniji_server::backend::Replayed {
        events: uniji_server::replay::history(session_id, &entries, cursors, Some(&summary)),
        state_through,
        transcript_through,
    })
}

/// `session_id`'s row as it is now, and the number of the last event it reflects.
pub(crate) async fn current_state(
    session_id: &str,
    state: &Arc<SharedState>,
) -> Result<uniji_server::backend::History, RpcError> {
    let session_id = &session_id.to_owned();
    let through = state.numbered.last();
    let summary = {
        let sessions = state.sessions.lock().await;
        let entry = sessions
            .get(session_id)
            .ok_or_else(|| RpcError::unknown_session(session_id))?;
        summary_of(state, session_id, entry).await
    };
    #[cfg(test)]
    state.stalls.replay.wait(session_id).await;
    Ok((uniji_server::replay::current(session_id, &summary), through))
}
