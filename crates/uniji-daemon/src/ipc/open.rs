//! Reading a session's transcript: its newest page on open, earlier ones on request.

use std::sync::Arc;

use serde_json::Value;

use uniji_protocol::{
    RpcError,
    session::{OpenSessionRequest, OpenSessionResponse, PageRequest, PageResponse},
};

use super::dispatch::encode_result;
use crate::session_view::status_of;
use crate::state::SharedState;
use uniji_server::snapshot::SnapshotHold;

pub(crate) async fn open_session(
    params: OpenSessionRequest,
    state: &Arc<SharedState>,
    hold: &SnapshotHold,
) -> Result<Value, RpcError> {
    uniji_server::page::refuse_empty(params.limit)?;
    let checkpoints = crate::cursors::checkpoints(state, &params.session_id).await;
    let sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get(&params.session_id) else {
        return encode_result(
            &crate::subagent_sessions::open(params, state, hold, sessions).await?,
        );
    };
    // Bound, not a temporary: the sequence below must be read while the guard is held.
    let transcript = entry.transcript.lock().await;
    hold.begin();
    let page = uniji_server::page::newest(&transcript, params.limit);
    let cursors = crate::cursors::before_prompts(entry, &transcript, &checkpoints, &page.entries);
    // Read with the transcript: opening a session is the only way a client that dropped
    // mid-turn, or never prompted it, learns a turn is running.
    let status = status_of(state, &params.session_id, entry);
    // Read under the same lock: a client has no other way to learn the current model or mode.
    let config_options = entry.config.presented();
    let available_commands = entry.available_commands.clone();
    let prompt_suggestions = entry.prompt_suggestions.shown().to_vec();
    // A client not connected when the request was broadcast finds it here.
    let pending_permissions = state.permissions.pending_for(&params.session_id);
    let pending_elicitations = state.elicitations.pending_for(&params.session_id);
    // Read under the transcript lock, which every persist that raises it holds
    // (`session_file::record_entry`), so the number covers exactly this snapshot.
    let seq = state
        .sequences
        .session(&params.session_id)
        .await
        .current()
        .await;
    drop(transcript);
    drop(sessions);
    #[cfg(test)]
    state.stalls.snapshot.wait(&params.session_id).await;
    encode_result(&OpenSessionResponse {
        cursors,
        session_id: params.session_id,
        transcript: page.entries,
        pending_permissions,
        pending_elicitations,
        state: status,
        seq,
        config_options,
        available_commands,
        prompt_suggestions,
        earlier: page.earlier,
    })
}

/// Answers `_sh.uniji/session/page` with one page of a session's transcript.
pub(crate) async fn page_session(
    params: PageRequest,
    state: &Arc<SharedState>,
    hold: &SnapshotHold,
) -> Result<Value, RpcError> {
    uniji_server::page::refuse_empty(Some(params.limit))?;
    let checkpoints = crate::cursors::checkpoints(state, &params.session_id).await;
    let sessions = state.sessions.lock().await;
    let transcript = match sessions.get(&params.session_id) {
        Some(entry) => entry.transcript.clone(),
        None => state
            .subagents
            .get(&params.session_id)
            .map(|child| child.transcript().clone())
            .ok_or_else(|| RpcError::unknown_session(&params.session_id))?,
    };
    let transcript = transcript.lock().await;
    hold.begin();
    let page = uniji_server::page::before(&transcript, params.before, params.limit);
    let cursors = sessions
        .get(&params.session_id)
        .map(|entry| {
            crate::cursors::before_prompts(entry, &transcript, &checkpoints, &page.entries)
        })
        .unwrap_or_default();
    // Under the transcript lock, for the reason `open_session` reads its own there.
    let seq = state
        .sequences
        .session(&params.session_id)
        .await
        .current()
        .await;
    drop(transcript);
    drop(sessions);
    #[cfg(test)]
    state.stalls.snapshot.wait(&params.session_id).await;
    encode_result(&PageResponse {
        cursors,
        session_id: params.session_id,
        transcript: page.entries,
        earlier: page.earlier,
        seq,
    })
}
