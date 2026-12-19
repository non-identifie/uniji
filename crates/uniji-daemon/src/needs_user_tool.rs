//! An agent saying a person is what its session waits on.
//! Specified in the session-setup protocol page, § The attention tool.

use std::sync::Arc;

use serde_json::Value;
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::{RpcError, session::SessionId};

use crate::archive_tool::session_gone;
use crate::ipc::encode_result;
use crate::session_file::record_needs_user;
use crate::session_view::publish_session_changed;
use crate::state::SharedState;
use uniji_protocol::daemon::{NeedsUserRequest, NeedsUserResponse};

pub(crate) const REASON_MAX_CHARS: usize = 200;

fn check_reason(reason: &str) -> Result<(), RpcError> {
    if reason.trim().is_empty() {
        return Err(RpcError::invalid_params("reason is empty"));
    }
    if reason.contains(['\n', '\r']) {
        return Err(RpcError::invalid_params("reason must be one line"));
    }
    if reason.chars().count() > REASON_MAX_CHARS {
        return Err(RpcError::invalid_params(format!(
            "reason is over {REASON_MAX_CHARS} characters"
        )));
    }
    Ok(())
}

pub(crate) async fn declare(
    params: NeedsUserRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    check_reason(&params.reason)?;
    let session_id = state
        .extensions
        .session_tokens()
        .session(&params.token)
        .ok_or_else(session_gone)?;
    set(state, &session_id, params.reason).await?;
    encode_result(&NeedsUserResponse {})
}

pub(crate) async fn set(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    reason: String,
) -> Result<(), RpcError> {
    {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(session_id).ok_or_else(session_gone)?;
        entry.needs_user = Some(reason.clone());
        entry.needs_user_after = entry.transcript.lock().await.last().map(|entry| entry.id);
        record_needs_user(state, session_id, Some(reason)).await;
    }
    publish_session_changed(state, session_id).await;
    Ok(())
}

pub(crate) async fn clear(state: &Arc<SharedState>, session_id: &SessionId) {
    let held = {
        let mut sessions = state.sessions.lock().await;
        let held = sessions.get_mut(session_id).is_some_and(|entry| {
            entry.needs_user_after = None;
            entry.needs_user.take().is_some()
        });
        if held {
            record_needs_user(state, session_id, None).await;
        }
        held
    };
    if held {
        publish_session_changed(state, session_id).await;
    }
}

/// Clears the flag when the agent started other work after raising it in the turn
/// that just ended: it was not the turn's last word.
/// Specified in the agent-session protocol page, § `_sh.uniji/self/needs_user`.
pub(crate) async fn settle_turn(state: &Arc<SharedState>, session_id: &SessionId) {
    let (after, transcript) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return;
        };
        if entry.needs_user.is_none() {
            return;
        }
        (entry.needs_user_after, entry.transcript.clone())
    };
    let overtaken = transcript
        .lock()
        .await
        .iter()
        .rev()
        .take_while(|entry| after.is_none_or(|after| entry.id > after))
        .any(starts_other_work);
    if overtaken {
        clear(state, session_id).await;
    }
}

// The call's own announcement travels over ACP, the call over MCP, so it can
// land after the mark; a name read on both agents' spellings keeps it from counting.
fn starts_other_work(entry: &TranscriptEntry) -> bool {
    let EntryBody::ToolCallUpdate(call) = &entry.body else {
        return false;
    };
    let named = [&call.name, &call.title];
    !named.iter().any(|name| {
        name.value()
            .is_some_and(|name| name.ends_with("request_attention"))
    })
}
