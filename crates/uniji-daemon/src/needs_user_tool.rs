//! An agent saying a person is what its session waits on.
//! Specified in the session-setup protocol page, § The attention tool.

use std::sync::Arc;

use serde_json::Value;
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::{
    RpcError,
    session::{DismissAttentionRequest, DismissAttentionResponse, SessionId},
};

use crate::archive_tool::session_gone;
use crate::attention::Request;
use crate::ipc::encode_result;
use crate::session_file::record_needs_user;
use crate::session_view::publish_session_changed;
use crate::state::SharedState;
use uniji_protocol::daemon::{NeedsUserRequest, NeedsUserResponse};

pub(crate) const REASON_MAX_CHARS: usize = 200;
const DETAILS_MAX_CHARS: usize = 2_000;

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

fn check_details(details: &str) -> Result<(), RpcError> {
    if details.trim().is_empty() {
        return Err(RpcError::invalid_params("details is empty; leave it out"));
    }
    if details.chars().count() > DETAILS_MAX_CHARS {
        return Err(RpcError::invalid_params(format!(
            "details is over {DETAILS_MAX_CHARS} characters"
        )));
    }
    Ok(())
}

/// A request within the protocol's limits.
pub(crate) fn checked(reason: String, details: Option<String>) -> Result<Request, RpcError> {
    check_reason(&reason)?;
    if let Some(details) = &details {
        check_details(details)?;
    }
    Ok(Request::new(reason, details))
}

pub(crate) async fn declare(
    params: NeedsUserRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let request = checked(params.reason, params.details)?;
    let session_id = state
        .extensions
        .session_tokens()
        .session(&params.token)
        .ok_or_else(session_gone)?;
    let shown = set(state, &session_id, request).await?;
    encode_result(&NeedsUserResponse { dismissed: !shown })
}

/// Answers whether the request shows: not when the person already put its reason aside.
pub(crate) async fn set(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    request: Request,
) -> Result<bool, RpcError> {
    let shown = {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(session_id).ok_or_else(session_gone)?;
        let after = entry
            .transcript
            .lock()
            .await
            .last()
            .map_or(0, |entry| entry.id);
        let shown = entry.attention.raise(request, after);
        if shown {
            record_needs_user(state, session_id, &entry.attention).await;
        }
        shown
    };
    if shown {
        publish_session_changed(state, session_id).await;
    }
    Ok(shown)
}

pub(crate) async fn clear(state: &Arc<SharedState>, session_id: &SessionId) {
    let held = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        let held = entry.attention.withdraw();
        if held {
            record_needs_user(state, session_id, &entry.attention).await;
        }
        held
    };
    if held {
        publish_session_changed(state, session_id).await;
    }
}

/// Specified in the session-setup protocol page, § Dismissing a request.
pub(crate) async fn dismiss(
    params: DismissAttentionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = &params.session_id;
    if state.subagents.holds(session_id) {
        return encode_result(&DismissAttentionResponse::default());
    }
    let dismissed = {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions
            .get_mut(session_id)
            .ok_or_else(|| RpcError::unknown_session(session_id))?;
        let open = entry.attention.clone();
        let dismissed = entry.attention.dismiss(&params.reason);
        if dismissed && !record_needs_user(state, session_id, &entry.attention).await {
            entry.attention = open;
            return Err(RpcError::internal_error("the dismissal could not be saved"));
        }
        dismissed
    };
    if dismissed {
        publish_session_changed(state, session_id).await;
    }
    encode_result(&DismissAttentionResponse::default())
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
        let Some(after) = entry.attention.called_after() else {
            return;
        };
        (after, entry.transcript.clone())
    };
    let overtaken = transcript
        .lock()
        .await
        .iter()
        .rev()
        .take_while(|entry| entry.id > after)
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
