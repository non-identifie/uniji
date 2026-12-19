//! Stopping work an agent is doing: a turn, one tool call's task, a terminal.

use std::sync::Arc;

use serde_json::Value;

use uniji_protocol::{
    RpcError,
    prompt::{
        CancelSessionNotification, CancelTerminalRequest, CancelTerminalResponse,
        CancelToolCallRequest, CancelToolCallResponse,
    },
    session::SessionId,
};

use super::dispatch::encode_result;
use crate::session_view::publish_session_changed;
use crate::state::{SharedState, TurnControl};

/// ACP's `session/cancel`: stops the turn running on a session. Nothing is answered, so an
/// `Err` says only what the cancel found to stop, for the log.
///
/// # Errors
///
/// An unknown session, a session with no turn running, or an adapter the stop cannot reach.
pub async fn cancel_session(
    params: CancelSessionNotification,
    state: &Arc<SharedState>,
) -> Result<(), RpcError> {
    let session_id = params.session_id.to_string();
    if let Some(cancelled) = crate::subagent_sessions::cancel(state, &session_id).await {
        return cancelled;
    }
    // Read out and release: the notification is sent without the session-list
    // lock, which nothing on the turn's own path may find held.
    let turn = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        entry.turn.clone()
    };

    let Some(turn) = turn.filter(TurnControl::is_running) else {
        return Err(RpcError::no_turn_running(&session_id));
    };

    stop_turn(state, &session_id, || turn.cancel())
        .await
        .map_err(|err| RpcError::unreachable(format!("could not reach the adapter: {err}")))?;

    tracing::info!(session_id = %params.session_id, "forwarded a cancel to the agent");
    Ok(())
}

/// Sends a stop for the running turn. The asks are swept after it goes out, so the wire reads
/// in the order of events, and again when the turn ends, catching one registered later.
pub(crate) async fn stop_turn(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    send: impl FnOnce() -> Result<(), agent_client_protocol::Error>,
) -> Result<(), agent_client_protocol::Error> {
    // Before the send: the turn can end as soon as it is sent.
    crate::archive_tool::disarm(state, session_id).await;
    crate::needs_user_tool::clear(state, session_id).await;
    send()?;
    state.resolve_turn_asks(session_id);
    publish_session_changed(state, session_id).await;
    Ok(())
}

/// Stops one call's AIR task.
///
/// **Acknowledges that the adapter took it, never the stop**, as [`cancel`]
/// does: the call's final status arrives as its own update.
pub(super) async fn cancel_tool_call(
    params: CancelToolCallRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.to_string();
    let not_cancellable = || {
        RpcError::invalid_params(format!(
            "tool call {} cannot be cancelled",
            params.tool_call_id
        ))
    };
    let (turn, task_id) = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        let turn = entry.turn.clone().ok_or_else(not_cancellable)?;
        let task_id = entry
            .async_tasks
            .claim_stop(&params.tool_call_id.0)
            .ok_or_else(not_cancellable)?;
        crate::session_file::record_background(state, &session_id, entry.async_tasks.kept()).await;
        (turn, task_id)
    };
    let stopped = turn.stop_async_task(task_id.clone()).await;
    if !matches!(stopped, Ok(true))
        && let Some(entry) = state.sessions.lock().await.get_mut(&session_id)
    {
        entry.async_tasks.release_stop(&task_id);
        crate::session_file::record_background(state, &session_id, entry.async_tasks.kept()).await;
    }
    match stopped {
        Ok(true) => encode_result(&CancelToolCallResponse::new()),
        Ok(false) => Err(not_cancellable()),
        Err(err) => Err(cancel_refusal(&err)),
    }
}

/// Refused locally unless the held `terminal_update` advertises `capabilities.cancel`
/// and has no `exitStatus`, so the adapter only hears what ACP lets a client send.
pub(super) async fn cancel_terminal(
    params: CancelTerminalRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.to_string();
    let terminal_id = params.terminal_id.to_string();
    let not_cancellable =
        || RpcError::invalid_params(format!("terminal {terminal_id} cannot be cancelled"));
    let (turn, transcript) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        (entry.turn.clone(), Arc::clone(&entry.transcript))
    };
    let cancellable = transcript
        .lock()
        .await
        .iter()
        .rev()
        .find_map(|entry| match &entry.body {
            uniji_protocol::entry::EntryBody::TerminalUpdate(terminal)
                if terminal.terminal_id.to_string() == terminal_id =>
            {
                Some(
                    !terminal.exit_status.is_value()
                        && terminal
                            .capabilities
                            .value()
                            .is_some_and(|capabilities| capabilities.cancel.is_some()),
                )
            }
            _ => None,
        })
        .unwrap_or(false);
    let turn = turn.filter(|_| cancellable).ok_or_else(not_cancellable)?;
    match turn.cancel_terminal(terminal_id.clone()).await {
        Ok(()) => encode_result(&CancelTerminalResponse::new()),
        Err(err) if err.code == agent_client_protocol::ErrorCode::INVALID_PARAMS => {
            Err(not_cancellable())
        }
        Err(err) => Err(cancel_refusal(&err)),
    }
}

fn cancel_refusal(error: &agent_client_protocol::Error) -> RpcError {
    crate::agent_refusal::relayed(error)
        .unwrap_or_else(|| RpcError::unreachable(format!("could not reach the adapter: {error}")))
}
