//! Rewinding and forking a session, served by a fixture when one is armed.

use std::sync::Arc;

use serde_json::Value;

use uniji_protocol::{
    RpcError,
    session::{ForkCapability, ForkSessionRequest, RewindRequest},
};

use crate::session_view::summary_of;
use crate::state::SharedState;

/// What a fork of `session_id` is granted, as its row declares.
pub(crate) async fn fork_capability(
    session_id: &str,
    state: &Arc<SharedState>,
) -> Result<Option<ForkCapability>, RpcError> {
    let session_id = session_id.to_owned();
    let sessions = state.sessions.lock().await;
    let entry = sessions
        .get(&session_id)
        .ok_or_else(|| RpcError::unknown_session(&session_id))?;
    Ok(summary_of(state, &session_id, entry)
        .await
        .uniji
        .capabilities
        .fork)
}

pub(super) async fn rewind(
    params: RewindRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    if let Some(armed) = state.fixtures.rewind() {
        return armed.serve(params, state).await;
    }
    Box::pin(crate::rewind::serve(params, state)).await
}

pub(super) async fn fork(
    params: ForkSessionRequest,
    title: Option<String>,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    if let Some(armed) = state.fixtures.fork() {
        return Box::pin(armed.serve(params, title, state)).await;
    }
    Box::pin(crate::fork::serve(params, title, state)).await
}
