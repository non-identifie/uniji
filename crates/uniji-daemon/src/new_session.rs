//! `session/new` from a client: a start keyed against a lost reply, under the parent it names.

use std::sync::Arc;

use serde_json::Value;
use uniji_protocol::RpcError;
use uniji_protocol::session::{NewSessionRequest, SessionOrigin};

use crate::state::SharedState;

pub(crate) async fn new_session(
    params: NewSessionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let mut uniji = params.uniji();
    let key = uniji.start_key.take();
    let parent = uniji.parent.take();
    let state = Arc::clone(state);
    // A task of its own: a start runs to completion when its client hangs up mid-bind.
    let starting = tokio::spawn(async move {
        // Inside the keyed start: a retry is answered with the first result, whatever its parent.
        let held = Arc::clone(&state);
        let making = async move {
            if let Some(parent) = &parent
                && !held.sessions.lock().await.contains_key(parent)
            {
                return Err(RpcError::invalid_params(format!(
                    "no session {parent} to start from"
                )));
            }
            crate::ipc::make_session(params, uniji, parent.map(SessionOrigin::started), held).await
        };
        match key {
            Some(key) => state.start_keys.once(key.to_string(), making).await,
            None => making.await,
        }
    });
    starting
        .await
        .map_err(|error| RpcError::internal_error(format!("starting the session: {error}")))?
}
