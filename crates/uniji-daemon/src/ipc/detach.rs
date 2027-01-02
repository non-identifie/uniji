//! Ending a side chat's tie to its parent.

use std::sync::Arc;

use serde_json::Value;

use uniji_protocol::{
    RpcError,
    session::{DetachRequest, DetachResponse},
};
use uniji_server::placement::check_detach;

use super::dispatch::encode_result;
use super::set_parent::own_place;
use crate::session_view::publish_session_changed;
use crate::state::SharedState;

pub(crate) async fn detach(
    params: DetachRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id;
    {
        let mut sessions = state.sessions.lock().await;
        let place = own_place(state, &sessions, &session_id);
        check_detach(&session_id, place.as_ref())?;
        let Some(entry) = sessions.get_mut(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        entry.detached = true;
        crate::session_file::record_detached(state, &session_id).await;
        crate::archive_tool::stop_following(state, &session_id, entry).await;
    }
    publish_session_changed(state, &session_id).await;
    encode_result(&DetachResponse { session_id })
}
