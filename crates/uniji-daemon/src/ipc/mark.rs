//! A session's mark, such as pinned or set aside.

use std::sync::Arc;

use serde_json::Value;

use uniji_protocol::{
    RpcError,
    session::{SessionMark, SetMarkRequest, SetMarkResponse},
};

use super::dispatch::encode_result;
use crate::session_view::publish_session_changed;
use crate::state::SharedState;

pub(crate) async fn set_mark(
    params: SetMarkRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    if let SessionMark::Other(unknown) = &params.mark {
        return Err(RpcError::invalid_params(format!(
            "`{unknown}` is not a session mark"
        )));
    }
    crate::subagent_sessions::refuse(state, &params.session_id, "mark")?;
    let changed = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(&params.session_id) else {
            return Err(RpcError::unknown_session(&params.session_id));
        };
        if entry.archived_at.is_some() {
            return Err(RpcError::session_archived(
                "an archived session carries no mark; unarchive it first",
            ));
        }
        let changed = entry.mark != params.mark;
        if changed {
            entry.mark.clone_from(&params.mark);
            crate::session_file::record_mark(state, &params.session_id, &params.mark).await;
        }
        changed
    };
    if changed {
        publish_session_changed(state, &params.session_id).await;
    }
    encode_result(&SetMarkResponse::default())
}
