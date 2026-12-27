//! Moving a session under another one, or to the top level.

use std::sync::Arc;

use serde_json::Value;

use uniji_protocol::{
    RpcError,
    session::{SetParentRequest, SetParentResponse},
};
use uniji_server::placement::{Placed, check_move};

use super::dispatch::encode_result;
use crate::session_home;
use crate::session_view::publish_session_changed;
use crate::state::SharedState;

pub(crate) async fn set_parent(
    params: SetParentRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    if let Some(parent) = &params.parent
        && !state.subagents.holds(parent)
    {
        session_home::home_of(state, parent).await?;
    }
    let relayed = session_home::listed(state);
    let moved = {
        let mut sessions = state.sessions.lock().await;
        check_move(&params, |id| {
            if state.is_side_chat(id) {
                return None;
            }
            if let Some(entry) = sessions.get(id) {
                return Some(Placed {
                    parent: entry.parent.clone(),
                    subagent: false,
                    archived: entry.archived_at.is_some(),
                });
            }
            if state.subagents.holds(id) {
                return Some(Placed {
                    parent: state.subagents.parent_of(id),
                    subagent: true,
                    archived: false,
                });
            }
            relayed.iter().find(|row| row.id == id).map(Placed::from)
        })?;
        let Some(entry) = sessions.get_mut(&params.session_id) else {
            return Err(RpcError::unknown_session(&params.session_id));
        };
        let moved = entry.parent != params.parent;
        if moved {
            entry.parent.clone_from(&params.parent);
            crate::session_file::record_moved(state, &params.session_id, params.parent.as_deref())
                .await;
        }
        moved
    };
    if moved {
        publish_session_changed(state, &params.session_id).await;
    }
    encode_result(&SetParentResponse::default())
}
