//! A session's title.

use std::sync::Arc;

use serde_json::Value;

use uniji_protocol::{
    RpcError,
    session::{SetSessionTitleRequest, SetSessionTitleResponse},
};

use super::dispatch::encode_result;
use crate::session_file::record_rename;
use crate::session_view::{LABEL_LIMIT, publish_session_changed};
use crate::state::{LabelOrigin, SharedState};

pub(super) fn checked_title(title: &str) -> Result<String, RpcError> {
    let label = title.trim();
    if label.is_empty() {
        return Err(RpcError::title_empty());
    }
    // Characters, not bytes: a byte cap would refuse a shorter label in another script.
    if label.chars().count() > LABEL_LIMIT {
        return Err(RpcError::title_too_long(LABEL_LIMIT));
    }
    Ok(label.to_string())
}

/// Sets a session's label.
///
/// The only way a label changes in core: nothing here derives one from what the
/// session contains. Naming a session is manual in core.
///
/// The session-list lock is held across the persist rather than only across the
/// memory write, which is [`record_entry`]'s own discipline for the same
/// reason: release it in between and two concurrent renames can reach memory in
/// one order and the file in the other, leaving a restart contradicting the
/// daemon that is running. Deadlock-free because [`record_rename`] takes no
/// transcript mutex and only appends.
///
/// [`record_entry`]: crate::session_file::record_entry
pub(super) async fn rename(
    params: SetSessionTitleRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.to_string();
    let label = checked_title(&params.title)?;
    let generated = uniji_protocol::session::is_generated_title(&params);

    {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        if generated && entry.label_origin == LabelOrigin::Renamed {
            return encode_result(&SetSessionTitleResponse::new(entry.label.clone()));
        }
        // `label_n` stays: freeing it would let `next_label` mint the label this one still shows.
        entry.label.clone_from(&label);
        if generated {
            entry.label_origin = LabelOrigin::Generated;
            crate::session_file::record_generated(state, &session_id, &label).await;
        } else {
            entry.label_origin = LabelOrigin::Renamed;
            record_rename(state, &session_id, &label).await;
        }
    }

    // Sent after the session-list lock drops, as every other emitter on this
    // daemon does: a broadcast has no reason to hold it.
    publish_session_changed(state, &session_id).await;

    encode_result(&SetSessionTitleResponse::new(label))
}
