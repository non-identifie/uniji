//! The session list and directory listings.

use std::path::Path;
use std::sync::Arc;
use uniji_protocol::session::ListSessionsRequestExt;

use serde_json::Value;

use uniji_protocol::{
    RpcError,
    session::{ListSessionsRequest, ListSessionsResponse},
};

use super::dispatch::encode_result;
use crate::browse::Refusal;
use crate::session_view::summary_of;
use crate::state::SharedState;

pub(crate) async fn list_sessions(
    params: ListSessionsRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    uniji_server::check_list_sessions(&params)?;
    let sessions = state.sessions.lock().await;
    let mut list = Vec::with_capacity(sessions.len());
    let admits = params.admits();
    for (id, entry) in sessions.iter().filter(|(id, _)| !state.is_side_chat(id)) {
        let summary = summary_of(state, id, entry).await;
        if admits(&summary) {
            list.push(summary);
        }
    }
    for summary in crate::subagent_sessions::listed(state, &sessions).await {
        if admits(&summary) && !state.is_side_chat(&summary.id) {
            list.push(summary);
        }
    }
    uniji_server::most_recent_first(&mut list);
    // Read while `sessions` is held: creation and `publish_session_changed` raise it in the same
    // critical section, so the snapshot cannot miss a row this sequence covers.
    let seq = state.sequences.session_list();
    // Test-only seam (`crate::stall::Stalls::list`), placed with `sessions` still held to force
    // the interleaving under test.
    #[cfg(test)]
    state.stalls.list.wait().await;
    drop(sessions);
    state.lists_answered.note(list.len());
    encode_result(&ListSessionsResponse::new(list, seq))
}

/// Serve one directory listing, or the root set when no path was named.
///
/// All the judgment is in [`crate::browse`]; this is the translation of its
/// refusals into the wire's errors. Deliberately thin: any branching added here
/// on *why* a browsable-looking path was refused would reintroduce exactly the
/// disclosure the roots exist to prevent.
pub(crate) async fn list_directory(
    params: uniji_protocol::directory::ListDirectoryRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    // Named as the caller sent it, not as canonicalized — echoing a resolved
    // path would report what a symlink points at, a fact about the host.
    let requested = params
        .path
        .as_deref()
        .unwrap_or(Path::new("<the browsable roots>"));
    match state.roots.list(params.path.as_deref()).await {
        Ok(listing) => encode_result(&listing),
        Err(Refusal::Relative) => Err(uniji_server::directory::not_absolute(requested)),
        Err(Refusal::NotBrowsable) => Err(RpcError::path_not_browsable(requested.display())),
    }
}
