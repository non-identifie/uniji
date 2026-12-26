//! What the hook and archive tests share.

use std::sync::Arc;

use uniji_config::{Hook, HookEvent};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::SharedState;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse, SessionId};

pub(crate) fn command_hook(event: HookEvent, script: &str) -> Hook {
    Hook {
        event,
        tool: None,
        source: None,
        command: Some(format!("sh -c {}", shell_words::quote(script))),
        followup: None,
        skill: None,
        side_chat: None,
        mcp_tool: None,
        timeout: None,
        on_failure: None,
    }
}

/// A new session, and a token bound to it.
pub(crate) async fn started(state: &Arc<SharedState>) -> (SessionId, String) {
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("starts");
    let session_id = serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string();
    let tokens = state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    tokens.bind(&token, session_id.clone());
    (session_id, token)
}

pub(crate) async fn archived(state: &Arc<SharedState>, session_id: &str) -> bool {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .is_some_and(|entry| entry.archived_at.is_some())
}
