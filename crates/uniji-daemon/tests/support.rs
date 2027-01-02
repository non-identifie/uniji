//! What the hook and archive tests share.

use crate::calls::{bound, new_session};
use std::sync::Arc;

use uniji_config::{Hook, HookEvent};
use uniji_daemon::state::SharedState;
use uniji_protocol::session::SessionId;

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
    let session_id = new_session(state).await;
    let token = bound(state, &session_id);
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

/// The prompts hooks had the daemon send `session_id`, each by its name and its recorded text.
pub(crate) async fn sent_by_hooks(
    state: &Arc<SharedState>,
    session_id: &str,
) -> Vec<(String, String)> {
    let transcript = Arc::clone(&state.sessions.lock().await[session_id].transcript);
    let entries = transcript.lock().await;
    entries
        .iter()
        .filter_map(|entry| match &entry.body {
            uniji_protocol::entry::EntryBody::UserMessage(message) => {
                let sent = uniji_protocol::entry::delivery(message).filter(|sent| sent.hook)?;
                Some((sent.name, entry.body.text().unwrap_or_default()))
            }
            _ => None,
        })
        .collect()
}
