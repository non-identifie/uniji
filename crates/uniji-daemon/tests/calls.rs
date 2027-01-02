//! The calls most tests make of a daemon, and the waits between them.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{fixture_git, said};
use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
use uniji_protocol::event::Event;
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_protocol::prompt::PromptRequest;
use uniji_protocol::prompt::PromptRequestExt as _;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ArchiveSessionRequest, CloseSessionRequest, ListSessionsRequest, ListSessionsResponse,
    NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse,
    SessionArchiveFilter, SessionId, SessionInfo,
};

/// Generous, since only a failure waits it out and the gate runs under load.
const SOON: Duration = Duration::from_secs(20);

pub(crate) async fn start(state: &Arc<SharedState>, request: NewSessionRequest) -> SessionId {
    let created = handle_request(ClientRequest::NewSession(request), state)
        .await
        .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

pub(crate) async fn new_session(state: &Arc<SharedState>) -> SessionId {
    start(state, NewSessionRequest::default()).await
}

pub(crate) async fn new_session_on(state: &Arc<SharedState>, adapter: &str) -> SessionId {
    let request = NewSessionRequest::default().with_adapter(adapter.to_string());
    start(state, request).await
}

pub(crate) async fn new_session_in(state: &Arc<SharedState>, cwd: &Path) -> SessionId {
    let request = NewSessionRequest {
        cwd: Some(cwd.to_path_buf()),
        ..NewSessionRequest::default()
    };
    start(state, request).await
}

pub(crate) async fn acp_session_id(state: &Arc<SharedState>, session_id: &str) -> String {
    state.sessions.lock().await[session_id]
        .acp_session_id
        .clone()
        .expect("bound to an ACP session")
}

/// A session token bound to `session_id`, as an agent holds one.
pub(crate) fn bound(state: &Arc<SharedState>, session_id: &str) -> String {
    let tokens = state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    tokens.bind(&token, session_id.to_string());
    token
}

pub(crate) async fn open_session(
    state: &Arc<SharedState>,
    session_id: &str,
) -> OpenSessionResponse {
    let request = OpenSessionRequest {
        session_id: session_id.to_string(),
        limit: None,
    };
    let opened = handle_request(ClientRequest::OpenSession(request), state)
        .await
        .expect("the session is in the session list");
    serde_json::from_value(opened).expect("decodes")
}

pub(crate) async fn transcript(state: &Arc<SharedState>, session_id: &str) -> Vec<TranscriptEntry> {
    open_session(state, session_id).await.transcript
}

async fn listed_as(state: &Arc<SharedState>, request: ListSessionsRequest) -> Vec<SessionInfo> {
    let listed = handle_request(ClientRequest::ListSessions(request), state)
        .await
        .expect("the list is served");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions
}

pub(crate) async fn listed(state: &Arc<SharedState>) -> Vec<SessionInfo> {
    listed_as(state, ListSessionsRequest::default()).await
}

pub(crate) async fn row(state: &Arc<SharedState>, session_id: &str) -> SessionInfo {
    find(listed(state).await, session_id)
}

/// The session's row, archived or not.
pub(crate) async fn any_row(state: &Arc<SharedState>, session_id: &str) -> SessionInfo {
    let every = ListSessionsRequest::default().archived(SessionArchiveFilter::Include);
    find(listed_as(state, every).await, session_id)
}

fn find(rows: Vec<SessionInfo>, session_id: &str) -> SessionInfo {
    rows.into_iter()
        .find(|row| row.id == session_id)
        .unwrap_or_else(|| panic!("{session_id} is listed"))
}

pub(crate) async fn prompt(state: &Arc<SharedState>, session_id: &str, text: &str) {
    let request = PromptRequest::text(session_id.to_string(), text.to_string());
    handle_request(ClientRequest::Prompt(request), state)
        .await
        .expect("the prompt is accepted");
}

pub(crate) async fn close(state: &Arc<SharedState>, session_id: &str) {
    let request = CloseSessionRequest::new(session_id.to_string());
    handle_request(ClientRequest::Close(request), state)
        .await
        .expect("closes");
}

pub(crate) async fn archive(state: &Arc<SharedState>, session_id: &str) {
    let request = ArchiveSessionRequest::new(session_id.to_string());
    handle_request(ClientRequest::Archive(request), state)
        .await
        .expect("archives");
}

pub(crate) async fn allow(state: &Arc<SharedState>, permission_id: String) {
    let request = RespondPermissionRequest {
        permission_id,
        outcome: v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new(
            "allow",
        )),
    };
    handle_request(ClientRequest::RespondPermission(request), state)
        .await
        .expect("the answer is taken");
}

pub(crate) async fn is_running(state: &Arc<SharedState>, session_id: &str) -> bool {
    state.sessions.lock().await[session_id]
        .turn
        .as_ref()
        .is_some_and(TurnControl::is_running)
}

pub(crate) async fn until(what: &str, mut ready: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(SOON, async {
        while !ready().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

pub(crate) async fn turn_running(state: &Arc<SharedState>, session_id: &str) {
    until("a turn to start", async || {
        is_running(state, session_id).await
    })
    .await;
}

/// Waits until the agent holds the turn: a prompt is answered before it does.
pub(crate) async fn turn_handed(state: &Arc<SharedState>, session_id: &str) {
    until("the agent to take the turn", async || {
        state.sessions.lock().await[session_id]
            .turn
            .as_ref()
            .is_some_and(TurnControl::is_handed)
    })
    .await;
}

pub(crate) async fn settled(state: &Arc<SharedState>, session_id: &str) {
    until("the turn to end", async || {
        !is_running(state, session_id).await
    })
    .await;
}

pub(crate) fn git(dir: &Path, args: &[&str]) -> String {
    let output = fixture_git(dir).args(args).output().expect("git runs");
    assert!(output.status.success(), "git {args:?}: {output:?}");
    String::from_utf8(output.stdout)
        .expect("utf-8")
        .trim()
        .to_owned()
}

/// The stop reason the session's turn ends with.
pub(crate) async fn turn_ends(events: &mut Receiver<SequencedEvent>, session_id: &str) -> String {
    tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::StateUpdate(params),
                ..
            }) = events.recv().await
                && params.session_id == session_id
                && let Some(stop_reason) = params.stop_reason
            {
                return stop_reason;
            }
        }
    })
    .await
    .expect("the turn ends")
}

pub(crate) async fn user_messages(state: &Arc<SharedState>, session_id: &str) -> Vec<String> {
    transcript(state, session_id)
        .await
        .iter()
        .filter_map(|entry| match said(entry) {
            Some(("user_message", text)) => Some(text),
            _ => None,
        })
        .collect()
}

/// Prompts each text once the turn before it has ended, and answers every user message's id.
pub(crate) async fn prompted(
    state: &Arc<SharedState>,
    session_id: &str,
    texts: &[&str],
) -> Vec<String> {
    for text in texts {
        prompt(state, session_id, text).await;
        settled(state, session_id).await;
    }
    transcript(state, session_id)
        .await
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
            _ => None,
        })
        .collect()
}
