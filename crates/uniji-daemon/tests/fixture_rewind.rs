//! The fixture daemon's rewind: the shipped daemon refuses `_sh.uniji/session/rewind`,
//! but the client tests need one that serves it, so the `testing` feature arms
//! one on the state. Driven in-process against the plain stub agent.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{FixtureRewind, said, stub_runner};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::{
    error_code,
    event::Event,
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewSessionResponse,
        OpenSessionRequest, OpenSessionResponse, RewindMode, RewindRequest, SessionId,
    },
};

const SOON: Duration = Duration::from_secs(5);

fn daemon() -> (Arc<SharedState>, Receiver<SequencedEvent>) {
    uniji_daemon::testing::harness(vec![(
        "stub".to_string(),
        stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
    )])
}

async fn new_session(state: &Arc<SharedState>) -> SessionId {
    let result = handle_request(
        ClientRequest::NewSession(
            NewSessionRequest {
                cwd: None,
                config_options: Vec::new(),
                ..NewSessionRequest::default()
            }
            .with_adapter("stub".to_string()),
        ),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn opened(state: &Arc<SharedState>, session_id: &str) -> OpenSessionResponse {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("the session is in the session list");
    serde_json::from_value(result).expect("decodes")
}

async fn is_running(state: &Arc<SharedState>, session_id: &str) -> bool {
    let sessions = state.sessions.lock().await;
    sessions
        .get(session_id)
        .and_then(|entry| entry.turn.as_ref())
        .is_some_and(TurnControl::is_running)
}

async fn prompt_message_ids_after_two_turns(
    state: &Arc<SharedState>,
    session_id: &str,
) -> Vec<String> {
    for text in ["one", "two"] {
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                session_id.to_string(),
                text.to_string(),
            )),
            state,
        )
        .await
        .expect("the prompt is accepted");
        tokio::time::timeout(SOON, async {
            while is_running(state, session_id).await {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the turn ends");
    }
    opened(state, session_id)
        .await
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(m) => Some(m.message_id.to_string()),
            _ => None,
        })
        .collect()
}

async fn prompts(state: &Arc<SharedState>, session_id: &str) -> Vec<String> {
    opened(state, session_id)
        .await
        .transcript
        .iter()
        .filter_map(|entry| match said(entry) {
            Some(("user_message", text)) => Some(text),
            _ => None,
        })
        .collect()
}

async fn rewind(
    state: &Arc<SharedState>,
    session_id: &str,
    message_id: &str,
) -> Result<serde_json::Value, uniji_protocol::RpcError> {
    handle_request(
        ClientRequest::Rewind(RewindRequest {
            session_id: session_id.to_string(),
            message_id: message_id.to_string(),
            mode: RewindMode::Both,
        }),
        state,
    )
    .await
}

fn replaced(events: &mut Receiver<SequencedEvent>, session_id: &str) -> bool {
    while let Ok(event) = events.try_recv() {
        if matches!(&event.event, Event::TranscriptReplaced(params) if params.session_id == session_id)
        {
            return true;
        }
    }
    false
}

#[tokio::test]
async fn a_fixture_rewind_cuts_before_the_prompt_and_pushes_first() {
    let (state, mut events) = daemon();
    state.fixture_rewind.serve();
    let session_id = new_session(&state).await;
    let ids = prompt_message_ids_after_two_turns(&state, &session_id).await;
    while events.try_recv().is_ok() {}

    rewind(&state, &session_id, &ids[1])
        .await
        .expect("the fixture serves the rewind");

    assert!(
        replaced(&mut events, &session_id),
        "the push is published before the reply"
    );
    assert_eq!(prompts(&state, &session_id).await, ["one"]);
}

#[tokio::test]
async fn a_refused_fixture_rewind_changes_nothing() {
    let (state, mut events) = daemon();
    state.fixture_rewind.serve();
    state.fixture_rewind.next_once(FixtureRewind::Refuse);
    let session_id = new_session(&state).await;
    let ids = prompt_message_ids_after_two_turns(&state, &session_id).await;
    while events.try_recv().is_ok() {}

    let error = rewind(&state, &session_id, &ids[1])
        .await
        .expect_err("the fixture refuses this one");

    assert_eq!(error.code, error_code::REWIND_UNSUPPORTED);
    assert!(!replaced(&mut events, &session_id));
    assert_eq!(prompts(&state, &session_id).await, ["one", "two"]);
    rewind(&state, &session_id, &ids[1])
        .await
        .expect("a refusal is one-shot");
}

#[tokio::test]
async fn an_unanswered_fixture_rewind_pushes_and_errors() {
    let (state, mut events) = daemon();
    state.fixture_rewind.serve();
    state.fixture_rewind.next_once(FixtureRewind::Unanswered);
    let session_id = new_session(&state).await;
    let ids = prompt_message_ids_after_two_turns(&state, &session_id).await;
    while events.try_recv().is_ok() {}

    rewind(&state, &session_id, &ids[1])
        .await
        .expect_err("the backend never answered");

    assert!(replaced(&mut events, &session_id));
    assert_eq!(prompts(&state, &session_id).await, ["one"]);
}

#[tokio::test]
async fn a_fixture_rewind_to_an_unknown_prompt_is_refused() {
    let (state, mut events) = daemon();
    state.fixture_rewind.serve();
    let session_id = new_session(&state).await;
    prompt_message_ids_after_two_turns(&state, &session_id).await;
    while events.try_recv().is_ok() {}

    rewind(&state, &session_id, "nowhere")
        .await
        .expect_err("no such prompt");

    assert!(!replaced(&mut events, &session_id));
    assert_eq!(prompts(&state, &session_id).await, ["one", "two"]);
}

#[tokio::test]
async fn a_fixture_session_advertises_every_rewind_mode() {
    let (state, _events) = daemon();
    let session_id = new_session(&state).await;
    let modes = async || {
        let list = handle_request(
            ClientRequest::ListSessions(ListSessionsRequest::default()),
            &state,
        )
        .await
        .expect("lists");
        serde_json::from_value::<ListSessionsResponse>(list)
            .expect("decodes")
            .sessions
            .into_iter()
            .find(|session| session.id == session_id)
            .and_then(|session| session.uniji.capabilities.rewind)
            .map(|rewind| rewind.modes)
    };

    assert_eq!(modes().await, None, "unarmed, the daemon serves none");
    state.fixture_rewind.serve();
    assert_eq!(
        modes().await,
        Some(vec![
            RewindMode::Conversation,
            RewindMode::Files,
            RewindMode::Both
        ])
    );
}

#[tokio::test]
async fn an_unarmed_daemon_still_refuses_rewind() {
    let (state, _events) = daemon();
    let session_id = new_session(&state).await;
    let ids = prompt_message_ids_after_two_turns(&state, &session_id).await;

    let error = rewind(&state, &session_id, &ids[1])
        .await
        .expect_err("the shipped daemon serves no rewind");

    assert_eq!(error.code, error_code::REWIND_UNSUPPORTED);
}
