//! A prompt sent while a turn is running waits behind it, and the transcript
//! has to show it where the agent reads it: in the next turn, not the one it
//! waited on. Driven against an in-process ACP agent whose turn is held open
//! by a gate, so "queued behind a running turn" is staged rather than raced.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{Gate, said, stub_runner};
use uniji_protocol::{
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse, SessionId,
    },
};

const SOON: Duration = Duration::from_secs(5);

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

async fn prompt(state: &Arc<SharedState>, session_id: &str, text: &str) {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            text.to_string(),
        )),
        state,
    )
    .await
    .expect("the prompt is accepted");
}

async fn open_session(state: &Arc<SharedState>, session_id: &str) -> OpenSessionResponse {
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

/// Each user message with the turn it was stamped into.
async fn prompts(state: &Arc<SharedState>, session_id: &str) -> Vec<(u64, String)> {
    open_session(state, session_id)
        .await
        .transcript
        .into_iter()
        .filter_map(|entry| match said(&entry) {
            Some(("user_message", text)) => Some((entry.turn, text)),
            _ => None,
        })
        .collect()
}

async fn is_running(state: &Arc<SharedState>, session_id: &str) -> bool {
    let sessions = state.sessions.lock().await;
    sessions
        .get(session_id)
        .expect("the session is in the session list")
        .turn
        .as_ref()
        .is_some_and(TurnControl::is_running)
}

async fn until(what: &str, mut ready: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(SOON, async {
        while !ready().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

#[tokio::test]
async fn a_prompt_queued_behind_a_turn_is_recorded_in_the_turn_that_reads_it() {
    let gate = Gate::closed();
    let (state, _events) = uniji_daemon::testing::harness(vec![(
        "stub".to_string(),
        stub_runner(
            "stub",
            Some(gate.clone()),
            TraceLog::new(),
            Arc::new(AtomicUsize::new(0)),
        ),
    )]);
    let session_id = new_session(&state).await;

    prompt(&state, &session_id, "first").await;
    until("the first turn to be handed its prompt", async || {
        !prompts(&state, &session_id).await.is_empty()
    })
    .await;

    let second = {
        let state = state.clone();
        let session_id = session_id.clone();
        tokio::spawn(async move { prompt(&state, &session_id, "second").await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        prompts(&state, &session_id).await,
        [(0, "first".to_string())],
        "a queued prompt the agent has not been handed is not in the transcript yet"
    );

    gate.open();
    tokio::time::timeout(SOON, second)
        .await
        .expect("the queued prompt is answered once handed over")
        .expect("the request task does not panic");
    until("both turns to finish", async || {
        prompts(&state, &session_id).await.len() == 2 && !is_running(&state, &session_id).await
    })
    .await;
    assert_eq!(
        prompts(&state, &session_id).await,
        [(0, "first".to_string()), (1, "second".to_string())],
        "the queued prompt opens the turn the agent read it in"
    );
}
