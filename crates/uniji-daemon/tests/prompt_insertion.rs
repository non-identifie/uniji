//! `session/prompt` is answered on insertion, with the id of the `user_message`
//! it recorded: at once for a prompt that goes straight to the agent, when the
//! turn hands it over for one queued behind a turn, and `-32800` for a queued
//! prompt discarded before it reached the agent.
//! The protocol's prompt-turn page § Sending a prompt, § Queueing

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use serde_json::Value;
use tokio::task::JoinHandle;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{CancelLog, Gate, cancellable_stub_runner, harness, said, stub_runner};
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::{
    RpcError, error_code,
    prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt, PromptResponse},
    request::ClientRequest,
    session::{
        CloseSessionRequest, NewSessionRequest, NewSessionResponse, OpenSessionRequest,
        OpenSessionResponse, SessionId,
    },
};

const SOON: Duration = Duration::from_secs(5);

type Reply = JoinHandle<Result<Value, RpcError>>;

fn gated_stub(gate: &Gate) -> Arc<SharedState> {
    harness(vec![(
        "stub".to_string(),
        stub_runner(
            "stub",
            Some(gate.clone()),
            TraceLog::new(),
            Arc::new(AtomicUsize::new(0)),
        ),
    )])
    .0
}

fn cancellable_stub(gate: &Gate) -> Arc<SharedState> {
    harness(vec![(
        "stub".to_string(),
        cancellable_stub_runner("stub", Some(gate.clone()), CancelLog::new()),
    )])
    .0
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

fn send_prompt(state: &Arc<SharedState>, session_id: &str, text: &str) -> Reply {
    let state = state.clone();
    let params = PromptRequest::text(session_id.to_string(), text.to_string());
    tokio::spawn(async move { handle_request(ClientRequest::Prompt(params), &state).await })
}

async fn accepted(reply: Reply) -> PromptResponse {
    let result = tokio::time::timeout(SOON, reply)
        .await
        .expect("the prompt is answered")
        .expect("the request task does not panic")
        .expect("the prompt is accepted");
    serde_json::from_value(result).expect("decodes as PromptResponse")
}

async fn refused(reply: Reply) -> RpcError {
    tokio::time::timeout(SOON, reply)
        .await
        .expect("the prompt is answered")
        .expect("the request task does not panic")
        .expect_err("the prompt is refused")
}

async fn transcript(state: &Arc<SharedState>, session_id: &str) -> Vec<TranscriptEntry> {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("the session is in the session list");
    serde_json::from_value::<OpenSessionResponse>(result)
        .expect("decodes")
        .transcript
}

async fn message_id_and_turn_of(
    state: &Arc<SharedState>,
    session_id: &str,
    text: &str,
) -> Option<(String, u64)> {
    transcript(state, session_id)
        .await
        .into_iter()
        .find_map(|entry| match (&entry.body, said(&entry)) {
            (EntryBody::UserMessage(message), Some((_, said))) if said == text => {
                Some((message.message_id.to_string(), entry.turn))
            }
            _ => None,
        })
}

async fn turn_control(state: &Arc<SharedState>, session_id: &str) -> TurnControl {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.turn.clone())
        .expect("the session is bound")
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

async fn run_first_turn(state: &Arc<SharedState>, session_id: &str) {
    accepted(send_prompt(state, session_id, "first")).await;
    until("the first turn to run", async || {
        turn_control(state, session_id).await.is_running()
    })
    .await;
}

#[tokio::test]
async fn a_prompt_is_answered_with_the_id_of_the_user_message_it_recorded() {
    let gate = Gate::closed();
    gate.open();
    let state = gated_stub(&gate);
    let session_id = new_session(&state).await;

    let reply = accepted(send_prompt(&state, &session_id, "hello")).await;

    let (id, _) = message_id_and_turn_of(&state, &session_id, "hello")
        .await
        .expect("the prompt is recorded before it is answered");
    assert_eq!(reply.message_id.to_string(), id);
}

#[tokio::test]
async fn a_queued_prompt_is_answered_only_when_it_is_handed_over() {
    let gate = Gate::closed();
    let state = gated_stub(&gate);
    let session_id = new_session(&state).await;
    run_first_turn(&state, &session_id).await;

    let second = send_prompt(&state, &session_id, "second");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!second.is_finished(), "a queued prompt is not answered yet");

    gate.open();
    let reply = accepted(second).await;
    let (id, turn) = message_id_and_turn_of(&state, &session_id, "second")
        .await
        .expect("the handed-over prompt is recorded");
    assert_eq!(reply.message_id.to_string(), id);
    assert_eq!(turn, 1, "recorded in the turn the agent reads it in");
}

#[tokio::test]
async fn queued_prompts_are_answered_in_order_with_their_own_ids() {
    let gate = Gate::closed();
    let state = gated_stub(&gate);
    let session_id = new_session(&state).await;
    run_first_turn(&state, &session_id).await;

    let second = send_prompt(&state, &session_id, "second");
    tokio::time::sleep(Duration::from_millis(20)).await;
    let third = send_prompt(&state, &session_id, "third");
    tokio::time::sleep(Duration::from_millis(20)).await;

    gate.open();
    let second = accepted(second).await;
    let third = accepted(third).await;
    assert_ne!(second.message_id, third.message_id);
    let (second_id, second_turn) = message_id_and_turn_of(&state, &session_id, "second")
        .await
        .expect("second is recorded");
    let (third_id, third_turn) = message_id_and_turn_of(&state, &session_id, "third")
        .await
        .expect("third is recorded");
    assert_eq!(second.message_id.to_string(), second_id);
    assert_eq!(third.message_id.to_string(), third_id);
    assert!(second_turn < third_turn, "handed over in acceptance order");
}

#[tokio::test]
async fn a_queued_prompt_is_answered_request_cancelled_when_its_session_closes() {
    let gate = Gate::closed();
    let state = cancellable_stub(&gate);
    let session_id = new_session(&state).await;
    run_first_turn(&state, &session_id).await;
    let turn = turn_control(&state, &session_id).await;

    let second = send_prompt(&state, &session_id, "second");
    tokio::time::sleep(Duration::from_millis(50)).await;
    handle_request(
        ClientRequest::Close(CloseSessionRequest::new(session_id.clone())),
        &state,
    )
    .await
    .expect("the session closes");

    assert_eq!(refused(second).await.code, error_code::REQUEST_CANCELLED);
    until("the discarded prompt to stop counting", async || {
        !turn.is_running()
    })
    .await;
    assert_eq!(
        message_id_and_turn_of(&state, &session_id, "second").await,
        None,
        "nothing is recorded for a discarded prompt"
    );
    gate.open();
}

#[tokio::test]
async fn a_cancel_leaves_a_queued_prompt_to_be_handed_over() {
    let gate = Gate::closed();
    let state = cancellable_stub(&gate);
    let session_id = new_session(&state).await;
    run_first_turn(&state, &session_id).await;

    let second = send_prompt(&state, &session_id, "second");
    tokio::time::sleep(Duration::from_millis(50)).await;
    uniji_daemon::ipc::cancel_session(CancelSessionNotification::new(session_id.clone()), &state)
        .await
        .expect("the cancel is forwarded");

    let reply = accepted(second).await;
    let (id, turn) = message_id_and_turn_of(&state, &session_id, "second")
        .await
        .expect("the queued prompt is handed over, not discarded");
    assert_eq!(reply.message_id.to_string(), id);
    assert_eq!(turn, 1, "it opens the turn after the cancelled one");
    gate.open();
}
