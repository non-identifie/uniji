//! The message budget: how many prompts may pass between sessions since a person last wrote.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use uniji_daemon::ipc::handle_request;
use uniji_daemon::message_hops::MESSAGE_HOPS_MAX;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{
    Gate, PromptLog, SteerAnswer, SteerLog, steering_stub_runner, stub_runner,
};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::error_code;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt, name_sender};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse,
};

const SOON: Duration = Duration::from_secs(5);

fn daemon(gate: &Gate) -> Arc<SharedState> {
    daemon_steering(gate, SteerLog::answering(SteerAnswer::Injected))
}

fn daemon_steering(gate: &Gate, steers: SteerLog) -> Arc<SharedState> {
    let (state, _events) = uniji_daemon::testing::harness(vec![
        (
            "steering".to_string(),
            steering_stub_runner("acp", Some(gate.clone()), steers, PromptLog::new()),
        ),
        (
            "plain".to_string(),
            stub_runner(
                "plain",
                None,
                TraceLog::new(),
                Arc::new(AtomicUsize::new(0)),
            ),
        ),
    ]);
    state
}

async fn new_session_on(state: &Arc<SharedState>, adapter: &str) -> String {
    let result = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default().with_adapter(adapter.to_string())),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn prompts(state: &Arc<SharedState>, session_id: &str) -> usize {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("opens");
    serde_json::from_value::<OpenSessionResponse>(result)
        .expect("decodes")
        .transcript
        .into_iter()
        .filter(|entry| entry.body.is_prompt())
        .count()
}

async fn person(state: &Arc<SharedState>, to: &str) {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(to.to_string(), "go".to_string())),
        state,
    )
    .await
    .expect("a person's prompt is accepted");
}

async fn message(
    state: &Arc<SharedState>,
    from: &str,
    to: &str,
    steering: bool,
) -> Result<serde_json::Value, RpcError> {
    let mut prompt = PromptRequest::text(to.to_string(), "hello".to_string());
    if steering {
        prompt = prompt.steering();
    }
    name_sender(&mut prompt.meta, from.to_string());
    handle_request(ClientRequest::Prompt(prompt), state).await
}

async fn wait_for_turn(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        loop {
            let running = state.sessions.lock().await[session_id]
                .turn
                .as_ref()
                .is_some_and(TurnControl::is_running);
            if running {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a turn starts");
}

fn assert_over_budget(refused: &RpcError) {
    assert_eq!(refused.code, error_code::INVALID_REQUEST, "{refused:?}");
    assert!(
        refused.message.contains("since a person last wrote"),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_conversation_between_two_sessions_stops_at_the_budget() {
    let state = daemon(&Gate::closed());
    let a = new_session_on(&state, "plain").await;
    let b = new_session_on(&state, "plain").await;
    person(&state, &a).await;

    for hop in 0..MESSAGE_HOPS_MAX {
        let (from, to) = if hop % 2 == 0 { (&a, &b) } else { (&b, &a) };
        message(&state, from, to, false)
            .await
            .unwrap_or_else(|error| panic!("message {} is accepted: {error:?}", hop + 1));
    }
    let before = prompts(&state, &b).await;

    let refused = message(&state, &a, &b, false)
        .await
        .expect_err("one message past the budget is refused");

    assert_over_budget(&refused);
    assert_eq!(prompts(&state, &b).await, before);
}

#[tokio::test]
async fn a_persons_prompt_resets_the_budget() {
    let state = daemon(&Gate::closed());
    let a = new_session_on(&state, "plain").await;
    let b = new_session_on(&state, "plain").await;
    for hop in 0..MESSAGE_HOPS_MAX {
        let (from, to) = if hop % 2 == 0 { (&a, &b) } else { (&b, &a) };
        message(&state, from, to, false).await.expect("accepted");
    }
    message(&state, &a, &b, false)
        .await
        .expect_err("past the budget");

    person(&state, &a).await;

    message(&state, &a, &b, false)
        .await
        .expect("a person writing opens the budget again");
}

#[tokio::test]
async fn a_persons_steer_resets_the_budget() {
    let state = daemon(&Gate::closed());
    let held = new_session_on(&state, "steering").await;
    let other = new_session_on(&state, "plain").await;
    person(&state, &held).await;
    wait_for_turn(&state, &held).await;
    for hop in 0..MESSAGE_HOPS_MAX {
        if hop % 2 == 0 {
            message(&state, &held, &other, false)
                .await
                .expect("accepted");
        } else {
            message(&state, &other, &held, true)
                .await
                .expect("a steer naming its sender is taken");
        }
    }
    assert_over_budget(
        &message(&state, &held, &other, false)
            .await
            .expect_err("past the budget"),
    );

    handle_request(
        ClientRequest::Prompt(PromptRequest::text(held.clone(), "stop that").steering()),
        &state,
    )
    .await
    .expect("a person's steer is taken");

    message(&state, &held, &other, false)
        .await
        .expect("a person's steer opens the budget again");
}

#[tokio::test]
async fn a_steer_counts_before_its_answer_comes_back() {
    let steers = SteerLog::answering(SteerAnswer::Injected).held_by(Gate::closed());
    let state = daemon_steering(&Gate::closed(), steers.clone());
    let held = new_session_on(&state, "steering").await;
    let other = new_session_on(&state, "plain").await;
    let third = new_session_on(&state, "plain").await;
    person(&state, &held).await;
    wait_for_turn(&state, &held).await;
    message(&state, &held, &other, false)
        .await
        .expect("accepted");
    for hop in 0..MESSAGE_HOPS_MAX - 2 {
        let (from, to) = if hop % 2 == 0 {
            (&other, &third)
        } else {
            (&third, &other)
        };
        message(&state, from, to, false).await.expect("accepted");
    }
    let steering = tokio::spawn({
        let (state, other, held) = (Arc::clone(&state), other.clone(), held.clone());
        async move { message(&state, &other, &held, true).await }
    });
    tokio::time::timeout(SOON, async {
        while steers.received().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the steer reaches the agent");

    assert_over_budget(
        &message(&state, &held, &other, false)
            .await
            .expect_err("the steer still waiting on its answer counts"),
    );
    steering.abort();
}
