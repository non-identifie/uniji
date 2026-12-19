//! A typed failure from an agent that was told the client reads one: kept on
//! the `_sh.uniji/error` that records it, however the agent delivered it, and never
//! without the agent's own words.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{FailureDelivery, harness, session_failure_stub_runner};
use uniji_protocol::entry::{EntryBody, ErrorBody, SESSION_FAILURE};
use uniji_protocol::{
    event::Event,
    prompt::{PromptRequest, PromptRequestExt, STOP_ERROR},
    request::ClientRequest,
    session::{NewSessionRequest, NewSessionResponse},
};

const SOON: Duration = Duration::from_secs(5);

struct Turn {
    errors: Vec<ErrorBody>,
    order: Vec<&'static str>,
    stop_reason: Option<String>,
}

async fn turn_of(delivery: FailureDelivery) -> Turn {
    let (state, mut events) = harness(vec![(
        "stub".to_string(),
        session_failure_stub_runner(delivery),
    )]);
    let session_id = new_session(&state).await;
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(session_id, "go".to_string())),
        &state,
    )
    .await
    .expect("the prompt is accepted");
    until_turn_end(&mut events).await
}

async fn new_session(state: &Arc<SharedState>) -> String {
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn until_turn_end(events: &mut broadcast::Receiver<SequencedEvent>) -> Turn {
    let mut errors = Vec::new();
    let mut order = Vec::new();
    let stop_reason = tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the stream stays open").event;
            match event {
                Event::TranscriptEntry(params) => match params.entry.body {
                    EntryBody::Error(error) => {
                        order.push("error");
                        errors.push(error);
                    }
                    EntryBody::AgentMessage(_) => order.push("agent"),
                    _ => {}
                },
                Event::StateUpdate(params) if params.stop_reason.is_some() => {
                    return params.stop_reason;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("the turn ends");
    Turn {
        errors,
        order,
        stop_reason,
    }
}

fn assert_rate_limited(errors: &[ErrorBody]) {
    let [error] = errors else {
        panic!("one error is recorded, got {errors:?}");
    };
    assert_eq!(error.message, "Claude is temporarily rate limited.");
    assert_eq!(error.code.as_deref(), Some(SESSION_FAILURE));
    let failure = error.failure.as_ref().expect("the failure is kept");
    assert_eq!(failure.category, "limit");
    assert_eq!(failure.reason.as_deref(), Some("rate_limit"));
    assert_eq!(failure.actions, ["retry"]);
    assert_eq!(failure.resets_at, None);
}

#[tokio::test]
async fn a_failure_sent_as_an_update_is_recorded_with_its_actions() {
    let turn = turn_of(FailureDelivery::Update).await;

    assert_rate_limited(&turn.errors);
    assert_eq!(turn.stop_reason.as_deref(), Some("end_turn"));
}

#[tokio::test]
async fn a_failure_ending_the_prompt_fails_the_turn_and_is_recorded_with_its_actions() {
    let turn = turn_of(FailureDelivery::Response).await;

    assert_rate_limited(&turn.errors);
    assert_eq!(turn.stop_reason.as_deref(), Some(STOP_ERROR));
}

#[tokio::test]
async fn a_refused_quota_is_recorded_with_when_it_resets() {
    let turn = turn_of(FailureDelivery::QuotaResponse).await;

    let [error] = turn.errors.as_slice() else {
        panic!("one error is recorded, got {:?}", turn.errors);
    };
    let failure = error.failure.as_ref().expect("the failure is kept");
    assert_eq!(failure.category, "limit");
    assert_eq!(failure.resets_at, Some(1_797_041_400_000));
    assert_eq!(turn.stop_reason.as_deref(), Some(STOP_ERROR));
}

#[tokio::test]
async fn text_after_a_failure_starts_its_own_message_below_it() {
    let turn = turn_of(FailureDelivery::BetweenChunks).await;

    assert_eq!(turn.order, ["agent", "error", "agent"]);
}
