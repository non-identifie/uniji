//! Steering a running turn, driven end to end against an in-process ACP
//! adapter that serves the `_session/steering` extension.
//!
//! The adapter is a real ACP agent whose turn is really held open, so the
//! extension request the daemon sends really crosses the conductor chain and
//! is really answered. What is asserted is the daemon's side of each answer:
//! where the message lands, what it passes, and that it is sent once.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use tokio::sync::broadcast;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::steer::PROMPT_REQUIRED;
use uniji_daemon::testing::{
    Gate, PromptLog, SteerAnswer, SteerLog, exiting_runner, said, steering_stub_runner, stub_runner,
};
use uniji_protocol::{
    RpcError,
    entry::EntryBody,
    error_code,
    event::Event,
    prompt::{
        CancelSessionNotification, ContentBlock, ImageContent, PromptRequest, PromptRequestExt,
        PromptResponse,
    },
    request::ClientRequest,
    session::{
        ListSessionsResponse, NewSessionRequest, NewSessionResponse, OpenSessionRequest,
        OpenSessionResponse, SessionId,
    },
};

/// How long a test waits for something that should happen.
const SOON: Duration = Duration::from_secs(5);

const STEERED: &str = "and run the tests after";

/// A daemon with two adapters: one that steers, answering as `answer` says,
/// and one that never heard of the extension. Every turn on either holds
/// until the gate opens, which these tests never do — a turn that cannot
/// finish on its own is what makes "steered into a running turn" a fact
/// rather than a coincidence of timing.
fn daemon(
    answer: SteerAnswer,
) -> (
    Arc<SharedState>,
    broadcast::Receiver<SequencedEvent>,
    SteerLog,
) {
    daemon_declaring(answer, PromptLog::new())
}

/// [`daemon`], every turn holding until `gate` opens.
fn daemon_gated(
    steers: SteerLog,
    gate: &Gate,
) -> (
    Arc<SharedState>,
    broadcast::Receiver<SequencedEvent>,
    SteerLog,
) {
    serving(steers, gate, PromptLog::new())
}

/// A daemon whose steering adapter ends a turn it is told to cancel.
fn cancellable(steers: SteerLog) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    uniji_daemon::testing::harness(vec![(
        "claude".to_string(),
        steering_stub_runner("acp", Some(Gate::closed()), steers, PromptLog::new()),
    )])
}

/// [`daemon`], its steering adapter declaring the prompt capabilities `prompts` does.
fn daemon_declaring(
    answer: SteerAnswer,
    prompts: PromptLog,
) -> (
    Arc<SharedState>,
    broadcast::Receiver<SequencedEvent>,
    SteerLog,
) {
    serving(SteerLog::answering(answer), &Gate::closed(), prompts)
}

fn serving(
    steers: SteerLog,
    gate: &Gate,
    prompts: PromptLog,
) -> (
    Arc<SharedState>,
    broadcast::Receiver<SequencedEvent>,
    SteerLog,
) {
    let (state, events) = uniji_daemon::testing::harness(vec![
        (
            "claude".to_string(),
            steering_stub_runner("acp", Some(gate.clone()), steers.clone(), prompts),
        ),
        (
            "plain".to_string(),
            stub_runner(
                "plain",
                Some(gate.clone()),
                TraceLog::new(),
                Arc::new(AtomicUsize::new(0)),
            ),
        ),
    ]);
    (state, events, steers)
}

async fn new_session_on(state: &Arc<SharedState>, adapter: &str) -> SessionId {
    let result = handle_request(
        ClientRequest::NewSession(
            NewSessionRequest {
                cwd: None,
                config_options: Vec::new(),
                ..NewSessionRequest::default()
            }
            .with_adapter(adapter.to_string()),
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

async fn prompt(state: &Arc<SharedState>, session_id: &str) {
    handle_request(
        ClientRequest::Prompt(uniji_protocol::prompt::PromptRequest::text(
            session_id.to_string(),
            "take a while".to_string(),
        )),
        state,
    )
    .await
    .expect("the prompt is accepted");
}

async fn steer(state: &Arc<SharedState>, session_id: &str) -> Result<PromptResponse, RpcError> {
    steer_with(state, session_id, vec![ContentBlock::from(STEERED)]).await
}

async fn steer_with(
    state: &Arc<SharedState>,
    session_id: &str,
    prompt: Vec<ContentBlock>,
) -> Result<PromptResponse, RpcError> {
    sent(
        state,
        PromptRequest::new(session_id.to_string(), prompt).steering(),
    )
    .await
}

async fn sent(
    state: &Arc<SharedState>,
    request: PromptRequest,
) -> Result<PromptResponse, RpcError> {
    let value = handle_request(ClientRequest::Prompt(request), state).await?;
    Ok(serde_json::from_value(value).expect("decodes"))
}

type Answering = tokio::task::JoinHandle<Result<PromptResponse, RpcError>>;

/// Sends `request` without waiting on its answer, and returns once the daemon accepted it.
async fn sending(state: &Arc<SharedState>, request: PromptRequest) -> Answering {
    let state = Arc::clone(state);
    let answering = tokio::spawn(async move { sent(&state, request).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    answering
}

async fn answer(answering: Answering) -> Result<PromptResponse, RpcError> {
    tokio::time::timeout(SOON, answering)
        .await
        .expect("answered in time")
        .expect("joins")
}

async fn until_said(state: &Arc<SharedState>, session_id: &str, expected: &[&str]) {
    let reached = tokio::time::timeout(SOON, async {
        while user_entries(state, session_id).await != expected {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        reached.is_ok(),
        "expected {expected:?}, got {:?}",
        user_entries(state, session_id).await
    );
}

async fn until_settled(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        while is_running(state, session_id).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("every accepted turn ends");
}

async fn until_received(steers: &SteerLog, count: usize) {
    tokio::time::timeout(SOON, async {
        while steers.received().len() < count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the agent is asked to steer");
}

fn queued(session_id: &str, text: &str) -> PromptRequest {
    PromptRequest::text(session_id.to_string(), text)
}

async fn cancel(state: &Arc<SharedState>, session_id: &str) {
    uniji_daemon::ipc::cancel_session(
        CancelSessionNotification::new(session_id.to_string()),
        state,
    )
    .await
    .expect("a running turn can be cancelled");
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

/// Waits until the session is actually running a turn — `prompt` acknowledges
/// the send, and the turn is driven by a task the acknowledgement does not
/// wait for.
async fn turn_running(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        loop {
            if is_running(state, session_id).await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the prompt must start a turn");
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

async fn user_entries(state: &Arc<SharedState>, session_id: &str) -> Vec<String> {
    open_session(state, session_id)
        .await
        .transcript
        .into_iter()
        .filter_map(|entry| match said(&entry) {
            Some(("user_message", text)) => Some(text),
            _ => None,
        })
        .collect()
}

/// Drains whatever the receiver already holds, in arrival order.
fn drain(events: &mut broadcast::Receiver<SequencedEvent>) -> Vec<Event> {
    let mut collected = Vec::new();
    while let Ok(event) = events.try_recv() {
        collected.push(event.event);
    }
    collected
}

/// The shape the whole verb exists for: the message reaches the agent inside
/// the running turn, the transcript shows it, and the turn is still the one
/// turn it was.
#[tokio::test]
async fn a_steer_the_agent_injected_is_recorded_and_the_turn_count_holds() {
    let (state, mut events, steers) = daemon(SteerAnswer::Injected);
    let session_id = new_session_on(&state, "claude").await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;
    drain(&mut events);

    let result = steer(&state, &session_id)
        .await
        .expect("a running turn on a steering adapter can be steered");
    assert_eq!(
        Some(result.message_id.to_string()),
        last_message_id(&state, &session_id).await
    );

    // The adapter validates all three: the *ACP* session id, the text as a content block, and
    // the opt-in that keeps an idle agent from starting a detached turn.
    let received = steers.received();
    assert_eq!(received.len(), 1, "one steer, for one message");
    assert!(
        session_id.ends_with(&received[0].session_id),
        "the daemon's id is the adapter-namespaced form of the ACP id the agent was told: \
         {session_id} vs {}",
        received[0].session_id,
    );
    assert_eq!(
        serde_json::to_value(&received[0].prompt).expect("serializes"),
        serde_json::json!([{"type": "text", "text": STEERED}]),
    );
    assert_eq!(
        received[0].meta.steering.idle_behavior.as_deref(),
        Some(PROMPT_REQUIRED),
    );

    // The daemon wrote the entry, since the adapter drops the injected
    // message's own echo — without this the prompt never appears at all.
    assert_eq!(
        user_entries(&state, &session_id).await,
        vec!["take a while".to_string(), STEERED.to_string()],
    );

    // Still one turn: a steer leaves the count alone, so the held turn's end settles the
    // session rather than leaving it busy forever.
    assert!(is_running(&state, &session_id).await);
    let published = drain(&mut events);
    assert!(
        published.iter().any(
            |event| matches!(event, Event::TranscriptEntry(params) if params.session_id == session_id)
        ),
        "the recorded entry is announced like any other: {published:?}"
    );
    assert!(
        !published
            .iter()
            .any(|event| matches!(event, Event::SessionChanged(_))),
        "nothing on the session list moved — the session was working and still is: {published:?}"
    );
}

async fn last_message_id(state: &Arc<SharedState>, session_id: &str) -> Option<String> {
    open_session(state, session_id)
        .await
        .transcript
        .into_iter()
        .rev()
        .find_map(|entry| match entry.body {
            EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
            _ => None,
        })
}

/// The turn each user message opened or joined, with its text.
async fn user_turns(state: &Arc<SharedState>, session_id: &str) -> Vec<(u64, String)> {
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

#[tokio::test]
async fn a_steer_answered_injected_joins_the_running_turn() {
    let (state, _events, _steers) = daemon(SteerAnswer::Injected);
    let session_id = new_session_on(&state, "claude").await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;

    steer(&state, &session_id).await.expect("steered");

    assert_eq!(
        user_turns(&state, &session_id).await,
        [(0, "take a while".to_string()), (0, STEERED.to_string())]
    );
}

#[tokio::test]
async fn a_steer_whose_turn_ends_first_passes_the_queued_prompts() {
    let (state, _events, steers) = daemon(SteerAnswer::PromptRequiredAfterTurn);
    let session_id = new_session_on(&state, "claude").await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;
    let after = sending(&state, queued(&session_id, "queued first")).await;

    let answered = sending(&state, queued(&session_id, STEERED).steering()).await;

    answer(answered).await.expect("the steer opens a turn");
    answer(after).await.expect("the queued prompt runs");
    until_settled(&state, &session_id).await;
    assert_eq!(steers.received().len(), 1, "asked once, and never again");
    assert_eq!(
        user_turns(&state, &session_id).await,
        [
            (0, "take a while".to_string()),
            (1, STEERED.to_string()),
            (2, "queued first".to_string()),
        ]
    );
}

#[tokio::test]
async fn steers_whose_turn_ends_first_keep_their_order() {
    let (state, _events, _steers) = daemon(SteerAnswer::PromptRequiredAfterTurn);
    let session_id = new_session_on(&state, "claude").await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;
    let after = sending(&state, queued(&session_id, "queued first")).await;
    let first = sending(&state, queued(&session_id, "one").steering()).await;
    let second = sending(&state, queued(&session_id, "two").steering()).await;

    for answering in [first, second, after] {
        answer(answering).await.expect("each runs");
    }

    assert_eq!(
        user_entries(&state, &session_id).await,
        ["take a while", "one", "two", "queued first"]
    );
}

#[tokio::test]
async fn a_steer_the_agent_hands_back_mid_turn_waits_for_that_turn() {
    let gate = Gate::closed();
    let (state, _events, _steers) =
        daemon_gated(SteerLog::answering(SteerAnswer::PromptRequired), &gate);
    let session_id = new_session_on(&state, "claude").await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;

    let answering = sending(&state, queued(&session_id, STEERED).steering()).await;
    assert!(!answering.is_finished(), "nothing is inserted yet");
    assert_eq!(user_entries(&state, &session_id).await, ["take a while"]);
    gate.open();

    answer(answering).await.expect("it opens the next turn");
    until_settled(&state, &session_id).await;
    assert_eq!(
        user_turns(&state, &session_id).await,
        [(0, "take a while".to_string()), (1, STEERED.to_string())]
    );
}

/// An adapter that ignores the opt-in and starts a detached turn. The agent
/// is acting on the message, so it is recorded, and never run a second time.
#[tokio::test]
async fn a_detached_turn_the_agent_started_is_recorded_once() {
    let (state, _events, _steers) = daemon(SteerAnswer::StartedNewTurn);
    let session_id = new_session_on(&state, "claude").await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;

    steer(&state, &session_id).await.expect("served");

    assert_eq!(
        user_entries(&state, &session_id).await,
        vec!["take a while".to_string(), STEERED.to_string()],
    );
    assert!(is_running(&state, &session_id).await);
}

#[tokio::test]
async fn a_steer_with_no_turn_running_opens_one() {
    let gate = Gate::closed();
    let (state, _events, steers) = daemon_gated(SteerLog::answering(SteerAnswer::Injected), &gate);
    for adapter in ["claude", "plain"] {
        let session_id = new_session_on(&state, adapter).await;

        steer(&state, &session_id)
            .await
            .expect("an idle session takes it as a prompt, whether or not it steers");

        assert_eq!(user_entries(&state, &session_id).await, [STEERED]);
        assert!(is_running(&state, &session_id).await);
    }
    assert!(
        steers.received().is_empty(),
        "the agent had no turn to steer"
    );
}

#[tokio::test]
async fn a_steer_to_a_closed_session_binds_it_again() {
    let (state, _events, steers) = daemon(SteerAnswer::Injected);
    let session_id = new_session_on(&state, "claude").await;
    handle_request(
        ClientRequest::Close(uniji_protocol::session::CloseSessionRequest::new(
            session_id.clone(),
        )),
        &state,
    )
    .await
    .expect("closes");

    steer(&state, &session_id).await.expect("runs as a prompt");

    assert_eq!(user_entries(&state, &session_id).await, [STEERED]);
    assert!(steers.received().is_empty());
}

#[tokio::test]
async fn steering_a_running_turn_that_takes_no_message_is_invalid_params() {
    let (state, _events, _steers) = daemon(SteerAnswer::Injected);
    let session_id = new_session_on(&state, "plain").await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;

    let refused = steer(&state, &session_id)
        .await
        .expect_err("an adapter without the extension cannot be asked");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(refused.reason(), Some("steeringUnsupported"));
    assert_eq!(user_entries(&state, &session_id).await, ["take a while"]);
}

#[tokio::test]
async fn an_unknown_delivery_is_invalid_params() {
    let (state, _events, _steers) = daemon(SteerAnswer::Injected);
    let session_id = new_session_on(&state, "claude").await;
    let request: PromptRequest = serde_json::from_value(serde_json::json!({
        "sessionId": session_id,
        "prompt": [{"type": "text", "text": "hi"}],
        "_meta": {"sh.uniji/prompt": {"delivery": "queue"}},
    }))
    .expect("decodes");

    let refused = sent(&state, request).await.expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(
        user_entries(&state, &session_id).await,
        Vec::<String>::new()
    );
}

#[tokio::test]
async fn a_pending_steer_runs_next_after_a_cancel() {
    let released = Gate::closed();
    let steers = SteerLog::answering(SteerAnswer::PromptRequired).held_by(released.clone());
    let (state, _events) = cancellable(steers.clone());
    let session_id = new_session_on(&state, "claude").await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;
    let after = sending(&state, queued(&session_id, "queued first")).await;
    let answering = sending(&state, queued(&session_id, STEERED).steering()).await;
    until_received(&steers, 1).await;

    cancel(&state, &session_id).await;
    released.open();

    answer(answering).await.expect("the steer goes next");
    until_said(&state, &session_id, &["take a while", STEERED]).await;
    cancel(&state, &session_id).await;
    answer(after).await.expect("then the queued prompt");
    assert_eq!(
        user_entries(&state, &session_id).await,
        ["take a while", STEERED, "queued first"]
    );
}

#[tokio::test]
async fn a_steer_the_agent_never_answered_is_unanswered_and_not_resent() {
    let stop = Gate::closed();
    let steers = SteerLog::answering(SteerAnswer::Injected).held_by(Gate::closed());
    let runner = steering_stub_runner(
        "acp",
        Some(Gate::closed()),
        steers.clone(),
        PromptLog::new(),
    );
    let (state, _events) = uniji_daemon::testing::harness(vec![(
        "claude".to_string(),
        exiting_runner(runner, stop.clone()),
    )]);
    let session_id = new_session_on(&state, "claude").await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;
    let asked = sending(&state, queued(&session_id, "one").steering()).await;
    until_received(&steers, 1).await;
    let waiting = sending(&state, queued(&session_id, "two").steering()).await;

    stop.open();

    let asked = answer(asked).await.expect_err("nobody answered");
    assert_eq!(asked.code, error_code::AGENT_UNAVAILABLE);
    assert_eq!(asked.reason(), Some("unanswered"));
    let waiting = answer(waiting).await.expect_err("never sent");
    assert_eq!(waiting.code, error_code::REQUEST_CANCELLED);
    assert_eq!(steers.received().len(), 1);
    assert_eq!(user_entries(&state, &session_id).await, ["take a while"]);
}

#[tokio::test]
async fn a_close_discards_the_steers_no_turn_took() {
    let (state, _events, steers) = daemon_gated(
        SteerLog::answering(SteerAnswer::Injected).held_by(Gate::closed()),
        &Gate::closed(),
    );
    let session_id = new_session_on(&state, "claude").await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;
    let asked = sending(&state, queued(&session_id, "one").steering()).await;
    until_received(&steers, 1).await;
    let waiting = sending(&state, queued(&session_id, "two").steering()).await;

    handle_request(
        ClientRequest::Close(uniji_protocol::session::CloseSessionRequest::new(
            session_id.clone(),
        )),
        &state,
    )
    .await
    .expect("closes");

    let waiting = answer(waiting).await.expect_err("never sent");
    assert_eq!(waiting.code, error_code::REQUEST_CANCELLED);
    let asked = answer(asked).await.expect_err("the agent never answered");
    assert_eq!(asked.reason(), Some("unanswered"));
}

fn image() -> ContentBlock {
    ContentBlock::Image(ImageContent::new("UklGRg==", "image/webp"))
}

#[tokio::test]
async fn an_image_steer_reaches_an_adapter_that_takes_images() {
    let (state, _events, steers) = daemon(SteerAnswer::Injected);
    let session_id = new_session_on(&state, "claude").await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;

    let prompt = vec![ContentBlock::from(STEERED), image()];
    steer_with(&state, &session_id, prompt.clone())
        .await
        .expect("the session grants images");

    let received = steers.received();
    assert_eq!(received.len(), 1);
    assert_eq!(
        serde_json::to_value(&received[0].prompt).expect("encodes"),
        serde_json::to_value(&prompt).expect("encodes"),
    );
}

#[tokio::test]
async fn an_image_steer_to_an_imageless_session_is_refused_and_never_sent() {
    let (state, _events, steers) = daemon_declaring(SteerAnswer::Injected, PromptLog::imageless());
    let session_id = new_session_on(&state, "claude").await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;

    let refused = steer_with(
        &state,
        &session_id,
        vec![ContentBlock::from(STEERED), image()],
    )
    .await
    .expect_err("the session grants no image");
    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert!(steers.received().is_empty());
}

/// What a client reads before it offers anything: the row says whether this
/// session's adapter steers, per session rather than per daemon.
#[tokio::test]
async fn the_session_list_says_which_sessions_can_be_steered() {
    let (state, _events, _steers) = daemon(SteerAnswer::Injected);
    let steerable = new_session_on(&state, "claude").await;
    let plain = new_session_on(&state, "plain").await;

    let listed = handle_request(
        ClientRequest::ListSessions(uniji_protocol::session::ListSessionsRequest::default()),
        &state,
    )
    .await
    .expect("listed");
    let sessions = serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions;
    let steering_of = |id: &str| {
        sessions
            .iter()
            .find(|session| session.id == id)
            .expect("listed")
            .uniji
            .capabilities
            .steer
            .is_some()
    };
    assert!(steering_of(&steerable));
    assert!(!steering_of(&plain));

    // Released, the session has no adapter connection to steer through, whatever it
    // advertised; the next prompt rebinds and re-reads the answer.
    handle_request(
        ClientRequest::Close(uniji_protocol::session::CloseSessionRequest::new(
            steerable.clone(),
        )),
        &state,
    )
    .await
    .expect("the close is served");
    let listed = handle_request(
        ClientRequest::ListSessions(uniji_protocol::session::ListSessionsRequest::default()),
        &state,
    )
    .await
    .expect("listed");
    let sessions = serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions;
    assert_eq!(
        sessions
            .iter()
            .find(|session| session.id == steerable)
            .expect("listed")
            .uniji
            .capabilities,
        uniji_protocol::session::SessionInfoCapabilities::default(),
    );
}
