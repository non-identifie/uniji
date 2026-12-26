use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast;
use uniji_protocol::{
    event::Event,
    prompt::{CancelSessionNotification, ContentBlock, PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{DeleteSessionRequest, NewSessionRequest},
};

use crate::sequence::SequencedEvent;
use crate::state::SharedState;
use crate::testing::{
    CancelLog, Gate, PromptLog, SteerAnswer, SteerLog, cancellable_stub_runner, harness,
    prompt_stub_runner, steering_stub_runner,
};

const SOON: Duration = Duration::from_secs(5);

async fn new_session(state: &Arc<SharedState>) -> String {
    let created = crate::ipc::handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

fn prompt(state: &Arc<SharedState>, session_id: &str, text: &str) {
    let request = ClientRequest::Prompt(PromptRequest::text(session_id, text));
    let state = Arc::clone(state);
    tokio::spawn(async move { crate::ipc::handle_request(request, &state).await });
}

async fn cancel(state: &Arc<SharedState>, session_id: &str) {
    crate::ipc::cancel_session(
        CancelSessionNotification::new(session_id.to_string()),
        state,
    )
    .await
    .expect("an accepted turn can be cancelled");
}

async fn turn_ends(events: &mut broadcast::Receiver<SequencedEvent>) -> String {
    tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::StateUpdate(update),
                ..
            }) = events.recv().await
                && let Some(stop_reason) = update.stop_reason
            {
                return stop_reason;
            }
        }
    })
    .await
    .expect("the turn ends")
}

fn prompting(
    state: &Arc<SharedState>,
    session_id: &str,
    text: &str,
) -> tokio::task::JoinHandle<Result<serde_json::Value, uniji_protocol::RpcError>> {
    let request = ClientRequest::Prompt(PromptRequest::text(session_id, text));
    let state = Arc::clone(state);
    tokio::spawn(async move { crate::ipc::handle_request(request, &state).await })
}

async fn withdrawn(
    answering: tokio::task::JoinHandle<Result<serde_json::Value, uniji_protocol::RpcError>>,
) {
    let refused = tokio::time::timeout(SOON, answering)
        .await
        .expect("a withdrawn prompt is answered")
        .expect("joins")
        .expect_err("withdrawn");
    assert_eq!(refused.code, uniji_protocol::error_code::REQUEST_CANCELLED);
}

fn heard(
    events: &mut broadcast::Receiver<SequencedEvent>,
) -> Vec<uniji_protocol::prompt::StateUpdateNotification> {
    let mut heard = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let Event::StateUpdate(update) = event.event {
            heard.push(update);
        }
    }
    heard
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_before_the_hand_off_withdraws_the_prompt_and_records_nothing() {
    let cancels = CancelLog::new();
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(Gate::closed()), cancels.clone()),
    )]);
    let session_id = new_session(&state).await;
    let held = state.stalls.hand_off.arm(&session_id);

    if let Some(entry) = state.sessions.lock().await.get_mut(&session_id) {
        entry.last_error = Some("out of quota".to_string());
    }

    let answering = prompting(&state, &session_id, "never sent");
    held.reached().await;
    cancel(&state, &session_id).await;
    withdrawn(answering).await;
    held.release();

    let last_error = state.sessions.lock().await[&session_id].last_error.clone();
    assert_eq!(
        last_error.as_deref(),
        Some("out of quota"),
        "a withdrawn prompt ends no turn"
    );

    assert_eq!(entries(&state, &session_id).await, 0);
    assert_eq!(cancels.sessions(), Vec::<String>::new());
    assert!(!turn_of(&state, &session_id).await.is_running());
    assert!(
        heard(&mut events)
            .iter()
            .all(|update| update.stop_reason.is_none()),
        "no turn ran, so none ends"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_withdrawn_prompt_leaves_the_text_of_the_start_to_the_next() {
    let prompts = PromptLog::new();
    let runner = prompt_stub_runner("acp", None, prompts.clone());
    let (state, _events) = harness(vec![("claude".to_string(), runner)]);
    let session_id = new_session(&state).await;
    let hooks = &state.hooks;
    hooks
        .hold_from_start(&state, &session_id, "rules".into())
        .await;
    let held = state.stalls.hand_off.arm(&session_id);

    let answering = prompting(&state, &session_id, "never sent");
    held.reached().await;
    cancel(&state, &session_id).await;
    withdrawn(answering).await;
    held.release();

    let answering = prompting(&state, &session_id, "hi");
    answering.await.expect("joins").expect("is taken");
    tokio::time::timeout(SOON, async {
        while prompts.prompts().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("reaches the agent");
    let sent = serde_json::to_value(&prompts.prompts()[0]).expect("encodes");
    assert_eq!([&sent[0]["text"], &sent[1]["text"]], ["hi", "rules"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_text_of_a_start_titles_no_session() {
    let prompts = PromptLog::new();
    let runner = prompt_stub_runner("acp", None, prompts.clone());
    let (state, _events) = harness(vec![("claude".to_string(), runner)]);
    let session_id = new_session(&state).await;
    let hooks = &state.hooks;
    hooks
        .hold_from_start(&state, &session_id, "rules".into())
        .await;
    let titled = async || state.sessions.lock().await[&session_id].label.clone();
    let minted = titled().await;

    let image = ContentBlock::Image(uniji_protocol::prompt::ImageContent::new(
        "UklGRg==",
        "image/webp",
    ));
    let request = PromptRequest::new(session_id.clone(), vec![image]);
    let prompted = crate::ipc::handle_request(ClientRequest::Prompt(request), &state).await;
    prompted.expect("is taken");
    let sent = async || {
        while prompts.prompts().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(SOON, sent())
        .await
        .expect("reaches the agent");
    let sent = serde_json::to_value(&prompts.prompts()[0]).expect("encodes");
    assert_eq!(sent[1]["text"], "rules");
    assert_eq!(titled().await, minted);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_session_leaves_no_text_of_its_start() {
    let runner = prompt_stub_runner("acp", None, PromptLog::new());
    let (state, _events) = harness(vec![("claude".to_string(), runner)]);
    let session_id = new_session(&state).await;
    let told_of = || {
        let mut told = Vec::new();
        state.hooks.tell_of_start(&session_id, &mut told);
        told.len()
    };
    let start_ends = || {
        let hooks = &state.hooks;
        hooks.hold_from_start(&state, &session_id, "rules".into())
    };
    start_ends().await;
    assert_eq!(told_of(), 1);
    start_ends().await;
    let request = DeleteSessionRequest::new(session_id.clone());
    let deleted = crate::ipc::handle_request(ClientRequest::Delete(request), &state).await;
    deleted.expect("deletes");
    assert_eq!(told_of(), 0);
    start_ends().await;
    assert_eq!(told_of(), 0, "a hook that ended after the delete");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_as_a_turn_is_ending_leaves_the_queued_prompt_alone() {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(Gate::closed()), CancelLog::new()),
    )]);
    let session_id = new_session(&state).await;
    let turn = turn_of(&state, &session_id).await;
    let (first, _answered) = crate::state::QueuedReply::new();
    turn.accepted_prompt(&first);
    let _ = turn.insert(&first).expect("not withdrawn");
    turn.answered();
    let (second, mut queued) = crate::state::QueuedReply::new();
    turn.accepted_prompt(&second);

    turn.cancel()
        .expect("a cancel of an ending turn stops nothing");
    assert!(
        matches!(
            queued.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ),
        "the queued prompt still waits"
    );

    turn.turn_ended();
    turn.cancel().expect("withdraws");
    assert!(turn.insert(&second).is_none(), "withdrawn");
    assert!(!turn.is_running());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_once_an_unprompted_turn_is_ending_is_not_sent() {
    let cancels = CancelLog::new();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(Gate::closed()), cancels.clone()),
    )]);
    let session_id = new_session(&state).await;
    let turn = turn_of(&state, &session_id).await;
    turn.agent_started_alone();
    turn.cancel().expect("sent");
    assert!(turn.ending_cancelled(), "the cancel sent is remembered");
    assert!(
        !turn.is_handed(),
        "a cancel from here on is not sent for the turn being closed"
    );
    assert_eq!(cancels.cancelled(1).await.len(), 1);

    turn.turn_ended();
    turn.agent_started_alone();
    assert!(!turn.ending_cancelled(), "the next turn starts uncancelled");
}

async fn entries(state: &Arc<SharedState>, session_id: &str) -> usize {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .expect("listed")
        .transcript
        .lock()
        .await
        .len()
}

async fn user_messages(state: &Arc<SharedState>, session_id: &str) -> usize {
    let opened = crate::ipc::handle_request(
        ClientRequest::OpenSession(uniji_protocol::session::OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("the session is listed");
    serde_json::from_value::<uniji_protocol::session::OpenSessionResponse>(opened)
        .expect("decodes")
        .transcript
        .iter()
        .filter(|entry| matches!(crate::testing::said(entry), Some(("user_message", _))))
        .count()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_prompt_is_recorded_and_answered_only_once_its_turn_takes_it() {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(Gate::closed()), CancelLog::new()),
    )]);
    let session_id = new_session(&state).await;
    let held = state.stalls.hand_off.arm(&session_id);

    let request = ClientRequest::Prompt(PromptRequest::text(session_id.clone(), "hi"));
    let answering = {
        let state = Arc::clone(&state);
        tokio::spawn(async move { crate::ipc::handle_request(request, &state).await })
    };
    held.reached().await;
    assert_eq!(user_messages(&state, &session_id).await, 0);
    assert!(!answering.is_finished(), "answered before its turn took it");

    held.release();
    answering
        .await
        .expect("joins")
        .expect("the prompt is answered once taken");
    assert_eq!(user_messages(&state, &session_id).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_steer_sent_before_the_hand_off_joins_the_turn_it_was_sent_behind() {
    let steers = SteerLog::answering(SteerAnswer::Injected);
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        steering_stub_runner("acp", Some(Gate::closed()), steers, PromptLog::new()),
    )]);
    let session_id = new_session(&state).await;
    let held = state.stalls.hand_off.arm(&session_id);
    let first = prompting(&state, &session_id, "first");
    held.reached().await;

    let steer = steering(&state, &session_id, "steered");
    tokio::time::sleep(Duration::from_millis(50)).await;
    held.release();

    first.await.expect("joins").expect("the prompt runs");
    tokio::time::timeout(SOON, steer)
        .await
        .expect("the steer is answered")
        .expect("joins")
        .expect("the steer joins");
    assert_eq!(
        said_by_turn(&state, &session_id).await,
        [(0, "first".to_string()), (0, "steered".to_string())]
    );
}

async fn said_by_turn(state: &Arc<SharedState>, session_id: &str) -> Vec<(u64, String)> {
    let transcript = state.sessions.lock().await[session_id].transcript.clone();
    let held = transcript.lock().await;
    held.iter()
        .filter_map(|entry| match crate::testing::said(entry) {
            Some(("user_message", text)) => Some((entry.turn, text)),
            _ => None,
        })
        .collect()
}

fn steering(
    state: &Arc<SharedState>,
    session_id: &str,
    text: &str,
) -> tokio::task::JoinHandle<Result<serde_json::Value, uniji_protocol::RpcError>> {
    let request = ClientRequest::Prompt(PromptRequest::text(session_id, text).steering());
    let state = Arc::clone(state);
    tokio::spawn(async move { crate::ipc::handle_request(request, &state).await })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_steer_waiting_on_a_turn_cancelled_before_its_hand_off_still_passes_the_queue() {
    let steers = SteerLog::answering(SteerAnswer::PromptRequired);
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        steering_stub_runner("acp", Some(Gate::closed()), steers, PromptLog::new()),
    )]);
    let session_id = new_session(&state).await;
    prompting(&state, &session_id, "first")
        .await
        .expect("joins")
        .expect("runs");
    let settled = || tokio::time::sleep(Duration::from_millis(50));
    settled().await;
    let queued = prompting(&state, &session_id, "queued");
    settled().await;
    let one = steering(&state, &session_id, "one");
    settled().await;
    let two = steering(&state, &session_id, "two");
    settled().await;
    let held = state.stalls.send.arm(&session_id);

    cancel(&state, &session_id).await;
    held.reached().await;
    cancel(&state, &session_id).await;
    held.release();

    one.await.expect("joins").expect("it opened a turn");
    tokio::time::timeout(SOON, two)
        .await
        .expect("the second steer is next")
        .expect("joins")
        .expect("runs");
    assert!(!queued.is_finished(), "the queued prompt still waits");
    let said: Vec<String> = said_by_turn(&state, &session_id)
        .await
        .into_iter()
        .map(|(_, text)| text)
        .collect();
    assert_eq!(said, ["first", "one", "two"]);
}

async fn turn_of(state: &Arc<SharedState>, session_id: &str) -> crate::state::TurnControl {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.turn.clone())
        .expect("a bound session has turn control")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_that_lands_after_its_turn_ended_leaves_the_next_prompt_alone() {
    let gate = Gate::closed();
    gate.open();
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(gate), CancelLog::new()),
    )]);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "first");
    assert_eq!(turn_ends(&mut events).await, "end_turn");

    turn_of(&state, &session_id)
        .await
        .cancel()
        .expect("a cancel with nothing outstanding is a no-op");

    prompt(&state, &session_id, "second");
    assert_eq!(
        turn_ends(&mut events).await,
        "end_turn",
        "a cancel for a turn already over must not stop the next one"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_adapter_exit_between_turns_answers_every_queued_prompt_request_cancelled() {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(Gate::closed()), CancelLog::new()),
    )]);
    let session_id = new_session(&state).await;
    let held = state.stalls.hand_off.arm(&session_id);
    let first = {
        let request = ClientRequest::Prompt(PromptRequest::text(session_id.clone(), "a"));
        let state = Arc::clone(&state);
        tokio::spawn(async move { crate::ipc::handle_request(request, &state).await })
    };
    held.reached().await;
    let queued: Vec<_> = ["b", "c"]
        .into_iter()
        .map(|text| {
            let request = ClientRequest::Prompt(PromptRequest::text(session_id.clone(), text));
            let state = Arc::clone(&state);
            tokio::spawn(async move { crate::ipc::handle_request(request, &state).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (adapter, generation) = {
        let sessions = state.sessions.lock().await;
        let entry = sessions.get(&session_id).expect("listed");
        (entry.adapter.clone(), entry.generation)
    };

    crate::adapter::fail_adapter_sessions(&state, &adapter, generation, "gone").await;

    for answer in queued.into_iter().chain([first]) {
        let answer = tokio::time::timeout(SOON, answer)
            .await
            .expect("every waiting prompt is answered")
            .expect("joins");
        assert_eq!(
            answer.expect_err("none was handed over").code,
            uniji_protocol::error_code::REQUEST_CANCELLED
        );
    }
    held.release();
    assert_eq!(user_messages(&state, &session_id).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_just_before_the_send_never_reaches_the_agent() {
    let cancels = CancelLog::new();
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(Gate::closed()), cancels.clone()),
    )]);
    let session_id = new_session(&state).await;
    let held = state.stalls.send.arm(&session_id);

    prompt(&state, &session_id, "never sent");
    held.reached().await;
    cancel(&state, &session_id).await;
    held.release();

    assert_eq!(turn_ends(&mut events).await, "cancelled");
    assert_eq!(cancels.sessions(), Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn leaving_waits_for_an_acknowledged_prompt_to_reach_the_host() {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(Gate::closed()), CancelLog::new()),
    )]);
    let session_id = new_session(&state).await;
    let held = state.stalls.send.arm(&session_id);
    prompt(&state, &session_id, "acknowledged, not yet sent");
    held.reached().await;
    assert_eq!(user_messages(&state, &session_id).await, 1);

    let leaving = tokio::spawn({
        let state = Arc::clone(&state);
        async move { crate::restart::leave(&state).await }
    });
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        !state.shutdown.is_triggered(),
        "left holding a prompt no host has"
    );

    held.release();
    tokio::time::timeout(SOON, leaving)
        .await
        .expect("leaves once the host has the prompt")
        .expect("joins");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_prompt_picked_up_once_leaving_began_is_refused_unrecorded() {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(Gate::closed()), CancelLog::new()),
    )]);
    let session_id = new_session(&state).await;
    let held = state.stalls.hand_off.arm(&session_id);
    let answer = tokio::spawn({
        let state = Arc::clone(&state);
        let request = ClientRequest::Prompt(PromptRequest::text(session_id.as_str(), "too late"));
        async move { crate::ipc::handle_request(request, &state).await }
    });
    held.reached().await;

    crate::restart::leave(&state).await;
    held.release();

    tokio::time::timeout(SOON, answer)
        .await
        .expect("answered")
        .expect("joins")
        .expect_err("never acknowledged");
    assert_eq!(user_messages(&state, &session_id).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_adapter_exit_after_a_prompt_is_recorded_still_ends_its_turn() {
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(Gate::closed()), CancelLog::new()),
    )]);
    let session_id = new_session(&state).await;
    let held = state.stalls.send.arm(&session_id);
    prompt(&state, &session_id, "recorded, never sent");
    held.reached().await;
    let (adapter, generation) = {
        let sessions = state.sessions.lock().await;
        let entry = sessions.get(&session_id).expect("listed");
        (entry.adapter.clone(), entry.generation)
    };

    crate::adapter::fail_adapter_sessions(&state, &adapter, generation, "gone").await;
    held.release();

    assert_eq!(turn_ends(&mut events).await, "error");
    assert_eq!(user_messages(&state, &session_id).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_before_the_hand_off_leaves_the_queued_prompt_to_run() {
    let cancels = CancelLog::new();
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(Gate::closed()), cancels.clone()),
    )]);
    let session_id = new_session(&state).await;
    let held = state.stalls.hand_off.arm(&session_id);

    let first = prompting(&state, &session_id, "never sent");
    held.reached().await;
    let second = prompting(&state, &session_id, "runs after");
    tokio::time::sleep(Duration::from_millis(50)).await;
    cancel(&state, &session_id).await;
    withdrawn(first).await;
    held.release();
    assert_eq!(cancels.sessions(), Vec::<String>::new());
    tokio::time::timeout(SOON, second)
        .await
        .expect("the queued prompt is handed over")
        .expect("joins")
        .expect("inserted");
    assert_eq!(user_messages(&state, &session_id).await, 1);

    let second = tokio::time::timeout(Duration::from_millis(300), turn_ends(&mut events));
    assert!(
        second.await.is_err(),
        "the queued prompt runs; the cancel stopped only the turn ahead of it"
    );
}
