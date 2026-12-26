//! A turn the agent starts on its own — Claude Code waking a session when a
//! background task finishes — reaches clients like a prompted one: pushed,
//! counted, ended, and not interleaved with a prompt sent while it runs.
//! Driven against an in-process stub the test wakes by hand, holding the turn
//! open behind a gate so "while it runs" is staged rather than raced.

use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol::v1::schema::{
    CompactionStatus, CompactionSummaryChunk, CompactionUpdate, SessionUpdate,
};
use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{
    CancelLog, PromptLog, SteerAnswer, SteerLog, UNPROMPTED_CHUNK, Wake, waking_stub_runner,
};
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::{
    elicitation::{CreateElicitationResponse, ElicitationAction, RespondElicitationRequest},
    event::Event,
    prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse, SessionId,
    },
};

const SOON: Duration = Duration::from_secs(5);
const UNPROMPTED_QUIET: Duration = Duration::from_secs(30);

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

async fn acp_session_id(state: &Arc<SharedState>, session_id: &str) -> String {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .expect("the session is in the session list")
        .acp_session_id
        .clone()
        .expect("a minted session is bound")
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

fn shape(entries: &[TranscriptEntry]) -> Vec<(u64, &'static str, String)> {
    entries
        .iter()
        .map(|entry| {
            let said = match &entry.body {
                EntryBody::TurnEnd(end) => end.stop_reason.clone(),
                body => body.text().unwrap_or_default(),
            };
            (entry.turn, entry.body.session_update(), said)
        })
        .collect()
}

fn agent(turn: u64, text: &str) -> (u64, &'static str, String) {
    (turn, "agent_message", text.to_string())
}

fn ended(turn: u64) -> (u64, &'static str, String) {
    ended_as(turn, "end_turn")
}

fn ended_as(turn: u64, stop_reason: &str) -> (u64, &'static str, String) {
    (turn, "_sh.uniji/turn_end", stop_reason.to_string())
}

async fn is_running(state: &Arc<SharedState>, session_id: &str) -> bool {
    state
        .sessions
        .lock()
        .await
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

async fn pushed(
    events: &mut Receiver<SequencedEvent>,
    what: &str,
    wanted: impl Fn(&Event) -> bool,
) {
    tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the daemon is still publishing");
            if wanted(&event.event) {
                return;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what} to be pushed"));
}

fn setup() -> (Arc<SharedState>, Receiver<SequencedEvent>, Wake) {
    setup_steering(SteerLog::answering(SteerAnswer::PromptRequired))
}

/// The stub answers a steer the way `claude-agent-acp` does during a turn it
/// started on its own: it holds no prompt for that turn, so `promptRequired`.
fn setup_steering(steers: SteerLog) -> (Arc<SharedState>, Receiver<SequencedEvent>, Wake) {
    setup_with(steers, CancelLog::new())
}

fn setup_cancelling(cancels: CancelLog) -> (Arc<SharedState>, Receiver<SequencedEvent>, Wake) {
    setup_with(SteerLog::answering(SteerAnswer::PromptRequired), cancels)
}

fn setup_with(
    steers: SteerLog,
    cancels: CancelLog,
) -> (Arc<SharedState>, Receiver<SequencedEvent>, Wake) {
    let wake = Wake::new();
    let (state, events) = uniji_daemon::testing::harness(vec![(
        "stub".to_string(),
        waking_stub_runner(
            "stub",
            None,
            cancels,
            wake.clone(),
            PromptLog::new(),
            Some(steers),
        ),
    )]);
    (state, events, wake)
}

#[tokio::test]
async fn a_turn_the_agent_starts_on_its_own_is_pushed_and_ended() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.start(&acp).expect("the stub is up");
    pushed(&mut events, "the unprompted output", |event| {
        matches!(event, Event::TranscriptEntry(params)
        if params.session_id == session_id
            && matches!(params.entry.body, EntryBody::AgentMessage(_))
            && params.entry.body.text().as_deref() == Some(UNPROMPTED_CHUNK))
    })
    .await;
    assert!(
        is_running(&state, &session_id).await,
        "the session reads as busy while the agent's own turn runs"
    );

    wake.end(&acp).expect("the stub is up");
    assert_eq!(next_turn_end(&mut events, &session_id).await, "end_turn");
    until("the session to read idle", async || {
        !is_running(&state, &session_id).await
    })
    .await;
    assert_eq!(
        shape(&transcript(&state, &session_id).await),
        [agent(0, UNPROMPTED_CHUNK), ended(0)],
        "a client reopening the session reads the turn, and where it ended"
    );
}

#[tokio::test]
async fn a_prompt_sent_during_an_unprompted_turn_waits_behind_it() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.start(&acp).expect("the stub is up");
    pushed(
        &mut events,
        "the unprompted output",
        |event| matches!(event, Event::TranscriptEntry(params) if params.session_id == session_id),
    )
    .await;

    let later = {
        let state = state.clone();
        let params = PromptRequest::text(session_id.clone(), "later".to_string());
        tokio::spawn(async move { handle_request(ClientRequest::Prompt(params), &state).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !later.is_finished(),
        "a queued prompt is answered on hand-over"
    );
    assert!(
        !transcript(&state, &session_id)
            .await
            .iter()
            .any(|entry| matches!(&entry.body, EntryBody::UserMessage(_))),
        "the prompt is not handed over while the agent's own turn runs"
    );

    wake.end(&acp).expect("the stub is up");
    tokio::time::timeout(SOON, later)
        .await
        .expect("the prompt is answered once handed over")
        .expect("the request task does not panic")
        .expect("the prompt is accepted");
    until("the prompted turn to finish", async || {
        let entries = transcript(&state, &session_id).await;
        entries
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
            .count()
            == 2
            && !is_running(&state, &session_id).await
    })
    .await;

    let entries = shape(&transcript(&state, &session_id).await);
    let user = entries
        .iter()
        .position(|(_, kind, _)| *kind == "user_message")
        .expect("the prompt was recorded");
    assert_eq!(
        entries[..user],
        [agent(0, UNPROMPTED_CHUNK), ended(0)],
        "the agent's own turn ends before the prompt's opens"
    );
    assert_eq!(
        entries[user],
        (1, "user_message", "later".to_string()),
        "the prompt opens the next turn"
    );
}

async fn cancel(state: &Arc<SharedState>, session_id: &str) {
    uniji_daemon::ipc::cancel_session(
        CancelSessionNotification::new(session_id.to_string()),
        state,
    )
    .await
    .expect("the agent's own turn is cancellable");
}

/// The stop reason on the `idle` `state_update` that ends the session's next turn.
async fn next_turn_end(events: &mut Receiver<SequencedEvent>, session_id: &str) -> String {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let event = events.recv().await.expect("the daemon is still publishing");
            if let Some(idle) = event.event.turn_end()
                && idle.session_id == session_id
            {
                return idle.stop_reason.clone().unwrap_or_default();
            }
        }
    })
    .await
    .expect("the turn ends")
}

async fn started_unprompted(
    events: &mut Receiver<SequencedEvent>,
    wake: &Wake,
    acp: &str,
    session_id: &str,
) {
    wake.start(acp).expect("the stub is up");
    pushed(events, "the unprompted output", |event| {
        matches!(event, Event::TranscriptEntry(params)
        if params.session_id == session_id
            && matches!(params.entry.body, EntryBody::AgentMessage(_)))
    })
    .await;
}

#[tokio::test]
async fn a_cancelled_unprompted_turn_ends_cancelled() {
    let cancels = CancelLog::new();
    let (state, mut events, wake) = setup_cancelling(cancels.clone());
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    started_unprompted(&mut events, &wake, &acp, &session_id).await;
    cancel(&state, &session_id).await;
    assert_eq!(cancels.cancelled(1).await, std::slice::from_ref(&acp));

    wake.end(&acp).expect("the stub is up");
    assert_eq!(
        next_turn_end(&mut events, &session_id).await,
        "cancelled",
        "the idle confirms the cancel"
    );
    until("the session to read idle", async || {
        !is_running(&state, &session_id).await
    })
    .await;
    assert_eq!(
        shape(&transcript(&state, &session_id).await),
        [agent(0, UNPROMPTED_CHUNK), ended_as(0, "cancelled")],
    );
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_unprompted_turn_that_goes_quiet_ends_cancelled() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    started_unprompted(&mut events, &wake, &acp, &session_id).await;
    cancel(&state, &session_id).await;

    assert_eq!(next_turn_end(&mut events, &session_id).await, "cancelled");
}

#[tokio::test]
async fn a_cancel_ends_only_the_unprompted_turn_it_stopped() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    started_unprompted(&mut events, &wake, &acp, &session_id).await;
    cancel(&state, &session_id).await;
    wake.end(&acp).expect("the stub is up");
    assert_eq!(next_turn_end(&mut events, &session_id).await, "cancelled");

    started_unprompted(&mut events, &wake, &acp, &session_id).await;
    wake.end(&acp).expect("the stub is up");
    assert_eq!(
        next_turn_end(&mut events, &session_id).await,
        "end_turn",
        "the next turn nobody cancelled"
    );
    until("the session to read idle", async || {
        !is_running(&state, &session_id).await
    })
    .await;
    assert_eq!(
        shape(&transcript(&state, &session_id).await),
        [
            agent(0, UNPROMPTED_CHUNK),
            ended_as(0, "cancelled"),
            agent(1, UNPROMPTED_CHUNK),
            ended(1),
        ],
    );
}

/// An adapter that never marks the end of a turn it started — anything but
/// `claude-agent-acp` today — must not leave the session busy for good.
#[tokio::test(start_paused = true)]
async fn an_unprompted_turn_nobody_ends_closes_once_it_goes_quiet() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.start(&acp).expect("the stub is up");
    pushed(
        &mut events,
        "the unprompted output",
        |event| matches!(event, Event::TranscriptEntry(params) if params.session_id == session_id),
    )
    .await;
    assert!(is_running(&state, &session_id).await);

    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let event = events.recv().await.expect("the daemon is still publishing");
            if event
                .event
                .turn_end()
                .is_some_and(|params| params.session_id == session_id)
            {
                return;
            }
        }
    })
    .await
    .expect("the quiet turn is closed");
    assert!(!is_running(&state, &session_id).await);
}

async fn call_status_after_quiet(cancelled: bool) -> serde_json::Value {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;
    started_unprompted(&mut events, &wake, &acp, &session_id).await;
    wake.raw(
        &acp,
        &serde_json::json!({"sessionUpdate": "tool_call", "toolCallId": "build", "title": "cargo build", "status": "in_progress"}),
    )
    .expect("the stub is up");
    pushed(&mut events, "the call", |event| {
        matches!(event, Event::TranscriptEntry(params)
        if matches!(params.entry.body, EntryBody::ToolCallUpdate(_)))
    })
    .await;
    if cancelled {
        cancel(&state, &session_id).await;
    }

    next_turn_end(&mut events, &session_id).await;
    transcript(&state, &session_id)
        .await
        .into_iter()
        .find_map(|entry| match entry.body {
            EntryBody::ToolCallUpdate(call) => serde_json::to_value(&call).ok(),
            _ => None,
        })
        .expect("the call is held")["status"]
        .clone()
}

#[tokio::test(start_paused = true)]
async fn a_quiet_close_leaves_a_call_that_may_still_be_running() {
    assert_eq!(call_status_after_quiet(false).await, "in_progress");
}

#[tokio::test(start_paused = true)]
async fn a_quiet_close_after_a_cancel_cancels_the_open_calls() {
    assert_eq!(call_status_after_quiet(true).await, "cancelled");
}

// Off the 30s grid, so the answer does not land on the paused clock's instant the quiet timer
// fires, before the settlement can reach it.
const A_PERSON_READING: Duration = Duration::from_secs(605);

async fn stays_open_while_asked(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::sleep(A_PERSON_READING).await;
    assert!(
        is_running(state, session_id).await,
        "the turn is still open while the agent waits on a person"
    );
    assert!(
        !transcript(state, session_id)
            .await
            .iter()
            .any(|entry| matches!(entry.body, EntryBody::TurnEnd(_))),
        "a turn waiting on a person has not gone quiet"
    );
}

async fn closes_after_a_quiet_window(
    state: &Arc<SharedState>,
    events: &mut Receiver<SequencedEvent>,
    session_id: &str,
) {
    let answered_at = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let event = events.recv().await.expect("the daemon is still publishing");
            if event
                .event
                .turn_end()
                .is_some_and(|params| params.session_id == session_id)
            {
                return;
            }
        }
    })
    .await
    .expect("the answered turn goes quiet and closes");
    assert!(
        answered_at.elapsed() >= Duration::from_secs(30),
        "the agent gets a full quiet window to act on the answer"
    );
    assert!(!is_running(state, session_id).await);
}

#[tokio::test(start_paused = true)]
async fn an_unprompted_turn_waiting_on_an_elicitation_does_not_go_quiet() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.start(&acp).expect("the stub is up");
    wake.elicit(&acp).expect("the stub is up");
    let elicitation_id = tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the daemon is still publishing");
            if let Event::ElicitationRequested(params) = event.event {
                return params.elicitation_id;
            }
        }
    })
    .await
    .expect("the elicitation is raised");

    stays_open_while_asked(&state, &session_id).await;

    handle_request(
        ClientRequest::RespondElicitation(RespondElicitationRequest {
            elicitation_id: elicitation_id.clone(),
            response: CreateElicitationResponse::new(ElicitationAction::Decline),
        }),
        &state,
    )
    .await
    .expect("the elicitation is still there to answer");

    closes_after_a_quiet_window(&state, &mut events, &session_id).await;
    let recorded = transcript(&state, &session_id).await;
    let answer = recorded.iter().find_map(|entry| match &entry.body {
        EntryBody::Elicitation(body) => body.response.clone(),
        _ => None,
    });
    assert_eq!(
        answer,
        Some(CreateElicitationResponse::new(ElicitationAction::Decline)),
        "the person's answer is the one recorded"
    );
}

#[tokio::test(start_paused = true)]
async fn an_ask_answered_inside_the_first_quiet_window_still_gets_a_full_one() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.start(&acp).expect("the stub is up");
    wake.ask_permission(&acp).expect("the stub is up");
    let permission_id = tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the daemon is still publishing");
            if let Event::PermissionRequested(params) = event.event {
                return params.permission_id;
            }
        }
    })
    .await
    .expect("the permission is raised");

    tokio::time::sleep(Duration::from_secs(29)).await;
    state
        .asks
        .permissions
        .answer(
            &permission_id,
            uniji_server::permission::selected("allow"),
            |_| {},
        )
        .expect("the permission is still there to answer");

    closes_after_a_quiet_window(&state, &mut events, &session_id).await;
}

#[tokio::test(start_paused = true)]
async fn an_unprompted_turn_waiting_on_a_permission_does_not_go_quiet() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.start(&acp).expect("the stub is up");
    wake.ask_permission(&acp).expect("the stub is up");
    let permission_id = tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the daemon is still publishing");
            if let Event::PermissionRequested(params) = event.event {
                return params.permission_id;
            }
        }
    })
    .await
    .expect("the permission is raised");

    stays_open_while_asked(&state, &session_id).await;

    state
        .asks
        .permissions
        .answer(
            &permission_id,
            uniji_server::permission::selected("allow"),
            |_| {},
        )
        .expect("the permission is still there to answer");

    closes_after_a_quiet_window(&state, &mut events, &session_id).await;
}

#[tokio::test]
async fn a_usage_update_reaches_clients_and_the_summary() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.start(&acp).expect("the stub is up");
    wake.end(&acp).expect("the stub is up");
    pushed(&mut events, "the usage reading", |event| {
        matches!(event, Event::SessionUsageChanged(params)
        if params.session_id == session_id
            && params.usage.used == 1
            && params.usage.size == 200_000)
    })
    .await;
    until("the session to read idle", async || {
        !is_running(&state, &session_id).await
    })
    .await;

    let listed = handle_request(
        ClientRequest::ListSessions(uniji_protocol::session::ListSessionsRequest::default()),
        &state,
    )
    .await
    .expect("lists");
    let sessions = serde_json::from_value::<uniji_protocol::session::ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions;
    let usage = sessions
        .iter()
        .find(|session| session.id == session_id)
        .and_then(|session| session.uniji.usage.clone())
        .expect("the summary carries the reading");
    assert_eq!((usage.used, usage.size), (1, 200_000));
    assert!(usage.measured_at > 0);
}

#[tokio::test]
async fn commands_announced_between_turns_reach_clients_and_the_next_open() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.commands(&acp, &["compact", "review"])
        .expect("the stub is up");
    pushed(&mut events, "the commands", |event| {
        matches!(event, Event::SessionCommandsChanged(params)
        if params.session_id == session_id
            && params.update.available_commands.iter().map(uniji_protocol::entry::v2::AvailableCommand::name).collect::<Vec<_>>()
                == ["compact", "review"])
    })
    .await;
    while let Ok(extra) = events.try_recv() {
        assert!(
            !matches!(extra.event, Event::SessionCommandsChanged(_)),
            "one announcement is one event"
        );
    }

    let opened = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.clone(),
            limit: None,
        }),
        &state,
    )
    .await
    .expect("the session is in the session list");
    let opened = serde_json::from_value::<OpenSessionResponse>(opened).expect("decodes");
    let names: Vec<_> = opened
        .available_commands
        .iter()
        .map(uniji_protocol::entry::v2::AvailableCommand::name)
        .collect();
    assert_eq!(names, ["compact", "review"]);
}

#[tokio::test]
async fn a_steer_the_agents_own_turn_cannot_take_ends_it_and_runs_as_a_prompt() {
    let steers = SteerLog::answering(SteerAnswer::PromptRequired);
    let (state, mut events, wake) = setup_steering(steers.clone());
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.start(&acp).expect("the stub is up");
    pushed(
        &mut events,
        "the unprompted output",
        |event| matches!(event, Event::TranscriptEntry(params) if params.session_id == session_id),
    )
    .await;

    let result = tokio::time::timeout(
        SOON,
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(session_id.clone(), "now").steering()),
            &state,
        ),
    )
    .await
    .expect("the steer is answered without waiting for the agent's own turn")
    .expect("the steer is served");
    assert!(result["messageId"].is_string(), "{result}");
    assert_eq!(
        steers.received().len(),
        1,
        "the agent was asked to steer first"
    );

    until("the steered prompt's turn to finish", async || {
        !is_running(&state, &session_id).await
    })
    .await;
    let entries = shape(&transcript(&state, &session_id).await);
    assert_eq!(
        entries[..3],
        [
            agent(0, UNPROMPTED_CHUNK),
            ended(0),
            (1, "user_message", "now".to_string()),
        ],
        "the agent's own turn ends, and the message opens the next, recorded once"
    );
}

#[tokio::test]
async fn a_steer_the_agents_own_turn_cannot_take_passes_the_prompt_behind_that_turn() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;
    wake.start(&acp).expect("the stub is up");
    pushed(
        &mut events,
        "the unprompted output",
        |event| matches!(event, Event::TranscriptEntry(params) if params.session_id == session_id),
    )
    .await;
    let sending = |request: PromptRequest| {
        let state = Arc::clone(&state);
        tokio::spawn(async move { handle_request(ClientRequest::Prompt(request), &state).await })
    };
    let behind = sending(PromptRequest::text(session_id.clone(), "behind"));
    tokio::time::sleep(Duration::from_millis(50)).await;

    let steer = sending(PromptRequest::text(session_id.clone(), "now").steering());

    for answering in [steer, behind] {
        tokio::time::timeout(SOON, answering)
            .await
            .expect("answered in time")
            .expect("joins")
            .expect("it runs");
    }
    let said: Vec<String> = shape(&transcript(&state, &session_id).await)
        .into_iter()
        .filter(|(_, kind, _)| *kind == "user_message")
        .map(|(_, _, text)| text)
        .collect();
    assert_eq!(said, ["now", "behind"]);
}

fn state_update(state: &str) -> serde_json::Value {
    serde_json::json!({"sessionUpdate": "state_update", "state": state, "stopReason": "max_tokens"})
}

#[tokio::test]
async fn background_output_from_an_agent_that_reports_its_state_opens_no_turn() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.raw(&acp, &state_update("running"))
        .expect("the stub is up");
    wake.raw(
        &acp,
        &serde_json::json!({"sessionUpdate": "tool_call", "toolCallId": "bg", "title": "watch", "status": "in_progress"}),
    )
    .expect("the stub is up");
    wake.raw(&acp, &state_update("idle"))
        .expect("the stub is up");
    assert_eq!(next_turn_end(&mut events, &session_id).await, "max_tokens");
    wake.raw(
        &acp,
        &serde_json::json!({"sessionUpdate": "tool_call_update", "toolCallId": "bg", "status": "completed"}),
    )
    .expect("the stub is up");
    wake.raw(
        &acp,
        &serde_json::json!({"sessionUpdate": "tool_call", "toolCallId": "new", "title": "later", "status": "in_progress"}),
    )
    .expect("the stub is up");
    wake.commands(&acp, &["after"]).expect("the stub is up");
    pushed(&mut events, "the update sent after the background output", |event| {
        matches!(event, Event::SessionCommandsChanged(params) if params.session_id == session_id)
    })
    .await;

    assert!(
        !is_running(&state, &session_id).await,
        "background output while the agent reads idle leaves the session idle"
    );
    let calls: Vec<_> = transcript(&state, &session_id)
        .await
        .into_iter()
        .filter_map(|entry| match entry.body {
            EntryBody::ToolCallUpdate(call) => Some(call),
            _ => None,
        })
        .collect();
    assert_eq!(
        calls.len(),
        1,
        "a call first announced while idle opens no transcript turn: {calls:?}"
    );
    assert_eq!(
        serde_json::to_value(&calls[0]).expect("encodes")["status"],
        "completed",
        "the held call is settled by its background update"
    );
    let shape = shape(&transcript(&state, &session_id).await);
    assert_eq!(
        shape.last().map(|(_, kind, _)| *kind),
        Some("_sh.uniji/turn_end"),
        "the transcript still ends on the turn's end: {shape:?}"
    );
}

#[tokio::test]
async fn an_agents_own_turn_that_reports_error_ends_failed() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.raw(&acp, &state_update("running"))
        .expect("the stub is up");
    started_unprompted(&mut events, &wake, &acp, &session_id).await;
    wake.raw(
        &acp,
        &serde_json::json!({"sessionUpdate": "state_update", "state": "idle", "stopReason": "error",
            "error": {"code": -32000, "message": "Authentication required"}}),
    )
    .expect("the stub is up");
    next_turn_end(&mut events, &session_id).await;
    let failed = transcript(&state, &session_id)
        .await
        .into_iter()
        .any(|entry| {
            matches!(&entry.body, EntryBody::Error(error)
            if error.message.contains("Authentication required")
                && error.code.as_deref() == Some("-32000"))
        });
    assert!(
        failed,
        "the reported failure keeps the agent's code and message"
    );
}

#[tokio::test]
async fn an_agents_running_and_idle_open_and_end_its_own_turn() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.raw(&acp, &state_update("running"))
        .expect("the stub is up");
    until("the session to read busy", async || {
        is_running(&state, &session_id).await
    })
    .await;
    started_unprompted(&mut events, &wake, &acp, &session_id).await;

    wake.raw(&acp, &state_update("idle"))
        .expect("the stub is up");
    assert_eq!(next_turn_end(&mut events, &session_id).await, "max_tokens");
    until("the session to read idle", async || {
        !is_running(&state, &session_id).await
    })
    .await;
    assert_eq!(
        shape(&transcript(&state, &session_id).await),
        [agent(0, UNPROMPTED_CHUNK), ended_as(0, "max_tokens")],
        "the turn ends with the stop reason the agent reported, and no state is recorded"
    );
}

fn compaction_opened(id: &str) -> SessionUpdate {
    SessionUpdate::CompactionUpdate(CompactionUpdate::new(
        id.to_string(),
        CompactionStatus::InProgress,
    ))
}

fn compaction_completed(id: &str) -> SessionUpdate {
    SessionUpdate::CompactionUpdate(CompactionUpdate::new(
        id.to_string(),
        CompactionStatus::Completed,
    ))
}

fn compaction_summary(id: &str, text: &str) -> SessionUpdate {
    SessionUpdate::CompactionSummaryChunk(CompactionSummaryChunk::new(
        id.to_string(),
        text.to_string().into(),
    ))
}

fn compactions(entries: &[TranscriptEntry]) -> Vec<(u64, serde_json::Value)> {
    entries
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::CompactionUpdate(_)))
        .map(|entry| {
            (
                entry.turn,
                serde_json::to_value(&entry.body).expect("encodes"),
            )
        })
        .collect()
}

async fn unread_since(state: &Arc<SharedState>, session_id: &str) -> Option<u64> {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .expect("the session is in the session list")
        .unread_since
}

async fn compaction_pushed(events: &mut Receiver<SequencedEvent>, session_id: &str) {
    pushed(events, "the compaction", |event| {
        matches!(event, Event::TranscriptEntry(params)
        if params.session_id == session_id
            && matches!(params.entry.body, EntryBody::CompactionUpdate(_)))
    })
    .await;
}

/// claude-agent-acp compacts on its own an hour after the last request, silent
/// for longer than `UNPROMPTED_QUIET` between its start and its end.
// docs/protocol/prompt-turn.md § A turn the agent starts on its own
#[tokio::test(start_paused = true)]
async fn a_compaction_between_turns_is_one_quiet_turn_of_its_own() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.say(&acp, compaction_opened("cmp_1"))
        .expect("the stub is up");
    compaction_pushed(&mut events, &session_id).await;
    assert!(
        is_running(&state, &session_id).await,
        "the session reads busy while the agent compacts"
    );

    tokio::time::sleep(UNPROMPTED_QUIET * 3).await;
    assert!(
        is_running(&state, &session_id).await,
        "a compaction in progress has not gone quiet"
    );
    wake.say(&acp, compaction_summary("cmp_1", "Kept the plan."))
        .expect("the stub is up");
    wake.say(&acp, compaction_completed("cmp_1"))
        .expect("the stub is up");
    assert_eq!(next_turn_end(&mut events, &session_id).await, "end_turn");
    until("the session to read idle", async || {
        !is_running(&state, &session_id).await
    })
    .await;

    let entries = transcript(&state, &session_id).await;
    assert_eq!(
        compactions(&entries),
        [(
            0,
            serde_json::json!({
                "sessionUpdate": "compaction_update", "compactionId": "cmp_1",
                "status": "completed",
                "summary": [{"type": "text", "text": "Kept the plan."}]
            })
        )],
        "one entry, completed with its summary"
    );
    assert_eq!(shape(&entries).last(), Some(&ended(0)));
    assert_eq!(entries.len(), 2, "the compaction and its turn end alone");
    assert_eq!(
        unread_since(&state, &session_id).await,
        None,
        "an idle compaction is not the agent finishing work for the person"
    );
}

#[tokio::test(start_paused = true)]
async fn a_prompt_sent_during_an_idle_compaction_runs_after_it() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.say(&acp, compaction_opened("cmp_1"))
        .expect("the stub is up");
    compaction_pushed(&mut events, &session_id).await;
    let later = {
        let state = state.clone();
        let params = PromptRequest::text(session_id.clone(), "later".to_string());
        tokio::spawn(async move { handle_request(ClientRequest::Prompt(params), &state).await })
    };
    tokio::time::sleep(UNPROMPTED_QUIET * 3).await;
    assert!(
        !transcript(&state, &session_id)
            .await
            .iter()
            .any(|entry| matches!(&entry.body, EntryBody::UserMessage(_))),
        "the prompt waits behind the compaction"
    );

    wake.say(&acp, compaction_completed("cmp_1"))
        .expect("the stub is up");
    tokio::time::timeout(SOON, later)
        .await
        .expect("the prompt is answered once handed over")
        .expect("the request task does not panic")
        .expect("the prompt is accepted");
    until("the prompted turn to finish", async || {
        transcript(&state, &session_id)
            .await
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
            .count()
            == 2
            && !is_running(&state, &session_id).await
    })
    .await;

    let entries = shape(&transcript(&state, &session_id).await);
    let user = entries
        .iter()
        .position(|(_, kind, _)| *kind == "user_message")
        .expect("the prompt was recorded");
    assert_eq!(
        entries[..user]
            .iter()
            .map(|(turn, kind, _)| (*turn, *kind))
            .collect::<Vec<_>>(),
        [(0, "compaction_update"), (0, "_sh.uniji/turn_end")],
        "the compaction ends before the prompt's turn opens"
    );
    assert_eq!(entries[user], (1, "user_message", "later".to_string()));
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_idle_compaction_that_goes_quiet_ends_cancelled() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.say(&acp, compaction_opened("cmp_1"))
        .expect("the stub is up");
    compaction_pushed(&mut events, &session_id).await;
    tokio::time::sleep(UNPROMPTED_QUIET * 2).await;
    cancel(&state, &session_id).await;

    assert_eq!(next_turn_end(&mut events, &session_id).await, "cancelled");
    assert!(!is_running(&state, &session_id).await);
}

#[tokio::test]
async fn a_late_end_of_an_earlier_compaction_leaves_the_running_one_open() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.say(&acp, compaction_opened("cmp_1"))
        .expect("the stub is up");
    wake.say(&acp, compaction_completed("cmp_1"))
        .expect("the stub is up");
    assert_eq!(next_turn_end(&mut events, &session_id).await, "end_turn");

    wake.say(&acp, compaction_opened("cmp_2"))
        .expect("the stub is up");
    wake.say(&acp, compaction_completed("cmp_1"))
        .expect("the stub is up");
    wake.say(&acp, compaction_summary("cmp_2", "marker"))
        .expect("the stub is up");
    until("the second compaction's summary to land", async || {
        compactions(&transcript(&state, &session_id).await)
            .iter()
            .any(|(_, body)| body["compactionId"] == "cmp_2" && body.get("summary").is_some())
    })
    .await;
    assert!(
        is_running(&state, &session_id).await,
        "only the compaction that opened the turn ends it"
    );
    wake.say(&acp, compaction_completed("cmp_2"))
        .expect("the stub is up");
    assert_eq!(next_turn_end(&mut events, &session_id).await, "end_turn");
}

#[tokio::test]
async fn agent_output_during_an_idle_compaction_makes_it_an_ordinary_turn() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.say(&acp, compaction_opened("cmp_1"))
        .expect("the stub is up");
    wake.start(&acp).expect("the stub is up");
    wake.say(&acp, compaction_completed("cmp_1"))
        .expect("the stub is up");
    until("the compaction to complete", async || {
        compactions(&transcript(&state, &session_id).await)
            .first()
            .is_some_and(|(_, body)| body["status"] == "completed")
    })
    .await;
    assert!(
        is_running(&state, &session_id).await,
        "a turn the agent spoke in ends as its own turns do, not with the compaction"
    );
    wake.end(&acp).expect("the stub is up");
    assert_eq!(next_turn_end(&mut events, &session_id).await, "end_turn");
    until("the session to read idle", async || {
        !is_running(&state, &session_id).await
    })
    .await;
    assert!(
        unread_since(&state, &session_id).await.is_some(),
        "the agent said something, so the turn is unread"
    );
}

#[tokio::test]
async fn a_late_update_to_a_closed_compaction_amends_it_without_a_turn() {
    let (state, mut events, wake) = setup();
    let session_id = new_session(&state).await;
    let acp = acp_session_id(&state, &session_id).await;

    wake.say(&acp, compaction_opened("cmp_1"))
        .expect("the stub is up");
    wake.say(&acp, compaction_completed("cmp_1"))
        .expect("the stub is up");
    assert_eq!(next_turn_end(&mut events, &session_id).await, "end_turn");

    wake.say(&acp, compaction_summary("cmp_1", "Kept the plan."))
        .expect("the stub is up");
    until("the summary to land", async || {
        compactions(&transcript(&state, &session_id).await)
            .first()
            .is_some_and(|(_, body)| body.get("summary").is_some())
    })
    .await;
    let entries = transcript(&state, &session_id).await;
    assert_eq!(entries.len(), 2, "no second turn opens for it");
    assert!(!is_running(&state, &session_id).await);
}
