//! An adapter's background shell, read through AIR's `asyncTasks`, holds an
//! idle session in background work and its call in progress until it ends.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol::v1::schema::{
    CompactionStatus, CompactionUpdate, SessionUpdate, ToolCall, ToolCallStatus, ToolCallUpdate,
    ToolCallUpdateFields,
};
use serde_json::{Value, json};
use tokio::sync::broadcast::Receiver;
use uniji_daemon::air_tasks::StopRequest;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{CancelLog, Gate, PromptLog, Wake, waking_stub_runner};
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::{
    RpcError, error_code,
    event::Event,
    prompt::{CancelToolCallRequest, PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse, SessionId,
    },
};

const SOON: Duration = Duration::from_secs(20);
const CALL: &str = "call_bg";
const TASK: &str = "task_bg";

fn setup() -> (Arc<SharedState>, Receiver<SequencedEvent>, Wake) {
    setup_gated(None)
}

fn setup_gated(gate: Option<Gate>) -> (Arc<SharedState>, Receiver<SequencedEvent>, Wake) {
    let wake = Wake::new();
    let (state, events) = uniji_daemon::testing::harness(vec![(
        "stub".to_string(),
        waking_stub_runner(
            "stub",
            gate,
            CancelLog::new(),
            wake.clone(),
            PromptLog::new(),
            None,
        ),
    )]);
    (state, events, wake)
}

async fn new_session(state: &Arc<SharedState>) -> (SessionId, String) {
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
    let session_id = serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string();
    let acp = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .and_then(|entry| entry.acp_session_id.clone())
        .expect("a minted session is bound");
    (session_id, acp)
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

async fn call_status(state: &Arc<SharedState>, session_id: &str) -> Option<String> {
    transcript(state, session_id)
        .await
        .iter()
        .find_map(|entry| {
            let body = serde_json::to_value(&entry.body).ok()?;
            (body["toolCallId"] == CALL).then(|| body["status"].as_str().unwrap_or("").to_string())
        })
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

async fn background_pushed(
    events: &mut Receiver<SequencedEvent>,
    session_id: &str,
    wanted: Option<u32>,
) {
    tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the daemon is still publishing");
            if let Event::SessionChanged(params) = &event.event
                && params.session.id == session_id
                && params.session.uniji.background == wanted
            {
                return;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for background {wanted:?} to be pushed"));
}

async fn counts_pushed(
    events: &mut Receiver<SequencedEvent>,
    session_id: &str,
    background: Option<u32>,
    paused: Option<u32>,
) {
    tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the daemon is still publishing");
            if let Event::SessionChanged(params) = &event.event
                && params.session.id == session_id
                && params.session.uniji.background == background
                && params.session.uniji.background_paused == paused
            {
                return;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {background:?}, {paused:?} paused"));
}

fn task_state(state: &str) -> Value {
    json!({"sessionUpdate": "async_task_state_update", "asyncTaskId": TASK, "state": state})
}

#[tokio::test]
async fn an_idle_session_with_a_running_task_reads_as_background_work() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = new_session(&state).await;

    wake.say(
        &acp,
        SessionUpdate::ToolCall(ToolCall::new(CALL, "sleep 60 &")),
    )
    .expect("the stub is up");
    wake.raw(
        &acp,
        &json!({
            "sessionUpdate": "async_task_spawned", "asyncTaskId": TASK, "name": "sleep 60",
            "taskType": "shell", "description": "", "showInTranscript": false,
            "canStop": true, "toolCallId": CALL,
        }),
    )
    .expect("the stub is up");
    background_pushed(&mut events, &session_id, Some(1)).await;

    wake.say(
        &acp,
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            CALL,
            ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
        )),
    )
    .expect("the stub is up");
    wake.end(&acp).expect("the stub is up");
    until("the detached call to read in progress", async || {
        call_status(&state, &session_id).await.as_deref() == Some("in_progress")
    })
    .await;

    wake.raw(&acp, &task_state("paused"))
        .expect("the stub is up");
    counts_pushed(&mut events, &session_id, Some(1), Some(1)).await;
    until("the call to read paused", async || {
        call_status(&state, &session_id).await.as_deref() == Some("paused")
    })
    .await;
    wake.raw(&acp, &task_state("running"))
        .expect("the stub is up");
    counts_pushed(&mut events, &session_id, Some(1), None).await;
    until("the resumed call to read in progress", async || {
        call_status(&state, &session_id).await.as_deref() == Some("in_progress")
    })
    .await;

    wake.raw(&acp, &task_state("completed"))
        .expect("the stub is up");
    background_pushed(&mut events, &session_id, None).await;
    until("the call to end with its task", async || {
        call_status(&state, &session_id).await.as_deref() == Some("completed")
    })
    .await;

    let kinds: Vec<&str> = transcript(&state, &session_id)
        .await
        .iter()
        .map(|entry| entry.body.session_update())
        .collect();
    assert!(
        !kinds.contains(&"_sh.uniji/unknown"),
        "no async task update is kept as unknown: {kinds:?}"
    );
}

#[tokio::test]
async fn an_archived_session_leaves_no_background_work() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = new_session(&state).await;
    wake.raw(
        &acp,
        &json!({
            "sessionUpdate": "async_task_spawned", "asyncTaskId": TASK, "name": "sleep 60",
            "taskType": "shell", "description": "", "showInTranscript": false, "canStop": true,
        }),
    )
    .expect("the stub is up");
    background_pushed(&mut events, &session_id, Some(1)).await;

    handle_request(
        ClientRequest::Archive(uniji_protocol::session::ArchiveSessionRequest::new(
            session_id.clone(),
        )),
        &state,
    )
    .await
    .expect("the session closes");
    background_pushed(&mut events, &session_id, None).await;
}

#[tokio::test]
async fn a_closed_session_leaves_no_background_work_though_it_stays_listed() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = new_session(&state).await;
    wake.raw(
        &acp,
        &json!({
            "sessionUpdate": "async_task_spawned", "asyncTaskId": TASK, "name": "sleep 60",
            "taskType": "shell", "description": "", "showInTranscript": false, "canStop": true,
        }),
    )
    .expect("the stub is up");
    background_pushed(&mut events, &session_id, Some(1)).await;

    handle_request(
        ClientRequest::Close(uniji_protocol::session::CloseSessionRequest::new(
            session_id.clone(),
        )),
        &state,
    )
    .await
    .expect("the session closes");
    background_pushed(&mut events, &session_id, None).await;
}

async fn call_body(state: &Arc<SharedState>, session_id: &str) -> Value {
    transcript(state, session_id)
        .await
        .iter()
        .find_map(|entry| {
            let body = serde_json::to_value(&entry.body).ok()?;
            (body["toolCallId"] == CALL).then_some(body)
        })
        .expect("the call is held")
}

async fn cancel_call(state: &Arc<SharedState>, session_id: &str) -> Result<Value, RpcError> {
    handle_request(
        ClientRequest::CancelToolCall(CancelToolCallRequest::new(
            session_id.to_string(),
            CALL.to_string(),
        )),
        state,
    )
    .await
}

async fn start_task(
    state: &Arc<SharedState>,
    events: &mut Receiver<SequencedEvent>,
    wake: &Wake,
    can_stop: bool,
) -> (SessionId, String) {
    let (session_id, acp) = new_session(state).await;
    wake.say(
        &acp,
        SessionUpdate::ToolCall(ToolCall::new(CALL, "sleep 60 &")),
    )
    .expect("the stub is up");
    until("the call to be held", async || {
        call_status(state, &session_id).await.is_some()
    })
    .await;
    wake.raw(
        &acp,
        &json!({
            "sessionUpdate": "async_task_spawned", "asyncTaskId": TASK, "name": "sleep 60",
            "taskType": "shell", "description": "", "showInTranscript": false,
            "canStop": can_stop, "toolCallId": CALL,
        }),
    )
    .expect("the stub is up");
    background_pushed(events, &session_id, Some(1)).await;
    (session_id, acp)
}

#[tokio::test]
async fn a_paused_call_says_so_and_a_cancel_stops_its_task() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = start_task(&state, &mut events, &wake, true).await;
    until("the call to advertise cancel", async || {
        call_body(&state, &session_id).await["capabilities"] == json!({"cancel": {}})
    })
    .await;

    wake.raw(&acp, &task_state("paused"))
        .expect("the stub is up");
    until("the call to read paused", async || {
        call_status(&state, &session_id).await.as_deref() == Some("paused")
    })
    .await;

    wake.say(
        &acp,
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            CALL,
            ToolCallUpdateFields::new()
                .title("detached")
                .status(ToolCallStatus::Completed),
        )),
    )
    .expect("the stub is up");
    until("the detach to fold", async || {
        call_body(&state, &session_id).await["title"] == "detached"
    })
    .await;
    assert_eq!(
        call_status(&state, &session_id).await.as_deref(),
        Some("paused")
    );

    cancel_call(&state, &session_id)
        .await
        .expect("the adapter took it");
    assert_eq!(
        wake.stops(),
        vec![StopRequest {
            session_id: acp.clone(),
            async_task_id: TASK.to_string(),
        }]
    );

    wake.raw(&acp, &task_state("stopped"))
        .expect("the stub is up");
    until("the call to end cancelled", async || {
        call_status(&state, &session_id).await.as_deref() == Some("cancelled")
    })
    .await;
    assert_eq!(
        call_body(&state, &session_id).await["capabilities"],
        Value::Null
    );

    let again = cancel_call(&state, &session_id)
        .await
        .expect_err("it ended");
    assert_eq!(again.code, error_code::INVALID_PARAMS);
    assert_eq!(wake.stops().len(), 1);
}

#[tokio::test]
async fn a_prompted_turns_call_pauses_and_cancels_while_the_turn_runs() {
    let gate = Gate::closed();
    let (state, mut events, wake) = setup_gated(Some(gate.clone()));
    let (session_id, acp) = new_session(&state).await;
    let prompted = tokio::spawn({
        let state = Arc::clone(&state);
        let request = PromptRequest::text(session_id.clone(), "run the suite");
        async move { handle_request(ClientRequest::Prompt(request), &state).await }
    });
    until("the turn to run", async || {
        is_running(&state, &session_id).await
    })
    .await;
    wake.say(
        &acp,
        SessionUpdate::ToolCall(ToolCall::new(CALL, "sleep 60")),
    )
    .expect("the stub is up");
    until("the call to be held", async || {
        call_status(&state, &session_id).await.is_some()
    })
    .await;
    wake.raw(
        &acp,
        &json!({
            "sessionUpdate": "async_task_spawned", "asyncTaskId": TASK, "name": "sleep 60",
            "taskType": "shell", "description": "", "showInTranscript": false,
            "canStop": true, "toolCallId": CALL,
        }),
    )
    .expect("the stub is up");
    background_pushed(&mut events, &session_id, Some(1)).await;
    wake.raw(&acp, &task_state("paused"))
        .expect("the stub is up");
    until("the call to read paused", async || {
        call_status(&state, &session_id).await.as_deref() == Some("paused")
    })
    .await;
    assert_eq!(
        call_body(&state, &session_id).await["capabilities"],
        json!({"cancel": {}})
    );
    assert_eq!(background_count(&state, &session_id).await, Some(1));

    cancel_call(&state, &session_id)
        .await
        .expect("the adapter took it");
    assert_eq!(wake.stops().len(), 1);
    assert!(is_running(&state, &session_id).await);

    wake.raw(&acp, &task_state("stopped"))
        .expect("the stub is up");
    until("the call to end cancelled", async || {
        call_status(&state, &session_id).await.as_deref() == Some("cancelled")
    })
    .await;
    assert!(is_running(&state, &session_id).await);
    gate.open();
    prompted
        .await
        .expect("the prompt task joins")
        .expect("the prompt is accepted");
}

async fn background_count(state: &Arc<SharedState>, session_id: &str) -> Option<u32> {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.async_tasks.background())
}

#[tokio::test]
async fn a_declined_stop_is_refused_and_can_be_retried() {
    let (state, mut events, wake) = setup();
    let (session_id, _acp) = start_task(&state, &mut events, &wake, true).await;

    wake.decline_stops(true);
    let declined = cancel_call(&state, &session_id)
        .await
        .expect_err("declined");
    assert_eq!(declined.code, error_code::INVALID_PARAMS);

    wake.decline_stops(false);
    cancel_call(&state, &session_id)
        .await
        .expect("the claim was released");
    assert_eq!(wake.stops().len(), 2);
}

#[tokio::test]
async fn a_task_that_cannot_stop_never_reaches_the_adapter() {
    let (state, mut events, wake) = setup();
    let (session_id, _acp) = start_task(&state, &mut events, &wake, false).await;

    let refused = cancel_call(&state, &session_id).await.expect_err("refused");
    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(wake.stops(), Vec::<StopRequest>::new());
    assert!(
        call_body(&state, &session_id)
            .await
            .get("capabilities")
            .is_none()
    );
}

#[tokio::test]
async fn cancelling_a_call_on_an_unknown_session_is_refused() {
    let (state, _events, _wake) = setup();
    let refused = cancel_call(&state, "ghost").await.expect_err("refused");
    assert_eq!(refused, RpcError::unknown_session("ghost"));
}

#[tokio::test]
async fn a_closed_session_ends_its_paused_call_and_its_capability() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = start_task(&state, &mut events, &wake, true).await;
    wake.raw(&acp, &task_state("paused"))
        .expect("the stub is up");
    until("the call to read paused", async || {
        call_status(&state, &session_id).await.as_deref() == Some("paused")
    })
    .await;

    handle_request(
        ClientRequest::Archive(uniji_protocol::session::ArchiveSessionRequest::new(
            session_id.clone(),
        )),
        &state,
    )
    .await
    .expect("the session closes");

    let call = call_body(&state, &session_id).await;
    assert_eq!(call["status"], "cancelled");
    assert_eq!(call["capabilities"], Value::Null);
    assert!(call.get("capabilities").is_some());
}

#[tokio::test]
async fn a_detach_after_a_stop_leaves_the_call_cancelled() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = start_task(&state, &mut events, &wake, true).await;
    cancel_call(&state, &session_id)
        .await
        .expect("the adapter took it");
    wake.raw(&acp, &task_state("stopped"))
        .expect("the stub is up");
    until("the call to end cancelled", async || {
        call_status(&state, &session_id).await.as_deref() == Some("cancelled")
    })
    .await;

    wake.say(
        &acp,
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            CALL,
            ToolCallUpdateFields::new()
                .title("detached")
                .status(ToolCallStatus::Completed),
        )),
    )
    .expect("the stub is up");
    until("the detach to fold", async || {
        call_body(&state, &session_id).await["title"] == "detached"
    })
    .await;
    assert_eq!(
        call_status(&state, &session_id).await.as_deref(),
        Some("cancelled")
    );
}

async fn terminal(state: &Arc<SharedState>, session_id: &str) -> Option<Value> {
    transcript(state, session_id)
        .await
        .iter()
        .find_map(|entry| {
            let body = serde_json::to_value(&entry.body).ok()?;
            (body["sessionUpdate"] == "terminal_update" && body["terminalId"] == CALL)
                .then_some(body)
        })
}

fn output_of(terminal: &Value) -> String {
    let data = terminal["output"]["data"].as_str().unwrap_or("");
    let bytes = data_encoding::BASE64
        .decode(data.as_bytes())
        .expect("base64 output");
    String::from_utf8(bytes).expect("utf-8 output")
}

async fn call_content(state: &Arc<SharedState>, session_id: &str) -> Value {
    transcript(state, session_id)
        .await
        .iter()
        .find_map(|entry| {
            let body = serde_json::to_value(&entry.body).ok()?;
            (body["sessionUpdate"] == "tool_call_update" && body["toolCallId"] == CALL)
                .then(|| body["content"].clone())
        })
        .unwrap_or(Value::Null)
}

#[tokio::test]
async fn a_background_shells_output_streams_into_its_calls_terminal_while_it_runs() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let output = dir.path().join("task_bg.output");
    std::fs::write(&output, "one\n").expect("the output file is written");
    let (state, _events, wake) = setup();
    let (session_id, acp) = new_session(&state).await;

    wake.say(
        &acp,
        SessionUpdate::ToolCall(ToolCall::new(CALL, "make watch")),
    )
    .expect("the stub is up");
    wake.raw(
        &acp,
        &json!({
            "sessionUpdate": "async_task_spawned", "asyncTaskId": TASK, "name": "make watch",
            "taskType": "shell", "description": "", "showInTranscript": false,
            "canStop": true, "toolCallId": CALL, "outputFilePath": output,
        }),
    )
    .expect("the stub is up");
    wake.say(
        &acp,
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            CALL,
            ToolCallUpdateFields::new()
                .status(ToolCallStatus::Completed)
                .content(vec![
                    "Command running in background with ID: task_bg".into(),
                ]),
        )),
    )
    .expect("the stub is up");
    wake.end(&acp).expect("the stub is up");

    until("the first output to reach the terminal", async || {
        terminal(&state, &session_id)
            .await
            .is_some_and(|terminal| output_of(&terminal) == "one\n")
    })
    .await;
    assert_eq!(
        call_status(&state, &session_id).await.as_deref(),
        Some("in_progress")
    );
    assert_eq!(
        call_content(&state, &session_id).await,
        json!([
            {"type": "content", "content": {"type": "text", "text": "Command running in background with ID: task_bg"}},
            {"type": "terminal", "terminalId": CALL},
        ]),
        "the Bash result keeps its text beside the terminal"
    );

    std::fs::write(&output, "one\ntwo\n").expect("the output file grows");
    until("the next output to reach the terminal", async || {
        terminal(&state, &session_id)
            .await
            .is_some_and(|terminal| output_of(&terminal) == "one\ntwo\n")
    })
    .await;

    wake.raw(&acp, &task_state("completed"))
        .expect("the stub is up");
    until("the terminal to exit with its task", async || {
        terminal(&state, &session_id)
            .await
            .is_some_and(|terminal| terminal["exitStatus"] == json!({}))
    })
    .await;
    assert_eq!(
        call_status(&state, &session_id).await.as_deref(),
        Some("completed")
    );
}

const CAP: usize = 1 << 20;
const CUT_MARK: &str = "[output cut at 1 MiB]\n";

async fn follow_output(state: &Arc<SharedState>, wake: &Wake, output: &Path) -> SessionId {
    let (session_id, acp) = new_session(state).await;
    wake.say(
        &acp,
        SessionUpdate::ToolCall(ToolCall::new(CALL, "make watch")),
    )
    .expect("the stub is up");
    wake.raw(
        &acp,
        &json!({
            "sessionUpdate": "async_task_spawned", "asyncTaskId": TASK, "name": "make watch",
            "taskType": "shell", "description": "", "showInTranscript": false,
            "canStop": true, "toolCallId": CALL, "outputFilePath": output,
        }),
    )
    .expect("the stub is up");
    session_id
}

async fn until_held(state: &Arc<SharedState>, session_id: &str, what: &str, wanted: &str) {
    until(what, async || {
        terminal(state, session_id)
            .await
            .is_some_and(|terminal| output_of(&terminal) == wanted)
    })
    .await;
}

#[tokio::test]
async fn a_background_shells_output_past_a_mebibyte_ends_with_one_line_saying_so() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let output = dir.path().join("task_bg.output");
    let first = "x".repeat(700 * 1024);
    std::fs::write(&output, &first).expect("the output file is written");
    let (state, _events, wake) = setup();
    let session_id = follow_output(&state, &wake, &output).await;
    until_held(&state, &session_id, "the first output", &first).await;

    std::fs::write(&output, first.repeat(2)).expect("the output file grows");
    let cut = format!("{}\n{CUT_MARK}", "x".repeat(CAP));
    until_held(&state, &session_id, "the cut output", &cut).await;

    let ended = format!("{}\n[exited with code 0]\n", first.repeat(2));
    std::fs::write(&output, ended).expect("the output file ends");
    let acp = state.sessions.lock().await[&session_id]
        .acp_session_id
        .clone()
        .expect("a bound session");
    wake.raw(&acp, &task_state("completed"))
        .expect("the stub is up");
    until("the terminal to exit with its task", async || {
        terminal(&state, &session_id)
            .await
            .is_some_and(|terminal| terminal["exitStatus"] == json!({}))
    })
    .await;
    let held = terminal(&state, &session_id).await.expect("a terminal");
    assert!(
        output_of(&held) == cut,
        "nothing follows the mark, and it is there once"
    );
}

#[tokio::test]
async fn a_background_shells_output_of_exactly_a_mebibyte_is_marked_once_more_follows() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let output = dir.path().join("task_bg.output");
    let full = "x\n".repeat(CAP / 2);
    std::fs::write(&output, &full).expect("the output file is written");
    let (state, _events, wake) = setup();
    let session_id = follow_output(&state, &wake, &output).await;
    until_held(&state, &session_id, "the whole output, unmarked", &full).await;

    std::fs::write(&output, format!("{full}more\n")).expect("the output file grows");
    let cut = format!("{full}{CUT_MARK}");
    until_held(&state, &session_id, "the mark", &cut).await;
}

async fn is_running(state: &Arc<SharedState>, session_id: &str) -> bool {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.turn.as_ref())
        .is_some_and(uniji_daemon::state::TurnControl::is_running)
}

async fn read_idle(state: &Arc<SharedState>, session_id: &str) {
    until("the session to read idle", async || {
        !is_running(state, session_id).await
    })
    .await;
}

fn reports(status: ToolCallStatus, title: &str) -> SessionUpdate {
    SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
        CALL,
        ToolCallUpdateFields::new().title(title).status(status),
    ))
}

async fn stopped_by_cancel(
    state: &Arc<SharedState>,
    events: &mut Receiver<SequencedEvent>,
    wake: &Wake,
) -> (SessionId, String) {
    let (session_id, acp) = start_task(state, events, wake, true).await;
    wake.end(&acp).expect("the stub is up");
    read_idle(state, &session_id).await;
    cancel_call(state, &session_id)
        .await
        .expect("the adapter took it");
    wake.raw(&acp, &task_state("stopped"))
        .expect("the stub is up");
    until("the call to end cancelled", async || {
        call_status(state, &session_id).await.as_deref() == Some("cancelled")
    })
    .await;
    background_pushed(events, &session_id, None).await;
    (session_id, acp)
}

fn pushed_running(events: &mut Receiver<SequencedEvent>, session_id: &str) -> bool {
    std::iter::from_fn(|| events.try_recv().ok()).any(|event| {
        matches!(&event.event, Event::SessionChanged(params)
            if params.session.id == session_id
                && *params.session.status() == uniji_protocol::session::SessionState::Running)
    })
}

#[tokio::test]
async fn codex_acps_failed_for_the_process_it_stopped_leaves_the_call_cancelled() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = stopped_by_cancel(&state, &mut events, &wake).await;

    wake.say(&acp, reports(ToolCallStatus::Failed, "exited"))
        .expect("the stub is up");
    until("the late update to fold", async || {
        call_body(&state, &session_id).await["title"] == "exited"
    })
    .await;
    assert_eq!(
        call_status(&state, &session_id).await.as_deref(),
        Some("cancelled")
    );
}

#[tokio::test]
async fn a_late_status_on_an_ended_tasks_call_opens_no_turn() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = stopped_by_cancel(&state, &mut events, &wake).await;
    let entries_before = transcript(&state, &session_id).await.len();

    wake.say(&acp, reports(ToolCallStatus::Failed, "exited"))
        .expect("the stub is up");
    until("the late update to fold", async || {
        call_body(&state, &session_id).await["title"] == "exited"
    })
    .await;
    assert!(!is_running(&state, &session_id).await);
    assert!(
        !pushed_running(&mut events, &session_id),
        "no unprompted turn is announced"
    );
    assert_eq!(
        transcript(&state, &session_id).await.len(),
        entries_before,
        "the late status amends the held call and records no turn"
    );
}

#[tokio::test]
async fn a_late_completion_after_a_natural_end_opens_no_turn() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = start_task(&state, &mut events, &wake, true).await;
    wake.end(&acp).expect("the stub is up");
    read_idle(&state, &session_id).await;
    wake.raw(&acp, &task_state("completed"))
        .expect("the stub is up");
    background_pushed(&mut events, &session_id, None).await;

    wake.say(&acp, reports(ToolCallStatus::Completed, "done"))
        .expect("the stub is up");
    until("the late update to fold", async || {
        call_body(&state, &session_id).await["title"] == "done"
    })
    .await;
    assert!(!is_running(&state, &session_id).await);
    assert!(!pushed_running(&mut events, &session_id));
}

#[tokio::test]
async fn a_late_completion_during_an_idle_compaction_leaves_it_upkeep() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = start_task(&state, &mut events, &wake, true).await;
    wake.end(&acp).expect("the stub is up");
    read_idle(&state, &session_id).await;
    wake.raw(&acp, &task_state("completed"))
        .expect("the stub is up");
    background_pushed(&mut events, &session_id, None).await;
    state
        .sessions
        .lock()
        .await
        .get_mut(&session_id)
        .expect("the session")
        .unread_since = None;

    wake.say(
        &acp,
        SessionUpdate::CompactionUpdate(CompactionUpdate::new(
            "cmp_1",
            CompactionStatus::InProgress,
        )),
    )
    .expect("the stub is up");
    wake.say(&acp, reports(ToolCallStatus::Completed, "done"))
        .expect("the stub is up");
    wake.say(
        &acp,
        SessionUpdate::CompactionUpdate(CompactionUpdate::new(
            "cmp_1",
            CompactionStatus::Completed,
        )),
    )
    .expect("the stub is up");
    until("the late update to fold", async || {
        call_body(&state, &session_id).await["title"] == "done"
    })
    .await;
    read_idle(&state, &session_id).await;
    assert_eq!(
        state.sessions.lock().await[&session_id].unread_since,
        None,
        "the adapter settling an ended task is not the agent at work"
    );
}

#[tokio::test]
async fn the_agent_waking_after_its_task_ended_still_opens_a_turn() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = stopped_by_cancel(&state, &mut events, &wake).await;
    wake.say(&acp, reports(ToolCallStatus::Failed, "exited"))
        .expect("the stub is up");
    until("the late update to fold", async || {
        call_body(&state, &session_id).await["title"] == "exited"
    })
    .await;
    assert!(!is_running(&state, &session_id).await);

    wake.start(&acp).expect("the stub is up");
    until("the wake-up to open a turn", async || {
        is_running(&state, &session_id).await
    })
    .await;
    wake.end(&acp).expect("the stub is up");
    read_idle(&state, &session_id).await;
    assert_eq!(
        call_status(&state, &session_id).await.as_deref(),
        Some("cancelled")
    );
}

#[tokio::test]
async fn a_new_call_after_a_task_ended_still_opens_a_turn() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = stopped_by_cancel(&state, &mut events, &wake).await;

    wake.say(
        &acp,
        SessionUpdate::ToolCall(ToolCall::new("call_after", "a background sub-agent's call")),
    )
    .expect("the stub is up");
    until("the new call to open a turn", async || {
        is_running(&state, &session_id).await
    })
    .await;
}

#[tokio::test]
async fn an_unasked_stopped_still_corrects_to_failed_after_a_late_status() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = start_task(&state, &mut events, &wake, true).await;
    wake.raw(&acp, &task_state("stopped"))
        .expect("the stub is up");
    until("the unasked stop to read completed", async || {
        call_status(&state, &session_id).await.as_deref() == Some("completed")
    })
    .await;
    wake.say(&acp, reports(ToolCallStatus::Failed, "exited"))
        .expect("the stub is up");
    until("the late update to fold", async || {
        call_body(&state, &session_id).await["title"] == "exited"
    })
    .await;
    assert_eq!(
        call_status(&state, &session_id).await.as_deref(),
        Some("completed")
    );

    wake.raw(&acp, &task_state("failed"))
        .expect("the stub is up");
    until("the corrected end to reach the call", async || {
        call_status(&state, &session_id).await.as_deref() == Some("failed")
    })
    .await;
}

fn say_call(wake: &Wake, acp: &str, call: &str, status: ToolCallStatus) {
    wake.say(
        acp,
        SessionUpdate::ToolCall(ToolCall::new(call.to_string(), "sleep 60").status(status)),
    )
    .expect("the stub is up");
}

async fn statuses(state: &Arc<SharedState>, session_id: &str) -> Vec<(String, String)> {
    transcript(state, session_id)
        .await
        .iter()
        .filter_map(|entry| {
            let body = serde_json::to_value(&entry.body).ok()?;
            let call = body["toolCallId"].as_str()?.to_string();
            Some((call, body["status"].as_str().unwrap_or("").to_string()))
        })
        .collect()
}

/// The cancelled calls published up to the next turn end.
async fn cancelled_before_turn_end(events: &mut Receiver<SequencedEvent>) -> usize {
    tokio::time::timeout(SOON, async {
        let mut cancelled = 0;
        loop {
            match events.recv().await.expect("publishing").event {
                Event::TranscriptUpdate(update) => {
                    let patch = serde_json::to_value(&update.body).expect("encodes");
                    cancelled += usize::from(patch["status"] == "cancelled");
                }
                Event::TranscriptEntry(added)
                    if matches!(added.entry.body, EntryBody::TurnEnd(_)) =>
                {
                    return cancelled;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("the turn ends")
}

#[tokio::test]
async fn a_live_close_cancels_the_open_calls_before_the_turn_end() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = new_session(&state).await;
    say_call(&wake, &acp, "running", ToolCallStatus::InProgress);
    say_call(&wake, &acp, "waiting", ToolCallStatus::Pending);

    wake.end(&acp).expect("the stub is up");

    assert_eq!(cancelled_before_turn_end(&mut events).await, 2);
    assert_eq!(
        statuses(&state, &session_id).await,
        [
            ("running".to_string(), "cancelled".to_string()),
            ("waiting".to_string(), "cancelled".to_string()),
        ]
    );
}

#[tokio::test]
async fn a_live_close_leaves_the_calls_background_tasks_hold() {
    let (state, mut events, wake) = setup();
    let (session_id, acp) = new_session(&state).await;
    for (call, task) in [(CALL, TASK), ("call_paused", "task_paused")] {
        say_call(&wake, &acp, call, ToolCallStatus::InProgress);
        wake.raw(
            &acp,
            &json!({
                "sessionUpdate": "async_task_spawned", "asyncTaskId": task, "taskType": "shell",
                "canStop": true, "toolCallId": call,
            }),
        )
        .expect("the stub is up");
    }
    wake.raw(
        &acp,
        &json!({"sessionUpdate": "async_task_state_update", "asyncTaskId": "task_paused",
            "state": "paused"}),
    )
    .expect("the stub is up");
    counts_pushed(&mut events, &session_id, Some(2), Some(1)).await;

    wake.end(&acp).expect("the stub is up");

    assert_eq!(cancelled_before_turn_end(&mut events).await, 0);
    assert_eq!(
        statuses(&state, &session_id).await,
        [
            (CALL.to_string(), "in_progress".to_string()),
            ("call_paused".to_string(), "paused".to_string()),
        ]
    );
}
