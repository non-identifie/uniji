//! A turn that launched a background sub-agent ends at its result, the way
//! claude-agent-acp ends it for a client declaring AIR's `backgroundSubagents`.
//! An adapter that does not report the sub-agent as a child session keeps its
//! Agent call, and the sub-agent's later work still lands after it, as its own
//! calls, live and on reload.

use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol::v1::schema::{
    SessionUpdate, ToolCall, ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields,
};
use serde_json::{Map, Value, json};
use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::restore::restore;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{CancelLog, Gate, PromptLog, Wake, waking_stub_runner};
use uniji_protocol::entry::TranscriptEntry;
use uniji_protocol::{
    event::Event,
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse, SessionId,
    },
};

const HANG_GUARD: Duration = Duration::from_secs(120);
const AGENT_CALL: &str = "call_agent";
const CHILD_CALL: &str = "call_child";

fn claude_code(meta: &Value) -> Map<String, Value> {
    json!({"claudeCode": meta})
        .as_object()
        .cloned()
        .unwrap_or_default()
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

fn call(entries: &[TranscriptEntry], id: &str) -> Option<Value> {
    entries.iter().find_map(|entry| {
        let body = serde_json::to_value(&entry.body).ok()?;
        (body["toolCallId"] == id).then_some(body)
    })
}

fn position(entries: &[TranscriptEntry], id: &str) -> Option<usize> {
    entries.iter().position(|entry| {
        serde_json::to_value(&entry.body).is_ok_and(|body| body["toolCallId"] == id)
    })
}

fn child_follows_its_agent_call(entries: &[TranscriptEntry]) -> bool {
    matches!(
        (position(entries, AGENT_CALL), position(entries, CHILD_CALL)),
        (Some(agent), Some(child)) if agent < child
    )
}

async fn is_running(state: &Arc<SharedState>, session_id: &str) -> bool {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.turn.as_ref())
        .is_some_and(TurnControl::is_running)
}

async fn background(state: &Arc<SharedState>, session_id: &str) -> Option<u32> {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.async_tasks.background())
}

async fn until(what: &str, mut ready: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(HANG_GUARD, async {
        while !ready().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

async fn child_pushed(events: &mut Receiver<SequencedEvent>, session_id: &str) -> Value {
    tokio::time::timeout(HANG_GUARD, async {
        loop {
            let event = events.recv().await.expect("the daemon is still publishing");
            if let Event::TranscriptEntry(params) = &event.event
                && params.session_id == session_id
                && let Ok(body) = serde_json::to_value(&params.entry.body)
                && body["toolCallId"] == CHILD_CALL
            {
                return body;
            }
        }
    })
    .await
    .expect("the sub-agent's call is pushed live")
}

async fn restored_transcript(dir: &std::path::Path, session_id: &str) -> Vec<TranscriptEntry> {
    let restored = restore(dir).await;
    let session = restored
        .sessions
        .get(session_id)
        .expect("the session restores");
    session.transcript.lock().await.clone()
}

fn ended(call: &'static str) -> ToolCallUpdate {
    ToolCallUpdate::new(
        call,
        ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
    )
}

#[tokio::test]
async fn a_turn_ends_at_its_result_while_its_background_sub_agent_runs_on() {
    let dir = tempfile::tempdir().expect("temp dir");
    let gate = Gate::closed();
    let wake = Wake::new();
    let runner = waking_stub_runner(
        "stub",
        Some(gate.clone()),
        CancelLog::new(),
        wake.clone(),
        PromptLog::new(),
        None,
    );
    let (state, mut events) = uniji_daemon::testing::harness_at(
        dir.path().to_path_buf(),
        vec![("stub".to_string(), runner)],
    );
    let (session_id, acp) = new_session(&state).await;

    let prompt = {
        let state = state.clone();
        let params = PromptRequest::text(session_id.clone(), "research this".to_string());
        tokio::spawn(async move { handle_request(ClientRequest::Prompt(params), &state).await })
    };
    until("the turn to start", async || {
        is_running(&state, &session_id).await
    })
    .await;

    wake.say(
        &acp,
        SessionUpdate::ToolCall(
            ToolCall::new(AGENT_CALL, "Research").meta(claude_code(&json!({"toolName": "Agent"}))),
        ),
    )
    .expect("the stub is up");
    wake.say(&acp, SessionUpdate::ToolCallUpdate(ended(AGENT_CALL)))
        .expect("the stub is up");
    until("the Agent call to end inside the turn", async || {
        call(&transcript(&state, &session_id).await, AGENT_CALL)
            .is_some_and(|body| body["status"] == "completed")
    })
    .await;
    gate.open();
    tokio::time::timeout(HANG_GUARD, prompt)
        .await
        .expect("the turn ends at its result, the sub-agent still running")
        .expect("the request task does not panic")
        .expect("the prompt is accepted");
    until("the turn to end", async || {
        !is_running(&state, &session_id).await
    })
    .await;

    wake.say(
        &acp,
        SessionUpdate::ToolCall(ToolCall::new(CHILD_CALL, "Read notes.md").meta(claude_code(
            &json!({"toolName": "Read", "parentToolUseId": AGENT_CALL}),
        ))),
    )
    .expect("the stub is up");
    let live = child_pushed(&mut events, &session_id).await;
    assert_eq!(live["title"], "Read notes.md");

    wake.say(
        &acp,
        SessionUpdate::ToolCallUpdate(
            ended(CHILD_CALL).meta(claude_code(&json!({"parentToolUseId": AGENT_CALL}))),
        ),
    )
    .expect("the stub is up");
    until("the sub-agent's call to end", async || {
        call(&transcript(&state, &session_id).await, CHILD_CALL)
            .is_some_and(|body| body["status"] == "completed")
    })
    .await;
    assert_eq!(
        background(&state, &session_id).await,
        None,
        "a sub-agent not reported as a child session has no end to count it by"
    );

    let opened = transcript(&state, &session_id).await;
    assert!(child_follows_its_agent_call(&opened));
    assert_eq!(
        call(&opened, AGENT_CALL).map(|body| body["status"].clone()),
        Some(json!("completed"))
    );

    let reloaded = restored_transcript(dir.path(), &session_id).await;
    assert!(child_follows_its_agent_call(&reloaded));
    assert_eq!(
        call(&reloaded, CHILD_CALL).map(|body| body["status"].clone()),
        Some(json!("completed"))
    );
}
