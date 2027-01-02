//! A sub-agent an adapter reports through AIR's `nativeSubagentSessions` is
//! background work: one call on its root session, rebuilt by the daemon since the
//! adapter sends no Agent call, running and counted until the child ends. It is
//! also a session of its own, listed while it is live and read like any session.

use std::sync::Arc;
use std::time::Duration;

use crate::calls::{acp_session_id, allow, archive, new_session, until};
use agent_client_protocol::v1::schema::{
    ContentBlock, ContentChunk, SessionUpdate, TextContent, ToolCall, ToolKind,
};
use serde_json::{Map, Value, json};
use tokio::sync::broadcast::Receiver;
use tokio::task::JoinHandle;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{
    CancelLog, ELICITATION_CALL_ID, Gate, PromptLog, Wake, waking_stub_runner,
};
use uniji_protocol::entry::TranscriptEntry;
use uniji_protocol::{
    elicitation::{CreateElicitationResponse, ElicitationAction, RespondElicitationRequest},
    error_code,
    event::Event,
    prompt::CancelSessionNotification,
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        ArchiveSessionRequest, DismissAttentionRequest, ListSessionsRequest, ListSessionsResponse,
        OpenSessionRequest, OpenSessionResponse, SessionId, SessionInfo, SessionMark,
        SessionReferencesRequest, SessionReferencesResponse, SessionState, SetMarkRequest,
        SetParentRequest,
    },
    session_options::{SessionConfigOptionValue, SetSessionConfigOptionRequest},
};

const SOON: Duration = Duration::from_secs(10);
const CHILD: &str = "child-1";
const CHILD_CALL: &str = "subagent-child-1";

struct Root {
    state: Arc<SharedState>,
    events: Receiver<SequencedEvent>,
    wake: Wake,
    gate: Gate,
    cancels: CancelLog,
    session_id: SessionId,
    acp: String,
    dir: tempfile::TempDir,
}

type Prompted = JoinHandle<Result<Value, uniji_protocol::RpcError>>;

impl Root {
    async fn new() -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let gate = Gate::closed();
        let wake = Wake::new();
        let cancels = CancelLog::new();
        let runner = waking_stub_runner(
            "stub",
            Some(gate.clone()),
            cancels.clone(),
            wake.clone(),
            PromptLog::new(),
            None,
        );
        let (state, events) = uniji_daemon::testing::harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), runner)],
        );
        let session_id = new_session(&state).await;
        let acp = acp_session_id(&state, &session_id).await;
        Self {
            state,
            events,
            wake,
            gate,
            cancels,
            session_id,
            acp,
            dir,
        }
    }

    /// The id the daemon serves the child session `agent_id` under.
    fn child(&self, agent_id: &str) -> SessionId {
        let mut parts = self.session_id.splitn(3, ':');
        let (adapter, generation) = (
            parts.next().unwrap_or_default(),
            parts.next().unwrap_or_default(),
        );
        format!("{adapter}:{generation}:{agent_id}")
    }

    async fn open(
        &self,
        session_id: &str,
    ) -> Result<OpenSessionResponse, uniji_protocol::RpcError> {
        handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: session_id.to_string(),
                limit: None,
            }),
            &self.state,
        )
        .await
        .map(|result| serde_json::from_value(result).expect("decodes"))
    }

    async fn listed(&self, session_id: &str) -> Option<SessionInfo> {
        let result = handle_request(
            ClientRequest::ListSessions(ListSessionsRequest::default()),
            &self.state,
        )
        .await
        .expect("a session list");
        serde_json::from_value::<ListSessionsResponse>(result)
            .expect("decodes")
            .sessions
            .into_iter()
            .find(|session| session.id == session_id)
    }

    /// The next row pushed for `session_id` whose state is `wanted`.
    async fn pushed(&mut self, session_id: &str, wanted: SessionState) -> SessionInfo {
        tokio::time::timeout(SOON, async {
            loop {
                let event = self
                    .events
                    .recv()
                    .await
                    .expect("the daemon is still publishing");
                if let Event::SessionChanged(params) = event.event
                    && params.session.id == session_id
                    && params.session.uniji.state.as_ref() == Some(&wanted)
                {
                    return params.session;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {session_id} to be pushed {wanted:?}"))
    }

    async fn prompt(&self) -> Prompted {
        let state = self.state.clone();
        let params = PromptRequest::text(self.session_id.clone(), "research this".to_string());
        let prompted =
            tokio::spawn(
                async move { handle_request(ClientRequest::Prompt(params), &state).await },
            );
        until("the turn to start", async || self.is_running().await).await;
        prompted
    }

    async fn end_turn(&self, prompted: Prompted) {
        self.gate.open();
        tokio::time::timeout(SOON, prompted)
            .await
            .expect("the turn ends at its result")
            .expect("the request task does not panic")
            .expect("the prompt is accepted");
        until("the turn to end", async || !self.is_running().await).await;
    }

    async fn is_running(&self) -> bool {
        self.state
            .sessions
            .lock()
            .await
            .get(&self.session_id)
            .and_then(|entry| entry.turn.as_ref())
            .is_some_and(TurnControl::is_running)
    }

    fn raw(&self, update: &Value) {
        self.wake.raw(&self.acp, update).expect("the stub is up");
    }

    fn say(&self, session: &str, update: SessionUpdate) {
        self.wake.say(session, update).expect("the stub is up");
    }

    async fn steps(&self) -> Value {
        self.call(CHILD_CALL).await.unwrap_or_default()["_meta"]["sh.uniji/toolCall"]["steps"]
            .clone()
    }

    async fn transcript(&self) -> Vec<TranscriptEntry> {
        let result = handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: self.session_id.clone(),
                limit: None,
            }),
            &self.state,
        )
        .await
        .expect("the session is in the session list");
        serde_json::from_value::<OpenSessionResponse>(result)
            .expect("decodes")
            .transcript
    }

    async fn call(&self, id: &str) -> Option<Value> {
        self.transcript().await.iter().find_map(|entry| {
            let body = serde_json::to_value(&entry.body).ok()?;
            (body["toolCallId"] == id).then_some(body)
        })
    }

    async fn call_status(&self, id: &str) -> Option<String> {
        self.call(id)
            .await
            .and_then(|body| body["status"].as_str().map(str::to_string))
    }

    async fn background(&self) -> Option<u32> {
        self.state
            .sessions
            .lock()
            .await
            .get(&self.session_id)
            .and_then(|entry| entry.async_tasks.background())
    }

    async fn needs_user_pushed(&mut self, wanted: &str) {
        let session_id = self.session_id.clone();
        tokio::time::timeout(SOON, async {
            loop {
                let event = self
                    .events
                    .recv()
                    .await
                    .expect("the daemon is still publishing");
                if let Event::SessionChanged(params) = &event.event
                    && params.session.id == session_id
                    && params.session.uniji.needs_user.as_deref() == Some(wanted)
                {
                    return;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for needs_user {wanted} to be pushed"));
    }

    async fn background_pushed(&mut self, wanted: Option<u32>) {
        let session_id = self.session_id.clone();
        tokio::time::timeout(SOON, async {
            loop {
                let event = self
                    .events
                    .recv()
                    .await
                    .expect("the daemon is still publishing");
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
}

fn claude_code(meta: &Value) -> Map<String, Value> {
    json!({"claudeCode": meta})
        .as_object()
        .cloned()
        .unwrap_or_default()
}

fn bash(id: &str, command: &str) -> SessionUpdate {
    SessionUpdate::ToolCall(
        ToolCall::new(id.to_string(), command.to_string())
            .kind(ToolKind::Execute)
            .meta(claude_code(&json!({"toolName": "Bash"}))),
    )
}

fn message(id: &str, text: &str) -> SessionUpdate {
    SessionUpdate::AgentMessageChunk(
        ContentChunk::new(ContentBlock::Text(TextContent::new(text.to_string()))).message_id(
            agent_client_protocol::v1::schema::MessageId::new(id.to_string()),
        ),
    )
}

fn runs_on(id: &str, category_name: &str, value: &str, name: &str) -> SessionUpdate {
    serde_json::from_value(json!({
        "sessionUpdate": "config_option_update",
        "configOptions": [{
            "id": id, "name": category_name, "category": id, "type": "select",
            "currentValue": value, "options": [{"value": value, "name": name}],
        }],
    }))
    .expect("a config update")
}

fn spawned(child: &str, name: &str, task: &str) -> Value {
    json!({
        "sessionUpdate": "subagent_spawned", "subagentSessionId": child,
        "name": name, "task": task, "capabilities": {},
    })
}

fn spawned_asking(child: &str, prompt: &str, capabilities: &Value) -> Value {
    json!({
        "sessionUpdate": "subagent_spawned", "subagentSessionId": child,
        "name": "Explore", "task": "Map the parser", "prompt": prompt,
        "capabilities": capabilities,
    })
}

fn body(entry: &TranscriptEntry) -> Value {
    serde_json::to_value(&entry.body).unwrap_or_default()
}

fn ended(child: &str, state: &str) -> Value {
    json!({"sessionUpdate": "subagent_state_update", "subagentSessionId": child, "state": state})
}

#[tokio::test]
async fn a_sub_agent_runs_as_background_work_on_its_call() {
    let mut root = Root::new().await;
    let prompted = root.prompt().await;

    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    until("the rebuilt call", async || {
        root.call(CHILD_CALL).await.is_some()
    })
    .await;
    let call = root.call(CHILD_CALL).await.unwrap_or_default();
    assert_eq!(call["kind"], "think");
    assert_eq!(call["title"], "Map the parser");
    assert_eq!(call["status"], "in_progress");
    assert_eq!(
        call["_meta"]["sh.uniji/toolCall"]["source"],
        json!({"type": "agent", "agentType": "Explore"})
    );

    root.end_turn(prompted).await;
    assert_eq!(root.background().await, Some(1));
    assert_eq!(
        root.call_status(CHILD_CALL).await.as_deref(),
        Some("in_progress")
    );

    root.raw(&ended(CHILD, "completed"));
    root.background_pushed(None).await;
    until("the call to end with its child", async || {
        root.call_status(CHILD_CALL).await.as_deref() == Some("completed")
    })
    .await;
}

#[tokio::test]
async fn a_sub_agent_that_stops_early_ends_its_call_and_its_background_work() {
    for (reported, status) in [("cancelled", "cancelled"), ("disconnected", "failed")] {
        let root = Root::new().await;
        let prompted = root.prompt().await;
        root.raw(&spawned(CHILD, "Explore", "Map the parser"));
        root.raw(&ended(CHILD, reported));
        until(
            &format!("the call of a {reported} child to end {status}"),
            async || root.call_status(CHILD_CALL).await.as_deref() == Some(status),
        )
        .await;
        root.end_turn(prompted).await;
        assert_eq!(root.background().await, None, "{reported}");
    }
}

#[tokio::test]
async fn a_second_spawn_of_one_child_counts_it_once() {
    let root = Root::new().await;
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    until("the rebuilt call", async || {
        root.call(CHILD_CALL).await.is_some()
    })
    .await;
    root.end_turn(prompted).await;
    assert_eq!(root.background().await, Some(1));
    let calls = root
        .transcript()
        .await
        .iter()
        .filter(|entry| {
            serde_json::to_value(&entry.body).is_ok_and(|body| body["toolCallId"] == CHILD_CALL)
        })
        .count();
    assert_eq!(calls, 1);
}

#[tokio::test]
async fn a_childs_calls_are_steps_of_its_sub_agent_call() {
    let root = Root::new().await;
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    root.say(CHILD, bash("c1", "git status"));
    until("the child's call as a step", async || {
        root.steps().await.is_array()
    })
    .await;
    assert_eq!(
        root.steps().await,
        json!([{"name": "Bash", "kind": "execute", "title": "git status",
                "source": {"type": "builtin"}}])
    );
    assert!(
        root.call("c1").await.is_none(),
        "the child's call is not the root's"
    );
    root.end_turn(prompted).await;
}

#[tokio::test]
async fn a_childs_references_are_its_own_and_not_its_parents() {
    let root = Root::new().await;
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    root.say(CHILD, message("m1", "See https://a.example/x"));
    root.say(CHILD, bash("c1", "git status"));
    let child = root.child(CHILD);
    let named = async |session: &str| {
        let request = SessionReferencesRequest::new(session);
        let answer = handle_request(ClientRequest::References(request), &root.state).await;
        let answer: SessionReferencesResponse =
            serde_json::from_value(answer.unwrap_or_default()).ok()?;
        let labels = answer.references?.into_iter().map(|entry| entry.label);
        Some(labels.collect::<Vec<_>>())
    };
    until("the child's address", async || {
        named(&child).await == Some(vec!["a.example".to_string()])
    })
    .await;
    assert_eq!(named(&root.session_id).await, Some(Vec::new()));
    root.end_turn(prompted).await;
}

fn commands(steps: &Value) -> Vec<String> {
    steps
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|step| step["title"].as_str().map(str::to_string))
        .collect()
}

fn numbered(count: usize) -> Vec<String> {
    (0..count).map(|n| format!("rg {n}")).collect()
}

/// A root whose child has made `count` calls, each one folded.
async fn worked(root: &Root, count: usize) -> Prompted {
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    for command in numbered(count) {
        root.say(CHILD, bash(&command, &command));
    }
    root.say(CHILD, message("m1", "Done."));
    let child = root.child(CHILD);
    until("the child's message, after its last call", async || {
        root.open(&child).await.is_ok_and(|opened| {
            opened.transcript.iter().any(|entry| {
                serde_json::to_value(&entry.body)
                    .is_ok_and(|body| body.to_string().contains("Done."))
            })
        })
    })
    .await;
    prompted
}

fn steps_on_disk(dir: &std::path::Path) -> usize {
    let mut files: Vec<_> = std::fs::read_dir(dir).expect("a directory").collect();
    let mut steps = 0;
    while let Some(entry) = files.pop() {
        let path = entry.expect("an entry").path();
        if path.is_dir() {
            files.extend(std::fs::read_dir(&path).expect("a directory"));
        } else if path.extension().is_some_and(|kind| kind == "jsonl") {
            steps += std::fs::read_to_string(&path)
                .expect("a session file")
                .lines()
                .filter(|line| line.contains("\"steps\""))
                .map(|line| line.matches("\"title\":\"rg ").count())
                .sum::<usize>();
        }
    }
    steps
}

#[tokio::test]
async fn a_long_sub_agents_steps_are_all_kept_and_not_rewritten_at_each_one() {
    const STEPS: usize = 200;
    let root = Root::new().await;
    let prompted = worked(&root, STEPS).await;
    root.raw(&ended(CHILD, "completed"));
    until("the call to end", async || {
        root.call_status(CHILD_CALL).await.as_deref() == Some("completed")
    })
    .await;

    assert_eq!(commands(&root.steps().await), numbered(STEPS));
    let written = steps_on_disk(root.dir.path());
    assert!(
        (STEPS..STEPS * 15).contains(&written),
        "{written} steps written for {STEPS} taken"
    );
    root.end_turn(prompted).await;
}

#[tokio::test]
async fn a_leaving_daemon_gives_a_running_sub_agents_call_every_step() {
    let root = Root::new().await;
    let _prompted = worked(&root, 25).await;
    uniji_daemon::restart::leave(&root.state).await;
    assert_eq!(commands(&root.steps().await), numbered(25));
}

#[tokio::test]
async fn an_archived_sessions_sub_agent_call_holds_every_step() {
    let root = Root::new().await;
    let prompted = worked(&root, 25).await;
    root.end_turn(prompted).await;
    handle_request(
        ClientRequest::Archive(ArchiveSessionRequest::new(root.session_id.clone())),
        &root.state,
    )
    .await
    .expect("the session archives");
    assert_eq!(commands(&root.steps().await), numbered(25));
}

#[tokio::test]
async fn a_childs_last_message_is_its_report() {
    let root = Root::new().await;
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    root.say(CHILD, message("m1", "Reading the parser."));
    root.say(CHILD, message("m2", "Comments are "));
    root.say(CHILD, message("m2", "skipped by the lexer."));
    root.raw(&ended(CHILD, "completed"));
    until("the call to end", async || {
        root.call_status(CHILD_CALL).await.as_deref() == Some("completed")
    })
    .await;
    let call = root.call(CHILD_CALL).await.unwrap_or_default();
    assert_eq!(
        call["content"],
        json!([
            {"type": "session", "sessionId": root.child(CHILD)},
            {"type": "content", "content": {"type": "text", "text": "Comments are skipped by the lexer."}},
        ])
    );
    root.end_turn(prompted).await;
}

#[tokio::test]
async fn a_background_childs_work_after_the_turn_leaves_the_session_idle() {
    let root = Root::new().await;
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    root.end_turn(prompted).await;

    root.say(CHILD, bash("c1", "git status"));
    root.say(CHILD, message("m1", "Still reading."));
    until("the child's call as a step", async || {
        root.steps().await.is_array()
    })
    .await;
    assert!(
        !root.is_running().await,
        "the child's work opens no turn of the root's"
    );
    assert_eq!(root.background().await, Some(1));
}

#[tokio::test]
async fn a_nested_child_routes_to_its_top_call() {
    let root = Root::new().await;
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    root.wake
        .raw(CHILD, &spawned("child-2", "Explore", "Read the lexer"))
        .expect("the stub is up");
    root.say("child-2", bash("c2", "rg comment"));
    until("the grandchild's call as a step", async || {
        root.steps().await.is_array()
    })
    .await;
    assert_eq!(root.steps().await[0]["title"], "rg comment");
    root.end_turn(prompted).await;
    assert_eq!(root.background().await, Some(1));
    assert!(root.call("subagent-child-2").await.is_none());
}

#[tokio::test]
async fn an_unannounced_childs_update_reaches_no_session() {
    let root = Root::new().await;
    let prompted = root.prompt().await;
    root.say("stray", bash("c9", "rm -rf /"));
    root.say(&root.acp.clone(), bash("c1", "git status"));
    until("the root's own call", async || {
        root.call("c1").await.is_some()
    })
    .await;
    assert!(root.call("c9").await.is_none());
    root.end_turn(prompted).await;
}

#[tokio::test]
async fn a_childs_permission_request_asks_on_its_root() {
    let mut root = Root::new().await;
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    root.end_turn(prompted).await;

    root.wake.ask_permission(CHILD).expect("the stub is up");
    let mut asked = None;
    until("the child's ask on the root", async || {
        asked = root
            .state
            .asks
            .permissions
            .pending_for(&root.session_id)
            .pop();
        asked.is_some()
    })
    .await;
    let permission_id = asked.expect("asked").permission_id;
    root.needs_user_pushed(uniji_server::state::BACKGROUND_ASK)
        .await;

    allow(&root.state, permission_id).await;
    until("the child has the answer", async || {
        root.wake.permission_answers() == vec!["allow".to_string()]
    })
    .await;
}

#[tokio::test]
async fn a_childs_ask_carries_the_description_its_own_call_holds() {
    let root = Root::new().await;
    let _prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    for update in [
        json!({"sessionUpdate": "tool_call", "toolCallId": ELICITATION_CALL_ID,
            "title": "Terminal", "kind": "execute", "rawInput": {},
            "_meta": {"claudeCode": {"toolName": "Bash"}}}),
        json!({"sessionUpdate": "tool_call_update", "toolCallId": ELICITATION_CALL_ID,
            "rawInput": {"command": "make", "description": "Build it"}}),
    ] {
        root.wake.raw(CHILD, &update).expect("the stub is up");
    }

    root.wake.ask_permission(CHILD).expect("the stub is up");

    let mut asked = None;
    until("the child's ask on the root", async || {
        asked = root
            .state
            .asks
            .permissions
            .pending_for(&root.session_id)
            .pop();
        asked.is_some()
    })
    .await;
    let subject = serde_json::to_value(asked.expect("asked").subject).expect("encodes");
    assert_eq!(
        subject["toolCall"]["_meta"]["sh.uniji/toolCall"],
        json!({"source": {"type": "builtin"}, "description": "Build it"})
    );
}

#[tokio::test]
async fn a_childs_ask_outlives_the_turn_it_arrived_in() {
    let root = Root::new().await;
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    root.wake.ask_permission(CHILD).expect("the stub is up");
    until("the child's ask on the root", async || {
        !root
            .state
            .asks
            .permissions
            .pending_for(&root.session_id)
            .is_empty()
    })
    .await;
    root.end_turn(prompted).await;

    assert_eq!(
        root.state
            .asks
            .permissions
            .pending_for(&root.session_id)
            .len(),
        1,
        "the root's turn ending leaves the child's ask"
    );
}

#[tokio::test]
async fn a_live_sub_agent_is_a_listed_row_until_it_ends() {
    let mut root = Root::new().await;
    let child = root.child(CHILD);
    let prompted = root.prompt().await;

    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    let arrived = root.pushed(&child, SessionState::Running).await;
    assert!(arrived.uniji.subagent);
    assert_eq!(
        arrived.uniji.parent.as_deref(),
        Some(root.session_id.as_str())
    );
    assert_eq!(
        arrived.uniji.origin,
        Some(Box::new(uniji_protocol::session::SessionOrigin::subagent(
            root.session_id.as_str()
        )))
    );
    assert_eq!(arrived.title, "Map the parser");
    let listed = root.listed(&child).await.expect("listed while it runs");
    assert_eq!(listed.uniji.state, Some(SessionState::Running));

    root.say(CHILD, message("m1", "Reading the parser."));
    until("its headline", async || {
        root.listed(&child)
            .await
            .and_then(|row| row.uniji.headline)
            .is_some()
    })
    .await;

    root.raw(&ended(CHILD, "completed"));
    let left = root.pushed(&child, SessionState::Idle).await;
    assert!(left.uniji.subagent);
    assert!(
        root.listed(&child).await.is_none(),
        "an ended sub-agent is not listed"
    );
    root.end_turn(prompted).await;
}

#[tokio::test]
async fn a_task_that_is_the_whole_prompt_does_not_title_a_sub_agent() {
    let mut root = Root::new().await;
    let child = root.child(CHILD);
    let prompted = root.prompt().await;
    let prompt = "Read src/parse.rs.\n\nThen list every branch.";
    root.raw(&json!({
        "sessionUpdate": "subagent_spawned", "subagentSessionId": CHILD,
        "name": "Map the parser", "task": prompt, "prompt": prompt, "capabilities": {},
    }));

    let row = root.pushed(&child, SessionState::Running).await;
    assert_eq!(row.title, "Map the parser");
    let call = root.call(CHILD_CALL).await.unwrap_or_default();
    assert_eq!(call["title"], "Map the parser");
    assert_eq!(
        call["_meta"]["sh.uniji/toolCall"]["source"],
        json!({"type": "agent"}),
        "the title is not repeated as the kind of agent"
    );
    let opened = root.open(&child).await.expect("opens");
    assert_eq!(body(&opened.transcript[0])["content"][0]["text"], prompt);
    root.end_turn(prompted).await;
}

#[tokio::test]
async fn a_sub_agent_says_what_it_runs_on() {
    let mut root = Root::new().await;
    let child = root.child(CHILD);
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    let row = root.pushed(&child, SessionState::Running).await;
    assert_eq!(row.uniji.settings, Some(Vec::new()));

    root.say(CHILD, runs_on("model", "Model", "haiku", "Haiku 5.5"));
    let row = root.pushed(&child, SessionState::Running).await;
    let settings = serde_json::to_value(&row.uniji.settings).unwrap_or_default();
    assert_eq!(settings[0]["category"], "model", "{settings}");

    let read = handle_request(
        ClientRequest::SessionOptions(
            serde_json::from_value(json!({"sessionId": child})).expect("a request"),
        ),
        &root.state,
    )
    .await
    .expect("a listed sub-agent's options are read");
    assert_eq!(read["configOptions"][0]["currentValue"], "haiku", "{read}");

    let set = handle_request(
        ClientRequest::SetConfigOption(SetSessionConfigOptionRequest::new(
            child.clone(),
            "model",
            SessionConfigOptionValue::id("opus"),
        )),
        &root.state,
    )
    .await;
    let refused = set.expect_err("a client sets nothing on a sub-agent");
    assert!(refused.message.contains("sub-agent"), "{refused:?}");

    root.raw(&ended(CHILD, "completed"));
    root.pushed(&child, SessionState::Idle).await;
    let opened = root.open(&child).await.expect("an ended sub-agent opens");
    let options = serde_json::to_value(&opened.config_options).unwrap_or_default();
    assert_eq!(options[0]["currentValue"], "haiku", "{options}");
    root.end_turn(prompted).await;
}

#[tokio::test]
async fn a_side_chats_sub_agent_is_hidden_with_it() {
    let mut root = Root::new().await;
    root.state
        .side_chats
        .lock()
        .expect("not poisoned")
        .insert(root.session_id.clone());
    let child = root.child(CHILD);
    let prompted = root.prompt().await;

    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    until("the child to be held", async || {
        root.state
            .side_chats
            .lock()
            .expect("not poisoned")
            .contains(&child)
    })
    .await;
    root.say(CHILD, message("m1", "Reading the parser."));

    assert!(
        root.listed(&child).await.is_none(),
        "a side chat's child is listed"
    );
    root.raw(&ended(CHILD, "completed"));
    root.end_turn(prompted).await;
    while let Ok(sequenced) = root.events.try_recv() {
        if let Event::SessionChanged(changed) = &sequenced.event {
            assert_ne!(changed.session.id, child, "a side chat's child was pushed");
        }
    }
}

#[tokio::test]
async fn a_sub_agents_transcript_opens_on_its_parents_message() {
    let mut root = Root::new().await;
    let child = root.child(CHILD);
    let prompted = root.prompt().await;
    root.raw(&spawned_asking(CHILD, "Read src/parse.rs", &json!({})));
    root.pushed(&child, SessionState::Running).await;
    root.say(CHILD, bash("c1", "git status"));
    let routed = tokio::time::timeout(SOON, async {
        let (mut state, mut entry) = (None, None);
        while state.is_none() || entry.is_none() {
            let event = root.events.recv().await.expect("publishing");
            match &event.event {
                Event::StateUpdate(params) if params.session_id == child => state = Some(event.via),
                Event::TranscriptEntry(params) if params.session_id == child => {
                    entry = Some(event.via);
                }
                _ => {}
            }
        }
        [state, entry]
    })
    .await
    .expect("the child's state and entry are published");
    for via in routed {
        assert_eq!(
            via.flatten().as_deref(),
            Some(root.session_id.as_str()),
            "a child's topic reaches the connections its root is active on"
        );
    }
    root.say(CHILD, message("m1", "Comments are skipped."));
    until("the child's own entries", async || {
        root.open(&child)
            .await
            .is_ok_and(|opened| opened.transcript.len() >= 3)
    })
    .await;

    let opened = root.open(&child).await.expect("a live sub-agent opens");
    assert_eq!(opened.state, SessionState::Running);
    let first = body(&opened.transcript[0]);
    assert_eq!(first["sessionUpdate"], "session_message");
    assert_eq!(first["senderSessionId"], root.session_id.as_str());
    assert_eq!(first["content"][0]["text"], "Read src/parse.rs");
    assert!(
        opened
            .transcript
            .iter()
            .any(|entry| body(entry)["toolCallId"] == "c1")
    );
    assert!(
        root.call("c1").await.is_none(),
        "the child's call stays out of the root's transcript"
    );

    root.raw(&ended(CHILD, "completed"));
    root.pushed(&child, SessionState::Idle).await;
    let ended = root.open(&child).await.expect("an ended sub-agent opens");
    assert_eq!(ended.state, SessionState::Idle);
    let last = body(ended.transcript.last().expect("entries"));
    assert_eq!(last["sessionUpdate"], "_sh.uniji/turn_end");
    root.end_turn(prompted).await;
}

#[tokio::test]
async fn the_parents_call_names_the_childs_session() {
    let root = Root::new().await;
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    until("the rebuilt call", async || {
        root.call(CHILD_CALL).await.is_some()
    })
    .await;
    let call = root.call(CHILD_CALL).await.unwrap_or_default();
    assert_eq!(
        call["content"],
        json!([{"type": "session", "sessionId": root.child(CHILD)}])
    );
    root.end_turn(prompted).await;
}

#[tokio::test]
async fn a_sub_agent_takes_no_prompt_mark_move_or_archive() {
    let mut root = Root::new().await;
    let child = root.child(CHILD);
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    let row = root.pushed(&child, SessionState::Running).await;
    assert_eq!(
        serde_json::to_value(&row.uniji.prompt_capabilities).unwrap_or_default(),
        json!({})
    );
    assert_eq!(
        serde_json::to_value(&row.uniji.capabilities).unwrap_or_default(),
        json!({}),
        "no cancel without the agent's grant"
    );

    let prompt = handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            child.clone(),
            "and the lexer".to_string(),
        )),
        &root.state,
    )
    .await;
    assert!(prompt.is_err(), "a prompt is refused");
    let mark = handle_request(
        ClientRequest::SetMark(SetMarkRequest {
            session_id: child.clone(),
            mark: SessionMark::Pinned,
        }),
        &root.state,
    )
    .await;
    assert!(mark.is_err(), "a mark is refused");
    for (moved, parent) in [(&child, None), (&root.session_id, Some(&child))] {
        let refused = handle_request(
            ClientRequest::SetParent(SetParentRequest {
                session_id: moved.clone(),
                parent: parent.cloned(),
            }),
            &root.state,
        )
        .await
        .expect_err("a move of it, or onto it, is refused");
        assert_eq!(refused.code, error_code::INVALID_PARAMS);
        assert!(refused.message.contains("sub-agent"), "{}", refused.message);
    }
    let dismissal = handle_request(
        ClientRequest::DismissAttention(DismissAttentionRequest {
            session_id: child.clone(),
            reason: "merge".to_string(),
        }),
        &root.state,
    )
    .await;
    assert_eq!(
        dismissal.expect("it holds no request"),
        serde_json::json!({})
    );
    let archive = handle_request(
        ClientRequest::Archive(ArchiveSessionRequest::new(child.clone())),
        &root.state,
    )
    .await;
    assert!(archive.is_err(), "an archive is refused");
    let cancel = uniji_daemon::ipc::cancel_session(
        CancelSessionNotification::new(child.clone()),
        &root.state,
    )
    .await;
    assert!(
        cancel.is_err(),
        "a cancel the agent did not grant is refused"
    );
    assert_eq!(root.cancels.sessions(), Vec::<String>::new());
    root.end_turn(prompted).await;
}

#[tokio::test]
async fn a_cancel_the_agent_granted_stops_the_child_alone() {
    let mut root = Root::new().await;
    let child = root.child(CHILD);
    let prompted = root.prompt().await;
    root.raw(&spawned_asking(
        CHILD,
        "Read src/parse.rs",
        &json!({"cancel": {}}),
    ));
    let row = root.pushed(&child, SessionState::Running).await;
    assert_eq!(
        serde_json::to_value(&row.uniji.capabilities).unwrap_or_default(),
        json!({"cancel": {}})
    );

    uniji_daemon::ipc::cancel_session(CancelSessionNotification::new(child.clone()), &root.state)
        .await
        .expect("the cancel goes out");
    until("the agent has the child's cancel", async || {
        root.cancels.sessions() == vec![CHILD.to_string()]
    })
    .await;
    assert!(root.is_running().await, "the parent's turn runs on");
    root.end_turn(prompted).await;
}

#[tokio::test]
async fn a_childs_permission_is_answerable_on_either_session() {
    let mut root = Root::new().await;
    let child = root.child(CHILD);
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    root.pushed(&child, SessionState::Running).await;

    root.wake.ask_permission(CHILD).expect("the stub is up");
    root.pushed(&child, SessionState::RequiresAction).await;
    let on_child = root.open(&child).await.expect("opens").pending_permissions;
    let on_root = root.state.asks.permissions.pending_for(&root.session_id);
    assert_eq!(on_child.len(), 1);
    assert_eq!(on_root.len(), 1);
    assert_eq!(on_child[0].permission_id, on_root[0].permission_id);
    assert_eq!(on_child[0].session_id, child);

    allow(&root.state, on_child[0].permission_id.clone()).await;
    root.pushed(&child, SessionState::Running).await;
    assert_eq!(
        root.state
            .asks
            .permissions
            .pending_for(&root.session_id)
            .len(),
        0
    );
    assert_eq!(root.state.asks.permissions.pending_for(&child).len(), 0);
    until("the child has the answer", async || {
        root.wake.permission_answers() == vec!["allow".to_string()]
    })
    .await;
    root.end_turn(prompted).await;
}

/// A sub-agent's elicitation follows its permission's rule: background work's for good, so its
/// root's turn ending leaves it, and answerable on the sub-agent's own session.
#[tokio::test]
async fn a_childs_elicitation_outlives_the_turn_and_is_answerable_on_either_session() {
    let mut root = Root::new().await;
    let child = root.child(CHILD);
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    root.pushed(&child, SessionState::Running).await;

    root.wake.elicit(CHILD).expect("the stub is up");
    root.pushed(&child, SessionState::RequiresAction).await;
    let on_child = root.open(&child).await.expect("opens").pending_elicitations;
    let on_root = root.state.asks.elicitations.pending_for(&root.session_id);
    assert_eq!(on_child.len(), 1);
    assert_eq!(on_root.len(), 1);
    assert_eq!(on_child[0].elicitation_id, on_root[0].elicitation_id);
    assert_eq!(on_child[0].session_id, child);

    root.end_turn(prompted).await;
    assert_eq!(
        root.state
            .asks
            .elicitations
            .pending_for(&root.session_id)
            .len(),
        1,
        "the root's turn ending leaves the child's elicitation"
    );

    handle_request(
        ClientRequest::RespondElicitation(RespondElicitationRequest {
            elicitation_id: on_child[0].elicitation_id.clone(),
            response: CreateElicitationResponse::new(ElicitationAction::Decline),
        }),
        &root.state,
    )
    .await
    .expect("the answer is taken");
    assert_eq!(root.state.asks.elicitations.pending_for(&child).len(), 0);
    assert_eq!(
        root.state
            .asks
            .elicitations
            .pending_for(&root.session_id)
            .len(),
        0
    );
}

#[tokio::test]
async fn a_nested_child_is_a_session_under_its_parent() {
    let mut root = Root::new().await;
    let child = root.child(CHILD);
    let nested = root.child("child-2");
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    root.wake
        .raw(CHILD, &spawned("child-2", "Explore", "Read the lexer"))
        .expect("the stub is up");
    let row = root.pushed(&nested, SessionState::Running).await;
    assert_eq!(row.uniji.parent.as_deref(), Some(child.as_str()));

    root.wake.ask_permission("child-2").expect("the stub is up");
    root.pushed(&nested, SessionState::RequiresAction).await;
    for session in [&nested, &child] {
        let pending = root.open(session).await.expect("opens").pending_permissions;
        assert_eq!(pending.len(), 1, "the ask shows on {session}");
        assert_eq!(&pending[0].session_id, session);
    }
    let asked = root.state.asks.permissions.pending_for(&child)[0]
        .permission_id
        .clone();
    allow(&root.state, asked).await;
    root.pushed(&nested, SessionState::Running).await;
    assert_eq!(root.state.asks.permissions.pending_for(&child).len(), 0);

    root.wake
        .raw(CHILD, &ended("child-2", "completed"))
        .expect("the stub is up");
    root.pushed(&nested, SessionState::Idle).await;
    assert!(root.listed(&child).await.is_some(), "its parent runs on");
    root.wake
        .raw(CHILD, &spawned("child-2", "Explore", "Read the lexer"))
        .expect("the stub is up");
    root.say(CHILD, message("m2", "Still reading."));
    until("the repeated spawn is folded", async || {
        root.open(&child).await.is_ok_and(|opened| {
            opened
                .transcript
                .iter()
                .any(|entry| body(entry)["messageId"] == "m2")
        })
    })
    .await;
    let link = root
        .open(&child)
        .await
        .expect("the child opens")
        .transcript
        .iter()
        .map(body)
        .find(|body| body["toolCallId"] == "subagent-child-2")
        .expect("the child's transcript names its own sub-agent");
    assert_eq!(
        link["content"][0],
        json!({"type": "session", "sessionId": nested})
    );
    assert_eq!(link["status"], "completed");
    root.end_turn(prompted).await;
}

#[tokio::test]
async fn a_child_its_root_abandons_ends_with_a_turn_end() {
    let mut root = Root::new().await;
    let child = root.child(CHILD);
    let prompted = root.prompt().await;
    root.raw(&spawned(CHILD, "Explore", "Map the parser"));
    root.pushed(&child, SessionState::Running).await;
    root.end_turn(prompted).await;

    archive(&root.state, &root.session_id).await;
    root.pushed(&child, SessionState::Idle).await;
    let ended = root.open(&child).await.expect("the child still opens");
    assert_eq!(ended.state, SessionState::Idle);
    let last = body(ended.transcript.last().expect("entries"));
    assert_eq!(last["sessionUpdate"], "_sh.uniji/turn_end");
    assert_eq!(last["stopReason"], "error");
}
