//! `_sh.uniji/session/explain`: a hidden session without a tool explains the command a call holds,
//! and its answer is kept on the call.

use crate::calls::{row, start, transcript};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol::v1::schema::{
    ContentBlock, SessionUpdate, ToolCall, ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields,
    ToolKind,
};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_config::{SecretStore, UserConfig};
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::declared_setup::DeclaredSetup;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    ConfigOptionsStub, ForkLog, Gate, LADDER_MODELS, NewSessionLog, PromptLog, SetupLog,
    SystemPromptLog, Wake, boot_restored, cut_reader_packages, explaining_stub_runner,
    forking_stub_runner, harness_at,
};
use uniji_protocol::RpcError;
use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ExplainRequest, ForkSessionRequest, ForkSessionResponse, NewSessionRequest, SessionId,
};
use uniji_protocol::tool_call::ToolCallExplanation;

const CALL: &str = "call_run";
const COMMAND: &str = "bash deploy.sh --now";
const SCRIPT: &str = "rsync -a build/ web@example.com:/srv # @secret\n";
const ANSWER: &str = r#"{"summary": "Copies the build to the web server.", "deletes": [],
    "leavesMachine": ["build/ to example.com"], "changesOutside": [], "couldNotTell": []}"#;

/// An agent, what it was asked, and the directory its sessions run in.
struct Agent {
    news: NewSessionLog,
    system_prompts: SystemPromptLog,
    setups: SetupLog,
    wake: Wake,
    prompts: PromptLog,
    config: ConfigOptionsStub,
}

impl Agent {
    fn new() -> Self {
        Self::with(|news| news, |config| config)
    }

    fn with(
        news: impl FnOnce(NewSessionLog) -> NewSessionLog,
        config: impl FnOnce(ConfigOptionsStub) -> ConfigOptionsStub,
    ) -> Self {
        let (system_prompts, setups) = (SystemPromptLog::overriding(), SetupLog::taking_all());
        let prompts = PromptLog::new();
        let logged = NewSessionLog::with_system_prompts(system_prompts.clone());
        let stub = ConfigOptionsStub::declaring(&LADDER_MODELS).recording_prompts(prompts.clone());
        Self {
            news: news(logged.and_setups(setups.clone())),
            system_prompts,
            setups,
            wake: Wake::new(),
            prompts,
            config: config(stub),
        }
    }

    fn runner(&self, id_prefix: &'static str) -> AdapterRunner {
        let (news, wake) = (self.news.clone(), self.wake.clone());
        explaining_stub_runner(id_prefix, news, wake, self.config.clone())
    }

    /// The last prompt's text, which is one JSON object.
    fn asked(&self) -> Value {
        let last = self.prompts.prompts().pop().expect("a prompt");
        let [ContentBlock::Text(text)] = last.as_slice() else {
            panic!("one text block, got {last:?}");
        };
        serde_json::from_str(&text.text).expect("a JSON object")
    }

    /// The model and the effort of the last turn.
    fn ran_on(&self) -> Vec<String> {
        let (_, options) = self.config.turns().pop().expect("a turn");
        let options = serde_json::to_value(options).expect("encodes");
        let options = options.as_array().expect("a list").clone();
        options
            .iter()
            .filter(|option| option["id"] == "model" || option["id"] == "effort")
            .map(|option| option["currentValue"].as_str().expect("an id").to_string())
            .collect()
    }
}

struct Daemon {
    state: Arc<SharedState>,
    events: broadcast::Receiver<SequencedEvent>,
    dir: tempfile::TempDir,
}

impl Daemon {
    fn new(adapters: Vec<(&str, AdapterRunner)>, config: &str) -> Self {
        let dir = tempfile::tempdir().expect("a temp dir");
        std::fs::create_dir_all(dir.path().join("sessions")).expect("makes");
        std::fs::create_dir_all(dir.path().join("work")).expect("makes");
        std::fs::write(dir.path().join("work/deploy.sh"), SCRIPT).expect("writes");
        let adapters = adapters
            .into_iter()
            .map(|(name, runner)| (name.to_string(), runner))
            .collect();
        let (state, events) = harness_at(dir.path().join("sessions"), adapters);
        let config = UserConfig::parse(config, Path::new("config.toml")).expect("parses");
        let secrets = SecretStore::at("/nonexistent/secrets.json");
        let setup = DeclaredSetup::from_config(&config, &secrets);
        state.extensions.declare(setup);
        Self { state, events, dir }
    }

    fn of(agent: &Agent) -> Self {
        Self::new(vec![("claude", agent.runner("acp"))], "")
    }

    /// A session of `adapter` whose agent runs [`COMMAND`] as `call`.
    async fn running(&self, adapter: &str, wake: &Wake, acp_id: &str) -> SessionId {
        let request = NewSessionRequest {
            cwd: Some(self.dir.path().join("work")),
            ..NewSessionRequest::default()
        };
        let session_id = start(&self.state, request.with_adapter(adapter.to_string())).await;
        let call = ToolCall::new(CALL, COMMAND)
            .kind(ToolKind::Execute)
            .status(ToolCallStatus::InProgress);
        wake.say(acp_id, SessionUpdate::ToolCall(call))
            .expect("says");
        until("the call is held", async || {
            held(&self.state, &session_id).await.is_some()
        })
        .await;
        session_id
    }

    async fn explain(&self, session_id: &str) -> Result<Value, RpcError> {
        ask(&self.state, session_id, CALL).await
    }

    async fn explained(&self, session_id: &str) -> ToolCallExplanation {
        settled(&self.state, session_id).await
    }

    async fn sessions(&self) -> usize {
        self.state.sessions.lock().await.len()
    }

    async fn until_only(&self, count: usize) {
        until("the hidden session is deleted", async || {
            self.sessions().await == count
        })
        .await;
    }
}

async fn ask(state: &Arc<SharedState>, session_id: &str, call: &str) -> Result<Value, RpcError> {
    let request = ExplainRequest::new(session_id, call.to_string());
    handle_request(ClientRequest::Explain(request), state).await
}

async fn until(what: &str, mut holds: impl AsyncFnMut() -> bool) {
    let waited = tokio::time::timeout(Duration::from_secs(60), async {
        while !holds().await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    waited
        .await
        .unwrap_or_else(|_| panic!("not before the deadline: {what}"));
}

/// The explanation of the call `session_id` holds, once it holds one.
async fn held(state: &Arc<SharedState>, session_id: &str) -> Option<Option<ToolCallExplanation>> {
    transcript(state, session_id)
        .await
        .iter()
        .find_map(|entry| match &entry.body {
            EntryBody::ToolCallUpdate(call) => Some(uniji_server::fold::explanation(call)),
            _ => None,
        })
}

async fn settled(state: &Arc<SharedState>, session_id: &str) -> ToolCallExplanation {
    let mut last = None;
    until("the explanation settles", async || {
        last = held(state, session_id).await.flatten();
        !matches!(last, None | Some(ToolCallExplanation::Running { .. }))
    })
    .await;
    last.expect("settled")
}

fn failed(explanation: &ToolCallExplanation) -> bool {
    matches!(explanation, ToolCallExplanation::Failed {})
}

async fn can_explain(state: &Arc<SharedState>, session_id: &str) -> bool {
    row(state, session_id)
        .await
        .uniji
        .capabilities
        .explain
        .is_some()
}

#[tokio::test]
async fn a_command_is_explained_by_a_hidden_session_without_a_tool_which_is_then_deleted() {
    let agent = Agent::new();
    let config = "[tools.files]\ncommand = \"/opt/mcp-files\"\n";
    let daemon = Daemon::new(vec![("claude", agent.runner("acp"))], config);
    let session = daemon.running("claude", &agent.wake, "acp-1").await;
    agent.prompts.reply(format!("Here it is:\n{ANSWER}\n"));

    assert_eq!(daemon.explain(&session).await.expect("served"), json!({}));

    assert_eq!(
        daemon.explained(&session).await,
        ToolCallExplanation::Done {
            summary: "Copies the build to the web server.".into(),
            deletes: Vec::new(),
            leaves_machine: vec!["build/ to example.com".into()],
            changes_outside: Vec::new(),
            could_not_tell: Vec::new(),
            model: Some("Haiku 4.5 (low)".into()),
            scripts: vec!["deploy.sh".into()],
        }
    );
    daemon.until_only(1).await;

    let started = agent.news.metas().pop().flatten().expect("a _meta");
    let started = serde_json::to_value(started).expect("encodes");
    let options = &started["claudeCode"]["options"];
    assert_eq!(options["tools"], json!([]));
    assert_eq!(options["strictMcpConfig"], json!(true));
    let servers = agent.setups.sent();
    assert_eq!(servers[0].1, ["files"], "the person's session has them");
    assert_eq!(servers[1].1, Vec::<String>::new());
    let (_, prompt) = agent.system_prompts.sent().pop().expect("a start");
    assert_eq!(prompt.expect("a system prompt")["mode"], "override");
}

#[tokio::test]
async fn the_model_is_handed_the_command_its_directory_and_its_scripts_and_no_mention() {
    let agent = Agent::new();
    let daemon = Daemon::of(&agent);
    let session = daemon.running("claude", &agent.wake, "acp-1").await;
    agent.prompts.reply(ANSWER);

    daemon.explain(&session).await.expect("served");
    daemon.explained(&session).await;

    let asked = agent.asked();
    assert_eq!(asked["command"], COMMAND);
    assert_eq!(
        asked["directory"],
        daemon.dir.path().join("work").to_str().expect("text")
    );
    assert_eq!(
        asked["scripts"],
        json!([{"name": "deploy.sh", "text": SCRIPT}])
    );
    let last = agent.prompts.prompts().pop().expect("a prompt");
    let [ContentBlock::Text(text)] = last.as_slice() else {
        panic!("one text block");
    };
    assert!(!text.text.contains('@'), "{}", text.text);
    assert_eq!(agent.ran_on(), ["claude-haiku-4-5[low]", "low"]);
}

#[tokio::test]
async fn an_answer_that_does_not_parse_fails_and_a_retry_explains() {
    let agent = Agent::new();
    let daemon = Daemon::of(&agent);
    let session = daemon.running("claude", &agent.wake, "acp-1").await;

    for unreadable in ["It copies files.", r#"{"summary": "Copies files."}"#] {
        agent.prompts.reply(unreadable);
        daemon.explain(&session).await.expect("served");
        assert!(failed(&daemon.explained(&session).await), "{unreadable}");
    }
    agent.prompts.reply(ANSWER);
    daemon.explain(&session).await.expect("served");
    until("the retry explains", async || {
        matches!(
            held(&daemon.state, &session).await.flatten(),
            Some(ToolCallExplanation::Done { .. })
        )
    })
    .await;
    daemon.until_only(1).await;
}

#[tokio::test(start_paused = true)]
async fn thirty_seconds_without_an_answer_fail_and_delete_the_session() {
    let agent = Agent::with(|news| news, |config| config.holding_turns(Gate::closed()));
    let daemon = Daemon::of(&agent);
    let session = daemon.running("claude", &agent.wake, "acp-1").await;
    let asked_at = tokio::time::Instant::now();

    daemon.explain(&session).await.expect("served");
    assert!(failed(&daemon.explained(&session).await));

    let took = asked_at.elapsed().as_secs();
    assert!((30..32).contains(&took), "{took}");
    daemon.until_only(1).await;
}

#[tokio::test]
async fn an_agent_refusing_to_start_without_its_tools_explains_nothing() {
    let agent = Agent::with(NewSessionLog::and_refusing_meta, |config| config);
    let daemon = Daemon::of(&agent);
    let session = daemon.running("claude", &agent.wake, "acp-1").await;

    daemon.explain(&session).await.expect("served");

    assert!(failed(&daemon.explained(&session).await));
    assert_eq!(agent.news.metas().len(), 2, "no start without the _meta");
    assert_eq!(agent.prompts.prompts().len(), 0);
}

#[tokio::test]
async fn a_second_request_joins_the_first_and_every_subscriber_hears_the_answer() {
    let gate = Gate::closed();
    let agent = Agent::with(|news| news, |config| config.holding_turns(gate.clone()));
    let mut daemon = Daemon::of(&agent);
    let session = daemon.running("claude", &agent.wake, "acp-1").await;
    agent.prompts.reply(ANSWER);

    daemon.explain(&session).await.expect("served");
    assert_eq!(
        held(&daemon.state, &session).await.flatten(),
        Some(ToolCallExplanation::Running {
            scripts: vec!["deploy.sh".into()]
        })
    );
    daemon.explain(&session).await.expect("joined");
    gate.open();
    daemon.explained(&session).await;
    daemon.explain(&session).await.expect("answered already");
    daemon.until_only(1).await;

    assert_eq!(agent.prompts.prompts().len(), 1);
    let mut told = Vec::new();
    while let Ok(sent) = daemon.events.try_recv() {
        if let Event::TranscriptUpdate(update) = sent.event {
            assert_eq!(
                update.session_id, session,
                "the hidden session is not told of"
            );
            let body = serde_json::to_value(update.body).expect("encodes");
            let explanation = &body["_meta"]["sh.uniji/toolCall"]["explanation"]["type"];
            told.extend(explanation.as_str().map(ToString::to_string));
        }
    }
    assert_eq!(told, ["running", "done"]);
}

#[tokio::test]
async fn an_explanation_stays_through_later_updates_of_the_call_and_not_on_another_command() {
    let agent = Agent::new();
    let daemon = Daemon::of(&agent);
    let session = daemon.running("claude", &agent.wake, "acp-1").await;
    agent.prompts.reply(ANSWER);
    daemon.explain(&session).await.expect("served");
    let explained = daemon.explained(&session).await;

    let update = |fields| SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(CALL, fields));
    let done = ToolCallUpdateFields::new().status(ToolCallStatus::Completed);
    agent.wake.say("acp-1", update(done)).expect("says");
    until("the call completes", async || {
        let sessions = daemon.state.sessions.lock().await;
        let transcript = sessions[&session].transcript.lock().await;
        transcript.iter().any(|entry| {
            serde_json::to_value(&entry.body).is_ok_and(|body| body["status"] == "completed")
        })
    })
    .await;
    assert_eq!(
        held(&daemon.state, &session).await.flatten(),
        Some(explained)
    );

    let other = ToolCallUpdateFields::new().title("rm -rf build");
    agent.wake.say("acp-1", update(other)).expect("says");
    until("the explanation goes with its command", async || {
        held(&daemon.state, &session).await == Some(None)
    })
    .await;
}

#[tokio::test]
async fn an_answer_survives_a_restart_and_a_request_it_cut_off_reads_failed() {
    let gate = Gate::closed();
    let agent = Agent::with(|news| news, |config| config.holding_turns(gate.clone()));
    let daemon = Daemon::of(&agent);
    let cut_off = daemon.running("claude", &agent.wake, "acp-1").await;
    daemon.explain(&cut_off).await.expect("served");
    until("the model is asked", async || {
        !agent.prompts.prompts().is_empty()
    })
    .await;

    let answered = Agent::new();
    let other = Daemon::of(&answered);
    let kept = other.running("claude", &answered.wake, "acp-1").await;
    answered.prompts.reply(ANSWER);
    other.explain(&kept).await.expect("served");
    let explained = other.explained(&kept).await;

    for (daemon, session, expected) in [
        (&daemon, &cut_off, ToolCallExplanation::Failed {}),
        (&other, &kept, explained),
    ] {
        for _ in 0..2 {
            let adapters = vec![("claude".to_string(), Agent::new().runner("acp"))];
            let (state, _) = boot_restored(&daemon.dir.path().join("sessions"), adapters).await;
            assert_eq!(state.sessions.lock().await.len(), 1, "no hidden session");
            assert_eq!(
                held(&state, session).await.flatten(),
                Some(expected.clone())
            );
        }
    }
}

#[tokio::test]
async fn a_fork_holds_a_running_explanation_as_failed() {
    let runner = forking_stub_runner("acp", cut_reader_packages()[0].clone(), ForkLog::new());
    let daemon = Daemon::new(vec![("claude", runner)], "");
    let request = NewSessionRequest::default().with_adapter("claude".to_string());
    let source = start(&daemon.state, request).await;
    for turns in 1..=2 {
        let prompt = PromptRequest::text(source.clone(), "go".to_string());
        handle_request(ClientRequest::Prompt(prompt), &daemon.state)
            .await
            .expect("prompts");
        until("the turn ends", async || {
            let sessions = daemon.state.sessions.lock().await;
            let transcript = sessions[&source].transcript.lock().await;
            let ends = transcript
                .iter()
                .filter(|entry| matches!(entry.body, EntryBody::TurnEnd(_)));
            ends.count() == turns
        })
        .await;
    }
    {
        let sessions = daemon.state.sessions.lock().await;
        let mut transcript = sessions[&source].transcript.lock().await;
        let call = v2::ToolCallUpdate::new(CALL).title(COMMAND);
        let running = ToolCallExplanation::Running {
            scripts: Vec::new(),
        };
        let said = |entry: &&mut TranscriptEntry| matches!(entry.body, EntryBody::AgentMessage(_));
        let first = transcript.iter_mut().find(said).expect("a message");
        first.body = EntryBody::ToolCallUpdate(uniji_server::fold::explained(call, &running));
    }

    let fork = ClientRequest::Fork(ForkSessionRequest::new(source.clone()));
    let forked = handle_request(fork, &daemon.state).await.expect("forks");
    let forked: ForkSessionResponse = serde_json::from_value(forked).expect("decodes");

    let forked = held(&daemon.state, &forked.session_id.to_string()).await;
    assert_eq!(forked.flatten(), Some(ToolCallExplanation::Failed {}));
    assert!(matches!(
        held(&daemon.state, &source).await.flatten(),
        Some(ToolCallExplanation::Running { .. })
    ));
}

#[tokio::test]
async fn a_command_goes_to_no_agent_but_the_sessions_unless_one_is_named() {
    let (codex, claude) = (Agent::new(), Agent::new());
    let adapters = || {
        vec![
            ("codex", codex.runner("cdx")),
            ("claude", claude.runner("acp")),
        ]
    };
    let daemon = Daemon::new(adapters(), "");
    let session = daemon.running("codex", &codex.wake, "cdx-1").await;

    assert!(!can_explain(&daemon.state, &session).await);
    let refused = daemon.explain(&session).await.expect_err("refused");
    assert_eq!(refused.reason(), Some("explainUnsupported"));
    assert_eq!(held(&daemon.state, &session).await, Some(None));
    assert_eq!(claude.news.metas().len(), 0);

    let daemon = Daemon::new(adapters(), "[explain]\nagent = \"claude\"\n");
    let session = daemon.running("codex", &codex.wake, "cdx-1").await;
    assert!(can_explain(&daemon.state, &session).await);
    claude.prompts.reply(ANSWER);
    daemon.explain(&session).await.expect("served");
    assert!(!failed(&daemon.explained(&session).await));
    assert_eq!(claude.prompts.prompts().len(), 1);
    assert_eq!(codex.prompts.prompts().len(), 0);
}

#[tokio::test]
async fn an_agent_named_that_the_daemon_does_not_run_leaves_no_one_to_explain() {
    let agent = Agent::new();
    let adapters = vec![("claude", agent.runner("acp"))];
    let daemon = Daemon::new(adapters, "[explain]\nagent = \"elsewhere\"\n");
    let session = daemon.running("claude", &agent.wake, "acp-1").await;

    assert!(!can_explain(&daemon.state, &session).await);
    let refused = daemon.explain(&session).await.expect_err("refused");
    assert_eq!(refused.reason(), Some("explainUnsupported"));
}

#[tokio::test]
async fn the_model_named_explains_and_one_the_agent_does_not_offer_fails() {
    for (model, name) in [
        ("claude-sonnet-5-5[low]", Some("Sonnet 5.5 (low)")),
        ("gpt-5", None),
    ] {
        let agent = Agent::new();
        let config = format!("[explain]\nmodel = \"{model}\"\n");
        let daemon = Daemon::new(vec![("claude", agent.runner("acp"))], &config);
        let session = daemon.running("claude", &agent.wake, "acp-1").await;
        agent.prompts.reply(ANSWER);

        daemon.explain(&session).await.expect("served");

        let ran = match daemon.explained(&session).await {
            ToolCallExplanation::Done { model, .. } => model,
            _ => None,
        };
        assert_eq!(ran.as_deref(), name);
        assert_eq!(agent.prompts.prompts().len(), usize::from(name.is_some()));
    }
}

#[tokio::test]
async fn only_a_command_the_session_holds_is_explained() {
    let agent = Agent::new();
    let daemon = Daemon::of(&agent);
    let session = daemon.running("claude", &agent.wake, "acp-1").await;
    let read = ToolCall::new("call_read", "Read notes.md").kind(ToolKind::Read);
    let early = ToolCall::new("call_early", "Terminal").kind(ToolKind::Execute);
    for call in [read, early] {
        let update = SessionUpdate::ToolCall(call);
        agent.wake.say("acp-1", update).expect("says");
    }
    until("both calls are held", async || {
        let sessions = daemon.state.sessions.lock().await;
        let transcript = sessions[&session].transcript.lock().await;
        transcript.iter().count() == 3
    })
    .await;

    for call in ["call_read", "call_early", "call_gone"] {
        let refused = ask(&daemon.state, &session, call).await.expect_err(call);
        assert_eq!(refused.code, uniji_protocol::error_code::INVALID_PARAMS);
    }
    let unknown = ask(&daemon.state, "claude:1:gone", CALL).await;
    assert!(unknown.is_err());
}
