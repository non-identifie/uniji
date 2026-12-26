//! `UserPromptSubmit` and `SessionStart`, which the daemon raises for the sessions it hosts and
//! the agent's own hook asks for in any other.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_config::{Hook, UserConfig};
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    CancelLog, ForkLog, Gate, PromptLog, cancellable_stub_runner, forking_stub_runner,
    harness_hooked, prompt_stub_runner,
};
use uniji_protocol::RpcError;
use uniji_protocol::daemon::{
    DaemonRequest, HookAnswer, RunHooksRequest, RunHooksResponse, StartSelfRequest,
};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{ContentBlock, PromptRequest};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ForkSessionRequest, NewSessionRequest, NewSessionResponse, OpenSessionRequest,
};
use uniji_protocol::session_options::{InitialSessionConfigOption, SessionConfigOptionValue};

const SOON: Duration = Duration::from_secs(20);

fn declared(source: &str) -> Vec<Hook> {
    UserConfig::parse(source, Path::new("config.toml"))
        .expect("the file is accepted")
        .hooks
}

fn entry(event: &str, handler: &str, value: &str, more: &str) -> String {
    let value = Value::from(value);
    format!("[[hooks]]\nevent = \"{event}\"\n{handler} = {value}\n{more}\n")
}

fn script(event: &str, script: &str, more: &str) -> String {
    let command = format!("sh -c {}", shell_words::quote(script));
    entry(event, "command", &command, more)
}

fn answering(event: &str, answer: &Value) -> String {
    let said = shell_words::quote(&answer.to_string()).into_owned();
    script(event, &format!("echo {said}"), "")
}

/// Appends what the hook read to `log`, one object a line.
fn logging(event: &str, log: &Path, more: &str) -> String {
    let log = shell_words::quote(log.to_str().unwrap()).into_owned();
    script(event, &format!("cat >> {log}; echo >> {log}"), more)
}

fn read(log: &Path) -> Vec<Value> {
    let text = match std::fs::read_to_string(log) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => panic!("{}: {error}", log.display()),
    };
    text.lines()
        .map(|line| serde_json::from_str(line).expect("one JSON object a line"))
        .collect()
}

struct Daemon {
    state: Arc<SharedState>,
    events: broadcast::Receiver<SequencedEvent>,
    prompts: PromptLog,
    dir: tempfile::TempDir,
}

impl Daemon {
    fn new(hooks: impl FnOnce(&Path) -> String) -> Self {
        Self::gated(None, hooks)
    }

    fn gated(gate: Option<Gate>, hooks: impl FnOnce(&Path) -> String) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let prompts = PromptLog::new();
        let runner = prompt_stub_runner("acp", gate, prompts.clone());
        let hooks = declared(&hooks(&dir.path().join("log")));
        let (state, events) = harness_hooked(
            dir.path().join("sessions"),
            vec![("claude".to_string(), runner)],
            hooks,
        );
        Self {
            state,
            events,
            prompts,
            dir,
        }
    }

    fn log(&self) -> Vec<Value> {
        read(&self.dir.path().join("log"))
    }

    async fn session(&self) -> String {
        new_session(&self.state, self.dir.path()).await
    }

    async fn prompt(&self, session_id: &str, text: &str) -> Result<Value, RpcError> {
        self.send(session_id, vec![ContentBlock::from(text)]).await
    }

    async fn send(&self, session_id: &str, prompt: Vec<ContentBlock>) -> Result<Value, RpcError> {
        let request = PromptRequest::new(session_id.to_string(), prompt);
        handle_request(ClientRequest::Prompt(request), &self.state).await
    }

    /// What the agent was sent, each prompt as its texts, once it has `count`.
    async fn sent(&self, count: usize) -> Vec<Vec<String>> {
        until(async || self.prompts.prompts().len() >= count).await;
        self.sent_so_far()
    }

    fn sent_so_far(&self) -> Vec<Vec<String>> {
        self.prompts
            .prompts()
            .iter()
            .map(|prompt| texts(prompt))
            .collect()
    }

    async fn ask(&self, input: Value) -> RunHooksResponse {
        let Value::Object(input) = input else {
            panic!("an event is an object");
        };
        let request = DaemonRequest::RunHooks(RunHooksRequest {
            input,
            adapter: None,
            cwd: None,
            timeout: None,
        });
        let ran = handle_daemon_request(request, &self.state).await;
        serde_json::from_value(ran.expect("answered")).expect("decodes")
    }

    async fn agents_own(&self, session_id: &str) -> String {
        let sessions = self.state.sessions.lock().await;
        let agents = sessions[session_id].acp_session_id.clone();
        agents.expect("the agent named its session")
    }

    fn notices(&mut self) -> Vec<String> {
        std::iter::from_fn(|| self.events.try_recv().ok())
            .filter_map(|sequenced| match sequenced.event {
                Event::SessionNotice(notice) => notice.notice.description,
                _ => None,
            })
            .collect()
    }
}

async fn new_session(state: &Arc<SharedState>, cwd: &Path) -> String {
    let request = NewSessionRequest {
        cwd: Some(cwd.to_path_buf()),
        ..NewSessionRequest::default()
    };
    let created = handle_request(ClientRequest::NewSession(request), state).await;
    session_of(created.expect("starts"))
}

fn session_of(created: Value) -> String {
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

fn texts<B: serde::Serialize>(prompt: &[B]) -> Vec<String> {
    let text = |block: &B| {
        let block = serde_json::to_value(block).ok()?;
        block["text"].as_str().map(str::to_string)
    };
    prompt.iter().filter_map(text).collect()
}

async fn until(met: impl AsyncFn() -> bool) {
    tokio::time::timeout(SOON, async {
        while !met().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("it happens soon");
}

const PROMPT: &str = "UserPromptSubmit";
const START: &str = "SessionStart";

#[tokio::test]
async fn a_denied_prompt_is_dropped_and_its_sender_told_why() {
    let daemon = Daemon::new(|log| {
        [
            logging(PROMPT, log, ""),
            script(
                PROMPT,
                "grep -q secret && { echo no secrets >&2; exit 2; }; exit 0",
                "",
            ),
        ]
        .concat()
    });
    let session = daemon.session().await;

    let refused = daemon
        .prompt(&session, "the secret")
        .await
        .expect_err("refused");
    let refused = serde_json::to_value(&refused).expect("encodes");
    assert_eq!(refused["data"]["reason"], "promptDenied");
    assert_eq!(refused["data"]["detail"], "no secrets");

    daemon.prompt(&session, "the plan").await.expect("accepted");
    assert_eq!(daemon.sent(1).await, [["the plan"]]);
    let opened = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session.clone(),
            limit: None,
        }),
        &daemon.state,
    );
    let opened = opened.await.expect("opens").to_string();
    assert!(!opened.contains("the secret"), "{opened}");

    let read = daemon.log();
    assert_eq!(read[0]["hook_event_name"], PROMPT);
    assert_eq!(read[0]["prompt"], "the secret");
    assert_eq!(read[0]["session_id"], session.as_str());
    assert_eq!(read[0]["agent"], "claude");
}

#[tokio::test]
async fn an_updated_input_replaces_the_text_for_the_agent_and_the_guards_after() {
    let daemon = Daemon::new(|log| {
        let rewrite = json!({"decision": "allow", "updated_input": "fix the bug"});
        [answering(PROMPT, &rewrite), logging(PROMPT, log, "")].concat()
    });
    let session = daemon.session().await;
    let link = json!({"type": "resource_link", "name": "a.rs", "uri": "file:///a.rs"});
    let prompt =
        json!([{"type": "text", "text": "fix teh"}, link, {"type": "text", "text": "bug"}]);
    let prompt = serde_json::from_value(prompt).expect("blocks");

    daemon.send(&session, prompt).await.expect("accepted");

    assert_eq!(daemon.sent(1).await, [["fix the bug"]]);
    assert!(format!("{:?}", daemon.prompts.prompts()).contains("a.rs"));
    assert_eq!(daemon.log()[0]["prompt"], "fix the bug");
}

#[tokio::test]
async fn an_updated_input_is_taken_to_the_letter_and_an_empty_one_is_a_failure() {
    let rewriting = |text: &str| {
        let answer = json!({"updated_input": text}).to_string();
        Daemon::new(|log| {
            let file = log.with_file_name("answer");
            std::fs::write(&file, answer).expect("writes");
            let command = format!("cat {}", shell_words::quote(file.to_str().unwrap()));
            entry(PROMPT, "command", &command, "on-failure = \"deny\"")
        })
    };
    let exact = "    indented\n\n";
    let daemon = rewriting(exact);
    let session = daemon.session().await;
    daemon.prompt(&session, "go").await.expect("accepted");
    assert_eq!(daemon.sent(1).await, [[exact]]);

    let daemon = rewriting(" \n");
    let session = daemon.session().await;
    let refused = daemon.prompt(&session, "go").await.expect_err("denied");
    let said = refused.to_string();
    assert!(said.contains("`updated_input` is empty"), "{said}");
    assert_eq!(daemon.sent_so_far(), [] as [Vec<String>; 0]);
}

#[tokio::test]
async fn an_additional_context_is_appended_as_a_block() {
    let daemon = Daemon::new(|_| {
        [
            answering(PROMPT, &json!({"additional_context": "on main"})),
            answering(PROMPT, &json!({"additional_context": "two files changed"})),
        ]
        .concat()
    });
    let session = daemon.session().await;

    daemon.prompt(&session, "commit").await.expect("accepted");

    assert_eq!(
        daemon.sent(1).await,
        [["commit", "on main\n\ntwo files changed"]]
    );
}

#[tokio::test]
async fn a_failing_hook_lets_the_prompt_go_and_says_so_to_both() {
    let mut daemon = Daemon::new(|_| script(PROMPT, "echo $((40+2)) >&2; exit 1", ""));
    let session = daemon.session().await;

    daemon.prompt(&session, "go").await.expect("accepted");

    let sent = daemon.sent(1).await;
    assert_eq!(sent[0][0], "go");
    assert!(sent[0][1].contains("failed, so it had no say"), "{sent:?}");
    assert!(!sent[0][1].contains("42"), "{sent:?}");
    assert_eq!(daemon.notices().len(), 1);

    let closed = Daemon::new(|_| script(PROMPT, "exit 1", "on-failure = \"deny\""));
    let session = closed.session().await;
    closed.prompt(&session, "go").await.expect_err("refused");
}

#[tokio::test]
async fn prompts_keep_their_order_while_a_hook_holds_the_first() {
    let daemon = Daemon::new(|_| script(PROMPT, "grep -q first && sleep 0.5; exit 0", ""));
    let session = daemon.session().await;

    let (first, second) = tokio::join!(biased; daemon.prompt(&session, "first"), async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        daemon.prompt(&session, "second").await
    });
    first.expect("accepted");
    second.expect("accepted");

    let sent = daemon.sent(2).await.concat();
    let at = |text| sent.iter().position(|sent| sent == text);
    assert!(at("first") < at("second"), "{sent:?}");
}

#[tokio::test]
async fn a_side_chat_judges_the_prompt_it_is_handed() {
    let daemon = Daemon::new(|_| {
        "[[hooks]]\nevent = \"UserPromptSubmit\"\n\
         side-chat = { context = \"none\", mode = \"ask-first\", prompt = \"Is it safe?\" }\n"
            .to_string()
    });
    let session = daemon.session().await;

    daemon
        .prompt(&session, "drop the table")
        .await
        .expect("accepted");

    let sent = daemon.sent(2).await;
    assert!(sent[0].concat().contains("drop the table"), "{sent:?}");
    assert!(sent[0].concat().contains("Is it safe?"), "{sent:?}");
    assert_eq!(sent[1][0], "drop the table", "the side chat raised no hook");
}

#[tokio::test]
async fn a_request_dropped_while_its_side_chat_answers_leaves_no_session() {
    let dir = tempfile::tempdir().unwrap();
    let cancels = CancelLog::new();
    let runner = cancellable_stub_runner("acp", Some(Gate::closed()), cancels.clone());
    let hooks = declared(
        "[[hooks]]\nevent = \"UserPromptSubmit\"\n\
         side-chat = { context = \"none\", mode = \"ask-first\", prompt = \"Is it safe?\" }\n",
    );
    let (state, _events) = harness_hooked(
        dir.path().join("sessions"),
        vec![("claude".to_string(), runner)],
        hooks,
    );
    let Value::Object(input) = json!({
        "hook_event_name": "UserPromptSubmit",
        "agent": "claude",
        "session_id": "",
        "prompt": "drop the table",
    }) else {
        unreachable!("an object");
    };
    let request = DaemonRequest::RunHooks(RunHooksRequest {
        input,
        adapter: None,
        cwd: None,
        timeout: None,
    });
    let asking = {
        let state = state.clone();
        tokio::spawn(async move { handle_daemon_request(request, &state).await })
    };
    until(async || {
        let sessions = state.sessions.lock().await;
        sessions.values().any(|entry| {
            entry
                .turn
                .as_ref()
                .is_some_and(uniji_daemon::state::TurnControl::is_running)
        })
    })
    .await;

    asking.abort();

    until(async || state.sessions.lock().await.is_empty()).await;
    until(async || !cancels.sessions().is_empty()).await;
}

#[tokio::test]
async fn a_new_session_is_sent_the_first_continue_ahead_of_its_own_prompt() {
    let daemon = Daemon::new(|log| {
        [
            script(START, "sleep 0.3", ""),
            logging(START, log, ""),
            entry(START, "followup", "read the notes", "source = \"new\""),
            entry(START, "skill", "standup", ""),
            logging(PROMPT, &log.with_file_name("prompts"), ""),
        ]
        .concat()
    });
    let session = daemon.session().await;
    daemon.prompt(&session, "fix it").await.expect("accepted");

    let sent = daemon.sent(2).await;
    assert_eq!(sent, [["read the notes"], ["fix it"]]);
    let started = daemon.log();
    assert_eq!(started.len(), 1);
    assert_eq!(started[0]["source"], "new");
    assert_eq!(started[0]["session_id"], session.as_str());
    assert_eq!(started[0]["session"]["sessionId"], session.as_str());

    let guarded = read(&daemon.dir.path().join("prompts"));
    assert_eq!(guarded.len(), 1, "a hook's own prompt is no one's to guard");
    assert_eq!(guarded[0]["prompt"], "fix it");
    let title = daemon.state.sessions.lock().await[&session].label.clone();
    assert_eq!(title, "fix it", "a hook's prompt names nothing");
}

#[tokio::test]
async fn a_prompt_sent_as_a_session_is_first_listed_waits_for_its_start() {
    let daemon = Daemon::new(|_| {
        [
            script(START, "sleep 0.3", ""),
            entry(START, "followup", "read the notes", ""),
        ]
        .concat()
    });
    let mut events = daemon.events.resubscribe();
    let first_sight = async {
        loop {
            let sequenced = events.recv().await.expect("an event");
            if let Event::SessionChanged(changed) = sequenced.event {
                break daemon.prompt(&changed.session.id, "fix it").await;
            }
        }
    };
    let request = NewSessionRequest {
        cwd: Some(daemon.dir.path().to_path_buf()),
        config_options: vec![InitialSessionConfigOption::new(
            "model",
            SessionConfigOptionValue::Id { value: "m".into() },
        )],
        ..NewSessionRequest::default()
    };
    let creating = handle_request(ClientRequest::NewSession(request), &daemon.state);
    let both = async { tokio::join!(first_sight, creating) };
    let (prompted, created) = tokio::time::timeout(SOON, both)
        .await
        .expect("the session is listed and takes the prompt");
    prompted.expect("accepted");
    created.expect("starts");
    assert_eq!(daemon.sent(2).await, [["read the notes"], ["fix it"]]);
}

#[tokio::test]
async fn a_source_narrows_a_start_and_a_fork_is_sent_its_continue() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("log");
    let every = dir.path().join("every");
    let hooks = [
        logging(START, &log, "source = \"fork\""),
        logging(START, &every, ""),
        entry(START, "followup", "you are a fork", "source = \"fork\""),
    ];
    let reader = uniji_daemon::testing::cut_reader_packages().remove(0);
    let (state, _events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            forking_stub_runner("acp", reader, ForkLog::new()),
        )],
        declared(&hooks.concat()),
    );
    let source = new_session(&state, dir.path()).await;
    until(async || read(&every).len() == 1).await;
    assert_eq!(read(&log), [] as [Value; 0], "a new session is not a fork");

    let forked = handle_request(
        ClientRequest::Fork(ForkSessionRequest::new(source.clone())),
        &state,
    );
    let forked = session_of(forked.await.expect("forks"));

    until(async || {
        let sessions = state.sessions.lock().await;
        let transcript = sessions[&forked].transcript.lock().await;
        transcript.iter().any(|entry| {
            serde_json::to_string(entry).is_ok_and(|entry| entry.contains("you are a fork"))
        })
    })
    .await;
    let started = read(&log);
    assert_eq!(started.len(), 1, "{started:?}");
    assert_eq!(started[0]["source"], "fork");
    assert_eq!(started[0]["session_id"], forked.as_str());
}

#[tokio::test]
async fn another_agents_first_prompt_is_guarded_too() {
    let daemon = Daemon::new(|log| logging(PROMPT, log, ""));
    let parent = daemon.session().await;
    let tokens = daemon.state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    tokens.bind(&token, parent);

    let request = DaemonRequest::StartSelf(StartSelfRequest {
        token,
        prompt: Some("review it".to_string()),
        ..StartSelfRequest::default()
    });
    let child = handle_daemon_request(request, &daemon.state).await;
    let child = session_of(child.expect("starts"));

    let read = daemon.log();
    assert_eq!(read.len(), 1);
    assert_eq!(read[0]["session_id"], child.as_str());
}

fn prompt_in(agents_session: &str) -> Value {
    json!({
        "hook_event_name": PROMPT, "agent": "claude", "agent_session_id": agents_session,
        "cwd": "/", "prompt": "go",
    })
}

fn start_in(agents_session: &str, source: &str) -> Value {
    json!({
        "hook_event_name": START, "agent": "claude", "agent_session_id": agents_session,
        "cwd": "/", "source": source,
    })
}

#[tokio::test]
async fn the_daemon_answers_nothing_for_a_session_it_hosts_and_runs_the_hooks_of_any_other() {
    let daemon = Daemon::new(|log| {
        [
            logging(PROMPT, log, ""),
            answering(PROMPT, &json!({"decision": "deny", "reason": "no"})),
            logging(START, log, ""),
            entry(START, "followup", "read the notes", ""),
        ]
        .concat()
    });
    let session = daemon.session().await;
    until(async || daemon.log().len() == 1).await;
    let agents = daemon.agents_own(&session).await;

    for hosted in [prompt_in(&agents), start_in(&agents, "new")] {
        let ran = daemon.ask(hosted).await;
        assert_eq!(ran.answer, HookAnswer::default());
    }
    assert_eq!(
        daemon.log().len(),
        1,
        "the daemon had raised the start itself"
    );

    let denied = daemon.ask(prompt_in("elsewhere")).await.answer;
    assert_eq!(denied.reason.as_deref(), Some("no"));
    let started = daemon.ask(start_in("elsewhere", "new")).await.answer;
    assert_eq!(started.reason.as_deref(), Some("read the notes"));
    let resumed = daemon.ask(start_in("elsewhere", "resume")).await.answer;
    assert_eq!(resumed, HookAnswer::default(), "a resume spends no turn");
    let read = daemon.log();
    assert_eq!(read.len(), 4);
    assert_eq!(read[1].get("session_id"), None);
    assert_eq!(read[3]["source"], "resume");
}
