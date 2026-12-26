//! The hooks of a tool event, asked for on the daemon's socket and run with no daemon at all.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rustix::process::{Pid, test_kill_process};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::broadcast;
use uniji_client::WebSocketLink;
use uniji_client::daemon::Connection;
use uniji_config::{Hook, HookInput, UserConfig};
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::agent_plugins::Found;
use uniji_daemon::hooks::{Caller, run_alone};
use uniji_daemon::ipc::{self, handle_request};
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::shim::Agent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    CancelLog, Gate, PromptLog, Wake, WebSocketDaemon, cancellable_stub_runner, harness_hooked,
    waking_stub_runner,
};
use uniji_protocol::daemon::{
    DaemonRequest, HookDecision, Profile, RunHooksRequest, RunHooksResponse, initialize_as,
};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse, SetSessionTitleRequest};
use uniji_protocol::{Envelope, ResponsePayload, RpcError, error_code};

const SOON: Duration = Duration::from_secs(5);
/// Past a hook's 30s default timeout, so the daemon's own failure is answered first.
const ANSWERED: Duration = Duration::from_secs(60);

fn declared(source: &str) -> Vec<Hook> {
    UserConfig::parse(source, Path::new("config.toml"))
        .expect("the file is accepted")
        .hooks
}

/// One entry whose command is `script`, run by a shell.
fn entry(event: &str, script: &str, more: &str) -> String {
    let command = toml_text(&format!("sh -c {}", shell_words::quote(script)));
    format!("[[hooks]]\nevent = \"{event}\"\ncommand = {command}\n{more}\n")
}

fn toml_text(text: &str) -> String {
    Value::from(text).to_string()
}

fn before(script: &str) -> String {
    entry("PreToolUse", script, "")
}

fn answering(answer: &Value) -> String {
    before(&format!("echo {}", shell_words::quote(&answer.to_string())))
}

fn shell_call(command: &str) -> Value {
    json!({
        "hook_event_name": "PreToolUse", "agent": "claude", "tool_use_id": "u1",
        "tool_name": "Bash", "tool_input": {"command": command},
        "tool_profile": {"name": "shell", "input": {"command": command}},
    })
}

fn shell_ended(command: &str) -> Value {
    let mut ended = shell_call(command);
    ended["hook_event_name"] = json!("PostToolUse");
    ended["tool_result"] = json!({"stdout": "a"});
    ended["tool_profile"]["result"] = json!({"output": "a", "exit_code": 0});
    ended
}

async fn answer_to(
    connection: &mut Connection,
    request: &DaemonRequest,
) -> Result<RunHooksResponse, RpcError> {
    let (asked, _) = connection
        .writer
        .send_method(request.method(), request.params())
        .await
        .expect("sends");
    let answered = async {
        loop {
            let line = connection
                .lines
                .next_line()
                .await
                .expect("reads")
                .expect("the connection stays open");
            let envelope = serde_json::from_slice(line.as_ref()).expect("an envelope");
            if let Envelope::Response { id, payload } = envelope
                && id == Some(asked.clone())
            {
                return match payload {
                    ResponsePayload::Result(answer) => {
                        Ok(serde_json::from_value(answer).expect("decodes"))
                    }
                    ResponsePayload::Error(error) => Err(error),
                    _ => panic!("an unknown payload"),
                };
            }
        }
    };
    tokio::time::timeout(ANSWERED, answered)
        .await
        .expect("the daemon answers")
}

struct Daemon {
    state: Arc<SharedState>,
    events: broadcast::Receiver<SequencedEvent>,
    socket: PathBuf,
    dir: tempfile::TempDir,
}

impl Daemon {
    fn new(hooks: &str) -> Self {
        Self::running(
            hooks,
            cancellable_stub_runner("acp", None, CancelLog::new()),
        )
    }

    /// One whose agent notes its prompts and ends no turn before `gate` opens.
    fn watched(hooks: &str, gate: &Gate, prompts: &PromptLog) -> Self {
        let gate = Some(gate.clone());
        Self::running(
            hooks,
            waking_stub_runner(
                "acp",
                gate,
                CancelLog::new(),
                Wake::new(),
                prompts.clone(),
                None,
            ),
        )
    }

    fn running(hooks: &str, runner: AdapterRunner) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("sessions")).expect("the sessions directory");
        let (state, events) = harness_hooked(
            dir.path().join("sessions"),
            vec![("claude".to_string(), runner)],
            declared(hooks),
        );
        let socket = dir.path().join("uniji.sock");
        let listener = ipc::bind(&socket).expect("binds");
        tokio::spawn(ipc::serve_on(listener, Arc::clone(&state)));
        Self {
            state,
            events,
            socket,
            dir,
        }
    }

    async fn ask(&self, input: Value) -> Result<RunHooksResponse, RpcError> {
        let Value::Object(input) = input else {
            panic!("an event is an object");
        };
        let request = DaemonRequest::RunHooks(RunHooksRequest {
            input,
            adapter: None,
            cwd: None,
            timeout: None,
        });
        let client = uniji_protocol::initialize::Implementation::new("shim", "0");
        let mut connection = uniji_client::daemon::connect_existing(&self.socket, &client)
            .await
            .expect("connects")
            .expect("a daemon listens");
        answer_to(&mut connection, &request).await
    }

    async fn answer(&self, input: Value) -> RunHooksResponse {
        self.ask(input).await.expect("answered")
    }

    async fn session(&self) -> (String, String) {
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &self.state,
        )
        .await
        .expect("starts");
        let session_id = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        let agents_own = self.state.sessions.lock().await[&session_id]
            .acp_session_id
            .clone()
            .expect("the agent named its session");
        (session_id, agents_own)
    }
}

async fn prompt(daemon: &Daemon, session_id: &str, text: &str) {
    let prompt = PromptRequest::text(session_id.to_string(), text.to_string());
    handle_request(ClientRequest::Prompt(prompt), &daemon.state)
        .await
        .expect("accepted");
}

async fn prompted(prompts: &PromptLog, count: usize) -> Vec<String> {
    tokio::time::timeout(SOON, async {
        while prompts.prompts().len() < count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("not {count} prompts: {:?}", prompts.prompts()));
    let prompts = prompts.prompts();
    let text = |block| serde_json::to_value(block).expect("encodes")["text"].clone();
    prompts
        .iter()
        .flatten()
        .filter_map(|block| text(block).as_str().map(str::to_string))
        .collect()
}

/// `call`, as the shim of an agent that takes no text on a call hands it on.
fn from_one_taking_no_text(mut call: Value, agents_own: &str) -> Value {
    let takes_none = Agent::ALL
        .into_iter()
        .find(|agent| !agent.takes_context_on_a_call());
    call["agent"] = json!(takes_none.expect("an agent of the shim").name());
    call["agent_session_id"] = json!(agents_own);
    call
}

const SAID: &str = "A hook on your `Bash` call says: ";

#[tokio::test]
async fn text_for_an_agent_that_takes_none_on_a_call_is_one_prompt_once_the_turn_ends() {
    let after = entry(
        "PostToolUse",
        "echo '{\"additional_context\": \"after\"}'",
        "",
    );
    let hooks = [answering(&json!({"additional_context": "before"})), after].concat();
    let (gate, prompts) = (Gate::closed(), PromptLog::new());
    let daemon = Daemon::watched(&hooks, &gate, &prompts);
    let (session_id, agents_own) = daemon.session().await;
    prompt(&daemon, &session_id, "work").await;
    prompted(&prompts, 1).await;
    for call in [shell_call("a"), shell_call("b"), shell_ended("a")] {
        let ran = daemon
            .answer(from_one_taking_no_text(call, &agents_own))
            .await;
        assert_eq!(ran, RunHooksResponse::default());
    }
    let more = prompt(&daemon, &session_id, "more");
    let opened = async {
        let turn = daemon.state.sessions.lock().await[&session_id].turn.clone();
        let turn = turn.expect("the session runs turns");
        while turn.accepted_turns() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        gate.open();
    };
    let both = async { tokio::join!(more, opened) };
    tokio::time::timeout(SOON, both).await.expect("queues");

    let context = format!("{SAID}before\n\n{SAID}after");
    assert_eq!(
        prompted(&prompts, 3).await,
        ["work", "more", &context],
        "a prompt already queued goes first"
    );
}

#[tokio::test]
async fn text_on_a_call_goes_before_what_a_turn_end_hook_asks() {
    let stop = "[[hooks]]\nevent = \"Stop\"\nfollowup = \"verify it\"\n";
    let hooks = [&answering(&json!({"additional_context": "seen"})), stop].concat();
    let (gate, prompts) = (Gate::closed(), PromptLog::new());
    let daemon = Daemon::watched(&hooks, &gate, &prompts);
    let (session_id, agents_own) = daemon.session().await;
    prompt(&daemon, &session_id, "work").await;
    daemon
        .answer(from_one_taking_no_text(shell_call("a"), &agents_own))
        .await;
    gate.open();
    let asked = prompted(&prompts, 2).await;
    assert_eq!(asked[1], format!("{SAID}seen\n\nverify it"));
}

#[tokio::test]
async fn text_on_a_call_of_a_turn_a_hook_started_starts_no_other() {
    let start = "[[hooks]]\nevent = \"SessionStart\"\nfollowup = \"read this\"\n";
    let hooks = [&answering(&json!({"additional_context": "seen"})), start].concat();
    let (gate, prompts) = (Gate::closed(), PromptLog::new());
    let daemon = Daemon::watched(&hooks, &gate, &prompts);
    let (session_id, agents_own) = daemon.session().await;
    prompted(&prompts, 1).await;
    daemon
        .answer(from_one_taking_no_text(shell_call("a"), &agents_own))
        .await;
    gate.open();
    ended(&daemon, 1).await;
    prompt(&daemon, &session_id, "work").await;
    ended(&daemon, 2).await;
    prompt(&daemon, &session_id, "more").await;
    assert_eq!(prompted(&prompts, 3).await, ["read this", "work", "more"]);
}

#[tokio::test]
async fn text_on_a_call_goes_with_the_turn_a_person_cancels() {
    let hooks = answering(&json!({"additional_context": "seen"}));
    let (gate, prompts) = (Gate::closed(), PromptLog::new());
    let daemon = Daemon::watched(&hooks, &gate, &prompts);
    let (session_id, agents_own) = daemon.session().await;
    prompt(&daemon, &session_id, "work").await;
    prompted(&prompts, 1).await;
    daemon
        .answer(from_one_taking_no_text(shell_call("a"), &agents_own))
        .await;
    let cancel = CancelSessionNotification::new(session_id.clone());
    ipc::cancel_session(cancel, &daemon.state)
        .await
        .expect("cancels");
    ended(&daemon, 1).await;
    gate.open();
    prompt(&daemon, &session_id, "more").await;
    ended(&daemon, 2).await;
    prompt(&daemon, &session_id, "last").await;
    assert_eq!(prompted(&prompts, 3).await, ["work", "more", "last"]);
}

#[tokio::test]
async fn text_a_hook_gives_after_its_turn_was_cancelled_is_not_kept() {
    let dir = tempfile::tempdir().expect("a directory");
    let (started, go) = (dir.path().join("started"), dir.path().join("go"));
    let quoted = |path: &Path| shell_words::quote(path.to_str().unwrap()).into_owned();
    let hooks = before(&format!(
        "touch {}; while [ ! -e {} ]; do sleep 0.01; done; echo '{{\"additional_context\": \"late\"}}'",
        quoted(&started),
        quoted(&go)
    ));
    let (gate, prompts) = (Gate::closed(), PromptLog::new());
    let daemon = Daemon::watched(&hooks, &gate, &prompts);
    let (session_id, agents_own) = daemon.session().await;
    prompt(&daemon, &session_id, "work").await;
    prompted(&prompts, 1).await;
    let cancelled = async {
        while !started.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let cancel = CancelSessionNotification::new(session_id.clone());
        ipc::cancel_session(cancel, &daemon.state)
            .await
            .expect("cancels");
        ended(&daemon, 1).await;
        std::fs::write(&go, "").expect("writes");
    };
    let call = daemon.answer(from_one_taking_no_text(shell_call("a"), &agents_own));
    let both = async { tokio::join!(call, cancelled) };
    let (ran, ()) = tokio::time::timeout(SOON, both).await.expect("answers");
    assert_eq!(ran, RunHooksResponse::default());
    gate.open();
    prompt(&daemon, &session_id, "more").await;
    ended(&daemon, 2).await;
    prompt(&daemon, &session_id, "last").await;
    assert_eq!(prompted(&prompts, 3).await, ["work", "more", "last"]);
}

#[tokio::test]
async fn text_stays_with_a_rewrite_the_agent_will_refuse() {
    let rewrite = json!({"updated_input": {"other": "x"}, "additional_context": "why"});
    let daemon = Daemon::new(&answering(&rewrite));
    let (_, agents_own) = daemon.session().await;
    let ran = daemon
        .answer(from_one_taking_no_text(shell_call("a"), &agents_own))
        .await;
    assert_eq!(ran.answer.additional_context.as_deref(), Some("why"));
}

#[tokio::test]
async fn a_refusal_keeps_its_text_and_so_does_an_agent_that_takes_it() {
    let deny = json!({"decision": "deny", "reason": "no", "additional_context": "why"});
    let daemon = Daemon::new(&answering(&deny));
    let (_, agents_own) = daemon.session().await;
    let refused = daemon
        .answer(from_one_taking_no_text(shell_call("a"), &agents_own))
        .await;
    assert_eq!(refused.answer.additional_context.as_deref(), Some("why"));

    let daemon = Daemon::new(&answering(&json!({"additional_context": "seen"})));
    let (_, agents_own) = daemon.session().await;
    let mut call = shell_call("a");
    call["agent_session_id"] = json!(agents_own);
    let told = daemon.answer(call.clone()).await;
    assert_eq!(told.answer.additional_context.as_deref(), Some("seen"));
    let elsewhere = daemon
        .answer(from_one_taking_no_text(call, "never-heard-of"))
        .await;
    assert_eq!(elsewhere.answer.additional_context.as_deref(), Some("seen"));
}

/// Waits until `turns` turns of the one session are recorded as ended.
async fn ended(daemon: &Daemon, turns: usize) {
    let sessions = daemon.dir.path().join("sessions");
    tokio::time::timeout(SOON, async {
        loop {
            let files = std::fs::read_dir(&sessions).expect("lists");
            let held: usize = files
                .map(|file| {
                    let file = file.expect("lists").path();
                    read_if_there(&file).matches("_sh.uniji/turn_end").count()
                })
                .sum();
            if held >= turns {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turns end");
}

fn append(path: &Path) -> String {
    format!(
        "cat >> {0}; echo >> {0}",
        shell_words::quote(path.to_str().unwrap())
    )
}

/// What `path` holds, nothing when it is not there.
fn read_if_there(path: &Path) -> String {
    match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => panic!("{}: {error}", path.display()),
    }
}

fn lines(path: &Path) -> Vec<Value> {
    read_if_there(path)
        .lines()
        .map(|line| serde_json::from_str(line).expect("one JSON object a line"))
        .collect()
}

#[tokio::test]
async fn guards_run_in_file_order_and_stop_at_the_first_answer_that_is_not_allow() {
    let log = tempfile::tempdir().unwrap();
    let ran = log.path().join("ran");
    let say = |name: &str, answer: Value| {
        before(&format!(
            "echo {name} >> {}; echo {}",
            shell_words::quote(ran.to_str().unwrap()),
            shell_words::quote(&answer.to_string())
        ))
    };
    for (word, decision) in [("deny", HookDecision::Deny), ("ask", HookDecision::Ask)] {
        let daemon = Daemon::new(
            &[
                say(
                    "first",
                    json!({"decision": "allow", "additional_context": "seen"}),
                ),
                say("second", json!({"decision": word, "reason": "not on main"})),
                say("third", json!({"decision": "allow"})),
            ]
            .concat(),
        );

        let answered = daemon.answer(shell_call("git push")).await;

        assert_eq!(answered.answer.decision, Some(decision));
        assert_eq!(answered.answer.reason.as_deref(), Some("not on main"));
        assert_eq!(answered.answer.additional_context.as_deref(), Some("seen"));
        assert_eq!(answered.failures, []);
        assert_eq!(std::fs::read_to_string(&ran).unwrap(), "first\nsecond\n");
        std::fs::remove_file(&ran).unwrap();
    }
}

#[tokio::test]
async fn an_updated_input_reaches_the_guards_after_it_and_the_caller() {
    let log = tempfile::tempdir().unwrap();
    let seen = log.path().join("seen");
    let daemon = Daemon::new(
        &[
            answering(&json!({"updated_input": {"command": "rtk git status"}})),
            entry("PreToolUse", &append(&seen), "tool = \"shell\""),
        ]
        .concat(),
    );

    let answered = daemon.answer(shell_call("git status")).await;

    let [read] = &lines(&seen)[..] else {
        panic!("the second guard ran once");
    };
    assert_eq!(read["tool_input"], json!({"command": "rtk git status"}));
    assert_eq!(
        read["tool_profile"]["input"],
        json!({"command": "rtk git status"})
    );
    assert_eq!(
        serde_json::to_value(&answered).expect("encodes"),
        json!({"answer": {"updated_input": {"command": "rtk git status"}}, "failures": []}),
        "a rewrite with no decision is no `allow`"
    );
}

#[tokio::test]
async fn a_rewrite_keeps_only_its_own_allow() {
    let allow = json!({"decision": "allow", "reason": "safe"});
    let rewrite = json!({"updated_input": {"command": "rtk ls"}});
    let allowed_rewrite = json!({"decision": "allow", "updated_input": {"command": "rtk ls"}});
    for (guards, decision, reason) in [
        (vec![&allow, &rewrite], None, None),
        (
            vec![&allow, &allowed_rewrite],
            Some(HookDecision::Allow),
            None,
        ),
        (
            vec![&rewrite, &allow],
            Some(HookDecision::Allow),
            Some("safe"),
        ),
    ] {
        let hooks: String = guards.iter().map(|answer| answering(answer)).collect();

        let answered = Daemon::new(&hooks).answer(shell_call("ls")).await.answer;

        assert_eq!(answered.decision, decision, "{guards:?}");
        assert_eq!(answered.reason.as_deref(), reason, "{guards:?}");
        assert_eq!(answered.updated_input, Some(json!({"command": "rtk ls"})));
    }
}

#[tokio::test]
async fn only_the_daemons_own_socket_runs_hooks() {
    let daemon = Daemon::new(
        "[[hooks]]\nevent = \"PreToolUse\"\ncommand = \"a\"\ntimeout = 100\n\
         [[hooks]]\nevent = \"PreToolUse\"\ncommand = \"b\"\n\
         [[hooks]]\nevent = \"PostToolUse\"\ncommand = \"c\"\ntimeout = 60\n",
    );
    let shim = uniji_protocol::initialize::Implementation::new("shim", "0");
    let declares = |initialized: &uniji_protocol::initialize::InitializeResponse| {
        let meta = initialized.capabilities.meta.as_ref();
        meta.is_some_and(|meta| meta.contains_key(uniji_protocol::daemon::key::RUN_HOOKS))
    };
    let local = uniji_client::daemon::connect_existing(&daemon.socket, &shim)
        .await
        .expect("connects")
        .expect("a daemon listens");
    assert!(declares(&local.initialized));
    let meta = local.initialized.capabilities.meta.as_ref();
    let capability = meta.and_then(|meta| meta.get(uniji_protocol::daemon::key::RUN_HOOKS));
    assert_eq!(capability, Some(&json!({"timeout": 130})));

    let listening = WebSocketDaemon::admitting_to("paired", Arc::clone(&daemon.state))
        .await
        .expect("listens");
    let link = WebSocketLink::connect(&listening.address(), Some("paired"))
        .await
        .expect("connects");
    let mut remote = uniji_client::handshake(link, &shim).await.expect("greets");
    assert!(!declares(&remote.initialized));
    let Value::Object(input) = shell_call("ls") else {
        panic!("an event is an object");
    };
    let request = DaemonRequest::RunHooks(RunHooksRequest {
        input,
        adapter: None,
        cwd: None,
        timeout: None,
    });
    let refused = answer_to(&mut remote, &request).await.expect_err("refused");
    assert_eq!(refused.code, error_code::METHOD_NOT_GRANTED);
}

#[tokio::test]
async fn a_guard_after_a_rewrite_with_no_portable_view_still_runs_and_reads_no_stale_one() {
    let log = tempfile::tempdir().unwrap();
    let seen = log.path().join("seen");
    let daemon = Daemon::new(
        &[
            answering(&json!({"updated_input": {"file_path": "/b"}})),
            entry("PreToolUse", &append(&seen), "tool = \"file.read\""),
        ]
        .concat(),
    );

    daemon
        .answer(json!({
            "hook_event_name": "PreToolUse", "agent": "claude", "tool_use_id": "u1",
            "tool_name": "Read", "tool_input": {"file_path": "/a"},
            "tool_profile": {"name": "file.read", "input": {"path": "/a"}},
        }))
        .await;

    let [read] = &lines(&seen)[..] else {
        panic!("the second guard ran once");
    };
    assert_eq!(read["tool_input"], json!({"file_path": "/b"}));
    assert!(read.get("tool_profile").is_none(), "{read}");
}

#[tokio::test]
async fn exit_2_denies_with_standard_error_as_the_reason() {
    let daemon = Daemon::new(&before("echo 'run the tests first' >&2; exit 2"));

    let answered = daemon.answer(shell_call("git commit")).await;

    assert_eq!(answered.answer.decision, Some(HookDecision::Deny));
    assert_eq!(
        answered.answer.reason.as_deref(),
        Some("run the tests first")
    );
    assert_eq!(answered.failures, []);
}

#[tokio::test]
async fn exit_2_denies_however_much_was_printed() {
    let flood = "head -c 100000 /dev/zero | tr '\\0' x";
    let daemon = Daemon::new(&before(&format!("{flood}; echo no >&2; exit 2")));

    let answered = daemon.answer(shell_call("git commit")).await;

    assert_eq!(answered.answer.decision, Some(HookDecision::Deny));
    assert_eq!(answered.answer.reason.as_deref(), Some("no"));
    assert_eq!(answered.failures, []);
}

async fn failing_reads_as_allow_unless_denied(script: &str, more: &str, said: &str) {
    let after = answering(&json!({"additional_context": "went on"}));
    let open = Daemon::new(&[entry("PreToolUse", script, more), after.clone()].concat());
    let answered = open.answer(shell_call("ls")).await;
    assert_eq!(answered.answer.decision, None);
    assert_eq!(
        answered.answer.additional_context.as_deref(),
        Some("went on")
    );
    let [failure] = &answered.failures[..] else {
        panic!("one failure: {answered:?}");
    };
    assert!(failure.detail.contains(said), "{failure:?}");
    assert!(failure.hook.starts_with("sh -c"), "{failure:?}");

    let more = format!("{more}\non-failure = \"deny\"");
    let closed = Daemon::new(&[entry("PreToolUse", script, &more), after].concat());
    let answered = closed.answer(shell_call("ls")).await;
    assert_eq!(answered.answer.decision, Some(HookDecision::Deny));
    let reason = answered.answer.reason.expect("a reason");
    assert!(reason.contains(said), "{reason}");
    assert_eq!(answered.answer.additional_context, None);
    assert_eq!(answered.failures.len(), 1);
}

#[tokio::test]
async fn a_guard_that_crashes_allows_unless_on_failure_denies() {
    failing_reads_as_allow_unless_denied("echo broken >&2; exit 1", "", "exited with 1: broken")
        .await;
}

#[tokio::test]
async fn a_guard_that_times_out_allows_unless_on_failure_denies() {
    failing_reads_as_allow_unless_denied("sleep 30", "timeout = 1", "did not finish in 1s").await;
}

#[tokio::test]
async fn a_guard_with_bad_output_allows_unless_on_failure_denies() {
    for output in [
        "not json",
        r#"{"decision":"continue","reason":"x"}"#,
        r#"{"decision":"allow","updatedInput":{}}"#,
        r#"{"additional_context":3}"#,
    ] {
        let script = format!("echo {}", shell_words::quote(output));
        failing_reads_as_allow_unless_denied(&script, "", "gave output Uniji cannot read").await;
    }
}

#[tokio::test]
async fn a_deny_or_an_ask_stands_whatever_else_the_object_carries() {
    for (word, decision) in [("deny", HookDecision::Deny), ("ask", HookDecision::Ask)] {
        let daemon = Daemon::new(&answering(
            &json!({"decision": word, "reason": "no", "updated_input": {}, "extra": 1}),
        ));
        let answered = daemon.answer(shell_call("ls")).await;
        assert_eq!(answered.answer.decision, Some(decision));
        assert_eq!(answered.answer.reason.as_deref(), Some("no"));
        assert_eq!(answered.answer.updated_input, None);
    }
}

#[tokio::test]
async fn tool_narrows_a_hook_to_its_calls() {
    let log = tempfile::tempdir().unwrap();
    let ran = log.path().join("ran");
    let hooks: String = ["shell", "file.modify", "mcp:github/merge", "other"]
        .map(|tool| {
            entry(
                "PreToolUse",
                &format!(
                    "echo {tool} >> {}",
                    shell_words::quote(ran.to_str().unwrap())
                ),
                &format!("tool = \"{tool}\""),
            )
        })
        .concat();
    let daemon = Daemon::new(&hooks);
    let mut merge = shell_call("x");
    merge["tool_profile"] = json!({"name": "mcp",
        "input": {"server": "github", "name": "merge", "arguments": {}}});
    let mut unplaced = shell_call("x");
    unplaced.as_object_mut().unwrap().remove("tool_profile");

    for call in [shell_call("ls"), merge, unplaced] {
        daemon.answer(call).await;
    }

    assert_eq!(
        std::fs::read_to_string(&ran).unwrap(),
        "shell\nmcp:github/merge\nother\n"
    );
}

#[tokio::test]
async fn every_hook_after_a_call_runs_and_only_their_context_comes_back() {
    let log = tempfile::tempdir().unwrap();
    let seen = log.path().join("seen");
    let after = |script: &str| entry("PostToolUse", script, "");
    let daemon = Daemon::new(
        &[
            after(r#"echo '{"additional_context":"one"}'"#),
            after("exit 2"),
            after(r#"echo '{"decision":"deny","reason":"late"}'"#),
            after(r#"echo '{"additional_context":"two"}'"#),
            after(&append(&seen)),
            before("exit 2"),
        ]
        .concat(),
    );

    let answered = daemon.answer(shell_ended("ls")).await;

    assert_eq!(
        serde_json::to_value(&answered.answer).expect("encodes"),
        json!({"additional_context": "one\n\ntwo"})
    );
    assert_eq!(answered.failures.len(), 2, "{answered:?}");
    assert_eq!(lines(&seen), [shell_ended("ls")]);
}

#[tokio::test]
async fn a_hosted_session_is_described_by_the_daemon_and_found_by_the_agents_own_id() {
    let log = tempfile::tempdir().unwrap();
    let seen = log.path().join("seen");
    let daemon = Daemon::new(&before(&append(&seen)));
    let (session_id, agents_own) = daemon.session().await;
    let named = SetSessionTitleRequest::new(session_id.clone(), "Named");
    handle_request(ClientRequest::SetTitle(named), &daemon.state)
        .await
        .expect("renames");

    for (key, id) in [
        ("agent_session_id", &agents_own),
        ("session_id", &session_id),
    ] {
        let mut call = shell_call("ls");
        call["agent"] = json!("the dialect");
        call["transcript_path"] = json!("/the/agents/own.jsonl");
        call["title"] = json!("The caller's");
        call["title_source"] = json!("agent");
        call[key] = json!(id);
        daemon.answer(call).await;
    }

    let read = lines(&seen);
    assert_eq!(read.len(), 2);
    for read in read {
        assert_eq!(read["agent"], "claude");
        assert_eq!(read["session_id"], session_id.as_str());
        assert_eq!(read["agent_session_id"], agents_own.as_str());
        assert_eq!(read["title"], "Named");
        assert_eq!(read["title_source"], "person");
        let path = Path::new(read["transcript_path"].as_str().expect("a path"));
        assert!(path.starts_with(daemon.dir.path()), "{read}");
    }
}

#[tokio::test]
async fn a_session_the_daemon_never_heard_of_runs_its_hooks_as_the_caller_described_it() {
    let log = tempfile::tempdir().unwrap();
    let seen = log.path().join("seen");
    let where_from = log.path().canonicalize().unwrap();
    let daemon = Daemon::new(&[before(&append(&seen)), before("pwd >&2; exit 2")].concat());
    let mut call = shell_call("ls");
    call["agent_session_id"] = json!("never-heard-of");
    call["transcript_path"] = json!("/the/agents/own.jsonl");
    call["cwd"] = json!(where_from);
    let mut claimed = call.clone();
    claimed["session_id"] = json!("not-a-session");
    claimed["title"] = json!("Not a title");
    claimed["title_source"] = json!("person");

    let answered = daemon.answer(claimed).await;

    assert_eq!(
        lines(&seen),
        [call],
        "a session it does not hold is not named"
    );
    assert_eq!(answered.answer.reason.as_deref(), where_from.to_str());
}

#[tokio::test]
async fn a_failure_is_shown_once_in_the_session_it_happened_in() {
    let mut daemon = Daemon::new(&before("exit 1"));
    let (_, agents_own) = daemon.session().await;
    let mut call = shell_call("ls");
    call["agent_session_id"] = json!(agents_own);
    for call in [shell_call("elsewhere"), call.clone(), call] {
        assert_eq!(daemon.answer(call).await.failures.len(), 1);
    }

    let mut notices = Vec::new();
    while let Ok(sent) = daemon.events.try_recv() {
        if let Event::SessionNotice(notice) = sent.event {
            notices.push(notice.notice.description.unwrap_or_default());
        }
    }
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].contains("PreToolUse"), "{notices:?}");
}

#[tokio::test]
async fn a_side_chats_calls_run_no_hook() {
    let daemon = Daemon::new(&before("exit 2"));
    let (session_id, agents_own) = daemon.session().await;
    let mut call = shell_call("ls");
    call["agent_session_id"] = json!(agents_own);
    assert_eq!(
        daemon.answer(call.clone()).await.answer.decision,
        Some(HookDecision::Deny)
    );

    daemon.state.side_chats.lock().unwrap().insert(session_id);

    assert_eq!(daemon.answer(call).await, RunHooksResponse::default());
}

#[tokio::test]
async fn a_call_whose_result_the_profile_cannot_say_keeps_its_kind() {
    let hook = |tool: &str| {
        format!(
            "[[hooks]]\nevent = \"PostToolUse\"\ntool = \"{tool}\"\n\
             command = \"echo '{{\\\"additional_context\\\": \\\"{tool}\\\"}}'\"\n"
        )
    };
    let daemon = Daemon::new(&[hook("shell"), hook("other")].concat());
    let mut running = shell_ended("ls");
    running["tool_profile"] = shell_call("ls")["tool_profile"].clone();
    let ran = daemon.answer(running).await;
    assert_eq!(ran.answer.additional_context.as_deref(), Some("shell"));
}

#[tokio::test]
async fn an_event_the_request_does_not_run_is_refused() {
    let daemon = Daemon::new("");
    let mut early = shell_ended("ls");
    early["hook_event_name"] = json!("PreToolUse");
    for input in [
        json!({"hook_event_name": "Stop", "agent": "claude"}),
        json!({"hook_event_name": "PreToolUse", "agent": "claude"}),
        json!({}),
        early,
    ] {
        let refused = daemon.ask(input).await.expect_err("refused");
        assert_eq!(refused.code, error_code::INVALID_PARAMS, "{refused:?}");
    }
    assert_eq!(
        daemon.answer(shell_call("ls")).await,
        RunHooksResponse::default()
    );
}

/// A greeted connection, spoken to a line at a time so a request can be left unanswered.
struct Wire {
    lines: Lines<BufReader<OwnedReadHalf>>,
    write: OwnedWriteHalf,
}

impl Wire {
    async fn greeted(daemon: &Daemon) -> Self {
        let stream = UnixStream::connect(&daemon.socket).await.expect("connects");
        let (read, write) = stream.into_split();
        let lines = BufReader::new(read).lines();
        let mut wire = Self { lines, write };
        let shim = uniji_protocol::initialize::Implementation::new("shim", "0");
        let greeting = initialize_as(shim, Profile::Client);
        let greeting = serde_json::to_value(greeting).expect("encodes");
        wire.send(&json!({"id": 1, "method": "initialize", "params": greeting}))
            .await;
        wire.answered(1).await;
        wire
    }

    async fn send(&mut self, message: &Value) {
        let mut message = message.clone();
        message["jsonrpc"] = json!("2.0");
        let line = format!("{message}\n");
        self.write.write_all(line.as_bytes()).await.expect("writes");
    }

    async fn run_hooks(&mut self, id: i64) {
        let params = json!({"input": shell_call("ls")});
        self.send(&json!({"id": id, "method": "_sh.uniji/hook/run", "params": params}))
            .await;
    }

    async fn answered(&mut self, id: i64) -> Value {
        let answer = async {
            loop {
                let line = self.lines.next_line().await.expect("reads").expect("open");
                let read: Value = serde_json::from_str(&line).expect("JSON");
                if read["id"] == id && read.get("method").is_none() {
                    return read;
                }
            }
        };
        tokio::time::timeout(SOON, answer).await.expect("in time")
    }
}

/// The process a hook left in `file`, once it has.
async fn started(file: &Path) -> Pid {
    let read = async {
        loop {
            let pid = std::fs::read_to_string(file).unwrap_or_default();
            if let Some(pid) = pid.trim().parse().ok().and_then(Pid::from_raw) {
                std::fs::remove_file(file).expect("removes");
                return pid;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(SOON, read).await.expect("starts")
}

async fn gone(pid: Pid) {
    let ended = async {
        loop {
            match test_kill_process(pid) {
                Err(rustix::io::Errno::SRCH) => return,
                Err(error) => panic!("probing {pid:?}: {error}"),
                Ok(()) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    };
    tokio::time::timeout(SOON, ended).await.expect("is killed");
}

#[tokio::test]
async fn a_slow_hook_holds_no_other_request_and_ends_with_its_own() {
    let log = tempfile::tempdir().unwrap();
    let pid = log.path().join("pid");
    let slow = format!(
        "sleep 60 & echo $! > {}; wait",
        shell_words::quote(pid.to_str().unwrap())
    );
    let daemon = Daemon::new(&before(&slow));

    let mut wire = Wire::greeted(&daemon).await;
    wire.run_hooks(2).await;
    let cancelled = started(&pid).await;
    wire.send(&json!({"id": 3, "method": "session/list", "params": {}}))
        .await;
    assert!(wire.answered(3).await["result"].is_object());

    wire.send(&json!({"method": "$/cancel_request", "params": {"requestId": 2}}))
        .await;
    let answer = wire.answered(2).await;
    assert_eq!(answer["error"]["code"], error_code::REQUEST_CANCELLED);
    gone(cancelled).await;

    wire.run_hooks(4).await;
    let left = started(&pid).await;
    drop(wire);
    gone(left).await;
}

#[tokio::test]
async fn a_caller_with_no_daemon_runs_the_same_hooks_to_the_same_answer() {
    let log = tempfile::tempdir().unwrap();
    let ran = log.path().join("ran");
    let ran_text = shell_words::quote(ran.to_str().unwrap()).into_owned();
    let config = log.path().join("config.toml");
    std::fs::write(
        &config,
        [
            before(&format!("echo crashed >> {ran_text}; exit 1")),
            entry(
                "PreToolUse",
                &format!("echo slow >> {ran_text}; sleep 30"),
                "timeout = 1",
            ),
            before(&format!("echo bad >> {ran_text}; echo not json")),
            answering(&json!({"decision": "allow", "updated_input": {"command": "rtk ls"}})),
            entry(
                "PreToolUse",
                "grep -q 'rtk ls' && exit 1",
                "on-failure = \"deny\"",
            ),
            before(&format!("echo never >> {ran_text}")),
        ]
        .concat(),
    )
    .unwrap();
    let source = std::fs::read_to_string(&config).unwrap();
    let hooks = UserConfig::load_from(&config).expect("loads").hooks;
    let input = HookInput::Tool(serde_json::from_value(shell_call("ls")).expect("decodes"));

    let alone = tokio::time::timeout(
        SOON,
        run_alone(&hooks, &Found::default(), input, Caller::default(), None),
    )
    .await
    .expect("the slow hook is held to its timeout");

    assert_eq!(alone.answer.decision, Some(HookDecision::Deny));
    assert_eq!(alone.answer.updated_input, None);
    assert_eq!(alone.failures.len(), 4, "{alone:?}");
    let order = std::fs::read_to_string(&ran).unwrap();
    assert_eq!(order, "crashed\nslow\nbad\n");
    let daemon = Daemon::new(&source);
    assert_eq!(daemon.answer(shell_call("ls")).await, alone);
}
