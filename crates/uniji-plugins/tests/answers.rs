//! A plugin answers events over its own connection, and its `plugin.json` contributes hooks.

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use uniji_config::UserConfig;
use uniji_daemon::agent_plugins::AgentPlugins;
use uniji_daemon::hooks::Hooks;
use uniji_daemon::ipc::{self, handle_daemon_request, handle_request};
use uniji_daemon::shim::Shims;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{PromptLog, fixture_git, harness_running, prompt_stub_runner};
use uniji_plugins::PluginExtension;
use uniji_plugins::wire::{HookEventRequest, PLUGIN_PROFILE_REQUIRED, method::REGISTER_HOOKS};
use uniji_protocol::RpcError;
use uniji_protocol::daemon::{
    DaemonRequest, HookDecision, Profile, RunHooksRequest, RunHooksResponse,
};
use uniji_protocol::initialize::Implementation;
use uniji_protocol::prompt::{ContentBlock, PromptRequest};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ArchiveSessionRequest, GenerateTitleRequest, NewSessionRequest, NewSessionResponse, NewWorktree,
};

const SOON: Duration = Duration::from_secs(20);

struct Daemon {
    state: Arc<SharedState>,
    prompts: PromptLog,
    dir: tempfile::TempDir,
}

/// A hook a `plugin.json` contributes.
struct Contributes<'a> {
    name: &'a str,
    event: &'a str,
    script: String,
}

/// What is on disk before the daemon starts.
#[derive(Default)]
struct Setup<'a> {
    config: &'a str,
    /// Approved plugins with one hook of the daemon's own, by folder.
    contributing: &'a [(&'a str, Contributes<'a>)],
    /// Agent plugins, each with the script its hook on a tool call runs.
    agent_plugins: &'a [(&'a str, String)],
}

fn git(dir: &Path, args: &[&str]) {
    let output = fixture_git(dir).args(args).output().unwrap();
    assert!(output.status.success(), "git {args:?}: {output:?}");
}

impl Setup<'_> {
    async fn start(self) -> Daemon {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        git(&repo, &["commit", "-q", "--allow-empty", "-m", "first"]);
        let folder = dir.path().join("agents");
        let plugins = AgentPlugins::at(folder.clone(), dir.path().join("agents-data"))
            .of_daemon(dir.path().to_path_buf(), semver::Version::new(0, 3, 0));
        for (name, contributes) in self.contributing {
            install_contributing(&folder, name, contributes);
        }
        for plugin in plugins.read().installed {
            plugins.approvals().approve(&plugin, None).unwrap();
        }
        for (name, script) in self.agent_plugins {
            install_agent_plugin(&folder, name, script);
        }
        let sessions = dir.path().join("sessions");
        std::fs::create_dir(&sessions).unwrap();

        let declared = UserConfig::parse(self.config, Path::new("config.toml")).unwrap();
        let hooks = Hooks::new(declared.hooks, None).with_agent_plugins(plugins.clone());
        let prompts = PromptLog::new();
        let runner = prompt_stub_runner("acp", None, prompts.clone());
        // A home with no hook installed, which an agent would skip a declared tool hook in.
        let shims = Shims::new(dir.path().join("home"), Box::new(|_| None));
        let state = harness_running(
            sessions,
            vec![("claude".into(), runner)],
            hooks,
            Some(shims),
        );
        state.extensions.link(vec![PluginExtension::new(&plugins)]);
        let daemon = Daemon {
            state: Arc::clone(&state),
            prompts,
            dir,
        };
        let socket = daemon.socket();
        state.extensions.started(&socket).await;
        let serving = tokio::spawn(ipc::serve(socket, state));
        eventually(|| {
            serving.is_finished()
                || std::os::unix::net::UnixStream::connect(daemon.socket()).is_ok()
        })
        .await;
        assert!(
            !serving.is_finished(),
            "the daemon did not serve: {:?}",
            serving.await
        );
        daemon
    }
}

fn install_contributing(folder: &Path, name: &str, contributes: &Contributes<'_>) {
    let root = folder.join(name);
    std::fs::create_dir_all(&root).unwrap();
    let manifest = json!({
        "$schema": "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
        "name": contributes.name,
        "extensions": {"app.uniji": {
            "requires": "*",
            "hooks": [{"event": contributes.event, "command": "./run"}],
        }},
    });
    std::fs::write(root.join("plugin.json"), manifest.to_string()).unwrap();
    install_program(&root, &contributes.script);
}

fn install_agent_plugin(folder: &Path, name: &str, script: &str) {
    let root = folder.join(name);
    std::fs::create_dir_all(&root).unwrap();
    let schema = |of| format!("https://agent-plugins.org/schemas/1.1.0/{of}.schema.json");
    let manifest = json!({"$schema": schema("plugin"), "name": name});
    std::fs::write(root.join("plugin.json"), manifest.to_string()).unwrap();
    let hooks = json!({"$schema": schema("hooks"),
        "hooks": {"PreToolUse": [{"command": "./run"}]}});
    std::fs::write(root.join("hooks.json"), hooks.to_string()).unwrap();
    install_program(&root, script);
}

fn install_program(root: &Path, script: &str) {
    let program = root.join("run");
    std::fs::write(&program, format!("#!/bin/sh\n{script}\n")).unwrap();
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
}

async fn eventually(holds: impl Fn() -> bool) {
    let deadline = Instant::now() + SOON;
    while !holds() {
        assert!(Instant::now() < deadline, "it never held");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

impl Daemon {
    fn socket(&self) -> PathBuf {
        self.dir.path().join("uniji.sock")
    }

    async fn plugin(&self, name: &str, hooks: Value, answer: impl Answers) -> Plugin {
        let mut wire = Wire::connect(self, Profile::Trusted).await;
        wire.call(REGISTER_HOOKS, json!({"plugin": name, "hooks": hooks}))
            .await
            .unwrap();
        wire.answering(answer)
    }

    async fn new_session(&self, worktree: bool) -> Result<String, RpcError> {
        let mut request = NewSessionRequest {
            cwd: Some(self.dir.path().join("repo")),
            ..NewSessionRequest::default()
        };
        if worktree {
            request = request.with_worktree(NewWorktree {});
        }
        let created = handle_request(ClientRequest::NewSession(request), &self.state).await?;
        let created: NewSessionResponse = serde_json::from_value(created).unwrap();
        Ok(created.session_id.to_string())
    }

    async fn session(&self) -> String {
        self.new_session(false).await.unwrap()
    }

    async fn prompt(&self, session_id: &str, text: &str) -> Result<Value, RpcError> {
        let prompt = vec![ContentBlock::from(text)];
        let request = PromptRequest::new(session_id.to_string(), prompt);
        handle_request(ClientRequest::Prompt(request), &self.state).await
    }

    async fn archive(&self, session_id: &str) -> Result<Value, RpcError> {
        let request = ArchiveSessionRequest::new(session_id.to_string());
        handle_request(ClientRequest::Archive(request), &self.state).await
    }

    async fn title(&self, session_id: &str) -> Result<Value, RpcError> {
        let request = GenerateTitleRequest::new(session_id.to_string());
        handle_request(ClientRequest::GenerateTitle(request), &self.state).await
    }

    /// Asks what an agent's own hook would, as the shim does.
    async fn ask(&self, input: Value) -> RunHooksResponse {
        self.ask_within(input, None).await
    }

    async fn ask_within(&self, input: Value, timeout: Option<u64>) -> RunHooksResponse {
        let request = DaemonRequest::RunHooks(RunHooksRequest {
            input: input.as_object().cloned().unwrap(),
            timeout,
            ..RunHooksRequest::default()
        });
        let ran = handle_daemon_request(request, &self.state).await.unwrap();
        serde_json::from_value(ran).unwrap()
    }

    /// Everything the agent was sent, once it holds `text`.
    async fn sent(&self, text: &str) -> String {
        let all = || serde_json::to_string(&self.prompts.prompts()).unwrap();
        eventually(|| all().contains(text)).await;
        all()
    }
}

/// One connection, before it answers anything.
struct Wire {
    lines: Lines<BufReader<OwnedReadHalf>>,
    writer: OwnedWriteHalf,
}

impl Wire {
    async fn connect(daemon: &Daemon, profile: Profile) -> Self {
        let stream = UnixStream::connect(daemon.socket()).await.unwrap();
        let (reader, writer) = stream.into_split();
        let mut wire = Self {
            lines: BufReader::new(reader).lines(),
            writer,
        };
        let who = Implementation::new("uniji-test", "0.0.0");
        let initialize = uniji_protocol::daemon::initialize_as(who, profile);
        let params = serde_json::to_value(initialize).unwrap();
        wire.call("initialize", params).await.unwrap();
        wire
    }

    async fn send(&mut self, message: &Value) {
        let line = format!("{message}\n");
        self.writer.write_all(line.as_bytes()).await.unwrap();
    }

    async fn next(&mut self) -> Option<Value> {
        let line = self
            .lines
            .next_line()
            .await
            .expect("reads from the daemon")?;
        Some(serde_json::from_str(&line).unwrap())
    }

    async fn call(&mut self, method: &str, params: Value) -> Result<Value, RpcError> {
        self.send(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}))
            .await;
        loop {
            let message = tokio::time::timeout(SOON, self.next()).await.unwrap();
            let mut message = message.expect("the connection is open");
            if message["id"] == 1 {
                return match message.get("error") {
                    Some(error) => Err(serde_json::from_value(error.clone()).unwrap()),
                    None => Ok(message["result"].take()),
                };
            }
        }
    }

    fn answering(mut self, answer: impl Answers) -> Plugin {
        let heard = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&heard);
        let running = tokio::spawn(async move {
            while let Some(message) = self.next().await {
                log.lock().unwrap().push(message.clone());
                if message["method"] != "hook_event" || message.get("id").is_none() {
                    continue;
                }
                let mut reply = json!({"jsonrpc": "2.0", "id": message["id"]});
                match answer.to(&message["params"]) {
                    Answer::With(result) => reply["result"] = result,
                    Answer::Error(words) => {
                        reply["error"] = json!({"code": -32000, "message": words});
                    }
                    Answer::Never => continue,
                    Answer::Die => return,
                }
                self.send(&reply).await;
            }
        });
        Plugin { heard, running }
    }
}

enum Answer {
    With(Value),
    Error(String),
    Never,
    Die,
}

trait Answers: Send + 'static {
    fn to(&self, input: &Value) -> Answer;
}

impl<F: Fn(&Value) -> Answer + Send + 'static> Answers for F {
    fn to(&self, input: &Value) -> Answer {
        self(input)
    }
}

impl Answers for Value {
    fn to(&self, _input: &Value) -> Answer {
        Answer::With(self.clone())
    }
}

/// A connected plugin, answering in the background.
struct Plugin {
    heard: Arc<Mutex<Vec<Value>>>,
    running: tokio::task::JoinHandle<()>,
}

impl Plugin {
    fn heard(&self, method: &str) -> Vec<Value> {
        let heard = self.heard.lock().unwrap();
        heard
            .iter()
            .filter(|message| message["method"] == method)
            .cloned()
            .collect()
    }

    /// The events it was asked, each as its params.
    fn asked(&self) -> Vec<Value> {
        let heard = self.heard("hook_event").into_iter();
        heard.map(|mut message| message["params"].take()).collect()
    }
}

fn call() -> Value {
    json!({"hook_event_name": "PreToolUse", "agent": "claude", "agent_session_id": "own",
        "cwd": "/w", "tool_use_id": "u", "tool_name": "Bash", "tool_input": {"command": "ls"},
        "tool_profile": {"name": "shell", "input": {"command": "ls"}}})
}

fn deny(why: &str) -> Value {
    json!({"decision": "deny", "reason": why})
}

fn context(text: &str) -> Value {
    json!({"additional_context": text})
}

fn on(event: &str) -> Value {
    json!([{"event": event}])
}

fn entry(event: &str, answer: &Value) -> String {
    let answer = shell_words::quote(&answer.to_string()).into_owned();
    running(event, &format!("echo {answer}"))
}

fn running(event: &str, script: &str) -> String {
    let command = Value::from(format!("sh -c {}", shell_words::quote(script)));
    format!("[[hooks]]\nevent = \"{event}\"\ncommand = {command}\n")
}

async fn started(config: &str) -> Daemon {
    Setup {
        config,
        ..Setup::default()
    }
    .start()
    .await
}

#[tokio::test]
async fn a_plugin_is_asked_the_object_a_command_is_fed_and_refuses_a_call() {
    let daemon = started("").await;
    let plugin = daemon
        .plugin("policy", on("PreToolUse"), deny("not here"))
        .await;

    let ran = daemon.ask(call()).await;

    assert_eq!(ran.answer.decision, Some(HookDecision::Deny));
    assert_eq!(ran.answer.reason.as_deref(), Some("not here"));
    assert_eq!(ran.failures, []);
    assert_eq!(plugin.asked(), [call()]);
}

#[tokio::test]
async fn every_event_with_an_answer_is_answered_by_a_plugin() {
    let daemon = started("").await;
    let answer = |input: &Value| {
        Answer::With(match input["hook_event_name"].as_str().unwrap() {
            "SessionStart" => json!({"decision": "continue", "reason": "told at the start"}),
            "UserPromptSubmit" => context("told on the prompt"),
            "Stop" if input["continuation_active"] == false => {
                json!({"decision": "continue", "reason": "go on"})
            }
            "SessionTitle" => json!({"title": "Named by the plugin"}),
            "PreArchive" => deny("still needed"),
            "PostToolUse" => context("told after the call"),
            _ => Value::Null,
        })
    };
    let hooks: Vec<Value> = [
        "SessionStart",
        "UserPromptSubmit",
        "Stop",
        "SessionTitle",
        "PreArchive",
        "PostArchive",
        "PostWorktreeCreate",
        "PostToolUse",
    ]
    .iter()
    .map(|event| json!({"event": event}))
    .collect();
    let plugin = daemon.plugin("all", hooks.into(), answer).await;

    let session = daemon.new_session(true).await.unwrap();
    daemon.prompt(&session, "hello").await.unwrap();
    let sent = daemon.sent("go on").await;
    assert!(sent.contains("told at the start"), "{sent}");
    assert!(sent.contains("told on the prompt"), "{sent}");

    daemon.title(&session).await.unwrap();
    let titled = daemon.state.sessions.lock().await[&session].label.clone();
    assert_eq!(titled, "Named by the plugin");

    let refused = daemon.archive(&session).await.unwrap_err();
    assert!(refused.message.contains("still needed"), "{refused:?}");

    let mut after = call();
    after["hook_event_name"] = "PostToolUse".into();
    after["tool_result"] = json!({"stdout": ""});
    let ran = daemon.ask(after).await;
    assert_eq!(
        ran.answer.additional_context.as_deref(),
        Some("told after the call")
    );

    let request = uniji_protocol::archive::forced_archive(ArchiveSessionRequest::new(session));
    handle_request(ClientRequest::Archive(request), &daemon.state)
        .await
        .unwrap();
    eventually(|| {
        let asked = plugin.asked();
        asked
            .iter()
            .any(|input| input["hook_event_name"] == "PostArchive")
    })
    .await;

    let asked = plugin.asked();
    let every = [
        "SessionStart",
        "UserPromptSubmit",
        "Stop",
        "SessionTitle",
        "PreArchive",
        "PostArchive",
        "PostWorktreeCreate",
        "PostToolUse",
    ];
    assert_eq!(
        hooks_of(&asked),
        every.map(String::from).into(),
        "{asked:#?}"
    );
    for input in asked {
        serde_json::from_value::<HookEventRequest>(input.clone())
            .unwrap_or_else(|error| panic!("{error}: {input}"));
    }
}

fn hooks_of(asked: &[Value]) -> std::collections::BTreeSet<String> {
    let names = asked.iter().map(|input| &input["hook_event_name"]);
    names
        .map(|name| name.as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn a_plugin_refuses_a_worktree() {
    let daemon = started("").await;
    daemon
        .plugin("trees", on("PostWorktreeCreate"), deny("no room"))
        .await;
    let refused = daemon.new_session(true).await.unwrap_err();
    assert!(refused.message.contains("no room"), "{refused:?}");
    daemon.new_session(false).await.unwrap();
}

#[tokio::test]
async fn hooks_run_the_persons_then_agent_plugins_then_plugins_in_the_order_installed() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("ran");
    let says = |who: &str| format!("cat >/dev/null; echo {who} >> {}", log.display());
    let of_manifest = |name: &'static str| Contributes {
        name,
        event: "PreToolUse",
        script: says(&format!("{name}-manifest")),
    };
    let contributing = [("a", of_manifest("zeta")), ("b", of_manifest("alpha"))];
    let daemon = Setup {
        config: &running("PreToolUse", &says("person")),
        contributing: &contributing,
        agent_plugins: &[(
            "shared",
            format!(
                "{}; echo '{{\"decision\": \"allow\"}}'",
                says("agent-plugin")
            ),
        )],
    }
    .start()
    .await;
    for name in ["unlisted", "alpha", "zeta"] {
        let log = log.clone();
        let answer = move |_: &Value| {
            let ran = std::fs::read_to_string(&log).unwrap();
            std::fs::write(&log, format!("{ran}{name}-connection\n")).unwrap();
            Answer::With(json!({}))
        };
        daemon.plugin(name, on("PreToolUse"), answer).await;
    }

    let ran = daemon.ask(call()).await;

    assert_eq!(ran.failures, []);
    let ran = std::fs::read_to_string(&log).unwrap();
    let ran: Vec<&str> = ran.lines().collect();
    assert_eq!(
        ran,
        [
            "person",
            "agent-plugin",
            "zeta-manifest",
            "zeta-connection",
            "alpha-manifest",
            "alpha-connection",
            "unlisted-connection",
        ]
    );
}

#[tokio::test]
async fn a_plugin_reads_what_the_person_rewrote_and_the_next_reads_what_it_rewrote() {
    let rewrite = |to: &str| json!({"decision": "allow", "updated_input": {"command": to}});
    let daemon = started(&entry("PreToolUse", &rewrite("ls -a"))).await;
    let hooks = json!([{"event": "PreToolUse", "tool": "shell"}]);
    let first = daemon.plugin("first", hooks, rewrite("ls -b")).await;
    let second = daemon.plugin("second", on("PreToolUse"), json!({})).await;

    let ran = daemon.ask(call()).await;

    assert_eq!(first.asked()[0]["tool_input"]["command"], "ls -a");
    assert_eq!(second.asked()[0]["tool_input"]["command"], "ls -b");
    assert_eq!(ran.answer.updated_input, Some(json!({"command": "ls -b"})));
}

#[tokio::test]
async fn a_plugin_is_not_asked_once_a_hook_before_it_refused_or_asked() {
    for decision in ["deny", "ask"] {
        let answer = json!({"decision": decision, "reason": "mine"});
        let daemon = started(&entry("PreToolUse", &answer)).await;
        let plugin = daemon
            .plugin("late", on("PreToolUse"), json!({"decision": "allow"}))
            .await;
        let ran = daemon.ask(call()).await;
        assert_eq!(ran.answer.reason.as_deref(), Some("mine"));
        assert_eq!(plugin.asked(), [] as [Value; 0]);
    }
}

#[tokio::test]
async fn a_plugin_is_asked_only_of_the_tools_it_named() {
    let daemon = started("").await;
    let hooks = json!([{"event": "PreToolUse", "tool": "file.modify"}]);
    let plugin = daemon.plugin("edits", hooks, deny("no edits")).await;
    let ran = daemon.ask(call()).await;
    assert_eq!(ran.answer.decision, None);
    assert_eq!(plugin.asked(), [] as [Value; 0]);
}

/// Each way a plugin fails to answer, and what its failure says.
fn failing() -> Vec<(Answer, &'static str)> {
    vec![
        (Answer::Never, "did not finish in 1s"),
        (Answer::Die, "connection ended"),
        (Answer::Error("out of order".into()), "out of order"),
        (Answer::With(json!("yes")), "is no object"),
        (Answer::With(json!({"decision": "perhaps"})), "cannot read"),
        (
            Answer::With(json!({"reason": "x".repeat(70_000)})),
            "more than",
        ),
    ]
}

#[tokio::test]
async fn a_plugin_that_gives_no_answer_takes_the_events_failure_policy() {
    for on_failure in ["allow", "deny"] {
        for (how, detail) in failing() {
            let daemon = started("").await;
            let how = Mutex::new(Some(how));
            let once = move |_: &Value| how.lock().unwrap().take().unwrap_or(Answer::Never);
            let hooks = json!([{"event": "PreToolUse", "timeout": 1, "on_failure": on_failure}]);
            daemon.plugin("broken", hooks, once).await;
            daemon
                .plugin("sound", on("PreToolUse"), context("still asked"))
                .await;

            let ran = daemon.ask(call()).await;

            assert_eq!(ran.failures.len(), 1, "{detail}");
            assert_eq!(ran.failures[0].hook, "broken");
            let said = &ran.failures[0].detail;
            assert!(said.contains(detail), "{said:?} lacks {detail:?}");
            let refused = on_failure == "deny";
            assert_eq!(
                ran.answer.decision,
                refused.then_some(HookDecision::Deny),
                "{detail}"
            );
            let told = ran.answer.additional_context.as_deref();
            assert_eq!(told, (!refused).then_some("still asked"), "{detail}");
        }
    }
}

#[tokio::test]
async fn every_guard_of_an_archive_answers_whoever_declared_it() {
    let saying = |decision: &str, why: &str| {
        let answer = json!({"decision": decision, "reason": why});
        format!("cat >/dev/null; echo '{answer}'")
    };
    let contributes = Contributes {
        name: "alpha",
        event: "PreArchive",
        script: saying("deny", "from the manifest"),
    };
    let contributing = [("a", contributes)];
    let daemon = Setup {
        config: &running("PreArchive", &saying("continue", "from the person")),
        contributing: &contributing,
        agent_plugins: &[],
    }
    .start()
    .await;
    let plugin = daemon
        .plugin("alpha", on("PreArchive"), deny("from the connection"))
        .await;
    let session = daemon.session().await;

    let refused = daemon.archive(&session).await.unwrap_err();

    let data = refused.data.expect("data");
    let told: Vec<&str> = data["detail"].as_str().unwrap().split("\n\n").collect();
    assert_eq!(told.len(), 3, "{told:?}");
    assert!(told[0].ends_with(": from the person"), "{told:?}");
    assert!(told[1].ends_with(": from the manifest"), "{told:?}");
    assert_eq!(told[2], "`alpha`: from the connection");
    assert_eq!(plugin.asked().len(), 1);
}

#[tokio::test]
async fn the_events_own_default_refuses_an_archive_no_plugin_answered() {
    let daemon = started("").await;
    let plugin = daemon
        .plugin("guard", on("PreArchive"), |_: &Value| Answer::Die)
        .await;
    let session = daemon.session().await;
    let refused = daemon.archive(&session).await.unwrap_err();
    assert!(refused.message.contains("`guard`"), "{refused:?}");

    plugin.running.await.unwrap();
    let deadline = Instant::now() + SOON;
    while daemon.archive(&session).await.is_err() {
        assert!(Instant::now() < deadline, "a gone plugin guards nothing");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn a_plugin_that_hangs_is_told_to_stop_and_holds_nothing_else_up() {
    let daemon = started("").await;
    let hooks = json!([
        {"event": "UserPromptSubmit", "timeout": 600},
        {"event": "PreToolUse", "timeout": 1},
    ]);
    let plugin = daemon
        .plugin("hung", hooks, |_: &Value| Answer::Never)
        .await;
    let (held, free) = (daemon.session().await, daemon.session().await);
    let state = Arc::clone(&daemon.state);
    let request = PromptRequest::new(held, vec![ContentBlock::from("held")]);
    let waiting =
        tokio::spawn(async move { handle_request(ClientRequest::Prompt(request), &state).await });
    eventually(|| plugin.asked().len() == 1).await;

    let ran = tokio::time::timeout(SOON, daemon.ask(call()))
        .await
        .unwrap();
    assert_eq!(ran.failures[0].detail, "did not finish in 1s");
    tokio::time::timeout(SOON, daemon.archive(&free))
        .await
        .expect("another session is not held up")
        .expect("and its archive is served");
    let mut other = Wire::connect(&daemon, Profile::Client).await;
    other.call("session/list", json!({})).await.unwrap();

    let asked = plugin.heard("hook_event");
    eventually(|| !plugin.heard("$/cancel_request").is_empty()).await;
    let cancelled = plugin.heard("$/cancel_request");
    assert_eq!(cancelled.len(), 1);
    assert_eq!(cancelled[0]["params"]["requestId"], asked[1]["id"]);
    assert!(!waiting.is_finished());
    waiting.abort();
}

#[tokio::test]
async fn a_plugin_answers_before_its_caller_stops_waiting() {
    let daemon = started(&entry("PreToolUse", &context("the person"))).await;
    daemon
        .plugin("hung", on("PreToolUse"), |_: &Value| Answer::Never)
        .await;
    let within = Duration::from_secs(4);
    let ran = tokio::time::timeout(within, daemon.ask_within(call(), Some(4)))
        .await
        .expect("answers in time");
    let told = ran.answer.additional_context.as_deref();
    assert_eq!(told, Some("the person"));
    assert_eq!(ran.failures.len(), 1);
}

#[tokio::test]
async fn a_plugin_keeps_the_last_part_of_a_second_its_caller_waits() {
    let daemon = started("").await;
    daemon
        .plugin("quick", on("PreToolUse"), deny("in time"))
        .await;
    // A second is kept for the answer, which leaves just under one for the plugin.
    let ran = daemon.ask_within(call(), Some(2)).await;
    assert_eq!(ran.failures, []);
    assert_eq!(ran.answer.reason.as_deref(), Some("in time"));
}

#[tokio::test]
async fn a_manifests_entries_run_with_no_plugin_connected() {
    let script = format!("echo '{}'", deny("by the manifest"));
    let contributes = |name, event| Contributes {
        name,
        event,
        script: script.clone(),
    };
    let contributing = [
        ("ok", contributes("ok", "PreToolUse")),
        ("none", contributes("none", "DaemonStart")),
    ];
    let daemon = Setup {
        contributing: &contributing,
        ..Setup::default()
    }
    .start()
    .await;
    let ran = daemon.ask(call()).await;
    assert_eq!(ran.answer.reason.as_deref(), Some("by the manifest"));
    assert_eq!(ran.failures, []);
}

#[tokio::test]
async fn a_registration_is_said_back_whole_and_replaces_the_last() {
    let daemon = started("").await;
    let mut wire = Wire::connect(&daemon, Profile::Trusted).await;
    let first = json!({"plugin": "one", "hooks": [
        {"event": "PreArchive"},
        {"event": "PreToolUse", "tool": "mcp:docs/search", "timeout": 5, "on_failure": "deny"},
    ]});
    let recorded = wire.call(REGISTER_HOOKS, first).await.unwrap();
    assert_eq!(
        recorded,
        json!({"hooks": [
            {"event": "PreArchive", "timeout": 30, "on_failure": "deny"},
            {"event": "PreToolUse", "tool": "mcp:docs/search", "timeout": 5, "on_failure": "deny"},
        ]})
    );
    wire.call(REGISTER_HOOKS, json!({"plugin": "one", "hooks": []}))
        .await
        .unwrap();
    let plugin = wire.answering(deny("no"));
    let session = daemon.session().await;
    daemon.archive(&session).await.unwrap();
    assert_eq!(plugin.asked(), [] as [Value; 0]);
}

#[tokio::test]
async fn a_registration_that_would_not_hold_is_refused_whole() {
    let daemon = started("").await;
    daemon.plugin("held", on("Stop"), Value::Null).await;
    let mut wire = Wire::connect(&daemon, Profile::Trusted).await;
    let many = Value::from(vec![json!({"event": "Stop"}); 65]);
    for (plugin, hooks, why) in [
        ("one", on("DaemonStart"), "DaemonStart"),
        ("one", on("SessionEnd"), "SessionEnd"),
        ("one", on("turn.finished"), "turn.finished"),
        (
            "one",
            json!([{"event": "Stop", "tool": "shell"}]),
            "hooks[0]",
        ),
        ("one", json!([{"event": "Stop", "timeout": 0}]), "timeout"),
        (
            "one",
            json!([{"event": "PostArchive", "on_failure": "deny"}]),
            "PostArchive",
        ),
        (
            "one",
            json!([{"event": "Stop", "command": "true"}]),
            "command",
        ),
        ("one", many, "at most 64"),
        ("", on("Stop"), "name itself"),
        ("a:b", on("Stop"), "a:b"),
        ("a b", on("Stop"), "whitespace"),
        ("held", on("Stop"), "held"),
    ] {
        let params = json!({"plugin": plugin, "hooks": hooks});
        let refused = wire.call(REGISTER_HOOKS, params).await.unwrap_err();
        assert_eq!(refused.code, -32602, "{refused:?}");
        assert!(refused.message.contains(why), "{refused:?} lacks {why:?}");
    }

    let mut client = Wire::connect(&daemon, Profile::Client).await;
    let params = json!({"plugin": "one", "hooks": on("Stop")});
    let refused = client.call(REGISTER_HOOKS, params).await.unwrap_err();
    assert_eq!(refused.code, PLUGIN_PROFILE_REQUIRED);
}

#[tokio::test]
async fn a_plugins_hook_on_a_tool_call_refuses_no_session() {
    let hook = entry("PreToolUse", &json!({}));
    let declared = started(&hook).await;
    let refused = declared.new_session(false).await.unwrap_err();
    assert_eq!(refused.reason(), Some("hooksNotLoaded"), "{refused:?}");

    let gate = Contributes {
        name: "gate",
        event: "PreToolUse",
        script: "echo '{}'".into(),
    };
    let contributing = [("gate", gate)];
    let contributed = Setup {
        contributing: &contributing,
        ..Setup::default()
    }
    .start()
    .await;
    contributed
        .plugin("gate", on("PreToolUse"), json!({}))
        .await;
    contributed.new_session(false).await.unwrap();
}

#[tokio::test]
async fn a_plugin_may_subscribe_to_an_event_it_answers() {
    let daemon = started("").await;
    let mut wire = Wire::connect(&daemon, Profile::Trusted).await;
    wire.call("subscribe_hooks", json!({"events": ["Stop"]}))
        .await
        .unwrap();
    wire.call(
        REGISTER_HOOKS,
        json!({"plugin": "both", "hooks": on("Stop")}),
    )
    .await
    .unwrap();
    let plugin = wire.answering(json!({}));
    let session = daemon.session().await;
    daemon.prompt(&session, "hello").await.unwrap();
    eventually(|| plugin.heard("hook_event").len() == 2).await;
    let requests = plugin.heard("hook_event");
    let with_id = requests.iter().filter(|one| one.get("id").is_some());
    assert_eq!(with_id.count(), 1);
}
