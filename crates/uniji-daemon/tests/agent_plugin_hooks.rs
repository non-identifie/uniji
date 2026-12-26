//! The hooks of the plugins in the agent plugins' folder, run after the person's own.

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use uniji_config::UserConfig;
use uniji_daemon::agent_plugins::AgentPlugins;
use uniji_daemon::hooks::{Caller, Hooks, run_alone};
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::shim::Shims;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    ForkLog, PromptLog, cut_reader_packages, forking_stub_runner, harness_running,
    prompt_stub_runner,
};
use uniji_protocol::RpcError;
use uniji_protocol::daemon::{DaemonRequest, HookDecision, RunHooksRequest, RunHooksResponse};
use uniji_protocol::prompt::{ContentBlock, PromptRequest};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{ForkSessionRequest, NewSessionRequest, NewSessionResponse};

const SOON: Duration = Duration::from_secs(20);

/// A folder of plugins whose handlers are shell scripts.
struct Plugins(tempfile::TempDir);

impl Plugins {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn path(&self, name: &str) -> PathBuf {
        std::fs::canonicalize(self.0.path()).unwrap().join(name)
    }

    /// Has `name` run `script` on `event`, in place of what it had on that event alone.
    fn add(&self, name: &str, event: &str, script: &str) -> &Self {
        let root = self.path("plugins").join(name);
        std::fs::create_dir_all(&root).unwrap();
        let schema = |of| format!("https://agent-plugins.org/schemas/1.1.0/{of}.schema.json");
        let manifest = json!({"$schema": schema("plugin"), "name": name});
        std::fs::write(root.join("plugin.json"), manifest.to_string()).unwrap();
        let mut file: Value = match std::fs::read(root.join("hooks.json")) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                json!({"$schema": schema("hooks"), "hooks": {}})
            }
            Err(error) => panic!("{}: {error}", root.display()),
        };
        let command = format!("./{event}");
        file["hooks"][event] = json!([{"command": command, "args": ["${PLUGIN_ROOT}"]}]);
        std::fs::write(root.join("hooks.json"), file.to_string()).unwrap();
        let program = root.join(event);
        std::fs::write(&program, format!("#!/bin/sh\n{script}\n")).unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        self
    }

    fn answering(&self, name: &str, event: &str, answer: &Value) -> &Self {
        self.add(name, event, &format!("cat >/dev/null; echo '{answer}'"))
    }

    fn installed(&self) -> AgentPlugins {
        AgentPlugins::at(self.path("plugins"), self.path("data"))
    }

    fn daemon(&self, config: &str) -> Daemon {
        let prompts = PromptLog::new();
        let runner = prompt_stub_runner("acp", None, prompts.clone());
        Daemon {
            state: self.state(config, runner),
            prompts,
            cwd: self.path(""),
        }
    }

    fn state(
        &self,
        config: &str,
        runner: uniji_daemon::adapter::AdapterRunner,
    ) -> Arc<SharedState> {
        let hooks = Hooks::new(declared(config), None).with_agent_plugins(self.installed());
        let adapters = vec![("claude".to_string(), runner)];
        harness_running(self.path("sessions"), adapters, hooks, None)
    }

    async fn alone(&self, config: &str, input: Value) -> RunHooksResponse {
        self.asked_by(config, input, Caller::default()).await
    }

    async fn asked_by(&self, config: &str, input: Value, caller: Caller<'_>) -> RunHooksResponse {
        let input = uniji_config::HookInput::read(input.as_object().cloned().unwrap()).unwrap();
        run_alone(
            &declared(config),
            &self.installed().read(),
            input,
            caller,
            None,
        )
        .await
    }
}

fn declared(config: &str) -> Vec<uniji_config::Hook> {
    UserConfig::parse(config, Path::new("config.toml"))
        .unwrap()
        .hooks
}

fn own(event: &str, answer: &Value) -> String {
    let command = format!("echo {}", shell_words::quote(&answer.to_string()));
    let command = format!("sh -c {}", shell_words::quote(&command));
    let command = Value::from(command);
    format!("[[hooks]]\nevent = \"{event}\"\ncommand = {command}\n")
}

struct Daemon {
    state: Arc<SharedState>,
    prompts: PromptLog,
    cwd: PathBuf,
}

impl Daemon {
    async fn session(&self) -> String {
        new_session(&self.state, &self.cwd).await
    }

    async fn prompt(&self, session_id: &str, text: &str) -> Result<Value, RpcError> {
        let prompt = vec![ContentBlock::from(text)];
        let request = PromptRequest::new(session_id.to_string(), prompt);
        handle_request(ClientRequest::Prompt(request), &self.state).await
    }

    async fn ask(&self, input: Value) -> RunHooksResponse {
        let request = DaemonRequest::RunHooks(RunHooksRequest {
            input: input.as_object().cloned().unwrap(),
            adapter: None,
            cwd: Some("/agents/own".into()),
            timeout: None,
        });
        let ran = handle_daemon_request(request, &self.state).await.unwrap();
        serde_json::from_value(ran).unwrap()
    }

    /// What the agent was sent, each prompt as its texts, once it has `count`.
    async fn sent(&self, count: usize) -> Vec<Vec<String>> {
        let deadline = Instant::now() + SOON;
        while self.prompts.prompts().len() < count {
            assert!(Instant::now() < deadline, "{:?}", self.prompts.prompts());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        texts(&self.prompts)
    }
}

fn texts(prompts: &PromptLog) -> Vec<Vec<String>> {
    let text = |block: &Value| block["text"].as_str().unwrap_or_default().to_string();
    let prompts = prompts.prompts();
    prompts
        .iter()
        .map(|prompt| {
            let blocks = serde_json::to_value(prompt).unwrap();
            blocks.as_array().unwrap().iter().map(text).collect()
        })
        .collect()
}

async fn new_session(state: &Arc<SharedState>, cwd: &Path) -> String {
    try_session(state, cwd).await.unwrap()
}

async fn try_session(state: &Arc<SharedState>, cwd: &Path) -> Result<String, RpcError> {
    let request = NewSessionRequest {
        cwd: Some(cwd.to_path_buf()),
        ..NewSessionRequest::default()
    };
    let created = handle_request(ClientRequest::NewSession(request), state).await?;
    let created: NewSessionResponse = serde_json::from_value(created).unwrap();
    Ok(created.session_id.to_string())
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

#[tokio::test]
async fn a_handler_runs_in_its_root_with_its_data_and_the_standards_input() {
    let plugins = Plugins::new();
    let script = r#"cat > "$PLUGIN_DATA/input"; printf '%s|' "$PWD" "$PLUGIN_ROOT" "$1" > "$PLUGIN_DATA/places""#;
    plugins.add("probe", "PreToolUse", script);
    let ran = plugins.alone("", call()).await;
    assert_eq!(ran, RunHooksResponse::default(), "silence is no opinion");

    let root = plugins.path("plugins/probe");
    let places = std::fs::read_to_string(plugins.path("data/probe/places")).unwrap();
    assert_eq!(places, format!("{0}|{0}|{0}|", root.display()));
    let input = std::fs::read(plugins.path("data/probe/input")).unwrap();
    let mut said = call();
    said.as_object_mut().unwrap().remove("agent");
    said["session_id"] = said
        .as_object_mut()
        .unwrap()
        .remove("agent_session_id")
        .unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&input).unwrap(), said);
    let mode = std::fs::metadata(plugins.path("data/probe"))
        .unwrap()
        .permissions();
    assert_eq!(mode.mode() & 0o777, 0o700);

    std::fs::write(plugins.path("data/probe/kept"), "").unwrap();
    plugins.alone("", call()).await;
    assert!(plugins.path("data/probe/kept").exists(), "the data stays");
}

#[tokio::test]
async fn an_exit_2_and_every_other_failure_let_the_call_through_and_are_said() {
    let plugins = Plugins::new();
    plugins
        .add("crash", "PreToolUse", "echo no >&2; exit 2")
        .answering("empty", "PreToolUse", &json!({}))
        .add("gone", "PreToolUse", "")
        .add("flood", "PreToolUse", "yes | head -c 200000");
    std::fs::remove_file(plugins.path("plugins/gone/PreToolUse")).unwrap();
    let ran = plugins.alone("", call()).await;
    assert_eq!(ran.answer.decision, None);
    let failed: Vec<_> = ran.failures.iter().map(|one| one.hook.as_str()).collect();
    let named = ["crash", "empty", "flood", "gone"].map(|name| format!("{name}: ./PreToolUse"));
    assert_eq!(failed, named);
    assert!(ran.failures[0].detail.contains("exited with 2: no"));

    plugins.answering("last", "PreToolUse", &deny("policy"));
    let ran = plugins.alone("", call()).await;
    assert_eq!(ran.answer.decision, Some(HookDecision::Deny));
    assert_eq!(ran.answer.reason.as_deref(), Some("policy"));
}

#[tokio::test]
async fn a_plugin_that_hangs_costs_only_its_own_answer() {
    let plugins = Plugins::new();
    plugins
        .add("hang", "PreToolUse", "sleep 600 & sleep 600")
        .answering("quick", "PreToolUse", &json!({"decision": "allow"}));
    let started = Instant::now();
    let ran = plugins.alone("", call()).await;
    assert!(
        started.elapsed() < Duration::from_secs(25),
        "under the shortest limit an agent sets"
    );
    assert_eq!(ran.answer.decision, Some(HookDecision::Allow));
    assert_eq!(ran.failures[0].detail, "did not finish in 15s");
}

#[tokio::test]
async fn plugins_end_before_their_caller_stops_waiting() {
    let plugins = Plugins::new();
    plugins.add("hang", "PreToolUse", "sleep 600");
    let ask = own("PreToolUse", &json!({"decision": "ask", "reason": "mine"}));
    let within = Duration::from_secs(4);
    let caller = Caller {
        until: Some(tokio::time::Instant::now() + within),
        ..Caller::default()
    };
    let ran = tokio::time::timeout(within, plugins.asked_by(&ask, call(), caller)).await;
    let ran = ran.expect("answers in time");
    assert_eq!(ran.answer.decision, Some(HookDecision::Ask));
    assert_eq!(ran.failures.len(), 1);

    let daemon = plugins.daemon(&ask);
    let request = DaemonRequest::RunHooks(RunHooksRequest {
        input: call().as_object().cloned().unwrap(),
        timeout: Some(within.as_secs()),
        cwd: Some("/agents/own".into()),
        ..RunHooksRequest::default()
    });
    let ran = tokio::time::timeout(within, handle_daemon_request(request, &daemon.state)).await;
    let ran = ran.expect("answers in time").unwrap();
    assert_eq!(ran["answer"]["decision"], "ask");
}

#[tokio::test]
async fn plugins_whose_every_handler_hangs_cost_no_other_its_answer() {
    let plugins = Plugins::new();
    for n in 0..9 {
        plugins.add(&format!("a{n}"), "PreToolUse", "sleep 600");
    }
    let hooks = plugins.path("plugins/a0/hooks.json");
    let mut file: Value = serde_json::from_slice(&std::fs::read(&hooks).unwrap()).unwrap();
    file["hooks"]["PreToolUse"] = vec![json!({"command": "./PreToolUse"}); 32].into();
    std::fs::write(&hooks, file.to_string()).unwrap();
    plugins.answering("z", "PreToolUse", &deny("late in the folder"));
    let caller = Caller {
        until: Some(tokio::time::Instant::now() + Duration::from_secs(5)),
        ..Caller::default()
    };
    let ran = plugins.asked_by("", call(), caller).await;
    assert_eq!(ran.answer.reason.as_deref(), Some("late in the folder"));
    assert_eq!(ran.failures.len(), 32 + 8);
}

#[tokio::test]
async fn a_handler_that_hangs_holds_back_none_of_its_own_plugin() {
    let plugins = Plugins::new();
    let script = r#"case "$1" in hang) sleep 600;; deny) echo '{"decision": "deny", "reason": "last"}';; esac"#;
    plugins.add("p", "PreToolUse", script);
    let hooks = plugins.path("plugins/p/hooks.json");
    let mut file: Value = serde_json::from_slice(&std::fs::read(&hooks).unwrap()).unwrap();
    let asked = ["hang", "", "", "", "", "deny"];
    let handler = |word: &str| json!({"command": "./PreToolUse", "args": [word]});
    file["hooks"]["PreToolUse"] = asked.map(handler).to_vec().into();
    std::fs::write(&hooks, file.to_string()).unwrap();
    let caller = Caller {
        until: Some(tokio::time::Instant::now() + Duration::from_secs(5)),
        ..Caller::default()
    };
    let ran = plugins.asked_by("", call(), caller).await;
    assert_eq!(ran.answer.reason.as_deref(), Some("last"));
}

#[tokio::test]
async fn the_persons_hooks_run_first_and_plugins_see_what_they_left() {
    let plugins = Plugins::new();
    plugins.add("log", "PreToolUse", r#"cat > "$PLUGIN_DATA/input""#);
    let log = plugins.path("data/log/input");

    let refused = plugins
        .alone(&own("PreToolUse", &deny("mine")), call())
        .await;
    assert_eq!(refused.answer.reason.as_deref(), Some("mine"));
    assert!(!log.exists(), "a refused call reaches no plugin");

    let rewrite = own(
        "PreToolUse",
        &json!({"updated_input": {"command": "rtk ls"}}),
    );
    let ran = plugins.alone(&rewrite, call()).await;
    assert_eq!(ran.answer.updated_input, Some(json!({"command": "rtk ls"})));
    let input: Value = serde_json::from_slice(&std::fs::read(&log).unwrap()).unwrap();
    assert_eq!(input["tool_input"], json!({"command": "rtk ls"}));
    assert_eq!(input["tool_profile"]["input"], json!({"command": "rtk ls"}));

    let ask = own("PreToolUse", &json!({"decision": "ask"}));
    plugins.answering("allows", "PreToolUse", &json!({"decision": "allow"}));
    let ran = plugins.alone(&ask, call()).await;
    assert_eq!(ran.answer.decision, Some(HookDecision::Ask));
    plugins.answering("denies", "PreToolUse", &deny("theirs"));
    let ran = plugins.alone(&ask, call()).await;
    assert_eq!(ran.answer.decision, Some(HookDecision::Deny));
}

#[tokio::test]
async fn a_folder_of_broken_plugins_leaves_the_persons_hooks_and_the_daemon_alone() {
    let plugins = Plugins::new();
    plugins.add("bad", "PreToolUse", "");
    std::fs::write(plugins.path("plugins/bad/hooks.json"), "{\"hooks\":").unwrap();
    std::fs::write(plugins.path("plugins/marketplace.json"), "{}").unwrap();
    plugins.answering("good", "PreToolUse", &deny("theirs"));
    let daemon = plugins.daemon(&own("PreToolUse", &context("mine")));
    let ran = daemon.ask(call()).await;
    assert_eq!(ran.answer.additional_context.as_deref(), Some("mine"));
    assert_eq!(ran.answer.reason.as_deref(), Some("theirs"));
    assert_eq!(ran.failures, []);
    let session = daemon.session().await;
    daemon.prompt(&session, "hi").await.unwrap();
    assert_eq!(daemon.sent(1).await, [["hi"]]);
}

#[tokio::test]
async fn a_plugin_is_picked_up_and_dropped_with_no_restart() {
    let plugins = Plugins::new();
    let daemon = plugins.daemon("");
    assert_eq!(daemon.ask(call()).await, RunHooksResponse::default());
    plugins.answering("late", "PreToolUse", &deny("now"));
    assert_eq!(
        daemon.ask(call()).await.answer.decision,
        Some(HookDecision::Deny)
    );
    std::fs::remove_dir_all(plugins.path("plugins/late")).unwrap();
    assert_eq!(daemon.ask(call()).await, RunHooksResponse::default());
}

#[tokio::test]
async fn a_hosted_session_is_told_of_its_start_with_its_first_prompt() {
    let plugins = Plugins::new();
    let script = r#"cat >> "$PLUGIN_DATA/log"; echo >> "$PLUGIN_DATA/log"; echo '{"additional_context": "rules"}'"#;
    plugins.add("start", "SessionStart", script);
    let daemon = plugins.daemon("");
    let session = daemon.session().await;
    daemon.prompt(&session, "hi").await.unwrap();
    assert_eq!(daemon.sent(1).await, [["hi", "rules"]]);
    daemon.prompt(&session, "again").await.unwrap();
    assert_eq!(daemon.sent(2).await[1], ["again"], "once a session");
    let log = std::fs::read_to_string(plugins.path("data/start/log")).unwrap();
    let input: Value = serde_json::from_str(log.trim()).expect("ran once");
    assert_eq!(input["session_id"], session.as_str());
}

#[tokio::test]
async fn a_first_prompt_waits_on_a_start_whose_plugin_is_removed_meanwhile() {
    let plugins = Plugins::new();
    let script = format!(
        r#"cat >/dev/null; : > "$PLUGIN_DATA/running"; while [ ! -e '{}' ]; do sleep 0.05; done; echo '{{"additional_context": "rules"}}'"#,
        plugins.path("go").display()
    );
    plugins.add("start", "SessionStart", &script);
    let daemon = plugins.daemon("");
    let session = daemon.session().await;
    let deadline = Instant::now() + SOON;
    while !plugins.path("data/start/running").exists() {
        assert!(Instant::now() < deadline, "the start's hook runs");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    std::fs::rename(plugins.path("plugins/start"), plugins.path("gone")).unwrap();
    let prompt = daemon.prompt(&session, "hi");
    let go = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(daemon.prompts.prompts().len(), 0, "held back");
        std::fs::write(plugins.path("go"), "").unwrap();
    };
    tokio::join!(prompt, go).0.unwrap();
    assert_eq!(daemon.sent(1).await, [["hi", "rules"]]);
}

#[tokio::test]
async fn a_start_hooks_own_prompt_carries_the_plugins_text_too() {
    let plugins = Plugins::new();
    plugins.answering("start", "SessionStart", &context("rules"));
    let go = json!({"decision": "continue", "reason": "warm up"});
    let daemon = plugins.daemon(&own("SessionStart", &go));
    daemon.session().await;
    assert_eq!(daemon.sent(1).await, [["warm up", "rules"]]);
}

#[tokio::test]
async fn a_start_outside_uniji_is_answered_and_a_resumed_one_is_not() {
    let plugins = Plugins::new();
    plugins.answering("start", "SessionStart", &context("rules"));
    let daemon = plugins.daemon("");
    let started = |source: &str| {
        json!({"hook_event_name": "SessionStart", "agent": "sample",
            "agent_session_id": "own", "source": source})
    };
    let ran = daemon.ask(started("new")).await;
    assert_eq!(ran.answer.additional_context.as_deref(), Some("rules"));
    assert_eq!(
        ran.failures,
        [],
        "the agent's own directory stands for the session's"
    );
    assert_eq!(
        daemon.ask(started("resume")).await,
        RunHooksResponse::default()
    );
}

#[tokio::test]
async fn a_forked_session_is_a_new_one() {
    let plugins = Plugins::new();
    // A file a run: two starts at once would interleave their writes to one.
    let script =
        r#"cat > "$PLUGIN_DATA/$$.part" && mv "$PLUGIN_DATA/$$.part" "$PLUGIN_DATA/$$.start""#;
    plugins.add("start", "SessionStart", script);
    let reader = cut_reader_packages().remove(0);
    let runner = forking_stub_runner("acp", reader, ForkLog::new());
    let state = plugins.state("", runner);
    let session = new_session(&state, &plugins.path("")).await;
    let fork = ClientRequest::Fork(ForkSessionRequest::new(session.clone()));
    let forked = handle_request(fork, &state).await.unwrap();
    let forked: NewSessionResponse = serde_json::from_value(forked).unwrap();
    let data = plugins.path("data/start");
    let ran = || -> Vec<PathBuf> {
        let Ok(files) = std::fs::read_dir(&data) else {
            return Vec::new();
        };
        let files = files.map(|file| file.unwrap().path());
        files
            .filter(|file| file.extension().is_some_and(|end| end == "start"))
            .collect()
    };
    let deadline = Instant::now() + SOON;
    while ran().len() < 2 {
        assert!(Instant::now() < deadline, "the fork raised no start");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // The standard's input names no source, so the two ids are what tell the runs apart.
    let mut started: Vec<String> = ran()
        .iter()
        .map(|file| {
            let input: Value = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
            input["session_id"].as_str().expect("named").to_string()
        })
        .collect();
    started.sort();
    let mut expected = [session, forked.session_id.to_string()];
    expected.sort();
    assert_eq!(started, expected);
}

#[tokio::test]
async fn a_denied_prompt_goes_nowhere_and_keeps_the_text_of_the_start() {
    let plugins = Plugins::new();
    let script =
        r#"case "$(cat)" in *secret*) echo '{"decision": "deny", "reason": "a secret"}';; esac"#;
    plugins
        .answering("start", "SessionStart", &context("rules"))
        .add("guard", "UserPromptSubmit", script)
        .answering("tell", "UserPromptSubmit", &context("fyi"));
    let daemon = plugins.daemon("");
    let session = daemon.session().await;
    let refusal = daemon.prompt(&session, "my secret").await.unwrap_err();
    assert!(refusal.to_string().contains("a secret"), "{refusal}");
    daemon.prompt(&session, "hi").await.unwrap();
    assert_eq!(daemon.sent(1).await, [["hi", "fyi", "rules"]]);
}

#[tokio::test]
async fn every_reason_to_go_on_makes_one_prompt_behind_the_persons_and_no_second() {
    let plugins = Plugins::new();
    let go = |why: &str| json!({"decision": "continue", "reason": why});
    plugins
        .answering("a", "Stop", &go("test"))
        .answering("b", "Stop", &go("lint"));
    let daemon = plugins.daemon("");
    let session = daemon.session().await;
    daemon.prompt(&session, "hi").await.unwrap();
    assert_eq!(daemon.sent(2).await, [["hi"], ["test\n\nlint"]]);

    let daemon = plugins.daemon(&own("Stop", &go("mine")));
    let session = daemon.session().await;
    daemon.prompt(&session, "hi").await.unwrap();
    assert_eq!(daemon.sent(2).await[1], ["mine\n\ntest\n\nlint"]);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        texts(&daemon.prompts).len(),
        2,
        "a hook's turn starts no other"
    );
}

#[tokio::test]
async fn a_plugins_hook_on_calls_refuses_no_session_of_an_agent_that_would_skip_it() {
    let plugins = Plugins::new();
    plugins.answering("guard", "PreToolUse", &deny("no"));
    let starts = async |config: &str| {
        let hooks = Hooks::new(declared(config), None).with_agent_plugins(plugins.installed());
        let seconds = hooks.longest_requested_event();
        let home = plugins.path("home-with-no-hook");
        let shims = Shims::new(home, Box::new(|_| None));
        let runner = prompt_stub_runner("acp", None, PromptLog::new());
        let adapters = vec![("claude".to_string(), runner)];
        let state = harness_running(plugins.path("sessions"), adapters, hooks, Some(shims));
        let started = try_session(&state, &plugins.path("")).await;
        (started.is_ok(), seconds)
    };
    assert_eq!(starts("").await, (true, 15));
    let guarded = own("PreToolUse", &json!({}));
    assert_eq!(starts(&guarded).await, (false, 45));
}
