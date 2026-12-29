//! The hook `uniji hooks install` writes, run as the agent runs it: by a shell, from the
//! agent's own configuration, against the built binary.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

const SOON: Duration = Duration::from_secs(20);

struct Home {
    dir: tempfile::TempDir,
    daemon: Option<Child>,
    /// The socket an agent its daemon started finds in its environment.
    socket: Option<PathBuf>,
    /// The adapter it runs under, there too.
    adapter: Option<&'static str>,
}

impl Drop for Home {
    fn drop(&mut self) {
        if let Some(daemon) = &mut self.daemon {
            crate::support::stop(daemon);
        }
    }
}

impl Home {
    fn new(config: &str) -> Self {
        let dir = tempfile::tempdir().expect("a home");
        let home = Self {
            dir,
            daemon: None,
            socket: None,
            adapter: None,
        };
        std::fs::create_dir_all(home.config().parent().unwrap()).expect("creates");
        std::fs::write(home.config(), config).expect("writes");
        home
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn config(&self) -> PathBuf {
        self.path(".config/uniji/config.toml")
    }

    fn settings(&self) -> PathBuf {
        self.path(".claude/settings.json")
    }

    fn socket(&self) -> PathBuf {
        self.path(".uniji/uniji.sock")
    }

    fn command(&self, program: &str) -> Command {
        let mut command = Command::new(program);
        for (name, _) in std::env::vars_os() {
            let name = name.to_string_lossy();
            if ["UNIJI_", "CLAUDE", "CODEX", "OPENCODE", "HERMES"]
                .iter()
                .any(|ours| name.starts_with(ours))
            {
                command.env_remove(&*name);
            }
        }
        command
            .env("HOME", self.dir.path())
            .env("XDG_CONFIG_HOME", self.path(".config"));
        command
    }

    fn uniji(&self, args: &[&str]) -> String {
        let ran = self
            .command(env!("CARGO_BIN_EXE_uniji"))
            .args(args)
            .output()
            .expect("the binary runs");
        let printed = String::from_utf8_lossy(&ran.stdout).into_owned();
        assert!(ran.status.success(), "{args:?}: {printed}{ran:?}");
        printed
    }

    fn installed(config: &str) -> Self {
        let home = Self::new(config);
        home.uniji(&["hooks", "install", "claude"]);
        home
    }

    fn start_daemon(&mut self) {
        let mut daemon = self.command(env!("CARGO_BIN_EXE_uniji"));
        daemon.arg("daemon");
        self.start(daemon);
    }

    fn start(&mut self, mut daemon: Command) {
        let daemon = daemon
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("the daemon starts");
        self.daemon = Some(daemon);
        let deadline = Instant::now() + SOON;
        while std::os::unix::net::UnixStream::connect(self.socket()).is_err() {
            assert!(Instant::now() < deadline, "the daemon never listened");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Runs what the settings file has on `event`, as Claude Code does.
    fn fire(&self, event: &str, payload: &str) -> Output {
        let settings: Value =
            serde_json::from_slice(&std::fs::read(self.settings()).expect("reads")).expect("JSON");
        let command = settings["hooks"][event][0]["hooks"][0]["command"]
            .as_str()
            .expect("a command");
        self.run(self.command("sh").args(["-c", command]), payload)
    }

    /// Runs `command` as an agent's hook, with `payload` on its standard input.
    fn run(&self, command: &mut Command, payload: &str) -> Output {
        let mut child = command
            .envs(self.socket.as_ref().map(|path| ("UNIJI_SOCKET", path)))
            .envs(self.adapter.map(|name| ("UNIJI_ADAPTER", name)))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the shell runs");
        let _ = child
            .stdin
            .take()
            .expect("stdin")
            .write_all(payload.as_bytes());
        child.wait_with_output().expect("ends")
    }

    fn before(&self) -> Value {
        self.said("PreToolUse", &shell_call())["hookSpecificOutput"].clone()
    }

    /// What the entry on `event` prints, having gone well.
    fn said(&self, event: &str, payload: &Value) -> Value {
        let ran = self.fire(event, &payload.to_string());
        assert_eq!(ran.status.code(), Some(0), "{ran:?}");
        if ran.stdout.is_empty() {
            return Value::Null;
        }
        serde_json::from_slice(&ran.stdout).expect("JSON")
    }

    fn logged(&self) -> Vec<Value> {
        logged_in(&self.path("log"))
    }
}

/// The hook inputs logged in `file`, none when no hook made it.
fn logged_in(file: &Path) -> Vec<Value> {
    let text = match std::fs::read_to_string(file) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => panic!("{}: {error}", file.display()),
    };
    text.lines()
        .map(|line| serde_json::from_str(line).expect("one JSON object a line"))
        .collect()
}

fn shell_call() -> Value {
    json!({
        "session_id": "0c1f", "transcript_path": "/t.jsonl", "cwd": "/",
        "hook_event_name": "PreToolUse", "tool_name": "Bash",
        "tool_input": {"command": "git status"}, "tool_use_id": "toolu_1",
    })
}

fn hook(event: &str, script: &str, more: &str) -> String {
    let command = Value::from(format!("sh -c '{script}'"));
    format!("[[hooks]]\nevent = \"{event}\"\ncommand = {command}\n{more}\n")
}

fn prompted(prompt: &str) -> Value {
    json!({
        "session_id": "0c1f", "transcript_path": "/t.jsonl", "cwd": "/",
        "hook_event_name": "UserPromptSubmit", "prompt": prompt,
    })
}

fn started(source: &str) -> Value {
    json!({
        "session_id": "0c1f", "transcript_path": "/t.jsonl", "cwd": "/",
        "hook_event_name": "SessionStart", "source": source,
    })
}

fn runs_hooks() -> Value {
    json!({"_meta": {"sh.uniji/runHooks": {"timeout": 30}}})
}

/// Logs what it read, less the last newline, and the socket it was handed.
const LOG: &str = "tee -a ~/log >/dev/null; echo >> ~/log; echo \"$UNIJI_SOCKET\" >> ~/socket";

/// Answers `initialize` with these capabilities, then hands `then` the connection.
fn fake_daemon(
    socket: &Path,
    capabilities: Value,
    then: impl FnOnce(&mut dyn BufRead, &mut dyn Write) + Send + 'static,
) {
    std::fs::create_dir_all(socket.parent().unwrap()).expect("creates");
    let listener = UnixListener::bind(socket).expect("binds");
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accepts");
        let mut lines = BufReader::new(stream.try_clone().expect("clones"));
        let mut line = String::new();
        lines.read_line(&mut line).expect("reads");
        let asked: Value = serde_json::from_str(&line).expect("JSON");
        let answer = json!({"jsonrpc": "2.0", "id": asked["id"], "result": {
            "protocolVersion": 2, "info": {"name": "fake", "version": "0"},
            "capabilities": capabilities,
            "_meta": {"sh.uniji/initialize": {
                "version": uniji_protocol::initialize::protocol_version()}},
        }});
        writeln!(stream, "{answer}").expect("answers");
        then(&mut lines, &mut stream);
    });
}

#[test]
fn the_hook_greets_the_daemon_as_a_connection_no_relayed_server_is_dialled_for() {
    let home = Home::installed(&hook("PreToolUse", LOG, ""));
    let (greeted, greeting) = channel();
    std::fs::create_dir_all(home.socket().parent().unwrap()).expect("creates");
    let listener = UnixListener::bind(home.socket()).expect("binds");
    std::thread::spawn(move || {
        let (stream, _) = listener.accept().expect("accepts");
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line).expect("reads");
        greeted
            .send(serde_json::from_str::<Value>(&line).expect("JSON"))
            .expect("the test waits");
    });

    home.before();

    let greeting = greeting.recv_timeout(SOON).expect("the hook greets");
    assert_eq!(
        greeting["params"]["_meta"]["sh.uniji/initialize"]["profile"],
        "trusted"
    );
}

#[test]
fn a_daemon_started_with_few_open_files_allowed_raises_its_limit() {
    let mut home = Home::installed(&hook("PreToolUse", "ulimit -n > ~/limit", ""));
    let mut daemon = home.command("/bin/sh");
    daemon.args([
        "-c",
        "ulimit -Sn 256; exec \"$0\" daemon",
        env!("CARGO_BIN_EXE_uniji"),
    ]);
    home.start(daemon);

    home.fire("PreToolUse", &shell_call().to_string());

    let limit = std::fs::read_to_string(home.path("limit")).expect("the hook ran");
    let hard = home
        .command("/bin/sh")
        .args(["-c", "ulimit -Hn"])
        .output()
        .expect("runs");
    let hard = String::from_utf8_lossy(&hard.stdout)
        .trim()
        .parse()
        .unwrap_or(u64::MAX);
    assert_eq!(limit.trim(), hard.min(10_240).to_string());
}

#[test]
fn an_install_says_what_it_wrote_and_a_second_changes_nothing() {
    let home = Home::new("");
    let said = home.uniji(&["hooks", "install", "claude-acp"]);
    assert!(said.contains(".claude/settings.json"), "{said}");
    assert!(said.contains("hook <event> --agent claude"), "{said}");
    let written = std::fs::read(home.settings()).expect("reads");

    let again = home.uniji(&["hooks", "install"]);
    assert!(again.contains("settings.json already has `"), "{again}");
    assert_eq!(std::fs::read(home.settings()).expect("reads"), written);

    home.uniji(&["hooks", "uninstall"]);
    let left = std::fs::read_to_string(home.settings()).expect("reads");
    assert_eq!(left.trim(), "{}");
}

#[test]
fn an_install_naming_no_agent_leaves_a_machine_without_one_alone() {
    let home = Home::new("");
    let ran = home
        .command(env!("CARGO_BIN_EXE_uniji"))
        .args(["hooks", "install"])
        .output()
        .expect("the binary runs");
    assert!(!ran.status.success());
    assert!(!home.path(".claude").exists());
}

#[test]
fn with_no_daemon_a_command_hook_still_runs() {
    let home = Home::installed(
        &[
            hook("PreToolUse", LOG, "tool = \"shell\""),
            hook("PreToolUse", "echo no >&2; exit 2", ""),
        ]
        .concat(),
    );

    assert_eq!(
        home.before(),
        json!({"hookEventName": "PreToolUse", "permissionDecision": "deny",
            "permissionDecisionReason": "no"})
    );
    let logged = home.logged();
    assert_eq!(logged.len(), 1);
    assert_eq!(logged[0]["agent"], "claude");
    assert_eq!(logged[0]["agent_session_id"], "0c1f");
    assert_eq!(
        logged[0]["tool_profile"],
        json!({"name": "shell", "input": {"command": "git status"}})
    );
}

#[test]
fn with_a_daemon_the_daemon_runs_the_hook_and_nobody_else_does() {
    let mut home =
        Home::installed(&[hook("PreToolUse", LOG, ""), hook("PostToolUse", LOG, "")].concat());
    home.start_daemon();

    assert_eq!(home.before(), Value::Null);
    let mut ended = shell_call();
    ended["error"] = "Exit code 3\nout".into();
    let ran = home.fire("PostToolUseFailure", &ended.to_string());
    assert_eq!(ran.status.code(), Some(0), "{ran:?}");

    let logged = home.logged();
    let events: Vec<_> = logged.iter().map(|read| &read["hook_event_name"]).collect();
    assert_eq!(events, ["PreToolUse", "PostToolUse"]);
    assert_eq!(logged[1]["tool_profile"]["result"]["exit_code"], 3);
    let socket = std::fs::canonicalize(home.socket()).expect("the daemon listens");
    let handed = std::fs::read_to_string(home.path("socket")).expect("reads");
    for line in handed.lines() {
        assert_eq!(std::fs::canonicalize(line).expect("a socket"), socket);
    }
}

#[test]
fn a_daemon_that_never_greets_does_not_hold_the_call() {
    let home = Home::installed(&hook("PreToolUse", LOG, ""));
    std::fs::create_dir_all(home.socket().parent().unwrap()).expect("creates");
    let _wedged = UnixListener::bind(home.socket()).expect("binds");
    let from = Instant::now();
    assert_eq!(home.before(), Value::Null);
    assert!(from.elapsed() < SOON, "held {:?}", from.elapsed());
    assert_eq!(home.logged().len(), 1);
}

#[test]
fn a_daemon_that_does_not_take_the_request_leaves_the_hook_to_the_shim() {
    let older = Home::installed(&hook("PreToolUse", LOG, ""));
    fake_daemon(&older.socket(), json!({}), |lines, _| {
        let mut request = String::new();
        lines.read_line(&mut request).expect("reads");
    });
    assert_eq!(older.before(), Value::Null);
    assert_eq!(older.logged().len(), 1);

    let refusing = Home::installed(&hook("PreToolUse", LOG, ""));
    fake_daemon(&refusing.socket(), runs_hooks(), |lines, stream| {
        let mut request = String::new();
        lines.read_line(&mut request).expect("reads");
        let asked: Value = serde_json::from_str(&request).expect("JSON");
        let refusal = json!({"jsonrpc": "2.0", "id": asked["id"],
            "error": {"code": -32602, "message": "no"}});
        writeln!(stream, "{refusal}").expect("answers");
    });
    assert_eq!(refusing.before(), Value::Null);
    assert_eq!(refusing.logged().len(), 1);
}

/// A daemon that takes one request and hangs up, handing back what it read.
fn dying_daemon(socket: &Path) -> Receiver<String> {
    let (heard, asked) = channel();
    fake_daemon(socket, runs_hooks(), move |lines, _| {
        let mut request = String::new();
        lines.read_line(&mut request).expect("reads the request");
        heard.send(request).expect("the test listens");
    });
    asked
}

fn assert_asked_to_run_the_hook(asked: &Receiver<String>) {
    let request = asked.recv_timeout(SOON).expect("the daemon is asked");
    assert!(request.contains("_sh.uniji/hook/run"), "{request}");
    let asked: Value = serde_json::from_str(&request).expect("JSON");
    assert_eq!(asked["params"]["timeout"], 35, "as long as the shim waits");
}

#[test]
fn a_daemon_that_dies_on_the_request_runs_no_hook_twice() {
    let open = Home::installed(&hook("PreToolUse", LOG, ""));
    let asked = dying_daemon(&open.socket());
    let said = open.before();
    assert_asked_to_run_the_hook(&asked);
    assert_eq!(said["permissionDecision"], Value::Null);
    let told = said["additionalContext"]
        .as_str()
        .expect("the agent is told");
    assert!(told.contains("gave no answer"), "{told}");
    assert_eq!(open.logged(), [] as [serde_json::Value; 0]);

    let closed = Home::installed(&hook("PreToolUse", LOG, "on-failure = \"deny\""));
    let asked = dying_daemon(&closed.socket());
    assert_eq!(closed.before()["permissionDecision"], "deny");
    assert_asked_to_run_the_hook(&asked);
    assert_eq!(closed.logged(), [] as [serde_json::Value; 0]);

    let elsewhere = hook(
        "PreToolUse",
        LOG,
        "tool = \"file.read\"\non-failure = \"deny\"",
    );
    let elsewhere = Home::installed(&elsewhere);
    let asked = dying_daemon(&elsewhere.socket());
    assert_eq!(elsewhere.before()["permissionDecision"], Value::Null);
    assert_asked_to_run_the_hook(&asked);
}

#[test]
fn a_file_that_does_not_read_refuses_the_call_alone_with_no_daemon_or_a_lost_answer() {
    let die = |lines: &mut dyn BufRead, _: &mut dyn Write| {
        lines
            .read_line(&mut String::new())
            .expect("reads the request");
    };
    let unread = |config: &str, is_lost: bool| {
        let home = Home::installed("");
        std::fs::write(home.config(), config).expect("writes");
        if is_lost {
            fake_daemon(&home.socket(), runs_hooks(), die);
        }
        home
    };

    let malformed = "[[hooks]]\nevent = \"s3cret\"\n";
    let refused = "[listener]\naddress = \"s3cret\"\n";
    for (config, is_lost, at) in [
        (malformed, true, "line 2"),
        (malformed, false, "line 2"),
        (refused, true, "config check"),
        (refused, false, "config check"),
    ] {
        let home = unread(config, is_lost);
        let ran = home.fire("PreToolUse", &shell_call().to_string());
        let detail = String::from_utf8_lossy(&ran.stderr);
        assert!(detail.contains("s3cret"), "{detail}");
        let said: Value = serde_json::from_slice(&ran.stdout).expect("JSON");
        let said = &said["hookSpecificOutput"];
        assert_eq!(said["permissionDecision"], "deny");
        let why = said["permissionDecisionReason"].as_str().expect("a reason");
        assert!(why.contains(home.config().to_str().unwrap()), "{why}");
        assert!(why.contains(at), "{why}");
        assert!(!why.contains("s3cret"), "the file's text stays here: {why}");
    }

    let mut ended = shell_call();
    ended["hook_event_name"] = "PostToolUse".into();
    ended["tool_response"] = json!({"stdout": "ok"});
    let others = [
        ("PostToolUse", ended),
        ("UserPromptSubmit", prompted("go")),
        ("SessionStart", started("startup")),
    ];
    for (is_lost, (event, payload)) in [true, false]
        .into_iter()
        .flat_map(|is_lost| others.iter().map(move |other| (is_lost, other)))
    {
        let home = unread(malformed, is_lost);
        let said = home.said(event, payload);
        assert_eq!(said["decision"], Value::Null, "{event}: {said}");
        let nested = &said["hookSpecificOutput"]["permissionDecision"];
        assert_eq!(*nested, Value::Null, "{event}: {said}");
        let told = said["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .expect("the agent is told");
        assert!(told.contains(home.config().to_str().unwrap()), "{told}");
        assert!(!told.contains("s3cret"), "{told}");
    }
}

#[test]
fn a_hook_that_crashes_lets_the_call_go_and_says_so() {
    let home = Home::installed(&hook("PreToolUse", "cat ~/token >&2; exit 1", ""));
    std::fs::write(home.path("token"), "s3cret").expect("writes");
    let ran = home.fire("PreToolUse", &shell_call().to_string());
    assert!(String::from_utf8_lossy(&ran.stderr).contains("s3cret"));
    let said = home.before();
    assert_eq!(said["permissionDecision"], Value::Null, "{said}");
    let told = said["additionalContext"]
        .as_str()
        .expect("the agent is told");
    assert!(told.contains("failed, so it had no say"), "{told}");
    assert!(!told.contains("s3cret"), "the cause stays here: {told}");
}

#[test]
fn the_entry_never_exits_2_which_would_deny_the_call() {
    let home = Home::installed("");
    let ran = home.fire("PreToolUse", "not a payload");
    assert_eq!(ran.status.code(), Some(1), "{ran:?}");
    assert_eq!(ran.stdout, [] as [u8; 0]);

    let settings = std::fs::read_to_string(home.settings()).expect("reads");
    let uniji = env!("CARGO_BIN_EXE_uniji");
    for broken in [
        settings.replace(uniji, "/nowhere/uniji"),
        settings.replace(" hook PreToolUse", " no-such-verb PreToolUse"),
    ] {
        assert_ne!(broken, settings);
        std::fs::write(home.settings(), broken).expect("writes");
        let ran = home.fire("PreToolUse", &shell_call().to_string());
        assert_eq!(ran.status.code(), Some(1), "{ran:?}");
    }
}

/// Every prompt and start logged, a prompt then denied and a start answered.
fn answering_both() -> String {
    [
        hook("UserPromptSubmit", LOG, ""),
        hook("UserPromptSubmit", "echo no >&2; exit 2", ""),
        hook("SessionStart", LOG, ""),
        hook(
            "SessionStart",
            r#"echo "{\"decision\": \"continue\", \"reason\": \"read the notes\"}""#,
            "",
        ),
    ]
    .concat()
}

fn answers_both(home: &Home) {
    assert_eq!(
        home.said("UserPromptSubmit", &prompted("go")),
        json!({"decision": "block", "reason": "no"})
    );
    let start = &home.said("SessionStart", &started("startup"))["hookSpecificOutput"];
    assert_eq!(start["additionalContext"], "read the notes");
    assert_eq!(
        home.said("SessionStart", &started("resume")),
        Value::Null,
        "a resume spends no turn"
    );
    let logged = home.logged();
    let read: Vec<_> = logged
        .iter()
        .map(|read| (read["prompt"].as_str(), read["source"].as_str()))
        .collect();
    assert_eq!(
        read,
        [
            (Some("go"), None),
            (None, Some("new")),
            (None, Some("resume"))
        ]
    );
    assert_eq!(logged[0]["agent_session_id"], "0c1f");
}

#[test]
fn outside_uniji_a_prompt_and_a_start_run_their_hooks_with_a_daemon_or_without() {
    let mut home = Home::installed(&answering_both());
    answers_both(&home);
    std::fs::remove_file(home.path("log")).expect("forgets");
    home.start_daemon();
    answers_both(&home);
}

const SIDE_CHAT: &str =
    "side-chat = { agent = \"claude\", model = \"haiku\", prompt = \"Is it safe?\" }";

/// A guard on `event` that only a daemon can run, which is never up when these fire.
fn guard(event: &str, handler: &str, more: &str) -> String {
    format!(
        "[tools.gate]\ncommand = \"/nonexistent/gate\"\n\
         [[hooks]]\nevent = \"{event}\"\n{handler}\n{more}\n"
    )
}

const MCP_TOOL: &str = "mcp-tool = { server = \"gate\", tool = \"check\" }";
const DENY: &str = "on-failure = \"deny\"";

#[test]
fn a_guard_that_needs_the_daemon_refuses_without_one_when_set_to_deny() {
    let call = Home::installed(&guard("PreToolUse", MCP_TOOL, DENY)).before();
    assert_eq!(call["permissionDecision"], "deny", "{call}");
    let why = call["permissionDecisionReason"].as_str().expect("a reason");
    assert!(
        why.contains("`check` needs a running Uniji daemon"),
        "{why}"
    );

    for (handler, name) in [(MCP_TOOL, "check"), (SIDE_CHAT, "side-chat")] {
        let home = Home::installed(&guard("UserPromptSubmit", handler, DENY));
        let said = home.said("UserPromptSubmit", &prompted("go"));
        assert_eq!(said["decision"], "block", "{said}");
        let why = said["reason"].as_str().expect("a reason");
        assert!(
            why.contains(&format!("`{name}` needs a running Uniji daemon")),
            "{why}"
        );
    }
}

#[test]
fn a_guard_that_needs_the_daemon_goes_on_without_one_and_the_agent_is_told() {
    for (event, payload, handler, name) in [
        ("PreToolUse", shell_call(), MCP_TOOL, "check"),
        ("UserPromptSubmit", prompted("go"), MCP_TOOL, "check"),
        ("UserPromptSubmit", prompted("go"), SIDE_CHAT, "side-chat"),
    ] {
        let home = Home::installed(&guard(event, handler, ""));
        let ran = home.fire(event, &payload.to_string());
        let error = String::from_utf8_lossy(&ran.stderr);
        assert!(error.contains("needs a running Uniji daemon"), "{error}");
        assert!(!error.contains("was skipped"), "said once: {error}");
        let said: Value = serde_json::from_slice(&ran.stdout).expect("JSON");
        assert_eq!(said["decision"], Value::Null, "{said}");
        let nested = &said["hookSpecificOutput"];
        assert_eq!(nested["permissionDecision"], Value::Null, "{said}");
        let told = nested["additionalContext"].as_str().expect("a note");
        assert!(
            told.contains(&format!("the hook `{name}` failed, so it had no say")),
            "{told}"
        );
    }
}

#[test]
fn a_daemon_that_never_greets_counts_as_none_for_a_guard_that_needs_it() {
    let wedged = |more| {
        let home = Home::installed(&guard("PreToolUse", MCP_TOOL, more));
        std::fs::create_dir_all(home.socket().parent().unwrap()).expect("creates");
        let listener = UnixListener::bind(home.socket()).expect("binds");
        (home, listener)
    };
    let (closed, _held) = wedged(DENY);
    assert_eq!(closed.before()["permissionDecision"], "deny");
    let (open, _held) = wedged("");
    let said = open.before();
    assert_eq!(said["permissionDecision"], Value::Null, "{said}");
    let told = said["additionalContext"].as_str().expect("a note");
    assert!(told.contains("`check` failed"), "{told}");
}

#[test]
fn an_mcp_tool_is_skipped_aloud_without_a_daemon() {
    let home = Home::installed(
        "[tools.gate]\ncommand = \"/nonexistent/gate\"\n\
         [[hooks]]\nevent = \"SessionStart\"\nmcp-tool = { server = \"gate\", tool = \"check\" }\n",
    );
    let ran = home.fire("SessionStart", &started("startup").to_string());
    assert_eq!(ran.stdout, [] as [u8; 0], "{ran:?}");
    let error = String::from_utf8_lossy(&ran.stderr);
    assert!(error.contains("`check` was skipped"), "{error}");
}

#[test]
fn a_handler_only_the_daemon_runs_is_skipped_aloud_without_one() {
    let home =
        Home::installed("[[hooks]]\nevent = \"SessionStart\"\nfollowup = \"read the notes\"\n");
    let ran = home.fire("SessionStart", &started("startup").to_string());
    assert_eq!(ran.stdout, [] as [u8; 0], "{ran:?}");
    let error = String::from_utf8_lossy(&ran.stderr);
    assert!(error.contains("`read the notes` was skipped"), "{error}");
}

/// An agent that runs its own hooks as Claude Code does, inside the requests they belong to.
/// Another starts in the same directory while it opens a session.
const HOOKED_AGENT: &str = r#"cd "$(dirname "$0")" || exit 1
answer() { printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$id" "$1"; }
raise() { sh "$1.sh" < "$1.json" > "$1.out" 2> "$1.err"; echo $? > "$1.code"; }
standalone() { env -u UNIJI_ADAPTER -u UNIJI_SOCKET sh SessionStart.sh < standalone.json; } > /dev/null 2>&1
while IFS= read -r line; do
  id=$(printf '%s' "$line" | sed -E 's/^[^{]*[{][^{]*"id":("[^"]*"|[0-9]+).*/\1/')
  case "$line" in
    *'"method":"initialize"'*) answer '{"protocolVersion":1}' ;;
    *'"method":"session/new"'*) raise SessionStart; standalone; answer '{"sessionId":"0c1f"}' ;;
    *'"method":"session/prompt"'*) raise UserPromptSubmit; answer '{"stopReason":"end_turn"}' ;;
  esac
done
"#;

#[test]
fn in_a_session_uniji_hosts_the_daemon_runs_the_hooks_and_the_shim_says_nothing() {
    let config = [
        hook("UserPromptSubmit", LOG, ""),
        hook("SessionStart", LOG, ""),
        hook("SessionStart", "echo ran >> ~/starts", ""),
    ]
    .concat();
    let mut home = Home::installed(&config);
    let agent = home.path("agent.sh");
    std::fs::write(&agent, HOOKED_AGENT).expect("writes");
    let command = Value::from(format!("sh {}", agent.display()));
    std::fs::write(
        home.config(),
        format!("[agents.claude]\ncommand = {command}\n{config}"),
    )
    .expect("writes");
    let settings: Value =
        serde_json::from_slice(&std::fs::read(home.settings()).expect("reads")).expect("JSON");
    let mut start = started("startup");
    start["cwd"] = home.dir.path().to_str().expect("UTF-8").into();
    for (event, payload) in [
        ("SessionStart", start.clone()),
        ("UserPromptSubmit", prompted("go")),
    ] {
        let command = settings["hooks"][event][0]["hooks"][0]["command"].as_str();
        std::fs::write(home.path(&format!("{event}.sh")), command.expect("ours")).expect("writes");
        let payload = payload.to_string();
        std::fs::write(home.path(&format!("{event}.json")), payload).expect("writes");
    }
    start["session_id"] = "standalone".into();
    std::fs::write(home.path("standalone.json"), start.to_string()).expect("writes");
    home.start_daemon();

    let cwd = home.dir.path().to_string_lossy().into_owned();
    home.uniji(&["session", "start", "--cwd", &cwd, "--prompt", "go"]);
    let deadline = Instant::now() + SOON;
    let written = |name: &str| std::fs::read_to_string(home.path(name)).unwrap_or_default();
    while !written("UserPromptSubmit.code").ends_with('\n') || written("starts").lines().count() < 2
    {
        assert!(Instant::now() < deadline, "the agent raised its hooks");
        std::thread::sleep(Duration::from_millis(20));
    }

    for event in ["SessionStart", "UserPromptSubmit"] {
        let file = |end: &str| {
            std::fs::read_to_string(home.path(&format!("{event}.{end}"))).expect("the hook ran")
        };
        assert_eq!(file("code"), "0\n", "{event}: {}", file("err"));
        assert_eq!(file("out"), "", "{event}: {}", file("err"));
        assert_eq!(file("err"), "", "{event}");
    }
    let (logged, others): (Vec<_>, Vec<_>) = home
        .logged()
        .into_iter()
        .partition(|read| read["agent_session_id"] != "standalone");
    assert_eq!(
        others.len(),
        1,
        "a session Uniji does not host has its own start"
    );
    let count = |event: &str| {
        let ours = logged
            .iter()
            .filter(|read| read["hook_event_name"] == event);
        ours.count()
    };
    assert!(
        logged.iter().all(|read| read["session_id"].is_string()),
        "the daemon ran each: {logged:?}"
    );
    assert_eq!(count("SessionStart"), 1, "{logged:?}");
    assert_eq!(count("UserPromptSubmit"), 1, "{logged:?}");
}

/// The agent of `config`, which logs that it started and raises a call in its turn.
fn declare_agent(home: &Home, config: &str) {
    let agent = home.path("agent.sh");
    let script = HOOKED_AGENT
        .replacen('\n', "\necho ran >> agents\n", 1)
        .replace(
            "raise UserPromptSubmit;",
            "raise UserPromptSubmit; raise PreToolUse;",
        );
    std::fs::write(&agent, script).expect("writes");
    let command = Value::from(format!("sh {}", agent.display()));
    let config = format!("[agents.claude]\ncommand = {command}\n{config}");
    std::fs::write(home.config(), config).expect("writes");
}

fn run_in(home: &Home, more: &[&str]) -> Output {
    let cwd = home.dir.path().to_string_lossy().into_owned();
    home.command(env!("CARGO_BIN_EXE_uniji"))
        .args(["run", "--agent", "claude", "--cwd", &cwd])
        .args(more)
        .arg("go")
        .output()
        .expect("the binary runs")
}

#[test]
fn an_ephemeral_run_refuses_an_agent_that_would_skip_a_guard_as_a_daemon_does() {
    let mut home = Home::new("");
    declare_agent(&home, &hook("PreToolUse", LOG, ""));
    let ephemeral = run_in(&home, &["--ephemeral"]);
    home.start_daemon();
    let hosted = run_in(&home, &[]);

    let said = |ran: &Output| String::from_utf8_lossy(&ran.stderr).into_owned();
    assert!(!ephemeral.status.success(), "{ephemeral:?}");
    let error = said(&ephemeral);
    assert!(error.contains("uniji hooks install claude"), "{error}");
    assert_eq!(error, said(&hosted));
    assert_eq!(ephemeral.status.code(), hosted.status.code());
}

#[test]
fn an_ephemeral_run_whose_agent_runs_the_hooks_runs_each_once() {
    let events = ["SessionStart", "UserPromptSubmit", "PreToolUse"];
    let config: String = events.map(|event| hook(event, LOG, "")).concat();
    let home = Home::installed(&config);
    declare_agent(&home, &config);
    let settings: Value =
        serde_json::from_slice(&std::fs::read(home.settings()).expect("reads")).expect("JSON");
    let payloads = [started("startup"), prompted("go"), shell_call()];
    for (event, payload) in events.into_iter().zip(payloads) {
        let command = settings["hooks"][event][0]["hooks"][0]["command"].as_str();
        std::fs::write(home.path(&format!("{event}.sh")), command.expect("ours")).expect("writes");
        std::fs::write(home.path(&format!("{event}.json")), payload.to_string()).expect("writes");
    }

    let ran = run_in(&home, &["--ephemeral"]);

    assert!(ran.status.success(), "{ran:?}");
    let read = |name: &str| std::fs::read_to_string(home.path(name)).unwrap_or_default();
    assert_eq!(read("agents"), "ran\n", "{ran:?}");
    let logged = home.logged();
    let raised: Vec<_> = logged
        .iter()
        .filter_map(|read| read["hook_event_name"].as_str())
        .collect();
    assert_eq!(raised, events, "{ran:?}");
}

#[test]
fn an_ephemeral_run_is_refused_under_a_guard_only_a_daemon_runs() {
    let on = |event: &str| {
        format!(
            "[tools.gate]\ncommand = \"/nonexistent/gate\"\n\
             [[hooks]]\nevent = \"{event}\"\nmcp-tool = {{ server = \"gate\", tool = \"check\" }}\n"
        )
    };
    let home = Home::installed(&on("PreToolUse"));
    declare_agent(&home, &on("PreToolUse"));
    let refused = run_in(&home, &["--ephemeral"]);
    assert!(!refused.status.success(), "{refused:?}");
    let error = String::from_utf8_lossy(&refused.stderr);
    assert!(error.contains("`check`"), "{error}");
    assert!(error.contains("without `--ephemeral`"), "{error}");
    assert!(!home.path("agents").exists(), "no agent was started");

    declare_agent(&home, &on("PostToolUse"));
    let ran = run_in(&home, &["--ephemeral"]);
    assert!(ran.status.success(), "a hook that only observes: {ran:?}");
}

#[test]
fn an_agent_whose_daemon_is_away_leaves_its_events_to_it() {
    let mut home = Home::installed(&answering_both());
    std::fs::create_dir_all(home.socket().parent().unwrap()).expect("creates");
    home.socket = Some(home.socket());
    answers_both(&home);
    std::fs::remove_file(home.path("log")).expect("forgets");

    home.adapter = Some("claude");
    for (event, payload) in [
        ("UserPromptSubmit", prompted("go")),
        ("SessionStart", started("startup")),
    ] {
        let ran = home.fire(event, &payload.to_string());
        assert_eq!(ran.status.code(), Some(0), "{ran:?}");
        assert_eq!(ran.stdout, [] as [u8; 0], "{ran:?}");
        assert!(String::from_utf8_lossy(&ran.stderr).contains("is away"));
    }
    assert_eq!(home.logged(), [] as [Value; 0]);

    home.socket = Some(PathBuf::from("/nowhere/uniji.sock"));
    answers_both(&home);
}

/// Runs `uniji hooks install` with the fake Codex a declared codex-acp brings, and none on `PATH`.
fn install_codex(home: &Home, agent: &str) -> Output {
    home.command(env!("CARGO_BIN_EXE_uniji"))
        .env("PATH", "/usr/bin:/bin")
        .args(["hooks", "install", agent])
        .output()
        .expect("the binary runs")
}

fn codex_reads(home: &Home, payload: &Value) -> Value {
    agent_reads(home, "codex", payload)
}

/// What `uniji hook` prints for `agent` on `payload`, having gone well.
fn agent_reads(home: &Home, agent: &str, payload: &Value) -> Value {
    let event = payload["hook_event_name"].as_str().expect("an event");
    let mut child = home
        .command(env!("CARGO_BIN_EXE_uniji"))
        .envs(home.adapter.map(|name| ("UNIJI_ADAPTER", name)))
        .args(["hook", event, "--agent", agent])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("the binary runs");
    let mut input = child.stdin.take().expect("stdin");
    write!(input, "{payload}").expect("writes");
    drop(input);
    let ran = child.wait_with_output().expect("ends");
    assert!(ran.status.success(), "{ran:?}");
    if ran.stdout.is_empty() {
        return Value::Null;
    }
    serde_json::from_slice(&ran.stdout).expect("JSON")
}

#[test]
fn codex_reads_an_ask_as_a_refusal_that_says_the_call_needs_approval() {
    let ask = r#"echo "{\"decision\": \"ask\", \"reason\": \"it pushes\"}""#;
    let home = Home::new(&hook("PreToolUse", ask, ""));
    let said = &codex_reads(&home, &shell_call())["hookSpecificOutput"];
    assert_eq!(said["permissionDecision"], "deny");
    let reason = said["permissionDecisionReason"].as_str().expect("a reason");
    assert!(reason.contains("must approve this call"), "{reason}");
    assert!(reason.ends_with("it pushes"), "{reason}");
}

#[test]
fn a_thread_codex_acp_keeps_to_itself_runs_no_hook() {
    let mut home = Home::new(
        &[
            hook("UserPromptSubmit", LOG, ""),
            hook("SessionStart", LOG, ""),
        ]
        .concat(),
    );
    let both = |home: &Home| {
        for mut payload in [started("fork"), prompted("suggest one")] {
            payload["transcript_path"] = Value::Null;
            codex_reads(home, &payload);
        }
    };
    home.adapter = Some("codex-acp");
    both(&home);
    assert_eq!(home.logged(), [] as [Value; 0]);
    home.adapter = None;
    both(&home);
    assert_eq!(
        home.logged().len(),
        2,
        "an ephemeral `codex exec` of a person's"
    );
}

#[test]
fn an_install_asks_the_adapters_codex_where_the_one_on_path_does_not_answer() {
    let fake = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../uniji-daemon/src/shim/fake-codex.sh"
    );
    let command = Value::from(format!("sh '{fake}'"));
    let home = Home::new(&format!("[agents.codex-acp]\ncommand = {command}\n"));
    let codex = home.path("bin/codex");
    std::fs::create_dir_all(home.path("bin")).expect("creates");
    std::fs::write(&codex, "#!/bin/sh\nexit 1\n").expect("writes");
    std::fs::set_permissions(&codex, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    let ran = home
        .command(env!("CARGO_BIN_EXE_uniji"))
        .env(
            "PATH",
            format!("{}:/usr/bin:/bin", home.path("bin").display()),
        )
        .args(["hooks", "install", "codex"])
        .output()
        .expect("the binary runs");
    assert!(ran.status.success(), "{ran:?}");
}

#[test]
fn codex_is_brought_to_trust_the_hook_and_an_untrusted_one_is_said() {
    let fake = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../uniji-daemon/src/shim/fake-codex.sh"
    );
    let command = Value::from(format!("sh '{fake}'"));
    let home = Home::new(&format!("[agents.codex-acp]\ncommand = {command}\n"));
    let stubborn = home.path(".codex/stubborn");
    std::fs::create_dir_all(home.path(".codex")).expect("creates");
    std::fs::write(&stubborn, "").expect("writes");

    let ran = install_codex(&home, "codex");
    assert!(!ran.status.success(), "{ran:?}");
    let error = String::from_utf8_lossy(&ran.stderr);
    assert!(error.contains("skips it until it is trusted"), "{error}");

    std::fs::remove_file(stubborn).expect("removes");
    let ran = install_codex(&home, "codex-acp");
    assert!(ran.status.success(), "{ran:?}");
    let said = String::from_utf8_lossy(&ran.stdout);
    assert!(said.contains(".codex/config.toml: Codex's trust"), "{said}");
    let ran = home
        .command(env!("CARGO_BIN_EXE_uniji"))
        .envs([("PATH", "/usr/bin:/bin"), ("CODEX_HOME", "elsewhere")])
        .current_dir(home.dir.path())
        .args(["hooks", "install", "codex"])
        .output()
        .expect("the binary runs");
    assert!(ran.status.success(), "a relative home: {ran:?}");
    assert!(home.path("elsewhere/config.toml").exists());
}

#[test]
fn a_config_that_does_not_parse_is_what_an_install_of_codex_reports() {
    let home = Home::new("agents = [\n");
    let ran = install_codex(&home, "codex");
    assert!(!ran.status.success(), "{ran:?}");
    let error = String::from_utf8_lossy(&ran.stderr);
    let file = home.config().display().to_string();
    assert!(error.contains(&file), "{error}");
    assert!(error.contains("TOML parse error at line"), "{error}");
    assert!(!error.contains("no codex-acp agent declared"), "{error}");
}

#[test]
fn a_config_that_does_not_parse_stops_nothing_that_does_without_it() {
    let home = Home::new("agents = [\n");
    home.uniji(&["hooks", "install", "claude"]);
    home.uniji(&["hooks", "uninstall", "claude", "codex"]);

    let fake = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../uniji-daemon/src/shim/fake-codex.sh"
    );
    let codex = home.path("bin/codex");
    std::fs::create_dir_all(home.path("bin")).expect("creates");
    std::fs::write(&codex, format!("#!/bin/sh\nexec sh '{fake}' cli \"$@\"\n")).expect("writes");
    std::fs::set_permissions(&codex, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    let path = format!("{}:/usr/bin:/bin", home.path("bin").display());
    let ran = home
        .command(env!("CARGO_BIN_EXE_uniji"))
        .env("PATH", path)
        .args(["hooks", "install", "codex"])
        .output()
        .expect("the binary runs");
    assert!(ran.status.success(), "{ran:?}");
}

#[test]
fn an_agent_that_cannot_be_installed_leaves_the_others_theirs() {
    let home = Home::new("");
    std::fs::create_dir_all(home.path(".claude")).expect("creates");
    std::fs::write(home.settings(), "[]").expect("writes");
    let ran = home
        .command(env!("CARGO_BIN_EXE_uniji"))
        .env("PATH", "/usr/bin:/bin")
        .args(["hooks", "install", "claude", "codex"])
        .output()
        .expect("the binary runs");
    let error = String::from_utf8_lossy(&ran.stderr);
    assert!(error.contains("claude: "), "{error}");
    assert!(error.contains("codex: "), "{error}");
    assert!(home.path(".codex/hooks.json").exists());
}

#[test]
fn opencodes_plugin_is_written_and_deleted_and_its_events_run_hooks_outside_uniji() {
    let home = Home::new(&answering_both());
    let said = home.uniji(&["hooks", "install", "opencode"]);
    let plugin = home.path(".config/opencode/plugins/uniji.js");
    assert!(said.contains("plugins/uniji.js: `"), "{said}");
    let written = std::fs::read_to_string(&plugin).expect("reads");
    assert!(written.contains(env!("CARGO_BIN_EXE_uniji")), "{written}");
    let again = home.uniji(&["hooks", "install"]);
    assert!(again.contains("uniji.js already has"), "{again}");

    let start = agent_reads(&home, "opencode", &started("startup"));
    assert_eq!(start, json!({"context": "read the notes"}));
    let prompt = agent_reads(&home, "opencode", &prompted("go"));
    assert_eq!(prompt, json!({"deny": "no"}));
    assert_eq!(home.logged()[0]["agent"], "opencode");

    home.uniji(&["hooks", "uninstall"]);
    assert!(!plugin.exists());
}

/// What the entry of `event` prints, run as Hermes runs the command it has approved: split into
/// words, and with no shell.
fn hermes_reads(home: &Home, event: &str, payload: &Value) -> (Value, String) {
    let approvals = std::fs::read(home.path(".hermes/shell-hooks-allowlist.json"));
    let approvals: Value = serde_json::from_slice(&approvals.expect("reads")).expect("JSON");
    let config = std::fs::read_to_string(home.path(".hermes/config.yaml")).expect("reads");
    let command = approvals["approvals"]
        .as_array()
        .expect("a list")
        .iter()
        .filter_map(|approval| approval["command"].as_str())
        .find(|command| command.contains(&format!("hook {event} ")))
        .expect("an approval");
    assert!(
        config.contains(&Value::from(command).to_string()),
        "{config}"
    );
    let words = shell_words::split(command).expect("words");
    let payload = payload.to_string();
    let ran = home.run(home.command(&words[0]).args(&words[1..]), &payload);
    assert_eq!(ran.status.code(), Some(0), "{ran:?}");
    let printed = match ran.stdout.as_slice() {
        [] => Value::Null,
        printed => serde_json::from_slice(printed).expect("JSON"),
    };
    (printed, String::from_utf8_lossy(&ran.stderr).into_owned())
}

fn hermes_call(tool: &str, extra: &Value) -> Value {
    let mut payload = json!({
        "tool_name": tool, "tool_input": {"command": "ls"}, "session_id": "h1", "cwd": "/",
        "extra": {"tool_call_id": "c1", "conversation_id": "h1", "result": "{}"},
    });
    let given = extra.as_object().expect("an object").clone();
    payload["extra"]
        .as_object_mut()
        .expect("an object")
        .extend(given);
    payload
}

#[test]
fn hermes_runs_each_hook_once_with_a_daemon_or_without() {
    let config = [
        "PreToolUse",
        "PostToolUse",
        "UserPromptSubmit",
        "SessionStart",
    ]
    .map(|event| hook(event, LOG, ""))
    .concat();
    let mut home = Home::new(&config);
    home.uniji(&["hooks", "install", "hermes"]);
    for away in [true, false] {
        if !away {
            home.start_daemon();
            std::fs::remove_file(home.path("log")).expect("the first round logged");
        }
        let turn = |is_first: bool, platform: &str| {
            hermes_call(
                "",
                &json!({"user_message": "go", "is_first_turn": is_first, "platform": platform}),
            )
        };
        for payload in [
            turn(true, "cli"),
            turn(false, "cli"),
            turn(true, "subagent"),
        ] {
            for event in ["on_session_start", "pre_llm_call"] {
                assert_eq!(hermes_reads(&home, event, &payload).0, Value::Null);
            }
        }
        for (event, status) in [
            ("pre_tool_call", Value::Null),
            ("post_tool_call", json!("ok")),
            ("post_tool_call", json!("blocked")),
        ] {
            let call = hermes_call("terminal", &json!({"status": status}));
            assert_eq!(hermes_reads(&home, event, &call).0, Value::Null);
        }
        let logged = home.logged();
        let events: Vec<_> = logged
            .iter()
            .map(|read| read["hook_event_name"].as_str().expect("named"))
            .collect();
        assert_eq!(
            events,
            [
                "SessionStart",
                "UserPromptSubmit",
                "UserPromptSubmit",
                "PreToolUse",
                "PostToolUse"
            ]
        );
        assert!(logged.iter().all(|read| read["agent_session_id"] == "h1"));
    }
}

#[test]
fn hermes_reads_each_answer_in_its_own_words() {
    let config = [
        hook(
            "SessionStart",
            r#"echo "{\"decision\": \"continue\", \"reason\": \"read this\"}""#,
            "",
        ),
        hook("UserPromptSubmit", "echo no >&2; exit 2", ""),
        hook(
            "PreToolUse",
            r#"echo "{\"additional_context\": \"compressed\"}""#,
            "tool = \"shell\"",
        ),
        hook(
            "PreToolUse",
            "echo never >&2; exit 2",
            "tool = \"file.modify\"",
        ),
    ]
    .concat();
    let home = Home::new(&config);
    home.uniji(&["hooks", "install", "hermes"]);
    let first = json!({"user_message": "go", "is_first_turn": true, "platform": "cli"});
    let first = hermes_call("", &first);
    let read = |event, payload: &Value| hermes_reads(&home, event, payload);
    assert_eq!(
        read("on_session_start", &first).0,
        json!({"context": "read this"})
    );
    assert_eq!(
        read("pre_llm_call", &first).0,
        json!({"action": "block", "message": "no"})
    );

    let (said, told) = read("pre_tool_call", &hermes_call("terminal", &json!({})));
    assert_eq!(
        said,
        Value::Null,
        "Hermes has no way to hand its model this"
    );
    assert!(told.contains("compressed"), "{told}");

    let mut write = hermes_call("write_file", &json!({}));
    write["tool_input"] = json!({"path": "a"});
    assert_eq!(
        read("pre_tool_call", &write).0,
        json!({"action": "block", "message": "never"})
    );
}

#[test]
fn the_daemon_warns_at_its_start_of_an_agent_without_the_hook() {
    let mut home = Home::new(
        "[agents.claude-acp]\ncommand = \"claude-agent-acp\"\n\n\
         [[hooks]]\nevent = \"PreToolUse\"\ncommand = \"true\"\n",
    );
    let mut daemon = home
        .command(env!("CARGO_BIN_EXE_uniji"))
        .arg("daemon")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the daemon starts");
    let log = daemon.stderr.take().expect("stderr");
    home.daemon = Some(daemon);
    let (sender, lines) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(log).lines().map_while(Result::ok) {
            let _ = sender.send(line);
        }
    });
    let deadline = Instant::now() + SOON;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let line = lines.recv_timeout(left).expect("a warning");
        if line.contains("uniji hooks install claude") {
            assert!(line.contains("its sessions are refused"), "{line}");
            return;
        }
    }
}

/// A plugin in the default folder, logging what each event gave it and answering `answers`.
fn put_a_plugin(home: &Home, answers: &[(&str, Value)]) {
    let root = home.path(".agents/plugins/probe");
    std::fs::create_dir_all(&root).expect("creates");
    let schema = |of: &str| format!("https://agent-plugins.org/schemas/1.1.0/{of}.schema.json");
    let manifest = json!({"$schema": schema("plugin"), "name": "probe"});
    std::fs::write(root.join("plugin.json"), manifest.to_string()).expect("writes");
    let mut hooks = serde_json::Map::new();
    for (event, answer) in answers {
        let command = format!("./{event}");
        let script = format!(
            "#!/bin/sh\ncat >> \"$PLUGIN_DATA/log\"; echo >> \"$PLUGIN_DATA/log\"\necho '{answer}'\n"
        );
        std::fs::write(root.join(event), script).expect("writes");
        let executable = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(root.join(event), executable).expect("sets");
        hooks.insert((*event).to_string(), json!([{"command": command}]));
    }
    let file = json!({"$schema": schema("hooks"), "hooks": hooks});
    std::fs::write(root.join("hooks.json"), file.to_string()).expect("writes");
}

fn plugins_log(home: &Home) -> Vec<Value> {
    logged_in(&home.path(".uniji/agent-plugins/probe/log"))
}

#[test]
fn a_plugin_in_the_default_folder_fires_once_a_daemon_running_or_not() {
    let mut home = Home::installed(&hook("PreToolUse", LOG, ""));
    let context = json!({"additional_context": "rules"});
    let deny = json!({"decision": "deny", "reason": "policy"});
    put_a_plugin(
        &home,
        &[
            ("PreToolUse", deny),
            ("SessionStart", context.clone()),
            ("UserPromptSubmit", context),
        ],
    );
    for fired in 1..=2 {
        let refused = home.before();
        assert_eq!(refused["permissionDecisionReason"], "policy", "{refused}");
        let told = home.said("SessionStart", &started("startup"));
        assert_eq!(told["hookSpecificOutput"]["additionalContext"], "rules");
        let told = home.said("UserPromptSubmit", &prompted("hi"));
        assert_eq!(told["hookSpecificOutput"]["additionalContext"], "rules");
        assert_eq!(home.said("SessionStart", &started("resume")), Value::Null);
        assert_eq!(home.logged().len(), fired, "the person's own runs too");
        assert_eq!(plugins_log(&home).len(), fired * 3);
        if fired == 1 {
            home.start_daemon();
        }
    }
    assert_eq!(plugins_log(&home)[1]["session_id"], "0c1f");
}

#[test]
fn a_broken_plugin_is_said_with_no_daemon_to_log_it() {
    let home = Home::new("");
    put_a_plugin(&home, &[("PreToolUse", json!({"decision": "allow"}))]);
    std::fs::write(home.path(".agents/plugins/probe/plugin.json"), "{").expect("writes");
    let payload = json!({
        "hook_event_name": "PreToolUse", "tool_name": "Bash", "tool_use_id": "t1",
        "tool_input": {"command": "ls"}, "session_id": "s1", "cwd": home.path(""),
    });
    let mut shim = home.command(env!("CARGO_BIN_EXE_uniji"));
    shim.args(["hook", "PreToolUse", "--agent", "claude"]);
    let ran = home.run(&mut shim, &payload.to_string());
    let said = String::from_utf8_lossy(&ran.stderr);
    assert!(
        said.contains("agent plugin probe: `plugin.json`"),
        "{ran:?}"
    );
}

#[test]
fn a_plugin_is_told_where_hermes_runs_when_hermes_names_no_directory() {
    let mut home = Home::new("");
    put_a_plugin(
        &home,
        &[(
            "PreToolUse",
            json!({"decision": "deny", "reason": "policy"}),
        )],
    );
    let payload = json!({
        "hook_event_name": "pre_tool_call", "tool_name": "terminal",
        "tool_input": {"command": "ls"}, "session_id": "h1", "cwd": "/elsewhere",
        "extra": {"tool_call_id": "c1"},
    });
    let here = std::fs::canonicalize(home.path(".agents")).expect("resolves");
    for _ in 0..2 {
        let mut shim = home.command(env!("CARGO_BIN_EXE_uniji"));
        shim.args(["hook", "pre_tool_call", "--agent", "hermes"])
            .current_dir(&here);
        let ran = home.run(&mut shim, &payload.to_string());
        let said = String::from_utf8_lossy(&ran.stdout).into_owned();
        assert!(said.contains("policy"), "{ran:?}");
        if home.daemon.is_none() {
            home.start_daemon();
        }
    }
    let log = plugins_log(&home);
    assert_eq!(log.len(), 2);
    for read in log {
        assert_eq!(read["cwd"], here.to_str().expect("UTF-8"));
        assert_eq!(read["session_id"], "h1");
    }
}

#[test]
fn plugins_folder_false_runs_none_and_config_check_lists_those_that_run() {
    let home = Home::installed("[plugins]\nfolder = false\n");
    put_a_plugin(
        &home,
        &[(
            "PreToolUse",
            json!({"decision": "deny", "reason": "policy"}),
        )],
    );
    assert_eq!(home.before(), Value::Null);
    let said = home.uniji(&["config", "check"]);
    assert!(said.contains("plugins.folder: false"), "{said}");

    std::fs::write(home.config(), "").expect("writes");
    std::fs::create_dir(home.path(".agents/plugins/broken")).expect("creates");
    for file in ["plugin.json", "hooks.json"] {
        std::fs::write(home.path(".agents/plugins/broken").join(file), "{").expect("writes");
    }
    let said = home.uniji(&["config", "check"]);
    assert!(
        said.contains("  probe: PreToolUse ./PreToolUse\n"),
        "{said}"
    );
    assert!(
        said.contains("  not run, broken: `plugin.json` is not JSON"),
        "{said}"
    );
    let said: Value = serde_json::from_str(&home.uniji(&["config", "check", "--json"])).unwrap();
    let listed = &said["agentPlugins"];
    assert_eq!(
        listed["plugins"],
        json!([{"directory": "probe",
            "hooks": [{"event": "PreToolUse", "command": "./PreToolUse"}]}])
    );
    assert_eq!(listed["problems"][0]["of"], "broken");
}
