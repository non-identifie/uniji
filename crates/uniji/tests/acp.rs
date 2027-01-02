//! `uniji acp`: a scripted ACP v1 editor on the bridge's stdio, against a daemon in this
//! process, which some tests make a hub relaying a second one.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader, Lines};
use tokio::net::{UnixListener, UnixStream};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use tokio::task::JoinSet;
use uniji_client::backends::{Connectors, Declared};
use uniji_client::hub::Relays;
use uniji_client::{ChannelLink, Link};
use uniji_config::{BackendKind, Credential};
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc::{self, handle_request};
use uniji_daemon::session_file::{Transcript, append_entry, record_entry, update_entry};
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{
    CHUNKS, CancelLog, ElicitationLog, ElicitationShape, ForkLog, Gate, PermissionLog,
    StubProposal, asking_stub_runner, cancellable_stub_runner, config_options_stub_runner,
    cut_reader_packages, eliciting_stub_runner, forking_stub_runner, harness_at,
    harness_with_specs,
};
use uniji_daemon::transport::{ByteLines, ByteSink};
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::event::{Event, ExtensionEvent};
use uniji_protocol::initialize::AdvertisedAgent;
use uniji_protocol::notification::SESSION_UPDATE;
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse};

#[path = "acp/ending.rs"]
mod ending;
#[path = "acp/lost.rs"]
mod lost;
#[path = "acp/reload.rs"]
mod reload;
#[path = "acp/subagents.rs"]
mod subagents;
#[path = "acp/terminals.rs"]
mod terminals;

const WITHIN: Duration = Duration::from_secs(20);

/// A daemon whose stub, naming its sessions after `prefix`, holds every turn until `gate`
/// opens.
fn stub_daemon(prefix: &'static str, gate: &Gate) -> Arc<SharedState> {
    default_daemon(cancellable_stub_runner(
        prefix,
        Some(gate.clone()),
        CancelLog::new(),
    ))
}

/// A daemon whose only agent is `runner`.
fn default_daemon(runner: AdapterRunner) -> Arc<SharedState> {
    let specs = vec![AdvertisedAgent::new("default", "stub-command")];
    harness_with_specs(vec![("default".to_string(), runner)], specs).0
}

/// `state` served on `data`'s socket.
async fn start_daemon(data: &Path, state: Arc<SharedState>) -> Arc<SharedState> {
    let instance = uniji_config::Instance::at(data);
    std::fs::create_dir_all(instance.data_dir()).expect("a data dir");
    let socket = instance.socket();
    let served = Arc::clone(&state);
    let path = socket.clone();
    tokio::spawn(async move {
        ipc::serve(path, served).await.expect("the daemon serves");
    });
    for _ in 0..100 {
        if UnixStream::connect(&socket).await.is_ok() {
            return state;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the daemon did not bind {}", socket.display());
}

fn bridge(home: &Path, data: &Path) -> Child {
    bridge_with(home, data, &[])
}

fn bridge_with(home: &Path, data: &Path, args: &[&str]) -> Child {
    Command::new(env!("CARGO_BIN_EXE_uniji"))
        .arg("--data-dir")
        .arg(data)
        .arg("acp")
        .args(args)
        .env("HOME", home)
        .env_remove("UNIJI_INSTANCE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("runs uniji acp")
}

/// A scripted ACP v1 editor. Ids are strings, as Zed sends them, since the bridge must
/// treat them as opaque.
struct Editor {
    stdin: ChildStdin,
    stdout: Lines<BufReader<ChildStdout>>,
    next: u64,
}

impl Editor {
    fn on(child: &mut Child) -> Self {
        Self {
            stdin: child.stdin.take().expect("piped"),
            stdout: BufReader::new(child.stdout.take().expect("piped")).lines(),
            next: 0,
        }
    }

    async fn write(&mut self, message: &Value) {
        self.stdin
            .write_all(format!("{message}\n").as_bytes())
            .await
            .expect("writes");
    }

    async fn send(&mut self, method: &str, params: Value) -> String {
        self.next += 1;
        let id = format!("req-{}", self.next);
        self.write(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
        id
    }

    async fn notify(&mut self, method: &str, params: Value) {
        self.write(&json!({"jsonrpc": "2.0", "method": method, "params": params}))
            .await;
    }

    async fn next(&mut self) -> Value {
        let line = tokio::time::timeout(WITHIN, self.stdout.next_line())
            .await
            .expect("a message in time")
            .expect("reads")
            .expect("the bridge is still open");
        serde_json::from_str(&line).expect("stdout carries protocol messages only")
    }

    /// An editor on `child`, initialized showing `capabilities`.
    async fn showing(child: &mut Child, capabilities: Value) -> Self {
        let mut editor = Self::on(child);
        editor.initialize_showing(capabilities).await;
        editor
    }

    /// Every message up to `id`'s answer: the updates before it, and the answer.
    async fn until(&mut self, id: &str) -> (Vec<Value>, Value) {
        let (params, answer) = self.params_until(id).await;
        (params.into_iter().map(update_of).collect(), answer)
    }

    /// [`Self::until`], keeping each update's whole params.
    async fn params_until(&mut self, id: &str) -> (Vec<Value>, Value) {
        let mut params = Vec::new();
        loop {
            let message = self.next().await;
            if message["id"] == id {
                return (params, message);
            }
            assert_eq!(message["method"], "session/update", "{message}");
            assert_v1(&message["params"]);
            params.push(message["params"].clone());
        }
    }

    async fn call(&mut self, method: &str, params: Value) -> (Vec<Value>, Value) {
        let id = self.send(method, params).await;
        let (updates, answer) = self.until(&id).await;
        assert!(answer.get("error").is_none(), "{answer}");
        (updates, answer["result"].clone())
    }

    async fn initialize(&mut self) {
        self.initialize_showing(json!({})).await;
    }

    async fn initialize_showing(&mut self, capabilities: Value) {
        let (_, initialized) = self
            .call(
                "initialize",
                json!({"protocolVersion": 1, "clientCapabilities": capabilities}),
            )
            .await;
        assert_eq!(initialized["protocolVersion"], 1, "{initialized}");
    }

    /// The next message other than a `session/update`.
    async fn next_besides_updates(&mut self) -> Value {
        loop {
            let message = self.next().await;
            if message["method"] != "session/update" {
                return message;
            }
        }
    }

    async fn asked(&mut self, method: &str) -> Value {
        let asked = self.next_besides_updates().await;
        assert_eq!(asked["method"], method, "{asked}");
        assert!(asked.get("id").is_some(), "{asked}");
        asked
    }

    async fn answer(&mut self, request: &Value, result: Value) {
        self.write(&json!({"jsonrpc": "2.0", "id": request["id"], "result": result}))
            .await;
    }

    /// Reads the withdrawal of `request`, and answers it with `-32800`, as the measured editors do.
    async fn withdrawn(&mut self, request: &Value) {
        let withdrawal = self.next_besides_updates().await;
        assert_eq!(withdrawal["method"], "$/cancel_request", "{withdrawal}");
        assert_eq!(
            withdrawal["params"]["requestId"], request["id"],
            "{withdrawal}"
        );
        self.write(&json!({"jsonrpc": "2.0", "id": request["id"],
            "error": {"code": -32800, "message": "Request cancelled"}}))
            .await;
    }
}

/// Every update reads as ACP v1's: nothing v2-only reaches a v1 editor.
fn assert_v1(params: &Value) {
    serde_json::from_value::<agent_client_protocol::v1::schema::SessionNotification>(
        params.clone(),
    )
    .unwrap_or_else(|error| panic!("not a v1 session/update ({error}): {params}"));
}

fn said(updates: &[Value], kind: &str) -> String {
    updates
        .iter()
        .filter(|update| update["sessionUpdate"] == kind)
        .filter_map(|update| update["content"]["text"].as_str())
        .collect()
}

fn of_kind<'a>(updates: &'a [Value], kind: &str) -> Vec<&'a Value> {
    updates
        .iter()
        .filter(|update| update["sessionUpdate"] == kind)
        .collect()
}

fn update_of(mut params: Value) -> Value {
    params["update"].take()
}

/// The params of every `session/update` up to the first `last` accepts.
async fn updates_until(editor: &mut Editor, last: impl Fn(&str, &Value) -> bool) -> Vec<Value> {
    let mut seen = Vec::new();
    loop {
        let message = editor.next().await;
        assert_eq!(message["method"], "session/update", "{message}");
        let params = message["params"].clone();
        assert_v1(&params);
        let done = last(
            params["sessionId"].as_str().expect("a session id"),
            &params["update"],
        );
        seen.push(params);
        if done {
            return seen;
        }
    }
}

/// Every update up to the first `last` accepts.
async fn shown_until(editor: &mut Editor, last: impl Fn(&Value) -> bool) -> Vec<Value> {
    let params = updates_until(editor, |_, update| last(update)).await;
    params.into_iter().map(update_of).collect()
}

fn speaks(update: &Value, text: &str) -> bool {
    update["sessionUpdate"] == "agent_message_chunk" && update["content"]["text"] == text
}

async fn transcript_of(state: &SharedState, session: &str) -> Arc<Transcript> {
    Arc::clone(
        &state
            .sessions
            .lock()
            .await
            .get(session)
            .expect("held")
            .transcript,
    )
}

async fn record(state: &SharedState, session: &str, body: Value) -> u64 {
    let transcript = transcript_of(state, session).await;
    let body: EntryBody = serde_json::from_value(body).expect("an entry body");
    record_entry(state, session, &transcript, |_| body).await
}

async fn replace(state: &SharedState, session: &str, id: u64, body: Value) {
    let transcript = transcript_of(state, session).await;
    let body: EntryBody = serde_json::from_value(body).expect("an entry body");
    update_entry(state, session, &transcript, id, body).await;
}

/// Until the daemon's turn on `session` is as `reached` accepts.
async fn until_turn(state: &SharedState, session: &str, reached: impl Fn(&TurnControl) -> bool) {
    for _ in 0..500 {
        let found = state
            .sessions
            .lock()
            .await
            .get(session)
            .and_then(|entry| entry.turn.as_ref())
            .is_some_and(&reached);
        if found {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the turn never got there");
}

/// Until the agent holds the turn, so a cancel reaches it.
async fn until_handed(state: &SharedState, session: &str) {
    until_turn(state, session, TurnControl::is_handed).await;
}

/// Until the daemon serves `session` with `text` in its transcript.
async fn until_kept(state: &Arc<SharedState>, session: &str, text: &str) {
    for _ in 0..500 {
        let opened = handle_request(
            ClientRequest::OpenSession(
                serde_json::from_value(json!({"sessionId": session})).expect("a request"),
            ),
            state,
        )
        .await;
        if opened.is_ok_and(|opened| opened["transcript"].to_string().contains(text)) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{session} never kept {text}");
}

fn plan(step: &str) -> Value {
    json!({"sessionUpdate": "plan_update", "plan": {"type": "items", "planId": "plan_1", "entries": [
        {"content": step, "priority": "high", "status": "in_progress"}
    ]}})
}

fn message(text: &str) -> Value {
    json!({"sessionUpdate": "agent_message", "messageId": "msg_fixture",
        "content": [{"type": "text", "text": text}]})
}

struct Fixture {
    home: tempfile::TempDir,
    data: PathBuf,
    cwd: PathBuf,
    gate: Gate,
    state: Arc<SharedState>,
}

impl Fixture {
    async fn new() -> Self {
        let gate = Gate::closed();
        let state = stub_daemon("stub", &gate);
        Self::serving(state, gate).await
    }

    /// A daemon whose only agent is `runner`.
    async fn running(runner: AdapterRunner) -> Self {
        Self::serving(default_daemon(runner), Gate::closed()).await
    }

    async fn serving(state: Arc<SharedState>, gate: Gate) -> Self {
        let home = tempfile::tempdir().expect("tempdir");
        let data = home.path().join("data");
        let cwd = std::fs::canonicalize(home.path()).expect("canonical");
        let state = start_daemon(&data, state).await;
        Self {
            home,
            data,
            cwd,
            gate,
            state,
        }
    }

    fn bridge(&self) -> Child {
        bridge(self.home.path(), &self.data)
    }

    fn bridge_on(&self, agent: &str) -> Child {
        bridge_with(self.home.path(), &self.data, &["--agent", agent])
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_editor_at_v1_is_served_and_one_at_v2_refused() {
    let fixture = Fixture::new().await;

    let mut refused = fixture.bridge();
    let mut editor = Editor::on(&mut refused);
    let id = editor
        .send(
            "initialize",
            json!({"protocolVersion": 2, "info": {"name": "editor", "version": "0"}, "capabilities": {}}),
        )
        .await;
    let answer = editor.next().await;
    assert_eq!(answer["id"], id);
    assert_eq!(answer["error"]["code"], -32022, "{answer}");
    assert_eq!(answer["error"]["data"]["supported"], json!([1]), "{answer}");

    let mut served = fixture.bridge();
    let mut editor = Editor::on(&mut served);
    editor.initialize().await;
}

fn editors_server() -> Value {
    json!([{"name": "jetbrains_air_ide", "command": "/bin/false", "args": [], "env": []}])
}

/// A held turn the editor cancels, then a turn that runs: its chunks and its tool call,
/// and not the editor's own prompt echoed back.
async fn cancel_then_prompt(fixture: &Fixture, editor: &mut Editor, session: &str) {
    let held = editor
        .send(
            "session/prompt",
            json!({"sessionId": session, "prompt": [{"type": "text", "text": "wait"}]}),
        )
        .await;
    until_handed(&fixture.state, session).await;
    editor
        .notify("session/cancel", json!({"sessionId": session}))
        .await;
    let (_, cancelled) = editor.until(&held).await;
    assert_eq!(
        cancelled["result"]["stopReason"], "cancelled",
        "{cancelled}"
    );

    fixture.gate.open();
    let (turn, answered) = editor
        .call(
            "session/prompt",
            json!({"sessionId": session, "prompt": [{"type": "text", "text": "hello"}]}),
        )
        .await;
    assert_eq!(answered["stopReason"], "end_turn", "{answered}");
    assert_eq!(said(&turn, "agent_message_chunk"), CHUNKS.concat());
    assert!(
        of_kind(&turn, "user_message_chunk").is_empty(),
        "the editor's own prompt is not echoed: {turn:?}"
    );
    let call = of_kind(&turn, "tool_call");
    assert_eq!(call.len(), 1, "{turn:?}");
    assert!(
        of_kind(&turn, "tool_call_update")
            .iter()
            .any(|update| update["status"] == "completed"
                && update["toolCallId"] == call[0]["toolCallId"]),
        "{turn:?}"
    );
}

/// A plan, a message and its replacement, then a second plan, live: the replacement has
/// no v1 slot, so the second plan follows the message directly.
async fn replace_live(fixture: &Fixture, editor: &mut Editor, session: &str) {
    record(&fixture.state, session, plan("Parse the header")).await;
    let replaced = record(&fixture.state, session, message("first draft")).await;
    replace(&fixture.state, session, replaced, message("final answer")).await;
    record(&fixture.state, session, plan("Widen the body")).await;
    let mut live = Vec::new();
    while live.len() < 3 {
        let update = editor.next().await;
        assert_v1(&update["params"]);
        live.push(update["params"]["update"].clone());
    }
    assert_eq!(live[0]["sessionUpdate"], "plan", "{live:?}");
    assert_eq!(live[0]["entries"][0]["content"], "Parse the header");
    assert_eq!(said(&live[1..2], "agent_message_chunk"), "first draft");
    assert_eq!(
        live[2]["entries"][0]["content"], "Widen the body",
        "the replacement has no v1 slot and is dropped: {live:?}"
    );
}

/// A second editor lists the session and loads it, replayed whole as v1.
async fn list_and_load(fixture: &Fixture, session: &str) {
    let mut reloaded = fixture.bridge();
    let mut second = Editor::on(&mut reloaded);
    second.initialize().await;
    let (_, listed) = second.call("session/list", json!({})).await;
    assert!(
        listed["sessions"]
            .as_array()
            .expect("sessions")
            .iter()
            .any(|row| row["sessionId"] == session),
        "{listed}"
    );
    let (replay, _) = second
        .call(
            "session/load",
            json!({"sessionId": session, "cwd": fixture.cwd, "mcpServers": editors_server()}),
        )
        .await;
    assert_eq!(said(&replay, "user_message_chunk"), "waithello");
    let answer = said(&replay, "agent_message_chunk");
    assert!(answer.ends_with("final answer"), "{replay:?}");
    assert!(!answer.contains("first draft"), "{replay:?}");
    assert!(
        of_kind(&replay, "tool_call")
            .iter()
            .any(|call| call["status"] == "completed"),
        "{replay:?}"
    );
    assert_eq!(of_kind(&replay, "plan").len(), 2, "{replay:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_editor_prompts_cancels_and_reloads_one_session() {
    let fixture = Fixture::new().await;
    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    let session = new_session(&fixture, &mut editor).await;

    cancel_then_prompt(&fixture, &mut editor, &session).await;
    replace_live(&fixture, &mut editor, &session).await;
    list_and_load(&fixture, &session).await;

    drop(editor);
    let status = tokio::time::timeout(WITHIN, child.wait())
        .await
        .expect("uniji acp exits")
        .expect("waits");
    assert!(status.success(), "{status}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_that_closes_before_answering_ends_the_bridge() {
    let home = tempfile::tempdir().expect("tempdir");
    let instance = uniji_config::Instance::at(home.path().join("data"));
    std::fs::create_dir_all(instance.data_dir()).expect("a data dir");
    let listener = UnixListener::bind(instance.socket()).expect("binds");

    let mut child = bridge(home.path(), instance.data_dir());
    let _held_open = child.stdin.take();
    let (stream, _) = tokio::time::timeout(WITHIN, listener.accept())
        .await
        .expect("the bridge dials in time")
        .expect("accepts");
    drop(stream);

    let status = tokio::time::timeout(WITHIN, child.wait())
        .await
        .expect("uniji acp exits")
        .expect("waits");
    assert!(
        !status.success(),
        "a daemon gone before the handshake is a failure: {status}"
    );
}

#[tokio::test]
async fn with_no_daemon_it_says_so_on_stderr_and_starts_none() {
    let home = tempfile::tempdir().expect("tempdir");
    let instance = uniji_config::Instance::at(home.path().join("data"));

    let mut child = bridge(home.path(), instance.data_dir());
    let status = tokio::time::timeout(WITHIN, child.wait())
        .await
        .expect("uniji acp exits")
        .expect("waits");
    assert!(!status.success(), "{status}");
    let mut stdout = String::new();
    child
        .stdout
        .take()
        .expect("piped")
        .read_to_string(&mut stdout)
        .await
        .expect("reads");
    assert_eq!(stdout, "");
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .expect("piped")
        .read_to_string(&mut stderr)
        .await
        .expect("reads");
    assert!(stderr.contains("`uniji acp` starts none"), "{stderr}");
    assert!(!instance.socket().exists(), "no daemon was started");
}

const RELAYED: BackendKind = BackendKind::named("relayed");

/// A second daemon, whose turns run at once, relayed by the fixture's daemon as the server
/// `RELAYED_ID` through a link the test can cut, after which the hub cannot reach it again.
struct Relayed {
    state: Arc<SharedState>,
    /// Where the relayed daemon writes its records, so its entries carry a `seq`.
    _records: tempfile::TempDir,
    cut: Arc<AtomicBool>,
    links: Arc<std::sync::Mutex<JoinSet<()>>>,
}

const RELAYED_ID: &str = "remote";

/// What the relayed daemon makes of a resume replaying history.
#[derive(Clone)]
enum Replay {
    Served,
    /// Refused with `-32602`, as a server that replays no history does, and `raised`
    /// recorded on a session just before its transcript is read.
    Refused {
        raised: Value,
    },
}

impl Relayed {
    fn behind(hub: &SharedState) -> Self {
        Self::replaying(hub, Replay::Served)
    }

    fn replaying(hub: &SharedState, replay: Replay) -> Self {
        let gate = Gate::closed();
        gate.open();
        Self::gated(hub, replay, gate)
    }

    /// One whose turns wait on `gate`.
    fn gated(hub: &SharedState, replay: Replay, gate: Gate) -> Self {
        let records = tempfile::tempdir().expect("tempdir");
        let runner = cancellable_stub_runner("remote", Some(gate), CancelLog::new());
        let relayed = Self {
            state: harness_at(
                records.path().to_path_buf(),
                vec![("default".into(), runner)],
            )
            .0,
            _records: records,
            cut: Arc::default(),
            links: Arc::default(),
        };
        let (state, cut, links) = (
            Arc::clone(&relayed.state),
            Arc::clone(&relayed.cut),
            Arc::clone(&relayed.links),
        );
        let connectors = Connectors::new().with(RELAYED, move |_: Declared| {
            let linked: anyhow::Result<Box<dyn Link>> = if cut.load(Ordering::SeqCst) {
                Err(anyhow::anyhow!("the relayed daemon is cut off"))
            } else {
                Ok(Box::new(linked(Arc::clone(&state), &links, replay.clone())))
            };
            async move { linked }
        });
        let declared = Declared {
            id: RELAYED_ID.into(),
            backend: serde_json::from_value(json!({"kind": "relayed", "address": RELAYED_ID}))
                .expect("a server table"),
            credential: Credential::default(),
        };
        assert!(
            hub.relays
                .relay(Relays::new(Arc::new(connectors), vec![declared]))
        );
        relayed
    }

    async fn session(&self, cwd: &Path) -> String {
        let request = NewSessionRequest {
            cwd: Some(cwd.to_path_buf()),
            ..NewSessionRequest::default()
        };
        let created = ipc::handle_request(ClientRequest::NewSession(request), &self.state)
            .await
            .expect("the relayed stub starts");
        serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string()
    }

    async fn archive(&self, session: &str) {
        let request = serde_json::from_value(json!({"sessionId": session})).expect("a request");
        ipc::handle_request(ClientRequest::Archive(request), &self.state)
            .await
            .expect("archives");
    }

    /// Ends every link to the relayed daemon, and refuses every later dial.
    fn cut(&self) {
        self.cut.store(true, Ordering::SeqCst);
        self.links.lock().expect("unpoisoned").abort_all();
    }
}

/// A link to `server`'s own connection, the server's end and both pumps held in `links`.
fn linked(
    server: Arc<SharedState>,
    links: &std::sync::Mutex<JoinSet<()>>,
    replay: Replay,
) -> ChannelLink {
    let (hub_side, server_side) = ChannelLink::pair();
    let (ours, theirs) = tokio::io::duplex(1 << 20);
    let (read, write) = tokio::io::split(theirs);
    let (from_server, mut to_server) = tokio::io::split(ours);
    let (mut sink, mut source) = Box::new(server_side).split();
    let mut links = links.lock().expect("unpoisoned");
    let recording = Arc::clone(&server);
    links.spawn(async move {
        let _ = ipc::serve_connection(ByteLines::new(read), ByteSink(write), server).await;
    });
    links.spawn(async move {
        while let uniji_client::Incoming::Line(line) = source.next_incoming().await {
            let line = match &replay {
                Replay::Served => line,
                Replay::Refused { raised } => {
                    raise_on_open(&recording, &line, raised).await;
                    unknown_cursor(line)
                }
            };
            if to_server
                .write_all(format!("{line}\n").as_bytes())
                .await
                .is_err()
            {
                return;
            }
        }
    });
    links.spawn(async move {
        let mut answers = BufReader::new(from_server).lines();
        while let Ok(Some(line)) = answers.next_line().await {
            if sink.send_line(&line).await.is_err() {
                return;
            }
        }
    });
    hub_side
}

/// `line`, with any `replayFrom` swapped for a cursor no server knows, which it refuses with
/// `-32602`.
fn unknown_cursor(line: String) -> String {
    let mut message: Value = serde_json::from_str(&line).expect("the hub sends JSON");
    if message["params"].get("replayFrom").is_none() {
        return line;
    }
    message["params"]["replayFrom"] = json!({"type": "nowhere"});
    message.to_string()
}

/// Records `raised` on the session `line` opens, when it is an `_sh.uniji/session/open`.
async fn raise_on_open(server: &SharedState, line: &str, raised: &Value) {
    let message: Value = serde_json::from_str(line).expect("the hub sends JSON");
    if message["method"] == "_sh.uniji/session/open"
        && let Some(session) = message["params"]["sessionId"].as_str()
    {
        record(server, session, raised.clone()).await;
    }
}

fn listed_ids(listed: &Value) -> Vec<&str> {
    listed["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .map(|row| row["sessionId"].as_str().expect("an id"))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_session_is_listed_loaded_and_prompted_as_a_local_one() {
    let fixture = Fixture::new().await;
    let relayed = Relayed::behind(&fixture.state);
    let remote = relayed.session(&fixture.cwd).await;

    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    let (_, created) = editor
        .call("session/new", json!({"cwd": fixture.cwd, "mcpServers": []}))
        .await;
    let (_, listed) = editor.call("session/list", json!({})).await;
    let ids = listed_ids(&listed);
    assert!(
        ids.contains(&created["sessionId"].as_str().expect("an id")),
        "{listed}"
    );
    assert!(ids.contains(&remote.as_str()), "{listed}");

    let archived = relayed.session(&fixture.cwd).await;
    relayed.archive(&archived).await;
    let mut fresh = fixture.bridge();
    let mut second = Editor::on(&mut fresh);
    second.initialize().await;
    for session in [&archived, &remote] {
        second
            .call(
                "session/load",
                json!({"sessionId": session, "cwd": fixture.cwd, "mcpServers": []}),
            )
            .await;
    }
    let (turn, answered) = second
        .call(
            "session/prompt",
            json!({"sessionId": remote, "prompt": [{"type": "text", "text": "hello"}]}),
        )
        .await;
    assert_eq!(answered["stopReason"], "end_turn", "{answered}");
    assert_eq!(said(&turn, "agent_message_chunk"), CHUNKS.concat());
    assert!(of_kind(&turn, "user_message_chunk").is_empty(), "{turn:?}");
}

/// `docs/protocol/session-setup.md` § Resuming a session
#[tokio::test(flavor = "multi_thread")]
async fn an_editor_opening_an_archived_session_unarchives_it_first() {
    let fixture = Fixture::new().await;
    let relayed = Relayed::behind(&fixture.state);
    for method in ["session/load", "session/resume"] {
        let archived = relayed.session(&fixture.cwd).await;
        relayed.archive(&archived).await;
        let mut child = fixture.bridge();
        let mut editor = Editor::on(&mut child);
        editor.initialize().await;

        editor
            .call(
                method,
                json!({"sessionId": archived, "cwd": fixture.cwd, "mcpServers": []}),
            )
            .await;

        let (_, listed) = editor.call("session/list", json!({})).await;
        assert!(
            listed_ids(&listed).contains(&archived.as_str()),
            "{method}: {listed}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_server_not_live_keeps_its_rows_and_refuses_a_prompt() {
    let fixture = Fixture::new().await;
    let relayed = Relayed::behind(&fixture.state);
    let remote = relayed.session(&fixture.cwd).await;

    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    let (_, listed) = editor.call("session/list", json!({})).await;
    assert!(listed_ids(&listed).contains(&remote.as_str()), "{listed}");
    editor
        .call(
            "session/load",
            json!({"sessionId": remote, "cwd": fixture.cwd, "mcpServers": []}),
        )
        .await;

    relayed.cut();
    let mut refused = false;
    for _ in 0..100 {
        let id = editor
            .send(
                "session/prompt",
                json!({"sessionId": remote, "prompt": [{"type": "text", "text": "hello"}]}),
            )
            .await;
        let (_, answer) = editor.until(&id).await;
        if answer.get("error").is_some() {
            assert_eq!(answer["error"]["code"], -32603, "{answer}");
            refused = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(refused, "a prompt to the cut server never failed");

    let (_, listed) = editor.call("session/list", json!({})).await;
    assert!(
        listed_ids(&listed).contains(&remote.as_str()),
        "the cut server's rows stay listed: {listed}"
    );
}

async fn new_session(fixture: &Fixture, editor: &mut Editor) -> String {
    let (_, created) = editor
        .call(
            "session/new",
            json!({"cwd": fixture.cwd, "mcpServers": editors_server()}),
        )
        .await;
    created["sessionId"]
        .as_str()
        .expect("a session id")
        .to_owned()
}

async fn prompt(editor: &mut Editor, session: &str) -> String {
    editor
        .send(
            "session/prompt",
            json!({"sessionId": session, "prompt": [{"type": "text", "text": "go"}]}),
        )
        .await
}

async fn ended(editor: &mut Editor, prompt: &str) {
    let (_, answer) = editor.until(prompt).await;
    assert_eq!(answer["result"]["stopReason"], "end_turn", "{answer}");
}

/// A permission reaches an editor live and one loading the session it is pending on, after
/// the load's answer. Whichever answers first resolves it, and every other editor's request is
/// withdrawn; the `-32800` each answers its withdrawal with goes no further.
#[tokio::test(flavor = "multi_thread")]
async fn a_permission_is_asked_of_every_editor_and_answered_by_one() {
    let asked = PermissionLog::new();
    let fixture = Fixture::running(asking_stub_runner(
        "stub",
        asked.clone(),
        StubProposal::default(),
    ))
    .await;
    let mut first_child = fixture.bridge();
    let mut first = Editor::on(&mut first_child);
    first.initialize().await;
    let session = new_session(&fixture, &mut first).await;

    let turn = prompt(&mut first, &session).await;
    let live = first.asked("session/request_permission").await;
    assert_eq!(live["params"]["sessionId"], session.as_str());
    assert_eq!(
        live["params"]["toolCall"]["title"], "Write src/main.rs",
        "{live}"
    );
    assert_eq!(live["params"]["options"].as_array().map(Vec::len), Some(3));

    let mut second_child = fixture.bridge();
    let mut second = Editor::on(&mut second_child);
    second.initialize().await;
    let load = second
        .send(
            "session/load",
            json!({"sessionId": session, "cwd": fixture.cwd, "mcpServers": editors_server()}),
        )
        .await;
    second.until(&load).await;
    let pending = second.asked("session/request_permission").await;
    assert_eq!(
        pending["params"]["_meta"]["sh.uniji/permission"],
        live["params"]["_meta"]["sh.uniji/permission"]
    );

    second
        .answer(
            &pending,
            json!({"outcome": {"outcome": "selected", "optionId": "allow"}}),
        )
        .await;
    first.withdrawn(&live).await;
    ended(&mut first, &turn).await;
    assert_eq!(asked.selected(), ["allow"]);

    let turn = prompt(&mut first, &session).await;
    let live = first.asked("session/request_permission").await;
    let held = second.asked("session/request_permission").await;
    let permission = live["params"]["_meta"]["sh.uniji/permission"]["permissionId"]
        .as_str()
        .expect("a permission id")
        .to_owned();
    let answered = handle_request(
        ClientRequest::RespondPermission(RespondPermissionRequest {
            permission_id: permission,
            outcome: v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new(
                "reject",
            )),
        }),
        &fixture.state,
    )
    .await;
    assert!(answered.is_ok(), "{answered:?}");
    first.withdrawn(&live).await;
    second.withdrawn(&held).await;
    ended(&mut first, &turn).await;
    assert_eq!(asked.selected(), ["allow", "reject"]);
}

/// A form reaches an editor declaring `elicitation.form`, live and on a load while it is
/// pending; the loading editor's answer reaches the agent and withdraws the other's request.
#[tokio::test(flavor = "multi_thread")]
async fn a_form_is_asked_of_every_editor_that_shows_forms() {
    let asked = ElicitationLog::new();
    let fixture = Fixture::running(eliciting_stub_runner(
        "stub",
        asked.clone(),
        ElicitationShape::Claude,
        Duration::ZERO,
    ))
    .await;
    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor
        .initialize_showing(json!({"elicitation": {"form": {}}}))
        .await;
    let session = new_session(&fixture, &mut editor).await;

    let turn = prompt(&mut editor, &session).await;
    let form = editor.asked("elicitation/create").await;
    assert_eq!(form["params"]["mode"], "form", "{form}");
    assert_eq!(form["params"]["sessionId"], session.as_str());

    let mut loading_child = fixture.bridge();
    let mut loading = Editor::on(&mut loading_child);
    loading
        .initialize_showing(json!({"elicitation": {"form": {}}}))
        .await;
    let load = loading
        .send(
            "session/load",
            json!({"sessionId": session, "cwd": fixture.cwd, "mcpServers": editors_server()}),
        )
        .await;
    loading.until(&load).await;
    let pending = loading.asked("elicitation/create").await;
    assert_eq!(
        pending["params"]["_meta"]["sh.uniji/elicitation"]["elicitationId"],
        form["params"]["_meta"]["sh.uniji/elicitation"]["elicitationId"]
    );

    loading.answer(&pending, json!({"action": "decline"})).await;
    editor.withdrawn(&form).await;
    ended(&mut editor, &turn).await;
    let responses = serde_json::to_value(asked.responses()).expect("serializes");
    assert_eq!(responses[0]["action"], "decline", "{responses}");
}

/// A server that replays no history: the load shows its transcript before the answer, and
/// a message raised between the resume and the transcript's read once.
#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_session_without_a_replay_shows_its_transcript_once() {
    let fixture = Fixture::new().await;
    let raised = json!({"sessionUpdate": "agent_message", "messageId": "msg_raised",
        "content": [{"type": "text", "text": "raised meanwhile"}]});
    let relayed = Relayed::replaying(&fixture.state, Replay::Refused { raised });
    let remote = relayed.session(&fixture.cwd).await;
    record(&relayed.state, &remote, plan("Parse the header")).await;
    record(&relayed.state, &remote, message("earlier answer")).await;

    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    editor.call("session/list", json!({})).await;
    let (history, _) = editor
        .call(
            "session/load",
            json!({"sessionId": remote, "cwd": fixture.cwd, "mcpServers": []}),
        )
        .await;
    let plans = of_kind(&history, "plan");
    assert_eq!(plans.len(), 1, "{history:?}");
    assert_eq!(plans[0]["entries"][0]["content"], "Parse the header");
    assert_eq!(
        said(&history, "agent_message_chunk"),
        "earlier answerraised meanwhile",
        "{history:?}"
    );

    let (turn, answered) = editor
        .call(
            "session/prompt",
            json!({"sessionId": remote, "prompt": [{"type": "text", "text": "hello"}]}),
        )
        .await;
    assert_eq!(answered["stopReason"], "end_turn", "{answered}");
    assert_eq!(
        said(&turn, "agent_message_chunk"),
        CHUNKS.concat(),
        "nothing already shown arrives again: {turn:?}"
    );
}

fn current(options: &Value, id: &str) -> Value {
    options
        .as_array()
        .and_then(|options| options.iter().find(|option| option["id"] == id))
        .map_or(Value::Null, |option| option["currentValue"].clone())
}

/// An editor sees a session's options as v1's on creation and load, a boolean one only when
/// it declares it shows one, sets one through the daemon, and hears another editor's set as a
/// `config_option_update`.
#[tokio::test(flavor = "multi_thread")]
async fn an_editor_reads_and_sets_a_sessions_options() {
    let fixture = Fixture::running(config_options_stub_runner("stub")).await;
    let mut first = fixture.bridge();
    let mut editor = Editor::on(&mut first);
    editor.initialize().await;
    let (_, created) = editor
        .call("session/new", json!({"cwd": fixture.cwd, "mcpServers": []}))
        .await;
    serde_json::from_value::<agent_client_protocol::v1::schema::NewSessionResponse>(
        created.clone(),
    )
    .expect("a v1 answer");
    assert_eq!(
        current(&created["configOptions"], "model"),
        "standard",
        "{created}"
    );
    assert_eq!(
        current(&created["configOptions"], "fast"),
        Value::Null,
        "{created}"
    );
    let session = created["sessionId"].clone();

    let (_, set) = editor
        .call(
            "session/set_config_option",
            json!({"sessionId": session, "configId": "model", "value": "large"}),
        )
        .await;
    assert_eq!(current(&set["configOptions"], "model"), "large", "{set}");

    let mut second = fixture.bridge();
    let mut other = Editor::on(&mut second);
    other
        .initialize_showing(json!({"session": {"configOptions": {"boolean": {}}}}))
        .await;
    other.call("session/list", json!({})).await;
    let (_, loaded) = other
        .call(
            "session/load",
            json!({"sessionId": session, "cwd": fixture.cwd, "mcpServers": []}),
        )
        .await;
    assert_eq!(
        current(&loaded["configOptions"], "model"),
        "large",
        "{loaded}"
    );
    assert_eq!(current(&loaded["configOptions"], "fast"), false, "{loaded}");

    other
        .call(
            "session/set_config_option",
            json!({"sessionId": session, "configId": "model", "value": "lite"}),
        )
        .await;
    loop {
        let message = editor.next().await;
        assert_v1(&message["params"]);
        let update = &message["params"]["update"];
        if update["sessionUpdate"] == "config_option_update"
            && current(&update["configOptions"], "model") == "lite"
        {
            break;
        }
    }
}

/// `--agent` starts an editor's new sessions on that agent, and an agent the daemon does not
/// declare is refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_bridge_given_an_agent_starts_its_sessions_on_it() {
    let gate = Gate::closed();
    let specs = vec![
        AdvertisedAgent::new("default", "stub-command"),
        AdvertisedAgent::new("configured", "stub-command"),
    ];
    let state = harness_with_specs(
        vec![
            (
                "default".to_string(),
                cancellable_stub_runner("stub", Some(gate.clone()), CancelLog::new()),
            ),
            ("configured".to_string(), config_options_stub_runner("conf")),
        ],
        specs,
    )
    .0;
    let fixture = Fixture::serving(state, gate).await;

    let mut plain = fixture.bridge();
    let mut editor = Editor::on(&mut plain);
    editor.initialize().await;
    let (_, created) = editor
        .call("session/new", json!({"cwd": fixture.cwd, "mcpServers": []}))
        .await;
    assert!(
        created
            .get("configOptions")
            .is_none_or(|options| options == &json!([])),
        "{created}"
    );

    let mut chosen = fixture.bridge_on("configured");
    let mut editor = Editor::on(&mut chosen);
    editor.initialize().await;
    let (_, created) = editor
        .call("session/new", json!({"cwd": fixture.cwd, "mcpServers": []}))
        .await;
    assert_eq!(
        current(&created["configOptions"], "model"),
        "standard",
        "{created}"
    );

    let mut unknown = fixture.bridge_on("absent");
    let mut editor = Editor::on(&mut unknown);
    editor.initialize().await;
    let id = editor
        .send("session/new", json!({"cwd": fixture.cwd, "mcpServers": []}))
        .await;
    let (_, answer) = editor.until(&id).await;
    assert_eq!(answer["error"]["code"], -32602, "{answer}");
}

async fn append(state: &SharedState, session: &str, id: u64, chunk: Value) {
    let transcript = transcript_of(state, session).await;
    append_entry(state, session, &transcript, id, chunk).await;
}

/// Every update up to the `session_info_update` carrying `title`.
async fn until_titled(editor: &mut Editor, title: &str) -> Vec<Value> {
    shown_until(editor, |update| {
        update["sessionUpdate"] == "session_info_update" && update["title"] == title
    })
    .await
}

fn kinds(updates: &[Value]) -> Vec<&str> {
    updates
        .iter()
        .filter_map(|update| update["sessionUpdate"].as_str())
        .filter(|kind| *kind != "session_info_update")
        .collect()
}

/// A plan by id, its removal, a compaction and a notice reach an editor declaring it shows
/// them, and none reaches one declaring nothing, which keeps the older `plan` of steps; a new
/// title reaches both.
#[tokio::test(flavor = "multi_thread")]
async fn the_stream_slots_reach_an_editor_declaring_them() {
    let fixture = Fixture::new().await;
    let mut declaring = fixture.bridge();
    let mut shows = Editor::on(&mut declaring);
    shows
        .initialize_showing(json!({"plan": {}, "session": {"compaction": {}, "notices": {}}}))
        .await;
    let (_, created) = shows
        .call("session/new", json!({"cwd": fixture.cwd, "mcpServers": []}))
        .await;
    let session = created["sessionId"]
        .as_str()
        .expect("a session id")
        .to_owned();

    let mut plain = fixture.bridge();
    let mut blind = Editor::on(&mut plain);
    blind.initialize().await;
    blind.call("session/list", json!({})).await;
    blind
        .call(
            "session/load",
            json!({"sessionId": session, "cwd": fixture.cwd, "mcpServers": []}),
        )
        .await;

    let state = &fixture.state;
    record(
        state,
        &session,
        json!({"sessionUpdate": "plan_update",
        "plan": {"type": "markdown", "planId": "plan-mode", "content": "# Plan"}}),
    )
    .await;
    record(state, &session, plan("Parse the header")).await;
    state.publish(Event::PlanRemoved(
        serde_json::from_value(json!({"sessionId": session, "planId": "plan_1"}))
            .expect("a removal"),
    ));
    let compaction = record(
        state,
        &session,
        json!({"sessionUpdate": "compaction_update",
        "compactionId": "k", "status": "in_progress"}),
    )
    .await;
    append(
        state,
        &session,
        compaction,
        json!({"type": "text", "text": "Earlier work"}),
    )
    .await;
    replace(
        state,
        &session,
        compaction,
        json!({"sessionUpdate": "compaction_update",
        "compactionId": "k", "status": "completed"}),
    )
    .await;
    state.publish(Event::SessionNotice(
        serde_json::from_value(json!({"sessionId": session, "severity": "warning",
            "title": "MCP server unavailable"}))
        .expect("a notice"),
    ));
    let titled = handle_request(
        ClientRequest::SetTitle(
            serde_json::from_value(json!({"sessionId": session, "title": "Header parser"}))
                .expect("a title"),
        ),
        state,
    )
    .await;
    assert!(titled.is_ok(), "{titled:?}");

    let mut seen = until_titled(&mut shows, "Header parser").await;
    seen.retain(|update| update["sessionUpdate"] != "session_info_update");
    assert_eq!(
        kinds(&seen),
        [
            "plan_update",
            "plan_update",
            "plan_removed",
            "compaction_update",
            "compaction_summary_chunk",
            "compaction_update",
            "notice"
        ],
        "{seen:?}"
    );
    assert_eq!(seen[0]["plan"]["content"], "# Plan", "{seen:?}");
    assert_eq!(seen[5]["status"], "completed", "{seen:?}");

    let unseen = until_titled(&mut blind, "Header parser").await;
    assert_eq!(kinds(&unseen), ["plan"], "{unseen:?}");
}

async fn listed_updated_at(editor: &mut Editor, session: &str) -> String {
    let (_, listed) = editor.call("session/list", json!({})).await;
    listed["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .find(|row| row["sessionId"] == session)
        .and_then(|row| row["updatedAt"].as_str())
        .unwrap_or_else(|| panic!("{session} listed with its time: {listed}"))
        .to_owned()
}

/// A listed session carries `updatedAt`, which an editor's history shows as its time.
#[tokio::test(flavor = "multi_thread")]
async fn a_listed_session_carries_when_it_last_moved() {
    let fixture = Fixture::new().await;
    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    let session = new_session(&fixture, &mut editor).await;
    record(&fixture.state, &session, message("hello")).await;
    let first = listed_updated_at(&mut editor, &session).await;

    // The daemon stamps milliseconds.
    tokio::time::sleep(Duration::from_millis(5)).await;
    record(&fixture.state, &session, message("again")).await;
    let second = listed_updated_at(&mut editor, &session).await;

    assert!(second > first, "{first} then {second}");
}

fn publish_usage(fixture: &Fixture, session: &str, members: Value) {
    let mut update = members;
    update["sessionUpdate"] = "usage_update".into();
    fixture.state.publish(Event::Extension(ExtensionEvent {
        method: SESSION_UPDATE,
        session_id: Some(session.to_owned()),
        params: json!({"sessionId": session, "update": update}),
    }));
}

async fn next_usage(editor: &mut Editor) -> Value {
    loop {
        let message = editor.next().await;
        assert_v1(&message["params"]);
        let update = &message["params"]["update"];
        if update["sessionUpdate"] == "usage_update" {
            return update.clone();
        }
    }
}

/// v2 sends the usage members that moved and v1 whole readings: the bridge merges each
/// update into the session's last reading, sends none until `used` and `size` are known, and
/// logs one that does not read as v1 on stderr rather than writing it to the editor.
#[tokio::test(flavor = "multi_thread")]
async fn a_partial_usage_update_reaches_the_editor_whole() {
    let fixture = Fixture::new().await;
    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    let session = new_session(&fixture, &mut editor).await;

    publish_usage(&fixture, &session, json!({"used": 100}));
    publish_usage(&fixture, &session, json!({"size": 1000}));
    let known = next_usage(&mut editor).await;
    assert_eq!(
        (&known["used"], &known["size"]),
        (&json!(100), &json!(1000))
    );
    assert!(known.get("cost").is_none(), "{known}");

    publish_usage(
        &fixture,
        &session,
        json!({"used": 200, "cost": {"amount": 0.5, "currency": "USD"}}),
    );
    let costed = next_usage(&mut editor).await;
    assert_eq!(
        (&costed["used"], &costed["size"]),
        (&json!(200), &json!(1000))
    );
    assert_eq!(costed["cost"]["amount"], 0.5, "{costed}");

    publish_usage(&fixture, &session, json!({"used": 300}));
    let kept = next_usage(&mut editor).await;
    assert_eq!((&kept["used"], &kept["size"]), (&json!(300), &json!(1000)));
    assert_eq!(kept["cost"]["currency"], "USD", "{kept}");

    publish_usage(&fixture, &session, json!({"cost": null}));
    let cleared = next_usage(&mut editor).await;
    assert!(cleared.get("cost").is_none(), "{cleared}");

    publish_usage(&fixture, &session, json!({"used": "many"}));
    publish_usage(&fixture, &session, json!({"size": 2000}));
    let after = next_usage(&mut editor).await;
    assert_eq!(
        (&after["used"], &after["size"]),
        (&json!(300), &json!(2000)),
        "the unreadable member is not kept: {after}"
    );

    drop(editor);
    let status = tokio::time::timeout(WITHIN, child.wait())
        .await
        .expect("uniji acp exits")
        .expect("waits");
    assert!(status.success(), "{status}");
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .expect("piped")
        .read_to_string(&mut stderr)
        .await
        .expect("reads");
    assert!(stderr.contains("usage_update"), "{stderr}");
}

/// A URL elicitation the editor was asked completes there as v1's `elicitation/complete`,
/// under the id it was asked with.
#[tokio::test(flavor = "multi_thread")]
async fn a_completed_url_elicitation_reaches_the_editor_that_was_asked() {
    let asked = ElicitationLog::new();
    let fixture = Fixture::running(eliciting_stub_runner(
        "stub",
        asked,
        ElicitationShape::Url,
        Duration::ZERO,
    ))
    .await;
    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor
        .initialize_showing(json!({"elicitation": {"url": {}}}))
        .await;
    let session = new_session(&fixture, &mut editor).await;

    let turn = prompt(&mut editor, &session).await;
    let page = editor.asked("elicitation/create").await;
    assert_eq!(page["params"]["mode"], "url", "{page}");
    editor.answer(&page, json!({"action": "accept"})).await;

    let completed = editor.next_besides_updates().await;
    assert_eq!(completed["method"], "elicitation/complete", "{completed}");
    assert!(completed.get("id").is_none(), "{completed}");
    assert_eq!(
        completed["params"]["elicitationId"], page["params"]["elicitationId"],
        "{completed}"
    );
    ended(&mut editor, &turn).await;
}

/// A prompt sent while a turn runs queues behind it, and each prompt is answered with its
/// own turn's stop reason: the first is cancelled, the second runs.
#[tokio::test(flavor = "multi_thread")]
async fn two_prompts_sent_before_a_turn_ends_are_each_answered_by_their_own_turn() {
    let fixture = Fixture::new().await;
    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    let session = new_session(&fixture, &mut editor).await;

    let first = prompt(&mut editor, &session).await;
    until_handed(&fixture.state, &session).await;
    let second = prompt(&mut editor, &session).await;
    until_turn(&fixture.state, &session, |turn| turn.accepted_turns() == 2).await;
    editor
        .notify("session/cancel", json!({"sessionId": session}))
        .await;

    let (_, cancelled) = editor.until(&first).await;
    assert_eq!(
        cancelled["result"]["stopReason"], "cancelled",
        "{cancelled}"
    );
    fixture.gate.open();
    ended(&mut editor, &second).await;
}

/// Every update up to the `agent_message_chunk` saying `text`.
async fn until_said(editor: &mut Editor, text: &str) -> Vec<Value> {
    shown_until(editor, |update| speaks(update, text)).await
}

/// The replay of `session` for an editor declaring `capabilities`.
async fn replayed_for(fixture: &Fixture, session: &str, capabilities: Value) -> Vec<Value> {
    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor.initialize_showing(capabilities).await;
    editor.call("session/list", json!({})).await;
    let (replay, _) = editor
        .call(
            "session/load",
            json!({"sessionId": session, "cwd": fixture.cwd, "mcpServers": []}),
        )
        .await;
    replay
}

fn media_link(path: &Path) -> Value {
    let id = URL_SAFE_NO_PAD.encode(path.as_os_str().as_encoded_bytes());
    json!({"type": "resource_link", "name": "shot.png", "uri": format!("uniji://media/{id}"),
        "mimeType": "image/png"})
}

/// An image a message or a tool call carries as a `uniji://media/` link, which only a client
/// of the daemon resolves, reaches the editor as the image, live and on a `session/load`. A
/// link the daemon cannot resolve stays a link, and its neighbours keep their order.
#[tokio::test(flavor = "multi_thread")]
async fn a_transcripts_image_reaches_the_editor_inline() {
    let fixture = Fixture::new().await;
    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    let session = new_session(&fixture, &mut editor).await;

    let bytes = b"\x89PNG\r\n\x1a\nthe image";
    let shot = fixture.cwd.join("shot.png");
    std::fs::write(&shot, bytes).expect("an image");
    let gone = fixture.cwd.join("gone.png");
    let (kept, lost) = (media_link(&shot), media_link(&gone));
    let image = json!({"type": "image", "data": STANDARD.encode(bytes), "mimeType": "image/png"});

    let state = &fixture.state;
    record(
        state,
        &session,
        json!({"sessionUpdate": "agent_message", "messageId": "msg_media", "content": [
            {"type": "text", "text": "before"}, kept, lost, {"type": "text", "text": "after"}
        ]}),
    )
    .await;
    record(
        state,
        &session,
        json!({"sessionUpdate": "tool_call_update", "toolCallId": "call_media", "title": "Shot",
        "kind": "read", "status": "completed",
        "content": [{"type": "content", "content": kept}, {"type": "content", "content": lost}]}),
    )
    .await;
    record(state, &session, message("done")).await;

    let expected_blocks =
        json!([{"type": "text", "text": "before"}, image, lost, {"type": "text", "text": "after"}]);
    let expected_call =
        json!([{"type": "content", "content": image}, {"type": "content", "content": lost}]);
    let blocks = |updates: &[Value]| -> Value {
        of_kind(updates, "agent_message_chunk")
            .iter()
            .map(|update| update["content"].clone())
            .take(4)
            .collect()
    };

    let live = until_said(&mut editor, "done").await;
    assert_eq!(blocks(&live), expected_blocks, "{live:?}");
    assert_eq!(
        of_kind(&live, "tool_call")[0]["content"],
        expected_call,
        "{live:?}"
    );

    let replay = replayed_for(&fixture, &session, json!({})).await;
    assert_eq!(blocks(&replay), expected_blocks, "{replay:?}");
    assert_eq!(
        of_kind(&replay, "tool_call")[0]["content"],
        expected_call,
        "{replay:?}"
    );
}

/// Another editor on the same daemon, initialized.
async fn another_editor(fixture: &Fixture) -> (Child, Editor) {
    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    (child, editor)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_bridge_advertises_each_lifecycle_method_it_serves() {
    let fixture = Fixture::new().await;
    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    let (_, initialized) = editor
        .call(
            "initialize",
            json!({"protocolVersion": 1, "clientCapabilities": {}}),
        )
        .await;
    let capabilities = &initialized["agentCapabilities"]["sessionCapabilities"];
    for method in ["list", "resume", "close", "delete", "title", "fork"] {
        assert!(capabilities[method].is_object(), "{method}: {initialized}");
    }
}

/// A resume opens the session with no replay, answers its options as a load does, and
/// leaves the session promptable.
#[tokio::test(flavor = "multi_thread")]
async fn an_editor_resumes_a_session_without_a_replay() {
    let fixture = Fixture::running(config_options_stub_runner("stub")).await;
    let mut child = fixture.bridge();
    let mut first = Editor::on(&mut child);
    first.initialize().await;
    let session = new_session(&fixture, &mut first).await;
    first
        .call(
            "session/set_config_option",
            json!({"sessionId": session, "configId": "model", "value": "large"}),
        )
        .await;
    record(&fixture.state, &session, message("said before")).await;

    let (_second, mut editor) = another_editor(&fixture).await;
    let (updates, resumed) = editor
        .call(
            "session/resume",
            json!({"sessionId": session, "cwd": fixture.cwd, "mcpServers": []}),
        )
        .await;
    serde_json::from_value::<agent_client_protocol::v1::schema::ResumeSessionResponse>(
        resumed.clone(),
    )
    .expect("a v1 answer");
    assert_eq!(
        current(&resumed["configOptions"], "model"),
        "large",
        "{resumed}"
    );
    assert!(
        of_kind(&updates, "agent_message_chunk").is_empty()
            && of_kind(&updates, "user_message_chunk").is_empty(),
        "a resume replays nothing: {updates:?}"
    );

    let id = prompt(&mut editor, &session).await;
    let (turn, answer) = editor.until(&id).await;
    assert_eq!(answer["result"]["stopReason"], "end_turn", "{answer}");
    assert!(
        !said(&turn, "agent_message_chunk").contains("said before"),
        "nothing is replayed after the answer either: {turn:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_editor_titles_a_session_and_hears_a_refused_title() {
    let fixture = Fixture::new().await;
    let (_child, mut editor) = another_editor(&fixture).await;
    let session = new_session(&fixture, &mut editor).await;

    let (_, titled) = editor
        .call(
            "session/set_title",
            json!({"sessionId": session, "title": "  Fix the parser "}),
        )
        .await;
    assert_eq!(titled["title"], "Fix the parser", "{titled}");
    let (_, listed) = editor.call("session/list", json!({})).await;
    let row = listed["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .find(|row| row["sessionId"] == session.as_str())
        .expect("listed");
    assert_eq!(row["title"], "Fix the parser", "{listed}");

    let id = editor
        .send(
            "session/set_title",
            json!({"sessionId": session, "title": "   "}),
        )
        .await;
    let (_, refused) = editor.until(&id).await;
    assert_eq!(refused["error"]["code"], -32602, "{refused}");
}

/// A fork answers the new session's id, which the editor loads, with what it was forked
/// from, and prompts.
#[tokio::test(flavor = "multi_thread")]
async fn an_editor_forks_a_session_then_loads_and_prompts_the_fork() {
    let log = ForkLog::new();
    let runner = forking_stub_runner("fork", cut_reader_packages()[0].clone(), log.clone());
    let fixture = Fixture::running(runner).await;
    let (_child, mut editor) = another_editor(&fixture).await;
    let source = new_session(&fixture, &mut editor).await;
    let id = prompt(&mut editor, &source).await;
    ended(&mut editor, &id).await;

    let (_, forked) = editor
        .call(
            "session/fork",
            json!({"sessionId": source, "cwd": fixture.cwd, "mcpServers": []}),
        )
        .await;
    let fork = forked["sessionId"].as_str().expect("a session id");
    assert_ne!(fork, source, "{forked}");
    assert_eq!(log.forks().len(), 1, "the agent forked once");

    let (_second, mut other) = another_editor(&fixture).await;
    let (replay, _) = other
        .call(
            "session/load",
            json!({"sessionId": fork, "cwd": fixture.cwd, "mcpServers": []}),
        )
        .await;
    assert_eq!(said(&replay, "user_message_chunk"), "go", "{replay:?}");
    let id = prompt(&mut other, fork).await;
    ended(&mut other, &id).await;
    let id = prompt(&mut editor, fork).await;
    ended(&mut editor, &id).await;
}

/// A close ends the closing editor's hold alone: another editor still lists and prompts the
/// session, and the closing one is refused as for a session it never opened.
#[tokio::test(flavor = "multi_thread")]
async fn an_editor_closes_its_hold_on_a_session_other_editors_keep() {
    let fixture = Fixture::new().await;
    fixture.gate.open();
    let (_first, mut closing) = another_editor(&fixture).await;
    let session = new_session(&fixture, &mut closing).await;
    let (_second, mut keeping) = another_editor(&fixture).await;
    keeping
        .call(
            "session/resume",
            json!({"sessionId": session, "cwd": fixture.cwd, "mcpServers": []}),
        )
        .await;

    let (_, closed) = closing
        .call("session/close", json!({"sessionId": session}))
        .await;
    assert_eq!(closed, json!({}));

    let (_, listed) = keeping.call("session/list", json!({})).await;
    assert!(listed_ids(&listed).contains(&session.as_str()), "{listed}");
    let id = prompt(&mut keeping, &session).await;
    ended(&mut keeping, &id).await;

    let id = prompt(&mut closing, &session).await;
    let (_, refused) = closing.until(&id).await;
    assert_eq!(refused["error"]["code"], -32002, "{refused}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_editor_deletes_a_session_from_the_daemon() {
    let fixture = Fixture::new().await;
    let (_first, mut editor) = another_editor(&fixture).await;
    let session = new_session(&fixture, &mut editor).await;
    let kept = new_session(&fixture, &mut editor).await;

    let (_, deleted) = editor
        .call("session/delete", json!({"sessionId": session}))
        .await;
    assert_eq!(deleted, json!({}));

    let (_second, mut other) = another_editor(&fixture).await;
    let (_, listed) = other.call("session/list", json!({})).await;
    let ids = listed_ids(&listed);
    assert!(!ids.contains(&session.as_str()), "{listed}");
    assert!(ids.contains(&kept.as_str()), "{listed}");
}

/// A close or a delete answers the editor's own prompt still running, which the daemon may
/// end after the session stopped being active on the connection.
#[tokio::test(flavor = "multi_thread")]
async fn a_prompt_running_when_its_session_is_closed_or_deleted_is_answered() {
    for method in ["session/close", "session/delete"] {
        let fixture = Fixture::new().await;
        let (_child, mut editor) = another_editor(&fixture).await;
        let session = new_session(&fixture, &mut editor).await;
        let held = prompt(&mut editor, &session).await;
        until_handed(&fixture.state, &session).await;
        let released = editor.send(method, json!({"sessionId": session})).await;

        let mut answers = std::collections::HashMap::new();
        while answers.len() < 2 {
            let message = editor.next().await;
            if message["method"] == "session/update" {
                continue;
            }
            answers.insert(message["id"].as_str().expect("an id").to_owned(), message);
        }
        assert_eq!(answers[&released]["result"], json!({}), "{method}");
        assert_eq!(
            answers[&held]["result"]["stopReason"], "cancelled",
            "{method}: {:?}",
            answers[&held]
        );
    }
}

fn load(fixture: &Fixture, session: &str) -> Value {
    json!({"sessionId": session, "cwd": fixture.cwd, "mcpServers": []})
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_the_editor_listed_is_titled_without_a_second_list() {
    let fixture = Fixture::new().await;
    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    let session = new_session(&fixture, &mut editor).await;

    let lists = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&lists);
    let tap = ending::Wiretap::on(&fixture, move |message| {
        if message["result"]["sessions"].is_array() {
            counted.fetch_add(1, Ordering::SeqCst);
        }
        false
    });
    let mut child = tap.bridge(&fixture);
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    editor.call("session/list", json!({})).await;
    for title in ["First", "Second"] {
        editor
            .call(
                "session/set_title",
                json!({"sessionId": session, "title": title}),
            )
            .await;
    }

    assert_eq!(lists.load(Ordering::SeqCst), 1);
}
