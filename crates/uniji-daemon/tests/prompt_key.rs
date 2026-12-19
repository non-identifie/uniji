//! A `session/prompt`'s `idempotencyKey`, read off a real connection.
//! <https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#retrying-a-prompt>

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    CancelLog, Gate, PromptLog, SteerAnswer, SteerLog, boot_restored, cancellable_stub_runner,
    harness_at, steering_stub_runner,
};
use uniji_protocol::initialize::{Implementation, InitializeRequest, InitializeRequestExt as _};

const SOON: Duration = Duration::from_secs(5);
const KEY: &str = "0c4ab1f2-the-key";

fn gated(gate: &Gate) -> AdapterRunner {
    cancellable_stub_runner("acp", Some(gate.clone()), CancelLog::new())
}

fn open() -> AdapterRunner {
    cancellable_stub_runner("acp", None, CancelLog::new())
}

struct Daemon {
    state: Arc<SharedState>,
    socket: std::path::PathBuf,
    dir: tempfile::TempDir,
}

impl Daemon {
    async fn running(runner: AdapterRunner) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let (state, _events) =
            harness_at(dir.path().to_path_buf(), vec![("stub".to_string(), runner)]);
        Self::serving(state, dir).await
    }

    async fn serving(state: Arc<SharedState>, dir: tempfile::TempDir) -> Self {
        let socket = dir.path().join(format!("{}.sock", uuid()));
        let (serve_state, path) = (Arc::clone(&state), socket.clone());
        tokio::spawn(async move {
            let _ = ipc::serve(path, serve_state).await;
        });
        tokio::time::timeout(SOON, async {
            while UnixStream::connect(&socket).await.is_err() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the daemon listens");
        Self { state, socket, dir }
    }

    async fn restarted(self, runner: AdapterRunner) -> Self {
        let (state, _unsettled) =
            boot_restored(self.dir.path(), vec![("stub".to_string(), runner)]).await;
        Self::serving(state, self.dir).await
    }

    async fn connect(&self) -> Wire {
        Wire::initialized(&self.socket).await
    }
}

fn uuid() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("after 1970")
        .as_nanos()
}

struct Wire {
    lines: Lines<BufReader<OwnedReadHalf>>,
    write: OwnedWriteHalf,
    next_id: i64,
    heard: Vec<String>,
}

impl Wire {
    async fn initialized(socket: &Path) -> Self {
        let (read, write) = UnixStream::connect(socket)
            .await
            .expect("connects")
            .into_split();
        let mut wire = Self {
            lines: BufReader::new(read).lines(),
            write,
            next_id: 1,
            heard: Vec::new(),
        };
        let params = InitializeRequest::uniji_client(Implementation::new("key-test", "0.0.0"));
        wire.asked("initialize", serde_json::to_value(params).expect("encodes"))
            .await;
        wire
    }

    async fn send(&mut self, frame: Value) {
        self.write
            .write_all(format!("{frame}\n").as_bytes())
            .await
            .expect("writes");
    }

    async fn request(&mut self, method: &str, params: Value) -> i64 {
        let id = self.next_id;
        self.next_id += 1;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
        id
    }

    async fn response(&mut self, id: i64) -> Value {
        loop {
            let line = tokio::time::timeout(SOON, self.lines.next_line())
                .await
                .expect("the daemon answers in time")
                .expect("reads")
                .expect("the connection stays open");
            let frame: Value = serde_json::from_str(&line).expect("json");
            self.heard.push(line);
            if frame["id"] == id && frame.get("method").is_none() {
                return frame;
            }
        }
    }

    async fn asked(&mut self, method: &str, params: Value) -> Value {
        let id = self.request(method, params).await;
        self.response(id).await
    }

    async fn new_session(&mut self) -> String {
        let created = self.asked("session/new", json!({})).await;
        created["result"]["sessionId"]
            .as_str()
            .expect("a session")
            .to_string()
    }

    async fn resume(&mut self, session_id: &str) {
        let resumed = self
            .asked("session/resume", json!({"sessionId": session_id}))
            .await;
        assert!(resumed.get("result").is_some(), "{resumed}");
    }

    async fn prompt(&mut self, session_id: &str, key: &Value) -> i64 {
        self.request("session/prompt", keyed(session_id, key)).await
    }

    async fn prompted(&mut self, session_id: &str, key: &Value) -> Value {
        self.asked("session/prompt", keyed(session_id, key)).await
    }

    async fn prompts(&mut self, session_id: &str) -> usize {
        self.message_ids(session_id).await.len()
    }

    async fn message_ids(&mut self, session_id: &str) -> Vec<String> {
        let opened = self
            .asked("_sh.uniji/session/open", json!({"sessionId": session_id}))
            .await;
        opened["result"]["transcript"]
            .as_array()
            .expect("a transcript")
            .iter()
            .filter(|entry| entry["body"]["sessionUpdate"] == "user_message")
            .map(|entry| {
                entry["body"]["messageId"]
                    .as_str()
                    .expect("a message id")
                    .to_string()
            })
            .collect()
    }

    async fn recorded(&mut self, session_id: &str, count: usize) -> Vec<String> {
        let deadline = tokio::time::Instant::now() + SOON;
        loop {
            let ids = self.message_ids(session_id).await;
            if ids.len() == count {
                return ids;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{count} prompts recorded in time: {ids:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

fn keyed(session_id: &str, key: &Value) -> Value {
    json!({
        "sessionId": session_id,
        "prompt": [{"type": "text", "text": "go"}],
        "idempotencyKey": key,
    })
}

fn message_id(answer: &Value) -> String {
    answer["result"]["messageId"]
        .as_str()
        .unwrap_or_else(|| panic!("inserted: {answer}"))
        .to_string()
}

async fn turn_running(daemon: &Daemon, session_id: &str) {
    tokio::time::timeout(SOON, async {
        loop {
            let handed = daemon
                .state
                .sessions
                .lock()
                .await
                .get(session_id)
                .and_then(|entry| entry.turn.clone())
                .is_some_and(|turn| turn.is_handed());
            if handed {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn runs");
}

#[tokio::test]
async fn a_retry_answers_the_first_message_id_and_records_nothing() {
    let daemon = Daemon::running(open()).await;
    let mut first = daemon.connect().await;
    let session = first.new_session().await;
    let inserted = message_id(&first.prompted(&session, &json!(KEY)).await);

    let mut second = daemon.connect().await;
    second.resume(&session).await;
    let retried = message_id(&second.prompted(&session, &json!(KEY)).await);

    assert_eq!(retried, inserted);
    assert_eq!(second.prompts(&session).await, 1);
}

#[tokio::test]
async fn a_retry_is_answered_before_its_prompt_is_checked_again() {
    let daemon = Daemon::running(open()).await;
    let mut wire = daemon.connect().await;
    let session = wire.new_session().await;
    let inserted = message_id(&wire.prompted(&session, &json!(KEY)).await);
    let mut retry = keyed(&session, &json!(KEY));
    retry["prompt"] =
        json!([{"type": "resource_link", "name": "a.png", "uri": "uniji://upload/gone"}]);

    let retried = wire.asked("session/prompt", retry).await;

    assert_eq!(message_id(&retried), inserted);
}

#[tokio::test]
async fn a_retry_of_a_queued_prompt_is_answered_with_it() {
    let gate = Gate::closed();
    let daemon = Daemon::running(gated(&gate)).await;
    let mut first = daemon.connect().await;
    let session = first.new_session().await;
    first.prompted(&session, &Value::Null).await;
    turn_running(&daemon, &session).await;
    let queued = first.prompt(&session, &json!(KEY)).await;
    let mut second = daemon.connect().await;
    second.resume(&session).await;
    let retry = second.prompt(&session, &json!(KEY)).await;
    assert_eq!(second.prompts(&session).await, 1, "neither is inserted");

    gate.open();

    let inserted = message_id(&first.response(queued).await);
    assert_eq!(message_id(&second.response(retry).await), inserted);
    assert_eq!(second.prompts(&session).await, 2);
}

#[tokio::test]
async fn a_queued_prompt_whose_client_hung_up_answers_its_retry() {
    let gate = Gate::closed();
    let daemon = Daemon::running(gated(&gate)).await;
    let mut lost = daemon.connect().await;
    let session = lost.new_session().await;
    lost.prompted(&session, &Value::Null).await;
    turn_running(&daemon, &session).await;
    lost.prompt(&session, &json!(KEY)).await;
    lost.prompts(&session).await;
    drop(lost);
    let mut wire = daemon.connect().await;
    wire.resume(&session).await;
    gate.open();
    let inserted = wire.recorded(&session, 2).await[1].clone();

    let retried = message_id(&wire.prompted(&session, &json!(KEY)).await);

    assert_eq!(retried, inserted);
    assert_eq!(wire.prompts(&session).await, 2);
}

#[tokio::test]
async fn a_key_whose_prompt_was_refused_is_used_again() {
    let daemon = Daemon::running(open()).await;
    let mut wire = daemon.connect().await;
    let session = wire.new_session().await;
    let mut empty = keyed(&session, &json!(KEY));
    empty["prompt"] = json!([]);
    let refused = wire.asked("session/prompt", empty).await;
    assert_eq!(refused["error"]["code"], -32602, "{refused}");

    message_id(&wire.prompted(&session, &json!(KEY)).await);

    assert_eq!(wire.prompts(&session).await, 1);
}

#[tokio::test]
async fn a_key_names_a_prompt_in_its_own_session_only() {
    let daemon = Daemon::running(open()).await;
    let mut wire = daemon.connect().await;
    let sessions = [wire.new_session().await, wire.new_session().await];
    for session in &sessions {
        message_id(&wire.prompted(session, &json!(KEY)).await);
    }
    for session in &sessions {
        assert_eq!(wire.prompts(session).await, 1);
    }
}

#[tokio::test]
async fn a_steers_key_counts() {
    let steers = SteerLog::answering(SteerAnswer::Injected);
    let runner = steering_stub_runner(
        "acp",
        Some(Gate::closed()),
        steers.clone(),
        PromptLog::new(),
    );
    let daemon = Daemon::running(runner).await;
    let mut wire = daemon.connect().await;
    let session = wire.new_session().await;
    wire.prompted(&session, &Value::Null).await;
    turn_running(&daemon, &session).await;
    let mut steer = keyed(&session, &json!(KEY));
    steer["_meta"] = json!({"sh.uniji/prompt": {"delivery": "steer"}});

    let joined = message_id(&wire.asked("session/prompt", steer.clone()).await);
    let retried = message_id(&wire.asked("session/prompt", steer).await);

    assert_eq!(retried, joined);
    assert_eq!(steers.received().len(), 1);
    assert_eq!(wire.prompts(&session).await, 2);
}

#[tokio::test]
async fn a_malformed_key_is_refused_and_a_null_one_is_none() {
    let daemon = Daemon::running(open()).await;
    let mut wire = daemon.connect().await;
    let session = wire.new_session().await;
    for malformed in [json!(""), json!("k".repeat(256)), json!(7), json!({})] {
        let refused = wire.prompted(&session, &malformed).await;
        assert_eq!(refused["error"]["code"], -32602, "{refused}");
    }
    assert_eq!(wire.prompts(&session).await, 0);
    let first = message_id(&wire.prompted(&session, &Value::Null).await);
    let second = message_id(&wire.prompted(&session, &Value::Null).await);
    assert_ne!(first, second);
}

#[tokio::test]
async fn a_retry_after_a_restart_answers_the_first_message_id() {
    let daemon = Daemon::running(open()).await;
    let mut wire = daemon.connect().await;
    let session = wire.new_session().await;
    let inserted = message_id(&wire.prompted(&session, &json!(KEY)).await);
    drop(wire);

    let daemon = daemon.restarted(open()).await;
    let mut wire = daemon.connect().await;
    wire.resume(&session).await;
    let retried = message_id(&wire.prompted(&session, &json!(KEY)).await);

    assert_eq!(retried, inserted);
    assert_eq!(wire.prompts(&session).await, 1);
}

#[tokio::test]
async fn withdrawing_a_queued_prompt_answers_every_request_for_its_key() {
    let gate = Gate::closed();
    let daemon = Daemon::running(gated(&gate)).await;
    let mut first = daemon.connect().await;
    let session = first.new_session().await;
    first.prompted(&session, &Value::Null).await;
    turn_running(&daemon, &session).await;
    let queued = first.prompt(&session, &json!(KEY)).await;
    let mut second = daemon.connect().await;
    second.resume(&session).await;
    let retry = second.prompt(&session, &json!(KEY)).await;
    second
        .send(json!({"jsonrpc": "2.0", "method": "$/cancel_request",
            "params": {"requestId": retry}}))
        .await;

    for (wire, id) in [(&mut first, queued), (&mut second, retry)] {
        let withdrawn = wire.response(id).await;
        assert_eq!(withdrawn["error"]["code"], -32800, "{withdrawn}");
    }

    gate.open();
    message_id(&second.prompted(&session, &json!(KEY)).await);
    assert_eq!(second.prompts(&session).await, 2);
}

#[tokio::test]
async fn nothing_a_client_reads_carries_a_key() {
    let daemon = Daemon::running(open()).await;
    let mut wire = daemon.connect().await;
    let session = wire.new_session().await;
    message_id(&wire.prompted(&session, &json!(KEY)).await);
    tokio::time::sleep(Duration::from_millis(200)).await;
    wire.asked("session/list", json!({})).await;
    wire.prompts(&session).await;
    wire.asked(
        "session/resume",
        json!({"sessionId": session, "replayFrom": {"type": "start"}}),
    )
    .await;
    wire.asked(
        "_sh.uniji/subscribe",
        json!({"topic": format!("session:{session}")}),
    )
    .await;
    wire.asked("session/list", json!({})).await;
    let on_disk = std::fs::read_to_string(
        daemon
            .dir
            .path()
            .join(uniji_daemon::session_file::transcript_file_name(&session)),
    )
    .expect("the session's file");

    let daemon = daemon.restarted(open()).await;
    let mut restored = daemon.connect().await;
    restored
        .asked(
            "session/resume",
            json!({"sessionId": session, "replayFrom": {"type": "start"}}),
        )
        .await;

    assert!(on_disk.contains(KEY), "the key is kept: {on_disk}");
    for heard in [wire.heard, restored.heard] {
        let messages = heard
            .iter()
            .filter(|line| line.contains("\"user_message\""))
            .count();
        assert!(messages > 0, "the prompt's message was replayed");
        for line in heard {
            assert!(!line.contains(KEY), "{line}");
            assert!(!line.contains("idempotencyKey"), "{line}");
        }
    }
}
