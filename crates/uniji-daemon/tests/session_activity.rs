//! Which sessions a connection may name, read off real connections: a session is active on one
//! from a `session/new`, `session/fork` or `session/resume` answered there until a
//! `session/close`, `session/archive` or `session/delete` there, or the connection's end.
//! <https://agentclientprotocol.com/protocol/v2/session-setup#session-lifecycle>

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{CancelLog, Gate, boot_restored, cancellable_stub_runner, harness_at};
use uniji_protocol::error_code;
use uniji_protocol::initialize::{Implementation, InitializeRequest, InitializeRequestExt as _};
use uniji_protocol::meta::key;
use uniji_protocol::session::SessionState;

const SOON: Duration = Duration::from_secs(5);

fn open() -> AdapterRunner {
    cancellable_stub_runner("acp", None, CancelLog::new())
}

struct Daemon {
    state: Arc<SharedState>,
    socket: PathBuf,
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

    async fn turn_running(&self, session_id: &str) -> bool {
        self.state
            .sessions
            .lock()
            .await
            .get(session_id)
            .and_then(|entry| entry.turn.as_ref())
            .is_some_and(TurnControl::is_running)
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
        };
        let params = InitializeRequest::uniji_client(Implementation::new("active-test", "0.0.0"));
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

    async fn asked(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
        loop {
            let line = tokio::time::timeout(SOON, self.lines.next_line())
                .await
                .expect("the daemon answers in time")
                .expect("reads")
                .expect("the connection stays open");
            let frame: Value = serde_json::from_str(&line).expect("json");
            if frame["id"] == id && frame.get("method").is_none() {
                return frame;
            }
        }
    }

    async fn next_idle(&mut self, session_id: &str) -> Value {
        loop {
            let line = tokio::time::timeout(SOON, self.lines.next_line())
                .await
                .expect("the session rests in time")
                .expect("reads")
                .expect("the connection stays open");
            let mut frame: Value = serde_json::from_str(&line).expect("json");
            let params = &mut frame["params"];
            if params["sessionId"] == session_id && params["update"]["state"] == "idle" {
                return params["update"].take();
            }
        }
    }

    async fn answered(&mut self, method: &str, params: Value) -> Value {
        let answer = self.asked(method, params).await;
        assert!(answer.get("result").is_some(), "{method}: {answer}");
        answer["result"].clone()
    }

    async fn new_session(&mut self) -> String {
        self.answered("session/new", json!({})).await["sessionId"]
            .as_str()
            .expect("a session")
            .to_string()
    }

    async fn resume(&mut self, session_id: &str) {
        self.answered("session/resume", json!({"sessionId": session_id}))
            .await;
    }

    async fn close(&mut self, session_id: &str) {
        self.answered("session/close", json!({"sessionId": session_id}))
            .await;
    }

    async fn prompt(&mut self, session_id: &str) -> Value {
        self.asked(
            "session/prompt",
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "go"}]}),
        )
        .await
    }

    async fn state(&mut self, session_id: &str) -> SessionState {
        let listed = self.answered("session/list", json!({})).await;
        let row = listed["sessions"]
            .as_array()
            .expect("rows")
            .iter()
            .find(|row| row["sessionId"] == session_id)
            .unwrap_or_else(|| panic!("{session_id} is listed: {listed}"))
            .clone();
        serde_json::from_value(row["_meta"][key::SESSION]["state"].clone()).expect("a state")
    }
}

fn assert_inactive(answer: &Value, session_id: &str) {
    assert_eq!(
        answer["error"]["code"],
        error_code::RESOURCE_NOT_FOUND,
        "{answer}"
    );
    assert_eq!(answer["error"]["data"]["sessionId"], session_id, "{answer}");
}

fn assert_served(answer: &Value) {
    assert!(answer.get("result").is_some(), "served: {answer}");
}

#[tokio::test]
async fn a_prompt_naming_a_session_another_connection_made_is_refused_until_a_resume() {
    let daemon = Daemon::running(open()).await;
    let mut maker = daemon.connect().await;
    let session = maker.new_session().await;
    let mut other = daemon.connect().await;

    assert_inactive(&other.prompt(&session).await, &session);

    other.resume(&session).await;
    assert_served(&other.prompt(&session).await);
}

#[tokio::test]
async fn a_close_ends_a_sessions_activity_on_its_own_connection_only() {
    let daemon = Daemon::running(open()).await;
    let mut closer = daemon.connect().await;
    let session = closer.new_session().await;
    let mut other = daemon.connect().await;
    other.resume(&session).await;

    closer.close(&session).await;

    assert_inactive(&closer.prompt(&session).await, &session);
    assert_served(&other.prompt(&session).await);
}

#[tokio::test]
async fn a_cancel_from_a_connection_that_did_not_set_the_session_up_leaves_its_turn_running() {
    let cancels = CancelLog::new();
    let runner = cancellable_stub_runner("acp", Some(Gate::closed()), cancels.clone());
    let daemon = Daemon::running(runner).await;
    let mut owner = daemon.connect().await;
    let session = owner.new_session().await;
    assert_served(&owner.prompt(&session).await);
    let mut other = daemon.connect().await;

    other
        .send(json!({"jsonrpc": "2.0", "method": "session/cancel",
            "params": {"sessionId": session}}))
        .await;
    other.answered("session/list", json!({})).await;

    assert!(daemon.turn_running(&session).await, "the turn still runs");
    assert_eq!(cancels.sessions(), Vec::<String>::new());

    other.resume(&session).await;
    other
        .send(json!({"jsonrpc": "2.0", "method": "session/cancel",
            "params": {"sessionId": session}}))
        .await;
    let cancelled = tokio::time::timeout(SOON, cancels.cancelled(1))
        .await
        .expect("a connection that resumed it cancels it");
    assert_eq!(cancelled.len(), 1);
}

#[tokio::test]
async fn a_resume_leaves_an_unbound_session_asleep_and_the_next_prompt_binds_it() {
    let daemon = Daemon::running(open()).await;
    let mut wire = daemon.connect().await;
    let session = wire.new_session().await;
    wire.close(&session).await;

    wire.resume(&session).await;
    assert_eq!(wire.state(&session).await, SessionState::Asleep);
    assert_served(&wire.prompt(&session).await);
    assert!(wire.state(&session).await.is_bound(), "the prompt binds it");
    drop(wire);

    let daemon = daemon.restarted(open()).await;
    let mut wire = daemon.connect().await;
    wire.resume(&session).await;
    assert_eq!(wire.state(&session).await, SessionState::Asleep);
    assert_served(&wire.prompt(&session).await);
    assert!(wire.state(&session).await.is_bound(), "the prompt binds it");
}

/// docs/protocol/session-setup.md § Closing a session: the turn ends the ordinary way before the
/// session rests.
#[tokio::test]
async fn a_turn_another_connection_releases_ends_cancelled_before_its_session_rests() {
    for method in ["session/close", "session/archive", "session/delete"] {
        let runner = cancellable_stub_runner("acp", Some(Gate::closed()), CancelLog::new());
        let daemon = Daemon::running(runner).await;
        let mut prompting = daemon.connect().await;
        let session = prompting.new_session().await;
        assert_served(&prompting.prompt(&session).await);
        let mut releasing = daemon.connect().await;
        releasing.resume(&session).await;

        releasing
            .answered(method, json!({"sessionId": session}))
            .await;

        let idle = prompting.next_idle(&session).await;
        assert_eq!(idle["stopReason"], "cancelled", "{method}: {idle}");
    }
}
