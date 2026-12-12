//! A client that knows only ACP v2, walked through a session's life against the daemon.
//! <https://agentclientprotocol.com/protocol/v2/overview>

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use uniji_daemon::ipc;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{ForkLog, cut_reader_packages, forking_stub_runner, harness_at};
use uniji_protocol::initialize::{Implementation, InitializeRequest, InitializeRequestExt as _};

const SOON: Duration = Duration::from_secs(5);

struct Daemon {
    socket: PathBuf,
    cwd: PathBuf,
    _state: Arc<SharedState>,
    _dir: tempfile::TempDir,
}

impl Daemon {
    async fn running() -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let runner = forking_stub_runner("acp", cut_reader_packages()[0].clone(), ForkLog::new());
        let (state, _events) =
            harness_at(dir.path().to_path_buf(), vec![("stub".to_string(), runner)]);
        let socket = dir.path().join("daemon.sock");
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
        Self {
            socket,
            cwd: dir.path().to_path_buf(),
            _state: state,
            _dir: dir,
        }
    }

    async fn connect(&self, initialize: Value) -> Wire {
        let (read, write) = UnixStream::connect(&self.socket)
            .await
            .expect("connects")
            .into_split();
        let mut wire = Wire {
            lines: BufReader::new(read).lines(),
            write,
            next_id: 1,
            heard: Vec::new(),
            pending: Vec::new(),
            cwd: self.cwd.clone(),
            agreed: Value::Null,
        };
        wire.agreed = wire.answered("initialize", initialize).await;
        wire
    }
}

struct Wire {
    lines: Lines<BufReader<OwnedReadHalf>>,
    write: OwnedWriteHalf,
    next_id: i64,
    heard: Vec<Value>,
    pending: Vec<Value>,
    cwd: PathBuf,
    agreed: Value,
}

impl Wire {
    async fn send(&mut self, frame: Value) {
        self.write
            .write_all(format!("{frame}\n").as_bytes())
            .await
            .expect("writes");
    }

    async fn next_frame(&mut self) -> Value {
        let line = tokio::time::timeout(SOON, self.lines.next_line())
            .await
            .expect("the daemon speaks in time")
            .expect("reads")
            .expect("the connection stays open");
        serde_json::from_str(&line).expect("json")
    }

    async fn answered(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
        loop {
            let frame = self.next_frame().await;
            if frame.get("method").is_some() {
                self.hear(frame);
            } else {
                assert_eq!(
                    frame["id"], id,
                    "unsolicited response during {method}: {frame}"
                );
                assert!(frame.get("result").is_some(), "{method}: {frame}");
                return frame["result"].clone();
            }
        }
    }

    async fn notify(&mut self, method: &str, params: Value) {
        self.send(json!({"jsonrpc": "2.0", "method": method, "params": params}))
            .await;
    }

    async fn prompt(&mut self, session_id: &str, text: &str) {
        let inserted = self
            .answered(
                "session/prompt",
                json!({"sessionId": session_id, "prompt": [{"type": "text", "text": text}]}),
            )
            .await;
        assert!(inserted["messageId"].is_string(), "{inserted}");
    }

    async fn set_up(&mut self, method: &str, params: Value) -> String {
        self.answered(method, params).await["sessionId"]
            .as_str()
            .expect("a session")
            .to_string()
    }

    async fn new_session(&mut self) -> String {
        let cwd = self.cwd.clone();
        self.set_up("session/new", json!({"cwd": cwd})).await
    }

    async fn fork(&mut self, session_id: &str) -> String {
        let cwd = self.cwd.clone();
        self.set_up("session/fork", json!({"sessionId": session_id, "cwd": cwd}))
            .await
    }

    fn agent_said(&self, session_id: &str, text: &str) -> bool {
        self.heard.iter().any(|frame| {
            frame["method"] == "session/update"
                && frame["params"]["sessionId"] == session_id
                && frame["params"]["update"]["sessionUpdate"] == "agent_message"
                && frame["params"]["update"]["content"][0]["text"] == text
        })
    }

    async fn listed(&mut self) -> Vec<String> {
        self.answered("session/list", json!({})).await["sessions"]
            .as_array()
            .expect("rows")
            .iter()
            .map(|row| row["sessionId"].as_str().expect("an id").to_string())
            .collect()
    }

    fn hear(&mut self, frame: Value) {
        self.heard.push(frame.clone());
        self.pending.push(frame);
    }

    async fn idle(&mut self, session_id: &str) -> Value {
        self.reaches(session_id, "idle").await
    }

    async fn reaches(&mut self, session_id: &str, state: &str) -> Value {
        let ends = |frame: &Value| {
            frame["method"] == "session/update"
                && frame["params"]["sessionId"] == session_id
                && frame["params"]["update"]["sessionUpdate"] == "state_update"
                && frame["params"]["update"]["state"] == state
        };
        loop {
            if let Some(at) = self.pending.iter().position(ends) {
                return self.pending.drain(..=at).next_back().expect("found")["params"]["update"]
                    .clone();
            }
            let frame = self.next_frame().await;
            assert!(
                frame.get("method").is_some(),
                "unsolicited response: {frame}"
            );
            self.hear(frame);
        }
    }
}

fn acp_only() -> Value {
    json!({"protocolVersion": 2, "capabilities": {}, "info": {"name": "acp-only", "version": "0"}})
}

fn uniji() -> Value {
    serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
        "other", "0",
    )))
    .expect("encodes")
}

#[tokio::test]
async fn an_acp_client_lists_prompts_cancels_and_forks_and_hears_no_session_it_did_not_set_up() {
    let daemon = Daemon::running().await;
    let mut other = daemon.connect(uniji()).await;
    let theirs = other.new_session().await;
    let mut acp = daemon.connect(acp_only()).await;
    assert_eq!(acp.agreed["protocolVersion"], 2, "{}", acp.agreed);

    assert!(acp.listed().await.contains(&theirs), "lists every session");

    let mine = acp.new_session().await;
    acp.prompt(&mine, "hold").await;
    acp.reaches(&mine, "running").await;
    acp.notify("session/cancel", json!({"sessionId": mine}))
        .await;
    assert_eq!(acp.idle(&mine).await["stopReason"], "cancelled");

    other.prompt(&theirs, "go").await;
    other.idle(&theirs).await;
    acp.prompt(&mine, "go").await;
    assert_eq!(acp.idle(&mine).await["stopReason"], "end_turn");
    assert!(acp.agent_said(&mine, "answered"), "hears the agent's reply");

    let before = acp.listed().await;
    let forked = acp.fork(&mine).await;
    assert!(!before.contains(&forked), "the fork is a new session");
    assert!(acp.listed().await.contains(&forked), "the fork is listed");
    acp.prompt(&forked, "go").await;
    assert_eq!(acp.idle(&forked).await["stopReason"], "end_turn");

    let leaked: Vec<&Value> = acp
        .heard
        .iter()
        .filter(|frame| frame.to_string().contains(&theirs))
        .collect();
    assert!(
        leaked.is_empty(),
        "heard another connection's session: {leaked:?}"
    );
}
