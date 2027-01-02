//! A daemon relaying two in-memory servers through a test connector serves their sessions
//! beside its own over one client connection, each request reaching the server whose list
//! holds its session.

use crate::calls::new_session_on;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, ReadHalf, WriteHalf};
use uniji_client::backends::{Connectors, Declared};
use uniji_client::hub::Relays;
use uniji_client::{ChannelLink, Link};
use uniji_config::{BackendKind, Credential};
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    Altered, ConfigOptionsStub, boot_restored, harness, harness_at, relay_daemons_altered,
    session_options_stub_runner,
};
use uniji_daemon::transport::{ByteLines, ByteSink};
use uniji_protocol::{
    initialize::{Implementation, InitializeRequest, InitializeRequestExt},
    method, notification,
    session::NewSessionRequest,
};

const SOON: Duration = Duration::from_secs(5);
const MEMORY: BackendKind = BackendKind::named("memory");

/// What one in-memory server was asked, by method, with its params.
type Served = Arc<Mutex<Vec<(String, Value)>>>;

/// A server that lists `sessions` and answers every other request naming itself.
fn memory_server(name: &'static str, sessions: &[&str], served: Served) -> ChannelLink {
    let (hub_side, server_side) = ChannelLink::pair();
    let rows: Vec<Value> = sessions
        .iter()
        .map(|id| json!({"sessionId": id, "cwd": "/tmp"}))
        .collect();
    tokio::spawn(async move {
        let (mut sink, mut source) = Box::new(server_side).split();
        while let uniji_client::Incoming::Line(line) = source.next_incoming().await {
            let frame: Value = serde_json::from_str(&line).expect("json");
            let method = frame["method"].as_str().unwrap_or_default().to_string();
            let params = frame.get("params").cloned().unwrap_or(Value::Null);
            served.lock().unwrap().push((method.clone(), params));
            let Some(id) = frame.get("id") else { continue };
            let result = match method.as_str() {
                method::INITIALIZE => {
                    json!({"protocolVersion": 1, "capabilities": {}, "servedBy": name})
                }
                method::LIST_SESSIONS => json!({
                    "sessions": rows,
                    "_meta": {"sh.uniji/sessionList": {"seq": 1}},
                }),
                method::FORK => json!({"sessionId": format!("{name}-forked"), "servedBy": name}),
                _ => json!({"servedBy": name}),
            };
            let answer = json!({"jsonrpc": "2.0", "id": id, "result": result});
            if sink.send_line(&answer.to_string()).await.is_err() {
                return;
            }
        }
    });
    hub_side
}

fn declared(id: &str) -> Declared {
    Declared {
        id: id.into(),
        backend: serde_json::from_value(json!({"kind": "memory", "address": id}))
            .expect("a server table"),
        credential: Credential::default(),
    }
}

/// Relays `servers` by id, each listing its sessions; returns what each was asked.
fn relay(state: &SharedState, servers: &[(&'static str, &[&str])]) -> HashMap<String, Served> {
    let mut served = HashMap::new();
    let mut held = HashMap::new();
    for (name, sessions) in servers {
        let log = Served::default();
        served.insert((*name).to_string(), log.clone());
        held.insert(
            (*name).to_string(),
            (
                *name,
                sessions
                    .iter()
                    .map(|id| (*id).to_string())
                    .collect::<Vec<_>>(),
                log,
            ),
        );
    }
    let held = Arc::new(held);
    let connectors = Connectors::new().with(MEMORY, move |declared: Declared| {
        let (name, sessions, log) = held[&declared.id.0].clone();
        let sessions: Vec<&str> = sessions.iter().map(String::as_str).collect();
        let link: Box<dyn Link> = Box::new(memory_server(name, &sessions, log));
        async move { Ok(link) }
    });
    let declared = servers.iter().map(|(name, _)| declared(name)).collect();
    assert!(
        state
            .relays
            .relay(Relays::new(Arc::new(connectors), declared))
    );
    served
}

pub(crate) struct Client {
    lines: tokio::io::Lines<BufReader<ReadHalf<DuplexStream>>>,
    write: WriteHalf<DuplexStream>,
    next_id: i64,
}

impl Client {
    pub(crate) async fn to(state: &Arc<SharedState>) -> Self {
        Self::greeted(state).await.0
    }

    /// A client, with what its handshake was answered.
    async fn greeted(state: &Arc<SharedState>) -> (Self, Value) {
        let (client, server) = tokio::io::duplex(1 << 20);
        let (read, write) = tokio::io::split(server);
        tokio::spawn(uniji_daemon::ipc::serve_connection(
            ByteLines::new(read),
            ByteSink(write),
            state.clone(),
        ));
        let (read, write) = tokio::io::split(client);
        let mut connected = Self {
            lines: BufReader::new(read).lines(),
            write,
            next_id: 1,
        };
        let initialize =
            InitializeRequest::uniji_client(Implementation::new("uniji-test", "0.0.0"));
        let answer = connected
            .call(
                method::INITIALIZE,
                serde_json::to_value(initialize).unwrap(),
            )
            .await;
        assert!(answer.get("result").is_some(), "{answer}");
        (connected, answer["result"]["capabilities"]["_meta"].clone())
    }

    async fn send(&mut self, frame: Value) {
        let line = format!("{frame}\n");
        self.write.write_all(line.as_bytes()).await.expect("writes");
    }

    pub(crate) async fn call(&mut self, method: &str, params: Value) -> Value {
        let id = self.ask(method, params).await;
        self.answer(id).await
    }

    /// Sends a request and answers its id, for [`Self::answer`].
    pub(crate) async fn ask(&mut self, method: &str, params: Value) -> i64 {
        let id = self.next_id;
        self.next_id += 1;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
        id
    }

    pub(crate) async fn answer(&mut self, id: i64) -> Value {
        loop {
            let line = tokio::time::timeout(SOON, self.lines.next_line())
                .await
                .expect("the hub answers")
                .expect("reads")
                .expect("the hub did not close");
            let frame: Value = serde_json::from_str(&line).expect("json");
            if frame.get("id") == Some(&json!(id)) {
                return frame;
            }
        }
    }

    /// The params of the next `method` notification.
    pub(crate) async fn heard(&mut self, method: &str) -> Value {
        loop {
            let line = tokio::time::timeout(SOON, self.lines.next_line())
                .await
                .expect("the hub notifies")
                .expect("reads")
                .expect("the hub did not close");
            let mut frame: Value = serde_json::from_str(&line).expect("json");
            if frame["method"] == method {
                return frame["params"].take();
            }
        }
    }

    async fn listed(&mut self) -> Vec<String> {
        let listed = self.call(method::LIST_SESSIONS, json!({})).await;
        listed["result"]["sessions"]
            .as_array()
            .unwrap_or_else(|| panic!("a list; got {listed}"))
            .iter()
            .map(|row| row["sessionId"].as_str().expect("an id").to_string())
            .collect()
    }
}

async fn daemon_with_a_session() -> (Arc<SharedState>, String) {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        session_options_stub_runner("acp", ConfigOptionsStub::new()),
    )]);
    let id = new_session_on(&state, "claude").await;
    (state, id)
}

fn asked(served: &Served, method: &str, session: &str) -> bool {
    served
        .lock()
        .unwrap()
        .iter()
        .any(|(asked, params)| asked == method && params["sessionId"] == session)
}

#[tokio::test]
async fn one_client_lists_the_daemons_sessions_and_every_relayed_servers() {
    let (state, own) = daemon_with_a_session().await;
    relay(
        &state,
        &[("alpha", &["alpha-1", "alpha-2"]), ("beta", &["beta-1"])],
    );
    let mut client = Client::to(&state).await;

    assert_eq!(
        client.listed().await,
        [own.as_str(), "alpha-1", "alpha-2", "beta-1"]
    );
}

/// Every method a hub routes by the session its `sessionId` names, but for a dismissal, which it
/// answers for a server that serves none.
const SESSION_ROUTED: &[&str] = &[
    method::OPEN_SESSION,
    method::PAGE,
    method::PROMPT,
    method::FILE_UPLOAD,
    method::SET_TITLE,
    method::TOOL_CALL_CANCEL,
    method::TERMINAL_CANCEL,
    method::REWIND,
    method::FORK,
    method::CLOSE,
    method::RESUME,
    method::DELETE,
    method::ARCHIVE,
    method::UNARCHIVE,
    method::MARK_READ,
    method::SET_MARK,
    method::SET_PARENT,
    method::DETACH,
    method::DISARM_ARCHIVE,
    method::DIFF,
    method::REFERENCES,
    method::EXPLAIN,
    method::SET_CONFIG_OPTION,
    method::FILE_FETCH,
    method::SESSION_OPTIONS,
];

#[tokio::test]
async fn every_session_routed_request_reaches_the_server_holding_its_session() {
    let (state, own) = daemon_with_a_session().await;
    let served = relay(&state, &[("alpha", &["alpha-1"]), ("beta", &["beta-1"])]);
    let mut client = Client::to(&state).await;
    client.listed().await;

    for method in SESSION_ROUTED {
        for (server, session) in [("alpha", "alpha-1"), ("beta", "beta-1")] {
            let answer = client.call(method, json!({"sessionId": session})).await;
            assert_eq!(answer["result"]["servedBy"], server, "{method}: {answer}");
            assert!(
                asked(&served[server], method, session),
                "{method} on {server}"
            );
        }
    }
    client
        .send(json!({"jsonrpc": "2.0", "method": notification::CANCEL, "params": {"sessionId": "beta-1"}}))
        .await;
    client
        .call(method::MARK_READ, json!({"sessionId": "beta-1"}))
        .await;
    assert!(asked(&served["beta"], notification::CANCEL, "beta-1"));
    assert!(!asked(&served["alpha"], notification::CANCEL, "beta-1"));

    let own_session = client
        .call(method::MARK_READ, json!({"sessionId": own}))
        .await;
    assert!(own_session.get("result").is_some(), "{own_session}");
    assert!(
        own_session["result"].get("servedBy").is_none(),
        "the core answers its own"
    );
    for log in served.values() {
        assert!(
            !asked(log, method::MARK_READ, &own),
            "no relay is asked about the core's"
        );
    }
}

#[tokio::test]
async fn a_session_forked_on_a_relayed_server_routes_to_it() {
    let (state, _own) = daemon_with_a_session().await;
    let served = relay(&state, &[("alpha", &["alpha-1"])]);
    let mut client = Client::to(&state).await;
    client.listed().await;

    let unknown = client
        .call(method::MARK_READ, json!({"sessionId": "alpha-9"}))
        .await;
    assert!(
        unknown.get("error").is_some(),
        "the core refuses what no list holds: {unknown}"
    );

    let forked = client
        .call(method::FORK, json!({"sessionId": "alpha-1"}))
        .await;
    assert_eq!(forked["result"]["sessionId"], "alpha-forked", "{forked}");

    let answer = client
        .call(method::MARK_READ, json!({"sessionId": "alpha-forked"}))
        .await;
    assert_eq!(answer["result"]["servedBy"], "alpha", "{answer}");
    assert!(asked(&served["alpha"], method::MARK_READ, "alpha-forked"));
}

#[tokio::test]
async fn a_second_servers_session_under_a_listed_id_is_left_out() {
    let (state, _own) = daemon_with_a_session().await;
    let served = relay(
        &state,
        &[("alpha", &["shared"]), ("beta", &["shared", "beta-1"])],
    );
    let mut client = Client::to(&state).await;

    let listed = client.listed().await;
    assert_eq!(
        listed.iter().filter(|id| *id == "shared").count(),
        1,
        "{listed:?}"
    );
    assert!(listed.contains(&"beta-1".to_string()), "{listed:?}");

    let answer = client
        .call(method::OPEN_SESSION, json!({"sessionId": "shared"}))
        .await;
    assert_eq!(answer["result"]["servedBy"], "alpha", "{answer}");
    assert!(!asked(&served["beta"], method::OPEN_SESSION, "shared"));
}

const DEVICE_TOKEN: &str = "the-hubs-device-token";

/// Relays `peer`, another daemon, as `desk` over its WebSocket with the hub's device token.
fn relay_daemon(state: &SharedState, peer: &uniji_daemon::testing::WebSocketDaemon) {
    let connectors = Connectors::new().with(BackendKind::UNIJI, uniji_client::backends::uniji);
    let declared = Declared {
        id: "desk".into(),
        backend: serde_json::from_value(
            json!({"kind": "uniji", "address": peer.address(), "relay": true}),
        )
        .expect("a server table"),
        credential: Credential {
            token: Some(DEVICE_TOKEN.to_string()),
            ..Credential::default()
        },
    };
    let relays = Relays::new(Arc::new(connectors), vec![declared])
        .redialling_after(Duration::from_millis(100));
    assert!(state.relays.relay(relays));
}

impl Client {
    /// The next `_sh.uniji/backend/changed` naming `id` and `link`, within `within`.
    async fn backend_moved(&mut self, id: &str, link: &str, within: Duration) -> Value {
        tokio::time::timeout(within, async {
            loop {
                let read = self
                    .lines
                    .next_line()
                    .await
                    .expect("reads")
                    .expect("the hub did not close");
                let frame: Value = serde_json::from_str(&read).expect("json");
                let backend = &frame["params"]["backend"];
                if frame["method"] == notification::BACKEND_CHANGED
                    && backend["id"] == id
                    && backend["link"] == link
                {
                    return backend.clone();
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{id} was never pushed {link}"))
    }
}

#[tokio::test]
async fn the_daemons_session_moves_under_a_relayed_one() {
    let (state, own) = daemon_with_a_session().await;
    let peer = uniji_daemon::testing::WebSocketDaemon::admitting(DEVICE_TOKEN)
        .await
        .expect("the peer serves");
    relay_daemon(&state, &peer);
    let mut client = Client::to(&state).await;
    let request = NewSessionRequest::default().with_adapter("desk/stub".to_string());
    let created = client
        .call(
            method::NEW_SESSION,
            serde_json::to_value(request).expect("encodes"),
        )
        .await;
    let relayed = created["result"]["sessionId"]
        .as_str()
        .unwrap_or_else(|| panic!("the peer starts it; got {created}"));

    let moved = client
        .call(
            method::SET_PARENT,
            json!({"sessionId": own, "parent": relayed}),
        )
        .await;

    assert_eq!(moved["result"], json!({}), "{moved}");
    assert_eq!(
        state.sessions.lock().await[&own].parent.as_deref(),
        Some(relayed)
    );
}

#[tokio::test]
async fn a_session_moved_under_a_relayed_bot_is_listed_there_after_a_restart() {
    let stub = |agent: &str| {
        vec![(
            agent.to_string(),
            session_options_stub_runner("acp", ConfigOptionsStub::new()),
        )]
    };
    let dir = tempfile::tempdir().expect("temp dir");
    let sessions = dir.path().join("sessions");
    std::fs::create_dir(&sessions).expect("a sessions directory");
    let tokens = dir.path().join("relay-tokens.json");
    let (peer, _events) = harness(stub("assistant"));
    let bot = new_session_on(&peer, "assistant").await;
    let relay_bots = |state: &Arc<SharedState>| {
        relay_daemons_altered(
            state,
            &[("desk", None, peer.clone())],
            &tokens,
            Altered::BotRows,
        );
    };
    let own = {
        let (state, _events) = harness_at(sessions.clone(), stub("claude"));
        let own = new_session_on(&state, "claude").await;
        relay_bots(&state);
        let moved = Client::to(&state)
            .await
            .call(method::SET_PARENT, json!({"sessionId": own, "parent": bot}))
            .await;
        assert_eq!(moved["result"], json!({}), "{moved}");
        own
    };

    let (state, _unsettled) = boot_restored(&sessions, stub("claude")).await;
    relay_bots(&state);
    let listed = Client::to(&state)
        .await
        .call(method::LIST_SESSIONS, json!({}))
        .await;

    let row = |id: &str| {
        listed["result"]["sessions"]
            .as_array()
            .and_then(|rows| rows.iter().find(|row| row["sessionId"] == id))
            .unwrap_or_else(|| panic!("{id} is listed; got {listed}"))
    };
    assert!(row(&bot)["_meta"]["sh.uniji/bot"].is_object(), "{listed}");
    assert_eq!(row(&own)["_meta"]["sh.uniji/session"]["parent"], json!(bot));
}

#[tokio::test]
async fn a_daemon_relayed_with_its_device_token_serves_its_sessions_until_the_device_is_revoked() {
    let (state, own) = daemon_with_a_session().await;
    let peer = uniji_daemon::testing::WebSocketDaemon::admitting(DEVICE_TOKEN)
        .await
        .expect("the peer serves");
    relay_daemon(&state, &peer);
    let mut client = Client::to(&state).await;

    let agents = client.call(method::LIST_AGENTS, json!({})).await;
    let relayed: Vec<_> = agents["result"]["agents"]
        .as_array()
        .unwrap_or_else(|| panic!("agents; got {agents}"))
        .iter()
        .filter(|agent| agent["backend"] == "desk")
        .map(|agent| agent["name"].clone())
        .collect();
    assert_eq!(relayed, [json!("desk/stub")], "{agents}");
    let created = client
        .call(
            method::NEW_SESSION,
            serde_json::to_value(
                NewSessionRequest::default().with_adapter("desk/stub".to_string()),
            )
            .expect("encodes"),
        )
        .await;
    let session = created["result"]["sessionId"]
        .as_str()
        .unwrap_or_else(|| panic!("the peer starts it; got {created}"))
        .to_string();
    assert_eq!(client.listed().await, [own, session], "{}", peer.own_id());

    peer.revoke().expect("the device is revoked");
    let down = client
        .backend_moved("desk", "down", Duration::from_secs(15))
        .await;
    assert!(
        down["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("uniji server add")),
        "{down}"
    );
}

/// The ids the handshake lists under `sh.uniji/backends`, and those its own agents name.
fn listed_ids(meta: &Value) -> (Vec<String>, Vec<String>) {
    let ids = |key: &str, member: &str| -> Vec<String> {
        meta[key]
            .as_array()
            .unwrap_or_else(|| panic!("{key}; got {meta}"))
            .iter()
            .map(|entry| entry[member].as_str().expect("an id").to_string())
            .collect()
    };
    let own = ids("sh.uniji/agents", "backend");
    (ids("sh.uniji/backends", "id"), own)
}

#[tokio::test]
async fn a_daemon_lists_itself_suffixed_when_a_declared_server_holds_its_id() {
    let (state, _) = daemon_with_a_session().await;
    let held = state.own_id.clone();
    assert!(state.relays.declare([held.clone()].into()));

    let (_client, meta) = Client::greeted(&state).await;

    let suffixed = format!("{held}-daemon");
    assert_eq!(
        listed_ids(&meta),
        (vec![suffixed.clone()], vec![suffixed]),
        "{meta}"
    );
}

#[tokio::test]
async fn a_daemon_and_a_relayed_server_on_one_host_name_are_listed_under_two_ids() {
    let (state, own) = daemon_with_a_session().await;
    let held: &'static str = state.own_id.clone().leak();
    assert!(state.relays.declare([held.to_string()].into()));
    relay(&state, &[(held, &["far-1"])]);

    let (mut client, meta) = Client::greeted(&state).await;

    assert_eq!(meta["sh.uniji/backends"][1]["link"], "live", "{meta}");
    assert_eq!(client.listed().await, [own, "far-1".to_string()]);
    let suffixed = format!("{held}-daemon");
    let (backends, agents) = listed_ids(&meta);
    assert_eq!(backends, [suffixed.clone(), held.to_string()], "{meta}");
    assert_eq!(agents.first(), Some(&suffixed), "{meta}");
}
