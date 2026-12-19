//! A daemon relaying two in-memory servers through a test connector serves their sessions
//! beside its own over one client connection, each request reaching the server whose list
//! holds its session.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, ReadHalf, WriteHalf};
use uniji_client::backends::{Connectors, Declared};
use uniji_client::hub::Relays;
use uniji_client::{ChannelLink, Link};
use uniji_config::{BackendKind, Credential};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{ConfigOptionsStub, harness, session_options_stub_runner};
use uniji_daemon::transport::{ByteLines, ByteSink};
use uniji_protocol::{
    initialize::{Implementation, InitializeRequest, InitializeRequestExt},
    method, notification,
    request::ClientRequest,
    session::{NewSessionRequest, NewSessionResponse},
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

struct Client {
    lines: tokio::io::Lines<BufReader<ReadHalf<DuplexStream>>>,
    write: WriteHalf<DuplexStream>,
    next_id: i64,
}

impl Client {
    async fn to(state: &Arc<SharedState>) -> Self {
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
        connected
    }

    async fn send(&mut self, frame: Value) {
        let line = format!("{frame}\n");
        self.write.write_all(line.as_bytes()).await.expect("writes");
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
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
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default().with_adapter("claude".to_string())),
        &state,
    )
    .await
    .expect("the adapter starts");
    let id = serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string();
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

/// Every method a hub routes by the session its `sessionId` names.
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
