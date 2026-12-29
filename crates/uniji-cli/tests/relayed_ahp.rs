//! A daemon relaying an AHP host serves its sessions beside its own, through the translator
//! the public build links, against the translator's test host on a loopback WebSocket.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader, DuplexStream};
use tokio::io::{Lines, ReadHalf, WriteHalf};
use tokio::net::UnixStream;
use uniji_ahp::testing::FakeHost;
use uniji_cli::server_kind::ServerKind;
use uniji_cli::session;
use uniji_cli::tui::{Translator, connectors};
use uniji_client::hub::Relays;
use uniji_config::{Credential, SecretStore, UserConfig};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{ConfigOptionsStub, harness, session_options_stub_runner};
use uniji_daemon::transport::{ByteLines, ByteSink};
use uniji_protocol::initialize::{Implementation, InitializeRequest, InitializeRequestExt as _};
use uniji_protocol::method;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse};

const HANG_GUARD: Duration = Duration::from_secs(30);
const TOKEN: &str = "host-token";
const SESSION: &str = "ahp-session:/s";
const CHAT: &str = "ahp-chat:/s/main";
const PROMPT: &str = "Reply with exactly the word: ready";

pub(crate) struct Client {
    lines: Lines<BufReader<ReadHalf<DuplexStream>>>,
    write: WriteHalf<DuplexStream>,
    next_id: i64,
    pub(crate) accepted: Value,
}

impl Client {
    pub(crate) async fn to(state: &Arc<SharedState>) -> Self {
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
            accepted: Value::Null,
        };
        let initialize =
            InitializeRequest::uniji_client(Implementation::new("relayed-ahp-test", "0.0.0"));
        connected.accepted = connected.call(method::INITIALIZE, json!(initialize)).await;
        connected
    }

    async fn send(&mut self, method: &str, params: Value) -> i64 {
        let id = self.next_id;
        self.next_id += 1;
        let frame = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        self.write
            .write_all(format!("{frame}\n").as_bytes())
            .await
            .expect("writes");
        id
    }

    pub(crate) async fn call(&mut self, method: &str, params: Value) -> Value {
        let id = self.send(method, params).await;
        tokio::time::timeout(HANG_GUARD, async {
            loop {
                let line = self.lines.next_line().await.expect("reads").expect("open");
                let frame: Value = serde_json::from_str(&line).expect("json");
                if frame["id"] == id && frame.get("method").is_none() {
                    return frame;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{method} went unanswered"))
    }

    /// The next notification of `method`.
    pub(crate) async fn heard(&mut self, method: &str) -> Value {
        tokio::time::timeout(HANG_GUARD, async {
            loop {
                let line = self.lines.next_line().await.expect("reads").expect("open");
                let frame: Value = serde_json::from_str(&line).expect("json");
                if frame["method"] == method {
                    return frame["params"].clone();
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no {method} was sent"))
    }

    fn links(&self) -> Vec<(String, String, String)> {
        self.accepted
            .pointer("/result/capabilities/_meta/sh.uniji~1backends")
            .and_then(Value::as_array)
            .unwrap_or_else(|| panic!("no backends: {}", self.accepted))
            .iter()
            .map(|backend| {
                let text = |key: &str| backend[key].as_str().unwrap_or_default().to_string();
                (text("id"), text("kind"), text("link"))
            })
            .collect()
    }
}

pub(crate) fn host() -> FakeHost {
    let chat = json!({
        "resource": CHAT, "title": "Main", "status": 1, "modifiedAt": "2026-12-11T10:00:00Z",
        "turns": [], "activeTurn": null,
    });
    FakeHost::speaking("1.1.0")
        .with_session_pages(vec![vec![json!({
            "resource": SESSION, "provider": "copilot", "title": "Work", "status": 1,
            "createdAt": "2026-12-01T09:00:00Z", "modifiedAt": "2026-12-11T10:00:00Z",
            "workingDirectories": ["file:///Users/someone/work"],
        })]])
        .with_snapshot(
            SESSION,
            json!({
                "provider": "copilot", "title": "Work", "status": 1, "lifecycle": "ready",
                "activeClients": [],
                "chats": [{ "resource": CHAT, "title": "Main", "status": 1,
                            "modifiedAt": "2026-12-11T10:00:00Z" }],
                "defaultChat": CHAT,
            }),
        )
        .with_snapshot(CHAT, chat)
}

/// A daemon with a session of its own, relaying the host at `url` as `desk`, with `token`
/// kept in its `secrets.json`.
async fn relaying(url: &str, token: &str, home: &std::path::Path) -> (Arc<SharedState>, String) {
    let credential = Credential {
        token: Some(token.into()),
        ..Credential::default()
    };
    relaying_with(url, credential, home).await
}

async fn relaying_with(
    url: &str,
    credential: Credential,
    home: &std::path::Path,
) -> (Arc<SharedState>, String) {
    let secrets = SecretStore::at(home.join("secrets.json"));
    secrets.set_server("desk", credential).expect("keeps");
    let config = format!("[servers.desk]\nkind = \"ahp\"\naddress = \"{url}\"\nrelay = true\n");
    let config = UserConfig::parse(&config, &home.join("config.toml")).expect("parses");
    let translator = Translator {
        program: home.join("no-translator"),
        data_dir: home.join("data"),
        open_within: None,
    };
    let (state, _) = harness(vec![(
        "claude".to_string(),
        session_options_stub_runner("acp", ConfigOptionsStub::new()),
    )]);
    let relays = Relays::read(
        Arc::new(connectors(&translator, &[ServerKind::ahp()])),
        &config.backends,
        &secrets,
    );
    assert!(state.relays.relay(relays));
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default().with_adapter("claude".to_string())),
        &state,
    )
    .await
    .expect("the adapter starts");
    let own = serde_json::from_value::<NewSessionResponse>(created).expect("decodes");
    (state, own.session_id.to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_relays_an_ahp_host_beside_its_own_sessions_and_prompts_one() {
    let host = host();
    let url = host.listen(TOKEN).await.expect("listens");
    let home = tempfile::tempdir().expect("a home");
    let (state, own) = relaying(&url, TOKEN, home.path()).await;
    let mut client = Client::to(&state).await;
    let links = client.links();
    assert!(
        links.contains(&("desk".into(), "ahp".into(), "live".into())),
        "{links:?}"
    );

    let listed = client.call(method::LIST_SESSIONS, json!({})).await;
    let ids: Vec<&str> = listed["result"]["sessions"]
        .as_array()
        .unwrap_or_else(|| panic!("no rows: {listed}"))
        .iter()
        .filter_map(|row| row["sessionId"].as_str())
        .collect();
    assert!(ids.contains(&own.as_str()), "{ids:?}");
    let relayed = ids
        .iter()
        .find(|id| **id != own)
        .unwrap_or_else(|| panic!("no relayed row: {ids:?}"))
        .to_string();

    let opened = client
        .call(method::RESUME, json!({"sessionId": relayed}))
        .await;
    assert!(opened.get("result").is_some(), "{opened}");
    client
        .send(
            method::PROMPT,
            json!({"sessionId": relayed, "prompt": [{"type": "text", "text": PROMPT}]}),
        )
        .await;
    let started = host
        .dispatched("chat/turnStarted")
        .await
        .expect("the host hears the prompt");
    assert_eq!(started["action"]["message"]["text"], PROMPT);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_ahp_host_refusing_its_token_is_down() {
    let host = host();
    let url = host.listen(TOKEN).await.expect("listens");
    let home = tempfile::tempdir().expect("a home");
    let (state, _) = relaying(&url, "wrong", home.path()).await;
    let client = Client::to(&state).await;
    let desk = client
        .accepted
        .pointer("/result/capabilities/_meta/sh.uniji~1backends")
        .and_then(Value::as_array)
        .and_then(|backends| backends.iter().find(|backend| backend["id"] == "desk"))
        .cloned()
        .unwrap_or_else(|| panic!("no desk: {}", client.accepted));
    assert_eq!(desk["link"], "down", "{desk}");
    assert!(
        desk["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("401")),
        "{desk}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_ahp_host_is_signed_in_with_the_credentials_resource_token() {
    let host = host()
        .with_agents(json!([{
            "provider": "copilotcli", "displayName": "Copilot", "description": "", "models": [],
            "protectedResources": [{ "resource": "https://api.github.com" }]
        }]))
        .accepting_token("ghp_agent");
    let url = host.listen(TOKEN).await.expect("listens");
    let home = tempfile::tempdir().expect("a home");
    let credential = Credential {
        token: Some(TOKEN.into()),
        fields: [("resource-token".to_string(), json!("ghp_agent"))].into(),
        ..Credential::default()
    };

    let (state, _) = relaying_with(&url, credential, home.path()).await;
    let client = Client::to(&state).await;

    assert!(
        client
            .links()
            .contains(&("desk".into(), "ahp".into(), "live".into())),
    );
    let sent = host.requests("authenticate");
    assert_eq!(sent.len(), 1, "{sent:#?}");
    assert_eq!(sent[0]["resource"], "https://api.github.com");
    assert_eq!(sent[0]["token"], "ghp_agent");
}

fn host_with_a_reply() -> FakeHost {
    let finished = json!([{
        "id": "t1", "message": { "text": PROMPT, "origin": { "kind": "user" } },
        "state": "complete",
        "responseParts": [{ "kind": "markdown", "id": "m1", "content": "ready" }]
    }]);
    let chat = json!({
        "resource": CHAT, "title": "Main", "status": 1, "modifiedAt": "2026-12-11T10:00:00Z",
        "turns": finished, "activeTurn": null,
    });
    host()
        .with_agents(json!([{
            "provider": "copilot", "displayName": "Copilot", "description": "", "models": [],
            "capabilities": { "multipleChats": { "fork": true } },
        }]))
        .with_snapshot(CHAT, chat)
        .confirming()
}

/// The relaying daemon on a socket, which each CLI verb reaches on a connection of its own.
async fn served(host: &FakeHost, home: &std::path::Path) -> PathBuf {
    let url = host.listen(TOKEN).await.expect("listens");
    let (state, _) = relaying(&url, TOKEN, home).await;
    let socket = home.join("uniji.sock");
    tokio::spawn(uniji_daemon::ipc::serve(socket.clone(), state));
    for _ in 0..100 {
        if UnixStream::connect(&socket).await.is_ok() {
            return socket;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the daemon did not bind {}", socket.display());
}

#[tokio::test(flavor = "multi_thread")]
async fn session_tail_reads_a_relayed_sessions_reply() {
    let host = host_with_a_reply();
    let home = tempfile::tempdir().expect("a home");
    let socket = served(&host, home.path()).await;

    let (mut out, mut note) = (Vec::new(), Vec::new());
    session::tail(&socket, SESSION, None, false, &mut out, &mut note)
        .await
        .expect("the relayed session is reached");

    assert_eq!(String::from_utf8_lossy(&out), "ready\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn session_cancel_reaches_a_relayed_session() {
    let running = json!({
        "id": "t2", "startedAt": "2026-12-11T10:00:01Z",
        "message": { "text": "Think aloud", "origin": { "kind": "user" } },
        "responsePartIds": [], "responseParts": [],
    });
    let host = host_with_a_reply().with_snapshot(
        CHAT,
        json!({
            "resource": CHAT, "title": "Main", "status": 1,
            "modifiedAt": "2026-12-11T10:00:00Z", "turns": [], "activeTurn": running,
        }),
    );
    let home = tempfile::tempdir().expect("a home");
    let socket = served(&host, home.path()).await;

    session::cancel(&socket, SESSION)
        .await
        .expect("the relayed session is reached");

    let cancelled = host
        .dispatched("chat/turnCancelled")
        .await
        .expect("the host hears the cancel");
    assert_eq!(cancelled["channel"], CHAT);
    assert_eq!(cancelled["action"]["turnId"], "t2");
}

#[tokio::test(flavor = "multi_thread")]
async fn session_fork_forks_a_relayed_session() {
    let host = host_with_a_reply();
    let home = tempfile::tempdir().expect("a home");
    let socket = served(&host, home.path()).await;

    let mut out = Vec::new();
    session::fork(&socket, SESSION, true, &mut out)
        .await
        .expect("the relayed session is reached");

    let created = host.requests("createChat");
    assert_eq!(created.len(), 1, "{created:#?}");
    assert_eq!(created[0]["source"]["kind"], "fork");
}
