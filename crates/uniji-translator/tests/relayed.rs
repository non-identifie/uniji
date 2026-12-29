//! A daemon whose configuration relays a server of every translated kind serves their sessions
//! beside its own, each through the real translator against its test upstream.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader, DuplexStream};
use tokio::io::{Lines, ReadHalf, WriteHalf};
use uniji_cli::tui::{Translator, connectors};
use uniji_client::hub::Relays;
use uniji_config::{Credential, SecretStore, UserConfig};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{ConfigOptionsStub, harness, session_options_stub_runner};
use uniji_daemon::transport::{ByteLines, ByteSink};
use uniji_hermes::testing::FakeHermes;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_opencode::testing::FakeOpenCode;
use uniji_paseo::testing::FakePaseo;
use uniji_protocol::initialize::{Implementation, InitializeRequest, InitializeRequestExt as _};
use uniji_protocol::method;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse};

const HANG_GUARD: Duration = Duration::from_secs(60);
const PASEO_TAPE: &str = include_str!("../../uniji-probe/tests/fixtures/paseo-0.17.6.wire.jsonl");
const HERMES_TAPE: &str = include_str!("../../uniji-hermes/tests/fixtures/recorded.tape.jsonl");
const OPENCODE_SESSIONS: &str = include_str!("../../uniji-opencode/tests/fixtures/sessions.json");

const PROMPT: &str = "Reply with exactly the word: ready";
const HYDRA_SESSION: &str = "hydra_session_1";
const HERMES_SESSION: &str = "20260101_020000_69949b";
const OPENCODE_SESSION: &str = "ses_01JCAAAAAAAAAAAAAAAAAAAAAA";
/// The one agent the Paseo recording lists, from its second connection on.
const PASEO_SESSION: &str = "c5796254-9104-4d47-9387-60d5cb6c6315";

pub(crate) struct Client {
    lines: Lines<BufReader<ReadHalf<DuplexStream>>>,
    write: WriteHalf<DuplexStream>,
    next_id: i64,
    accepted: Value,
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
            InitializeRequest::uniji_client(Implementation::new("relayed-test", "0.0.0"));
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
        tokio::time::timeout(HANG_GUARD, self.answer_to(id))
            .await
            .unwrap_or_else(|_| panic!("{method} went unanswered"))
    }

    pub(crate) async fn listed(&mut self) -> Vec<String> {
        let listed = self.call(method::LIST_SESSIONS, json!({})).await;
        listed["result"]["sessions"]
            .as_array()
            .unwrap_or_else(|| panic!("no rows: {listed}"))
            .iter()
            .map(|row| row["sessionId"].as_str().expect("an id").to_string())
            .collect()
    }

    /// Opens `session`, then prompts it without waiting for the turn.
    pub(crate) async fn prompt(&mut self, session: &str) -> i64 {
        let opened = self
            .call(method::RESUME, json!({"sessionId": session}))
            .await;
        assert!(opened.get("result").is_some(), "{session}: {opened}");
        self.send(
            method::PROMPT,
            json!({"sessionId": session, "prompt": [{"type": "text", "text": PROMPT}]}),
        )
        .await
    }

    pub(crate) async fn answer_to(&mut self, id: i64) -> Value {
        loop {
            let frame = self.next_frame().await;
            if frame["id"] == id && frame.get("method").is_none() {
                return frame;
            }
        }
    }

    pub(crate) async fn next_frame(&mut self) -> Value {
        let line = self.lines.next_line().await.expect("reads").expect("open");
        serde_json::from_str(&line).expect("json")
    }

    fn backends(&self) -> &[Value] {
        self.accepted
            .pointer("/result/capabilities/_meta/sh.uniji~1backends")
            .and_then(Value::as_array)
            .unwrap_or_else(|| panic!("no backends: {}", self.accepted))
    }

    /// The entry `id` is listed under when the handshake is answered.
    pub(crate) fn backend(&self, id: &str) -> Value {
        let found = self.backends().iter().find(|backend| backend["id"] == id);
        found.unwrap_or_else(|| panic!("no {id}")).clone()
    }

    fn links(&self) -> Vec<(String, String)> {
        self.backends()
            .iter()
            .map(|backend| {
                let text = |key: &str| backend[key].as_str().expect("text").to_string();
                (text("id"), text("link"))
            })
            .collect()
    }
}

struct Upstreams {
    paseo: FakePaseo,
    hydra: FakeHydra,
    hermes: FakeHermes,
    opencode: FakeOpenCode,
}

impl Upstreams {
    async fn start() -> Self {
        let hydra = FakeHydra::start("hydra-token").await;
        hydra.add_session(HYDRA_SESSION);
        hydra.put_row(json!({
            "sessionId": HYDRA_SESSION, "agentId": "claude-acp", "cwd": "/work", "title": "hydra",
            "status": "warm", "busy": false, "awaitingInput": false, "attachedClients": 0,
            "updatedAt": "2026-10-16T18:01:23.000Z",
        }));
        let hermes = FakeHermes::start("operator", "hermes-password").await;
        hermes.play(HERMES_TAPE);
        let opencode = FakeOpenCode::start("opencode-token").await;
        let sessions: Value = serde_json::from_str(OPENCODE_SESSIONS).expect("json");
        opencode.set_pages(serde_json::from_value(sessions["pages"].clone()).expect("pages"));
        Self {
            paseo: FakePaseo::start_playing(PASEO_TAPE).await,
            hydra,
            hermes,
            opencode,
        }
    }

    fn config(&self) -> String {
        let server = |id: &str, kind: &str, address: &str| {
            format!("[servers.{id}]\nkind = \"{kind}\"\naddress = \"{address}\"\nrelay = true\n")
        };
        [
            server("paseo", "paseo", &self.paseo.url),
            server("hydra", "hydra-acp", &self.hydra.url),
            server("hermes", "hermes", &self.hermes.url()),
            "[servers.hermes.hermes]\nusername = \"operator\"\n".to_string(),
            server("opencode", "opencode", &self.opencode.url()),
        ]
        .concat()
    }
}

fn secret(token: Option<&str>, password: Option<&str>) -> Credential {
    Credential {
        token: token.map(Into::into),
        password: password.map(Into::into),
        ..Credential::default()
    }
}

/// A daemon with a session of its own, relaying what `upstreams` declares.
async fn relaying(upstreams: &Upstreams, home: &std::path::Path) -> (Arc<SharedState>, String) {
    let secrets = SecretStore::at(home.join("secrets.json"));
    for (id, credential) in [
        ("paseo", Credential::default()),
        ("hydra", secret(Some("hydra-token"), None)),
        ("hermes", secret(None, Some("hermes-password"))),
        ("opencode", secret(Some("opencode-token"), None)),
    ] {
        secrets.set_server(id, credential).expect("keeps");
    }
    let config = UserConfig::parse(&upstreams.config(), &home.join("config.toml")).expect("parses");
    let translator = Translator {
        program: env!("CARGO_BIN_EXE_uniji-translator").into(),
        data_dir: home.join("data"),
        open_within: None,
    };
    let (state, _) = harness(vec![(
        "claude".to_string(),
        session_options_stub_runner("acp", ConfigOptionsStub::new()),
    )]);
    let relays = Relays::read(
        Arc::new(connectors(&translator, &uniji_cli::translated::kinds())),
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

async fn eventually(what: &str, mut holds: impl FnMut() -> bool) {
    tokio::time::timeout(HANG_GUARD, async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_relays_every_closed_kind_beside_its_own_sessions() {
    let upstreams = Upstreams::start().await;
    let home = tempfile::tempdir().expect("a home");
    let (state, own) = relaying(&upstreams, home.path()).await;
    let mut first = Client::to(&state).await;
    let links = first.links();
    assert_eq!(links.len(), 5, "{links:?}");
    assert!(links.iter().all(|(_, link)| link == "live"), "{links:?}");
    first.listed().await;

    let mut client = Client::to(&state).await;
    let listed = client.listed().await;
    for session in [
        own.as_str(),
        PASEO_SESSION,
        HYDRA_SESSION,
        HERMES_SESSION,
        OPENCODE_SESSION,
    ] {
        assert!(
            listed.iter().any(|id| id == session),
            "{session}: {listed:?}"
        );
    }

    client.prompt(HYDRA_SESSION).await;
    eventually("hydra hears its prompt", || {
        json!(upstreams.hydra.prompts())
            .to_string()
            .contains(PROMPT)
    })
    .await;
    client.prompt(HERMES_SESSION).await;
    eventually("Hermes hears its prompt", || {
        json!(upstreams.hermes.requests())
            .to_string()
            .contains(PROMPT)
    })
    .await;
    client.prompt(OPENCODE_SESSION).await;
    eventually("OpenCode hears its prompt", || {
        let heard = upstreams.opencode.prompts();
        heard
            .iter()
            .any(|(id, body)| id == OPENCODE_SESSION && body.to_string().contains(PROMPT))
    })
    .await;
    let prompted = client.prompt(PASEO_SESSION).await;
    let answer = tokio::time::timeout(HANG_GUARD, client.answer_to(prompted))
        .await
        .expect("Paseo answers its prompt");
    assert!(answer.get("result").is_some(), "{answer}");
}

/// The icon `agent` is advertised with.
fn icon(accepted: &Value, agent: &str) -> String {
    accepted
        .pointer("/result/capabilities/_meta/sh.uniji~1agents")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .find(|advertised| advertised["name"] == agent)
        .and_then(|advertised| advertised.pointer("/icons/0/src"))
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("{agent} has no icon: {accepted}"))
        .to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_agents_icon_loads_by_naming_the_agent() {
    const READS: usize = 16;
    let upstreams = Upstreams::start().await;
    for _ in 0..READS {
        upstreams.hermes.answer_next(
            "profiles.list",
            Ok(json!({"profiles": [{
                "name": "default", "is_default": true, "display_name": "", "has_avatar": true,
            }]})),
        );
        upstreams.hermes.answer_next(
            "profiles.get_asset",
            Ok(json!({
                "found": true, "mime": "image/png", "data": "data:image/png;base64,iVBOR",
            })),
        );
    }
    let home = tempfile::tempdir().expect("a home");
    let (state, _) = relaying(&upstreams, home.path()).await;
    let mut client = Client::to(&state).await;
    let uri = icon(&client.accepted, "hermes/hermes");

    let named = json!({"uri": uri, "agent": "hermes/hermes"});
    let fetched = client.call(method::FILE_FETCH, named).await;
    assert_eq!(fetched["result"]["blob"], "iVBOR", "{fetched}");
    assert_eq!(fetched["result"]["mimeType"], "image/png");

    let unnamed = client.call(method::FILE_FETCH, json!({"uri": uri})).await;
    assert_eq!(unnamed["error"]["code"], -32002, "{unnamed}");
}

#[tokio::test(flavor = "multi_thread")]
async fn two_clients_are_two_clients_to_a_relayed_paseo_each_keeping_its_own_attachments() {
    let upstreams = Upstreams::start().await;
    let home = tempfile::tempdir().expect("a home");
    let (state, _) = relaying(&upstreams, home.path()).await;

    let _clients = (Client::to(&state).await, Client::to(&state).await);

    let presented: BTreeSet<String> = upstreams
        .paseo
        .hellos
        .lock()
        .unwrap()
        .iter()
        .map(|hello| hello["clientId"].as_str().expect("an id").to_string())
        .collect();
    assert_eq!(presented.len(), 2, "{presented:?}");
    let kept = std::fs::read_dir(home.path().join("data").join("paseo"))
        .expect("the kept directories")
        .filter(|entry| entry.as_ref().expect("reads").path().is_dir())
        .count();
    assert_eq!(kept, 2);
}
