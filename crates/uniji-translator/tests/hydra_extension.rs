//! A daemon relaying hydra through the real translator hands hydra's agents its session tools
//! through the extension, which hydra spawns and which runs each call as the session hydra names.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_cli::tui::{Translator, connectors};
use uniji_client::hub::Relays;
use uniji_config::{Credential, SecretStore, UserConfig};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::relay_callers::RelayCallers;
use uniji_daemon::session_home;
use uniji_daemon::testing::{ConfigOptionsStub, harness, session_options_stub_runner};
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse};

const HANG_GUARD: Duration = Duration::from_secs(60);
const HYDRA_SESSION: &str = "hydra_session_1";
const TITLE: &str = "Named by its agent";
const REASON: &str = "Ready to merge";

struct Killed(std::process::Child);

impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub(crate) async fn eventually<T>(what: &str, mut holds: impl FnMut() -> Option<T>) -> T {
    tokio::time::timeout(HANG_GUARD, async {
        loop {
            if let Some(held) = holds() {
                return held;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"))
}

/// A daemon with a session of its own, relaying a server of `kind` at `address` under the id
/// `kind` and serving the session tools; answers the daemon, its own session, the tools' URL and
/// the token it minted for that server.
pub(crate) async fn relaying(
    kind: &str,
    address: &str,
    token: &str,
    home: &std::path::Path,
) -> (
    Arc<uniji_daemon::state::SharedState>,
    String,
    String,
    String,
) {
    let secrets = SecretStore::at(home.join("secrets.json"));
    let credential = Credential {
        token: Some(token.into()),
        ..Credential::default()
    };
    secrets.set_server(kind, credential).expect("keeps");
    let config = UserConfig::parse(
        &format!("[servers.{kind}]\nkind = \"{kind}\"\naddress = \"{address}\"\nrelay = true\n"),
        &home.join("config.toml"),
    )
    .expect("parses");
    let translator = Translator {
        program: env!("CARGO_BIN_EXE_uniji-translator").into(),
        data_dir: home.join("data"),
        open_within: None,
    };
    let (state, _) = harness(vec![(
        "claude".to_string(),
        session_options_stub_runner("acp", ConfigOptionsStub::new()),
    )]);
    let kinds = uniji_cli::translated::kinds();
    let relays = Relays::read(
        Arc::new(connectors(&translator, &kinds)),
        &config.backends,
        &secrets,
    );
    let tool_callers: Vec<_> = kinds
        .iter()
        .filter_map(|kind| kind.session_tools.map(|caller| (kind.kind(), caller)))
        .collect();
    let tokens_file = home.join("relay-tokens.json");
    let callers = RelayCallers::keep(&tokens_file, relays.declared(), &tool_callers);
    assert!(state.relays.relay(relays));
    assert!(
        state
            .relays
            .serve_tools(callers, state.extensions.session_tokens())
    );

    let socket = home.join("uniji.sock");
    let unix = uniji_daemon::ipc::bind(&socket).expect("binds");
    tokio::spawn(uniji_daemon::ipc::serve_on(unix, state.clone()));
    let held = state.extensions.session_tokens().clone();
    state
        .extensions
        .mount(vec![uniji_cli::mcp_endpoints::session_tools(&socket, held)]);
    let tcp = uniji_daemon::mcp_http::bind_beside("127.0.0.1:0".parse().expect("an address"))
        .await
        .expect("binds");
    let tools = format!("http://{}/mcp/session", tcp.local_addr().expect("bound"));
    tokio::spawn(uniji_daemon::mcp_http::serve_on(tcp, state.clone()));

    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default().with_adapter("claude".to_string())),
        &state,
    )
    .await
    .expect("the adapter starts");
    let own = serde_json::from_value::<NewSessionResponse>(created).expect("decodes");
    let tokens: std::collections::BTreeMap<String, String> =
        serde_json::from_slice(&std::fs::read(&tokens_file).expect("kept")).expect("a token map");
    (
        state,
        own.session_id.to_string(),
        tools,
        tokens[kind].clone(),
    )
}

fn answer_to(hydra: &FakeHydra, id: &str) -> Option<Value> {
    hydra
        .answers()
        .into_iter()
        .find(|answer| answer["id"] == id)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_hydra_session_acts_through_the_extension_and_only_as_itself() {
    let hydra = FakeHydra::start("hydra-token").await;
    hydra.add_session(HYDRA_SESSION);
    hydra.record(
        HYDRA_SESSION,
        json!({"sessionUpdate": "agent_message_chunk",
            "content": {"type": "text", "text": "On it."}}),
    );
    hydra.set_busy(HYDRA_SESSION, true);
    hydra.put_row(json!({
        "sessionId": HYDRA_SESSION, "agentId": "claude-acp", "cwd": "/work", "title": "hydra",
        "status": "warm", "busy": true, "awaitingInput": false, "attachedClients": 0,
        "updatedAt": "2026-10-16T18:01:23.000Z",
    }));
    let home = tempfile::tempdir().expect("a home");
    let (state, own, tools, token) =
        relaying("hydra-acp", &hydra.url, "hydra-token", home.path()).await;

    let _extension = Killed(
        std::process::Command::new(env!("CARGO_BIN_EXE_uniji-translator"))
            .args(["hydra-extension", "--tools", &tools])
            .env("HYDRA_ACP_WS_URL", &hydra.url)
            .env("HYDRA_ACP_TOKEN", "hydra-token")
            .env("UNIJI_RELAY_TOKEN", &token)
            .spawn()
            .expect("the extension starts"),
    );
    let registered = eventually("the extension registers the session tools", || {
        hydra.registered()
    })
    .await;
    for tool in [
        "rename_session",
        "start_session",
        "send_message",
        "request_attention",
    ] {
        assert!(
            registered["tools"]
                .as_array()
                .expect("tools")
                .iter()
                .any(|listed| listed["name"] == tool && listed["inputSchema"].is_object()),
            "{tool} is registered: {registered}"
        );
    }

    let renamed = hydra
        .invoke("rename_session", &json!({"title": TITLE}), HYDRA_SESSION)
        .expect("invoked");
    let answer = eventually("the rename is answered", || answer_to(&hydra, &renamed)).await;
    assert_ne!(answer["result"]["isError"], true, "{answer}");
    assert!(
        hydra
            .patches()
            .iter()
            .any(|(path, patch)| path.ends_with(HYDRA_SESSION) && patch["title"] == TITLE),
        "the calling session is renamed on hydra: {:?}",
        hydra.patches()
    );

    let refused = hydra
        .invoke("rename_session", &json!({"title": TITLE}), &own)
        .expect("invoked");
    let answer = eventually("the refusal is answered", || answer_to(&hydra, &refused)).await;
    assert_eq!(answer["result"]["isError"], true, "{answer}");
    assert!(
        answer.to_string().contains("is not a session of hydra-acp"),
        "a session hydra does not list is refused: {answer}"
    );

    let asked = json!({"reason": REASON});
    let asked = hydra
        .invoke("request_attention", &asked, HYDRA_SESSION)
        .expect("invoked");
    let answer = eventually("the request is answered", || answer_to(&hydra, &asked)).await;
    assert_ne!(answer["result"]["isError"], true, "{answer}");
    let row = session_home::row(&state, &HYDRA_SESSION.to_string())
        .await
        .expect("listed in time")
        .expect("listed");
    assert_eq!(row.uniji.needs_user.as_deref(), Some(REASON));
}
