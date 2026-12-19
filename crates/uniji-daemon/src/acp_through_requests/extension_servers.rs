use std::path::PathBuf;
use std::sync::Arc;

use crate::proxy::TraceLog;
use crate::state::SharedState;
use crate::testing::harness;

fn stub_token(servers: &[agent_client_protocol::v1::schema::McpServer]) -> String {
    let server = stdio_named(servers, "stub");
    assert_eq!(server.command, PathBuf::from("/tmp/uniji-extension.sock"));
    server.args[0].clone()
}

fn session_token(servers: &[agent_client_protocol::v1::schema::McpServer]) -> String {
    let server = stdio_named(servers, "uniji");
    assert_eq!(server.args, ["session-mcp"]);
    server
        .env
        .iter()
        .find(|variable| variable.name == uniji_server::SESSION_TOKEN_ENV)
        .expect("carries its token")
        .value
        .clone()
}

fn stdio_named<'a>(
    servers: &'a [agent_client_protocol::v1::schema::McpServer],
    name: &str,
) -> &'a agent_client_protocol::v1::schema::McpServerStdio {
    servers
        .iter()
        .find_map(|server| match server {
            agent_client_protocol::v1::schema::McpServer::Stdio(stdio) if stdio.name == name => {
                Some(stdio)
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no {name} server in {servers:?}"))
}

async fn fork_of(state: &Arc<SharedState>, session_id: &str) -> String {
    let forked = crate::ipc::handle_request(
        uniji_protocol::request::ClientRequest::Fork(
            uniji_protocol::session::ForkSessionRequest::new(session_id.to_string()),
        ),
        state,
    )
    .await
    .expect("forks");
    serde_json::from_value::<uniji_protocol::session::ForkSessionResponse>(forked)
        .expect("decodes")
        .session_id
        .to_string()
}

/// A close, a resume, and the prompt that binds the session again.
fn rebound(session_id: &str) -> [uniji_protocol::request::ClientRequest; 3] {
    use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
    [
        uniji_protocol::request::ClientRequest::Close(
            uniji_protocol::session::CloseSessionRequest::new(session_id.to_string()),
        ),
        uniji_protocol::request::ClientRequest::Resume(
            uniji_protocol::session::ResumeSessionRequest {
                system_prompt: None,
                mcp_servers: None,
                additional_directories: None,
                session_id: session_id.to_string(),
                replay_from: None,
                config_options: Vec::new(),
            },
        ),
        uniji_protocol::request::ClientRequest::Prompt(PromptRequest::text(session_id, "go")),
    ]
}

#[tokio::test]
async fn every_session_request_carries_the_extension_servers() {
    let forks = crate::testing::ForkLog::new();
    let loads = crate::testing::LoadLog::new();
    let (state, _events) = harness(vec![
        (
            "forker".to_string(),
            crate::testing::forking_stub_runner(
                "acp",
                crate::testing::cut_reader_packages()[1].clone(),
                forks.clone(),
            ),
        ),
        (
            "loader".to_string(),
            crate::testing::loadable_stub_runner("load", loads.clone(), TraceLog::new()),
        ),
    ]);
    let stub = Arc::new(crate::extension::stub::StubExtension::default());
    state.extensions.link(vec![stub.clone()]);
    state
        .extensions
        .serve_at(PathBuf::from("/tmp/uniji-extension.sock"));
    let new_on = async |adapter: &str| {
        let created = crate::ipc::handle_request(
            uniji_protocol::request::ClientRequest::NewSession(
                uniji_protocol::session::NewSessionRequest {
                    ..uniji_protocol::session::NewSessionRequest::default()
                }
                .with_adapter(adapter.to_string()),
            ),
            &state,
        )
        .await
        .expect("the adapter starts");
        serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string()
    };

    let created = new_on("forker").await;
    let forked = fork_of(&state, &created).await;

    let loaded = new_on("loader").await;
    for request in rebound(&loaded) {
        crate::ipc::handle_request(request, &state)
            .await
            .expect("answered");
    }

    let opened = forks.servers();
    assert_eq!(opened.len(), 2, "{opened:?}");
    let loads = loads.servers();
    assert_eq!(loads.len(), 1, "{loads:?}");
    let tokens = [
        stub_token(&opened[0]),
        stub_token(&opened[1]),
        stub_token(&loads[0]),
    ];
    assert_ne!(tokens[0], tokens[1]);
    assert_ne!(tokens[1], tokens[2]);
    assert_eq!(stub.session_of(&tokens[0]), Some(created.clone()));
    assert_eq!(stub.session_of(&tokens[1]), Some(forked.clone()));
    assert_eq!(stub.session_of(&tokens[2]), Some(loaded.clone()));
    let session_tokens = state.extensions.session_tokens();
    assert_eq!(
        session_tokens.session(&session_token(&opened[0])),
        Some(created)
    );
    assert_eq!(
        session_tokens.session(&session_token(&opened[1])),
        Some(forked)
    );
    assert_eq!(
        session_tokens.session(&session_token(&loads[0])),
        Some(loaded.clone()),
        "the load's token is the later bind's, and outlives the close before it"
    );
    assert!(
        stub.calls().contains(&format!("closed {loaded}")),
        "{:?}",
        stub.calls()
    );
}

async fn servers_across_binds(off: &str, http: bool) -> Vec<Vec<(String, bool)>> {
    let forks = crate::testing::ForkLog::new();
    let loads = if http {
        crate::testing::LoadLog::taking_http_servers()
    } else {
        crate::testing::LoadLog::new()
    };
    let (state, _events) = harness(vec![
        (
            "forker".to_string(),
            crate::testing::forking_stub_runner(
                "acp",
                crate::testing::cut_reader_packages()[1].clone(),
                forks.clone(),
            ),
        ),
        (
            "loader".to_string(),
            crate::testing::loadable_stub_runner("load", loads.clone(), TraceLog::new()),
        ),
    ]);
    state
        .extensions
        .turn_off(std::collections::BTreeSet::from([off.to_string()]));
    state.extensions.link(vec![Arc::new(
        crate::extension::stub::StubExtension::serving("other"),
    )]);
    state
        .extensions
        .serve_at(PathBuf::from("/tmp/uniji-extension.sock"));
    state.extensions.mount(vec![crate::mcp_http::HttpMount {
        server: crate::extension::SESSION_SERVER,
        path: crate::extension::SESSION_PATH,
        tokens: state.extensions.session_tokens().clone(),
        open: Arc::new(|_| Box::pin(async { anyhow::bail!("not reached") })),
    }]);
    state
        .extensions
        .serve_http_at("http://127.0.0.1:8450".to_string());
    let new_on = async |adapter: &str| {
        let created = crate::ipc::handle_request(
            uniji_protocol::request::ClientRequest::NewSession(
                uniji_protocol::session::NewSessionRequest::default()
                    .with_adapter(adapter.to_string()),
            ),
            &state,
        )
        .await
        .expect("the adapter starts");
        serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string()
    };
    let created = new_on("forker").await;
    fork_of(&state, &created).await;
    let loaded = new_on("loader").await;
    for request in rebound(&loaded) {
        crate::ipc::handle_request(request, &state)
            .await
            .expect("answered");
    }
    let bound = state
        .extensions
        .bound_session_servers(&loaded, "loader", http);
    forks
        .servers()
        .into_iter()
        .chain(loads.servers())
        .chain([bound])
        .map(|servers| {
            servers
                .into_iter()
                .map(|server| match server {
                    agent_client_protocol::v1::schema::McpServer::Http(server) => {
                        (server.name, true)
                    }
                    agent_client_protocol::v1::schema::McpServer::Stdio(server) => {
                        (server.name, false)
                    }
                    other => panic!("unexpected {other:?}"),
                })
                .collect()
        })
        .collect()
}

#[tokio::test]
async fn a_server_turned_off_is_in_no_session_request_or_bind() {
    for http in [false, true] {
        for (off, left) in [("uniji", "other"), ("other", "uniji")] {
            let handed = servers_across_binds(off, http).await;
            assert_eq!(handed.len(), 4, "new, fork, load and a bind: {handed:?}");
            assert!(
                handed
                    .iter()
                    .all(|servers| matches!(&servers[..], [(name, _)] if name == left)),
                "{off} off, http {http}: {handed:?}"
            );
            // The forker takes no HTTP, and the stub offers none.
            let over_http: Vec<bool> = handed.iter().map(|servers| servers[0].1).collect();
            let endpoint = http && left == "uniji";
            assert_eq!(
                over_http,
                [false, false, endpoint, endpoint],
                "{off} off, http {http}: {handed:?}"
            );
        }
    }
}

fn http_named<'a>(
    servers: &'a [agent_client_protocol::v1::schema::McpServer],
    name: &str,
) -> &'a agent_client_protocol::v1::schema::McpServerHttp {
    servers
        .iter()
        .find_map(|server| match server {
            agent_client_protocol::v1::schema::McpServer::Http(http) if http.name == name => {
                Some(http)
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no {name} HTTP server in {servers:?}"))
}

#[tokio::test]
async fn an_agent_taking_http_gets_the_session_tools_as_an_endpoint() {
    let plain = crate::testing::LoadLog::new();
    let http = crate::testing::LoadLog::taking_http_servers();
    let (state, _events) = harness(vec![
        (
            "plain".to_string(),
            crate::testing::loadable_stub_runner("plain", plain.clone(), TraceLog::new()),
        ),
        (
            "http".to_string(),
            crate::testing::loadable_stub_runner("http", http.clone(), TraceLog::new()),
        ),
    ]);
    state
        .extensions
        .serve_at(PathBuf::from("/tmp/uniji-extension.sock"));
    state.extensions.mount(vec![crate::mcp_http::HttpMount {
        server: crate::extension::SESSION_SERVER,
        path: crate::extension::SESSION_PATH,
        tokens: state.extensions.session_tokens().clone(),
        open: Arc::new(|_| Box::pin(async { anyhow::bail!("not reached") })),
    }]);
    state
        .extensions
        .serve_http_at("http://127.0.0.1:8450".to_string());
    let reload_on = async |adapter: &str| {
        let created = crate::ipc::handle_request(
            uniji_protocol::request::ClientRequest::NewSession(
                uniji_protocol::session::NewSessionRequest::default()
                    .with_adapter(adapter.to_string()),
            ),
            &state,
        )
        .await
        .expect("the adapter starts");
        let session_id =
            serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(created)
                .expect("decodes")
                .session_id
                .to_string();
        for request in rebound(&session_id) {
            crate::ipc::handle_request(request, &state)
                .await
                .expect("answered");
        }
        session_id
    };

    let over_http = reload_on("http").await;
    let over_stdio = reload_on("plain").await;

    let loaded = http.servers();
    assert_eq!(loaded.len(), 1, "{loaded:?}");
    assert!(
        !loaded[0].iter().any(|server| matches!(
            server,
            agent_client_protocol::v1::schema::McpServer::Stdio(_)
        )),
        "an agent taking HTTP spawns no server: {loaded:?}"
    );
    let endpoint = http_named(&loaded[0], "uniji");
    assert_eq!(endpoint.url, "http://127.0.0.1:8450/mcp/session");
    let [header] = endpoint.headers.as_slice() else {
        panic!("one header: {endpoint:?}");
    };
    assert_eq!(header.name, "Authorization");
    let token = header
        .value
        .strip_prefix("Bearer ")
        .expect("a bearer token");
    let tokens = state.extensions.session_tokens();
    assert_eq!(tokens.session(token), Some(over_http));

    let loaded = plain.servers();
    assert_eq!(loaded.len(), 1, "{loaded:?}");
    assert_eq!(tokens.session(&session_token(&loaded[0])), Some(over_stdio));
}
