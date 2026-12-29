//! MCP servers as HTTP endpoints on the daemon's
//! listener, for an agent that advertises `mcpCapabilities.http`.

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use rmcp::ServerHandler;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::{StreamableHttpServerConfig, StreamableHttpService};
use tokio_util::sync::CancellationToken;
use tower_service::Service as _;
use uniji_daemon::extension::{SESSION_PATH, SESSION_SERVER};
use uniji_daemon::mcp_http::{HttpMount, HttpService};
use uniji_daemon::session_token::SessionTokens;

use crate::session_mcp::SessionServer;

/// A server connecting to the daemon for one token.
pub type Connecting<S> = Pin<Box<dyn Future<Output = anyhow::Result<S>> + Send>>;

fn http_service<S>(server: S, token_dropped: CancellationToken) -> HttpService
where
    S: ServerHandler + Clone + Send + Sync + 'static,
{
    let service = StreamableHttpService::new(
        move || Ok(server.clone()),
        Arc::new(LocalSessionManager::default()),
        // Stateless, since an agent holding a session id across a daemon restart never
        // re-initializes on the 404 (Cursor 2026.10.22, measured 2026-12-07).
        StreamableHttpServerConfig::default()
            .with_legacy_session_mode(false)
            .with_cancellation_token(token_dropped),
    );
    Arc::new(move |request| {
        let mut service = service.clone();
        Box::pin(async move {
            match service.call(request).await {
                Ok(response) => response,
                Err(never) => match never {},
            }
        })
    })
}

/// The MCP server `connect` opens, served at `path` to whoever presents one of `tokens`.
/// Each token's server shares one connection to the daemon, opened on the first request
/// that presents it.
pub fn mount<S, F>(
    server: &'static str,
    path: &'static str,
    socket: &Path,
    tokens: Arc<SessionTokens>,
    connect: F,
) -> HttpMount
where
    S: ServerHandler + Clone + Send + Sync + 'static,
    F: Fn(PathBuf, String) -> Connecting<S> + Send + Sync + 'static,
{
    let socket = socket.to_path_buf();
    let held = tokens.clone();
    HttpMount {
        server,
        path,
        tokens,
        open: Arc::new(move |token| {
            let dropped = held.dropped(&token);
            let opened = connect(socket.clone(), token);
            Box::pin(async move {
                let dropped = dropped.ok_or_else(|| anyhow::anyhow!("the token was dropped"))?;
                Ok(http_service(opened.await?, dropped))
            })
        }),
    }
}

/// The session tools, served to whoever presents one of `tokens` and run on the daemon at
/// `socket`.
pub fn session_tools(socket: &Path, tokens: Arc<SessionTokens>) -> HttpMount {
    mount(
        SESSION_SERVER,
        SESSION_PATH,
        socket,
        tokens,
        |socket, token| Box::pin(async move { SessionServer::connect(&socket, token).await }),
    )
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpStream;

    use super::*;

    const INITIALIZE: &str = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"0"}}}"#;
    const WITHIN: std::time::Duration = std::time::Duration::from_secs(5);
    const LIST_TOOLS: &str = r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#;

    struct Answer {
        status: u16,
        session: Option<String>,
        closes: bool,
    }

    async fn post(
        addr: SocketAddr,
        token: Option<&str>,
        session: Option<&str>,
        body: &str,
    ) -> Answer {
        let authorization = token
            .map(|token| format!("Authorization: Bearer {token}\r\n"))
            .unwrap_or_default();
        let session = session
            .map(|session| format!("Mcp-Session-Id: {session}\r\n"))
            .unwrap_or_default();
        let request = format!(
            "POST {SESSION_PATH} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
             Accept: application/json, text/event-stream\r\nContent-Length: {}\r\n\
             {authorization}{session}\r\n{body}",
            body.len()
        );
        let mut stream = TcpStream::connect(addr).await.expect("connects");
        stream.write_all(request.as_bytes()).await.expect("sends");
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).await.expect("answers");
            head.push(byte[0]);
        }
        let head = String::from_utf8(head).expect("utf-8");
        let status = head
            .split(' ')
            .nth(1)
            .and_then(|code| code.parse().ok())
            .expect("a status");
        let header = |wanted: &str| {
            head.lines().find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case(wanted)
                    .then(|| value.trim().to_string())
            })
        };
        Answer {
            status,
            session: header("mcp-session-id"),
            closes: header("connection").is_some_and(|value| value.eq_ignore_ascii_case("close")),
        }
    }

    struct Endpoint {
        addr: SocketAddr,
        tokens: Arc<SessionTokens>,
        _dir: tempfile::TempDir,
    }

    async fn serve_session_tools() -> Endpoint {
        serve(session_tools).await
    }

    async fn serve(endpoint: impl FnOnce(&Path, Arc<SessionTokens>) -> HttpMount) -> Endpoint {
        let dir = tempfile::tempdir().expect("tempdir");
        let (state, _events) =
            uniji_daemon::testing::harness_at(dir.path().join("sessions"), Vec::new());
        let socket = dir.path().join("uniji.sock");
        let unix = uniji_daemon::ipc::bind(&socket).expect("binds");
        tokio::spawn(uniji_daemon::ipc::serve_on(unix, state.clone()));
        let tokens = state.extensions.session_tokens().clone();
        state
            .extensions
            .mount(vec![endpoint(&socket, tokens.clone())]);
        let tcp = uniji_daemon::mcp_http::bind_beside("0.0.0.0:0".parse().expect("an address"))
            .await
            .expect("binds");
        let addr = tcp.local_addr().expect("bound");
        tokio::spawn(uniji_daemon::mcp_http::serve_on(tcp, state));
        Endpoint {
            addr,
            tokens,
            _dir: dir,
        }
    }

    #[tokio::test]
    async fn the_session_tools_endpoint_refuses_a_token_it_did_not_mint() {
        let Endpoint {
            addr, tokens, _dir, ..
        } = serve_session_tools().await;
        let mine = tokens.mint().expect("mints");

        let anonymous = post(addr, None, None, INITIALIZE).await;
        assert_eq!(anonymous.status, 401);
        assert!(anonymous.closes, "a refused peer keeps no connection open");
        assert_eq!(
            post(addr, Some("not-minted"), None, INITIALIZE)
                .await
                .status,
            401
        );
        assert_eq!(post(addr, Some(&mine), None, INITIALIZE).await.status, 200);
    }

    #[tokio::test]
    async fn a_session_id_from_before_a_restart_still_reaches_the_tools() {
        let Endpoint {
            addr, tokens, _dir, ..
        } = serve_session_tools().await;
        let token = tokens.mint().expect("mints");

        let answer = tokio::time::timeout(
            WITHIN,
            post_to_the_end(addr, &token, Some("from-the-previous-daemon"), LIST_TOOLS),
        )
        .await
        .expect("the call is answered");
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        assert!(
            answer.contains(r#""id":2,"result":{"tools":["#)
                && answer.contains(r#""name":"list_sessions""#),
            "an agent that never re-initializes keeps its tools: {answer}"
        );

        let opened = post(addr, Some(&token), None, INITIALIZE).await;
        assert_eq!(opened.status, 200);
        assert_eq!(
            opened.session, None,
            "no session id is handed out to go stale"
        );
    }

    struct Relaying {
        addr: SocketAddr,
        token: String,
        own: String,
        others: String,
        state: Arc<uniji_daemon::state::SharedState>,
        relayed: Arc<uniji_daemon::state::SharedState>,
        _dir: tempfile::TempDir,
    }

    const CALLER_KEY: &str = "example.test/sessionID";

    use uniji_daemon::relay_callers::ToolCaller;

    /// A daemon relaying two servers whose calls name their caller as `caller` says, each
    /// another daemon holding one session.
    async fn serve_relaying(caller: uniji_daemon::relay_callers::ToolCaller) -> Relaying {
        use uniji_protocol::request::ClientRequest;
        use uniji_protocol::session::{NewSessionRequest, NewSessionResponse};

        let dir = tempfile::tempdir().expect("tempdir");
        let (state, _events) =
            uniji_daemon::testing::harness_at(dir.path().join("sessions"), Vec::new());
        let mut servers = Vec::new();
        let mut sessions = Vec::new();
        for (id, prefix) in [("oc", "o"), ("other", "p")] {
            let runner = uniji_daemon::testing::stub_runner(
                prefix,
                Some(uniji_daemon::testing::Gate::closed()),
                uniji_daemon::proxy::TraceLog::new(),
                Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            );
            let (relayed, _events) =
                uniji_daemon::testing::harness(vec![(format!("{id}-agent"), runner)]);
            let created = uniji_daemon::ipc::handle_request(
                ClientRequest::NewSession(NewSessionRequest {
                    cwd: Some(dir.path().to_path_buf()),
                    ..NewSessionRequest::default()
                }),
                &relayed,
            )
            .await
            .expect("starts");
            let created: NewSessionResponse = serde_json::from_value(created).expect("decodes");
            sessions.push(created.session_id.to_string());
            servers.push((id, Some(caller), relayed));
        }
        let file = dir.path().join("relay-tokens.json");
        uniji_daemon::testing::relay_daemons(&state, &servers, &file);
        let tokens: std::collections::BTreeMap<String, String> =
            serde_json::from_slice(&std::fs::read(&file).expect("kept")).expect("a token map");

        let socket = dir.path().join("uniji.sock");
        let unix = uniji_daemon::ipc::bind(&socket).expect("binds");
        tokio::spawn(uniji_daemon::ipc::serve_on(unix, state.clone()));
        let held = state.extensions.session_tokens().clone();
        state.extensions.mount(vec![session_tools(&socket, held)]);
        let tcp = uniji_daemon::mcp_http::bind_beside("127.0.0.1:0".parse().expect("an address"))
            .await
            .expect("binds");
        let addr = tcp.local_addr().expect("bound");
        tokio::spawn(uniji_daemon::mcp_http::serve_on(tcp, state.clone()));
        Relaying {
            state,
            addr,
            token: tokens["oc"].clone(),
            own: sessions[0].clone(),
            others: sessions[1].clone(),
            relayed: Arc::clone(&servers[0].2),
            _dir: dir,
        }
    }

    fn tools_call(tool: &str, arguments: &serde_json::Value, caller: Option<&str>) -> String {
        let mut params = serde_json::json!({"name": tool, "arguments": arguments});
        if let Some(caller) = caller {
            params["_meta"] = serde_json::json!({ CALLER_KEY: caller });
        }
        serde_json::json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": params})
            .to_string()
    }

    #[tokio::test]
    async fn a_relayed_server_s_agents_reach_every_session_tool_with_its_token() {
        let relaying = serve_relaying(ToolCaller::Named(CALLER_KEY)).await;

        let listed = tokio::time::timeout(
            WITHIN,
            post_to_the_end(relaying.addr, &relaying.token, None, LIST_TOOLS),
        )
        .await
        .expect("answered");
        for tool in [
            "start_session",
            "rename_session",
            "fork_session",
            "send_message",
            "list_sessions",
            "get_session",
            "configure_session",
            "close_session",
            "request_attention",
            "archive_session",
            "attach_file",
        ] {
            assert!(
                listed.contains(&format!(r#""name":"{tool}""#)),
                "{tool} is served: {listed}"
            );
        }
        assert_eq!(
            post(relaying.addr, Some("not-the-server-s"), None, LIST_TOOLS)
                .await
                .status,
            401
        );
    }

    #[tokio::test]
    async fn a_relayed_call_runs_as_the_session_it_names_and_only_its_own() {
        let relaying = serve_relaying(ToolCaller::Named(CALLER_KEY)).await;
        let rename = |caller| {
            tools_call(
                "rename_session",
                &serde_json::json!({"title": "Named by its agent"}),
                caller,
            )
        };

        let answer = tokio::time::timeout(
            WITHIN,
            post_to_the_end(
                relaying.addr,
                &relaying.token,
                None,
                &rename(Some(&relaying.own)),
            ),
        )
        .await
        .expect("answered");
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        let listed = uniji_daemon::ipc::handle_request(
            uniji_protocol::request::ClientRequest::ListSessions(
                uniji_protocol::session::ListSessionsRequest::default(),
            ),
            &relaying.relayed,
        )
        .await
        .expect("lists");
        assert!(
            listed.to_string().contains("Named by its agent"),
            "the session the call named is renamed: {listed}"
        );

        for (caller, refusal) in [
            (Some(relaying.others.as_str()), "is not a session of oc"),
            (None, "names no session of oc"),
        ] {
            let answer = tokio::time::timeout(
                WITHIN,
                post_to_the_end(relaying.addr, &relaying.token, None, &rename(caller)),
            )
            .await
            .expect("answered");
            assert!(
                answer.contains(r#""error""#) && answer.contains(refusal),
                "{caller:?} is refused: {answer}"
            );
        }
    }

    #[tokio::test]
    async fn a_relayed_call_asks_for_a_person_on_the_row_of_its_own_session_alone() {
        use uniji_protocol::prompt::{PromptRequest, PromptRequestExt as _};

        let relaying = serve_relaying(ToolCaller::Named(CALLER_KEY)).await;
        let ask = |caller: &str| {
            let arguments = serde_json::json!({"reason": "Ready to merge"});
            let call = tools_call("request_attention", &arguments, Some(caller));
            let (addr, token) = (relaying.addr, relaying.token.clone());
            async move { post_to_the_end(addr, &token, None, &call).await }
        };

        let prompt = PromptRequest::text(relaying.own.clone(), "work".to_string());
        uniji_daemon::ipc::handle_request(
            uniji_protocol::request::ClientRequest::Prompt(prompt),
            &relaying.relayed,
        )
        .await
        .expect("accepted");

        let refused = tokio::time::timeout(WITHIN, ask(&relaying.others))
            .await
            .expect("answered");
        assert!(refused.contains("is not a session of oc"), "{refused}");
        assert_eq!(asking(&relaying), Vec::<String>::new());

        let answer = tokio::time::timeout(WITHIN, ask(&relaying.own))
            .await
            .expect("answered");
        assert!(!answer.contains(r#""isError":true"#), "{answer}");
        assert_eq!(asking(&relaying), std::slice::from_ref(&relaying.own));
    }

    /// The sessions whose agent asks for a person, as the relaying daemon's tools list them.
    fn asking(relaying: &Relaying) -> Vec<String> {
        uniji_daemon::session_home::listed(&relaying.state)
            .into_iter()
            .filter(|row| row.uniji.needs_user.is_some())
            .map(|row| row.id)
            .collect()
    }

    #[tokio::test]
    async fn a_call_naming_its_session_runs_as_it_and_one_naming_none_as_its_server() {
        let relaying = serve_relaying(ToolCaller::Optional(CALLER_KEY)).await;
        let (addr, token) = (relaying.addr, relaying.token.clone());
        let answered = |body: String| {
            let token = token.clone();
            async move {
                tokio::time::timeout(WITHIN, post_to_the_end(addr, &token, None, &body))
                    .await
                    .expect("answered")
            }
        };
        let rename = |caller| {
            tools_call(
                "rename_session",
                &serde_json::json!({"title": "Named through the plugin"}),
                caller,
            )
        };

        let answer = answered(rename(Some(&relaying.own))).await;
        assert!(!answer.contains(r#""isError":true"#), "{answer}");
        let listed = uniji_daemon::ipc::handle_request(
            uniji_protocol::request::ClientRequest::ListSessions(
                uniji_protocol::session::ListSessionsRequest::default(),
            ),
            &relaying.relayed,
        )
        .await
        .expect("lists");
        assert!(
            listed.to_string().contains("Named through the plugin"),
            "the session the call named is renamed: {listed}"
        );

        let answer = answered(rename(Some(&relaying.others))).await;
        assert!(
            answer.contains(r#""error""#) && answer.contains("is not a session of oc"),
            "a session of another server is refused: {answer}"
        );

        let answer = answered(rename(None)).await;
        assert!(
            answer.contains("calls name none"),
            "a call naming no session acts as none: {answer}"
        );
        let answer = answered(tools_call("list_sessions", &serde_json::json!({}), None)).await;
        assert!(
            answer.contains(&relaying.own) && !answer.contains(r#""isError":true"#),
            "the tools that need no caller answer without one: {answer}"
        );
    }

    #[tokio::test]
    async fn get_session_answers_a_relayed_session_to_itself_and_to_one_on_another_server() {
        let relaying = serve_relaying(ToolCaller::Optional(CALLER_KEY)).await;
        let read = |id: Option<&str>, caller: Option<&str>| {
            let arguments = id.map_or(serde_json::json!({}), |id| serde_json::json!({"id": id}));
            let call = tools_call("get_session", &arguments, caller);
            let (addr, token) = (relaying.addr, relaying.token.clone());
            async move {
                tokio::time::timeout(WITHIN, post_to_the_end(addr, &token, None, &call))
                    .await
                    .expect("answered")
            }
        };
        let own = relaying.own.as_str();
        let others = relaying.others.as_str();

        for (id, caller, answers) in [
            (None, Some(own), own),
            (Some(others), Some(own), others),
            (Some(others), None, others),
        ] {
            let answer = read(id, caller).await;
            assert!(!answer.contains(r#""isError":true"#), "{answer}");
            assert!(
                answer.contains(&format!(r#"\"id\":\"{answers}\""#)),
                "{id:?} asked by {caller:?}: {answer}"
            );
        }

        let answer = read(None, None).await;
        assert!(
            answer.contains(r#""isError":true"#) && answer.contains("give an id"),
            "a call naming no session has none to read: {answer}"
        );
    }

    #[derive(Clone)]
    struct Stalling(tokio::sync::mpsc::UnboundedSender<&'static str>);

    impl ServerHandler for Stalling {
        fn get_info(&self) -> rmcp::model::ServerConfig {
            rmcp::model::ServerConfig::new(
                rmcp::model::ServerCapabilities::builder()
                    .enable_tools()
                    .build(),
            )
        }

        async fn list_tools(
            &self,
            _: Option<rmcp::model::PaginatedRequestParams>,
            context: rmcp::service::RequestContext<rmcp::RoleServer>,
        ) -> Result<rmcp::model::ListToolsResult, rmcp::ErrorData> {
            let _ = self.0.send("entered");
            context.ct.cancelled().await;
            let _ = self.0.send("cancelled");
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn a_dropped_token_cancels_the_call_it_has_in_flight() {
        let (events, mut seen) = tokio::sync::mpsc::unbounded_channel();
        let served = Stalling(events);
        let Endpoint {
            addr, tokens, _dir, ..
        } = serve(move |socket, tokens| {
            mount(SESSION_SERVER, SESSION_PATH, socket, tokens, move |_, _| {
                let served = served.clone();
                Box::pin(async move { Ok(served) })
            })
        })
        .await;
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, "stub:1:a".to_string());
        let call = tokio::spawn(async move {
            post_to_the_end(addr, &token, None, LIST_TOOLS).await;
        });
        assert_eq!(
            tokio::time::timeout(WITHIN, seen.recv())
                .await
                .expect("the call reaches its handler"),
            Some("entered")
        );

        tokens.forget_session(&"stub:1:a".to_string());

        assert_eq!(
            tokio::time::timeout(WITHIN, seen.recv())
                .await
                .expect("the handler is told its token is gone"),
            Some("cancelled")
        );
        tokio::time::timeout(WITHIN, call)
            .await
            .expect("the response ends with its token")
            .expect("the call's task completes");
    }

    async fn post_to_the_end(
        addr: SocketAddr,
        token: &str,
        session: Option<&str>,
        body: &str,
    ) -> String {
        let session = session
            .map(|session| format!("Mcp-Session-Id: {session}\r\n"))
            .unwrap_or_default();
        let request = format!(
            "POST {SESSION_PATH} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
             Accept: application/json, text/event-stream\r\nConnection: close\r\n\
             MCP-Protocol-Version: 2025-06-18\r\n\
             Authorization: Bearer {token}\r\n{session}Content-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let mut stream = TcpStream::connect(addr).await.expect("connects");
        stream.write_all(request.as_bytes()).await.expect("sends");
        let mut answer = Vec::new();
        stream
            .read_to_end(&mut answer)
            .await
            .expect("reads the answer");
        String::from_utf8_lossy(&answer).into_owned()
    }
}
