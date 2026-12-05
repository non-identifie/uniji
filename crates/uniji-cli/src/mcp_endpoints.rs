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
        Arc::new(sessions()),
        StreamableHttpServerConfig::default().with_cancellation_token(token_dropped),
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

/// An MCP session lives as long as the token it was opened under: an agent can idle for
/// hours before its next call, and the token's drop cancels every session it opened.
fn sessions() -> LocalSessionManager {
    let mut sessions = LocalSessionManager::default();
    sessions.session_config.keep_alive = None;
    sessions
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

pub(crate) fn session_tools(socket: &Path, tokens: Arc<SessionTokens>) -> HttpMount {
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
    const INITIALIZED: &str = r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#;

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
        let tcp = uniji_daemon::ws::bind("127.0.0.1:0".parse().expect("an address"))
            .await
            .expect("binds");
        let addr = tcp.local_addr().expect("bound");
        tokio::spawn(uniji_daemon::ws::serve_on(tcp, state, None));
        Endpoint {
            addr,
            tokens,
            _dir: dir,
        }
    }

    #[tokio::test]
    async fn the_session_tools_endpoint_refuses_a_token_that_is_not_its_own() {
        let Endpoint {
            addr, tokens, _dir, ..
        } = serve_session_tools().await;
        let mine = tokens.mint().expect("mints");
        let theirs = tokens.mint().expect("mints");

        let anonymous = post(addr, None, None, INITIALIZE).await;
        assert_eq!(anonymous.status, 401);
        assert!(anonymous.closes, "a refused peer keeps no connection open");
        assert_eq!(
            post(addr, Some("not-minted"), None, INITIALIZE)
                .await
                .status,
            401
        );
        let opened = post(addr, Some(&mine), None, INITIALIZE).await;
        assert_eq!(opened.status, 200);
        let session = opened.session.expect("an MCP session");

        assert_eq!(
            post(addr, Some(&theirs), Some(&session), INITIALIZED)
                .await
                .status,
            404,
            "another session's token reaches a server that never opened this MCP session"
        );
        assert_eq!(
            post(addr, Some(&mine), Some(&session), INITIALIZED)
                .await
                .status,
            202
        );
    }

    #[tokio::test]
    async fn an_mcp_session_outlives_an_idle_agent() {
        let Endpoint {
            addr, tokens, _dir, ..
        } = serve_session_tools().await;
        let token = tokens.mint().expect("mints");
        let opened = post(addr, Some(&token), None, INITIALIZE).await;
        let session = opened.session.expect("an MCP session");

        tokio::time::pause();
        tokio::time::advance(std::time::Duration::from_secs(60 * 60)).await;
        tokio::time::resume();
        tokio::task::yield_now().await;

        assert_eq!(
            post(addr, Some(&token), Some(&session), INITIALIZED)
                .await
                .status,
            202,
            "an agent quiet for an hour still reaches its MCP session"
        );
    }

    #[derive(Clone)]
    struct Probe(Arc<()>);

    impl ServerHandler for Probe {}

    #[tokio::test]
    async fn a_dropped_token_ends_the_mcp_sessions_it_opened() {
        let probe = Probe(Arc::new(()));
        let served = probe.clone();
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
        let opened = post(addr, Some(&token), None, INITIALIZE).await;
        assert_eq!(opened.status, 200);
        let idle = Arc::strong_count(&probe.0);

        tokens.forget_session(&"stub:1:a".to_string());

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while Arc::strong_count(&probe.0) >= idle {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the session's worker lets go of its server with no further request");
    }
}
