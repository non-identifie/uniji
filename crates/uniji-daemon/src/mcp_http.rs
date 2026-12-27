//! The MCP servers the daemon hands an agent that takes HTTP, served on a
//! listener of their own on loopback and bound to a session by a bearer token.

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use http::{Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full, Limited, combinators::BoxBody};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use uniji_protocol::RpcError;
use uniji_server::accept::accept_surviving;
use uniji_server::http::{Replay, read_head};

use serde_json::Value;

use crate::extension::SESSION_PATH;
use crate::relay_callers::{self, CallerServer, ToolCaller};
use crate::session_token::SessionTokens;
use crate::state::SharedState;

/// Every endpoint's path starts with it.
pub const PATH_PREFIX: &str = "/mcp/";

/// Open connections, which outlive any request; one past it is closed at once.
const MAX_CONNECTIONS: usize = 256;

/// The largest request body a relayed server's call may carry.
const MAX_BODY: usize = 4 << 20;

/// A connection whose first request head is not complete by then is closed.
const HEAD_WITHIN: std::time::Duration = std::time::Duration::from_secs(10);

/// Where the endpoints listen for a daemon whose WebSocket listener is `listen`:
/// loopback whatever `listen` binds, on the next port, so no route a proxy has
/// to the WebSocket port reaches them, and an agent's URL survives a restart.
#[must_use]
pub fn address_for(listen: SocketAddr) -> Option<SocketAddr> {
    let port = match listen.port() {
        0 => 0,
        port => port.checked_add(1)?,
    };
    Some(SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
}

/// Binds [`address_for`] `listen`. `None` leaves agents on the stdio servers,
/// as a daemon without a listener does.
pub async fn bind_beside(listen: SocketAddr) -> Option<TcpListener> {
    let Some(addr) = address_for(listen) else {
        tracing::warn!(%listen, "no port follows the listener's; agents get the stdio MCP servers");
        return None;
    };
    match TcpListener::bind(addr).await {
        Ok(listener) => Some(listener),
        Err(error) => {
            tracing::warn!(%addr, %error, "the MCP endpoints cannot listen; agents get the stdio MCP servers");
            None
        }
    }
}

/// The base an agent is handed for the endpoints `listener` serves.
#[must_use]
pub fn base(listener: &TcpListener) -> Option<String> {
    listener
        .local_addr()
        .ok()
        .map(|bound| format!("http://{bound}"))
}

/// Serves the mounted endpoints on `listener` until shutdown; a failed accept
/// is logged and retried, never returned.
pub async fn serve_on(listener: TcpListener, state: Arc<SharedState>) {
    if let Ok(bound) = listener.local_addr() {
        tracing::info!(listen = %bound, "Uniji daemon serving its MCP endpoints");
    }
    let open = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let mut connections = tokio::task::JoinSet::new();
    loop {
        let (mut stream, _peer) = tokio::select! {
            accepted = accept_surviving(&listener) => accepted,
            Some(_) = connections.join_next() => continue,
            () = state.shutdown.wait() => return,
        };
        let Some(mounts) = state.extensions.mounts() else {
            continue;
        };
        let Ok(slot) = Arc::clone(&open).try_acquire_owned() else {
            tracing::warn!(limit = MAX_CONNECTIONS, "too many MCP connections; closing");
            continue;
        };
        let state = Arc::clone(&state);
        connections.spawn(async move {
            let head = tokio::time::timeout(HEAD_WITHIN, read_head(&mut stream)).await;
            let Ok(Ok(Some(head))) = head else {
                return;
            };
            let stream = Replay::new(head.into_read_bytes(), stream);
            if let Err(error) = serve_connection(stream, mounts, state).await {
                tracing::warn!(%error, "an MCP connection ended with an error");
            }
            drop(slot);
        });
    }
}

/// The body type rmcp's `StreamableHttpService` answers with.
pub type Body = BoxBody<Bytes, Infallible>;

/// A request's body as the listener hands it on.
pub type RequestBody = BoxBody<Bytes, hyper::Error>;

/// A request as the listener hands it on.
pub type HttpRequest = Request<RequestBody>;

/// The server one token reaches; every request it is handed already carried
/// that token.
pub type HttpService = Arc<dyn Fn(HttpRequest) -> BoxFuture<'static, Response<Body>> + Send + Sync>;

/// Called once per token, the first time a request presents it.
pub type Open =
    Arc<dyn Fn(String) -> BoxFuture<'static, anyhow::Result<HttpService>> + Send + Sync>;

/// An MCP server served at `path`, under [`PATH_PREFIX`], to whoever presents
/// a token `tokens` holds.
pub struct HttpMount {
    /// The name `[tools.<server>]` turns the endpoint off by.
    pub server: &'static str,
    /// Matched exactly, so one endpoint answers `GET`, `POST` and `DELETE`.
    pub path: &'static str,
    /// Read on every request, so a token dropped with its session stops working.
    pub tokens: Arc<SessionTokens>,
    /// Called at most once per held token.
    pub open: Open,
}

impl std::fmt::Debug for HttpMount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpMount")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// One server per token, acting for the session the token is bound to.
pub(crate) struct Mount {
    pub(crate) path: &'static str,
    tokens: Arc<SessionTokens>,
    open: Open,
    opened: tokio::sync::Mutex<HashMap<String, HttpService>>,
}

impl std::fmt::Debug for Mount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Mount")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl From<HttpMount> for Mount {
    fn from(mount: HttpMount) -> Self {
        Self {
            path: mount.path,
            tokens: mount.tokens,
            open: mount.open,
            opened: tokio::sync::Mutex::default(),
        }
    }
}

impl Mount {
    async fn service(&self, token: &str) -> anyhow::Result<HttpService> {
        let mut opened = self.opened.lock().await;
        opened.retain(|held, _| self.tokens.holds(held));
        if let Some(service) = opened.get(token) {
            return Ok(service.clone());
        }
        let service = (self.open)(token.to_string()).await?;
        opened.insert(token.to_string(), service.clone());
        Ok(service)
    }
}

/// Serves HTTP/1 on `stream` until the peer closes it.
///
/// # Errors
///
/// When the connection fails mid-request.
pub(crate) async fn serve_connection<S>(
    stream: S,
    mounts: Arc<[Mount]>,
    state: Arc<SharedState>,
) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let service = hyper::service::service_fn(move |request: Request<Incoming>| {
        let mounts = mounts.clone();
        let state = Arc::clone(&state);
        async move { Ok::<_, Infallible>(route(&mounts, request.map(BodyExt::boxed), &state).await) }
    });
    hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .await?;
    Ok(())
}

async fn route(mounts: &[Mount], request: HttpRequest, state: &SharedState) -> Response<Body> {
    let Some(mount) = mounts
        .iter()
        .find(|mount| request.uri().path() == mount.path)
    else {
        return refusal(StatusCode::NOT_FOUND);
    };
    let Some(token) = bearer(&request).map(str::to_string) else {
        return refusal(StatusCode::UNAUTHORIZED);
    };
    if let Some(server) = state
        .relays
        .callers()
        .and_then(|callers| callers.server(&token))
    {
        if mount.path != SESSION_PATH {
            return refusal(StatusCode::UNAUTHORIZED);
        }
        return relayed(mount, server.clone(), token, request, state).await;
    }
    if !mount.tokens.holds(&token) {
        return refusal(StatusCode::UNAUTHORIZED);
    }
    serve(mount, &token, request).await
}

async fn serve(mount: &Mount, token: &str, request: HttpRequest) -> Response<Body> {
    match mount.service(token).await {
        Ok(service) => service(request).await,
        Err(error) => {
            tracing::warn!(path = mount.path, %error, "an MCP endpoint could not open");
            refusal(StatusCode::SERVICE_UNAVAILABLE)
        }
    }
}

/// A call from a relayed server's agent, served as the session it names: a `tools/call` by that
/// session's own token, and anything else by the server's.
async fn relayed(
    mount: &Mount,
    server: CallerServer,
    token: String,
    request: HttpRequest,
    state: &SharedState,
) -> Response<Body> {
    let (parts, body) = request.into_parts();
    let Ok(collected) = Limited::new(body, MAX_BODY).collect().await else {
        return refusal(StatusCode::PAYLOAD_TOO_LARGE);
    };
    let bytes = collected.to_bytes();
    let call = serde_json::from_slice::<Value>(&bytes)
        .ok()
        .filter(|message| message.get("method").and_then(Value::as_str) == Some("tools/call"));
    let token = match &call {
        Some(call) => match caller_token(&server, token, call, state).await {
            Ok(token) => token,
            Err(error) => return refused_call(call, &error),
        },
        None => token,
    };
    let body = Full::new(bytes).map_err(|never| match never {}).boxed();
    serve(mount, &token, Request::from_parts(parts, body)).await
}

async fn caller_token(
    server: &CallerServer,
    token: String,
    call: &Value,
    state: &SharedState,
) -> Result<String, RpcError> {
    let (key, required) = match server.caller {
        ToolCaller::Named(key) => (key, true),
        ToolCaller::Optional(key) => (key, false),
        ToolCaller::Unnamed => return Ok(token),
    };
    let caller = match relay_callers::named_caller(call, key) {
        Some(caller) => caller.to_string(),
        None if required => {
            return Err(RpcError::invalid_params(format!(
                "the call names no session of {} in _meta[\"{key}\"]",
                server.id
            )));
        }
        None => return Ok(token),
    };
    let holder = crate::session_home::server_of(state, &caller).await?;
    if holder.as_ref() != Some(&server.id) {
        return Err(RpcError::invalid_params(format!(
            "{caller} is not a session of {}",
            server.id
        )));
    }
    let tokens = state.extensions.session_tokens();
    state
        .relays
        .callers()
        .ok_or_else(|| RpcError::invalid_params("nothing is relayed"))?
        .session_token(tokens, &caller)
        .map_err(|error| RpcError::internal_error(error.to_string()))
}

/// A JSON-RPC error answering `call`, which the agent reads as the tool's failure.
fn refused_call(call: &Value, error: &RpcError) -> Response<Body> {
    let answer = serde_json::json!({
        "jsonrpc": "2.0",
        "id": call.get("id").cloned().unwrap_or(Value::Null),
        "error": {"code": error.code, "message": error.message},
    });
    let mut response = Response::new(Full::new(Bytes::from(answer.to_string())).boxed());
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    response
}

fn bearer(request: &HttpRequest) -> Option<&str> {
    let value = request
        .headers()
        .get(header::AUTHORIZATION)?
        .to_str()
        .ok()?;
    let (scheme, token) = value.split_once(' ')?;
    let token = token.trim();
    (scheme.eq_ignore_ascii_case("bearer") && !token.is_empty()).then_some(token)
}

/// Closes the connection after answering, so a refused peer holds no slot.
fn refusal(status: StatusCode) -> Response<Body> {
    let mut response = Response::new(Full::new(Bytes::new()).boxed());
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONNECTION,
        header::HeaderValue::from_static("close"),
    );
    response
}

/// The header an HTTP server entry carries `token` in.
#[must_use]
pub fn authorization(token: &str) -> agent_client_protocol::v1::schema::HttpHeader {
    agent_client_protocol::v1::schema::HttpHeader::new("Authorization", format!("Bearer {token}"))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::net::SocketAddr;
    use std::sync::Arc;

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::{HttpMount, HttpService, address_for, base, bind_beside};
    use crate::extension::{SESSION_PATH, SESSION_SERVER};
    use crate::state::SharedState;

    #[tokio::test(start_paused = true)]
    async fn a_call_while_its_server_has_not_listed_is_an_internal_error() {
        use http_body_util::BodyExt as _;

        use crate::relay_callers::{CallerServer, ToolCaller};

        let (state, _events) =
            crate::testing::harness(vec![("stub".to_string(), crate::testing::failing_runner())]);
        crate::testing::relay_silent(&state, "slow");
        let server = CallerServer {
            id: "slow".into(),
            caller: ToolCaller::Named("caller"),
        };
        let call = serde_json::json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {"_meta": {"caller": "b:1:somewhere"}}
        });

        let refused = super::caller_token(&server, String::new(), &call, &state)
            .await
            .expect_err("the server never lists");
        let answer = super::refused_call(&call, &refused);

        let body = answer
            .into_body()
            .collect()
            .await
            .expect("reads")
            .to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&body).expect("JSON");
        assert_eq!(
            body["error"]["code"],
            uniji_protocol::error_code::INTERNAL_ERROR,
            "{body}"
        );
        assert!(body.to_string().contains("slow did not answer"), "{body}");
    }

    /// Mounts an endpoint at `/mcp/session` that answers `200` to every request
    /// it is handed, and returns a token it takes.
    pub(crate) fn mount_answering(state: &SharedState) -> String {
        let tokens = state.extensions.session_tokens().clone();
        let token = tokens.mint().expect("mints");
        state.extensions.mount(vec![HttpMount {
            server: SESSION_SERVER,
            path: SESSION_PATH,
            tokens,
            open: Arc::new(|_| {
                Box::pin(async {
                    let service: HttpService = Arc::new(|_| {
                        Box::pin(async {
                            use http_body_util::BodyExt as _;
                            http::Response::new(
                                http_body_util::Full::new(bytes::Bytes::new()).boxed(),
                            )
                        })
                    });
                    Ok(service)
                })
            }),
        }]);
        token
    }

    pub(crate) fn post(token: &str) -> String {
        format!(
            "POST {SESSION_PATH} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\n\
             Content-Length: 0\r\nConnection: close\r\n\r\n"
        )
    }

    async fn status_line(addr: SocketAddr, request: &str) -> String {
        let mut stream = tokio::net::TcpStream::connect(addr)
            .await
            .expect("connects");
        stream.write_all(request.as_bytes()).await.expect("writes");
        let mut raw = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            stream.read_to_end(&mut raw),
        )
        .await
        .expect("answered in time")
        .expect("reads");
        String::from_utf8_lossy(&raw)
            .lines()
            .next()
            .unwrap_or_default()
            .to_string()
    }

    /// Not `spawn_blocking`, which holds a paused clock still while it runs.
    async fn real_time_passed(limit: std::time::Duration) {
        let (_dropped_with_this_wait, cancelled) = std::sync::mpsc::channel::<()>();
        let (passed, waiting) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let _ = cancelled.recv_timeout(limit);
            let _ = passed.send(());
        });
        let _ = waiting.await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_that_sends_no_head_is_closed_at_the_deadline() {
        let (state, _events) = crate::testing::harness(Vec::new());
        mount_answering(&state);
        let listener = bind_beside(([127, 0, 0, 1], 0).into())
            .await
            .expect("binds");
        let addr = listener.local_addr().expect("bound");
        tokio::spawn(super::serve_on(listener, state.clone()));
        let connecting = tokio::time::Instant::now();
        let mut silent = tokio::net::TcpStream::connect(addr)
            .await
            .expect("connects");

        // A paused clock jumps past any timer set here before it waits on the
        // socket, so the bound is in real time.
        let overdue = real_time_passed(std::time::Duration::from_secs(30));
        let mut rest = Vec::new();
        let closed = tokio::select! {
            closed = silent.read_to_end(&mut rest) => closed,
            () = overdue => panic!("a silent peer keeps no slot"),
        };
        assert!(matches!(closed, Ok(0)), "closed without a word: {closed:?}");
        let deadline = super::HEAD_WITHIN;
        let waited = connecting.elapsed();
        assert!(
            (deadline..deadline + std::time::Duration::from_secs(1)).contains(&waited),
            "closed after {waited:?}, not at the deadline"
        );
        state.shutdown.trigger();
    }

    #[test]
    fn the_endpoints_listen_on_loopback_beside_any_listener() {
        let beside = |listen: &str| address_for(listen.parse().expect("an address"));
        for listen in [
            "127.0.0.1:8450",
            "0.0.0.0:8450",
            "[::]:8450",
            "100.64.0.7:8450",
        ] {
            assert_eq!(
                beside(listen),
                Some("127.0.0.1:8451".parse().expect("an address"))
            );
        }
        assert_eq!(
            beside("100.64.0.7:0"),
            Some("127.0.0.1:0".parse().expect("an address"))
        );
        assert_eq!(beside("127.0.0.1:65535"), None);
    }

    #[tokio::test]
    async fn a_daemon_on_every_interface_serves_its_mcp_endpoints_on_loopback_only() {
        let (state, _events) =
            crate::testing::harness(vec![("stub".to_string(), crate::testing::failing_runner())]);
        let dir = tempfile::tempdir().expect("temp dir");
        let unix = crate::ipc::bind(&dir.path().join("uniji.sock")).expect("binds");
        let listen: SocketAddr = ([0, 0, 0, 0], 0).into();
        let (ws, devices) = crate::ws::bind_gated(listen, &dir.path().join("devices.json"))
            .await
            .expect("binds the listener");
        let ws_addr = SocketAddr::from(([127, 0, 0, 1], ws.local_addr().expect("bound").port()));
        let mcp = bind_beside(listen).await.expect("binds the MCP listener");
        let mcp_addr = mcp.local_addr().expect("bound");
        let token = mount_answering(&state);

        assert_eq!(mcp_addr.ip(), std::net::Ipv4Addr::LOCALHOST);
        assert_eq!(base(&mcp), Some(format!("http://{mcp_addr}")));
        let listeners = crate::Listeners {
            unix,
            ws: Some((ws, devices)),
            mcp: Some(mcp),
        };
        tokio::spawn(crate::serve_all(listeners, state.clone()));

        assert_eq!(
            status_line(mcp_addr, &post(&token)).await,
            "HTTP/1.1 200 OK"
        );
        assert!(
            status_line(ws_addr, &post(&token))
                .await
                .starts_with("HTTP/1.1 426 "),
            "the websocket port serves no MCP endpoint"
        );
        state.shutdown.trigger();
    }
}
