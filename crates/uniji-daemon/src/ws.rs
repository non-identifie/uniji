//! The WebSocket listener — the Uniji protocol's remote edge.
//!
//! Core daemon code rather than an extension, deliberately: no install step may sit
//! between a fresh daemon and a phone pairing with it. It is off unless an
//! address is supplied.
//!
//! There is no second protocol implementation here. Once the WebSocket
//! handshake completes, the connection is handed to [`crate::ipc::
//! serve_connection`], the same state machine the Unix socket runs.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use uniji_server::accept::{Acceptor, accept_surviving};
use uniji_server::devices::DeviceStore;
use uniji_server::http::Replay;

use crate::ipc;
use crate::revocation::{REVOCATION_POLL, Revocations};
use crate::state::SharedState;
use crate::transport::{Landed, acked_halves};

/// What a peer that is not yet admitted may hold.
#[derive(Clone, Copy, Debug)]
struct Limits {
    /// Connections accepted and not yet admitted; one past it is closed at once.
    pending: usize,
    /// From the upgrade to `initialize`; a connection that misses it is closed.
    initialize: Duration,
    /// Open connections to the MCP endpoints, which outlive admission; one
    /// past it is closed at once.
    mcp: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            pending: 64,
            initialize: Duration::from_secs(10),
            mcp: 256,
        }
    }
}

/// Binds the WebSocket listener's port.
///
/// Split from [`serve_on`] for the reason [`crate::ipc::bind`] is: a caller that
/// needs the *bound* address — a test asking the OS for a free port, so that
/// port cannot be taken by someone else between the asking and the serving —
/// has no gap to lose it in.
///
/// Binding is the caller's decision: the address bound is the one given, and
/// nothing widens loopback to a routable interface on its own.
///
/// # Errors
///
/// When `addr` cannot be bound.
pub async fn bind(addr: SocketAddr) -> Result<TcpListener> {
    TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding websocket listener at {addr}"))
}

/// Binds `addr` with the paired devices kept beside the daemon's other state.
pub(crate) async fn bind_gated(
    addr: SocketAddr,
    devices_file: &Path,
) -> Result<(TcpListener, DeviceStore)> {
    let devices = DeviceStore::open(devices_file)?;
    Ok((bind(addr).await?, devices))
}

/// Accepts Uniji protocol connections over WebSocket on `listener` until shutdown.
///
/// `gate` is `None` only for a test fixture; the shipped daemon always passes one.
///
/// # Errors
///
/// When the listener fails to accept.
pub async fn serve_on(
    listener: TcpListener,
    state: Arc<SharedState>,
    gate: Option<DeviceStore>,
) -> Result<()> {
    if let Ok(bound) = listener.local_addr() {
        tracing::info!(listen = %bound, "Uniji daemon serving its protocol over websocket");
    }
    accept_connections(listener, state, gate, Limits::default()).await
}

async fn accept_connections<A>(
    listener: A,
    state: Arc<SharedState>,
    gate: Option<DeviceStore>,
    limits: Limits,
) -> Result<()>
where
    A: Acceptor<Peer = SocketAddr> + Send + Sync,
    A::Stream: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let gate = gate.map(|devices| {
        let revocations = Revocations::watch(devices.clone(), REVOCATION_POLL);
        (devices, revocations)
    });
    let pending = Arc::new(Semaphore::new(limits.pending));
    let mcp = Arc::new(Semaphore::new(limits.mcp));
    let mut connections = tokio::task::JoinSet::new();
    loop {
        let (stream, peer) = tokio::select! {
            accepted = accept_surviving(&listener) => accepted,
            Some(_) = connections.join_next() => continue,
            () = state.shutdown.wait() => {
                tracing::info!("shutdown requested; stopping the websocket listener");
                ipc::until_left(connections, &state).await;
                return Ok(());
            }
        };
        let Ok(admitting) = Arc::clone(&pending).try_acquire_owned() else {
            tracing::warn!(%peer, limit = limits.pending, "too many connections awaiting admission; closing");
            drop(stream);
            continue;
        };
        let state = state.clone();
        let gate = gate.clone();
        let mcp = mcp.clone();
        connections.spawn(async move {
            if let Err(err) = serve_connection(stream, state, gate, admitting, mcp, limits).await {
                // A phone locking is ordinary: the Unix loop's `warn`, not an escalation.
                tracing::warn!(?err, %peer, "websocket connection ended with an error");
            }
        });
    }
}

/// Hands a request for an MCP endpoint to HTTP, and any other to the
/// WebSocket handshake, replaying the head either reads again.
async fn serve_connection<S>(
    mut stream: S,
    state: Arc<SharedState>,
    gate: Option<(DeviceStore, Revocations)>,
    admitting: OwnedSemaphorePermit,
    mcp: Arc<Semaphore>,
    limits: Limits,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let head = tokio::time::timeout(
        limits.initialize,
        uniji_server::http::read_head(&mut stream),
    );
    let Some(head) = unless_stopping(&state, head).await else {
        return Ok(());
    };
    let Some(head) = head.context("no complete request head in time")?? else {
        return Ok(());
    };
    let is_mcp = head
        .method_and_target()
        .is_some_and(|(_, target)| target.starts_with(crate::mcp_http::PATH_PREFIX));
    let stream = Replay::new(head.into_read_bytes(), stream);
    match state.extensions.mounts() {
        Some(mounts) if is_mcp => {
            let Ok(open) = mcp.try_acquire_owned() else {
                tracing::warn!(limit = limits.mcp, "too many MCP connections; closing");
                return Ok(());
            };
            drop(admitting);
            let served =
                unless_stopping(&state, crate::mcp_http::serve_connection(stream, mounts)).await;
            drop(open);
            served.unwrap_or(Ok(()))
        }
        _ => serve_protocol(stream, state, gate, admitting, limits.initialize).await,
    }
}

/// `None` once the daemon is stopping, for what holds no protocol connection to close.
async fn unless_stopping<T>(state: &SharedState, work: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        done = work => Some(done),
        () = state.shutdown.wait() => None,
    }
}

/// Completes the WebSocket handshake and hands the connection to the Uniji protocol.
/// `admitting` is held until the peer is admitted or refused.
async fn serve_protocol<S>(
    stream: S,
    state: Arc<SharedState>,
    gate: Option<(DeviceStore, Revocations)>,
    admitting: OwnedSemaphorePermit,
    initialize_within: Duration,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    // A client that fails the upgrade never reaches the protocol, so it is not
    // answered in protocol terms: there is no protocol connection to answer on.
    let (stream, landings) = Landed::new(stream);
    let Some((devices, revocations)) = gate else {
        let upgraded = unless_stopping(&state, uniji_server::serve::upgrade(stream, None)).await;
        drop(admitting);
        let Some(ws) = upgraded
            .transpose()
            .context("completing the websocket handshake")?
            .flatten()
        else {
            return Ok(());
        };
        let (source, sink) = acked_halves(ws, landings);
        return ipc::serve_connection(source, sink, state).await;
    };
    let upgraded =
        unless_stopping(&state, uniji_server::pair::upgrade_device(stream, &devices)).await;
    drop(admitting);
    let Some((ws, device)) = upgraded
        .transpose()
        .context("completing the websocket handshake")?
        .flatten()
    else {
        return Ok(());
    };
    let (source, sink) = acked_halves(ws, landings);
    let revoked = revocations.revoked(device.clone());
    ipc::serve_connection_until(
        source,
        sink,
        state,
        Some(device),
        Some(initialize_within),
        revoked,
    )
    .await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;
    use uniji_protocol::initialize::InitializeRequestExt;
    use uniji_protocol::initialize::InitializeResponseExt;

    use futures::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines};
    use tokio::net::{TcpStream, UnixStream, unix::OwnedReadHalf};
    use tokio_tungstenite::WebSocketStream;
    use tokio_tungstenite::tungstenite::Message;

    use super::*;
    use crate::adapter::AdapterRunner;
    use crate::proxy::TraceLog;
    use crate::testing::{CHUNKS, Gate, harness, harness_at, stub_runner};
    use uniji_protocol::{
        Envelope, RequestId, ResponsePayload, RpcError, error_code,
        event::{Event, ExtensionEvent},
        initialize::{Implementation, InitializeRequest, InitializeResponse},
        method, notification,
        session::ListSessionsResponse,
    };

    fn initialize_params() -> InitializeRequest {
        InitializeRequest::uniji_client(Implementation::new("uniji-test", "0.0.0"))
    }

    fn initialize_params_value() -> Value {
        serde_json::to_value(initialize_params()).expect("encodes")
    }

    /// A daemon serving both transports, with an in-process stub agent behind
    /// its one adapter — no `npx`, no network, no subscription.
    struct BothTransports {
        socket_path: std::path::PathBuf,
        ws_addr: SocketAddr,
        state: Arc<SharedState>,
        devices: DeviceStore,
        _dir: tempfile::TempDir,
    }

    async fn start() -> BothTransports {
        start_with(None).await
    }

    /// `gate` holds every prompt open until it is opened, which is what lets a
    /// test be *inside* a turn at a chosen moment rather than racing one that
    /// completes in microseconds.
    async fn start_with(gate: Option<Gate>) -> BothTransports {
        start_inner(gate).await
    }

    async fn start_inner(gate: Option<Gate>) -> BothTransports {
        let runner = stub_runner(
            "stub-session",
            gate,
            TraceLog::new(),
            Arc::new(AtomicUsize::new(0)),
        );
        start_running(runner).await
    }

    async fn start_running(runner: AdapterRunner) -> BothTransports {
        let (state, _events) = harness(vec![("stub".to_string(), runner)]);
        serving(state).await
    }

    async fn serving(state: Arc<SharedState>) -> BothTransports {
        let dir = tempfile::tempdir().expect("temp dir");
        let socket_path = dir.path().join("uniji.sock");

        // Port 0, bound once and held: dropping a free port and rebinding it races the suite.
        let ws_listener = bind(([127, 0, 0, 1], 0).into()).await.expect("a free port");
        let ws_addr = ws_listener.local_addr().expect("bound addr");

        tokio::spawn({
            let (state, path) = (state.clone(), socket_path.clone());
            async move {
                let _ = ipc::serve(path, state).await;
            }
        });
        let devices = test_devices(dir.path());
        tokio::spawn({
            let (state, devices) = (state.clone(), devices.clone());
            async move {
                let _ = serve_on(ws_listener, state, Some(devices)).await;
            }
        });

        wait_for_unix(&socket_path).await;
        wait_for_tcp(ws_addr).await;

        BothTransports {
            socket_path,
            ws_addr,
            state,
            devices,
            _dir: dir,
        }
    }

    async fn wait_for_unix(path: &std::path::Path) {
        for _ in 0..100 {
            if UnixStream::connect(path).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the unix listener did not bind in time");
    }

    async fn wait_for_tcp(addr: SocketAddr) {
        for _ in 0..100 {
            if TcpStream::connect(addr).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the websocket listener did not bind {addr} in time");
    }

    /// One client surface over either wire, so a test can drive the same verb
    /// sequence through both and compare what comes back.
    enum Client {
        Unix {
            lines: Lines<BufReader<OwnedReadHalf>>,
            write_half: tokio::net::unix::OwnedWriteHalf,
        },
        // Boxed: the stream is several times the unix halves' size, which
        // trips clippy's `large_enum_variant`.
        Ws(Box<WebSocketStream<TcpStream>>),
    }

    impl Client {
        async fn unix(daemon: &BothTransports) -> Self {
            let stream = UnixStream::connect(&daemon.socket_path)
                .await
                .expect("connects");
            let (read_half, write_half) = stream.into_split();
            Self::Unix {
                lines: BufReader::new(read_half).lines(),
                write_half,
            }
        }

        async fn ws(daemon: &BothTransports) -> Self {
            Self::Ws(Box::new(connect_ws(daemon.ws_addr).await))
        }

        async fn send(&mut self, line: String) {
            match self {
                Self::Unix { write_half, .. } => {
                    write_half
                        .write_all(format!("{line}\n").as_bytes())
                        .await
                        .expect("writes");
                }
                Self::Ws(ws) => ws.send(Message::text(line)).await.expect("writes"),
            }
        }

        async fn request(&mut self, id: i64, method: &str, params: Value) {
            let line =
                serde_json::to_string(&Envelope::request(id, method, params)).expect("encodes");
            self.send(line).await;
        }

        /// The next envelope exactly as it arrived, undecoded.
        ///
        /// Parity compares this, not a parsed `Value`, which would hide whitespace and key order.
        async fn next_raw_text(&mut self) -> String {
            match self {
                Self::Unix { lines, .. } => {
                    tokio::time::timeout(Duration::from_secs(5), lines.next_line())
                        .await
                        .expect("answered in time")
                        .expect("reads")
                        .expect("the daemon did not close the connection")
                }
                Self::Ws(ws) => loop {
                    let message = tokio::time::timeout(Duration::from_secs(5), ws.next())
                        .await
                        .expect("answered in time")
                        .expect("the daemon did not close the connection")
                        .expect("reads");
                    if let Message::Text(text) = message {
                        break text.to_string();
                    }
                },
            }
        }

        async fn next_raw(&mut self) -> Value {
            let text = self.next_raw_text().await;
            serde_json::from_str(&text).expect("the daemon speaks the Uniji protocol")
        }

        async fn next_envelope(&mut self) -> Envelope {
            serde_json::from_value(self.next_raw().await).expect("an envelope")
        }

        /// The next response, skipping any notification that overtakes it.
        async fn next_response(&mut self) -> (Option<RequestId>, ResponsePayload) {
            loop {
                if let Envelope::Response { id, payload } = self.next_envelope().await {
                    return (id, payload);
                }
            }
        }

        async fn initialize(&mut self, id: i64) -> InitializeResponse {
            self.request(id, method::INITIALIZE, initialize_params_value())
                .await;
            match self.next_response().await.1 {
                ResponsePayload::Result(result) => serde_json::from_value(result).expect("decodes"),
                ResponsePayload::Error(error) => panic!("handshake refused: {error}"),
                other => panic!("unknown payload: {other:?}"),
            }
        }
    }

    async fn start_session(client: &mut Client) -> String {
        client
            .request(
                1000,
                method::NEW_SESSION,
                json!({"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}),
            )
            .await;
        loop {
            let frame = client.next_raw().await;
            if frame["id"] == 1000 {
                return frame["result"]["sessionId"]
                    .as_str()
                    .expect("a session id")
                    .to_string();
            }
        }
    }

    fn text_of(body: &Value) -> String {
        body["content"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|block| block["text"].as_str())
            .collect()
    }

    /// The transcript a client holds after `snapshot` and the frames that follow it: what the
    /// snapshot's `seq` covers is dropped, and the rest folded.
    fn folded(snapshot: &Value, after: &[Value]) -> Vec<(u64, String)> {
        let mut held: Vec<(u64, String)> = snapshot["transcript"]
            .as_array()
            .expect("a transcript")
            .iter()
            .map(|entry| {
                (
                    entry["id"].as_u64().expect("an id"),
                    text_of(&entry["body"]),
                )
            })
            .collect();
        for frame in after {
            let meta = &frame["params"]["_meta"];
            let Some(id) = meta["sh.uniji/entry"]["id"].as_u64() else {
                continue;
            };
            let seq = meta["sh.uniji/seq"]["seq"]
                .as_u64()
                .expect("a sequenced entry");
            if seq <= snapshot["seq"].as_u64().expect("a seq") {
                continue;
            }
            let update = &frame["params"]["update"];
            match meta["sh.uniji/entry"]["op"].as_str() {
                Some("add") => held.push((id, text_of(update))),
                Some("append") => {
                    let (_, text) = held
                        .iter_mut()
                        .find(|(held, _)| *held == id)
                        .expect("the entry a chunk grows is held");
                    text.push_str(update["content"]["text"].as_str().expect("a text chunk"));
                }
                op => panic!("unexpected op {op:?}"),
            }
        }
        held
    }

    const TEST_TOKEN: &str = "test-listener-token";

    /// A store holding one device whose token is [`TEST_TOKEN`].
    fn test_devices(dir: &std::path::Path) -> DeviceStore {
        let devices = DeviceStore::open(&dir.join(uniji_server::devices::DEVICES_FILE))
            .expect("opens the device store");
        devices
            .provision("test", TEST_TOKEN)
            .expect("provisions the test device");
        devices
    }

    async fn connect_ws(addr: SocketAddr) -> WebSocketStream<TcpStream> {
        connect_ws_presenting(addr, Some(TEST_TOKEN))
            .await
            .expect("the websocket handshake completes")
    }

    async fn connect_ws_presenting(
        addr: SocketAddr,
        token: Option<&str>,
    ) -> Result<WebSocketStream<TcpStream>, tokio_tungstenite::tungstenite::Error> {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
        let stream = TcpStream::connect(addr).await.expect("connects");
        let mut request = format!("ws://{addr}/")
            .into_client_request()
            .expect("a request");
        if let Some(token) = token {
            request.headers_mut().insert(
                "Authorization",
                format!("Bearer {token}").parse().expect("a header value"),
            );
        }
        tokio_tungstenite::client_async(request, stream)
            .await
            .map(|(ws, _)| ws)
    }

    fn refused_status(
        result: Result<WebSocketStream<TcpStream>, tokio_tungstenite::tungstenite::Error>,
    ) -> u16 {
        match result {
            Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
                response.status().as_u16()
            }
            Err(other) => panic!("expected an http refusal, got {other}"),
            Ok(_) => panic!("the handshake completed without the token"),
        }
    }

    #[tokio::test]
    async fn a_handshake_without_the_token_is_refused_from_loopback() {
        let daemon = start().await;
        assert_eq!(
            refused_status(connect_ws_presenting(daemon.ws_addr, None).await),
            401
        );
    }

    #[tokio::test]
    async fn a_refused_peer_never_reaches_the_protocol() {
        let daemon = start().await;
        let raw = raw_request(
            daemon.ws_addr,
            "GET / HTTP/1.1\r\nHost: h\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\n\r\n",
        )
        .await;
        let answer = String::from_utf8_lossy(&raw);
        assert!(answer.starts_with("HTTP/1.1 401"), "got {answer:?}");
        assert!(!answer.contains("101"), "got {answer:?}");
    }

    #[tokio::test]
    async fn the_daemon_never_mints_a_listener_token() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().expect("temp dir");
        let instance = uniji_config::Instance::at(dir.path());
        let (_listener, devices) = bind_gated(([127, 0, 0, 1], 0).into(), &instance.devices_file())
            .await
            .expect("binds");
        let mode = std::fs::metadata(devices.path())
            .expect("created")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        assert_eq!(devices.path(), instance.devices_file());
        assert!(!dir.path().join("listener-token").exists());
    }

    fn trade_request(code: &str) -> String {
        let body = json!({ "code": code, "name": "phone" }).to_string();
        format!(
            "POST /pair HTTP/1.1\r\nHost: h\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\n\r\n{body}",
            body.len()
        )
    }

    fn traded_token(raw: &[u8]) -> String {
        let answer = String::from_utf8_lossy(raw);
        assert!(answer.starts_with("HTTP/1.1 200 "), "got {answer:?}");
        let body = answer.split("\r\n\r\n").nth(1).expect("a body");
        let value: Value = serde_json::from_str(body).expect("json");
        value["token"].as_str().expect("a token").to_string()
    }

    #[tokio::test]
    async fn a_paired_device_connects_and_a_reused_code_is_refused() {
        let daemon = start().await;
        let code = daemon.devices.mint_code().expect("mints");
        let token = traded_token(&raw_request(daemon.ws_addr, &trade_request(&code)).await);
        let ws = connect_ws_presenting(daemon.ws_addr, Some(&token))
            .await
            .expect("the traded token upgrades");
        let mut client = Client::Ws(Box::new(ws));
        let agreed = client.initialize(1).await;
        assert_eq!(
            agreed.uniji().map(|uniji| uniji.version),
            Some(uniji_protocol::initialize::protocol_version())
        );

        let again = raw_request(daemon.ws_addr, &trade_request(&code)).await;
        let again = String::from_utf8_lossy(&again);
        assert!(again.starts_with("HTTP/1.1 401 "), "got {again:?}");
    }

    #[tokio::test]
    async fn an_expired_code_is_refused() {
        let daemon = start().await;
        let code = daemon
            .devices
            .clone()
            .with_clock(|| 0)
            .mint_code()
            .expect("mints");
        let raw = raw_request(daemon.ws_addr, &trade_request(&code)).await;
        let answer = String::from_utf8_lossy(&raw);
        assert!(answer.starts_with("HTTP/1.1 401 "), "got {answer:?}");
    }

    #[tokio::test]
    async fn revoking_closes_only_that_devices_connection() {
        let daemon = start().await;
        let doomed = daemon
            .devices
            .provision("doomed", "t-doomed")
            .expect("provisions");
        daemon
            .devices
            .provision("kept", "t-kept")
            .expect("provisions");
        let mut kept = Client::Ws(Box::new(
            connect_ws_presenting(daemon.ws_addr, Some("t-kept"))
                .await
                .expect("upgrades"),
        ));
        let mut revoked = Client::Ws(Box::new(
            connect_ws_presenting(daemon.ws_addr, Some("t-doomed"))
                .await
                .expect("upgrades"),
        ));
        kept.initialize(1).await;
        revoked.initialize(1).await;

        daemon.devices.revoke(&doomed.to_string()).expect("revokes");

        let Client::Ws(ws) = &mut revoked else {
            unreachable!()
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(Ok(message)) = ws.next().await {
                if message.is_close() {
                    break;
                }
            }
        })
        .await
        .expect("the revoked device's connection closed in time");

        kept.request(2, method::LIST_SESSIONS, Value::Null).await;
        assert_eq!(kept.next_response().await.0, Some(RequestId::Number(2)));
        assert_eq!(
            refused_status(connect_ws_presenting(daemon.ws_addr, Some("t-doomed")).await),
            401
        );
    }

    #[tokio::test]
    async fn a_wrong_token_is_refused() {
        let daemon = start().await;
        assert_eq!(
            refused_status(connect_ws_presenting(daemon.ws_addr, Some("wrong")).await),
            401
        );
    }

    #[tokio::test]
    async fn the_right_token_completes_initialize() {
        let daemon = start().await;
        let mut ws = Client::ws(&daemon).await;
        let agreed = ws.initialize(1).await;
        assert_eq!(
            agreed.uniji().map(|uniji| uniji.version),
            Some(uniji_protocol::initialize::protocol_version())
        );
    }

    fn expect_result(payload: ResponsePayload) -> Value {
        match payload {
            ResponsePayload::Result(result) => result,
            ResponsePayload::Error(error) => panic!("expected a result, got {error}"),
            other => panic!("unknown payload: {other:?}"),
        }
    }

    fn expect_error(payload: ResponsePayload) -> uniji_protocol::RpcError {
        match payload {
            ResponsePayload::Error(error) => error,
            ResponsePayload::Result(result) => panic!("expected an error, got {result}"),
            other => panic!("unknown payload: {other:?}"),
        }
    }

    /// The guard against a second wire that drifts: one verb sequence, both
    /// transports, byte-identical answers.
    ///
    /// A client's heartbeat ends a socket whose pong is late, and `new_session`
    /// outlasts that deadline under load, leaving a session nobody was told of.
    #[tokio::test]
    async fn revoking_closes_a_connection_whose_request_is_unanswered() {
        let gate = Gate::closed();
        let held = gate.clone();
        let runner: AdapterRunner = Arc::new(move |_ctx| {
            let held = held.clone();
            Box::pin(async move {
                held.wait().await;
                Ok(())
            })
        });
        let daemon = start_running(runner).await;
        let mut ws = Client::Ws(Box::new(connect_ws(daemon.ws_addr).await));
        ws.initialize(1).await;
        ws.request(
            2,
            method::NEW_SESSION,
            json!({"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}),
        )
        .await;
        // Let the request reach the daemon and park inside its handler.
        tokio::time::sleep(Duration::from_millis(200)).await;

        daemon.devices.revoke("test").expect("revokes");

        let Client::Ws(socket) = &mut ws else {
            unreachable!("connected over the websocket");
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(Ok(message)) = socket.next().await {
                if message.is_close() {
                    break;
                }
            }
        })
        .await
        .expect("the revoked device's connection closed while its request was unanswered");
        gate.open();
    }

    #[tokio::test]
    async fn a_ping_is_answered_while_a_request_is_unanswered() {
        let gate = Gate::closed();
        let held = gate.clone();
        let runner: AdapterRunner = Arc::new(move |_ctx| {
            let held = held.clone();
            Box::pin(async move {
                held.wait().await;
                Ok(())
            })
        });
        let daemon = start_running(runner).await;
        let mut ws = Client::Ws(Box::new(connect_ws(daemon.ws_addr).await));
        ws.initialize(1).await;

        ws.request(
            2,
            method::NEW_SESSION,
            json!({"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}),
        )
        .await;
        // Let the request reach the daemon and park inside its handler.
        tokio::time::sleep(Duration::from_millis(200)).await;

        let Client::Ws(socket) = &mut ws else {
            unreachable!("connected over the websocket");
        };
        socket
            .send(Message::Ping(vec![7].into()))
            .await
            .expect("sends");
        let answered = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(Ok(message)) = socket.next().await {
                if matches!(message, Message::Pong(_)) {
                    return true;
                }
            }
            false
        })
        .await;
        gate.open();
        assert_eq!(answered, Ok(true), "the pong did not wait for the reply");
    }

    /// Over both transports, for both snapshots: the reply is held after its snapshot is read,
    /// and the entries stream meanwhile.
    #[tokio::test]
    async fn a_snapshot_taken_while_entries_stream_loses_and_doubles_none() {
        use crate::testing::agent_text as said;
        use crate::transcript::{append_entry, record_entry};

        let dir = tempfile::tempdir().expect("temp dir");
        let runner = stub_runner(
            "stub-session",
            None,
            TraceLog::new(),
            Arc::new(AtomicUsize::new(0)),
        );
        let adapters = vec![("stub".to_string(), runner)];
        let (state, _events) = harness_at(dir.path().to_path_buf(), adapters);
        let daemon = serving(state).await;
        let state = &daemon.state;
        for mut client in [Client::unix(&daemon).await, Client::ws(&daemon).await] {
            client.initialize(1).await;
            for name in [method::OPEN_SESSION, method::PAGE] {
                let session_id = start_session(&mut client).await;
                let transcript = state.sessions.lock().await[&session_id].transcript.clone();
                let first = record_entry(state, &session_id, &transcript, said("a")).await;
                let chunk = |text: &str| json!({"type": "text", "text": text});
                append_entry(state, &session_id, &transcript, first, chunk("b")).await;

                let stall = state.stalls.snapshot.arm(&session_id);
                let mut params = json!({"sessionId": session_id});
                if name == method::PAGE {
                    params["before"] = json!(1000);
                    params["limit"] = json!(10);
                }
                client.request(2, name, params).await;
                stall.reached().await;
                append_entry(state, &session_id, &transcript, first, chunk("c")).await;
                let second = record_entry(state, &session_id, &transcript, said("d")).await;
                append_entry(state, &session_id, &transcript, second, chunk("e")).await;
                state.publish(uniji_protocol::event::Event::StateUpdate(
                    uniji_protocol::prompt::StateUpdateNotification {
                        session_id: session_id.clone(),
                        state: uniji_protocol::prompt::TurnState::Running,
                        stop_reason: None,
                        error: None,
                    },
                ));
                tokio::time::sleep(Duration::from_millis(100)).await;
                stall.release();

                let mut before = Vec::new();
                let reply = loop {
                    let frame = client.next_raw().await;
                    if frame["id"] == 2 {
                        break frame["result"].clone();
                    }
                    before.push(frame);
                };
                let mut after = Vec::new();
                loop {
                    let frame = client.next_raw().await;
                    let last = frame["params"]["update"]["sessionUpdate"] == "state_update";
                    after.push(frame);
                    if last {
                        break;
                    }
                }

                let seq = reply["seq"].as_u64().expect("a seq");
                assert!(
                    before.iter().all(|frame| {
                        frame["params"]["update"]["sessionUpdate"] != "state_update"
                            && (frame["params"]["_meta"]["sh.uniji/seq"]["topic"] == "sessions"
                                || frame["params"]["_meta"]["sh.uniji/seq"]["seq"].as_u64()
                                    <= Some(seq))
                    }),
                    "{name}: an event of after the snapshot overtook its reply: {before:#?}"
                );
                let mut entries = folded(&reply, &after);
                entries.sort_unstable();
                assert_eq!(
                    entries,
                    [(first, "abc".to_string()), (second, "de".to_string())],
                    "{name}: {after:#?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn an_open_waiting_to_read_its_snapshot_holds_no_event() {
        let daemon = start().await;
        let mut client = Client::unix(&daemon).await;
        client.initialize(1).await;
        let opening = start_session(&mut client).await;
        let other = start_session(&mut client).await;

        let sessions = daemon.state.sessions.lock().await;
        client
            .request(2, method::OPEN_SESSION, json!({"sessionId": opening}))
            .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        for session_id in [&other, &opening] {
            daemon
                .state
                .publish(uniji_protocol::event::Event::StateUpdate(
                    uniji_protocol::prompt::StateUpdateNotification::turn_ended(
                        session_id.clone(),
                        "end_turn".to_string(),
                        None,
                    ),
                ));
        }
        for session_id in [&other, &opening] {
            let frame = loop {
                let frame = client.next_raw().await;
                if frame["params"]["update"]["sessionUpdate"] == "state_update" {
                    break frame;
                }
            };
            assert_eq!(frame["params"]["sessionId"], **session_id);
        }
        drop(sessions);
        assert!(matches!(
            client.next_response().await.1,
            ResponsePayload::Result(_)
        ));
    }

    /// Compared as the received *text* — not as parsed JSON — because parsing
    /// would normalise away key order and whitespace, which is precisely a way
    /// two transports could diverge while every decoded assertion passed.
    #[tokio::test]
    async fn the_same_verb_sequence_answers_identically_over_both_transports() {
        let daemon = start().await;

        let sequence: Vec<(&str, Value)> = vec![
            (method::INITIALIZE, initialize_params_value()),
            (method::LIST_SESSIONS, Value::Null),
            // A verb the daemon refuses, so the parity claim covers errors and
            // not just happy paths.
            (method::SUBSCRIBE, Value::Null),
            (
                method::NEW_SESSION,
                json!({"_meta": {"sh.uniji/sessionNew": {"agent": "nonesuch"}}}),
            ),
        ];

        let mut unix = Client::unix(&daemon).await;
        let mut ws = Client::ws(&daemon).await;

        for (id, (method_name, params)) in sequence.into_iter().enumerate() {
            #[allow(
                clippy::cast_possible_wrap,
                reason = "a handful of test requests never approaches i64"
            )]
            let id = id as i64 + 1;
            unix.request(id, method_name, params.clone()).await;
            ws.request(id, method_name, params).await;

            let over_unix = unix.next_raw_text().await;
            let over_ws = ws.next_raw_text().await;
            assert_eq!(
                over_unix, over_ws,
                "`{method_name}` answered differently over the two transports"
            );
        }
    }

    #[tokio::test]
    async fn a_batch_over_websocket_is_refused_once_and_the_connection_stays() {
        let daemon = start().await;
        let mut ws = Client::ws(&daemon).await;
        ws.initialize(1).await;

        let list = |id: i64| json!({"jsonrpc": "2.0", "id": id, "method": method::LIST_SESSIONS});
        for batch in [json!([list(2), list(3)]), json!([])] {
            ws.send(batch.to_string()).await;
            let refused = ws.next_raw().await;
            let members = refused.as_object().expect("one response, not an array");
            assert_eq!(members.get("id"), Some(&Value::Null), "{refused}");
            assert_eq!(
                refused["error"]["code"],
                json!(error_code::INVALID_REQUEST),
                "{refused}"
            );
        }

        ws.request(4, method::LIST_SESSIONS, Value::Null).await;
        let served = ws.next_raw().await;
        assert_eq!(served["id"], json!(4), "{served}");
        assert!(served.get("result").is_some(), "{served}");
    }

    /// The refusal has to arrive over WebSocket wearing the same code and
    /// payload it does over the socket — a remote client sorting on the code
    /// cannot have a transport-specific case.
    #[tokio::test]
    async fn a_version_mismatched_initialize_is_refused_identically_over_websocket() {
        let daemon = start().await;

        let mut initialize = initialize_params();
        uniji_protocol::meta::put(
            &mut initialize.meta,
            uniji_protocol::meta::key::INITIALIZE,
            &uniji_protocol::initialize::InitializeRequestMeta {
                version: Some(uniji_protocol::initialize::protocol_version().next_break()),
            },
        );
        let params = serde_json::to_value(initialize).expect("encodes");

        let mut unix = Client::unix(&daemon).await;
        let mut ws = Client::ws(&daemon).await;
        unix.request(1, method::INITIALIZE, params.clone()).await;
        ws.request(1, method::INITIALIZE, params).await;

        let over_unix = unix.next_raw_text().await;
        let over_ws = ws.next_raw_text().await;
        let decoded: Value = serde_json::from_str(&over_ws).expect("json");
        assert_eq!(
            decoded["error"]["code"],
            json!(error_code::UNSUPPORTED_PROTOCOL_VERSION)
        );
        assert_eq!(
            over_unix, over_ws,
            "a version mismatch must carry the same payload on both wires"
        );
    }

    /// Not just a handshake round trip: a real turn, streamed, observed to the
    /// end over WebSocket.
    #[tokio::test]
    async fn a_turn_streams_end_to_end_over_websocket() {
        let daemon = start().await;
        let mut ws = Client::ws(&daemon).await;
        ws.initialize(1).await;

        ws.request(2, method::NEW_SESSION, Value::Null).await;
        let session_id = session_id_of(&expect_result(ws.next_response().await.1));

        ws.request(
            3,
            method::PROMPT,
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "hi"}]}),
        )
        .await;

        // Every chunk the stub streams must arrive as a transcript
        // notification, in order, over the same connection that prompted.
        let streamed = collect_agent_text(&mut ws, &session_id).await;
        assert_eq!(streamed, CHUNKS.concat());
    }

    /// A phone locking is not an error: the session outlives the connection,
    /// other clients keep streaming, and the session re-opens with its
    /// transcript intact.
    #[tokio::test]
    async fn a_client_dropping_mid_turn_leaves_the_session_alive() {
        // Held closed so the drop below lands during the turn, not after the stub answers.
        let gate = Gate::closed();
        let daemon = start_with(Some(gate.clone())).await;

        let mut watcher = Client::ws(&daemon).await;
        watcher.initialize(1).await;

        let mut dropper = Client::ws(&daemon).await;
        dropper.initialize(1).await;
        dropper.request(2, method::NEW_SESSION, Value::Null).await;
        let session_id = session_id_of(&expect_result(dropper.next_response().await.1));
        watcher
            .request(2, method::RESUME, json!({"sessionId": session_id}))
            .await;
        expect_result(watcher.next_response().await.1);

        dropper
            .request(
                3,
                method::PROMPT,
                json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "hi"}]}),
            )
            .await;
        // The acknowledgement comes before any streaming, so the drop lands inside the turn.
        expect_result(dropper.next_response().await.1);

        // Gone with the turn still open — no close frame, the way a phone
        // going away actually looks.
        drop(dropper);
        gate.open();

        // The other client is undisturbed: it sees the whole turn.
        let streamed = collect_agent_text(&mut watcher, &session_id).await;
        assert_eq!(streamed, CHUNKS.concat());

        // ...and the session is re-openable, with what was streamed while
        // nobody was holding the original connection.
        let mut reopened = Client::ws(&daemon).await;
        reopened.initialize(1).await;
        reopened
            .request(2, method::OPEN_SESSION, json!({"sessionId": session_id}))
            .await;
        let opened = expect_result(reopened.next_response().await.1);
        let transcript = opened["transcript"]
            .as_array()
            .expect("a transcript")
            .clone();
        assert!(
            transcript.iter().any(
                |entry| entry["body"]["sessionUpdate"] == json!("user_message")
                    && entry["body"]["content"] == json!([{"type": "text", "text": "hi"}])
            ),
            "the re-opened session kept the prompt it was given, got {transcript:?}"
        );
    }

    /// The listener refusing to be accidental: a daemon handed no WebSocket
    /// listener serves none, asserted through the same `serve_all` the binary
    /// calls.
    #[tokio::test]
    async fn a_daemon_with_no_listener_binds_no_websocket_port() {
        let (daemon, addr) = serve_all_with(None).await;

        assert!(
            bindable_within(addr, Duration::from_secs(2)).await,
            "a daemon handed no websocket listener must leave {addr} free"
        );
        drop(daemon);
    }

    /// The positive control: handed a listener, the very same wiring serves a
    /// real protocol connection on it.
    #[tokio::test]
    async fn a_daemon_given_a_listener_serves_the_protocol_on_it() {
        let (daemon, addr) = serve_all_with(Some(())).await;

        let mut client = Client::Ws(Box::new(connect_ws(addr).await));
        let agreed = client.initialize(1).await;
        assert_eq!(
            agreed.uniji().map(|uniji| uniji.version),
            Some(uniji_protocol::initialize::protocol_version())
        );
        drop(daemon);
    }

    /// Whether `addr` can be bound at some point within `budget`.
    ///
    /// Retried: another process may briefly hold a fresh port, while a daemon that bound it
    /// never lets go.
    async fn bindable_within(addr: SocketAddr, budget: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + budget;
        while tokio::time::Instant::now() < deadline {
            if tokio::net::TcpListener::bind(addr).await.is_ok() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        false
    }

    const STOPPING: &str = "_sh.uniji/server/stopping";

    /// Both transports served by one `serve_all`, whose end is the daemon's exit.
    struct Leaving {
        socket_path: std::path::PathBuf,
        ws_addr: SocketAddr,
        state: Arc<SharedState>,
        exit: tokio::task::JoinHandle<()>,
        _dir: tempfile::TempDir,
    }

    impl Leaving {
        async fn start(runner: AdapterRunner) -> Self {
            let (state, _events) = harness(vec![("stub".to_string(), runner)]);
            let dir = tempfile::tempdir().expect("temp dir");
            let socket_path = dir.path().join("uniji.sock");
            let listener = ipc::bind(&socket_path).expect("binds");
            let ws_listener = bind(([127, 0, 0, 1], 0).into()).await.expect("a free port");
            let ws_addr = ws_listener.local_addr().expect("bound addr");
            let devices = test_devices(dir.path());
            let exit = tokio::spawn({
                let state = state.clone();
                async move {
                    let _ = crate::serve_all(listener, Some((ws_listener, devices)), state).await;
                }
            });
            Self {
                socket_path,
                ws_addr,
                state,
                exit,
                _dir: dir,
            }
        }

        async fn clients(&self) -> [Client; 2] {
            let stream = UnixStream::connect(&self.socket_path)
                .await
                .expect("connects");
            let (read_half, write_half) = stream.into_split();
            let unix = Client::Unix {
                lines: BufReader::new(read_half).lines(),
                write_half,
            };
            [unix, Client::Ws(Box::new(connect_ws(self.ws_addr).await))]
        }

        /// How long the daemon took to exit once told to stop.
        async fn exited(self) -> Duration {
            let started = std::time::Instant::now();
            tokio::time::timeout(Duration::from_secs(5), self.exit)
                .await
                .expect("the daemon exits")
                .expect("serving does not panic");
            started.elapsed()
        }
    }

    impl Client {
        /// Every message until the daemon closes, which on WebSocket takes a Close frame.
        async fn rest_until_closed(&mut self) -> Vec<Value> {
            let reading = async {
                let mut rest = Vec::new();
                match self {
                    Self::Unix { lines, .. } => {
                        while let Some(line) = lines.next_line().await.expect("reads") {
                            rest.push(serde_json::from_str(&line).expect("json"));
                        }
                    }
                    Self::Ws(ws) => loop {
                        match ws.next().await.expect("a Close frame comes first") {
                            Ok(Message::Text(text)) => {
                                rest.push(serde_json::from_str(&text).expect("json"));
                            }
                            Ok(Message::Close(_)) => break,
                            Ok(_) => {}
                            Err(err) => panic!("closed without a Close frame: {err}"),
                        }
                    },
                }
                rest
            };
            tokio::time::timeout(Duration::from_secs(5), reading)
                .await
                .expect("closed in time")
        }
    }

    fn is_stopping(message: &Value) -> bool {
        message["method"] == STOPPING && message["params"] == json!({})
    }

    fn stock_runner() -> AdapterRunner {
        gated_prompts(None)
    }

    fn gated_prompts(gate: Option<Gate>) -> AdapterRunner {
        stub_runner(
            "stub-session",
            gate,
            TraceLog::new(),
            Arc::new(AtomicUsize::new(0)),
        )
    }

    /// An adapter that never comes up until `gate` opens, then fails.
    fn cold_runner(gate: Gate) -> AdapterRunner {
        Arc::new(move |_ctx| {
            let gate = gate.clone();
            Box::pin(async move {
                gate.wait().await;
                Ok(())
            })
        })
    }

    #[tokio::test]
    async fn a_promoted_connection_is_told_before_a_clean_close() {
        let daemon = Leaving::start(stock_runner()).await;
        let mut clients = daemon.clients().await;
        for client in &mut clients {
            client.initialize(1).await;
        }

        daemon.state.shutdown.trigger();
        for client in &mut clients {
            let rest = client.rest_until_closed().await;
            assert!(is_stopping(rest.last().expect("told")), "got {rest:?}");
            assert_eq!(
                rest.iter().filter(|message| is_stopping(message)).count(),
                1
            );
        }
        assert!(daemon.exited().await < Duration::from_secs(1));
    }

    /// The peer reads again only once the daemon waits for room to say it, with events waiting too.
    /// A loaded host may reach the bound first, in which case the round was told nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn nothing_follows_the_notification_while_events_wait() {
        let mut told = 0;
        for _ in 0..20 {
            let daemon = Leaving::start(stock_runner()).await;
            let client = &mut daemon.clients().await[0];
            client.initialize(1).await;
            for _ in 0..2 {
                for _ in 0..200 {
                    daemon.state.publish(Event::Extension(ExtensionEvent {
                        method: "test/event",
                        session_id: None,
                        params: json!({"filler": "x".repeat(1024)}),
                    }));
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }

            daemon.state.shutdown.trigger();
            tokio::time::sleep(Duration::from_millis(50)).await;
            let rest = client.rest_until_closed().await;
            if let Some(at) = rest.iter().position(is_stopping) {
                told += 1;
                assert_eq!(at, rest.len() - 1, "{} after it", rest.len() - 1 - at);
            }
        }
        assert!(told > 0, "no round was told, so none read the order");
    }

    #[tokio::test]
    async fn a_connection_narrowed_to_one_topic_is_told_too() {
        let daemon = Leaving::start(stock_runner()).await;
        let mut clients = daemon.clients().await;
        for client in &mut clients {
            client.initialize(1).await;
            client
                .request(2, method::SUBSCRIBE, json!({"topic": "sessions"}))
                .await;
            client.next_response().await;
        }

        daemon.state.shutdown.trigger();
        for client in &mut clients {
            let rest = client.rest_until_closed().await;
            assert!(is_stopping(rest.last().expect("told")), "got {rest:?}");
        }
    }

    #[tokio::test]
    async fn an_unpromoted_connection_is_told_nothing_and_closed() {
        let daemon = Leaving::start(stock_runner()).await;
        let mut clients = daemon.clients().await;
        for client in &mut clients {
            // A refusal, so the connection is being served when the daemon stops.
            client.request(1, method::LIST_SESSIONS, json!({})).await;
            client.next_response().await;
        }

        daemon.state.shutdown.trigger();
        for client in &mut clients {
            assert_eq!(client.rest_until_closed().await, [] as [Value; 0]);
        }
        daemon.exited().await;
    }

    #[tokio::test]
    async fn the_connection_that_asked_for_the_stop_is_answered_then_told() {
        for at in 0..2 {
            let daemon = Leaving::start(stock_runner()).await;
            let client = &mut daemon.clients().await[at];
            client.initialize(1).await;

            client
                .request(2, crate::wire::method::SHUTDOWN, json!({}))
                .await;
            let rest = client.rest_until_closed().await;
            let answered = rest.iter().position(|message| message["id"] == 2);
            assert!(answered.is_some(), "got {rest:?}");
            assert!(is_stopping(rest.last().expect("told")), "got {rest:?}");
        }
    }

    #[tokio::test]
    async fn an_answer_in_flight_inside_the_bound_arrives_before_the_notification() {
        for at in 0..2 {
            let gate = Gate::closed();
            let daemon = Leaving::start(cold_runner(gate.clone())).await;
            let client = &mut daemon.clients().await[at];
            client.initialize(1).await;
            client
                .request(
                    2,
                    method::NEW_SESSION,
                    json!({"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}),
                )
                .await;
            tokio::time::sleep(Duration::from_millis(50)).await;

            daemon.state.shutdown.trigger();
            tokio::time::sleep(Duration::from_millis(50)).await;
            gate.open();
            let rest = client.rest_until_closed().await;
            let answered = rest.iter().position(|message| message["id"] == 2);
            assert!(answered.is_some(), "got {rest:?}");
            assert!(is_stopping(rest.last().expect("told")), "got {rest:?}");
        }
    }

    #[tokio::test]
    async fn an_answer_past_the_bound_is_dropped_and_the_close_stays_clean() {
        for at in 0..2 {
            let daemon = Leaving::start(cold_runner(Gate::closed())).await;
            let client = &mut daemon.clients().await[at];
            client.initialize(1).await;
            client
                .request(
                    2,
                    method::NEW_SESSION,
                    json!({"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}),
                )
                .await;
            tokio::time::sleep(Duration::from_millis(50)).await;

            daemon.state.shutdown.trigger();
            let rest = client.rest_until_closed().await;
            assert!(
                rest.iter().all(|message| message["id"] != 2),
                "got {rest:?}"
            );
            assert!(is_stopping(rest.last().expect("told")), "got {rest:?}");
            assert!(daemon.exited().await < Duration::from_secs(1));
        }
    }

    #[tokio::test]
    async fn an_answer_behind_an_event_past_the_bound_is_dropped_and_the_close_stays_clean() {
        for at in 0..2 {
            let daemon = Leaving::start(stock_runner()).await;
            let client = &mut daemon.clients().await[at];
            client.initialize(1).await;
            let stall = daemon.state.stalls.forward.arm();
            daemon.state.publish(Event::Extension(ExtensionEvent {
                method: "test/event",
                session_id: None,
                params: json!({}),
            }));
            stall.reached().await;
            client
                .request(
                    2,
                    method::PERMISSION_RESPOND,
                    json!({
                        "permissionId": "gone",
                        "outcome": {"outcome": "cancelled"},
                    }),
                )
                .await;
            tokio::time::sleep(Duration::from_millis(50)).await;

            daemon.state.shutdown.trigger();
            let rest = client.rest_until_closed().await;
            assert_eq!(rest.len(), 1, "got {rest:?}");
            assert!(is_stopping(&rest[0]), "got {rest:?}");
            assert!(daemon.exited().await < Duration::from_secs(1));
        }
    }

    #[tokio::test]
    async fn a_snapshot_past_the_bound_is_dropped_with_the_events_it_holds() {
        for at in 0..2 {
            let daemon = Leaving::start(stock_runner()).await;
            let client = &mut daemon.clients().await[at];
            client.initialize(1).await;
            let session_id = start_session(client).await;
            let stall = daemon.state.stalls.snapshot.arm(&session_id);
            client
                .request(2, method::OPEN_SESSION, json!({"sessionId": session_id}))
                .await;
            stall.reached().await;
            daemon.state.publish(Event::Extension(ExtensionEvent {
                method: "test/event",
                session_id: None,
                params: json!({}),
            }));

            daemon.state.shutdown.trigger();
            let rest = client.rest_until_closed().await;
            assert!(
                rest.iter()
                    .all(|message| message["id"] != 2 && message["method"] != "test/event"),
                "got {rest:?}"
            );
            assert!(is_stopping(rest.last().expect("told")), "got {rest:?}");
            assert!(daemon.exited().await < Duration::from_secs(1));
        }
    }

    #[tokio::test]
    async fn a_snapshot_inside_the_bound_is_answered_before_the_notification() {
        for at in 0..2 {
            let daemon = Leaving::start(stock_runner()).await;
            let client = &mut daemon.clients().await[at];
            client.initialize(1).await;
            let session_id = start_session(client).await;
            let stall = daemon.state.stalls.snapshot.arm(&session_id);
            client
                .request(2, method::OPEN_SESSION, json!({"sessionId": session_id}))
                .await;
            stall.reached().await;
            daemon.state.publish(Event::Extension(ExtensionEvent {
                method: "test/event",
                session_id: None,
                params: json!({}),
            }));

            daemon.state.shutdown.trigger();
            tokio::time::sleep(Duration::from_millis(50)).await;
            stall.release();
            let rest = client.rest_until_closed().await;
            let answered = rest.iter().position(|message| message["id"] == 2);
            let held = rest
                .iter()
                .position(|message| message["method"] == "test/event");
            assert!(answered.is_some(), "got {rest:?}");
            assert!(
                held.is_none_or(|held| Some(held) > answered),
                "got {rest:?}"
            );
            assert!(is_stopping(rest.last().expect("told")), "got {rest:?}");
        }
    }

    /// The daemon may stop before it reads the request, so the close is all both readings share.
    #[tokio::test]
    async fn an_initialize_racing_the_stop_is_answered_before_it_is_told() {
        for round in 0..20 {
            let daemon = Leaving::start(stock_runner()).await;
            let client = &mut daemon.clients().await[round % 2];
            client
                .request(1, method::INITIALIZE, initialize_params_value())
                .await;
            tokio::time::sleep(Duration::from_micros(50 * round as u64)).await;
            daemon.state.shutdown.trigger();

            let rest = client.rest_until_closed().await;
            match rest.as_slice() {
                [] => {}
                [answered, .., told] => {
                    assert_eq!(answered["id"], 1, "got {rest:?}");
                    assert!(is_stopping(told), "got {rest:?}");
                }
                [_] => panic!("promoted and told nothing: {rest:?}"),
            }
        }
    }

    #[tokio::test]
    async fn a_peer_that_stops_reading_does_not_hold_the_exit() {
        for at in 0..2 {
            let daemon = Leaving::start(stock_runner()).await;
            let client = &mut daemon.clients().await[at];
            client.initialize(1).await;
            for _ in 0..2_000 {
                daemon.state.publish(Event::Extension(ExtensionEvent {
                    method: "test/large",
                    session_id: None,
                    params: json!({"filler": "x".repeat(16 * 1024)}),
                }));
                tokio::task::yield_now().await;
            }

            daemon.state.shutdown.trigger();
            let took = daemon.exited().await;
            assert!(
                took >= Duration::from_millis(200),
                "the peer must actually be holding a write: exited after {took:?}"
            );
            assert!(took < Duration::from_secs(1), "exited after {took:?}");
        }
    }

    /// Runs `serve_all` the way the binary does — both listeners bound by the
    /// caller, before anything is served — and returns the WebSocket address it
    /// was, or was not, given a listener for.
    async fn serve_all_with(wants_listener: Option<()>) -> (Arc<SharedState>, SocketAddr) {
        let (state, _events) =
            harness(vec![("stub".to_string(), crate::testing::failing_runner())]);
        let dir = tempfile::tempdir().expect("temp dir");
        let socket_path = dir.path().join("uniji.sock");

        // Bound here rather than inside `serve_all`, exactly as the binary does
        // it — an extension starts between the bind and the first accept.
        let listener = ipc::bind(&socket_path).expect("binds");
        let ws_listener = bind(([127, 0, 0, 1], 0).into()).await.expect("a free port");
        let addr = ws_listener.local_addr().expect("bound addr");
        // The `None` case drops the listener first, so its address is one nothing holds.
        let ws_listener = if wants_listener.is_some() {
            Some((ws_listener, test_devices(dir.path())))
        } else {
            drop(ws_listener);
            None
        };

        tokio::spawn({
            let state = state.clone();
            async move {
                let _ = crate::serve_all(listener, ws_listener, state).await;
                // Keeps the temp dir alive for as long as the daemon serves
                // from it, rather than deleting the socket out from under it.
                drop(dir);
            }
        });
        wait_for_unix(&socket_path).await;
        if wants_listener.is_some() {
            wait_for_tcp(addr).await;
        }

        (state, addr)
    }

    /// A frame the Uniji protocol does not define is skipped, not treated as content —
    /// and skipping it must not cost the connection.
    #[tokio::test]
    async fn a_binary_frame_is_ignored_and_the_connection_survives() {
        let daemon = start().await;
        let mut ws = Client::ws(&daemon).await;
        ws.initialize(1).await;

        let Client::Ws(socket) = &mut ws else {
            panic!("a websocket client");
        };
        socket
            .send(Message::binary(vec![0u8, 1, 2]))
            .await
            .expect("writes");

        ws.request(2, method::LIST_SESSIONS, Value::Null).await;
        let result: ListSessionsResponse =
            serde_json::from_value(expect_result(ws.next_response().await.1))
                .expect("a sessions result");
        assert_eq!(
            result.sessions,
            [] as [uniji_protocol::session::SessionInfo; 0]
        );
    }

    /// An un-handshaken WebSocket connection is streamed nothing at all — the
    /// promotion gate is transport-independent.
    #[tokio::test]
    async fn an_un_promoted_websocket_connection_is_streamed_nothing() {
        let daemon = start().await;
        let mut ws = Client::ws(&daemon).await;

        ws.request(1, method::LIST_SESSIONS, Value::Null).await;
        let (_, payload) = ws.next_response().await;
        assert_eq!(
            expect_error(payload),
            RpcError::initialize_required(method::LIST_SESSIONS)
        );

        daemon
            .state
            .publish(uniji_protocol::event::Event::SessionDeleted(
                uniji_protocol::session::SessionDeletedNotification {
                    session_id: "s1".to_string(),
                },
            ));
        tokio::time::sleep(Duration::from_millis(50)).await;

        // The next envelope must be the answer to the initialize, with nothing
        // leaked ahead of it.
        ws.request(2, method::INITIALIZE, initialize_params_value())
            .await;
        match ws.next_envelope().await {
            Envelope::Response {
                id: Some(RequestId::Number(2)),
                ..
            } => {}
            leaked => panic!("un-promoted connection was streamed {leaked:?}"),
        }
    }

    async fn raw_request(addr: SocketAddr, request: &str) -> Vec<u8> {
        let mut stream = TcpStream::connect(addr).await.expect("connects");
        stream.write_all(request.as_bytes()).await.expect("writes");

        let mut raw = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut raw))
            .await
            .expect("answered in time")
            .expect("reads");
        raw
    }

    struct FailsFirstAccept {
        inner: TcpListener,
        failed: std::sync::atomic::AtomicBool,
    }

    impl Acceptor for FailsFirstAccept {
        type Stream = TcpStream;
        type Peer = SocketAddr;

        async fn accept(&self) -> std::io::Result<(TcpStream, SocketAddr)> {
            if !self.failed.swap(true, std::sync::atomic::Ordering::SeqCst) {
                return Err(std::io::Error::other("too many open files"));
            }
            self.inner.accept().await
        }
    }

    #[tokio::test]
    async fn a_failed_accept_does_not_end_the_listener() {
        let (state, _events) =
            harness(vec![("stub".to_string(), crate::testing::failing_runner())]);
        let inner = bind(([127, 0, 0, 1], 0).into()).await.expect("a free port");
        let addr = inner.local_addr().expect("bound addr");
        let dir = tempfile::tempdir().expect("temp dir");
        let serving = tokio::spawn(accept_connections(
            FailsFirstAccept {
                inner,
                failed: std::sync::atomic::AtomicBool::new(false),
            },
            state,
            Some(test_devices(dir.path())),
            Limits::default(),
        ));

        let mut ws = Client::Ws(Box::new(connect_ws(addr).await));
        let agreed = ws.initialize(1).await;

        assert_eq!(
            agreed.uniji().map(|uniji| uniji.version),
            Some(uniji_protocol::initialize::protocol_version())
        );
        assert!(!serving.is_finished(), "the accept loop returned");
    }

    async fn serve_limited(limits: Limits) -> (SocketAddr, tempfile::TempDir) {
        let (state, _events) =
            harness(vec![("stub".to_string(), crate::testing::failing_runner())]);
        let listener = bind(([127, 0, 0, 1], 0).into()).await.expect("a free port");
        let addr = listener.local_addr().expect("bound addr");
        let dir = tempfile::tempdir().expect("temp dir");
        tokio::spawn(accept_connections(
            listener,
            state,
            Some(test_devices(dir.path())),
            limits,
        ));
        (addr, dir)
    }

    async fn closed_within(stream: &mut TcpStream, budget: Duration) -> bool {
        let mut rest = Vec::new();
        matches!(
            tokio::time::timeout(budget, stream.read_to_end(&mut rest)).await,
            Ok(Ok(_) | Err(_))
        )
    }

    #[tokio::test]
    async fn a_connection_past_the_pending_cap_is_closed_and_a_slot_frees_on_admission() {
        let (addr, _dir) = serve_limited(Limits {
            pending: 2,
            ..Limits::default()
        })
        .await;
        let mut silent = Vec::new();
        for _ in 0..2 {
            silent.push(TcpStream::connect(addr).await.expect("connects"));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut over = TcpStream::connect(addr).await.expect("connects");
        assert!(
            closed_within(&mut over, Duration::from_secs(2)).await,
            "a connection past the cap was kept"
        );
        assert!(
            !closed_within(&mut silent[0], Duration::from_millis(200)).await,
            "a connection under the cap was closed"
        );

        drop(silent.pop());
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut ws = Client::Ws(Box::new(connect_ws(addr).await));
        ws.initialize(1).await;
        let mut next = Client::Ws(Box::new(connect_ws(addr).await));
        next.initialize(1).await;
    }

    #[tokio::test]
    async fn an_upgraded_connection_that_never_initializes_is_closed_at_the_deadline() {
        let (addr, _dir) = serve_limited(Limits {
            initialize: Duration::from_millis(100),
            ..Limits::default()
        })
        .await;
        let mut idle = connect_ws(addr).await;
        let ended = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match idle.next().await {
                    None | Some(Err(_) | Ok(Message::Close(_))) => break,
                    Some(Ok(_)) => {}
                }
            }
        })
        .await;
        assert!(ended.is_ok(), "an idle upgraded connection was kept");

        let mut prompt = Client::Ws(Box::new(connect_ws(addr).await));
        prompt.initialize(1).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        prompt.request(2, method::LIST_SESSIONS, json!({})).await;
        let (id, _) = prompt.next_response().await;
        assert_eq!(id, Some(RequestId::Number(2)));
    }

    #[tokio::test]
    async fn a_plain_get_is_refused_and_websocket_still_works() {
        let daemon = start().await;

        let raw = raw_request(
            daemon.ws_addr,
            "GET /index.html HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n",
        )
        .await;
        let answer = String::from_utf8_lossy(&raw);
        assert!(
            !answer.starts_with("HTTP/1.1 200"),
            "the listener must not serve a file, got {answer:?}"
        );

        let mut ws = Client::ws(&daemon).await;
        let agreed = ws.initialize(1).await;
        assert_eq!(
            agreed.uniji().map(|uniji| uniji.version),
            Some(uniji_protocol::initialize::protocol_version())
        );
    }

    fn session_id_of(result: &Value) -> String {
        result["sessionId"]
            .as_str()
            .expect("a session id")
            .to_string()
    }

    /// Reads until the turn's agent text is complete, concatenating the
    /// transcript notifications for `session_id`.
    async fn collect_agent_text(client: &mut Client, session_id: &str) -> String {
        let mut text = String::new();
        // The stub's answer has no `message_id`, so it arrives as one whole entry and then its
        // chunks: waiting on whole entries alone would wait forever.
        let mut streaming = None;
        while text.len() < CHUNKS.concat().len() {
            let Envelope::Notification { method, params } = client.next_envelope().await else {
                continue;
            };
            let params = params.expect("carries params");
            if params["sessionId"] != json!(session_id) {
                continue;
            }
            if method != notification::SESSION_UPDATE {
                continue;
            }
            let entry = &params["_meta"]["sh.uniji/entry"];
            let update = &params["update"];
            match update["sessionUpdate"].as_str() {
                Some("agent_message") if entry["op"] == "add" => {
                    streaming = Some(entry["id"].clone());
                    text.push_str(update["content"][0]["text"].as_str().expect("text"));
                }
                Some("agent_message_chunk") if streaming.as_ref() == Some(&entry["id"]) => {
                    text.push_str(update["content"]["text"].as_str().expect("text"));
                }
                _ => {}
            }
        }
        text
    }

    async fn bare_initialize(client: &mut Client) {
        client
            .request(
                1,
                method::INITIALIZE,
                json!({"protocolVersion": 2, "info": {"name": "zed", "version": "0.200.0"}}),
            )
            .await;
        expect_result(client.next_response().await.1);
    }

    async fn frames_through_reply(client: &mut Client, id: i64) -> Vec<Value> {
        let mut frames = Vec::new();
        loop {
            let frame = client.next_raw().await;
            let answered = frame["id"] == json!(id);
            frames.push(frame);
            if answered {
                return frames;
            }
        }
    }

    async fn frames_through_turn_end(client: &mut Client) -> Vec<Value> {
        let mut frames = Vec::new();
        loop {
            let frame = client.next_raw().await;
            let ended = frame["method"] == notification::SESSION_UPDATE
                && frame["params"]["update"]["sessionUpdate"] == "state_update"
                && frame["params"]["update"]["state"] == "idle";
            frames.push(frame);
            if ended {
                return frames;
            }
        }
    }

    fn session_updates(frames: &[Value], session_id: &str) -> Vec<Value> {
        frames
            .iter()
            .filter(|frame| frame["method"] == notification::SESSION_UPDATE)
            .map(|frame| {
                let decoded: uniji_protocol::entry::v2::UpdateSessionNotification =
                    serde_json::from_value(frame["params"].clone()).expect("decodes as ACP v2");
                assert_eq!(decoded.session_id.to_string(), session_id);
                frame["params"]["update"].clone()
            })
            .collect()
    }

    fn agent_text(updates: &[Value]) -> String {
        updates
            .iter()
            .filter_map(|update| match update["sessionUpdate"].as_str() {
                Some("agent_message") => update["content"].as_array().map(|blocks| {
                    blocks
                        .iter()
                        .filter_map(|block| block["text"].as_str())
                        .collect::<String>()
                }),
                Some("agent_message_chunk") => update["content"]["text"].as_str().map(String::from),
                _ => None,
            })
            .collect()
    }

    async fn a_bare_client_after_one_turn(daemon: &BothTransports) -> (Client, String, Vec<Value>) {
        let mut client = Client::ws(daemon).await;
        bare_initialize(&mut client).await;
        client.request(2, method::NEW_SESSION, Value::Null).await;
        let session_id = session_id_of(&expect_result(client.next_response().await.1));
        client
            .request(
                3,
                method::PROMPT,
                json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "hi"}]}),
            )
            .await;
        let frames = frames_through_turn_end(&mut client).await;
        (client, session_id, frames)
    }

    #[tokio::test]
    async fn a_bare_acp_client_receives_a_turn_as_session_updates() {
        let daemon = start().await;

        let (_client, session_id, frames) = a_bare_client_after_one_turn(&daemon).await;

        let methods: Vec<&str> = frames
            .iter()
            .filter_map(|frame| frame["method"].as_str())
            .collect();
        assert!(
            methods
                .iter()
                .all(|method| *method == notification::SESSION_UPDATE
                    || *method == notification::SESSION_CHANGED),
            "heard {methods:?}"
        );
        let updates = session_updates(&frames, &session_id);
        assert!(
            updates
                .iter()
                .any(|update| update["sessionUpdate"] == "user_message"),
            "heard {updates:?}"
        );
        assert_eq!(agent_text(&updates), CHUNKS.concat());
    }

    #[tokio::test]
    async fn a_bare_resume_from_start_replays_before_answering() {
        let daemon = start().await;
        let (mut client, session_id, _) = a_bare_client_after_one_turn(&daemon).await;

        client
            .request(
                4,
                method::RESUME,
                json!({"sessionId": session_id, "replayFrom": {"type": "start"}}),
            )
            .await;
        let frames = frames_through_reply(&mut client, 4).await;

        let (reply, before) = frames.split_last().expect("answered");
        assert!(reply.get("result").is_some(), "got {reply}");
        let whole: Vec<&Value> = before
            .iter()
            .filter_map(|frame| {
                let entry = &frame["params"]["_meta"]["sh.uniji/entry"];
                (entry["op"] == "add").then(|| &entry["id"])
            })
            .collect();
        let distinct: std::collections::BTreeSet<String> =
            whole.iter().map(ToString::to_string).collect();
        assert!(!whole.is_empty(), "the replay carried no whole entry");
        assert_eq!(
            whole.len(),
            distinct.len(),
            "an entry replayed twice: {whole:?}"
        );
        let history: Vec<Value> = session_updates(before, &session_id)
            .into_iter()
            .filter(|update| {
                let tag = update["sessionUpdate"].as_str().unwrap_or_default();
                tag.starts_with("user_message") || tag.starts_with("agent_")
            })
            .collect();
        assert_eq!(history[0]["sessionUpdate"], "user_message");
        assert_eq!(agent_text(&history), CHUNKS.concat());
        let after_history: Vec<Value> = session_updates(before, &session_id)
            .into_iter()
            .skip_while(|update| update["sessionUpdate"] != "user_message")
            .collect();
        assert!(
            after_history
                .iter()
                .any(|update| update["sessionUpdate"] == "state_update"),
            "no state after the history: {after_history:?}"
        );
        let markers: Vec<usize> = (0..before.len())
            .filter(|&at| before[at]["params"]["update"]["sessionUpdate"] == "replay_complete")
            .collect();
        let [marker] = markers[..] else {
            panic!("one replay_complete, not {markers:?}");
        };
        assert_eq!(before[marker]["params"]["sessionId"], json!(session_id));
        let last_entry = before
            .iter()
            .rposition(|frame| frame["params"]["_meta"]["sh.uniji/entry"]["op"] == "add")
            .expect("a whole entry");
        assert!(last_entry < marker, "an entry followed the marker");
    }

    #[tokio::test]
    async fn a_bare_resume_with_an_unknown_cursor_is_refused() {
        let daemon = start().await;
        let (mut client, session_id, _) = a_bare_client_after_one_turn(&daemon).await;

        client
            .request(
                4,
                method::RESUME,
                json!({"sessionId": session_id, "replayFrom": {"type": "later"}}),
            )
            .await;

        let refused = expect_error(client.next_response().await.1);
        assert_eq!(refused.code, error_code::INVALID_PARAMS);
    }

    #[tokio::test]
    async fn a_bare_resume_without_replay_from_replays_nothing_but_the_state() {
        let daemon = start().await;
        let (mut client, session_id, _) = a_bare_client_after_one_turn(&daemon).await;

        client
            .request(4, method::RESUME, json!({"sessionId": session_id}))
            .await;
        let frames = frames_through_reply(&mut client, 4).await;

        let (reply, before) = frames.split_last().expect("answered");
        assert!(reply.get("result").is_some(), "got {reply}");
        let updates = session_updates(before, &session_id);
        let replayed: Vec<&Value> = updates
            .iter()
            .filter(|update| {
                update["sessionUpdate"] == "user_message"
                    || update["sessionUpdate"] == "replay_complete"
            })
            .collect();
        assert_eq!(replayed, Vec::<&Value>::new());
        let states: Vec<&Value> = updates
            .iter()
            .filter(|update| update["sessionUpdate"] == "state_update")
            .collect();
        assert_eq!(
            states.last().map(|state| &state["state"]),
            Some(&json!("idle")),
            "no current state before the answer: {updates:?}"
        );
    }
}
