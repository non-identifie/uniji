//! The Uniji protocol over WebSocket, answered by a [`Backend`].

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use uniji_protocol::initialize::CapabilitiesExt;
use uniji_protocol::initialize::ClientCapabilitiesExt as _;
use uniji_protocol::initialize::InitializeRequestExt;
use uniji_protocol::initialize::InitializeResponseExt;
use uniji_protocol::initialize::UnijiVersion;

use anyhow::{Context, Result, anyhow};
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use uniji_protocol::active::ActiveSessions;
use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload, RpcError};
use uniji_protocol::event::Event;
use uniji_protocol::file::UploadFileRequest;
use uniji_protocol::initialize::{
    AccountsCapability, AdvertisedAgent, AgentCapabilities, AgentCapabilitiesExt, Implementation,
    InitializeResponse, InitializeResponseMeta, SubscriptionsCapability, negotiate,
    protocol_version, read_request,
};
use uniji_protocol::meta::key;
use uniji_protocol::method;
use uniji_protocol::prompt::{IdempotencyKey, PromptRequest, PromptRequestExt as _};
use uniji_protocol::question::Answer;
use uniji_protocol::sequence::{Seq, SubscribeRequest, SubscribeResponse, Topic};
use uniji_protocol::session::{
    AgentList, DeleteSessionRequest, GenerateTitleRequest, McpServer, NewSessionRequest,
    ResumeSessionRequest, ServerStoppingNotification, SetupOffer, SystemPrompt,
    check_additional_directories, check_mcp_servers, check_system_prompt,
};
use uniji_protocol::session_options::SessionOptionsRequest;

use crate::accept::{Acceptor, accept_surviving};
use crate::accounts::{self, AccountsFeed};
use crate::backend::{Backend, LiveEvents, Notice, Numbered, Replayed, Reply, Withdrawal};
use crate::delivery::{Delivery, Held, SetUpVerb, Verdict};
use crate::devices::DeviceId;
use crate::effect_order::{EffectOrder, Effected, Lane};
use crate::http::{self, Replay};
use crate::listener_token::ListenerToken;
use crate::questions;
use crate::replay::{Replaying, is_reading, reflected};
use crate::reply_order::{Pace, Question, ReplyOrder};
use crate::snapshot::{Holds, SnapshotHold};
use crate::state::StateFollower;
use crate::transport::{Landed, LineSink, LineStream, MAX_MESSAGE, acked_halves, encode_message};

enum Outbound {
    Line(String),
    /// Fired once every line queued before it is written.
    Flushed(oneshot::Sender<()>),
    Close,
}

/// How long a stopping server takes to finish a connection: answer what is in flight, say it
/// is stopping and close.
pub const LEAVE_WITHIN: Duration = Duration::from_millis(250);

/// How much of [`LEAVE_WITHIN`] an answer in flight may take; the rest is the close's.
pub const ANSWER_WITHIN: Duration = Duration::from_millis(200);

/// How many events a connection may fall behind before it is closed.
pub const EVENT_BACKLOG: usize = 4096;

/// A connection that falls behind by this many messages is closed.
const OUTBOUND_DEPTH: usize = EVENT_BACKLOG;

/// Requests waiting behind a slow one; past it, a pipelining peer is held back
/// by TCP rather than buffered here, at up to 64 MiB a message.
pub const INBOUND_DEPTH: usize = 16;

/// A connection's bounded queue; filling it ends the connection.
#[derive(Clone)]
struct Outbox {
    queue: mpsc::Sender<Outbound>,
    overflow: Overflow,
}

/// Holds no sender, so the writer can wait on it and still see the queue close.
#[derive(Clone)]
struct Overflow(Arc<watch::Sender<bool>>);

impl Overflow {
    fn raise(&self) {
        self.0.send_replace(true);
    }

    async fn raised(&self) {
        let mut watching = self.0.subscribe();
        let _ = watching.wait_for(|raised| *raised).await;
    }
}

impl Outbox {
    fn new() -> (Self, mpsc::Receiver<Outbound>) {
        let (queue, rx) = mpsc::channel(OUTBOUND_DEPTH);
        let (overflow, _) = watch::channel(false);
        let outbox = Self {
            queue,
            overflow: Overflow(Arc::new(overflow)),
        };
        (outbox, rx)
    }

    fn push(&self, message: Outbound) -> bool {
        match self.queue.try_send(message) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.overflow();
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }

    fn overflow(&self) {
        self.overflow.raise();
    }

    async fn overflowed(&self) {
        self.overflow.raised().await;
    }

    fn is_closed(&self) -> bool {
        self.queue.is_closed()
    }
}

/// How long an unbounded write may wait before it is reported.
pub const SLOW_PEER_WRITE: Duration = Duration::from_secs(1);

/// The listener [`serve_on`] takes, bound to `listen`.
///
/// # Errors
///
/// When `listen` cannot be bound, such as an address already in use.
pub async fn bind(listen: SocketAddr) -> Result<TcpListener> {
    let listener = TcpListener::bind(listen)
        .await
        .with_context(|| format!("binding {listen}"))?;
    if let Ok(listen) = listener.local_addr() {
        tracing::info!(%listen, "serving the Uniji protocol");
    }
    Ok(listener)
}

/// Binds `listen` and serves every connection to it with `backend`, admitting only the
/// peers `gate` admits.
///
/// # Errors
///
/// When `listen` cannot be bound; once bound, it serves until its task is dropped.
pub async fn serve<B: Backend>(
    listen: SocketAddr,
    backend: Arc<B>,
    gate: Option<ListenerToken>,
) -> Result<()> {
    serve_on(bind(listen).await?, backend, gate).await
}

/// [`serve`] on a listener already bound. `gate` is `None` only for a listener with
/// nothing to drive, such as the fixtures.
///
/// # Errors
///
/// None: a failed connection ends alone, and the listener serves until its task is dropped.
pub async fn serve_on<A, B>(listener: A, backend: Arc<B>, gate: Option<ListenerToken>) -> Result<()>
where
    A: Acceptor,
    A::Stream: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    A::Peer: std::fmt::Display + Send + 'static,
    B: Backend,
{
    loop {
        let (stream, peer) = accept_surviving(&listener).await;
        let backend = Arc::clone(&backend);
        let gate = gate.clone();
        tokio::spawn(async move {
            if let Err(error) = connection(stream, backend, gate.as_ref()).await {
                tracing::debug!(%peer, "connection ended: {error:#}");
            }
        });
    }
}

/// A sender need not fragment a message into frames, so a frame may be as large
/// as a message.
pub fn websocket_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(MAX_MESSAGE))
        .max_frame_size(Some(MAX_MESSAGE))
}

/// A 426 names the protocol to switch to, and `Upgrade` is then a connection option.
/// <https://www.rfc-editor.org/rfc/rfc9110.html#section-15.5.22>
fn upgrade_required(with_body: bool) -> Vec<u8> {
    let body = "The Uniji protocol speaks WebSocket.\n";
    format!(
        "HTTP/1.1 426 Upgrade Required\r\n\
         Upgrade: websocket\r\n\
         Content-Type: text/plain; charset=utf-8\r\n\
         Content-Length: {}\r\n\
         Connection: Upgrade, close\r\n\r\n{}",
        body.len(),
        if with_body { body } else { "" }
    )
    .into_bytes()
}

const UNAUTHORIZED: &[u8] = b"HTTP/1.1 401 Unauthorized\r\n\
WWW-Authenticate: Bearer\r\n\
Content-Type: text/plain; charset=utf-8\r\n\
Content-Length: 38\r\n\
Connection: close\r\n\r\n\
Connecting needs this server's token.\n";

/// `None` when the peer was answered over plain HTTP and holds no connection: a
/// request that is not an upgrade, or an upgrade `gate` does not admit.
///
/// # Errors
///
/// When the request head does not arrive whole within ten seconds, a refusal cannot be
/// written, or the WebSocket handshake fails.
pub async fn upgrade<S>(
    stream: S,
    gate: Option<&ListenerToken>,
) -> Result<Option<WebSocketStream<Replay<S>>>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    upgrade_within(stream, gate, REQUEST_DEADLINE).await
}

/// A peer that opens connections and sends nothing would otherwise hold a
/// descriptor each until the process runs out of them.
pub(crate) const REQUEST_DEADLINE: Duration = Duration::from_secs(10);

async fn upgrade_within<S>(
    mut stream: S,
    gate: Option<&ListenerToken>,
    deadline: Duration,
) -> Result<Option<WebSocketStream<Replay<S>>>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let head = tokio::time::timeout(deadline, http::read_head(&mut stream))
        .await
        .map_err(|_| anyhow!("no complete request head within {deadline:?}"))??;
    let Some(head) = head else {
        return Ok(None);
    };
    let admitted = upgrade_after_head(stream, head, |head| {
        gate.is_none_or(|gate| gate.admits(head)).then_some(())
    })
    .await?;
    Ok(admitted.map(|(socket, ())| socket))
}

/// [`upgrade`] once its head is read, with `admit` deciding who may upgrade.
pub(crate) async fn upgrade_after_head<S, T>(
    mut stream: S,
    head: http::RequestHead,
    admit: impl FnOnce(&http::RequestHead) -> Option<T>,
) -> Result<Option<(WebSocketStream<Replay<S>>, T)>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if !head.is_websocket_upgrade() {
        let is_head =
            matches!(head.method_and_target(), Some((m, _)) if m.eq_ignore_ascii_case("HEAD"));
        stream.write_all(&upgrade_required(!is_head)).await?;
        return Ok(None);
    }
    let Some(admitted) = admit(&head) else {
        stream.write_all(UNAUTHORIZED).await?;
        stream.shutdown().await?;
        return Ok(None);
    };
    let replayed = Replay::new(head.into_read_bytes(), stream);
    let socket =
        tokio_tungstenite::accept_async_with_config(replayed, Some(websocket_config())).await?;
    Ok(Some((socket, admitted)))
}

/// Serves one accepted TCP connection with `backend`, once [`upgrade`] admits it.
///
/// # Errors
///
/// What [`upgrade`] fails with; a connection that upgraded ends without error.
pub async fn connection<S, B>(
    stream: S,
    backend: Arc<B>,
    gate: Option<&ListenerToken>,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    B: Backend,
{
    let (stream, landings) = Landed::new(stream);
    let Some(socket) = upgrade(stream, gate).await? else {
        return Ok(());
    };
    let (source, sink) = acked_halves(socket, landings);
    session(source, sink, backend).await;
    Ok(())
}

/// Who is on the other end of a connection, as its transport admitted it.
#[derive(Clone, Debug, Default)]
pub struct Origin {
    /// The paired device a gated listener admitted, `None` on a local or ungated transport.
    pub device: Option<DeviceId>,
    /// Whether the peer came in on a socket of this machine that only its user can open.
    pub local: bool,
}

/// What ends a connection besides its peer.
#[derive(Debug)]
pub struct Lifetime<E> {
    /// Closes the connection when it resolves.
    pub ended: E,
    /// Closes a connection that has not been greeted within it.
    pub initialize_within: Option<Duration>,
}

impl Lifetime<std::future::Pending<()>> {
    /// A connection only its peer ends.
    #[must_use]
    pub fn forever() -> Self {
        Self {
            ended: std::future::pending(),
            initialize_within: None,
        }
    }
}

/// Answers one connection's lines with `backend` until the peer stops sending or stops
/// reading, whatever carries them.
pub async fn session<B: Backend>(
    lines: impl LineStream,
    sink: impl LineSink + 'static,
    backend: Arc<B>,
) {
    session_until(lines, sink, backend, Origin::default(), Lifetime::forever()).await;
}

/// [`session`] for a peer the transport admitted as `origin`, until `lifetime` ends it.
pub async fn session_until<B: Backend>(
    mut lines: impl LineStream,
    sink: impl LineSink + 'static,
    backend: Arc<B>,
    origin: Origin,
    lifetime: Lifetime<impl Future<Output = ()> + Send>,
) {
    let (outbound, outbound_rx) = Outbox::new();
    let (write_bound, bound) = watch::channel(None);
    let (mut writer, mut written_off) =
        spawn_writer(sink, outbound_rx, outbound.overflow.clone(), bound);
    let (received, received_rx) = mpsc::channel(INBOUND_DEPTH);
    let (greeted, greeting) = oneshot::channel();
    let (cut, cutting) = watch::channel(Cut::Open);
    let (forwarding, forwarded) = oneshot::channel();
    let opening = Opening {
        origin,
        greeted: Some(greeted),
        write_bound,
        cut: cutting,
        forwarding: Some(forwarding),
    };
    let mut answering = Owned(tokio::spawn(answer_in_order(
        Arc::clone(&backend),
        received_rx,
        outbound.clone(),
        opening,
    )));
    let ended = ended_or_ungreeted(lifetime, greeting);
    tokio::pin!(ended);
    let stopped = backend.stopping();
    tokio::pin!(stopped);
    let mut cut_as = Cut::Ended;
    let mut hung_up = false;

    loop {
        let line = tokio::select! {
            line = lines.next_line() => match line {
                Ok(line) => line,
                Err(error) => {
                    tracing::debug!("connection read failed: {error:#}");
                    break;
                }
            },
            () = outbound.overflowed() => {
                tracing::info!("closing a connection that stopped reading");
                break;
            }
            _ = &mut written_off => {
                tracing::info!("closing a connection that can no longer be written to");
                break;
            }
            () = &mut ended => break,
            () = &mut stopped => {
                cut_as = Cut::Stopping;
                break;
            }
        };
        let Some(line) = line else {
            hung_up = true;
            break;
        };
        let queued = tokio::select! {
            queued = received.send(line) => queued.is_ok(),
            () = outbound.overflowed() => false,
            _ = &mut written_off => false,
            () = &mut ended => false,
            () = &mut stopped => {
                cut_as = Cut::Stopping;
                false
            }
        };
        if !queued {
            break;
        }
    }
    if cut_as == Cut::Stopping {
        tokio::select! {
            () = tokio::time::sleep(ANSWER_WITHIN) => {}
            () = outbound.overflowed() => {}
            () = &mut ended => {}
        }
    }
    drop(received);
    if hung_up {
        let leaving = async {
            (&mut stopped).await;
            cut_as = Cut::Stopping;
            tokio::time::sleep(ANSWER_WITHIN).await;
        };
        tokio::select! {
            _ = &mut answering.0 => {}
            () = outbound.overflowed() => {}
            _ = &mut written_off => {}
            () = &mut ended => {}
            () = leaving => {}
        }
    }
    cut.send_replace(cut_as);
    answering.0.abort();
    let _ = tokio::time::timeout(LEAVE_WITHIN.saturating_sub(ANSWER_WITHIN), forwarded).await;
    outbound.push(Outbound::Close);
    let _ = (&mut writer.0).await;
}

/// The writer, and what resolves once it has stopped, however it stopped.
fn spawn_writer(
    sink: impl LineSink + 'static,
    outbound_rx: mpsc::Receiver<Outbound>,
    overflow: Overflow,
    bound: watch::Receiver<Option<Duration>>,
) -> (Owned, oneshot::Receiver<()>) {
    let (writing, written_off) = oneshot::channel();
    let writer = Owned(tokio::spawn(async move {
        let _writing = writing;
        write(sink, outbound_rx, overflow, bound).await;
    }));
    (writer, written_off)
}

async fn ended_or_ungreeted(
    lifetime: Lifetime<impl Future<Output = ()>>,
    greeting: oneshot::Receiver<()>,
) {
    let ungreeted = async {
        let Some(within) = lifetime.initialize_within else {
            return std::future::pending().await;
        };
        tokio::select! {
            () = tokio::time::sleep(within) => {
                tracing::info!("closing a connection that did not initialize in time");
            }
            greeted = greeting => {
                if greeted.is_ok() {
                    std::future::pending::<()>().await;
                }
            }
        }
    };
    tokio::select! {
        () = lifetime.ended => {}
        () = ungreeted => {}
    }
}

/// Why a connection's forwarder stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cut {
    Open,
    Ended,
    Stopping,
}

/// What a connection's request loop is handed when it opens.
struct Opening {
    origin: Origin,
    /// Fired once the first `initialize` is answered.
    greeted: Option<oneshot::Sender<()>>,
    /// How long one write may take, as [`Backend::write_within`] answers for the client.
    write_bound: watch::Sender<Option<Duration>>,
    /// Stops the forwarder, which the session waits on before it closes.
    cut: watch::Receiver<Cut>,
    /// Dropped once the forwarder has stopped.
    forwarding: Option<oneshot::Sender<()>>,
}

impl Default for Opening {
    fn default() -> Self {
        Self {
            origin: Origin::default(),
            greeted: None,
            write_bound: watch::Sender::default(),
            cut: watch::channel(Cut::Open).1,
            forwarding: None,
        }
    }
}

/// A task that goes with the session that spawned it, so a session dropped
/// mid-request does not leave its backend held by the request.
struct Owned(tokio::task::JoinHandle<()>);

impl Drop for Owned {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Requests take effect in the order they arrive and are answered as they finish; notifications
/// are acted on as read.
async fn answer_in_order<B: Backend>(
    backend: Arc<B>,
    mut received: mpsc::Receiver<Vec<u8>>,
    outbound: Outbox,
    mut opening: Opening,
) {
    let mut greeted: Option<Arc<Greeted<B::Client>>> = None;
    let mut repeatable = true;
    let mut held = VecDeque::new();
    let mut queued = Queued::default();
    let mut order = EffectOrder::default();
    loop {
        queued.reap();
        let decoded = match held.pop_front() {
            Some(decoded) => decoded,
            None => match received.recv().await {
                Some(line) => decode_line(&line),
                None => return,
            },
        };
        let envelope = match decoded {
            Err(error) => {
                send(&outbound, &Envelope::error_without_id(error));
                continue;
            }
            Ok(envelope) => envelope,
        };
        if settled_alone(&envelope, greeted.as_deref(), &backend, &mut queued) {
            continue;
        }
        let (id, method, params) = match envelope {
            Envelope::Request { id, method, params } => (id, method, params),
            Envelope::Notification { method, params } => {
                if let Some(greeting) = greeted.as_deref()
                    && !greeting.ignores(&*backend, &method, params.as_ref())
                {
                    notified(&*backend, &greeting.client, method, params).await;
                }
                continue;
            }
            _ => continue,
        };
        if method == method::INITIALIZE {
            if repeatable {
                let request = (id, params.as_ref());
                answer_initialize(&backend, &mut greeted, request, &outbound, &mut opening).await;
            } else {
                send(
                    &outbound,
                    &Envelope::error(id, RpcError::already_initialized()),
                );
            }
            continue;
        }
        let Some(greeting) = &greeted else {
            send(
                &outbound,
                &Envelope::error(id, RpcError::initialize_required(&method)),
            );
            continue;
        };
        repeatable = false;
        let params = Envelope::params_or_null(params.as_ref());
        let refused = backend
            .admit(&greeting.client, &method, &params)
            .and_then(|()| greeting.refusal(&method, &params).map_or(Ok(()), Err));
        if let Err(refused) = refused {
            send(&outbound, &Envelope::error(id, refused));
            continue;
        }
        if served_beside(&method) || backend_serves_beside(&*backend, &method, &params) {
            let request = (id, method, params);
            queued.run_beside(request, Arc::clone(&backend), greeting, &outbound);
            continue;
        }
        let lane = if queued.answering.len() < INBOUND_DEPTH {
            Lane::of(&method, &params)
        } else {
            Lane::Exclusive
        };
        let (admitted, effected) = order.admit(&lane);
        if let Some(effected) = effected {
            let greeting = Arc::clone(greeting);
            let request = LaneRequest {
                id,
                method,
                params,
                admitted,
                effected,
            };
            queued.run(request, Arc::clone(&backend), greeting, &outbound);
            continue;
        }
        let mut meanwhile = Meanwhile {
            backend: &backend,
            greeting,
            received: &mut received,
            held: &mut held,
            queued: &mut queued,
            outbound: &outbound,
        };
        let request = (id, method, params);
        answer_exclusive(&mut meanwhile, &backend, greeting, request, admitted).await;
    }
}

/// Whether `method` waits on an agent or a person and on none of the connection's requests, so
/// it holds none of them either.
fn served_beside(method: &str) -> bool {
    matches!(
        method,
        method::AUTH_STATUS | method::AUTH_LOGIN | method::AUTH_LOGOUT
    )
}

/// [`Backend::serves_beside`], but for a `session/options` naming a session, which keeps its order.
fn backend_serves_beside<B: Backend>(backend: &B, method: &str, params: &Value) -> bool {
    let names_a_session = method == method::SESSION_OPTIONS
        && params.get("sessionId").is_some_and(|id| !id.is_null());
    !names_a_session && backend.serves_beside(method)
}

/// Acts on a `$/cancel_request` or a response, neither of which waits on a request before it.
fn settled_alone<B: Backend>(
    envelope: &Envelope,
    greeted: Option<&Greeted<B::Client>>,
    backend: &Arc<B>,
    queued: &mut Queued,
) -> bool {
    match envelope {
        Envelope::Notification { method, params } if method == CANCEL_REQUEST => {
            if let Some(request_id) = cancel_request_id(params.as_ref()) {
                queued.withdraw(&request_id);
            }
            true
        }
        Envelope::Response { id, payload } => {
            if let (Some(greeting), Some(id)) = (greeted, id) {
                greeting.answer_question(backend, id, payload.clone());
            }
            true
        }
        _ => false,
    }
}

/// Serves a request outside any session's lane once every request before it took effect,
/// holding the requests read meanwhile until it is answered.
async fn answer_exclusive<B: Backend>(
    meanwhile: &mut Meanwhile<'_, B>,
    backend: &Arc<B>,
    greeting: &Greeted<B::Client>,
    (id, method, params): (RequestId, String, Value),
    mut admitted: futures::future::BoxFuture<'static, ()>,
) {
    let mut asked = Asked {
        id: &id,
        withdraw: None,
        queued: None,
    };
    meanwhile.serve(&mut admitted, &mut asked).await;
    if method == method::PROMPT {
        let (withdraw, signal, withdrawal) = Withdrawal::new();
        let mut answering = Box::pin(waiting_on_a_turn(Arc::clone(backend), params, withdrawal));
        let mut asked = Asked {
            id: &id,
            withdraw: Some(withdraw),
            queued: Some(signal),
        };
        let reply = meanwhile.serve(&mut answering, &mut asked).await;
        let withdraw = asked.withdraw.take();
        match reply {
            Some(reply) => send(meanwhile.outbound, &response(id, reply)),
            None => meanwhile
                .queued
                .detach(id, withdraw, answering, meanwhile.outbound),
        }
    } else {
        let ordered = greeting
            .order
            .behind(Question::answered_by(&method, &params));
        let set_up = greeting.setting_up(&method, &params);
        let answering = reply_to(&**backend, greeting, &method, params);
        let mut answering = std::pin::pin!(answering);
        let mut asked = Asked {
            id: &id,
            withdraw: None,
            queued: None,
        };
        let reply = meanwhile.serve(&mut answering, &mut asked).await;
        greeting.settle(&**backend, set_up.as_ref(), reply.as_ref());
        if let Some(reply) = reply {
            ordered.caught_up().await;
            let after = backend.after_reply(&greeting.client, &method, reply.is_ok());
            send(meanwhile.outbound, &response(id, reply));
            if let Some(after) = after {
                let (written, flushed) = oneshot::channel();
                meanwhile.outbound.push(Outbound::Flushed(written));
                let _ = flushed.await;
                after.await;
            }
        }
        // After the reply, so the questions a resume makes the forwarder ask follow its result.
        let settled = greeting.delivery.borrow().active().clone();
        greeting.active.send_if_modified(|active| {
            let changed = *active != settled;
            *active = settled;
            changed
        });
        greeting.hold.release();
    }
}

/// A prompt in its session's lane: withdrawn while it waits on the requests before it, and
/// releasing the requests after it once the backend queues it.
async fn prompted<B: Backend>(
    backend: Arc<B>,
    params: Value,
    mut admitted: futures::future::BoxFuture<'static, ()>,
    effected: Effected,
    signal: oneshot::Receiver<()>,
    mut withdrawal: Withdrawal,
) -> Reply {
    tokio::select! {
        // A keyed retry withdrawn once admitted withdraws the prompt every request shares.
        biased;
        () = &mut admitted => {}
        () = withdrawal.requested() => {
            // The requests behind it still wait on the ones before it.
            tokio::spawn(async move {
                admitted.await;
                drop(effected);
            });
            return Err(RpcError::request_cancelled(
                "withdrawn before it was handed to the agent",
            ));
        }
    }
    let mut effected = Some(effected);
    let mut signal = Some(signal);
    let mut answering = std::pin::pin!(waiting_on_a_turn(backend, params, withdrawal));
    loop {
        tokio::select! {
            reply = &mut answering => return reply,
            true = queued_behind_a_turn(&mut signal) => {
                effected.take();
            }
        }
    }
}

/// A prompt, which the backend may accept and then hold until a turn takes it.
async fn waiting_on_a_turn<B: Backend>(
    backend: Arc<B>,
    params: Value,
    withdrawal: Withdrawal,
) -> Reply {
    let prompt: PromptRequest = decode(params)?;
    match prompt.idempotency_key.clone() {
        Some(key) => keyed(backend, &key, prompt, withdrawal).await,
        None => inserted(&*backend, prompt, withdrawal).await,
    }
}

async fn inserted(backend: &impl Backend, prompt: PromptRequest, withdrawal: Withdrawal) -> Reply {
    let delivery = prompt.delivery()?;
    backend.prompt(prompt, delivery, withdrawal).await
}

/// <https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#retrying-a-prompt>
async fn keyed<B: Backend>(
    backend: Arc<B>,
    key: &IdempotencyKey,
    prompt: PromptRequest,
    withdrawal: Withdrawal,
) -> Reply {
    let (submitting, mut attempt) = backend.submissions().attempt(&prompt.session_id.0, key);
    let mut withdrawal = match submitting {
        Some(submitting) => {
            let (withdraw, shared, own) = withdrawal.shared();
            submitting.admit(withdraw);
            let backend = Arc::clone(&backend);
            // A task of its own, so a client that hangs up leaves its retry an answer.
            tokio::spawn(async move {
                submitting.answer(inserted(&*backend, prompt, shared).await);
            });
            own
        }
        None => withdrawal,
    };
    if let Some(withdraw) = attempt.admitted().await? {
        // A retry holds nothing the requests after it wait on.
        if let Some(queued) = withdrawal.queued() {
            let _ = queued.send(());
        }
        tokio::select! {
            reply = attempt.answered() => return reply,
            () = withdrawal.requested() => withdraw.request(),
        }
    }
    attempt.answered().await
}

/// A request in a session's lane, admitted behind that session's earlier requests.
struct LaneRequest {
    id: RequestId,
    method: String,
    params: Value,
    admitted: futures::future::BoxFuture<'static, ()>,
    effected: Effected,
}

/// The requests answered while the requests after them are served: a session's lane requests,
/// and the prompts a backend accepted while a turn ran, each answered when a turn takes it.
#[derive(Default)]
struct Queued {
    withdraws: HashMap<RequestId, oneshot::Sender<()>>,
    answering: JoinSet<()>,
}

impl Queued {
    /// Runs `request` once its session's earlier requests took effect, and answers it when it
    /// finishes. A prompt takes effect once inserted, so its successors need not wait its turn.
    fn run<B: Backend>(
        &mut self,
        request: LaneRequest,
        backend: Arc<B>,
        greeting: Arc<Greeted<B::Client>>,
        outbound: &Outbox,
    ) {
        let LaneRequest {
            id,
            method,
            params,
            admitted,
            effected,
        } = request;
        let outbound = outbound.clone();
        if method != method::PROMPT {
            self.answering.spawn(async move {
                admitted.await;
                let reply = reply_to(&*backend, &greeting, &method, params).await;
                send(&outbound, &response(id, reply));
                drop(effected);
            });
            return;
        }
        let (withdraw, signal, withdrawal) = Withdrawal::new();
        self.withdraws.insert(id.clone(), withdraw);
        self.answering.spawn(async move {
            let reply = prompted(backend, params, admitted, effected, signal, withdrawal).await;
            send(&outbound, &response(id, reply));
        });
    }

    fn detach(
        &mut self,
        id: RequestId,
        withdraw: Option<oneshot::Sender<()>>,
        answering: impl Future<Output = Reply> + Send + 'static,
        outbound: &Outbox,
    ) {
        if let Some(withdraw) = withdraw {
            self.withdraws.insert(id.clone(), withdraw);
        }
        let outbound = outbound.clone();
        self.answering.spawn(async move {
            let reply = answering.await;
            send(&outbound, &response(id, reply));
        });
    }

    /// Answers a request served beside the others, or a login through what it asks the client.
    fn run_beside<B: Backend>(
        &mut self,
        (id, method, params): (RequestId, String, Value),
        backend: Arc<B>,
        greeting: &Arc<Greeted<B::Client>>,
        outbound: &Outbox,
    ) {
        let (withdraw, withdrawn) = oneshot::channel();
        self.withdraws.insert(id.clone(), withdraw);
        let outbound = outbound.clone();
        let (asks, ending) =
            RequestAsks::new(id.clone(), Arc::clone(&greeting.asked), outbound.clone());
        let greeting = Arc::clone(greeting);
        self.answering.spawn(async move {
            let answered = async {
                if method == method::AUTH_LOGIN {
                    backend.auth_login(decode(params)?, asks).await
                } else {
                    reply_to(&*backend, &greeting, &method, params).await
                }
            };
            let reply = tokio::select! {
                reply = answered => reply,
                Ok(()) = withdrawn => Err(RpcError::request_cancelled("the request was cancelled")),
            };
            drop(ending);
            send(&outbound, &response(id, reply));
        });
    }

    /// Read off each sender, since a client may have used an answered request's id again.
    fn reap(&mut self) {
        while self.answering.try_join_next().is_some() {}
        self.withdraws.retain(|_, withdraw| !withdraw.is_closed());
    }

    fn withdraw(&mut self, id: &RequestId) -> bool {
        self.withdraws
            .remove(id)
            .is_some_and(|withdraw| withdraw.send(()).is_ok())
    }
}

async fn answer_initialize<B: Backend>(
    backend: &Arc<B>,
    greeted: &mut Option<Arc<Greeted<B::Client>>>,
    (id, params): (RequestId, Option<&Value>),
    outbound: &Outbox,
    opening: &mut Opening,
) {
    let params = || Envelope::params_or_null(params);
    let reply = match handshake(&**backend, &opening.origin, params()).await {
        Ok(answered) => answered,
        Err(error) => {
            send(outbound, &Envelope::error(id, error));
            return;
        }
    };
    let request = match read_request(params()) {
        Ok(request) => request,
        Err(error) => {
            send(outbound, &Envelope::error(id, error));
            return;
        }
    };
    let declares_uniji = request.declares_uniji();
    let promoted = Delivery::promoted(declares_uniji)
        .hearing_suggestions(request.capabilities.declares_prompt_suggestions())
        .hearing_rewinds(request.capabilities.declares_rewind());
    let forms = request.capabilities.declares_forms();
    let urls = request.capabilities.declares_urls();
    if let Some(greeting) = greeted {
        let reconnected = Arc::get_mut(greeting)
            .ok_or_else(RpcError::already_initialized)
            .and_then(|greeting| backend.reconnected(&mut greeting.client, &request));
        if let Err(refused) = reconnected {
            send(outbound, &Envelope::error(id, refused));
            return;
        }
        opening
            .write_bound
            .send_replace(backend.write_within(&greeting.client));
        let answers = Answerable::of(&**backend, &greeting.client);
        let mut asked = lock(&greeting.asked);
        asked.shows_forms(forms && answers.elicitations);
        asked.shows_urls(urls && answers.elicitations);
        asked.withhold_permissions(!answers.permissions);
        drop(asked);
        // The forwarder borrows this across each send, so nothing it judged by the replaced
        // parameters follows the result.
        greeting.delivery.send_modify(|delivery| {
            *delivery = promoted.clone();
            send(outbound, &Envelope::result(id, reply));
        });
        return;
    }
    let client = match backend.connected(&opening.origin, &request) {
        Ok(client) => client,
        Err(refused) => {
            send(outbound, &Envelope::error(id, refused));
            return;
        }
    };
    opening
        .write_bound
        .send_replace(backend.write_within(&client));
    let events = backend.greet().await;
    let (replays, requests) = mpsc::unbounded_channel();
    let (hold, holds) = SnapshotHold::new();
    let (order, pace) = ReplyOrder::new();
    let accounts = AccountsFeed::default();
    let (delivery, delivering) = watch::channel(promoted);
    let (active, activity) = watch::channel(ActiveSessions::default());
    let answers = Answerable::of(&**backend, &client);
    let mut asking = questions::Asked::default();
    asking.shows_forms(forms && answers.elicitations);
    asking.shows_urls(urls && answers.elicitations);
    asking.withhold_permissions(!answers.permissions);
    let asked = Arc::new(std::sync::Mutex::new(asking));
    let notices = backend.notices(&client);
    let link = backend.upstream_link();
    greeted.replace(Arc::new(Greeted {
        client,
        replays,
        hold,
        order,
        accounts: accounts.clone(),
        delivery,
        active,
        asked: Arc::clone(&asked),
    }));
    send(outbound, &Envelope::result(id, reply));
    if let Some(greeted) = opening.greeted.take() {
        let _ = greeted.send(());
    }
    let closing = Closing {
        cut: Some(opening.cut.clone()),
        notices,
        link,
        _forwarding: opening.forwarding.take(),
    };
    tokio::spawn(forward(
        Arc::clone(backend),
        events,
        requests,
        (holds, pace, accounts, delivering),
        Questioning { activity, asked },
        closing,
        outbound.clone(),
    ));
}

/// The questions a client may answer, so is asked.
struct Answerable {
    permissions: bool,
    elicitations: bool,
}

impl Answerable {
    fn of<B: Backend>(backend: &B, client: &B::Client) -> Self {
        let may = |method| backend.admit(client, method, &Value::Null).is_ok();
        Self {
            permissions: may(method::PERMISSION_RESPOND),
            elicitations: may(method::ELICITATION_RESPOND),
        }
    }
}

fn response(id: RequestId, reply: Reply) -> Envelope {
    match reply {
        Ok(result) => Envelope::result(id, result),
        Err(error) => Envelope::error(id, error),
    }
}

async fn reply_to<B: Backend>(
    backend: &B,
    greeting: &Greeted<B::Client>,
    method: &str,
    params: Value,
) -> Reply {
    let subscribes = backend.advertises_accounts() || !backend.topics().is_empty();
    if subscribes && method == method::SUBSCRIBE {
        return subscribe(backend, greeting, params).await;
    }
    let held = match replaying_from(method, &params)? {
        Some((session_id, replaying)) => {
            Some(hold_for_replay(&greeting.replays, session_id, replaying).await?)
        }
        None => None,
    };
    let reply = dispatch_serving(backend, &greeting.client, method, params, &greeting.hold).await;
    match (reply, held) {
        (Ok(answer), Some(held)) => held.replay(backend).await.map(|()| answer),
        (reply, _) => reply,
    }
}

/// The protocol specification's *Accounts* page, § The `accounts` topic.
async fn subscribe<B: Backend>(backend: &B, greeting: &Greeted<B::Client>, params: Value) -> Reply {
    let SubscribeRequest { topic } = decode(params)?;
    if topic.session_id().is_some() {
        return Err(RpcError::invalid_params(format!(
            "`{topic}` is not a topic this server serves: a session's events follow its activity on the connection"
        )));
    }
    if topic == Topic::Accounts && backend.advertises_accounts() {
        let seq = backend.accounts(&greeting.hold).await.seq;
        greeting.accounts.follow(seq);
        return encode(&SubscribeResponse { topic, seq });
    }
    // Begun before the seq is read and released once the reply is queued, so no event above
    // the seq is judged by the old topics.
    greeting.hold.begin();
    let Some(seq) = backend.topic_seq(&topic) else {
        return Err(RpcError::invalid_params(format!(
            "`{topic}` is not a topic this server serves"
        )));
    };
    greeting
        .delivery
        .send_modify(|delivery| delivery.subscribe(topic.clone(), seq));
    encode(&SubscribeResponse { topic, seq })
}

/// ACP's protocol-level notification asking that a request be cancelled.
pub const CANCEL_REQUEST: &str = uniji_protocol::question::CANCEL_REQUEST;

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct CancelRequestParams {
    request_id: RequestId,
}

/// The request a `$/cancel_request` names, when its params decode.
pub fn cancel_request_id(params: Option<&Value>) -> Option<RequestId> {
    serde_json::from_value::<CancelRequestParams>(Envelope::params_or_null(params))
        .ok()
        .map(|cancel| cancel.request_id)
}

/// The request being answered and, if it is a prompt, how to withdraw it and
/// how its backend says it queued.
struct Asked<'a> {
    id: &'a RequestId,
    withdraw: Option<oneshot::Sender<()>>,
    queued: Option<oneshot::Receiver<()>>,
}

/// Resolves `true` once, when the backend queues the prompt; never if it does not.
async fn queued_behind_a_turn(signal: &mut Option<oneshot::Receiver<()>>) -> bool {
    let Some(receiver) = signal.as_mut() else {
        return std::future::pending().await;
    };
    let queued = receiver.await.is_ok();
    *signal = None;
    queued
}

/// What a connection sends while one of its requests is being served.
struct Meanwhile<'a, B: Backend> {
    backend: &'a Arc<B>,
    greeting: &'a Greeted<B::Client>,
    received: &'a mut mpsc::Receiver<Vec<u8>>,
    held: &'a mut VecDeque<Result<Envelope, RpcError>>,
    queued: &'a mut Queued,
    outbound: &'a Outbox,
}

impl<B: Backend> Meanwhile<'_, B> {
    /// Notifications and answers to questions are acted on as they are read, alongside the
    /// answer, which may hold a lock a cancel needs or wait on a question; requests wait their
    /// turn. `None` once the backend queues the prompt behind a turn, still answering.
    async fn serve<T>(
        &mut self,
        answering: &mut (impl Future<Output = T> + Unpin),
        asked: &mut Asked<'_>,
    ) -> Option<T> {
        let backend = &**self.backend;
        let Asked {
            id,
            withdraw,
            queued,
        } = asked;
        let mut cancelling = FuturesUnordered::new();
        let mut reading = true;
        let reply = loop {
            tokio::select! {
                reply = &mut *answering => break Some(reply),
                true = queued_behind_a_turn(queued) => break None,
                Some(()) = cancelling.next(), if !cancelling.is_empty() => {}
                line = self.received.recv(), if reading && self.held.len() < INBOUND_DEPTH => {
                    let Some(line) = line else {
                        reading = false;
                        continue;
                    };
                    match decode_line(&line) {
                        Ok(Envelope::Notification { method, params }) if method == CANCEL_REQUEST => {
                            self.withdraw(params.as_ref(), id, withdraw);
                        }
                        Ok(Envelope::Notification { method, params }) => {
                            if !self.greeting.ignores(backend, &method, params.as_ref()) {
                                cancelling.push(notified(backend, &self.greeting.client, method, params));
                            }
                        }
                        Ok(Envelope::Response { id: answered, payload }) => {
                            if let Some(answered) = answered {
                                self.greeting.answer_question(self.backend, &answered, payload);
                            }
                        }
                        decoded => self.held.push_back(decoded),
                    }
                }
            }
        };
        while cancelling.next().await.is_some() {}
        reply
    }

    /// A prompt still queued is withdrawn, and so is a login. Either is while held unread. A
    /// prompt running is left to finish.
    fn withdraw(
        &mut self,
        params: Option<&Value>,
        asked: &RequestId,
        withdraw: &mut Option<oneshot::Sender<()>>,
    ) {
        let Some(request_id) = cancel_request_id(params) else {
            return;
        };
        if request_id == *asked {
            if let Some(withdraw) = withdraw.take() {
                let _ = withdraw.send(());
            }
            return;
        }
        if self.queued.withdraw(&request_id) {
            return;
        }
        let unread = self.held.iter().position(|decoded| {
            matches!(decoded, Ok(Envelope::Request { id, method, .. })
                if *id == request_id
                    && (method == method::PROMPT || served_beside(method)))
        });
        if let Some(at) = unread {
            self.held.remove(at);
            let withdrawn =
                RpcError::request_cancelled("withdrawn before it was handed to the agent");
            send(self.outbound, &Envelope::error(request_id, withdrawn));
        }
    }
}

/// A notification is never answered, so a refused one sends nothing.
async fn notified<B: Backend>(
    backend: &B,
    client: &B::Client,
    method: String,
    params: Option<Value>,
) {
    let params = Envelope::params_or_null(params.as_ref());
    if backend.admit(client, &method, &params).is_err() {
        return;
    }
    if method == uniji_protocol::notification::CLIENT_PRESENCE {
        if let Ok(presence) = decode(params) {
            backend.presence(client, presence).await;
        } else {
            tracing::debug!("a presence notification did not decode");
        }
        return;
    }
    if method != uniji_protocol::notification::CANCEL {
        return;
    }
    let cancelled = match decode(params) {
        Ok(cancel) => backend.cancel(cancel).await,
        Err(undecodable) => Err(undecodable),
    };
    if let Err(refused) = cancelled {
        tracing::debug!(
            code = refused.code,
            "a session/cancel notification changed nothing"
        );
    }
}

struct Greeted<C> {
    client: C,
    /// How a `session/resume` asks the connection's forwarder to replay.
    replays: mpsc::UnboundedSender<ReplayRequest>,
    hold: SnapshotHold,
    order: ReplyOrder,
    accounts: AccountsFeed,
    /// What the connection receives, and the sessions active on it.
    delivery: watch::Sender<Delivery>,
    /// The sessions `delivery` holds active, published after each reply to the forwarder, which
    /// asks the connection the questions of each.
    active: watch::Sender<ActiveSessions>,
    asked: Arc<std::sync::Mutex<questions::Asked>>,
}

impl<C> Greeted<C> {
    /// `-32002` for a session-scoped request naming a session not active on the connection.
    fn refusal(&self, method: &str, params: &Value) -> Option<RpcError> {
        self.delivery.borrow().active().refusal(method, params)
    }

    /// Whether `method` is a `session/cancel` naming a session not active on the connection,
    /// a sub-agent's standing for its root.
    fn ignores(&self, backend: &impl Backend, method: &str, params: Option<&Value>) -> bool {
        let params = Envelope::params_or_null(params);
        let root = params
            .get("sessionId")
            .and_then(Value::as_str)
            .and_then(|session_id| backend.root_of(session_id));
        let checked = root.map_or(params, |root| serde_json::json!({ "sessionId": root }));
        self.delivery.borrow().active().ignores(method, &checked)
    }

    /// Serves a client's response to a question it was asked as the respond method it stands
    /// for. The client is told nothing of the outcome: a response has no response.
    fn answer_question<B: Backend<Client = C>>(
        &self,
        backend: &Arc<B>,
        id: &RequestId,
        payload: ResponsePayload,
    ) {
        let Some(payload) = backend.take_response(&self.client, id, payload) else {
            return;
        };
        let answer = lock(&self.asked).answered(id, payload);
        let backend = Arc::clone(backend);
        let served = async move {
            let reply = match answer? {
                Ok(Answer::Permission(answer)) => backend.respond_permission(answer).await,
                Ok(Answer::Elicitation(answer)) => backend.respond_elicitation(answer).await,
                Ok(_) => return None,
                Err(refused) => Err(refused),
            };
            reply.err()
        };
        tokio::spawn(async move {
            if let Some(refused) = served.await {
                tracing::debug!(code = refused.code, "a question's answer was refused");
            }
        });
    }

    /// Holds what `method` may set up, before it runs.
    fn setting_up(&self, method: &str, params: &Value) -> Option<SetUpVerb> {
        let verb = SetUpVerb::of(method, params)?;
        self.delivery
            .send_modify(|delivery| delivery.setting_up(&verb));
        Some(verb)
    }

    /// Applies what `verb` set up or ended, before its reply is written.
    fn settle(&self, backend: &impl Backend, verb: Option<&SetUpVerb>, reply: Option<&Reply>) {
        let Some(verb) = verb else { return };
        let result = reply.and_then(|reply| reply.as_ref().ok());
        let through = result
            .and_then(|result| Delivery::set_up_session(verb, result))
            .and_then(|session_id| Some((backend.options_through(&session_id)?, session_id)));
        self.delivery.send_modify(|delivery| {
            delivery.answered(verb, result);
            if let Some((through, session_id)) = &through {
                delivery.settle_config(session_id, *through);
            }
        });
    }
}

/// Sent before the resume is dispatched: the forwarder holds every event from
/// `held` until `go` says whether to replay, so none lands between the request
/// and `replay_complete`.
struct ReplayRequest {
    session_id: String,
    replaying: Replaying,
    held: tokio::sync::oneshot::Sender<()>,
    go: tokio::sync::oneshot::Receiver<bool>,
    done: tokio::sync::oneshot::Sender<Result<(), RpcError>>,
}

/// A replay the forwarder holds for, from before the resume is dispatched.
/// Dropping it releases the forwarder with nothing replayed.
struct HeldReplay {
    session_id: String,
    replaying: Replaying,
    go: tokio::sync::oneshot::Sender<bool>,
    written: tokio::sync::oneshot::Receiver<Result<(), RpcError>>,
}

fn forwarder_stopped() -> RpcError {
    RpcError::internal_error("the connection's forwarder has stopped")
}

async fn hold_for_replay(
    replays: &mpsc::UnboundedSender<ReplayRequest>,
    session_id: String,
    replaying: Replaying,
) -> Result<HeldReplay, RpcError> {
    let (held, holding) = tokio::sync::oneshot::channel();
    let (go, going) = tokio::sync::oneshot::channel();
    let (done, written) = tokio::sync::oneshot::channel();
    replays
        .send(ReplayRequest {
            session_id: session_id.clone(),
            replaying,
            held,
            go: going,
            done,
        })
        .map_err(|_| forwarder_stopped())?;
    holding.await.map_err(|_| forwarder_stopped())?;
    Ok(HeldReplay {
        session_id,
        replaying,
        go,
        written,
    })
}

impl HeldReplay {
    async fn replay(self, backend: &impl Backend) -> Result<(), RpcError> {
        if self.replaying == Replaying::History {
            backend.seed_known(&self.session_id).await?;
        }
        self.go.send(true).map_err(|_| forwarder_stopped())?;
        self.written.await.map_err(|_| forwarder_stopped())?
    }
}

/// The session a `session/resume` replays before it is answered, and what of it.
fn replaying_from(method: &str, params: &Value) -> Result<Option<(String, Replaying)>, RpcError> {
    if method != method::RESUME {
        return Ok(None);
    }
    let Ok(resume) = serde_json::from_value::<ResumeSessionRequest>(params.clone()) else {
        return Ok(None);
    };
    let replaying = Replaying::of(&resume)?;
    Ok(Some((resume.session_id, replaying)))
}

/// <https://agentclientprotocol.com/protocol/v2/transports#no-batches>
pub const BATCH_REFUSED: &str = "JSON-RPC batches are not accepted; send each message alone";

/// A line that is not JSON is a parse error; JSON that is not a message, a batch
/// included, is an invalid request.
fn decode_line(line: &[u8]) -> Result<Envelope, RpcError> {
    let value = serde_json::from_slice::<Value>(line)
        .map_err(|error| RpcError::parse_error(error.to_string()))?;
    if value.is_array() {
        return Err(RpcError::invalid_request(BATCH_REFUSED));
    }
    serde_json::from_value(value).map_err(|error| RpcError::invalid_request(error.to_string()))
}

async fn write(
    mut sink: impl LineSink,
    mut outbound_rx: mpsc::Receiver<Outbound>,
    overflow: Overflow,
    bound: watch::Receiver<Option<Duration>>,
) {
    let drained = async {
        while let Some(message) = outbound_rx.recv().await {
            match message {
                Outbound::Line(line) => {
                    let within = *bound.borrow();
                    if write_within(&mut sink, line, within).await.is_err() {
                        overflow.raise();
                        return false;
                    }
                }
                Outbound::Flushed(written) => {
                    let _ = written.send(());
                }
                Outbound::Close => return true,
            }
        }
        true
    };
    tokio::select! {
        closing = drained => if closing { let _ = sink.close().await; },
        // A peer that stopped reading would block the close handshake too.
        () = overflow.raised() => {}
    }
}

/// A write past `within` fails. With no bound, a write past [`SLOW_PEER_WRITE`] is reported and
/// waited out.
async fn write_within(
    sink: &mut impl LineSink,
    line: String,
    within: Option<Duration>,
) -> Result<()> {
    if let Some(within) = within {
        return tokio::time::timeout(within, sink.write_line(line))
            .await
            .unwrap_or_else(|_| {
                tracing::warn!("a bounded connection did not accept a write in time; dropping it");
                Err(anyhow!("timed out writing to a bounded connection"))
            });
    }
    let started = std::time::Instant::now();
    let write = sink.write_line(line);
    tokio::pin!(write);
    let Ok(written) = tokio::time::timeout(SLOW_PEER_WRITE, &mut write).await else {
        tracing::warn!(
            after_ms = SLOW_PEER_WRITE.as_millis(),
            "a client has not accepted a write; its connection is parked and will close if it lags"
        );
        let written = write.await;
        tracing::warn!(
            parked_ms = started.elapsed().as_millis(),
            "a parked client accepted its write"
        );
        return written;
    };
    written
}

fn send(outbound: &Outbox, envelope: &Envelope) {
    queue(outbound, envelope);
}

/// Whether `envelope` went into the queue.
fn queue(outbound: &Outbox, envelope: &Envelope) -> bool {
    match encode_message(envelope) {
        Ok(line) => outbound.push(Outbound::Line(line)),
        Err(error) => {
            tracing::warn!("{error:#}; closing the connection");
            outbound.push(Outbound::Close);
            false
        }
    }
}

fn send_all(outbound: &Outbox, envelopes: impl IntoIterator<Item = Envelope>) {
    for envelope in envelopes {
        send(outbound, &envelope);
    }
}

fn lock<T>(held: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    held.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The backend's agents, each naming it.
async fn advertised_agents(backend: &impl Backend) -> Vec<AdvertisedAgent> {
    let mut agents = backend.adapters().await;
    let id = backend.identity().id;
    for agent in &mut agents {
        agent.backend = Some(id.clone());
    }
    agents
}

pub(crate) async fn handshake(
    backend: &impl Backend,
    origin: &Origin,
    params: Value,
) -> Result<Value, RpcError> {
    let adapters = advertised_agents(backend).await;
    let mut result = initialize(
        params,
        backend.implementation(),
        backend.capabilities_for(origin),
        &adapters,
        backend.advertises_accounts(),
    )?;
    result
        .capabilities
        .declare(key::BACKENDS, json!([backend.identity()]));
    let mut topics: Vec<String> = backend.topics().iter().map(ToString::to_string).collect();
    if backend.advertises_accounts() {
        let role = backend.accounts_capability();
        result.capabilities.declare(key::ACCOUNTS, json!(role));
        topics.push(Topic::Accounts.to_string());
    }
    if !topics.is_empty() {
        let declared = SubscriptionsCapability { topics };
        result
            .capabilities
            .declare(key::SUBSCRIPTIONS, json!(declared));
    }
    if let Some(home) = backend.home() {
        result.capabilities.declare(key::HOME, json!(home));
    }
    if let Some(cwd) = backend.default_cwd() {
        result.capabilities.declare(key::DEFAULT_CWD, json!(cwd));
    }
    if let Some(upstream) = backend.upstream() {
        result.capabilities.declare(key::UPSTREAM, json!(upstream));
    }
    if let Some(push) = backend.push() {
        result.capabilities.declare(key::PUSH, json!(push));
    }
    encode(&result)
}

/// The `initialize` result for `params`.
///
/// # Errors
///
/// `INVALID_PARAMS` when `params` do not decode, and an
/// unsupported-version error when no version of ACP or of the Uniji protocol is agreed.
pub fn initialize(
    params: Value,
    info: Implementation,
    own: AgentCapabilities,
    adapters: &[AdvertisedAgent],
    accounts: bool,
) -> Result<InitializeResponse, RpcError> {
    let params = read_request(params)?;
    promote(params.version_or_ours(), info, own, adapters, accounts)
}

fn promote(
    caller: UnijiVersion,
    info: Implementation,
    own: AgentCapabilities,
    adapters: &[AdvertisedAgent],
    accounts: bool,
) -> Result<InitializeResponse, RpcError> {
    let agreed = negotiate(caller, protocol_version())
        .map_err(|mismatch| RpcError::unsupported_protocol_version(mismatch.to_string()))?;
    let mut capabilities = AgentCapabilities::new();
    capabilities.extend(own);
    capabilities.declare(key::AGENTS, json!(adapters));
    capabilities.declare(key::AGENT_LIST, json!({}));
    if accounts {
        capabilities.declare(key::ACCOUNTS, json!(AccountsCapability::default()));
        capabilities.declare(key::SUBSCRIPTIONS, json!(accounts::subscriptions()));
    }
    let result = InitializeResponse::uniji_server(
        info,
        capabilities,
        &InitializeResponseMeta { version: agreed },
    );
    Ok(result)
}

fn encode(result: &impl Serialize) -> Result<Value, RpcError> {
    serde_json::to_value(result).map_err(|error| RpcError::internal_error(error.to_string()))
}

fn decode<T: DeserializeOwned>(params: Value) -> Result<T, RpcError> {
    serde_json::from_value(params).map_err(|error| RpcError::invalid_params(error.to_string()))
}

fn decode_optional<T: DeserializeOwned + Default>(params: Value) -> Result<T, RpcError> {
    if params.is_null() {
        return Ok(T::default());
    }
    decode(params)
}

/// Answers the request `name` with `backend`. A prompt's
/// `idempotencyKey` is read by a connection alone.
///
/// # Errors
///
/// A refusal of params that do not decode, or of an
/// unknown method, and whatever the backend refuses.
pub async fn dispatch<B: Backend>(
    backend: &B,
    client: &B::Client,
    name: &str,
    params: Value,
) -> Reply {
    dispatch_serving(backend, client, name, params, &SnapshotHold::none()).await
}

async fn dispatch_serving<B: Backend>(
    backend: &B,
    client: &B::Client,
    name: &str,
    params: Value,
    hold: &SnapshotHold,
) -> Reply {
    match name {
        method::LIST_SESSIONS => {
            let params = uniji_protocol::session::decode_list_sessions(params)
                .map_err(|error| RpcError::invalid_params(error.to_string()))?;
            backend.list_sessions(params).await
        }
        method::OPEN_SESSION => backend.open_session(decode(params)?, hold).await,
        method::PAGE => backend.page(decode(params)?, hold).await,
        method::PROMPT => inserted(backend, decode(params)?, Withdrawal::never()).await,
        method::FILE_UPLOAD => {
            let params: UploadFileRequest = decode(params)?;
            if backend.capabilities().upload().is_some() {
                backend.known_session(&params.session_id).await?;
            }
            backend.upload(params).await
        }
        method::FILE_FETCH => backend.fetch(decode(params)?).await,
        method::REWIND => backend.rewind(decode(params)?).await,
        method::SESSION_REWIND => {
            let params = uniji_protocol::session::decode_rewind_session(params)
                .map_err(|error| RpcError::invalid_params(error.to_string()))?;
            backend.rewind(crate::rewind::at_cursor(&params)?).await
        }
        method::FORK => {
            let params = uniji_protocol::session::decode_fork_session(params)
                .map_err(|error| RpcError::invalid_params(error.to_string()))?;
            let params = crate::fork::at_cursor(params)?;
            crate::starting_values::check(&params.config_options)?;
            offers_system_prompt(backend, params.system_prompt.as_deref())?;
            offers_setup(
                backend,
                params.mcp_servers.as_deref().unwrap_or_default(),
                params.additional_directories.as_deref().unwrap_or_default(),
            )?;
            let grant = backend.fork_capability(&params.session_id).await?;
            crate::fork::admit(&params, grant.as_ref())?;
            backend.fork(params).await
        }
        method::TOOL_CALL_CANCEL => backend.cancel_tool_call(decode(params)?).await,
        method::TERMINAL_CANCEL => backend.cancel_terminal(decode(params)?).await,
        method::SET_TITLE if GenerateTitleRequest::is_asked_by(&params) => {
            backend.generate_title(decode(params)?).await
        }
        method::SET_TITLE => backend.rename(decode(params)?).await,
        method::PERMISSION_RESPOND => backend.respond_permission(decode(params)?).await,
        method::ELICITATION_RESPOND => backend.respond_elicitation(decode(params)?).await,
        method::SET_CONFIG_OPTION => backend.set_config_option(decode(params)?).await,
        method::NEW_SESSION => {
            let params: NewSessionRequest = decode_optional(params)?;
            crate::starting_values::check(&params.config_options)?;
            offers_system_prompt(backend, params.system_prompt.as_deref())?;
            offers_setup(backend, &params.mcp_servers, &params.additional_directories)?;
            backend.new_session(params).await
        }
        method::SESSION_OPTIONS => {
            let params: SessionOptionsRequest = decode_optional(params)?;
            offers_setup(backend, &[], &params.additional_directories)?;
            backend.session_options(params).await
        }
        method::LIST_DIRECTORY => backend.list_directory(decode_optional(params)?).await,
        method::LIST_AGENTS => encode(&AgentList {
            agents: advertised_agents(backend).await,
        }),
        method::LIST_ACCOUNTS if backend.advertises_accounts() => {
            encode(&backend.accounts(hold).await)
        }
        method::AUTH_STATUS => backend.auth_status(decode(params)?).await,
        method::AUTH_LOGOUT => backend.auth_logout(decode(params)?).await,
        method::CLOSE => backend.close(decode(params)?).await,
        method::RESUME => {
            let params: ResumeSessionRequest = decode(params)?;
            crate::starting_values::check(&params.config_options)?;
            offers_system_prompt(backend, params.system_prompt.as_deref())?;
            offers_setup(
                backend,
                params.mcp_servers.as_deref().unwrap_or_default(),
                params.additional_directories.as_deref().unwrap_or_default(),
            )?;
            backend.resume(params).await
        }
        method::DELETE => {
            let params: DeleteSessionRequest = decode(params)?;
            let session_id = params.session_id.0.to_string();
            let deleted = backend.delete(params).await?;
            backend.submissions().forget(&session_id);
            Ok(deleted)
        }
        method::ARCHIVE => backend.archive(decode(params)?).await,
        method::UNARCHIVE => backend.unarchive(decode(params)?).await,
        method::MARK_READ => backend.mark_read(decode(params)?).await,
        method::SET_MARK => backend.set_mark(decode(params)?).await,
        method::SET_PARENT => backend.set_parent(decode(params)?).await,
        method::DISMISS_ATTENTION => backend.dismiss_attention(decode(params)?).await,
        method::DISARM_ARCHIVE => backend.disarm_archive(decode(params)?).await,
        method::PUSH_REGISTER => backend.push_register(client, decode(params)?).await,
        other => backend.extension(client, other, params).await,
    }
}

/// Holds a client's servers and roots to what the backend advertises relaying.
fn offers_setup<B: Backend>(
    backend: &B,
    servers: &[McpServer],
    roots: &[std::path::PathBuf],
) -> Result<(), RpcError> {
    let offered = SetupOffer::advertised(backend.capabilities().session.as_ref());
    check_mcp_servers(servers, offered, &[])?;
    check_additional_directories(roots, offered)
}

fn offers_system_prompt<B: Backend>(
    backend: &B,
    prompt: Option<&SystemPrompt>,
) -> Result<(), RpcError> {
    let declared = backend.capabilities().session;
    check_system_prompt(
        prompt,
        declared
            .as_ref()
            .and_then(|session| session.system_prompt.as_ref()),
    )
}

mod forward;
mod request_asks;
#[cfg(test)]
mod tests;

use forward::{Closing, Questioning, forward};
pub use request_asks::{OpenPage, RequestAsks};
