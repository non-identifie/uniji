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
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use uniji_protocol::active::ActiveSessions;
use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload, RpcError};
use uniji_protocol::event::Event;
use uniji_protocol::initialize::{
    AccountsCapability, AdvertisedAgent, AgentCapabilities, AgentCapabilitiesExt, Implementation,
    InitializeResponse, InitializeResponseMeta, negotiate, protocol_version, read_request,
};
use uniji_protocol::meta::key;
use uniji_protocol::method;
use uniji_protocol::prompt::{IdempotencyKey, PromptRequest, PromptRequestExt as _};
use uniji_protocol::question::Answer;
use uniji_protocol::sequence::{Seq, SubscribeRequest, SubscribeResponse, Topic};
use uniji_protocol::session::{
    AgentList, DeleteSessionRequest, McpServer, NewSessionRequest, ResumeSessionRequest,
    SetupOffer, SystemPrompt, check_additional_directories, check_mcp_servers, check_system_prompt,
};
use uniji_protocol::session_options::SessionOptionsRequest;

use crate::accept::accept_surviving;
use crate::accounts::{self, AccountsFeed};
use crate::backend::{Backend, LiveEvents, Numbered, Reply, Withdrawal};
use crate::delivery::{Delivery, Held, SetUpVerb, Verdict};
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
    Close,
}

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

    fn push(&self, message: Outbound) {
        if let Err(mpsc::error::TrySendError::Full(_)) = self.queue.try_send(message) {
            self.overflow();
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

/// The listener [`serve_on`] takes, bound to `listen`.
///
/// # Errors
///
/// When `listen` cannot be bound, such as an address already in use.
pub async fn bind(listen: SocketAddr) -> Result<TcpListener> {
    TcpListener::bind(listen)
        .await
        .with_context(|| format!("binding {listen}"))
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
pub async fn serve_on<B: Backend>(
    listener: TcpListener,
    backend: Arc<B>,
    gate: Option<ListenerToken>,
) -> Result<()> {
    if let Ok(listen) = listener.local_addr() {
        tracing::info!(%listen, "serving the Uniji protocol");
    }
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
pub async fn connection<B: Backend>(
    stream: TcpStream,
    backend: Arc<B>,
    gate: Option<&ListenerToken>,
) -> Result<()> {
    let (stream, landings) = Landed::new(stream);
    let Some(socket) = upgrade(stream, gate).await? else {
        return Ok(());
    };
    let (source, sink) = acked_halves(socket, landings);
    session(source, sink, backend).await;
    Ok(())
}

/// Answers one connection's lines with `backend` until the peer stops sending or stops
/// reading, whatever carries them.
pub async fn session<B: Backend>(
    mut lines: impl LineStream,
    sink: impl LineSink + 'static,
    backend: Arc<B>,
) {
    let (outbound, outbound_rx) = Outbox::new();
    let mut writer = Owned(tokio::spawn(write(
        sink,
        outbound_rx,
        outbound.overflow.clone(),
    )));
    let (received, received_rx) = mpsc::channel(INBOUND_DEPTH);
    let answering = Owned(tokio::spawn(answer_in_order(
        backend,
        received_rx,
        outbound.clone(),
    )));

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
        };
        let Some(line) = line else { break };
        let queued = tokio::select! {
            queued = received.send(line) => queued.is_ok(),
            () = outbound.overflowed() => false,
        };
        if !queued {
            break;
        }
    }
    answering.0.abort();
    outbound.push(Outbound::Close);
    let _ = (&mut writer.0).await;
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
                if greeted
                    .as_deref()
                    .is_some_and(|greeting| !greeting.ignores(&method, params.as_ref()))
                {
                    notified(&*backend, method, params).await;
                }
                continue;
            }
            _ => continue,
        };
        if method == method::INITIALIZE {
            if repeatable {
                answer_initialize(&backend, &mut greeted, id, params.as_ref(), &outbound).await;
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
        if let Some(refused) = greeting.refusal(&method, &params) {
            send(&outbound, &Envelope::error(id, refused));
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
            backend: &*backend,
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
        greeting.settle(set_up.as_ref(), reply.as_ref());
        if let Some(reply) = reply {
            ordered.caught_up().await;
            send(meanwhile.outbound, &response(id, reply));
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
    answering: JoinSet<RequestId>,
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
                send(&outbound, &response(id.clone(), reply));
                drop(effected);
                id
            });
            return;
        }
        let (withdraw, signal, withdrawal) = Withdrawal::new();
        self.withdraws.insert(id.clone(), withdraw);
        self.answering.spawn(async move {
            let reply = prompted(backend, params, admitted, effected, signal, withdrawal).await;
            send(&outbound, &response(id.clone(), reply));
            id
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
            send(&outbound, &response(id.clone(), reply));
            id
        });
    }

    fn reap(&mut self) {
        while let Some(answered) = self.answering.try_join_next() {
            if let Ok(id) = answered {
                self.withdraws.remove(&id);
            }
        }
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
    id: RequestId,
    params: Option<&Value>,
    outbound: &Outbox,
) {
    let reply = match handshake(&**backend, Envelope::params_or_null(params)).await {
        Ok(answered) => answered,
        Err(error) => {
            send(outbound, &Envelope::error(id, error));
            return;
        }
    };
    let request = read_request(Envelope::params_or_null(params)).ok();
    let declares_uniji = request
        .as_ref()
        .is_some_and(InitializeRequestExt::declares_uniji);
    let forms = request.is_some_and(|request| request.capabilities.declares_forms());
    if let Some(greeting) = greeted {
        lock(&greeting.asked).shows_forms(forms);
        // The forwarder borrows this across each send, so nothing it judged by the replaced
        // parameters follows the result.
        greeting.delivery.send_modify(|delivery| {
            *delivery = Delivery::promoted(declares_uniji);
            send(outbound, &Envelope::result(id, reply));
        });
        return;
    }
    let events = backend.greet().await;
    let (replays, requests) = mpsc::unbounded_channel();
    let (hold, holds) = SnapshotHold::new();
    let (order, pace) = ReplyOrder::new();
    let accounts = AccountsFeed::default();
    let (delivery, delivering) = watch::channel(Delivery::promoted(declares_uniji));
    let (active, activity) = watch::channel(ActiveSessions::default());
    let mut asking = questions::Asked::default();
    asking.shows_forms(forms);
    let asked = Arc::new(std::sync::Mutex::new(asking));
    greeted.replace(Arc::new(Greeted {
        _client: backend.connected(),
        replays,
        hold,
        order,
        accounts: accounts.clone(),
        delivery,
        active,
        asked: Arc::clone(&asked),
    }));
    send(outbound, &Envelope::result(id, reply));
    tokio::spawn(forward(
        Arc::clone(backend),
        events,
        requests,
        (holds, pace, accounts, delivering),
        Questioning { activity, asked },
        outbound.clone(),
    ));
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
    if backend.advertises_accounts() && method == method::SUBSCRIBE {
        return subscribe(backend, greeting, params).await;
    }
    let held = match replaying_from(method, &params)? {
        Some((session_id, replaying)) => {
            Some(hold_for_replay(&greeting.replays, session_id, replaying).await?)
        }
        None => None,
    };
    let reply = dispatch_serving(backend, method, params, &greeting.hold).await;
    match (reply, held) {
        (Ok(answer), Some(held)) => held.replay(backend).await.map(|()| answer),
        (reply, _) => reply,
    }
}

/// The protocol specification's *Accounts* page, § The `accounts` topic.
async fn subscribe<B: Backend>(backend: &B, greeting: &Greeted<B::Client>, params: Value) -> Reply {
    let SubscribeRequest { topic } = decode(params)?;
    if topic != Topic::Accounts {
        return Err(RpcError::invalid_params(format!(
            "`{topic}` is not a topic this server serves"
        )));
    }
    let seq = backend.accounts(&greeting.hold).await.seq;
    greeting.accounts.follow(seq);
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
    backend: &'a B,
    greeting: &'a Greeted<B::Client>,
    received: &'a mut mpsc::Receiver<Vec<u8>>,
    held: &'a mut VecDeque<Result<Envelope, RpcError>>,
    queued: &'a mut Queued,
    outbound: &'a Outbox,
}

impl<B: Backend> Meanwhile<'_, B> {
    /// Notifications are acted on as they are read, alongside the answer, which
    /// may hold a lock a cancel needs; requests wait their turn. `None` once the
    /// backend queues the prompt behind a turn, still answering.
    async fn serve<T>(
        &mut self,
        answering: &mut (impl Future<Output = T> + Unpin),
        asked: &mut Asked<'_>,
    ) -> Option<T> {
        let backend = self.backend;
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
                            if !self.greeting.ignores(&method, params.as_ref()) {
                                cancelling.push(notified(backend, method, params));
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

    /// A prompt still queued, or held unread, is withdrawn; one running is left to finish.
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
        let held_prompt = self.held.iter().position(|decoded| {
            matches!(decoded, Ok(Envelope::Request { id, method, .. })
                if *id == request_id && method == method::PROMPT)
        });
        if let Some(at) = held_prompt {
            self.held.remove(at);
            let withdrawn =
                RpcError::request_cancelled("withdrawn before it was handed to the agent");
            send(self.outbound, &Envelope::error(request_id, withdrawn));
        }
    }
}

/// A notification is never answered, so a refused one sends nothing.
async fn notified<B: Backend>(backend: &B, method: String, params: Option<Value>) {
    let params = Envelope::params_or_null(params.as_ref());
    if method == uniji_protocol::notification::CLIENT_PRESENCE {
        if let Ok(presence) = decode(params) {
            backend.presence(presence).await;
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
    _client: C,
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

    /// Whether `method` is a `session/cancel` naming a session not active on the connection.
    fn ignores(&self, method: &str, params: Option<&Value>) -> bool {
        self.delivery
            .borrow()
            .active()
            .ignores(method, &Envelope::params_or_null(params))
    }

    /// Serves a client's response to a question it was asked as the respond method it stands
    /// for. The client is told nothing of the outcome: a response has no response.
    fn answer_question<B: Backend>(
        &self,
        backend: &Arc<B>,
        id: &RequestId,
        payload: ResponsePayload,
    ) {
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
    fn settle(&self, verb: Option<&SetUpVerb>, reply: Option<&Reply>) {
        let Some(verb) = verb else { return };
        let result = reply.and_then(|reply| reply.as_ref().ok());
        self.delivery
            .send_modify(|delivery| delivery.answered(verb, result));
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
) {
    let drained = async {
        while let Some(message) = outbound_rx.recv().await {
            match message {
                Outbound::Line(line) => {
                    if sink.write_line(line).await.is_err() {
                        return;
                    }
                }
                Outbound::Close => return,
            }
        }
    };
    tokio::select! {
        () = drained => { let _ = sink.close().await; }
        // A peer that stopped reading would block the close handshake too.
        () = overflow.raised() => {}
    }
}

fn send(outbound: &Outbox, envelope: &Envelope) {
    match encode_message(envelope) {
        Ok(line) => outbound.push(Outbound::Line(line)),
        Err(error) => {
            tracing::warn!("{error:#}; closing the connection");
            outbound.push(Outbound::Close);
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

/// What the forwarder reads to ask the connection the questions of the sessions active on it.
struct Questioning {
    activity: watch::Receiver<ActiveSessions>,
    asked: Arc<std::sync::Mutex<questions::Asked>>,
}

#[cfg(test)]
impl Default for Questioning {
    fn default() -> Self {
        Self {
            activity: watch::channel(ActiveSessions::default()).1,
            asked: Arc::default(),
        }
    }
}

fn emit(outbound: &Outbox, event: Event, seq: Option<Seq>) {
    match event.into_sequenced_envelope(seq) {
        Ok(envelope) => send(outbound, &envelope),
        Err(error) => tracing::warn!(%error, "unencodable event"),
    }
}

/// Replays run here rather than on the answering task, so no live update can
/// overtake the history it continues. An event a replay already reflects is
/// dropped, by the number [`Backend::replay`] returns with it.
async fn forward(
    backend: Arc<impl Backend>,
    mut events: LiveEvents,
    mut requests: mpsc::UnboundedReceiver<ReplayRequest>,
    (mut holds, mut pace, accounts, mut delivering): (
        Holds,
        Pace,
        AccountsFeed,
        watch::Receiver<Delivery>,
    ),
    Questioning {
        mut activity,
        asked,
    }: Questioning,
    outbound: Outbox,
) {
    let mut follower = StateFollower::default();
    let mut known_active = ActiveSessions::default();
    let mut following_activity = true;
    let mut behind = questions::Behind::default();
    let mut replayed_through: HashMap<String, Coverage> = HashMap::new();
    let mut owed: Option<(Event, u64)> = None;
    let mut held: Held<Judged> = Held::default();
    let mut answering = true;
    loop {
        let state = owed
            .take_if(|_| !pace.is_paused())
            .map(|(state, number)| (state, None, number));
        if !deliver(&delivering, &mut held, &replayed_through, &outbound, state) {
            return;
        }
        send_all(&outbound, behind.released(!held.is_empty()));
        tokio::select! {
            biased;
            changed = delivering.changed(), if answering => answering = changed.is_ok(),
            changed = activity.changed(), if following_activity => {
                following_activity = changed.is_ok();
                let now = activity.borrow_and_update().clone();
                let (gained, lost) = questions::Asked::changes(&known_active, &now);
                known_active = now;
                let mut asking = Vec::new();
                for session_id in lost {
                    asking.extend(lock(&asked).deactivated(&session_id));
                }
                for session_id in gained {
                    let pending = backend.pending_questions(&session_id).await;
                    asking.extend(lock(&asked).activated(&pending));
                }
                send_all(&outbound, behind.after(asking, !held.is_empty()));
            }
            step = pace.next() => pace.take(step, events.waiting()),
            request = requests.recv() => {
                let Some(ReplayRequest { session_id, replaying, held, go, done }) = request else { return };
                let _ = held.send(());
                if go.await != Ok(true) {
                    continue;
                }
                let sent = match replaying {
                    Replaying::History => backend.replay(&session_id).await,
                    Replaying::State => {
                        // Every event queued before the snapshot is read is older than it.
                        let queued = events.queued_through().unwrap_or(0);
                        backend
                            .current_state(&session_id)
                            .await
                            .map(|(state, through)| (state, through.max(queued)))
                    }
                };
                let written = match sent {
                    Ok((events, through)) => {
                        write_replay(&outbound, events).await;
                        replayed_through.entry(session_id).or_default().extend(replaying, through);
                        Ok(())
                    }
                    Err(error) => Err(error),
                };
                let _ = done.send(written);
            }
            received = events.recv(), if !pace.is_paused() => match received {
                Ok(Numbered { number, emitted: (event, seq) }) => {
                    pace.take_asked(events.waiting());
                    holds.wait_out().await;
                    owed = follower
                        .follow(&event)
                        .filter(|state| !replayed(&replayed_through, state, number))
                        .map(|state| (state, number));
                    let resolved = Question::resolved_by(&event);
                    let asking = lock(&asked).follow(&event, &activity.borrow());
                    if event.topic() == Some(Topic::Accounts) {
                        accounts.deliver(seq, || emit(&outbound, event, seq));
                    } else if !deliver(&delivering, &mut held, &replayed_through, &outbound, Some((event, seq, number))) {
                        return;
                    }
                    let holding = !held.is_empty();
                    send_all(&outbound, behind.released(holding));
                    send_all(&outbound, behind.after(asking, holding));
                    pace.forwarded(resolved.as_ref());
                }
                // A relay that lagged ends its feed, so `Closed` loses events as `Lagged`
                // does, and the client must resync either way.
                Err(broadcast::error::RecvError::Lagged(_) | broadcast::error::RecvError::Closed) => {
                    outbound.overflow();
                    return;
                }
            },
        }
        if outbound.is_closed() {
            return;
        }
    }
}

/// The last [`Numbered`] a session's resumes reflect: of its state and usage, which every
/// resume sends, and of its transcript, which only a replay from the start sends.
#[derive(Debug, Clone, Copy, Default)]
struct Coverage {
    state: u64,
    transcript: u64,
}

impl Coverage {
    fn extend(&mut self, replaying: Replaying, through: u64) {
        self.state = self.state.max(through);
        if replaying == Replaying::History {
            self.transcript = self.transcript.max(through);
        }
    }
}

fn replayed(replayed_through: &HashMap<String, Coverage>, event: &Event, number: u64) -> bool {
    let Some(coverage) = reflected(event).and_then(|session_id| replayed_through.get(session_id))
    else {
        return false;
    };
    let through = if is_reading(event) {
        coverage.state
    } else {
        coverage.transcript
    };
    number <= through
}

type Judged = (Event, Option<Seq>, u64);

/// Sends what the connection's [`Delivery`] now claims of the held events, then sends, holds
/// or drops `event`. `false` once the connection is closed for holding more than it may fall
/// behind by.
fn deliver(
    delivering: &watch::Receiver<Delivery>,
    held: &mut Held<Judged>,
    replayed_through: &HashMap<String, Coverage>,
    outbound: &Outbox,
    event: Option<Judged>,
) -> bool {
    // Held across the sends, so a set-up or a close settling waits until they are queued.
    let delivery = delivering.borrow();
    let verdict = |(event, seq, number): &Judged| {
        if replayed(replayed_through, event, *number) {
            Verdict::Drop
        } else {
            delivery.judge(event, *seq, *number)
        }
    };
    for (event, seq, _) in held.release(verdict) {
        emit(outbound, event, seq);
    }
    let Some(event) = event else {
        return true;
    };
    match verdict(&event) {
        Verdict::Deliver => {
            let (event, seq, _) = event;
            emit(outbound, event, seq);
        }
        Verdict::Hold if held.hold(event).is_err() => {
            outbound.overflow();
            return false;
        }
        _ => {}
    }
    true
}

/// Waits on the queue rather than overflowing it: a history may be longer
/// than the queue a live stream is bounded by.
async fn write_replay(outbound: &Outbox, history: Vec<Event>) {
    for event in history {
        let line = match event
            .into_envelope()
            .map_err(anyhow::Error::from)
            .and_then(|envelope| encode_message(&envelope))
        {
            Ok(line) => Outbound::Line(line),
            Err(error) => {
                tracing::warn!("{error:#}; closing the connection");
                Outbound::Close
            }
        };
        let closing = matches!(line, Outbound::Close);
        if outbound.queue.send(line).await.is_err() || closing {
            return;
        }
    }
}

pub(crate) async fn handshake(backend: &impl Backend, params: Value) -> Result<Value, RpcError> {
    let adapters = backend.adapters().await;
    let mut result = initialize(
        params,
        backend.implementation(),
        backend.capabilities(),
        &adapters,
        backend.advertises_accounts(),
    )?;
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
pub async fn dispatch(backend: &impl Backend, name: &str, params: Value) -> Reply {
    dispatch_serving(backend, name, params, &SnapshotHold::none()).await
}

async fn dispatch_serving(
    backend: &impl Backend,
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
        method::FILE_UPLOAD => backend.upload(decode(params)?).await,
        method::FILE_FETCH => backend.fetch(decode(params)?).await,
        method::REWIND => backend.rewind(decode(params)?).await,
        method::FORK => {
            let params = uniji_protocol::session::decode_fork_session(params)
                .map_err(|error| RpcError::invalid_params(error.to_string()))?;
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
            match params.session_id {
                Some(session_id) => backend.current_options(session_id).await,
                None => backend.session_options(params).await,
            }
        }
        method::LIST_DIRECTORY => backend.list_directory(decode_optional(params)?).await,
        method::LIST_AGENTS => encode(&AgentList {
            agents: backend.adapters().await,
        }),
        method::LIST_ACCOUNTS if backend.advertises_accounts() => {
            encode(&backend.accounts(hold).await)
        }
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
        method::PUSH_REGISTER => backend.push_register(decode(params)?).await,
        other => backend.extension(other, params).await,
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

#[cfg(test)]
mod tests {
    use std::future::{Future, ready};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use uniji_protocol::directory::ListDirectoryRequest;
    use uniji_protocol::elicitation::RespondElicitationRequest;
    use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
    use uniji_protocol::initialize::{InitializeRequest, UpstreamCapability};
    use uniji_protocol::permission::RespondPermissionRequest;
    use uniji_protocol::prompt::{CancelSessionNotification, PromptDelivery};
    use uniji_protocol::session::{
        DeleteSessionRequest, ForkCapability, ForkHistory, ForkSessionRequest, ListSessionsRequest,
        MarkReadRequest, NewSessionRequest, OpenSessionRequest, PageRequest, RewindRequest,
        SetSessionTitleRequest,
    };
    use uniji_protocol::session_options::{SessionOptionsRequest, SetSessionConfigOptionRequest};

    use super::*;
    use crate::backend::{Emitted, History, Withdraw};
    use crate::submissions::Submissions;

    const QUIET: Duration = Duration::from_millis(200);

    fn on_no_topic() -> Event {
        Event::Extension(uniji_protocol::event::ExtensionEvent {
            method: "server/on_no_topic",
            session_id: None,
            params: json!({}),
        })
    }

    /// A Uniji client's delivery, with `a1` active on it.
    fn following_a1() -> Delivery {
        let mut delivery = Delivery::promoted(true);
        delivery.answered(&SetUpVerb::Resumed("a1".into()), Some(&json!({})));
        delivery
    }

    fn entry(id: u64) -> Event {
        Event::TranscriptEntry(uniji_protocol::entry::TranscriptEntryNotification {
            session_id: "a1".into(),
            entry: serde_json::from_value(json!({
                "id": id, "turn": 0, "recordedAt": 1,
                "body": {"sessionUpdate": "agent_message", "messageId": format!("m{id}"), "content": []},
            }))
            .expect("an entry"),
        })
    }

    /// Replays entry 1 of `a1`, numbered through 1, and grants `fork`.
    /// A prompt holds `lock` until `gate` opens; a cancel takes `lock`. A steer is
    /// accepted at once and delivered when `delivered` opens. A config set waits on
    /// `config_held`, and a prompt records the values its session's turn runs under.
    #[derive(Default)]
    struct Stub {
        config_held: tokio::sync::Notify,
        config: std::sync::Mutex<HashMap<String, Value>>,
        turned_under: std::sync::Mutex<Vec<Option<Value>>>,
        fork: Option<ForkCapability>,
        forked: AtomicUsize,
        fork_lookups: AtomicUsize,
        /// The last live event a resume's state reflects.
        state_through: u64,
        lock: tokio::sync::Mutex<()>,
        gate: tokio::sync::Notify,
        delivered: tokio::sync::Notify,
        cancelled: AtomicUsize,
        archived: AtomicUsize,
        resumed: AtomicUsize,
        created: AtomicUsize,
        system_prompt: Option<uniji_protocol::session::SessionSystemPromptCapabilities>,
        live: Option<broadcast::Sender<Numbered>>,
        /// The feed a stub with no `live` greets with, held open so its forwarder stays up.
        quiet: std::sync::OnceLock<broadcast::Sender<Numbered>>,
        snapshot: Snapshotting,
        permission_answered: std::sync::atomic::AtomicBool,
        submissions: Submitted,
        script: Option<Script>,
        usage: Option<std::sync::Mutex<accounts::Accounts>>,
    }

    /// Queues every prompt, records it, and answers it the next reply sent.
    struct Script {
        asked: mpsc::UnboundedSender<PromptRequest>,
        answers: tokio::sync::Mutex<mpsc::UnboundedReceiver<Reply>>,
    }

    impl Script {
        async fn prompt(&self, prompt: PromptRequest, mut withdrawal: Withdrawal) -> Reply {
            let _ = self.asked.send(prompt);
            if let Some(queued) = withdrawal.queued() {
                let _ = queued.send(());
            }
            let mut answers = self.answers.lock().await;
            tokio::select! {
                Some(reply) = answers.recv() => reply,
                () = withdrawal.requested() => Err(RpcError::request_cancelled("withdrawn")),
            }
        }
    }

    struct Submitted(Submissions<Withdraw>);

    impl Default for Submitted {
        fn default() -> Self {
            Self(Submissions::remembering())
        }
    }

    /// Each snapshot is fetched, then read under its hold, then answered, a step at a time.
    #[derive(Default)]
    struct Snapshotting {
        asked: tokio::sync::Notify,
        fetched: tokio::sync::Notify,
        held: tokio::sync::Notify,
        answered: tokio::sync::Notify,
    }

    impl Snapshotting {
        async fn read(&self, hold: &SnapshotHold) -> Reply {
            self.asked.notify_one();
            self.fetched.notified().await;
            hold.begin();
            self.held.notify_one();
            self.answered.notified().await;
            Ok(json!({"seq": 1}))
        }
    }

    macro_rules! unserved {
        ($($verb:ident($params:ty)),* $(,)?) => {$(
            fn $verb(&self, _: $params) -> impl Future<Output = Reply> + Send {
                ready(Err(RpcError::method_not_found(stringify!($verb))))
            }
        )*};
    }

    impl Backend for Stub {
        type Client = ();

        fn implementation(&self) -> Implementation {
            Implementation::new("stub", "0.0.0")
        }
        fn capabilities(&self) -> AgentCapabilities {
            AgentCapabilities::new().session(
                uniji_protocol::initialize::SessionCapabilities::new()
                    .system_prompt(self.system_prompt.clone()),
            )
        }
        fn adapters(&self) -> impl Future<Output = Vec<AdvertisedAgent>> + Send {
            ready(Vec::new())
        }
        fn advertises_accounts(&self) -> bool {
            self.usage.is_some()
        }
        fn accounts(
            &self,
            hold: &SnapshotHold,
        ) -> impl Future<Output = uniji_protocol::account::AccountListResponse> + Send {
            let usage = self.usage.as_ref().expect("advertised");
            let accounts = usage.lock().expect("unpoisoned");
            hold.begin();
            ready(accounts.list())
        }
        fn home(&self) -> Option<&str> {
            None
        }
        fn default_cwd(&self) -> Option<String> {
            None
        }
        fn upstream(&self) -> Option<UpstreamCapability> {
            None
        }
        fn connected(&self) -> Self::Client {}
        fn greet(&self) -> impl Future<Output = LiveEvents> + Send {
            let live = self
                .live
                .as_ref()
                .unwrap_or_else(|| self.quiet.get_or_init(|| broadcast::channel(1).0));
            ready(live.subscribe().into())
        }
        fn seed_known(&self, _: &str) -> impl Future<Output = Result<(), RpcError>> + Send {
            ready(Ok(()))
        }
        fn replay(&self, _: &str) -> impl Future<Output = Result<History, RpcError>> + Send {
            ready(Ok((vec![entry(1)], 1)))
        }
        fn current_state(
            &self,
            session_id: &str,
        ) -> impl Future<Output = Result<History, RpcError>> + Send {
            ready(match session_id {
                "a1" | "a2" => {
                    let row: uniji_protocol::session::SessionInfo = serde_json::from_value(json!({
                        "sessionId": session_id, "title": "t",
                        "_meta": {"sh.uniji/session": {
                            "agent": "a", "capabilities": {}, "promptCapabilities": {},
                            "createdAt": 1, "state": "running",
                            "usage": {"used": 5, "size": 10, "measuredAt": 1},
                        }},
                    }))
                    .expect("a row");
                    Ok((
                        crate::replay::current(&session_id.to_string(), &row),
                        self.state_through,
                    ))
                }
                unlisted => Err(RpcError::unknown_session(unlisted)),
            })
        }
        fn known_session(
            &self,
            session_id: &str,
        ) -> impl Future<Output = Result<(), RpcError>> + Send {
            ready(match session_id {
                "a1" | "a2" => Ok(()),
                unlisted => Err(RpcError::unknown_session(unlisted)),
            })
        }
        unserved! {
            list_sessions(ListSessionsRequest),
            upload(UploadFileRequest),
            fetch(FetchFileRequest),
            rewind(RewindRequest),
            rename(SetSessionTitleRequest),
            respond_elicitation(RespondElicitationRequest),
            session_options(SessionOptionsRequest),
            list_directory(ListDirectoryRequest),
            mark_read(MarkReadRequest),
        }
        fn delete(&self, _: DeleteSessionRequest) -> impl Future<Output = Reply> + Send {
            ready(Ok(json!({})))
        }
        fn respond_permission(
            &self,
            params: RespondPermissionRequest,
        ) -> impl Future<Output = Reply> + Send {
            if self.permission_answered.swap(true, Ordering::SeqCst) {
                return ready(Err(RpcError::unknown_permission(
                    &params.permission_id,
                    Some(&params.outcome),
                )));
            }
            let resolved = Event::PermissionResolved(
                uniji_protocol::permission::PermissionResolvedNotification {
                    session_id: "a1".into(),
                    permission_id: params.permission_id,
                    outcome: params.outcome,
                },
            );
            for (number, emitted) in [(1, (resolved, None)), (2, (entry(2), Some(2)))] {
                if let Some(live) = &self.live {
                    let _ = live.send(Numbered { number, emitted });
                }
            }
            ready(Ok(json!({})))
        }
        async fn open_session(&self, _: OpenSessionRequest, hold: &SnapshotHold) -> Reply {
            self.snapshot.read(hold).await
        }
        fn pending_questions(&self, _: &str) -> impl Future<Output = questions::Pending> {
            ready(questions::Pending::default())
        }
        async fn page(&self, _: PageRequest, hold: &SnapshotHold) -> Reply {
            self.snapshot.read(hold).await
        }
        fn submissions(&self) -> &Submissions<Withdraw> {
            &self.submissions.0
        }
        async fn prompt(
            &self,
            prompt: PromptRequest,
            delivery: Option<PromptDelivery>,
            mut withdrawal: Withdrawal,
        ) -> Reply {
            if let Some(script) = &self.script {
                return script.prompt(prompt, withdrawal).await;
            }
            if delivery == Some(PromptDelivery::Steer) {
                if let Some(accepted) = withdrawal.queued() {
                    let _ = accepted.send(());
                }
                self.delivered.notified().await;
                return Ok(json!({"messageId": "m2"}));
            }
            let under = self
                .config
                .lock()
                .expect("unpoisoned")
                .get(&*prompt.session_id.0)
                .cloned();
            self.turned_under.lock().expect("unpoisoned").push(under);
            let _held = self.lock.lock().await;
            self.gate.notified().await;
            Ok(json!({"messageId": "m1"}))
        }
        async fn set_config_option(&self, request: SetSessionConfigOptionRequest) -> Reply {
            self.config_held.notified().await;
            let value = serde_json::to_value(&request).expect("serialises")["value"].clone();
            let session = request.session_id.0.to_string();
            self.config
                .lock()
                .expect("unpoisoned")
                .insert(session, value);
            Ok(json!({"configOptions": []}))
        }
        async fn cancel(&self, params: CancelSessionNotification) -> Reply {
            let _held = self.lock.lock().await;
            self.cancelled.fetch_add(1, Ordering::SeqCst);
            if &*params.session_id.0 == "nope" {
                return Err(RpcError::unknown_session("nope"));
            }
            Ok(json!({}))
        }
        fn archive(
            &self,
            _: uniji_protocol::session::ArchiveSessionRequest,
        ) -> impl Future<Output = Reply> + Send {
            self.archived.fetch_add(1, Ordering::SeqCst);
            ready(Ok(json!({})))
        }
        fn new_session(&self, _: NewSessionRequest) -> impl Future<Output = Reply> + Send {
            self.created.fetch_add(1, Ordering::SeqCst);
            ready(Ok(json!({"sessionId": "a3"})))
        }
        fn resume(&self, _: ResumeSessionRequest) -> impl Future<Output = Reply> + Send {
            self.resumed.fetch_add(1, Ordering::SeqCst);
            ready(Ok(json!({"configOptions": []})))
        }
        fn fork_capability(
            &self,
            _: &str,
        ) -> impl Future<Output = Result<Option<ForkCapability>, RpcError>> + Send {
            self.fork_lookups.fetch_add(1, Ordering::SeqCst);
            ready(Ok(self.fork.clone()))
        }
        fn fork(&self, _: ForkSessionRequest) -> impl Future<Output = Reply> + Send {
            self.forked.fetch_add(1, Ordering::SeqCst);
            ready(Ok(json!({"sessionId": "a2"})))
        }
    }

    fn granting(history: &[ForkHistory]) -> Stub {
        Stub {
            fork: Some(ForkCapability {
                history: history.to_vec(),
            }),
            ..Stub::default()
        }
    }

    async fn fork(stub: &Stub, params: Value) -> Reply {
        dispatch(stub, method::FORK, params).await
    }

    fn refused_as_unsupported(reply: &Reply) -> bool {
        reply.as_ref().is_err_and(|error| {
            error.code == uniji_protocol::envelope::error_code::FORK_UNSUPPORTED
        })
    }

    #[tokio::test]
    async fn a_list_whose_archived_filter_is_not_one_of_acps_three_answers_invalid_params() {
        let params = json!({"archived": "active"});
        let refused = dispatch(&Stub::default(), method::LIST_SESSIONS, params)
            .await
            .expect_err("refused");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS
        );
    }

    #[tokio::test]
    async fn a_list_cursor_is_invalid_params_through_a_translator() {
        for cursor in [json!("c"), json!(1), json!("")] {
            let params = json!({"cursor": cursor});
            let refused = dispatch(&Stub::default(), method::LIST_SESSIONS, params)
                .await
                .expect_err("refused");
            assert_eq!(
                refused.code,
                uniji_protocol::envelope::error_code::INVALID_PARAMS,
                "{cursor}"
            );
        }
    }

    #[tokio::test]
    async fn a_cancel_sent_as_a_request_is_an_unknown_method() {
        let stub = Stub::default();
        let refused = dispatch(
            &stub,
            uniji_protocol::notification::CANCEL,
            json!({"sessionId": "a1"}),
        )
        .await
        .expect_err("ACP's cancel is a notification");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::METHOD_NOT_FOUND
        );
        assert_eq!(stub.cancelled.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn an_unserved_cancel_or_options_looks_at_the_session_first() {
        for (verb, mut params) in [
            (method::TOOL_CALL_CANCEL, json!({"toolCallId": "call"})),
            (method::TERMINAL_CANCEL, json!({"terminalId": "term"})),
            (method::SESSION_OPTIONS, json!({})),
        ] {
            params["sessionId"] = json!("nope");
            let unlisted = dispatch(&Stub::default(), verb, params.clone()).await;
            assert_eq!(unlisted, Err(RpcError::unknown_session("nope")), "{verb}");

            params["sessionId"] = json!("a1");
            let listed = dispatch(&Stub::default(), verb, params)
                .await
                .expect_err(verb);
            assert_eq!(
                listed.code,
                uniji_protocol::envelope::error_code::INVALID_PARAMS,
                "{verb}"
            );
        }
    }

    #[tokio::test]
    async fn a_backend_without_push_declares_none_and_refuses_its_verbs() {
        let initialize = serde_json::to_value(InitializeRequest::uniji_client(
            Implementation::new("uniji-test", "0.0.0"),
        ))
        .expect("serialises");
        let greeting = handshake(&Stub::default(), initialize)
            .await
            .expect("greets");
        let declared = &greeting["capabilities"]["_meta"];
        assert!(declared.get(key::PUSH).is_none());
        let params = json!({"pushUrl": "https://push.example", "sendToken": "t", "events": []});
        let refused = dispatch(&Stub::default(), method::PUSH_REGISTER, params)
            .await
            .expect_err("refused");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::METHOD_NOT_FOUND
        );
    }

    #[tokio::test]
    async fn a_translator_closes_by_cancelling_and_files_only_on_archive() {
        let stub = Stub::default();
        let session = json!({"sessionId": "a1"});

        let closed = dispatch(&stub, method::CLOSE, session.clone()).await;
        assert_eq!(closed.expect("closed"), json!({}));
        assert_eq!(stub.cancelled.load(Ordering::SeqCst), 1);
        assert_eq!(
            stub.archived.load(Ordering::SeqCst),
            0,
            "a close files nothing"
        );

        let archived = dispatch(&stub, method::ARCHIVE, session.clone()).await;
        let unarchived = dispatch(&stub, method::UNARCHIVE, session).await;
        assert_eq!(archived.expect("archived"), json!({}));
        assert_eq!(unarchived.expect("unarchived"), json!({}));
        assert_eq!(stub.archived.load(Ordering::SeqCst), 1);
        assert_eq!(stub.resumed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn closing_a_session_that_does_not_exist_is_answered() {
        let unknown = json!({"sessionId": "nope"});
        let closed = dispatch(&Stub::default(), method::CLOSE, unknown).await;
        assert_eq!(closed.expect("closed"), json!({}));
    }

    #[tokio::test]
    async fn a_fork_the_session_does_not_grant_never_reaches_the_backend() {
        let stub = Stub::default();
        let reply = fork(
            &stub,
            json!({"sessionId": "a1", "_meta": {"sh.uniji/sessionFork": {"prompt": [{"type": "text", "text": "go"}]}}}),
        )
        .await;
        assert!(refused_as_unsupported(&reply), "{reply:?}");
        assert_eq!(stub.forked.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_context_fork_without_a_prompt_never_reaches_the_backend() {
        let stub = granting(&[ForkHistory::Context]);
        let reply = fork(
            &stub,
            json!({"sessionId": "a1", "_meta": {"sh.uniji/sessionFork": {"messageId": "m1"}}}),
        )
        .await;
        assert!(refused_as_unsupported(&reply), "{reply:?}");
        assert_eq!(stub.forked.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_fork_cursor_is_invalid_params_and_never_reaches_the_backend() {
        let stub = granting(&[ForkHistory::Verbatim]);
        for params in [
            json!({"sessionId": "a1", "cursorId": "c"}),
            json!({"sessionId": "a1", "cursorId": 1}),
            json!({"sessionId": "a1", "cursorId": true}),
            json!({"sessionId": "a1", "cursorId": ""}),
            json!({"sessionId": "a1", "cursorId": "c", "_meta": {"sh.uniji/sessionFork": {"messageId": "m1"}}}),
        ] {
            let refused = fork(&stub, params).await.expect_err("refused");
            assert_eq!(
                refused.code,
                uniji_protocol::envelope::error_code::INVALID_PARAMS
            );
        }
        assert_eq!(stub.forked.load(Ordering::SeqCst), 0);
        assert_eq!(stub.fork_lookups.load(Ordering::SeqCst), 0);
        let admitted = fork(&stub, json!({"sessionId": "a1", "cursorId": null})).await;
        assert_eq!(admitted.expect("forked"), json!({"sessionId": "a2"}));
        assert_eq!(stub.forked.load(Ordering::SeqCst), 1);
        assert_eq!(stub.fork_lookups.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_granted_fork_reaches_the_backend_once() {
        let stub = granting(&[ForkHistory::Context]);
        let reply = fork(
            &stub,
            json!({"sessionId": "a1", "_meta": {"sh.uniji/sessionFork": {"prompt": [{"type": "text", "text": "go"}]}}}),
        )
        .await;
        assert_eq!(reply.expect("forked"), json!({"sessionId": "a2"}));
        assert_eq!(stub.forked.load(Ordering::SeqCst), 1);
    }

    fn calls(stub: &Stub) -> usize {
        [&stub.created, &stub.forked, &stub.resumed]
            .iter()
            .map(|count| count.load(Ordering::SeqCst))
            .sum()
    }

    fn with_system_prompt(prompt: &Value) -> [(&'static str, Value); 3] {
        [
            (method::NEW_SESSION, json!({"systemPrompt": prompt})),
            (
                method::FORK,
                json!({"sessionId": "a1", "systemPrompt": prompt}),
            ),
            (
                method::RESUME,
                json!({"sessionId": "a1", "systemPrompt": prompt}),
            ),
        ]
    }

    #[tokio::test]
    async fn a_system_prompt_the_backend_does_not_take_never_reaches_it() {
        let text = json!([{"type": "text", "text": "be brief"}]);
        let appending = Stub {
            system_prompt: Some(uniji_protocol::session::SessionSystemPromptCapabilities::new()),
            ..granting(&[ForkHistory::Verbatim])
        };
        for (stub, prompt) in [
            (
                granting(&[ForkHistory::Verbatim]),
                json!({"mode": "append", "content": text}),
            ),
            (appending, json!({"mode": "override", "content": text})),
        ] {
            for (verb, params) in with_system_prompt(&prompt) {
                let refused = dispatch(&stub, verb, params).await.expect_err(verb);
                assert_eq!(
                    refused.code,
                    uniji_protocol::envelope::error_code::INVALID_PARAMS,
                    "{verb}"
                );
                assert_eq!(refused.reason(), Some("systemPromptUnsupported"), "{verb}");
            }
            assert_eq!(calls(&stub), 0);
        }
    }

    #[tokio::test]
    async fn servers_and_roots_the_backend_does_not_relay_never_reach_it() {
        let stub = granting(&[ForkHistory::Verbatim]);
        let server = json!([{"type": "http", "name": "docs", "url": "https://x", "headers": []}]);
        let roots = json!(["/elsewhere"]);
        for (verb, params, reason) in [
            (
                method::NEW_SESSION,
                json!({"mcpServers": server}),
                "mcpServerUnsupported",
            ),
            (
                method::FORK,
                json!({"sessionId": "a1", "mcpServers": server}),
                "mcpServerUnsupported",
            ),
            (
                method::RESUME,
                json!({"sessionId": "a1", "mcpServers": server}),
                "mcpServerUnsupported",
            ),
            (
                method::NEW_SESSION,
                json!({"additionalDirectories": roots}),
                "additionalDirectoriesUnsupported",
            ),
            (
                method::FORK,
                json!({"sessionId": "a1", "additionalDirectories": roots}),
                "additionalDirectoriesUnsupported",
            ),
            (
                method::RESUME,
                json!({"sessionId": "a1", "additionalDirectories": roots}),
                "additionalDirectoriesUnsupported",
            ),
            (
                method::SESSION_OPTIONS,
                json!({"additionalDirectories": roots}),
                "additionalDirectoriesUnsupported",
            ),
        ] {
            let refused = dispatch(&stub, verb, params).await.expect_err(verb);
            assert_eq!(refused.reason(), Some(reason), "{verb}");
        }
        assert_eq!(calls(&stub), 0);
        for (verb, params) in [
            (
                method::NEW_SESSION,
                json!({"mcpServers": [], "additionalDirectories": []}),
            ),
            (method::RESUME, json!({"sessionId": "a1", "mcpServers": []})),
        ] {
            dispatch(&stub, verb, params).await.expect(verb);
        }
    }

    #[tokio::test]
    async fn a_null_system_prompt_is_served_as_if_absent() {
        let stub = granting(&[ForkHistory::Verbatim]);
        for (verb, params) in with_system_prompt(&Value::Null) {
            dispatch(&stub, verb, params).await.expect(verb);
        }
        assert_eq!(calls(&stub), 3);
    }

    #[tokio::test]
    async fn a_cancel_notification_does_not_stall_the_request_it_waits_on() {
        let stub = Arc::new(Stub::default());
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(Arc::clone(&stub), inbound, outbound));
        let frame = |value: Value| value.to_string().into_bytes();
        greeted(&received, &mut lines, &["a1"]).await;
        for line in [frame(
            json!({"jsonrpc": "2.0", "id": 1, "method": "session/prompt",
                "params": {"sessionId": "a1", "prompt": []}}),
        )] {
            received.send(line).await.expect("answering");
        }
        while stub.lock.try_lock().is_ok() {
            tokio::task::yield_now().await;
        }
        let cancel =
            json!({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": "a1"}});
        received.send(frame(cancel)).await.expect("answering");
        tokio::time::sleep(QUIET).await;
        stub.gate.notify_one();

        let answered = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let Some(Outbound::Line(line)) = lines.recv().await else {
                    panic!("the connection closed");
                };
                let frame: Value = serde_json::from_str(&line).expect("json");
                if frame["id"] == 1 {
                    return frame;
                }
            }
        })
        .await
        .expect("the prompt is answered");
        assert_eq!(answered["result"], json!({"messageId": "m1"}));
        tokio::time::timeout(Duration::from_secs(5), async {
            while stub.cancelled.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the cancel ran");
    }

    #[tokio::test]
    async fn a_cancel_read_while_a_request_is_answered_needs_its_session_active() {
        let stub = Arc::new(Stub::default());
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(Arc::clone(&stub), inbound, outbound));
        greeted(&received, &mut lines, &["a1"]).await;
        let open = json!({"jsonrpc": "2.0", "id": 1, "method": method::OPEN_SESSION,
            "params": {"sessionId": "a1"}});
        received
            .send(open.to_string().into_bytes())
            .await
            .expect("answering");
        stub.snapshot.asked.notified().await;
        for session in ["a2", "a1"] {
            let cancel = json!({"jsonrpc": "2.0", "method": "session/cancel",
                "params": {"sessionId": session}});
            received
                .send(cancel.to_string().into_bytes())
                .await
                .expect("answering");
        }
        tokio::time::sleep(QUIET).await;
        stub.snapshot.fetched.notify_one();
        stub.snapshot.held.notified().await;
        stub.snapshot.answered.notify_one();

        loop {
            if next_frame(&mut lines).await["id"] == 1 {
                break;
            }
        }
        assert_eq!(
            stub.cancelled.load(Ordering::SeqCst),
            1,
            "only the active session's cancel reaches the backend"
        );
    }

    /// `a1`'s state, then its usage, as the stub's row holds them.
    async fn assert_hears_the_current_state(lines: &mut mpsc::Receiver<Outbound>) {
        let state = next_frame(lines).await;
        assert_eq!(state["params"]["sessionId"], "a1", "{state}");
        assert_eq!(
            state["params"]["update"]["sessionUpdate"], "state_update",
            "{state}"
        );
        assert_eq!(state["params"]["update"]["state"], "running", "{state}");
        let usage = next_frame(lines).await;
        assert_eq!(
            usage["params"]["update"]["sessionUpdate"], "usage_update",
            "{usage}"
        );
        assert_eq!(usage["params"]["update"]["used"], 5, "{usage}");
    }

    #[tokio::test]
    async fn a_session_scoped_request_needs_its_session_active_on_the_connection() {
        let (received, mut lines) = answering();
        greeted(&received, &mut lines, &[]).await;
        let ask = async |lines: &mut mpsc::Receiver<Outbound>, frame: Value| {
            received
                .send(frame.to_string().into_bytes())
                .await
                .expect("answering");
            loop {
                let answered = next_frame(lines).await;
                if answered["id"] == frame["id"] {
                    return answered;
                }
            }
        };
        let close = json!({"jsonrpc": "2.0", "id": 3, "method": "session/close",
            "params": {"sessionId": "a1"}});

        let refused = ask(&mut lines, cancel_call_frame(1)).await;
        assert_eq!(refused["error"]["code"], -32002, "{refused}");
        assert_eq!(refused["error"]["data"]["sessionId"], "a1", "{refused}");
        let resume = json!({"jsonrpc": "2.0", "id": 2, "method": "session/resume",
            "params": {"sessionId": "a1"}});
        assert!(ask(&mut lines, resume).await.get("result").is_some());
        let served = ask(&mut lines, cancel_call_frame(4)).await;
        assert_eq!(
            served["error"]["code"], -32602,
            "the backend's answer: {served}"
        );
        assert!(ask(&mut lines, close).await.get("result").is_some());
        let refused = ask(&mut lines, cancel_call_frame(5)).await;
        assert_eq!(refused["error"]["code"], -32002, "{refused}");
    }

    #[tokio::test]
    async fn a_session_active_on_one_connection_is_not_active_on_another() {
        let stub = Arc::new(Stub::default());
        let (received, mut lines) = answering_with(Arc::clone(&stub));
        greeted(&received, &mut lines, &["a1"]).await;
        let (other, mut heard) = answering_with(stub);
        greeted(&other, &mut heard, &[]).await;

        other
            .send(cancel_call_frame(1).to_string().into_bytes())
            .await
            .expect("answering");
        let refused = next_frame(&mut heard).await;
        assert_eq!(refused["error"]["code"], -32002, "{refused}");
        received
            .send(cancel_call_frame(1).to_string().into_bytes())
            .await
            .expect("answering");
        let served = next_frame(&mut lines).await;
        assert_eq!(
            served["error"]["code"], -32602,
            "the backend's answer: {served}"
        );
    }

    #[tokio::test]
    async fn a_bare_resume_sends_the_current_state_before_it_answers() {
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(
            Arc::new(Stub::default()),
            inbound,
            outbound,
        ));
        for frame in [
            initialize_frame(0),
            json!({"jsonrpc": "2.0", "id": 1, "method": "session/resume",
                "params": {"sessionId": "a1"}}),
        ] {
            received
                .send(frame.to_string().into_bytes())
                .await
                .expect("answering");
        }
        assert_eq!(next_frame(&mut lines).await["id"], 0);
        assert_hears_the_current_state(&mut lines).await;
        let answered = next_frame(&mut lines).await;
        assert_eq!(answered["id"], 1, "{answered}");
        assert!(answered.get("result").is_some(), "{answered}");
    }

    /// Makes `a1` active on the connection, reading through the resume's reply.
    async fn resume_a1(received: &mpsc::Sender<Vec<u8>>, lines: &mut mpsc::Receiver<Outbound>) {
        let resume = json!({"jsonrpc": "2.0", "id": 90, "method": method::RESUME,
            "params": {"sessionId": "a1"}});
        received
            .send(resume.to_string().into_bytes())
            .await
            .expect("answering");
        while next_frame(lines).await["id"] != 90 {}
    }

    async fn next_frame(lines: &mut mpsc::Receiver<Outbound>) -> Value {
        let line = tokio::time::timeout(Duration::from_secs(5), lines.recv())
            .await
            .expect("answered in time");
        let Some(Outbound::Line(line)) = line else {
            panic!("the connection closed");
        };
        serde_json::from_str(&line).expect("json")
    }

    /// Initializes the connection and resumes each of `sessions` on it, reading through every
    /// answer, so a session-scoped request may name them.
    async fn greeted(
        received: &mpsc::Sender<Vec<u8>>,
        lines: &mut mpsc::Receiver<Outbound>,
        sessions: &[&str],
    ) {
        let initialize = initialize_frame(0).to_string().into_bytes();
        received.send(initialize).await.expect("answering");
        assert_eq!(next_frame(lines).await["id"], 0);
        for session in sessions {
            let id = format!("set-up:{session}");
            let resume = json!({"jsonrpc": "2.0", "id": id, "method": "session/resume",
                "params": {"sessionId": session}});
            received
                .send(resume.to_string().into_bytes())
                .await
                .expect("answering");
            loop {
                let frame = next_frame(lines).await;
                if frame["id"] == id {
                    assert!(frame.get("result").is_some(), "{frame}");
                    break;
                }
            }
        }
    }

    fn initialize_frame(id: u64) -> Value {
        let params =
            serde_json::to_value(uniji_protocol::initialize::InitializeRequest::uniji_client(
                Implementation::new("test", "0.0.0"),
            ))
            .expect("serialises");
        json!({"jsonrpc": "2.0", "id": id, "method": "initialize", "params": params})
    }

    fn answering() -> (mpsc::Sender<Vec<u8>>, mpsc::Receiver<Outbound>) {
        answering_with(Arc::new(Stub::default()))
    }

    fn answering_with(stub: Arc<Stub>) -> (mpsc::Sender<Vec<u8>>, mpsc::Receiver<Outbound>) {
        let (outbound, lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(stub, inbound, outbound));
        (received, lines)
    }

    /// A scripted stub, what it was asked, and how to answer it.
    struct Scripted {
        stub: Arc<Stub>,
        asked: mpsc::UnboundedReceiver<PromptRequest>,
        answers: mpsc::UnboundedSender<Reply>,
    }

    impl Scripted {
        fn new() -> Self {
            let (asking, asked) = mpsc::unbounded_channel();
            let (answers, answering) = mpsc::unbounded_channel();
            let stub = Arc::new(Stub {
                script: Some(Script {
                    asked: asking,
                    answers: tokio::sync::Mutex::new(answering),
                }),
                ..Stub::default()
            });
            Self {
                stub,
                asked,
                answers,
            }
        }

        async fn connect(&self) -> Peer {
            let (received, lines) = answering_with(Arc::clone(&self.stub));
            let mut peer = Peer { received, lines };
            greeted(&peer.received, &mut peer.lines, &["a1", "a2"]).await;
            peer
        }

        async fn asked(&mut self) -> PromptRequest {
            tokio::time::timeout(Duration::from_secs(5), self.asked.recv())
                .await
                .expect("the backend is asked in time")
                .expect("the stub is there")
        }

        async fn asked_no_more(&mut self) {
            let more = tokio::time::timeout(QUIET, self.asked.recv()).await;
            assert!(more.is_err(), "{more:?}");
        }

        fn answer(&self, message_id: &str) {
            self.answers
                .send(Ok(json!({"messageId": message_id})))
                .expect("the stub is there");
        }
    }

    struct Peer {
        received: mpsc::Sender<Vec<u8>>,
        lines: mpsc::Receiver<Outbound>,
    }

    impl Peer {
        async fn send(&self, frame: Value) {
            self.received
                .send(frame.to_string().into_bytes())
                .await
                .expect("answering");
        }

        async fn prompt(&self, id: u64, session_id: &str, key: Value) {
            self.send(
                json!({"jsonrpc": "2.0", "id": id, "method": "session/prompt", "params": {
                    "sessionId": session_id,
                    "prompt": [{"type": "text", "text": "go"}],
                    "idempotencyKey": key,
                }}),
            )
            .await;
        }

        async fn next(&mut self) -> Value {
            next_frame(&mut self.lines).await
        }
    }

    #[tokio::test]
    async fn a_retry_of_an_inserted_prompt_answers_its_first_message_id() {
        let mut server = Scripted::new();
        let mut peer = server.connect().await;
        peer.prompt(1, "a1", json!("k")).await;
        server.asked().await;
        server.answer("m1");
        assert_eq!(peer.next().await["result"], json!({"messageId": "m1"}));

        let mut other = server.connect().await;
        other.prompt(1, "a1", json!("k")).await;

        assert_eq!(other.next().await["result"], json!({"messageId": "m1"}));
        server.asked_no_more().await;
    }

    #[tokio::test]
    async fn a_retry_of_a_queued_prompt_is_answered_with_it_and_holds_no_request_up() {
        let mut server = Scripted::new();
        let mut first = server.connect().await;
        let mut second = server.connect().await;
        first.prompt(1, "a1", json!("k")).await;
        server.asked().await;
        second.prompt(1, "a1", json!("k")).await;
        second
            .send(
                json!({"jsonrpc": "2.0", "id": 2, "method": "session/resume",
                "params": {"sessionId": "a1"}}),
            )
            .await;
        assert_hears_the_current_state(&mut second.lines).await;
        assert_eq!(second.next().await["id"], 2);

        server.answer("m1");

        assert_eq!(first.next().await["result"], json!({"messageId": "m1"}));
        assert_eq!(second.next().await["result"], json!({"messageId": "m1"}));
        server.asked_no_more().await;
    }

    #[tokio::test]
    async fn a_key_whose_prompt_failed_is_used_again() {
        let mut server = Scripted::new();
        let mut peer = server.connect().await;
        peer.prompt(1, "a1", json!("k")).await;
        server.asked().await;
        server
            .answers
            .send(Err(RpcError::unreachable("gone")))
            .expect("the stub is there");
        assert_eq!(peer.next().await["error"]["message"], "gone");

        peer.prompt(2, "a1", json!("k")).await;
        server.asked().await;
        server.answer("m2");

        assert_eq!(peer.next().await["result"], json!({"messageId": "m2"}));
    }

    #[tokio::test]
    async fn a_key_names_a_prompt_in_its_own_session_only() {
        let mut server = Scripted::new();
        let mut peer = server.connect().await;
        for (id, session_id, message_id) in [(1, "a1", "m1"), (2, "a2", "m2")] {
            peer.prompt(id, session_id, json!("k")).await;
            assert_eq!(&*server.asked().await.session_id.0, session_id);
            server.answer(message_id);
            assert_eq!(
                peer.next().await["result"],
                json!({"messageId": message_id})
            );
        }
    }

    #[tokio::test]
    async fn a_steers_key_counts() {
        let mut server = Scripted::new();
        let mut peer = server.connect().await;
        for id in [1, 2] {
            peer.send(
                json!({"jsonrpc": "2.0", "id": id, "method": "session/prompt", "params": {
                    "sessionId": "a1",
                    "prompt": [{"type": "text", "text": "go"}],
                    "idempotencyKey": "k",
                    "_meta": {"sh.uniji/prompt": {"delivery": "steer"}},
                }}),
            )
            .await;
            if id == 1 {
                server.asked().await;
                server.answer("m1");
            }
            assert_eq!(peer.next().await["result"], json!({"messageId": "m1"}));
        }
        server.asked_no_more().await;
    }

    #[tokio::test]
    async fn a_retry_is_answered_before_its_delivery_is_checked() {
        let mut server = Scripted::new();
        let mut peer = server.connect().await;
        let sent = |id: u64, delivery: &str| {
            json!({"jsonrpc": "2.0", "id": id, "method": "session/prompt", "params": {
                "sessionId": "a1",
                "prompt": [{"type": "text", "text": "go"}],
                "idempotencyKey": "k",
                "_meta": {"sh.uniji/prompt": {"delivery": delivery}},
            }})
        };
        peer.send(sent(1, "teleport")).await;
        let refused = peer.next().await;
        assert_eq!(refused["error"]["code"], -32602, "{refused}");
        peer.send(sent(2, "steer")).await;
        server.asked().await;
        server.answer("m1");
        assert_eq!(peer.next().await["result"], json!({"messageId": "m1"}));

        peer.send(sent(3, "teleport")).await;

        assert_eq!(peer.next().await["result"], json!({"messageId": "m1"}));
        server.asked_no_more().await;
    }

    #[tokio::test]
    async fn a_malformed_key_is_refused_before_the_backend_and_a_null_one_is_none() {
        let mut server = Scripted::new();
        let mut peer = server.connect().await;
        for malformed in [json!(""), json!("k".repeat(256)), json!(7), json!({})] {
            peer.prompt(1, "a1", malformed).await;
            let refused = peer.next().await;
            assert_eq!(refused["error"]["code"], -32602, "{refused}");
        }
        server.asked_no_more().await;
        for id in [2, 3] {
            peer.prompt(id, "a1", Value::Null).await;
            server.asked().await;
            server.answer(&format!("m{id}"));
            assert_eq!(
                peer.next().await["result"],
                json!({"messageId": format!("m{id}")})
            );
        }
    }

    #[tokio::test]
    async fn withdrawing_a_keyed_prompt_answers_every_request_for_it() {
        let mut server = Scripted::new();
        let mut first = server.connect().await;
        let mut second = server.connect().await;
        first.prompt(1, "a1", json!("k")).await;
        server.asked().await;
        second.prompt(7, "a1", json!("k")).await;

        second
            .send(json!({"jsonrpc": "2.0", "method": "$/cancel_request",
                "params": {"requestId": 7}}))
            .await;

        for (peer, id) in [(&mut first, 1), (&mut second, 7)] {
            let withdrawn = peer.next().await;
            assert_eq!(withdrawn["id"], id, "{withdrawn}");
            assert_eq!(withdrawn["error"]["code"], -32800, "{withdrawn}");
        }
        first.prompt(2, "a1", json!("k")).await;
        server.asked().await;
    }

    #[tokio::test]
    async fn a_prompt_whose_client_hung_up_answers_its_retry() {
        let mut server = Scripted::new();
        let lost = server.connect().await;
        lost.prompt(1, "a1", json!("k")).await;
        server.asked().await;
        drop(lost);
        tokio::time::sleep(QUIET).await;
        let mut peer = server.connect().await;
        peer.prompt(1, "a1", json!("k")).await;

        server.answer("m1");

        assert_eq!(peer.next().await["result"], json!({"messageId": "m1"}));
        server.asked_no_more().await;
    }

    #[tokio::test]
    async fn a_retry_after_its_session_was_deleted_is_a_new_prompt() {
        let mut server = Scripted::new();
        let mut peer = server.connect().await;
        let mut other = server.connect().await;
        peer.prompt(1, "a1", json!("k")).await;
        server.asked().await;
        server.answer("m1");
        assert_eq!(peer.next().await["result"], json!({"messageId": "m1"}));
        peer.send(
            json!({"jsonrpc": "2.0", "id": 2, "method": "session/delete",
                         "params": {"sessionId": "a1"}}),
        )
        .await;
        assert_eq!(peer.next().await["result"], json!({}));

        other.prompt(3, "a1", json!("k")).await;

        server.asked().await;
        server.answer("m2");
        assert_eq!(other.next().await["result"], json!({"messageId": "m2"}));
    }

    fn initialize_with(params: &Value) -> Vec<u8> {
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": params})
            .to_string()
            .into_bytes()
    }

    #[tokio::test]
    async fn an_acp_version_below_the_one_served_is_refused_and_the_connection_stays_open() {
        let (received, mut lines) = answering();
        received
            .send(initialize_with(&json!({"protocolVersion": 1})))
            .await
            .expect("answering");
        let refused = next_frame(&mut lines).await;
        assert_eq!(
            refused["error"]["code"],
            uniji_protocol::envelope::error_code::UNSUPPORTED_ACP_VERSION,
            "{refused}"
        );
        assert_eq!(
            refused["error"]["data"],
            json!({"requested": 1, "supported": [2]})
        );

        let resume = json!({"jsonrpc": "2.0", "id": 2, "method": "session/resume",
            "params": {"sessionId": "a1"}});
        received
            .send(resume.to_string().into_bytes())
            .await
            .expect("answering");
        assert_eq!(
            next_frame(&mut lines).await["error"],
            json!(RpcError::initialize_required(method::RESUME)),
            "a refused initialize promotes nothing"
        );

        received
            .send(initialize_frame(3).to_string().into_bytes())
            .await
            .expect("answering");
        let greeted = next_frame(&mut lines).await;
        assert_eq!(greeted["result"]["protocolVersion"], 2, "{greeted}");
    }

    fn acp_initialize_frame(id: u64) -> Value {
        json!({"jsonrpc": "2.0", "id": id, "method": "initialize",
            "params": {"protocolVersion": 2, "info": {"name": "acp", "version": "0"}}})
    }

    async fn answer_to(
        (received, lines): &mut (mpsc::Sender<Vec<u8>>, mpsc::Receiver<Outbound>),
        frame: Value,
    ) -> Value {
        received
            .send(frame.to_string().into_bytes())
            .await
            .expect("answering");
        let answered = next_frame(lines).await;
        assert_eq!(answered["id"], frame["id"], "{answered}");
        answered
    }

    #[tokio::test]
    async fn a_repeated_initialize_sets_what_the_stream_carries() {
        let (live, _) = broadcast::channel(8);
        let say = |number| {
            let emitted = (on_no_topic(), None);
            live.send(Numbered { number, emitted }).expect("subscribed");
        };
        let mut peer = answering_with(Arc::new(Stub {
            live: Some(live.clone()),
            ..Stub::default()
        }));
        answer_to(&mut peer, initialize_frame(0)).await;
        say(1);
        assert_eq!(
            next_frame(&mut peer.1).await["method"],
            "server/on_no_topic"
        );

        let repeated = answer_to(&mut peer, acp_initialize_frame(1)).await;
        assert_eq!(repeated["result"]["protocolVersion"], 2, "{repeated}");
        say(2);
        tokio::time::sleep(QUIET).await;
        assert!(
            peer.1.try_recv().is_err(),
            "an ACP client hears no event on no topic"
        );

        let refused = json!({"jsonrpc": "2.0", "id": 2, "method": "initialize",
            "params": {"protocolVersion": 1}});
        let refused = answer_to(&mut peer, refused).await;
        assert!(refused.get("error").is_some(), "{refused}");
        say(3);
        tokio::time::sleep(QUIET).await;
        assert!(
            peer.1.try_recv().is_err(),
            "a refused repeat changes nothing"
        );

        answer_to(&mut peer, initialize_frame(3)).await;
        say(4);
        assert_eq!(
            next_frame(&mut peer.1).await["method"],
            "server/on_no_topic"
        );
    }

    #[tokio::test]
    async fn initialize_is_refused_after_the_first_other_request() {
        let mut peer = answering();
        let early = json!({"jsonrpc": "2.0", "id": 0, "method": "hello"});
        answer_to(&mut peer, early).await;
        answer_to(&mut peer, initialize_frame(1)).await;
        let notification = json!({"jsonrpc": "2.0", "method": "session/cancel",
            "params": {"sessionId": "a1"}});
        peer.0
            .send(notification.to_string().into_bytes())
            .await
            .expect("answering");
        let repeated = answer_to(&mut peer, initialize_frame(2)).await;
        assert!(repeated.get("result").is_some(), "{repeated}");

        let other = json!({"jsonrpc": "2.0", "id": 3, "method": "hello"});
        answer_to(&mut peer, other).await;

        let late = answer_to(&mut peer, initialize_frame(4)).await;
        assert_eq!(late["error"], json!(RpcError::already_initialized()));
    }

    #[tokio::test]
    async fn a_prompt_closes_the_window_a_repeat_has() {
        let mut server = Scripted::new();
        let mut peer = server.connect().await;
        peer.prompt(1, "a1", Value::Null).await;
        server.asked().await;
        peer.send(initialize_frame(2)).await;

        let refused = next_frame(&mut peer.lines).await;
        assert_eq!(refused["error"], json!(RpcError::already_initialized()));
    }

    #[tokio::test]
    async fn an_acp_version_above_the_one_served_is_answered_with_it() {
        for params in [
            json!({"protocolVersion": 3, "info": {"name": "next", "version": "0"}}),
            json!({"protocolVersion": 65535, "info": 4, "capabilities": [], "_meta": 5}),
        ] {
            let (received, mut lines) = answering();
            received
                .send(initialize_with(&params))
                .await
                .expect("answering");
            let greeted = next_frame(&mut lines).await;
            assert_eq!(greeted["result"]["protocolVersion"], 2, "{greeted}");
        }
    }

    #[tokio::test]
    async fn a_malformed_acp_version_is_invalid_params() {
        let (received, mut lines) = answering();
        let info = json!({"name": "acp", "version": "0"});
        for params in [
            json!({"info": info}),
            json!({"protocolVersion": "2", "info": info}),
            json!({"protocolVersion": 65536, "info": info}),
        ] {
            received
                .send(initialize_with(&params))
                .await
                .expect("answering");
            let refused = next_frame(&mut lines).await;
            assert_eq!(
                refused["error"]["code"],
                uniji_protocol::envelope::error_code::INVALID_PARAMS,
                "{refused}"
            );
        }
    }

    fn assert_refuses_a_batch(answer: &Value) {
        assert_eq!(answer["id"], Value::Null, "{answer}");
        assert!(answer.get("id").is_some(), "{answer}");
        assert_eq!(
            answer["error"]["code"],
            uniji_protocol::envelope::error_code::INVALID_REQUEST,
            "{answer}"
        );
        assert!(answer["error"].get("data").is_none(), "{answer}");
    }

    #[tokio::test]
    async fn a_batch_is_refused_once_and_the_connection_stays() {
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(
            Arc::new(Stub::default()),
            inbound,
            outbound,
        ));
        let resume = json!({"jsonrpc": "2.0", "id": 7, "method": "session/resume",
            "params": {"sessionId": "a1"}});
        let send = async |frame: &Value| {
            let line = frame.to_string().into_bytes();
            received.send(line).await.expect("answering");
        };

        for batch in [json!([]), json!([initialize_frame(0)])] {
            send(&batch).await;
            assert_refuses_a_batch(&next_frame(&mut lines).await);
        }
        send(&resume).await;
        let unpromoted = next_frame(&mut lines).await;
        assert_eq!(
            unpromoted["error"],
            json!(RpcError::initialize_required(method::RESUME)),
            "an initialize in a batch promotes nothing: {unpromoted}"
        );

        send(&initialize_frame(1)).await;
        assert_eq!(next_frame(&mut lines).await["id"], 1);
        for batch in [
            json!([resume, resume]),
            json!([resume]),
            json!([{"jsonrpc": "2.0", "method": "x/ignored"}]),
            json!([1]),
            json!([]),
        ] {
            send(&batch).await;
            assert_refuses_a_batch(&next_frame(&mut lines).await);
        }
        send(&resume).await;
        assert_hears_the_current_state(&mut lines).await;
        let served = next_frame(&mut lines).await;
        assert_eq!(served["id"], 7, "{served}");
        assert!(served.get("result").is_some(), "{served}");
    }

    #[tokio::test]
    async fn a_null_id_is_refused_and_the_next_request_is_served() {
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(
            Arc::new(Stub::default()),
            inbound,
            outbound,
        ));
        for frame in [
            initialize_frame(0),
            json!({"jsonrpc": "2.0", "id": null, "method": "session/resume",
                "params": {"sessionId": "a1"}}),
            json!({"jsonrpc": "2.0", "id": 1, "method": "session/resume",
                "params": {"sessionId": "a1"}}),
        ] {
            let line = frame.to_string().into_bytes();
            received.send(line).await.expect("answering");
        }
        assert_eq!(next_frame(&mut lines).await["id"], 0);
        let refused = next_frame(&mut lines).await;
        assert_eq!(refused.get("id"), Some(&Value::Null), "{refused}");
        assert_eq!(refused["error"]["code"], -32600, "{refused}");
        assert_hears_the_current_state(&mut lines).await;
        let served = next_frame(&mut lines).await;
        assert_eq!(served["id"], 1, "{served}");
        assert!(served.get("result").is_some(), "{served}");
    }

    #[tokio::test]
    async fn a_batch_behind_an_unanswered_request_is_refused_without_waiting_on_it() {
        let stub = Arc::new(Stub::default());
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(Arc::clone(&stub), inbound, outbound));
        greeted(&received, &mut lines, &["a1"]).await;
        for frame in [
            json!({"jsonrpc": "2.0", "id": 1, "method": "session/prompt",
                "params": {"sessionId": "a1", "prompt": []}}),
            json!([{"jsonrpc": "2.0", "id": 2, "method": "session/resume",
                "params": {"sessionId": "a1"}}]),
        ] {
            let line = frame.to_string().into_bytes();
            received.send(line).await.expect("answering");
        }
        assert_refuses_a_batch(&next_frame(&mut lines).await);
        while stub.lock.try_lock().is_ok() {
            tokio::task::yield_now().await;
        }
        stub.gate.notify_one();
        assert_eq!(next_frame(&mut lines).await["id"], 1);
        assert_eq!(stub.resumed.load(Ordering::SeqCst), 1, "the set-up's alone");
    }

    fn cancel_call_frame(id: u64) -> Value {
        json!({"jsonrpc": "2.0", "id": id, "method": "tool_call/cancel",
            "params": {"sessionId": "a1", "toolCallId": "call"}})
    }

    fn set_config_frame(id: u64, session_id: &str, value: &str) -> Value {
        json!({"jsonrpc": "2.0", "id": id, "method": "session/set_config_option", "params": {
            "sessionId": session_id, "configId": "model", "type": "id", "value": value,
        }})
    }

    fn prompt_frame(id: u64, session_id: &str) -> Value {
        json!({"jsonrpc": "2.0", "id": id, "method": "session/prompt",
            "params": {"sessionId": session_id, "prompt": [{"type": "text", "text": "go"}]}})
    }

    #[tokio::test]
    async fn a_request_on_another_session_is_answered_before_a_slow_one_before_it() {
        let stub = Arc::new(Stub::default());
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(Arc::clone(&stub), inbound, outbound));
        stub.config_held.notify_one();
        greeted(&received, &mut lines, &["a1", "a2"]).await;
        for frame in [prompt_frame(1, "a1"), set_config_frame(2, "a2", "opus")] {
            received
                .send(frame.to_string().into_bytes())
                .await
                .expect("answering");
        }

        let fast = tokio::time::timeout(Duration::from_secs(5), next_frame(&mut lines))
            .await
            .expect("answered while the prompt's turn runs");
        assert_eq!(fast["id"], 2);
        stub.gate.notify_one();
        assert_eq!(next_frame(&mut lines).await["id"], 1);
    }

    #[tokio::test]
    async fn a_config_set_takes_effect_before_the_prompt_sent_behind_it() {
        let stub = Arc::new(Stub::default());
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(Arc::clone(&stub), inbound, outbound));
        greeted(&received, &mut lines, &["a1"]).await;
        for frame in [set_config_frame(1, "a1", "opus"), prompt_frame(2, "a1")] {
            received
                .send(frame.to_string().into_bytes())
                .await
                .expect("answering");
        }
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert!(
            stub.turned_under.lock().expect("unpoisoned").is_empty(),
            "the prompt waits on the set before it"
        );

        stub.config_held.notify_one();
        assert_eq!(next_frame(&mut lines).await["id"], 1);
        stub.gate.notify_one();
        assert_eq!(next_frame(&mut lines).await["id"], 2);
        assert_eq!(
            *stub.turned_under.lock().expect("unpoisoned"),
            [Some(json!("opus"))]
        );
    }

    #[tokio::test]
    async fn a_prompt_withdrawn_while_it_waits_still_holds_back_the_requests_behind_it() {
        let stub = Arc::new(Stub::default());
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(Arc::clone(&stub), inbound, outbound));
        greeted(&received, &mut lines, &["a1"]).await;
        for frame in [
            set_config_frame(1, "a1", "opus"),
            prompt_frame(2, "a1"),
            prompt_frame(3, "a1"),
            json!({"jsonrpc": "2.0", "method": "$/cancel_request", "params": {"requestId": 2}}),
        ] {
            received
                .send(frame.to_string().into_bytes())
                .await
                .expect("answering");
        }
        let withdrawn = next_frame(&mut lines).await;
        assert_eq!(withdrawn["id"], 2, "{withdrawn}");
        assert_eq!(withdrawn["error"]["code"], -32800, "{withdrawn}");
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert!(
            stub.turned_under.lock().expect("unpoisoned").is_empty(),
            "the prompt behind still waits on the set"
        );

        stub.config_held.notify_one();
        assert_eq!(next_frame(&mut lines).await["id"], 1);
        stub.gate.notify_one();
        assert_eq!(next_frame(&mut lines).await["id"], 3);
        assert_eq!(
            *stub.turned_under.lock().expect("unpoisoned"),
            [Some(json!("opus"))]
        );
    }

    /// A backend may deliver a steer at the turn's next step boundary, after a tool call that
    /// may run for minutes: a stop sent meanwhile must not wait for it.
    #[tokio::test]
    async fn requests_behind_an_accepted_steer_are_served_before_it_is_delivered() {
        let stub = Arc::new(Stub::default());
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(Arc::clone(&stub), inbound, outbound));
        let frame = |value: Value| value.to_string().into_bytes();
        greeted(&received, &mut lines, &["a1"]).await;
        for line in [
            frame(
                json!({"jsonrpc": "2.0", "id": 1, "method": "session/prompt", "params": {
                    "sessionId": "a1",
                    "prompt": [{"type": "text", "text": "and"}],
                    "_meta": {"sh.uniji/prompt": {"delivery": "steer"}},
                }}),
            ),
            frame(
                json!({"jsonrpc": "2.0", "id": 2, "method": "session/set_config_option",
                "params": {"sessionId": "a1", "configId": "mode", "value": "plan"}}),
            ),
        ] {
            received.send(line).await.expect("answering");
        }
        let mut answered = Vec::new();
        let mut next = async || loop {
            let Some(Outbound::Line(line)) = lines.recv().await else {
                panic!("the connection closed");
            };
            let frame: Value = serde_json::from_str(&line).expect("json");
            if frame["id"] == 1 || frame["id"] == 2 {
                return frame;
            }
        };

        let first = tokio::time::timeout(Duration::from_secs(5), next())
            .await
            .expect("the option is answered while the steer waits");
        answered.push(first["id"].clone());
        stub.delivered.notify_one();
        let second = tokio::time::timeout(Duration::from_secs(5), next())
            .await
            .expect("the steer is answered once delivered");
        answered.push(second["id"].clone());

        assert_eq!(answered, [json!(2), json!(1)]);
        assert_eq!(second["result"], json!({"messageId": "m2"}));
    }

    #[tokio::test]
    async fn a_delivery_the_protocol_does_not_define_is_refused_before_the_backend() {
        let refused = dispatch(
            &Stub::default(),
            method::PROMPT,
            json!({
                "sessionId": "a1",
                "prompt": [],
                "_meta": {"sh.uniji/prompt": {"delivery": "queue"}},
            }),
        )
        .await
        .expect_err("refused");

        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS
        );
    }

    #[tokio::test]
    async fn an_event_published_after_a_snapshot_is_read_follows_its_reply() {
        for (name, params) in [
            (method::OPEN_SESSION, json!({"sessionId": "a1"})),
            (
                method::PAGE,
                json!({"sessionId": "a1", "before": 9, "limit": 1}),
            ),
        ] {
            let (live, _) = broadcast::channel(8);
            let publish = |id: u64| {
                let numbered = Numbered {
                    number: id,
                    emitted: (entry(id), Some(id)),
                };
                live.send(numbered).expect("the connection listens");
            };
            let stub = Arc::new(Stub {
                live: Some(live.clone()),
                ..Stub::default()
            });
            let (outbound, mut lines) = Outbox::new();
            let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
            tokio::spawn(answer_in_order(Arc::clone(&stub), inbound, outbound));
            let initialize = initialize_frame(1).to_string().into_bytes();
            received.send(initialize).await.expect("answering");
            assert_eq!(next_frame(&mut lines).await["id"], 1);
            resume_a1(&received, &mut lines).await;

            let request = json!({"jsonrpc": "2.0", "id": 2, "method": name, "params": params});
            let request = request.to_string().into_bytes();
            received.send(request).await.expect("answering");
            stub.snapshot.asked.notified().await;
            publish(1);
            assert_eq!(
                next_frame(&mut lines).await["params"]["_meta"]["sh.uniji/seq"]["seq"],
                1,
                "a snapshot not read yet holds nothing back"
            );

            stub.snapshot.fetched.notify_one();
            stub.snapshot.held.notified().await;
            publish(2);
            tokio::time::sleep(QUIET).await;
            stub.snapshot.answered.notify_one();

            let reply = next_frame(&mut lines).await;
            assert_eq!(reply["id"], 2, "{name}: {reply}");
            assert_eq!(
                next_frame(&mut lines).await["params"]["_meta"]["sh.uniji/seq"]["seq"],
                2
            );
            publish(3);
            assert_eq!(
                next_frame(&mut lines).await["params"]["_meta"]["sh.uniji/seq"]["seq"],
                3,
                "the hold ends with the reply"
            );
        }
    }

    fn named(frame: &Value) -> &str {
        match (&frame["method"], frame.get("result"), frame.get("error")) {
            (Value::String(method), ..) => method,
            (_, Some(_), _) => "result",
            _ => "error",
        }
    }

    /// `docs/protocol/permissions.md` § The life of a request
    #[tokio::test]
    async fn a_resolution_precedes_the_reply_to_the_answer_that_won_and_to_the_one_that_lost() {
        let (live, _) = broadcast::channel(8);
        let stub = Arc::new(Stub {
            live: Some(live),
            ..Stub::default()
        });
        let mut connections = Vec::new();
        for _ in 0..2 {
            let (outbound, mut lines) = Outbox::new();
            let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
            tokio::spawn(answer_in_order(Arc::clone(&stub), inbound, outbound));
            let initialize = initialize_frame(1).to_string().into_bytes();
            received.send(initialize).await.expect("answering");
            assert_eq!(next_frame(&mut lines).await["id"], 1);
            resume_a1(&received, &mut lines).await;
            connections.push((received, lines));
        }
        let respond = json!({"jsonrpc": "2.0", "id": 2, "method": method::PERMISSION_RESPOND,
            "params": {"permissionId": "p1", "outcome": {"outcome": "selected", "optionId": "a"}}});
        let mut heard = Vec::new();
        for (received, lines) in &mut connections {
            let request = respond.to_string().into_bytes();
            received.send(request).await.expect("answering");
            let mut frames = Vec::new();
            for _ in 0..3 {
                frames.push(named(&next_frame(lines).await).to_string());
            }
            heard.push(frames);
        }
        let resolved = uniji_protocol::notification::PERMISSION_RESOLVED;
        assert_eq!(heard[0], [resolved, "result", "session/update"]);
        assert_eq!(heard[1], [resolved, "session/update", "error"]);
    }

    /// `docs/protocol/permissions.md` § Asking every connection
    #[tokio::test]
    async fn a_question_is_asked_where_its_session_is_active_and_withdrawn_once_answered() {
        let (live, _) = broadcast::channel(8);
        let stub = Arc::new(Stub {
            live: Some(live.clone()),
            ..Stub::default()
        });
        let mut connections = Vec::new();
        for sessions in [&["a1"][..], &["a1"], &[]] {
            let (outbound, mut lines) = Outbox::new();
            let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
            tokio::spawn(answer_in_order(Arc::clone(&stub), inbound, outbound));
            greeted(&received, &mut lines, sessions).await;
            connections.push((received, lines));
        }
        let raised = Event::from_notification(
            uniji_protocol::notification::PERMISSION_REQUESTED,
            json!({"sessionId": "a1", "permissionId": "p1", "title": "Write",
                "options": [{"optionId": "a", "name": "Allow", "kind": "allow_once"}]}),
        )
        .expect("known")
        .expect("a permission");
        let _ = live.send(Numbered {
            number: 1,
            emitted: (raised, None),
        });
        let mut asked = Vec::new();
        for (_, lines) in &mut connections {
            let frames = quiet_frames(lines).await;
            asked.push(
                frames
                    .into_iter()
                    .find(|frame| frame["method"] == "session/request_permission"),
            );
        }
        let [Some(first), Some(second), None] = asked.as_slice() else {
            panic!("asked where a1 is active only: {asked:?}")
        };
        assert_eq!(
            first["params"]["_meta"]["sh.uniji/permission"]["permissionId"],
            "p1"
        );

        let answer = json!({"jsonrpc": "2.0", "id": first["id"],
            "result": {"outcome": {"outcome": "selected", "optionId": "a"}}});
        connections[0]
            .0
            .send(answer.to_string().into_bytes())
            .await
            .expect("answering");
        let withdrawn = |frames: &[Value]| {
            frames
                .iter()
                .filter(|frame| frame["method"] == "$/cancel_request")
                .map(|frame| frame["params"]["requestId"].clone())
                .collect::<Vec<_>>()
        };
        let heard: Vec<Vec<Value>> =
            futures::future::join_all(connections.iter_mut().map(|(_, lines)| quiet_frames(lines)))
                .await;
        assert!(stub.permission_answered.load(Ordering::SeqCst));
        assert_eq!(withdrawn(&heard[0]), Vec::<Value>::new());
        assert_eq!(withdrawn(&heard[1]), [second["id"].clone()]);
        assert_eq!(withdrawn(&heard[2]), Vec::<Value>::new());
    }

    async fn quiet_frames(lines: &mut mpsc::Receiver<Outbound>) -> Vec<Value> {
        let mut frames = Vec::new();
        while let Ok(Some(Outbound::Line(line))) = tokio::time::timeout(QUIET, lines.recv()).await {
            frames.push(serde_json::from_str(&line).expect("json"));
        }
        frames
    }

    fn row(status: &str) -> Event {
        Event::from_notification(
            uniji_protocol::notification::SESSION_CHANGED,
            json!({"session": {
                "sessionId": "a1",
                "title": "t",
                "_meta": {"sh.uniji/session": {
                    "agent": "a",
                    "capabilities": {},
                    "promptCapabilities": {},
                    "createdAt": 1, "state": status, "lastError": null,
                }},
            }}),
        )
        .expect("known")
        .expect("a row")
    }

    #[tokio::test]
    async fn a_state_read_off_a_row_the_replay_covers_is_not_sent_after_it() {
        let (live, events) = broadcast::channel(8);
        let turn_end =
            Event::StateUpdate(uniji_protocol::prompt::StateUpdateNotification::turn_ended(
                "a1".into(),
                "end_turn".into(),
                None,
            ));
        for event in [row("running"), turn_end, row("idle")] {
            live.send(Numbered {
                number: 1,
                emitted: (event, None),
            })
            .expect("subscribed");
        }
        let (outbound, mut lines) = Outbox::new();
        let (replays, requests) = mpsc::unbounded_channel();
        let (done, written) = tokio::sync::oneshot::channel();
        let (held, _holding) = tokio::sync::oneshot::channel();
        let (go, going) = tokio::sync::oneshot::channel();
        go.send(true).expect("unread");
        replays
            .send(ReplayRequest {
                session_id: "a1".into(),
                replaying: Replaying::History,
                held,
                go: going,
                done,
            })
            .expect("queued");
        tokio::spawn(forward(
            Arc::new(Stub::default()),
            events.into(),
            requests,
            (
                SnapshotHold::new().1,
                ReplyOrder::new().1,
                AccountsFeed::default(),
                watch::channel(following_a1()).1,
            ),
            Questioning::default(),
            outbound,
        ));
        written.await.expect("answered").expect("replayed");

        let mut states = Vec::new();
        while let Ok(Some(Outbound::Line(line))) = tokio::time::timeout(QUIET, lines.recv()).await {
            let frame: Value = serde_json::from_str(&line).expect("json");
            if frame["params"]["update"]["sessionUpdate"] == "state_update" {
                states.push(frame["params"]["update"]["state"].clone());
            }
        }
        assert_eq!(
            states,
            Vec::<Value>::new(),
            "the replay already holds the state"
        );
        drop(replays);
    }

    #[tokio::test]
    async fn a_relay_that_lags_closes_the_connection_rather_than_going_quiet() {
        let (live, events) = broadcast::channel::<Emitted>(1);
        for id in 1..=4 {
            live.send((entry(id), None)).expect("subscribed");
        }
        let (outbound, _lines) = Outbox::new();
        let (_replays, requests) = mpsc::unbounded_channel();
        let forwarded = tokio::spawn(forward(
            Arc::new(Stub::default()),
            events.into(),
            requests,
            (
                SnapshotHold::new().1,
                ReplyOrder::new().1,
                AccountsFeed::default(),
                watch::channel(following_a1()).1,
            ),
            Questioning::default(),
            outbound.clone(),
        ));

        tokio::time::timeout(Duration::from_secs(5), outbound.overflowed())
            .await
            .expect("the lag closes the connection");
        drop(live);
        forwarded.await.expect("the forwarder ends");
    }

    #[tokio::test]
    async fn a_replay_drops_live_transcript_events_it_already_reflects() {
        let (live, events) = broadcast::channel(8);
        live.send(Numbered {
            number: 1,
            emitted: (entry(1), Some(1)),
        })
        .expect("subscribed");
        let (outbound, mut lines) = Outbox::new();
        let (replays, requests) = mpsc::unbounded_channel();
        let (done, written) = tokio::sync::oneshot::channel();
        let (held, _holding) = tokio::sync::oneshot::channel();
        let (go, going) = tokio::sync::oneshot::channel();
        go.send(true).expect("unread");
        replays
            .send(ReplayRequest {
                session_id: "a1".into(),
                replaying: Replaying::History,
                held,
                go: going,
                done,
            })
            .expect("queued");
        tokio::spawn(forward(
            Arc::new(Stub::default()),
            events.into(),
            requests,
            (
                SnapshotHold::new().1,
                ReplyOrder::new().1,
                AccountsFeed::default(),
                watch::channel(following_a1()).1,
            ),
            Questioning::default(),
            outbound,
        ));
        written.await.expect("answered").expect("replayed");
        live.send(Numbered {
            number: 2,
            emitted: (entry(2), Some(2)),
        })
        .expect("subscribed");

        let mut heard = Vec::new();
        while let Ok(Some(Outbound::Line(line))) = tokio::time::timeout(QUIET, lines.recv()).await {
            let frame: Value = serde_json::from_str(&line).expect("json");
            assert_eq!(frame["method"], "session/update");
            heard.push(frame["params"]["_meta"]["sh.uniji/entry"]["id"].clone());
        }
        assert_eq!(
            heard,
            [json!(1), json!(2)],
            "the replay, then only what follows it"
        );
        drop(replays);
    }

    fn reading(state: uniji_protocol::prompt::TurnState) -> Event {
        Event::StateUpdate(uniji_protocol::prompt::StateUpdateNotification {
            session_id: "a1".into(),
            state,
            stop_reason: None,
            error: None,
        })
    }

    fn completion() -> Event {
        Event::StateUpdate(uniji_protocol::prompt::StateUpdateNotification::turn_ended(
            "a1".into(),
            "end_turn".into(),
            None,
        ))
    }

    fn covered_completion_entry_and_later_reading() -> [Event; 4] {
        use uniji_protocol::prompt::TurnState;
        [
            reading(TurnState::Idle),
            completion(),
            entry(2),
            reading(TurnState::RequiresAction),
        ]
    }

    async fn heard_around_a_state_only_resume(
        events: LiveEvents,
        state_through: u64,
        once_sent: impl FnOnce(),
    ) -> Vec<String> {
        let (outbound, mut lines) = Outbox::new();
        let (replays, requests) = mpsc::unbounded_channel();
        let (done, written) = tokio::sync::oneshot::channel();
        let (held, _holding) = tokio::sync::oneshot::channel();
        let (go, going) = tokio::sync::oneshot::channel();
        go.send(true).expect("unread");
        replays
            .send(ReplayRequest {
                session_id: "a1".into(),
                replaying: Replaying::State,
                held,
                go: going,
                done,
            })
            .expect("queued");
        tokio::spawn(forward(
            Arc::new(Stub {
                state_through,
                ..Stub::default()
            }),
            events,
            requests,
            (
                SnapshotHold::new().1,
                ReplyOrder::new().1,
                AccountsFeed::default(),
                watch::channel(following_a1()).1,
            ),
            Questioning::default(),
            outbound,
        ));
        written.await.expect("answered").expect("sent");
        once_sent();

        let mut heard = Vec::new();
        while let Ok(Some(Outbound::Line(line))) = tokio::time::timeout(QUIET, lines.recv()).await {
            let frame: Value = serde_json::from_str(&line).expect("json");
            let update = &frame["params"]["update"];
            heard.push(match update["sessionUpdate"].as_str() {
                Some("state_update") => format!("{} {}", update["state"], update["stopReason"]),
                Some("usage_update") => "usage".to_string(),
                _ => format!("entry {}", frame["params"]["_meta"]["sh.uniji/entry"]["id"]),
            });
        }
        drop(replays);
        heard
    }

    const HEARD_AROUND_A_SNAPSHOT: [&str; 5] = [
        "\"running\" null",
        "usage",
        "\"idle\" \"end_turn\"",
        "entry 2",
        "\"requires_action\" null",
    ];

    #[tokio::test]
    async fn a_state_only_resume_drops_the_readings_its_backend_says_it_covers() {
        let (live, events) = broadcast::channel(8);
        for (number, event) in (1..).zip(covered_completion_entry_and_later_reading()) {
            live.send(Numbered {
                number,
                emitted: (event, None),
            })
            .expect("subscribed");
        }
        assert_eq!(
            heard_around_a_state_only_resume(events.into(), 3, || {}).await,
            HEARD_AROUND_A_SNAPSHOT,
            "the snapshot, the completion and transcript it does not hold, then what follows it"
        );
    }

    #[tokio::test]
    async fn a_state_only_resume_drops_the_readings_its_connection_queued_before_it() {
        let (live, events) = broadcast::channel::<Emitted>(8);
        let [covered, completed, transcript, after] = covered_completion_entry_and_later_reading();
        for event in [covered, completed, transcript] {
            live.send((event, None)).expect("subscribed");
        }
        let once_sent = || {
            live.send((after, None)).expect("subscribed");
        };
        assert_eq!(
            heard_around_a_state_only_resume(events.into(), 0, once_sent).await,
            HEARD_AROUND_A_SNAPSHOT,
            "only what was queued before the snapshot is covered"
        );
    }

    #[tokio::test]
    async fn the_forwarder_holds_live_events_from_a_replays_request_until_it_is_written() {
        let (live, events) = broadcast::channel(8);
        let (outbound, mut lines) = Outbox::new();
        let (replays, requests) = mpsc::unbounded_channel();
        tokio::spawn(forward(
            Arc::new(Stub::default()),
            events.into(),
            requests,
            (
                SnapshotHold::new().1,
                ReplyOrder::new().1,
                AccountsFeed::default(),
                watch::channel(following_a1()).1,
            ),
            Questioning::default(),
            outbound,
        ));
        let held = hold_for_replay(&replays, "a1".into(), Replaying::History)
            .await
            .expect("held");
        live.send(Numbered {
            number: 2,
            emitted: (entry(2), Some(2)),
        })
        .expect("subscribed");
        assert_eq!(
            silent(&mut lines).await,
            None,
            "a live event overtook the replay"
        );
        held.replay(&Stub::default()).await.expect("replayed");

        let mut heard = Vec::new();
        while let Ok(Some(Outbound::Line(line))) = tokio::time::timeout(QUIET, lines.recv()).await {
            let frame: Value = serde_json::from_str(&line).expect("json");
            heard.push(frame["params"]["_meta"]["sh.uniji/entry"]["id"].clone());
        }
        assert_eq!(
            heard,
            [json!(1), json!(2)],
            "the replay, then the held event"
        );
    }

    /// `uniji-service`'s health check connects and closes without a byte.
    #[tokio::test]
    async fn a_connection_closed_before_any_request_is_dropped_quietly() {
        let (server, client) = tokio::io::duplex(64);
        drop(client);
        assert!(upgrade(server, None).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_peer_that_sends_no_request_is_dropped_at_the_deadline() {
        use tokio::io::AsyncReadExt as _;

        let (server, mut client) = tokio::io::duplex(64);
        let refused = upgrade_within(server, None, Duration::from_millis(50)).await;
        assert!(refused.is_err(), "an idle peer was kept waiting");

        let mut rest = Vec::new();
        let closed = tokio::time::timeout(QUIET, client.read_to_end(&mut rest)).await;
        assert!(matches!(closed, Ok(Ok(0))), "the connection was left open");
    }

    impl Stub {
        fn read_usage(&self, observed_at: u64) {
            let account = serde_json::from_value(json!({
                "accountId": "a", "provider": "p", "providerName": "P", "agents": [],
                "observedAt": observed_at, "report": {"status": "error", "message": "x"}
            }))
            .expect("an account");
            let mut out = Vec::new();
            let usage = self.usage.as_ref().expect("advertised");
            let mut held = usage.lock().expect("unpoisoned");
            held.replace(vec![account], &mut out);
            let live = self.live.as_ref().expect("live");
            for emitted in out {
                let _ = live.send(Numbered { number: 1, emitted });
            }
            let _ = live.send(Numbered {
                number: 1,
                emitted: (entry(observed_at), None),
            });
        }
    }

    fn entry_on(session_id: &str, id: u64) -> Event {
        let Event::TranscriptEntry(mut params) = entry(id) else {
            unreachable!("an entry")
        };
        params.session_id = session_id.into();
        Event::TranscriptEntry(params)
    }

    async fn silent(lines: &mut mpsc::Receiver<Outbound>) -> Option<Value> {
        let line = tokio::time::timeout(Duration::from_millis(200), lines.recv())
            .await
            .ok()?;
        let Some(Outbound::Line(line)) = line else {
            panic!("the connection closed");
        };
        Some(serde_json::from_str(&line).expect("json"))
    }

    #[tokio::test]
    async fn an_acp_client_hears_the_sessions_it_set_up_until_it_closes_them() {
        let (live, _) = broadcast::channel(16);
        let stub = Arc::new(Stub {
            live: Some(live.clone()),
            ..granting(&[ForkHistory::Verbatim])
        });
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(Arc::clone(&stub), inbound, outbound));
        let ask = |id: u64, name: &str, params: Value| {
            json!({"jsonrpc": "2.0", "id": id, "method": name, "params": params})
                .to_string()
                .into_bytes()
        };
        let bare = json!({"protocolVersion": 2, "info": {"name": "zed", "version": "0.0.0"}});
        received
            .send(ask(1, method::INITIALIZE, bare))
            .await
            .expect("answering");
        assert!(next_frame(&mut lines).await["result"].is_object());
        let mut number = 0;
        let mut publish = |event: Event| {
            number += 1;
            let _ = live.send(Numbered {
                number,
                emitted: (event, None),
            });
        };

        publish(entry_on("a1", 1));
        publish(Event::SessionDeleted(
            uniji_protocol::session::SessionDeletedNotification {
                session_id: "a0".into(),
            },
        ));
        assert_eq!(silent(&mut lines).await, None, "nothing it did not set up");

        let resume = json!({"sessionId": "a1", "cwd": "/"});
        received
            .send(ask(2, method::RESUME, resume))
            .await
            .expect("answering");
        assert_hears_the_current_state(&mut lines).await;
        assert_eq!(next_frame(&mut lines).await["id"], 2);
        publish(entry_on("a1", 2));
        let heard = next_frame(&mut lines).await;
        assert_eq!(
            heard["method"],
            uniji_protocol::notification::SESSION_UPDATE
        );
        assert_eq!(heard["params"]["sessionId"], "a1");

        let forking = json!({"sessionId": "a1", "cwd": "/"});
        received
            .send(ask(3, method::FORK, forking))
            .await
            .expect("answering");
        assert_eq!(next_frame(&mut lines).await["result"]["sessionId"], "a2");
        publish(entry_on("a2", 1));
        assert_eq!(next_frame(&mut lines).await["params"]["sessionId"], "a2");

        let close = json!({"sessionId": "a1"});
        received
            .send(ask(4, method::CLOSE, close))
            .await
            .expect("answering");
        assert_eq!(next_frame(&mut lines).await["id"], 4);
        publish(entry_on("a1", 3));
        assert_eq!(silent(&mut lines).await, None, "nothing after its close");
        publish(entry_on("a2", 2));
        assert_eq!(next_frame(&mut lines).await["params"]["sessionId"], "a2");
    }

    #[tokio::test]
    async fn an_event_landing_while_an_acp_client_resumes_is_held_until_the_reply() {
        let (live, _) = broadcast::channel(16);
        let (delivery, delivering) = watch::channel(Delivery::promoted(false));
        let verb = SetUpVerb::Resumed("a1".into());
        delivery.send_modify(|delivery| delivery.setting_up(&verb));
        let (outbound, mut lines) = Outbox::new();
        let (_replays, requests) = mpsc::unbounded_channel();
        let forwarded = tokio::spawn(forward(
            Arc::new(Stub::default()),
            live.subscribe().into(),
            requests,
            (
                SnapshotHold::new().1,
                ReplyOrder::new().1,
                AccountsFeed::default(),
                delivering,
            ),
            Questioning::default(),
            outbound,
        ));
        let send = |number, event| {
            let _ = live.send(Numbered {
                number,
                emitted: (event, None),
            });
        };
        send(1, entry_on("a1", 1));
        send(2, entry_on("a9", 1));
        assert_eq!(silent(&mut lines).await, None, "held while it sets up");

        delivery.send_modify(|delivery| delivery.answered(&verb, Some(&json!({}))));
        send(3, entry_on("a1", 2));
        let first = next_frame(&mut lines).await;
        let second = next_frame(&mut lines).await;
        let ids =
            [first, second].map(|frame| frame["params"]["_meta"]["sh.uniji/entry"]["id"].clone());
        assert_eq!(
            ids,
            [json!(1), json!(2)],
            "the held event first, then the live one"
        );
        assert_eq!(silent(&mut lines).await, None);
        forwarded.abort();
    }

    #[tokio::test]
    async fn only_a_subscriber_hears_of_accounts_and_hears_of_everything_else_too() {
        let (live, _) = broadcast::channel(8);
        let stub = Arc::new(Stub {
            live: Some(live),
            usage: Some(std::sync::Mutex::default()),
            ..Stub::default()
        });
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(Arc::clone(&stub), inbound, outbound));
        let ask = |id: u64, name: &str, params: Value| {
            json!({"jsonrpc": "2.0", "id": id, "method": name, "params": params})
                .to_string()
                .into_bytes()
        };
        let initialize = initialize_frame(1).to_string().into_bytes();
        received.send(initialize).await.expect("answering");
        let initialized = next_frame(&mut lines).await;
        assert_eq!(
            initialized["result"]["capabilities"]["_meta"]["sh.uniji/subscriptions"],
            json!({"topics": ["accounts"]})
        );
        resume_a1(&received, &mut lines).await;
        let recorded = uniji_protocol::notification::SESSION_UPDATE;

        stub.read_usage(1);
        assert_eq!(next_frame(&mut lines).await["method"], recorded);

        let request = ask(2, method::SUBSCRIBE, json!({"topic": "accounts"}));
        received.send(request).await.expect("answering");
        assert_eq!(next_frame(&mut lines).await["result"]["seq"], 1);
        let request = ask(3, method::LIST_ACCOUNTS, Value::Null);
        received.send(request).await.expect("answering");
        let listed = next_frame(&mut lines).await;
        assert_eq!(listed["result"]["seq"], 1);
        assert_eq!(listed["result"]["accounts"][0]["observedAt"], 1);

        stub.read_usage(2);
        let account = next_frame(&mut lines).await;
        assert_eq!(
            account["method"],
            uniji_protocol::notification::ACCOUNT_CHANGED
        );
        assert_eq!(
            account["params"]["_meta"]["sh.uniji/seq"],
            json!({"seq": 2, "topic": "accounts"})
        );
        assert_eq!(next_frame(&mut lines).await["method"], recorded);
    }

    #[tokio::test]
    async fn a_loop_serving_accounts_serves_no_other_topic() {
        let stub = Arc::new(Stub {
            usage: Some(std::sync::Mutex::default()),
            ..Stub::default()
        });
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(stub, inbound, outbound));
        let initialize = initialize_frame(1).to_string().into_bytes();
        received.send(initialize).await.expect("answering");
        next_frame(&mut lines).await;

        let subscribe = json!({"jsonrpc": "2.0", "id": 2, "method": method::SUBSCRIBE,
            "params": {"topic": "sessions"}});
        let request = subscribe.to_string().into_bytes();
        received.send(request).await.expect("answering");
        assert_eq!(
            next_frame(&mut lines).await["error"]["code"],
            uniji_protocol::envelope::error_code::INVALID_PARAMS
        );
    }

    #[tokio::test]
    async fn a_loop_that_declares_no_subscriptions_serves_neither_of_their_methods() {
        let stub = granting(&[]);
        for name in [method::SUBSCRIBE, method::LIST_ACCOUNTS] {
            let reply = dispatch(&stub, name, json!({"topic": "sessions"})).await;
            assert_eq!(reply, Err(RpcError::method_not_found(name)), "{name}");
        }
    }
}
