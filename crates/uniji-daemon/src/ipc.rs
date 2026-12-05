//! The daemon's side of the Uniji protocol: one connection's state machine, every
//! client verb it answers, and the Unix socket it listens on.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use uniji_protocol::{
    initialize::{
        CapabilitiesExt, ClientCapabilitiesExt, InitializeRequestExt, InitializeResponseExt,
        SessionCapabilitiesExt,
    },
    session::ListSessionsRequestExt,
};

use anyhow::{Context, Result};
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use serde_json::Value;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::extension::{Notice, Peer};
use crate::lifecycle::{CloseReason, Lifecycle};
use crate::wire::{self, DaemonRequest, Profile};
use uniji_protocol::entry::v2;
use uniji_protocol::meta::key;
use uniji_protocol::prompt::ContentBlock;
use uniji_protocol::{
    Envelope, RequestId, RpcError,
    elicitation::{RespondElicitationRequest, RespondElicitationResponse},
    event::Event,
    initialize::{InitializeResponse, read_request},
    method, notification,
    permission::{PermissionAnswer, RespondPermissionRequest, RespondPermissionResponse},
    prompt::{
        CancelSessionNotification, CancelTerminalRequest, CancelTerminalResponse,
        CancelToolCallRequest, CancelToolCallResponse, IdempotencyKey, PromptDelivery,
        PromptRequest, PromptRequestExt as _, PromptResponse, check_prompt,
    },
    push::PushRegisterResponse,
    request::ClientRequest,
    sequence::{Seq, SubscribeRequest, SubscribeResponse, Topic},
    session::{
        ArchiveSessionRequest, ArchiveSessionResponse, Checkout, CloseSessionRequest,
        CloseSessionResponse, DeleteSessionRequest, DeleteSessionResponse, ForkCapability,
        ForkHistory, ForkSessionRequest, ListSessionsRequest, ListSessionsResponse, McpServer,
        NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse,
        PageRequest, PageResponse, ResumeSessionRequest, ResumeSessionResponse, RewindCapability,
        RewindMode, RewindRequest, ServerStoppingNotification, SessionChangedNotification,
        SessionDeletedNotification, SessionId, SessionInfo, SessionInfoCapabilities,
        SessionInfoMeta, SessionMark, SessionNewMeta, SessionState,
        SessionSystemPromptCapabilities, SetMarkRequest, SetMarkResponse, SetSessionTitleRequest,
        SetSessionTitleResponse, SetupOffer, SystemPrompt, UnarchiveSessionRequest,
        UnarchiveSessionResponse, check_system_prompt,
    },
    session_options::{
        InitialSessionConfigOption, SessionOptionsMeta, SessionOptionsRequest,
        SessionOptionsResponse, SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
    },
};
use uniji_server::rfc3339_from_millis;

use crate::adapter::adapter_sender;
use crate::browse::Refusal;
use crate::client_setup::ClientSetup;
use crate::config;
use crate::permission::AnswerError;
use crate::preview::PreviewKey;
use crate::sequence::{NumberedEvent, SequencedEvent};
use crate::state::{
    ConnectionLease, DaemonCommand, HandedPrompt, LabelOrigin, PromptTx, QueuedReply, SessionEntry,
    SharedState, TurnControl, Withdrawal,
};
use crate::transcript::{Transcript, record_config, record_rename};
use crate::transport::{ByteLines, ByteSink, LineSink, LineStream, encode_message};
use uniji_protocol::active::ActiveSessions;
use uniji_protocol::question::Answer;
use uniji_server::accept::accept_surviving;
use uniji_server::delivery::{Delivery, Held, SetUpVerb, Verdict};
use uniji_server::effect_order::{EffectOrder, Lane};
use uniji_server::questions;
use uniji_server::replay::Replaying;
use uniji_server::reply_order::{Pace, Question, ReplyOrder};
use uniji_server::serve::{BATCH_REFUSED, INBOUND_DEPTH};
use uniji_server::snapshot::{Holds, SnapshotHold};
use uniji_server::submissions::Submitting;

/// How long a session label may be. Long enough for a sentence naming what the
/// session is about, bounded so a client that keeps renaming cannot grow every
/// `list_sessions` response without limit.
pub(crate) const LABEL_LIMIT: usize = 200;

/// What a connection gains by completing the handshake. Its presence *is* the
/// promotion: before it, no verb is served and no notification is streamed.
#[derive(Clone)]
struct Promoted {
    profile: Profile,
    protocol_version: uniji_protocol::initialize::UnijiVersion,
    /// What this connection receives: [`uniji_server::delivery`].
    ///
    /// Each topic carries the sequence number its subscription began at, and an event at or
    /// below it is dropped: the reply promises the events above it alone.
    delivery: Delivery,
    /// Where this connection's `accounts` subscription began, `None` until it subscribes.
    /// Beside [`Promoted::delivery`] because naming it narrows nothing.
    accounts: Option<Seq>,
    /// Declared ACP's `session.promptSuggestions`, so suggestions reach it.
    prompt_suggestions: bool,
    /// No other request has arrived, so another `initialize` may replace this one.
    repeatable: bool,
    /// Declared ACP's `elicitation.form`, so it is asked elicitations.
    shows_forms: bool,
}

/// What a connection is, before and independently of the handshake.
///
/// Separate from [`Promoted`] because it exists from the moment the socket is
/// accepted: the lease has to outlive every path out of the loop, including one
/// where `initialize` never arrived.
struct Connection {
    presence: crate::push::ConnectionPresence,
    /// The paired device on the other end; `None` for a local connection.
    device: Option<uniji_server::devices::DeviceId>,
    lease: ConnectionLease,
    /// Held for the connection's whole life, which is what keeps the receiving
    /// end from ever closing under the loop.
    notices_tx: mpsc::UnboundedSender<Notice>,
    replays_tx: mpsc::UnboundedSender<ReplayRequest>,
    pauses_tx: mpsc::UnboundedSender<Pause>,
    snapshot_hold: SnapshotHold,
    reply_order: ReplyOrder,
    queued: QueuedPrompts,
    /// The sessions the push task asks the questions of: those active on the connection once
    /// the reply that made them so is queued.
    activity_tx: tokio::sync::watch::Sender<ActiveSessions>,
    asked: AskedQuestions,
}

/// The questions the connection has been sent as requests, shared by the push task, which asks
/// and withdraws them, and the request half, which takes their answers.
type AskedQuestions = Arc<std::sync::Mutex<questions::Asked>>;

/// The push task's half of what a [`Connection`] asks of it.
type AskedOfPushes = (
    mpsc::UnboundedReceiver<Notice>,
    mpsc::UnboundedReceiver<ReplayRequest>,
    mpsc::UnboundedReceiver<Pause>,
    Holds,
    Pace,
    (tokio::sync::watch::Receiver<ActiveSessions>, AskedQuestions),
);

impl Connection {
    fn opened(
        state: &Arc<SharedState>,
        device: Option<uniji_server::devices::DeviceId>,
    ) -> (Self, AskedOfPushes) {
        let (notices_tx, notices) = mpsc::unbounded_channel();
        let (replays_tx, replays) = mpsc::unbounded_channel();
        let (pauses_tx, pauses) = mpsc::unbounded_channel();
        let (snapshot_hold, holds) = SnapshotHold::new();
        let (reply_order, pace) = ReplyOrder::new();
        let (activity_tx, activity) = tokio::sync::watch::channel(ActiveSessions::default());
        let asked = AskedQuestions::default();
        let connection = Self {
            presence: state.push.connection(),
            device,
            lease: ConnectionLease::new(state.clone()),
            notices_tx,
            replays_tx,
            pauses_tx,
            snapshot_hold,
            reply_order,
            queued: QueuedPrompts::default(),
            activity_tx,
            asked: Arc::clone(&asked),
        };
        let questioning = (activity, asked);
        (
            connection,
            (notices, replays, pauses, holds, pace, questioning),
        )
    }
}

/// This connection's prompts still waiting on their hand-over, by request id.
#[derive(Clone, Default)]
struct QueuedPrompts(Arc<std::sync::Mutex<HashMap<RequestId, Withdrawal>>>);

impl QueuedPrompts {
    fn held(&self) -> std::sync::MutexGuard<'_, HashMap<RequestId, Withdrawal>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Holds `withdrawal` until `answer` resolves, however it resolves.
    fn track(&self, id: RequestId, withdrawal: Withdrawal, answer: HeldAnswer) -> HeldAnswer {
        self.held().insert(id.clone(), withdrawal);
        let queued = self.clone();
        Box::pin(async move {
            let answered = answer.await;
            queued.held().remove(&id);
            answered
        })
    }

    fn take(&self, id: &RequestId) -> Option<Withdrawal> {
        self.held().remove(id)
    }
}

/// Holds the push task between two events until `resume` fires or drops.
///
/// Taken around a request that changes what the connection is delivered: every event the
/// push task has not yet consumed is then judged by the new state, and none reaches the
/// socket ahead of the reply.
struct Pause {
    held: tokio::sync::oneshot::Sender<()>,
    resume: tokio::sync::oneshot::Receiver<()>,
}

/// Pauses the push task when `line` is a `_sh.uniji/subscribe` or a repeated `initialize`,
/// returning what resumes it once dropped. A push task
/// that has ended holds nothing, and the connection is closing anyway.
/// A request that ends a session's activity changes them too: no event of the session may
/// follow its reply.
async fn pause_if_changing_topics(
    line: &str,
    connection: &Connection,
    promoted: Option<&Promoted>,
) -> Option<tokio::sync::oneshot::Sender<()>> {
    let ends = || matches!(set_up_verb(line), Some(SetUpVerb::Ended(_)));
    let repeats = || {
        promoted.is_some_and(|promoted| promoted.repeatable)
            && asks(line, "initialize", method::INITIALIZE)
    };
    let changes = changes_topics(line) || repeats() || (promoted.is_some() && ends());
    if !changes {
        return None;
    }
    let (held, paused) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    if connection
        .pauses_tx
        .send(Pause {
            held,
            resume: resumed,
        })
        .is_ok()
    {
        let _ = paused.await;
    }
    Some(resume)
}

/// The set-up or close `line` asks for, so an ACP client's delivery follows it.
fn set_up_verb(line: &str) -> Option<SetUpVerb> {
    // A slash-free probe, as in `changes_topics`; any `\u` escape may spell a method too.
    if !["new", "resume", "fork", "close", "archive", "delete", "\\u"]
        .iter()
        .any(|verb| line.contains(verb))
    {
        return None;
    }
    match serde_json::from_str(line) {
        Ok(Envelope::Request { method, params, .. }) => {
            SetUpVerb::of(&method, &Envelope::params_or_null(params.as_ref()))
        }
        _ => None,
    }
}

fn answered_result(handled: &Handled) -> Option<&Value> {
    match &handled.response {
        Some(Envelope::Response {
            payload: uniji_protocol::ResponsePayload::Result(result),
            ..
        }) => Some(result),
        _ => None,
    }
}

fn changes_topics(line: &str) -> bool {
    asks(line, "subscribe", method::SUBSCRIBE)
}

/// Whether `line` is a request for `wanted`, parsed only once it may spell `probe`.
fn asks(line: &str, probe: &str, wanted: &str) -> bool {
    // A slash-free probe: JSON may escape the method's `/` as `\/`, and any `\u` escape may
    // spell it too.
    [probe, "\\u"].iter().any(|probe| line.contains(probe))
        && matches!(
            serde_json::from_str(line),
            Ok(Envelope::Request { method, .. }) if method == wanted
        )
}

fn question_answered(line: &str) -> Option<Question> {
    if !line.contains("respond") {
        return None;
    }
    match serde_json::from_str(line) {
        Ok(Envelope::Request { method, params, .. }) => {
            Question::answered_by(&method, params.as_ref()?)
        }
        _ => None,
    }
}

/// A `session/resume`'s `replayFrom` history, written by the push task so
/// no live update can overtake the history it continues. Sent before the resume
/// is dispatched: the push task holds every event from `held` until `go` says
/// whether to replay, so none lands between the request and `replay_complete`.
struct ReplayRequest {
    session_id: SessionId,
    replaying: Replaying,
    held: tokio::sync::oneshot::Sender<()>,
    go: tokio::sync::oneshot::Receiver<bool>,
    /// The error the resume is answered with when the replay could not be read.
    done: tokio::sync::oneshot::Sender<Result<(), RpcError>>,
}

/// Binds the daemon's socket.
///
/// Split from [`serve`] so a caller can bind *before* it starts anything that
/// will connect to it; binding first is what makes the ordering a guarantee
/// instead of a race.
///
/// # Errors
///
/// When the socket cannot be bound, such as a path another daemon already holds, or its
/// mode cannot be made private.
pub fn bind(socket_path: &Path) -> Result<UnixListener> {
    let listener = UnixListener::bind(socket_path)
        .with_context(|| format!("binding socket at {}", socket_path.display()))?;
    crate::instance::make_socket_private(socket_path)?;
    Ok(listener)
}

/// Binds the daemon's socket at `socket_path` and serves it until shutdown.
///
/// # Errors
///
/// What [`bind`] fails with; once bound, it serves until shutdown.
pub async fn serve(socket_path: PathBuf, state: Arc<SharedState>) -> Result<()> {
    serve_on(bind(&socket_path)?, state).await
}

/// Serves every connection to a socket [`bind`] already bound, until a client asks the
/// daemon to shut down.
///
/// # Errors
///
/// None: a failed connection ends alone, and a failed accept is retried.
pub async fn serve_on(listener: UnixListener, state: Arc<SharedState>) -> Result<()> {
    let mut connections = tokio::task::JoinSet::new();
    loop {
        let (stream, _addr) = tokio::select! {
            accepted = accept_surviving(&listener) => accepted,
            Some(_) = connections.join_next() => continue,
            () = state.shutdown.wait() => {
                tracing::info!("shutdown requested; stopping");
                state.adapters.host_acks.stop_all();
                until_left(connections, &state).await;
                return Ok(());
            }
        };
        let state = state.clone();
        connections.spawn(async move {
            if let Err(err) = handle_client(stream, state).await {
                tracing::warn!(?err, "client connection ended with an error");
            }
        });
    }
}

/// Returns once every connection has closed, or [`LEAVE_WITHIN`] has passed.
pub(crate) async fn until_left(mut connections: tokio::task::JoinSet<()>, state: &SharedState) {
    tokio::select! {
        () = async { while connections.join_next().await.is_some() {} } => {}
        () = state.shutdown.wait_past(LEAVE_WITHIN) => {
            tracing::debug!(open = connections.len(), "leaving connections that did not close");
        }
    }
}

/// Returns once every held answer is queued, or [`ANSWER_WITHIN`] has passed.
async fn finish_held(held: &mut tokio::task::JoinSet<()>, state: &SharedState) {
    tokio::select! {
        () = async { while held.join_next().await.is_some() {} } => {}
        () = state.shutdown.wait_past(ANSWER_WITHIN) => {}
    }
}

/// Returns once `task` runs no more. It may have been awaited already, which its handle
/// admits once only.
async fn end(task: tokio::task::JoinHandle<()>) {
    if !task.is_finished() {
        task.abort();
        let _ = task.await;
    }
}

/// What the delivery task does with `event` under `snapshot`, a replayed one dropped.
fn judged(
    snapshot: &Delivering,
    replayed_through: &HashMap<SessionId, ReplayCoverage>,
    NumberedEvent { source, number }: &NumberedEvent,
) -> Verdict {
    if already_replayed(replayed_through, &source.event, *number) {
        Verdict::Drop
    } else {
        snapshot.verdict(source, *number)
    }
}

/// Writes what `snapshot` now claims of the held events, ahead of any later event. `false`
/// once the writer is gone.
async fn release_held(
    (held, behind): (&mut Held<NumberedEvent>, &mut questions::Behind),
    snapshot: &Delivering,
    replayed_through: &HashMap<SessionId, ReplayCoverage>,
    outbound: &mpsc::Sender<Outbound>,
) -> bool {
    let mut envelopes: Vec<Envelope> = held
        .release(|event| judged(snapshot, replayed_through, event))
        .into_iter()
        .filter_map(|NumberedEvent { source, .. }| {
            source.event.into_sequenced_envelope(source.seq).ok()
        })
        .collect();
    envelopes.extend(behind.released(!held.is_empty()));
    let bounded = snapshot.profile == Some(Profile::Trusted);
    envelopes.is_empty()
        || outbound
            .send(Outbound::Peer { envelopes, bounded })
            .await
            .is_ok()
}

/// Given up on at the cut, since a peer that stopped reading leaves no room in the queue.
async fn say_stopping(
    outbound: &mpsc::Sender<Outbound>,
    bounded: bool,
    cut: &mut tokio::sync::watch::Receiver<bool>,
) {
    let envelope = match Event::ServerStopping(ServerStoppingNotification {}).into_envelope() {
        Ok(envelope) => envelope,
        Err(err) => {
            tracing::warn!(?err, "dropping an unserializable event");
            return;
        }
    };
    tokio::select! {
        biased;
        _ = cut.wait_for(|cut| *cut) => {}
        _ = queue_one(envelope, bounded, outbound) => {}
    }
}

/// `false` once the writer is gone.
async fn queue_one(envelope: Envelope, bounded: bool, outbound: &mpsc::Sender<Outbound>) -> bool {
    let envelopes = vec![envelope];
    outbound
        .send(Outbound::Peer { envelopes, bounded })
        .await
        .is_ok()
}

async fn handle_client(stream: UnixStream, state: Arc<SharedState>) -> Result<()> {
    let (read_half, write_half) = stream.into_split();
    serve_connection(ByteLines::new(read_half), ByteSink(write_half), state).await
}

/// Numbers each connection for the log: two clients of one build send the same handshake,
/// so only this says which one stalled.
static NEXT_PEER: AtomicU64 = AtomicU64::new(1);

/// Separates a stall from a healthy write: an order of magnitude under the ten-plus seconds
/// observed, and orders above a loopback write.
const SLOW_PEER_WRITE: std::time::Duration = std::time::Duration::from_secs(1);

/// How long a stopping daemon waits for its connections to finish and close.
const LEAVE_WITHIN: std::time::Duration = std::time::Duration::from_millis(250);

/// How much of [`LEAVE_WITHIN`] an answer in flight may take; the rest is the close's.
const ANSWER_WITHIN: std::time::Duration = std::time::Duration::from_millis(200);

/// How many outbound items may sit between a producer and the socket.
///
/// Bounded so a peer that stopped reading back-pressures this connection's own producers
/// rather than growing a queue without limit.
const OUTBOUND_DEPTH: usize = 256;

/// Whether this peer is written to under a bound.
fn is_trusted(promoted: Option<&Promoted>) -> bool {
    promoted.is_some_and(|connection| connection.profile == Profile::Trusted)
}

/// What this connection owes its peer, in the order it was queued.
///
/// One queue for four producers — replies, replayed records, events, notices —
/// because the socket is one stream and the order it is written in is the
/// order the client applies. One item is written with nothing interleaved,
/// which is what keeps a `subscribe` reply immediately followed by its own
/// replay now that the two no longer share a task with everything else.
enum Outbound {
    /// Written under the peer's own policy, which the sender knows and the
    /// writer does not: a trusted peer is bounded, a client is not. See
    /// [`write_to_peer`].
    Peer {
        envelopes: Vec<Envelope>,
        bounded: bool,
    },
    /// Answered once everything queued before it has reached the socket.
    Flush(tokio::sync::oneshot::Sender<()>),
}

/// The subscription state the delivery task reads, republished by the request
/// task whenever a verb changes it.
///
/// A snapshot rather than a shared lock: the delivery task consults it once
/// per event, and a lock there would hand the starvation back — a request
/// holding it for the length of an adapter spawn is exactly what this split
/// exists to prevent.
#[derive(Clone, Default)]
struct Delivering {
    profile: Option<Profile>,
    delivery: Delivery,
    accounts: Option<Seq>,
    prompt_suggestions: bool,
}

impl Delivering {
    fn of(promoted: Option<&Promoted>) -> Self {
        promoted.map_or_else(Self::default, |connection| Self {
            profile: Some(connection.profile),
            delivery: connection.delivery.clone(),
            accounts: connection.accounts,
            prompt_suggestions: connection.prompt_suggestions,
        })
    }

    /// What the delivery task does with `event`. `accounts` and the un-handshaken are
    /// decided here; every other topic by [`Delivery::judge`].
    fn verdict(&self, event: &SequencedEvent, number: u64) -> Verdict {
        if self.profile.is_none() {
            return Verdict::Drop;
        }
        if matches!(event.event, Event::SessionPromptSuggestionsUpdate(_))
            && !self.prompt_suggestions
        {
            return Verdict::Drop;
        }
        let topic = event.topic();
        if topic == Some(Topic::Accounts) {
            let heard = self
                .accounts
                .is_some_and(|through| event.seq.is_none_or(|seq| seq > through));
            return if heard {
                Verdict::Deliver
            } else {
                Verdict::Drop
            };
        }
        self.delivery.judge(&event.event, event.seq, number)
    }

    #[cfg(test)]
    fn wants(&self, event: &SequencedEvent) -> bool {
        self.verdict(event, u64::MAX) == Verdict::Deliver
    }
}

/// The Uniji protocol's connection state machine, over whichever wire the caller
/// framed. Every transport reaches the protocol through here — see
/// [`crate::transport`] for why that is the whole of "identical framing on
/// both".
///
/// **Four tasks, not one.** Reading requests, answering them, and pushing
/// notifications in one `select!` loop would leave a connection unable to
/// receive while it is asking: `handle_line` is awaited inside the request arm,
/// so for as long as a verb is unanswered the loop is never re-entered and the
/// events arm never fires. A `new_session` on a cold adapter can take tens of
/// seconds, and every push to that client would wait behind it — which reads, to a person
/// with two clients open, as one of them running minutes behind the other. Nothing is
/// dropped, so none of the delivery instrumentation below can see it; the
/// `request_starves_events` integration tests are what do.
///
/// Splitting the writer out is the same change's other half: with the socket
/// write in a task of its own, a peer that stops reading parks the writer, and
/// the push task keeps draining its `broadcast::Receiver` until the outbound
/// queue is full too. Past both, the receiver lags — and **a lagged connection
/// ends**, because no client can repair a hole in the event stream and every
/// client can repair a closed socket. The `stalled_client` integration tests
/// drive it.
///
/// Reading is a task of its own because polling the socket is what answers a
/// ping. A client ends a connection whose pong is late, so one read only between
/// requests ended under any verb slower than the client's heartbeat deadline,
/// while the verb went on to finish: `new_session` left a session its client
/// was never told of.
///
/// Requests take effect **in the order received**, and each is answered when it
/// finishes. A prompt or a config set waits only on the requests before it on its
/// own session; every other request waits on all before it, and all after it wait
/// on it ([`uniji_server::effect_order`]). A client that sends `prompt` then
/// `cancel` still has them applied in that order.
///
/// # Errors
///
/// When reading from the peer fails, or a notification owed after a reply cannot be
/// encoded.
#[tracing::instrument(
    skip_all,
    fields(peer = NEXT_PEER.fetch_add(1, Ordering::Relaxed))
)]
pub async fn serve_connection<R, W>(lines: R, write_half: W, state: Arc<SharedState>) -> Result<()>
where
    R: LineStream + 'static,
    // `'static`: the sink moves into a task of its own (see `crate::transport`).
    W: LineSink + 'static,
{
    serve_connection_until(lines, write_half, state, None, None, std::future::pending()).await
}

/// Cuts like `ended` does, so a peer that stopped reading cannot hold the writer open.
async fn ended_or_uninitialized(
    ended: impl Future<Output = ()>,
    within: Option<std::time::Duration>,
    promoted: tokio::sync::watch::Receiver<bool>,
) {
    let missed = async {
        let Some(within) = within else {
            return std::future::pending().await;
        };
        tokio::time::sleep(within).await;
        if *promoted.borrow() {
            std::future::pending::<()>().await;
        }
        tracing::debug!("no initialize within {within:?}; closing");
    };
    tokio::select! {
        () = ended => {}
        () = missed => {}
    }
}

async fn ended_or_left(ended: impl Future<Output = ()>, state: Arc<SharedState>) {
    tokio::select! {
        () = ended => {}
        () = state.shutdown.wait_past(LEAVE_WITHIN) => {}
    }
}

/// Aborts `stops` once `ended` resolves, and reads `true` from then on.
fn cut_once(
    ended: impl Future<Output = ()> + Send + 'static,
    stops: [tokio::task::AbortHandle; 3],
) -> (
    tokio::task::JoinHandle<()>,
    tokio::sync::watch::Receiver<bool>,
) {
    let (cut_tx, cut) = tokio::sync::watch::channel(false);
    let cutting = tokio::spawn(async move {
        ended.await;
        for stop in stops {
            stop.abort();
        }
        let _ = cut_tx.send(true);
    });
    (cutting, cut)
}

/// A stopping daemon drops what it has not written by [`LEAVE_WITHIN`], so triggering while
/// the reply is still queued could lose the answer to the request that asked for the shutdown.
async fn flush_then_shut_down(outbound_tx: &mpsc::Sender<Outbound>, state: &SharedState) {
    let (ack, answered) = tokio::sync::oneshot::channel();
    if outbound_tx.send(Outbound::Flush(ack)).await.is_ok() {
        let _ = answered.await;
    }
    state.shutdown.trigger();
}

/// [`serve_connection`], cut off once `ended` resolves: nothing more is
/// delivered, a request still being answered goes unanswered, and requests
/// already queued are dropped. A connection that has not been promoted by
/// `initialize` within `initialize_within` is ended the same way.
///
/// # Errors
///
/// What [`serve_connection`] fails with.
pub(crate) async fn serve_connection_until<R, W>(
    lines: R,
    write_half: W,
    state: Arc<SharedState>,
    device: Option<uniji_server::devices::DeviceId>,
    initialize_within: Option<std::time::Duration>,
    ended: impl Future<Output = ()> + Send + 'static,
) -> Result<()>
where
    R: LineStream + 'static,
    W: LineSink + 'static,
{
    let (outbound_tx, outbound_rx) = mpsc::channel::<Outbound>(OUTBOUND_DEPTH);
    // Seeded un-promoted, which `Delivering::wants` reads as "nothing": an
    // un-handshaken connection must receive nothing at all.
    let (delivering_tx, delivering_rx) = tokio::sync::watch::channel(Delivering::default());

    let writer = tokio::spawn(write_loop(write_half, state.clone(), outbound_rx));

    let (received_tx, mut received) = mpsc::channel(INBOUND_DEPTH);
    let reader = tokio::spawn(read_loop(lines, received_tx));

    let (connection, asked) = Connection::opened(&state, device);
    let mut pushes = tokio::spawn(push_loop(
        state.clone(),
        delivering_rx,
        asked,
        outbound_tx.clone(),
    ));

    let (promoted_tx, promoted_rx) = tokio::sync::watch::channel(false);
    let ended = ended_or_uninitialized(ended, initialize_within, promoted_rx);
    let stops = [
        writer.abort_handle(),
        pushes.abort_handle(),
        reader.abort_handle(),
    ];
    let (cutting, mut cut) = cut_once(ended_or_left(ended, Arc::clone(&state)), stops);

    let mut promoted: Option<Promoted> = None;
    let mut held_answers = tokio::task::JoinSet::new();

    // The request half. Ending it drops the senders, which is what stops the other two tasks.
    let outcome: Result<()> = async {
        let stopping = state.shutdown.wait();
        tokio::pin!(stopping);
        let mut in_lanes = Lanes::new(&state, &outbound_tx);
        loop {
            let next = tokio::select! {
                biased;
                _ = cut.wait_for(|cut| *cut) => break,
                () = &mut stopping => break,
                answered = in_lanes.next() => Err(answered),
                line = received.recv() => Ok(line.transpose()?),
                // The push task returns only once this connection can no longer be delivered to,
                // and such a connection must not stay open reading as live.
                _ = &mut pushes => break,
            };
            let line = match next {
                Ok(line) => line,
                Err(answered) => {
                    let bounded = is_trusted(promoted.as_ref());
                    if !queue_lane_answer(answered, bounded, &outbound_tx, &mut held_answers).await
                    {
                        break;
                    }
                    continue;
                }
            };
            let Some(line) = line else { break };
            let line = match line_text(line) {
                Ok(Some(line)) => line,
                Ok(None) => continue,
                Err(refused) => {
                    let envelope = Envelope::error_without_id(refused);
                    if !queue_one(envelope, is_trusted(promoted.as_ref()), &outbound_tx).await {
                        break;
                    }
                    continue;
                }
            };

            let Some(line) = in_lanes.admit(line, promoted.as_mut(), &connection, &state) else {
                continue;
            };

            let alone = Alone {
                connection: &connection,
                state: &state,
                delivering_tx: &delivering_tx,
                promoted_tx: &promoted_tx,
                outbound_tx: &outbound_tx,
            };
            let answering = (&mut promoted, &mut held_answers, &mut in_lanes);
            if !alone.answer(&line, answering).await? {
                break;
            }
        }
        in_lanes.finish(promoted.as_ref(), &mut held_answers).await;
        Ok(())
    }
    .await;

    let leaving = state.shutdown.is_triggered();
    if leaving {
        finish_held(&mut held_answers, &state).await;
    } else {
        cutting.abort();
    }
    // Each held answer owns an outbound sender, which would keep the writer open.
    held_answers.shutdown().await;
    end(pushes).await;
    if leaving
        && promoted
            .as_ref()
            .is_some_and(|promoted| promoted.delivery.wants(None, None))
    {
        say_stopping(&outbound_tx, is_trusted(promoted.as_ref()), &mut cut).await;
    }
    drop((outbound_tx, connection));
    reader.abort();
    // The writer owns the sink, so the close it owes the peer is its to make.
    let _ = writer.await;
    cutting.abort();
    outcome
}

/// Hands each line on as it arrives; the channel closing is the end of the stream.
async fn read_loop<R: LineStream>(mut lines: R, received: mpsc::Sender<Result<Vec<u8>>>) {
    loop {
        let line = match lines.next_line().await {
            Ok(Some(line)) => Ok(line),
            Ok(None) => return,
            Err(error) => Err(error),
        };
        let failed = line.is_err();
        if received.send(line).await.is_err() || failed {
            return;
        }
    }
}

/// `bounded` is the connection's policy when the prompt was accepted.
async fn write_held_answer(
    id: RequestId,
    held: HeldAnswer,
    outbound: mpsc::Sender<Outbound>,
    bounded: bool,
) {
    let envelope = resolve(id, held).await;
    let _ = outbound
        .send(Outbound::Peer {
            envelopes: vec![envelope],
            bounded,
        })
        .await;
}

async fn resolve(id: RequestId, held: HeldAnswer) -> Envelope {
    match held.await {
        Ok(result) => Envelope::result(id, result),
        Err(error) => Envelope::error(id, error),
    }
}

/// `None` for a blank line.
fn line_text(line: Vec<u8>) -> Result<Option<String>, RpcError> {
    let line = String::from_utf8(line)
        .map_err(|_| RpcError::parse_error("the line is not valid UTF-8"))?;
    Ok((!line.trim().is_empty()).then_some(line))
}

/// The reply and whatever must immediately follow it reach the socket with
/// nothing interleaved between them. `false` once the writer is gone.
async fn queue_answered(
    answered: Answered,
    bounded: bool,
    outbound_tx: &mpsc::Sender<Outbound>,
    held_answers: &mut tokio::task::JoinSet<()>,
) -> bool {
    if let Some((id, answer)) = answered.held {
        held_answers.spawn(write_held_answer(id, answer, outbound_tx.clone(), bounded));
    }
    let envelopes: Vec<Envelope> = answered
        .response
        .into_iter()
        .chain(answered.follow_ups)
        .collect();
    envelopes.is_empty()
        || outbound_tx
            .send(Outbound::Peer { envelopes, bounded })
            .await
            .is_ok()
}

struct Answered {
    response: Option<Envelope>,
    held: Option<(RequestId, HeldAnswer)>,
    follow_ups: Vec<Envelope>,
    flush_for_shutdown: bool,
    newly_promoted: bool,
}

async fn answer_line(
    line: &str,
    promoted: &mut Option<Promoted>,
    connection: &Connection,
    state: &Arc<SharedState>,
    delivering_tx: &tokio::sync::watch::Sender<Delivering>,
) -> Result<Answered> {
    let was_promoted = promoted.is_some();
    let set_up = promoted.as_mut().and_then(|promoted| {
        let verb = set_up_verb(line)?;
        promoted.delivery.setting_up(&verb);
        Some(verb)
    });
    if set_up.is_some() {
        let _ = delivering_tx.send(Delivering::of(promoted.as_ref()));
    }
    let handled = handle_line(line, promoted, connection, state).await;
    if let (Some(verb), Some(promoted)) = (&set_up, promoted.as_mut()) {
        let result = answered_result(&handled);
        promoted.delivery.answered(verb, result);
        if let Some(session_id) = result.and_then(|result| Delivery::set_up_session(verb, result))
            && let Some(through) = state.take_answered_config(&session_id)
        {
            promoted.delivery.settle_config(&session_id, through);
        }
    }
    let newly_promoted = promoted.is_some() && !was_promoted;

    // Republished before the reply, so an accepted subscription cannot miss an event in the gap.
    // A promotion waits instead: nothing may precede the `initialize` result.
    if !newly_promoted && handled.response.is_some() {
        let _ = delivering_tx.send(Delivering::of(promoted.as_ref()));
    }

    let flush_for_shutdown = matches!(handled.after_reply, AfterReply::Shutdown);
    Ok(Answered {
        response: handled.response,
        held: handled.deferred,
        follow_ups: follow_ups(handled.after_reply),
        flush_for_shutdown,
        newly_promoted,
    })
}

/// What answering a line outside any session's lane needs of its connection.
struct Alone<'a> {
    connection: &'a Connection,
    state: &'a Arc<SharedState>,
    delivering_tx: &'a tokio::sync::watch::Sender<Delivering>,
    promoted_tx: &'a tokio::sync::watch::Sender<bool>,
    outbound_tx: &'a mpsc::Sender<Outbound>,
}

impl Alone<'_> {
    /// Answers `line` once every lane request before it is answered, and queues its reply.
    /// `false` once the connection should end.
    async fn answer(
        &self,
        line: &str,
        (promoted, held_answers, in_lanes): (
            &mut Option<Promoted>,
            &mut tokio::task::JoinSet<()>,
            &mut Lanes<'_>,
        ),
    ) -> Result<bool> {
        let Self {
            connection,
            state,
            delivering_tx,
            promoted_tx,
            outbound_tx,
        } = *self;
        let bounded = is_trusted(promoted.as_ref());
        let drained = tokio::select! {
            biased;
            drained = in_lanes.drain(bounded, outbound_tx, held_answers) => drained,
            () = state.shutdown.wait_past(ANSWER_WITHIN) => false,
        };
        if !drained {
            return Ok(false);
        }
        // Held to the end of the call, past the reply's queueing.
        let _paused = pause_if_changing_topics(line, connection, promoted.as_ref()).await;
        let ordered = connection.reply_order.behind(question_answered(line));
        let answering = async {
            let answered = answer_line(line, promoted, connection, state, delivering_tx).await?;
            ordered.caught_up().await;
            Ok::<_, anyhow::Error>(answered)
        };
        let answered = tokio::select! {
            biased;
            answered = answering => answered?,
            () = state.shutdown.wait_past(ANSWER_WITHIN) => return Ok(false),
        };
        let (flush_for_shutdown, newly_promoted) =
            (answered.flush_for_shutdown, answered.newly_promoted);

        let bounded = is_trusted(promoted.as_ref());
        if !queue_lane_answer(answered, bounded, outbound_tx, held_answers).await {
            return Ok(false);
        }
        publish_activity(connection, promoted.as_ref());
        connection.snapshot_hold.release();
        drop(ordered);
        if newly_promoted {
            let _ = delivering_tx.send(Delivering::of(promoted.as_ref()));
            let _ = promoted_tx.send(true);
        }

        if flush_for_shutdown {
            flush_then_shut_down(outbound_tx, state).await;
        }
        Ok(true)
    }
}

/// Hands the push task the sessions it asks the questions of, once a reply is queued: a
/// connection that cannot answer a question is asked none.
fn publish_activity(connection: &Connection, promoted: Option<&Promoted>) {
    let may = |method| promoted.is_some_and(|peer| wire::granted(peer.profile, method));
    let mut asked = lock_asked(&connection.asked);
    asked.shows_forms(
        promoted.is_some_and(|peer| peer.shows_forms) && may(method::ELICITATION_RESPOND),
    );
    asked.withhold_permissions(!may(method::PERMISSION_RESPOND));
    drop(asked);
    let active = promoted
        .map(|peer| peer.delivery.active().clone())
        .unwrap_or_default();
    connection.activity_tx.send_if_modified(|asked_of| {
        let changed = *asked_of != active;
        *asked_of = active;
        changed
    });
}

/// A connection's requests in a session's lane, answered while the requests after them are
/// read: [`uniji_server::effect_order`].
struct Lanes<'a> {
    order: EffectOrder,
    answering: FuturesUnordered<BoxFuture<'a, Answered>>,
    state: &'a SharedState,
    outbound_tx: &'a mpsc::Sender<Outbound>,
}

impl<'a> Lanes<'a> {
    fn new(state: &'a SharedState, outbound_tx: &'a mpsc::Sender<Outbound>) -> Self {
        Self {
            order: EffectOrder::default(),
            answering: FuturesUnordered::new(),
            state,
            outbound_tx,
        }
    }

    /// Takes `line` into its session's lane, or hands it back when it runs alone. A request
    /// answers as the connection stood when it was read, which a lane request does not change.
    fn admit(
        &mut self,
        line: String,
        mut promoted: Option<&mut Promoted>,
        connection: &'a Connection,
        state: &'a Arc<SharedState>,
    ) -> Option<String> {
        let runs_in = match promoted {
            Some(_) if self.answering.len() < INBOUND_DEPTH => lane_of(&line),
            _ => Lane::Exclusive,
        };
        let (admitted, Some(effected)) = self.order.admit(&runs_in) else {
            return Some(line);
        };
        if let Some(promoted) = promoted.as_deref_mut() {
            promoted.repeatable = false;
        }
        let mut answering_as = promoted.map(|promoted| promoted.clone());
        self.answering.push(Box::pin(async move {
            admitted.await;
            let handled = handle_line(&line, &mut answering_as, connection, state).await;
            drop(effected);
            answered_in_lane(handled)
        }));
        None
    }

    /// The next lane request answered; never resolves while none is in flight.
    async fn next(&mut self) -> Answered {
        match self.answering.next().await {
            Some(answered) => answered,
            None => std::future::pending().await,
        }
    }

    /// A stopping daemon gives the lane requests still running the window it gives an answer.
    async fn finish(
        &mut self,
        promoted: Option<&Promoted>,
        held_answers: &mut tokio::task::JoinSet<()>,
    ) {
        let (state, outbound_tx) = (self.state, self.outbound_tx);
        if !state.shutdown.is_triggered() {
            return;
        }
        let bounded = is_trusted(promoted);
        tokio::select! {
            _ = self.drain(bounded, outbound_tx, held_answers) => {}
            () = state.shutdown.wait_past(ANSWER_WITHIN) => {}
        }
    }

    /// Queues every lane request's answer as it lands. `false` once the writer is gone.
    async fn drain(
        &mut self,
        bounded: bool,
        outbound_tx: &mpsc::Sender<Outbound>,
        held_answers: &mut tokio::task::JoinSet<()>,
    ) -> bool {
        while let Some(answered) = self.answering.next().await {
            if !queue_lane_answer(answered, bounded, outbound_tx, held_answers).await {
                return false;
            }
        }
        true
    }
}

async fn queue_lane_answer(
    answered: Answered,
    bounded: bool,
    outbound_tx: &mpsc::Sender<Outbound>,
    held_answers: &mut tokio::task::JoinSet<()>,
) -> bool {
    while held_answers.try_join_next().is_some() {}
    queue_answered(answered, bounded, outbound_tx, held_answers).await
}

/// The lane `line` runs in, when it is a request.
fn lane_of(line: &str) -> Lane {
    // A slash-free probe, as in `changes_topics`.
    if !["prompt", "set_config_option"]
        .iter()
        .any(|verb| line.contains(verb))
    {
        return Lane::Exclusive;
    }
    match serde_json::from_str(line) {
        Ok(Envelope::Request { method, params, .. }) => {
            Lane::of(&method, &Envelope::params_or_null(params.as_ref()))
        }
        _ => Lane::Exclusive,
    }
}

/// A lane request changes nothing of the connection's own, so it neither promotes nor shuts down.
fn answered_in_lane(handled: Handled) -> Answered {
    Answered {
        response: handled.response,
        held: handled.deferred,
        follow_ups: follow_ups(handled.after_reply),
        flush_for_shutdown: false,
        newly_promoted: false,
    }
}

fn follow_ups(after_reply: AfterReply) -> Vec<Envelope> {
    let mut envelopes = Vec::new();
    match after_reply {
        AfterReply::Nothing | AfterReply::Shutdown => {}
        AfterReply::Notify(notifications) => envelopes.extend(notifications),
    }
    envelopes
}

/// Drains this connection's queue onto the socket, and owns the sink for as
/// long as the connection lives.
///
/// Its own task so that a peer which has stopped reading parks *this* and
/// nothing else. The loop that feeds it keeps draining the broadcast channel
/// meanwhile, which is what turns an unbounded silent loss into a bounded
/// backlog — and, past the channel's depth, into a closed connection.
async fn write_loop<W>(
    mut write_half: W,
    state: Arc<SharedState>,
    mut outbound: mpsc::Receiver<Outbound>,
) -> Result<()>
where
    W: LineSink + 'static,
{
    while let Some(item) = outbound.recv().await {
        match item {
            Outbound::Peer { envelopes, bounded } => {
                for envelope in &envelopes {
                    write_to_peer(&mut write_half, &state, bounded, envelope).await?;
                }
            }
            Outbound::Flush(ack) => {
                let _ = ack.send(());
            }
        }
    }

    // On WebSocket a client's `Close` only queues the closing reply, so dropping the sink here
    // would turn a clean goodbye into an abnormal disconnect. A failure means the peer is gone.
    if let Err(err) = write_half.close().await {
        tracing::debug!(?err, "closing a connection that was already gone");
    }
    Ok(())
}

/// Forwards everything this connection is owed that it did not ask for:
/// events, and what an extension notifies it of.
///
/// Subscribes to no broadcast until the handshake lands. A receiver held
/// open before then buffers for a connection that must receive nothing at
/// all — see [`Promoted::delivery`].
async fn push_loop(
    state: Arc<SharedState>,
    mut delivering: tokio::sync::watch::Receiver<Delivering>,
    (mut notices, mut replays, mut pauses, mut holds, mut pace, (mut activity, asked)): AskedOfPushes,
    outbound: mpsc::Sender<Outbound>,
) {
    let mut replayed_through: HashMap<SessionId, ReplayCoverage> = HashMap::new();
    let mut known_active = ActiveSessions::default();
    let mut following_activity = true;
    let mut behind = questions::Behind::default();
    let mut events_rx: Option<broadcast::Receiver<NumberedEvent>> = None;
    let mut held: Held<NumberedEvent> = Held::default();

    loop {
        {
            let snapshot = delivering.borrow_and_update();
            if snapshot.profile.is_some() && events_rx.is_none() {
                events_rx = Some(state.numbered.tx.subscribe());
            }
        }
        let snapshot = delivering.borrow().clone();
        if !release_held(
            (&mut held, &mut behind),
            &snapshot,
            &replayed_through,
            &outbound,
        )
        .await
        {
            break;
        }

        tokio::select! {
            changed = delivering.changed() => {
                if changed.is_err() { break }
            }
            pause = pauses.recv() => {
                let Some(Pause { held, resume }) = pause else { break };
                let _ = held.send(());
                let _ = resume.await;
            }
            request = replays.recv() => {
                let Some(request) = request else { break };
                let bounded = delivering.borrow().profile == Some(Profile::Trusted);
                if !serve_replay(request, &state, bounded, &outbound, &mut replayed_through).await {
                    break;
                }
            }
            changed = activity.changed(), if following_activity => {
                following_activity = changed.is_ok();
                let now = activity.borrow_and_update().clone();
                let bounded = delivering.borrow().profile == Some(Profile::Trusted);
                let asking = asked_on_activity(&state, &asked, &mut known_active, now);
                let asking = behind.after(asking, !held.is_empty());
                if !ask(&outbound, asking, bounded).await {
                    break;
                }
            }
            step = pace.next() => {
                pace.take(step, events_rx.as_ref().map_or(0, broadcast::Receiver::len));
            }
            event = next_event(events_rx.as_mut()), if !pace.is_paused() => {
                match event {
                    Ok(NumberedEvent { source, number }) => {
                        pace.take_asked(events_rx.as_ref().map_or(0, broadcast::Receiver::len));
                        holds.wait_out().await;
                        #[cfg(test)]
                        state.stalls.forward.wait().await;
                        let snapshot = delivering.borrow().clone();
                        if !release_held((&mut held, &mut behind), &snapshot, &replayed_through, &outbound).await {
                            break;
                        }
                        let resolved = Question::resolved_by(&source.event);
                        let bounded = snapshot.profile == Some(Profile::Trusted);
                        let asking = lock_asked(&asked).follow(&source.event, &activity.borrow());
                        let event = NumberedEvent { source, number };
                        let Some(mut envelopes) = sent_now(event, &snapshot, &replayed_through, &mut held) else {
                            break;
                        };
                        let holding = !held.is_empty();
                        envelopes.extend(behind.released(holding));
                        envelopes.extend(behind.after(asking, holding));
                        if !ask(&outbound, envelopes, bounded).await {
                            break;
                        }
                        pace.forwarded(resolved.as_ref());
                    }
                    // Ended, not continued: `Lagged` names a count, not which topics lost what,
                    // so every client resyncs from a snapshot on reconnect.
                    Err(broadcast::error::RecvError::Lagged(missed)) => {
                        tracing::warn!(missed, "a client lagged; closing its connection so it resyncs");
                        break;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            notice = notices.recv() => {
                let Some(Notice { envelope, taken }) = notice else { break };
                let bounded = delivering.borrow().profile == Some(Profile::Trusted);
                if outbound.send(Outbound::Peer { envelopes: vec![envelope], bounded }).await.is_err() {
                    break;
                }
                if let Some(taken) = taken {
                    let _ = taken.send(());
                }
            }
        }
    }
}

/// What of `event` the push task sends now: nothing for one it drops or holds, and `None` once
/// holding it overflows what a connection may fall behind by.
fn sent_now(
    event: NumberedEvent,
    snapshot: &Delivering,
    replayed_through: &HashMap<SessionId, ReplayCoverage>,
    held: &mut Held<NumberedEvent>,
) -> Option<Vec<Envelope>> {
    match judged(snapshot, replayed_through, &event) {
        Verdict::Deliver => match event.source.event.into_sequenced_envelope(event.source.seq) {
            Ok(envelope) => Some(vec![envelope]),
            Err(err) => {
                tracing::warn!(?err, "dropping an unserializable event");
                Some(Vec::new())
            }
        },
        Verdict::Hold => {
            if held.hold(event).is_err() {
                tracing::warn!(
                    "a set-up held more than a connection may fall behind by; closing it"
                );
                return None;
            }
            Some(Vec::new())
        }
        _ => Some(Vec::new()),
    }
}

fn lock_asked(asked: &AskedQuestions) -> std::sync::MutexGuard<'_, questions::Asked> {
    asked
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The requests and withdrawals the sessions active on the connection moving to `now` owe it.
fn asked_on_activity(
    state: &SharedState,
    asked: &AskedQuestions,
    known: &mut ActiveSessions,
    now: ActiveSessions,
) -> Vec<Envelope> {
    let (gained, lost) = questions::Asked::changes(known, &now);
    *known = now;
    let mut asked = lock_asked(asked);
    let mut asking = Vec::new();
    for session_id in lost {
        asking.extend(asked.deactivated(&session_id));
    }
    for session_id in gained {
        let pending = questions::Pending {
            permissions: state.permissions.pending_for(&session_id),
            elicitations: state.elicitations.pending_for(&session_id),
        };
        asking.extend(asked.activated(&pending));
    }
    asking
}

/// Queues the questions and withdrawals the push task owes the peer. `false` once the outbound
/// queue has closed.
async fn ask(outbound: &mpsc::Sender<Outbound>, envelopes: Vec<Envelope>, bounded: bool) -> bool {
    envelopes.is_empty()
        || outbound
            .send(Outbound::Peer { envelopes, bounded })
            .await
            .is_ok()
}

/// Holds the push task until the resume says whether to replay, then writes what
/// the resume sends. `false` once the connection's outbound queue has closed.
async fn serve_replay(
    ReplayRequest {
        session_id,
        replaying,
        held,
        go,
        done,
    }: ReplayRequest,
    state: &Arc<SharedState>,
    bounded: bool,
    outbound: &mpsc::Sender<Outbound>,
    replayed_through: &mut HashMap<SessionId, ReplayCoverage>,
) -> bool {
    let _ = held.send(());
    if go.await != Ok(true) {
        return true;
    }
    let (envelopes, through) = match replay(&session_id, replaying, state).await {
        Ok(replayed) => replayed,
        Err(refused) => {
            let _ = done.send(Err(refused));
            return true;
        }
    };
    if outbound
        .send(Outbound::Peer { envelopes, bounded })
        .await
        .is_err()
    {
        return false;
    }
    let covered = replayed_through.entry(session_id).or_default();
    covered.state = covered.state.max(through.state);
    covered.transcript = covered.transcript.max(through.transcript);
    let _ = done.send(Ok(()));
    true
}

/// Writes one envelope to a connection, under that connection's policy.
///
/// A **trusted** connection is written to under a bound: one that has stopped
/// reading is not going to start, and the alternative is a task and a socket held
/// open for a process that is never coming back.
///
/// A **client** is written to without a bound, deliberately. Dropping a client
/// for reading slowly would be a new failure mode invented for a peer nobody
/// asked to police.
async fn write_to_peer(
    write_half: &mut impl LineSink,
    state: &Arc<SharedState>,
    bounded: bool,
    message: &Envelope,
) -> Result<()> {
    if bounded {
        return write_bounded(write_half, state.trusted_write_timeout, message).await;
    }

    let started = std::time::Instant::now();
    let write = write_line(write_half, message);
    tokio::pin!(write);
    // Warned on the threshold and on release, so a park is visible while it lasts; the wait
    // itself stays unbounded, since this reports the stall rather than policing the peer.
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

async fn write_bounded(
    write_half: &mut impl LineSink,
    bound: std::time::Duration,
    message: &Envelope,
) -> Result<()> {
    let Ok(written) = tokio::time::timeout(bound, write_line(write_half, message)).await else {
        tracing::warn!(
            "a trusted connection did not accept a write in time; dropping the connection"
        );
        return Err(anyhow::anyhow!("timed out writing to a trusted connection"));
    };
    written
}

/// Yields forever while the connection is un-promoted, so the `select!` arm
/// simply never fires until the handshake lands.
async fn next_event(
    events_rx: Option<&mut broadcast::Receiver<NumberedEvent>>,
) -> Result<NumberedEvent, broadcast::error::RecvError> {
    match events_rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

async fn write_line(write_half: &mut impl LineSink, message: &Envelope) -> Result<()> {
    write_half.write_line(encode_message(message)?).await
}

/// What the connection must do once the reply to a request has actually
/// reached the socket. Shutdown is the member the concept exists for: an action
/// whose effect — the process stopping — would destroy the reply if taken any
/// sooner. `Notify` joins it for the milder version of the same ordering
/// problem: what an extension sends on account of a request must not overtake
/// that request's reply.
#[derive(Debug, Clone, Default, PartialEq)]
enum AfterReply {
    #[default]
    Nothing,
    Shutdown,
    Notify(Vec<Envelope>),
}

/// One handled line: what to write back, and what to do once it is written.
struct Handled {
    response: Option<Envelope>,
    after_reply: AfterReply,
    /// An answer held until a later moment, written when it resolves.
    deferred: Option<(RequestId, HeldAnswer)>,
}

impl Handled {
    fn answered(response: Envelope) -> Self {
        Self {
            response: Some(response),
            after_reply: AfterReply::Nothing,
            deferred: None,
        }
    }

    fn ignored() -> Self {
        Self {
            response: None,
            after_reply: AfterReply::Nothing,
            deferred: None,
        }
    }

    /// The envelope this line is answered with, panicking with `message` if it
    /// was one of the shapes the daemon deliberately does not answer.
    #[cfg(test)]
    fn expect(self, message: &str) -> Envelope {
        self.response.expect(message)
    }
}

/// Handles one line, returning the envelope to write back (if any). A
/// malformed line is answered rather than dropped: a silent drop is how a
/// client ends up waiting forever on a reply that was never coming.
/// Only a person's client speaks for a person, so a trusted peer's presence is ignored.
fn receive_notification(
    method: &str,
    params: Option<&Value>,
    promoted: Option<&Promoted>,
    connection: &Connection,
    state: &Arc<SharedState>,
) {
    if method == notification::CANCEL {
        cancel_unanswered(params, promoted, state);
        return;
    }
    if method == uniji_server::serve::CANCEL_REQUEST {
        withdraw_queued(params, connection, state);
        return;
    }
    if method != notification::CLIENT_PRESENCE {
        tracing::debug!(%method, "ignoring a client notification");
        return;
    }
    if !promoted.is_some_and(|peer| peer.profile == Profile::Client) {
        return;
    }
    match serde_json::from_value(Envelope::params_or_null(params)) {
        Ok(presence) => connection.presence.report(presence),
        Err(err) => tracing::debug!(%err, "ignoring an undecodable _sh.uniji/client/presence"),
    }
}

/// Serves a client's response to a question it was asked as the respond method it stands for.
/// The client is told nothing of the outcome: a response has no response.
fn answer_question(
    id: &RequestId,
    payload: uniji_protocol::ResponsePayload,
    promoted: Option<&Promoted>,
    connection: &Connection,
    state: &Arc<SharedState>,
) {
    let answer = connection
        .asked
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .answered(id, payload);
    let Some(answer) = answer else { return };
    let respond = match &answer {
        Ok(Answer::Elicitation(_)) => method::ELICITATION_RESPOND,
        _ => method::PERMISSION_RESPOND,
    };
    if !promoted.is_some_and(|peer| wire::granted(peer.profile, respond)) {
        return;
    }
    let state = Arc::clone(state);
    tokio::spawn(async move {
        let served = match answer {
            Ok(Answer::Permission(answer)) => respond_permission(answer, &state).await,
            Ok(Answer::Elicitation(answer)) => respond_elicitation(answer, &state).await,
            Ok(_) => return,
            Err(refused) => Err(refused),
        };
        if let Err(refused) = served {
            tracing::debug!(code = refused.code, "a question's answer was refused");
        }
    });
}

/// ACP's `$/cancel_request`, which withdraws a prompt still queued and ignores anything else.
fn withdraw_queued(params: Option<&Value>, connection: &Connection, state: &Arc<SharedState>) {
    let Some(withdrawal) = uniji_server::serve::cancel_request_id(params)
        .and_then(|request_id| connection.queued.take(&request_id))
    else {
        return;
    };
    if withdrawal.withdraw() {
        let state = Arc::clone(state);
        tokio::spawn(async move {
            publish_session_changed(&state, &withdrawal.session_id).await;
        });
    }
}

/// ACP's `session/cancel` notification: a request's checks and effect, with nothing answered.
fn cancel_unanswered(
    params: Option<&Value>,
    promoted: Option<&Promoted>,
    state: &Arc<SharedState>,
) {
    let Some(peer) = promoted.filter(|peer| wire::granted(peer.profile, notification::CANCEL))
    else {
        return;
    };
    if peer
        .delivery
        .active()
        .ignores(notification::CANCEL, &Envelope::params_or_null(params))
    {
        return;
    }
    let params: CancelSessionNotification =
        match serde_json::from_value(Envelope::params_or_null(params)) {
            Ok(params) => params,
            Err(err) => {
                tracing::debug!(%err, "ignoring an undecodable session/cancel notification");
                return;
            }
        };
    let state = Arc::clone(state);
    tokio::spawn(async move {
        if let Err(refused) = cancel_session(params, &state).await {
            tracing::debug!(%refused, "a session/cancel notification changed nothing");
        }
    });
}

async fn handle_line(
    line: &str,
    promoted: &mut Option<Promoted>,
    connection: &Connection,
    state: &Arc<SharedState>,
) -> Handled {
    // Not JSON is `-32700`, JSON that is not a valid envelope is `-32600`: decoding straight
    // to `Envelope` would collapse both into a parse error.
    let envelope = match serde_json::from_str::<Value>(line) {
        Err(err) => {
            tracing::warn!(%line, %err, "answering a malformed line with a parse error");
            return Handled::answered(Envelope::error_without_id(RpcError::parse_error(
                err.to_string(),
            )));
        }
        Ok(Value::Array(_)) => {
            return Handled::answered(Envelope::error_without_id(RpcError::invalid_request(
                BATCH_REFUSED,
            )));
        }
        Ok(value) => match serde_json::from_value::<Envelope>(value) {
            Ok(envelope) => envelope,
            Err(err) => {
                tracing::warn!(%line, %err, "answering json that is not a valid envelope");
                return Handled::answered(Envelope::error_without_id(RpcError::invalid_request(
                    err.to_string(),
                )));
            }
        },
    };

    let (id, method_name, params) = match envelope {
        Envelope::Request { id, method, params } => (id, method, params),
        Envelope::Notification { method, params } => {
            receive_notification(
                &method,
                params.as_ref(),
                promoted.as_ref(),
                connection,
                state,
            );
            return Handled::ignored();
        }
        Envelope::Response {
            id: Some(id),
            payload,
        } => {
            answer_question(&id, payload, promoted.as_ref(), connection, state);
            return Handled::ignored();
        }
        _ => {
            tracing::debug!("ignoring a response from a client");
            return Handled::ignored();
        }
    };

    if method_name != method::INITIALIZE
        && let Some(promoted) = promoted.as_mut()
    {
        promoted.repeatable = false;
    }

    let params = Envelope::params_or_null(params.as_ref());
    let replaying = match replaying_from(promoted.as_ref(), &method_name, &params) {
        Ok(replaying) => replaying,
        Err(refused) => return Handled::answered(Envelope::error(id, refused)),
    };
    let held_replay = match replaying {
        Some((session_id, replaying)) => hold_for_replay(connection, session_id, replaying).await,
        None => None,
    };
    let result = match dispatch(&method_name, params, promoted, connection, state).await {
        Ok(Dispatched::Deferred { held, withdrawal }) => {
            let held = match withdrawal {
                Some(withdrawal) => connection.queued.track(id.clone(), withdrawal, held),
                None => held,
            };
            return Handled {
                deferred: Some((id, held)),
                ..Handled::ignored()
            };
        }
        Ok(Dispatched::Answered(result)) => Ok((result, Vec::new())),
        Ok(Dispatched::Followed(reply)) => Ok((reply.result, reply.follow_ups)),
        Err(refused) => Err(refused),
    };
    let (result, notifications) = match result {
        Ok((result, notifications)) => (Ok(result), notifications),
        Err(refused) => (Err(refused), Vec::new()),
    };
    // Stopping the daemon is the connection loop's, once it has written the answer;
    // a refused `shutdown` stops nothing.
    let after_reply = match method_name.as_str() {
        wire::method::SHUTDOWN if result.is_ok() => AfterReply::Shutdown,
        _ if !notifications.is_empty() => AfterReply::Notify(notifications),
        _ => AfterReply::Nothing,
    };
    let result = match (held_replay, result) {
        (Some(held), Ok(answer)) => held.write().await.map(|()| answer),
        (_, result) => result,
    };
    Handled {
        response: Some(match result {
            Ok(result) => Envelope::result(id, result),
            Err(error) => Envelope::error(id, error),
        }),
        after_reply,
        deferred: None,
    }
}

/// A replay the push task holds for, from before the resume is dispatched.
struct HeldReplay {
    go: tokio::sync::oneshot::Sender<bool>,
    written: tokio::sync::oneshot::Receiver<Result<(), RpcError>>,
}

impl HeldReplay {
    /// Has the push task replay, once the resume succeeded. Dropping it instead
    /// releases the push task with nothing replayed.
    async fn write(self) -> Result<(), RpcError> {
        let _ = self.go.send(true);
        self.written.await.unwrap_or(Ok(()))
    }
}

/// `None` once the push task has ended, when the connection is closing anyway.
async fn hold_for_replay(
    connection: &Connection,
    session_id: SessionId,
    replaying: Replaying,
) -> Option<HeldReplay> {
    let (held, holding) = tokio::sync::oneshot::channel();
    let (go, going) = tokio::sync::oneshot::channel();
    let (done, written) = tokio::sync::oneshot::channel();
    connection
        .replays_tx
        .send(ReplayRequest {
            session_id: session_id.clone(),
            replaying,
            held,
            go: going,
            done,
        })
        .ok()?;
    holding.await.ok()?;
    Some(HeldReplay { go, written })
}

/// The session a `session/resume` replays, and what of it.
fn replaying_from(
    promoted: Option<&Promoted>,
    method_name: &str,
    params: &Value,
) -> Result<Option<(SessionId, Replaying)>, RpcError> {
    if method_name != method::RESUME || promoted.is_none() {
        return Ok(None);
    }
    let Ok(resume) = serde_json::from_value::<ResumeSessionRequest>(params.clone()) else {
        return Ok(None);
    };
    let replaying = Replaying::of(&resume)?;
    Ok(Some((resume.session_id, replaying)))
}

/// The last [`NumberedEvent`]s a replay reflects: its state and usage, read
/// before the summary they come from, and its transcript, read under the lock every
/// transcript publish holds.
#[derive(Debug, Clone, Copy, Default)]
struct ReplayCoverage {
    state: u64,
    transcript: u64,
}

/// What the resume sends, and what of the live stream it reflects: a state-only
/// replay reflects no transcript. `RESOURCE_NOT_FOUND` for a session gone by the time it is read.
async fn replay(
    session_id: &SessionId,
    replaying: Replaying,
    state: &Arc<SharedState>,
) -> Result<(Vec<Envelope>, ReplayCoverage), RpcError> {
    let state_through = state.numbered.last();
    let (transcript, summary) = {
        let sessions = state.sessions.lock().await;
        let entry = sessions
            .get(session_id)
            .ok_or_else(|| RpcError::unknown_session(session_id))?;
        (
            Arc::clone(&entry.transcript),
            summary_of(state, session_id, entry).await,
        )
    };
    #[cfg(test)]
    state.stalls.replay.wait(session_id).await;
    let (events, through) = match replaying {
        Replaying::History => {
            let entries = transcript.lock().await;
            let through = ReplayCoverage {
                state: state_through,
                transcript: state.numbered.last(),
            };
            let events = uniji_server::replay::history(session_id, &entries, Some(&summary));
            (events, through)
        }
        _ => (
            uniji_server::replay::current(session_id, &summary),
            ReplayCoverage {
                state: state_through,
                transcript: 0,
            },
        ),
    };
    let envelopes = events
        .into_iter()
        .filter_map(|event| event.into_envelope().ok())
        .collect();
    Ok((envelopes, through))
}

fn already_replayed(
    replayed_through: &HashMap<SessionId, ReplayCoverage>,
    event: &Event,
    number: u64,
) -> bool {
    let Some(through) = uniji_server::replay::reflected(event)
        .and_then(|session_id| replayed_through.get(session_id))
    else {
        return false;
    };
    let reflected_through = if uniji_server::replay::is_reading(event) {
        through.state
    } else {
        through.transcript
    };
    number <= reflected_through
}

type HeldAnswer = BoxFuture<'static, Result<Value, RpcError>>;

/// A verb's answer, or — for a prompt queued behind a turn — the wait for it,
/// which the connection serves later requests alongside.
enum Dispatched {
    Answered(Value),
    /// An extension's answer, with what it owes the connection after it.
    Followed(crate::extension::Reply),
    Deferred {
        held: HeldAnswer,
        /// Set for a queued prompt, which `$/cancel_request` can withdraw.
        withdrawal: Option<Withdrawal>,
    },
}

async fn dispatch(
    method_name: &str,
    params: Value,
    promoted: &mut Option<Promoted>,
    connection: &Connection,
    state: &Arc<SharedState>,
) -> Result<Dispatched, RpcError> {
    if method_name == method::INITIALIZE {
        if promoted.as_ref().is_some_and(|peer| !peer.repeatable) {
            return Err(RpcError::already_initialized());
        }
        let (connection, result) = handle_initialize(params, state)?;
        *promoted = Some(connection);
        return Ok(Dispatched::Answered(result));
    }

    // Unknown methods are gated too, so an un-handshaken caller learns it skipped the
    // handshake rather than that it guessed a verb name wrong.
    let Some(promoted_connection) = promoted.as_mut() else {
        return Err(RpcError::initialize_required(method_name));
    };

    if state.extensions.owner(method_name).is_some() {
        let peer = Peer {
            id: connection.lease.id(),
            profile: promoted_connection.profile,
            protocol_version: promoted_connection.protocol_version,
            notices: connection.notices_tx.clone(),
        };
        return crate::extension::route(state, method_name, params, Some(peer))
            .await
            .map(Dispatched::Followed);
    }
    if !wire::granted(promoted_connection.profile, method_name) {
        return Err(wire::withheld(method_name));
    }
    if let Some(refused) = promoted_connection
        .delivery
        .active()
        .refusal(method_name, &params)
    {
        return Err(refused);
    }
    if wire::owns(method_name) {
        return handle_daemon_request(DaemonRequest::decode(method_name, params)?, state)
            .await
            .map(Dispatched::Answered);
    }
    // Not through [`ClientRequest`]: like `initialize`, it acts on the
    // *connection* — a subscription belongs to one socket, not to the daemon.
    if method_name == method::SUBSCRIBE {
        return subscribe(params, promoted_connection, state).map(Dispatched::Answered);
    }
    match decode_request(method_name, params)? {
        ClientRequest::Prompt(params) => {
            let (held, withdrawal) = submit(params, state).await?;
            Ok(Dispatched::Deferred { held, withdrawal })
        }
        ClientRequest::PushRegister(params) => {
            let events = state
                .push
                .register(params, connection.device.clone())
                .await?;
            encode_result(&PushRegisterResponse { events }).map(Dispatched::Answered)
        }
        ClientRequest::OpenSession(params) => {
            open_session(params, state, &connection.snapshot_hold)
                .await
                .map(Dispatched::Answered)
        }
        ClientRequest::Page(params) => page_session(params, state, &connection.snapshot_hold)
            .await
            .map(Dispatched::Answered),
        ClientRequest::ListAccounts => {
            list_accounts(state, &connection.snapshot_hold).map(Dispatched::Answered)
        }
        request => handle_request(request, state)
            .await
            .map(Dispatched::Answered),
    }
}

/// Records a stream this connection wants, joining whatever it already named.
fn subscribe(
    params: Value,
    connection: &mut Promoted,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let params: SubscribeRequest = decode_params(params)?;

    if params.topic == Topic::Accounts {
        return subscribe_accounts(&params, connection, state);
    }

    if params.topic.session_id().is_some() {
        return Err(RpcError::invalid_params(format!(
            "`{}` is not a topic this server serves: a session's events follow its activity on the connection",
            params.topic
        )));
    }
    let current = state.session_list_seq();
    let result = SubscribeResponse {
        topic: params.topic.clone(),
        seq: current,
    };
    // An event at or below `current` is a snapshot's to carry, not the live
    // stream's: its queued broadcast is dropped.
    connection.delivery.subscribe(params.topic, current);
    encode_result(&result)
}

/// Names the one topic a connection hears nothing of until it does, and which narrows
/// none of the others. `docs/protocol/accounts.md` § The `accounts` topic
fn subscribe_accounts(
    params: &SubscribeRequest,
    connection: &mut Promoted,
    state: &SharedState,
) -> Result<Value, RpcError> {
    if !state.usage.advertised() {
        return Err(RpcError::invalid_params(format!(
            "`{}` is not served: this daemon does not advertise `{}`",
            params.topic,
            key::ACCOUNTS
        )));
    }
    if connection.profile != Profile::Client {
        return Err(wire::refused_to(connection.profile, method::SUBSCRIBE));
    }
    let seq = state.usage.list(&SnapshotHold::none()).seq;
    connection.accounts = Some(seq);
    encode_result(&SubscribeResponse {
        topic: params.topic.clone(),
        seq,
    })
}

fn list_accounts(state: &SharedState, hold: &SnapshotHold) -> Result<Value, RpcError> {
    if !state.usage.advertised() {
        return Err(RpcError::method_not_found(method::LIST_ACCOUNTS));
    }
    encode_result(&state.usage.list(hold))
}

/// Turns a method name and its params into a typed verb. Splitting this from
/// [`handle_request`] is what lets the daemon's own tests drive verbs directly
/// without hand-rolling envelopes, while the socket still gets its
/// `-32601` / `-32602` distinction.
fn decode_request(method_name: &str, params: Value) -> Result<ClientRequest, RpcError> {
    Ok(match method_name {
        method::LIST_SESSIONS => ClientRequest::ListSessions(
            uniji_protocol::session::decode_list_sessions(params)
                .map_err(|err| RpcError::invalid_params(err.to_string()))?,
        ),
        // `params` may be absent: a bare `new_session` means the default adapter.
        method::NEW_SESSION => ClientRequest::NewSession(decode_optional_params(params)?),
        method::SESSION_OPTIONS => ClientRequest::SessionOptions(decode_optional_params(params)?),
        method::OPEN_SESSION => ClientRequest::OpenSession(decode_params(params)?),
        method::PAGE => ClientRequest::Page(decode_params(params)?),
        method::PROMPT => ClientRequest::Prompt(decode_params(params)?),
        method::TOOL_CALL_CANCEL => ClientRequest::CancelToolCall(decode_params(params)?),
        method::TERMINAL_CANCEL => ClientRequest::CancelTerminal(decode_params(params)?),
        method::REWIND => ClientRequest::Rewind(decode_params(params)?),
        method::FORK => ClientRequest::Fork(
            uniji_protocol::session::decode_fork_session(params)
                .map_err(|err| RpcError::invalid_params(err.to_string()))?,
        ),
        method::CLOSE => ClientRequest::Close(decode_params(params)?),
        method::RESUME => ClientRequest::Resume(decode_params(params)?),
        method::DELETE => ClientRequest::Delete(decode_params(params)?),
        method::ARCHIVE => ClientRequest::Archive(decode_params(params)?),
        method::UNARCHIVE => ClientRequest::Unarchive(decode_params(params)?),
        method::MARK_READ => ClientRequest::MarkRead(decode_params(params)?),
        method::SET_MARK => ClientRequest::SetMark(decode_params(params)?),
        method::PUSH_REGISTER => ClientRequest::PushRegister(decode_params(params)?),
        method::SET_TITLE => ClientRequest::SetTitle(decode_params(params)?),
        method::SET_CONFIG_OPTION => ClientRequest::SetConfigOption(decode_params(params)?),
        method::PERMISSION_RESPOND => ClientRequest::RespondPermission(decode_params(params)?),
        method::ELICITATION_RESPOND => ClientRequest::RespondElicitation(decode_params(params)?),
        // `params` may be absent: a bare `_sh.uniji/directory/list` answers with the browsable
        // roots, the only thing a client can ask for before it knows any path.
        method::LIST_DIRECTORY => ClientRequest::ListDirectory(decode_optional_params(params)?),
        method::LIST_AGENTS => ClientRequest::ListAgents,
        method::LIST_ACCOUNTS => ClientRequest::ListAccounts,
        method::FILE_UPLOAD => ClientRequest::UploadFile(decode_params(params)?),
        method::FILE_FETCH => ClientRequest::FetchFile(decode_params(params)?),
        unknown => return Err(RpcError::method_not_found(unknown)),
    })
}

/// Serves one verb. Public because the daemon's adapter tests drive the client
/// surface through it rather than through a socket — the routing, session and
/// session-list behaviour under test is the same either way.
///
/// # Errors
///
/// The verb's refusal, as the error the client is answered with.
pub async fn handle_request(
    request: ClientRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    match request {
        // Owned by the connection state machine, which holds the promotion
        // this function has no access to.
        ClientRequest::Initialize(_) => Err(RpcError::already_initialized()),
        // Owned by the connection too, which `dispatch` routes it to before decoding reaches here,
        // so this arm is unreachable in the served path.
        ClientRequest::Subscribe(_) => Err(RpcError::internal_error(
            "a topic is named by the connection, not the session list",
        )),
        ClientRequest::ListSessions(params) => list_sessions(params, state).await,
        ClientRequest::ListAccounts => list_accounts(state, &SnapshotHold::none()),
        ClientRequest::NewSession(params) => {
            uniji_server::starting_values::check(&params.config_options)?;
            new_session(params, state).await
        }
        ClientRequest::OpenSession(params) => {
            open_session(params, state, &SnapshotHold::none()).await
        }
        ClientRequest::Page(params) => page_session(params, state, &SnapshotHold::none()).await,
        ClientRequest::Prompt(params) => {
            let (held, _) = submit(params, state).await?;
            held.await
        }
        ClientRequest::SessionOptions(params) => session_options(params, state).await,
        ClientRequest::UploadFile(params) if serves_upload(state) => {
            crate::media::upload(params, state).await
        }
        ClientRequest::UploadFile(_) => Err(RpcError::method_not_found(method::FILE_UPLOAD)),
        ClientRequest::FetchFile(params) => crate::media::fetch(params, state).await,
        ClientRequest::CancelToolCall(params) => cancel_tool_call(params, state).await,
        ClientRequest::CancelTerminal(params) => cancel_terminal(params, state).await,
        ClientRequest::Rewind(params) => rewind(params, state).await,
        ClientRequest::Fork(params) => {
            uniji_server::starting_values::check(&params.config_options)?;
            fork(params, None, state).await
        }
        ClientRequest::Close(params) => close(params, state).await,
        ClientRequest::Resume(params) => {
            uniji_server::starting_values::check(&params.config_options)?;
            resume(params, state).await
        }
        ClientRequest::Delete(params) => delete(params, state).await,
        ClientRequest::Archive(params) => archive(params, state).await,
        ClientRequest::Unarchive(params) => unarchive(params, state).await,
        ClientRequest::MarkRead(params) => crate::unread::mark_read(params, state).await,
        ClientRequest::SetMark(params) => set_mark(params, state).await,
        ClientRequest::PushRegister(params) => {
            let events = state.push.register(params, None).await?;
            encode_result(&PushRegisterResponse { events })
        }
        ClientRequest::SetTitle(params) => rename(params, state).await,
        ClientRequest::SetConfigOption(params) => set_config_option(params, state).await,
        ClientRequest::ListDirectory(params) => list_directory(params, state).await,
        ClientRequest::ListAgents => encode_result(&uniji_protocol::session::AgentList {
            agents: state.adapter_specs.clone(),
        }),
        // The only way an answer reaches the wire: no branch of the daemon selects an option.
        ClientRequest::RespondPermission(params) => respond_permission(params, state).await,
        ClientRequest::RespondElicitation(params) => respond_elicitation(params, state).await,
    }
}

/// Serves one method only the daemon serves. Public for the same reason as
/// [`handle_request`].
///
/// # Errors
///
/// The method's refusal, as the error the caller is answered with.
pub async fn handle_daemon_request(
    request: DaemonRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    match request {
        DaemonRequest::ArchiveSelf(params) => crate::archive_tool::arm(params, state).await,
        DaemonRequest::NeedsUser(params) => crate::needs_user_tool::declare(params, state).await,
        DaemonRequest::SetSelfTitle(params) => set_self_title(params, state).await,
        DaemonRequest::ForkSelf(params) => fork_self(params, state).await,
        DaemonRequest::StartSelf(params) => start_self(params, state).await,
        DaemonRequest::ListSelf(params) => {
            let caller = token_session(state, &params.token)?;
            let request = if params.archived == Some(true) {
                ListSessionsRequest::default()
                    .archived(uniji_protocol::session::SessionArchiveFilter::Include)
            } else {
                ListSessionsRequest::default()
            };
            let mut listed = list_sessions(request, state).await?;
            if let Value::Object(members) = &mut listed {
                members.insert("caller".to_string(), Value::String(caller));
            }
            Ok(listed)
        }
        DaemonRequest::CloseSelf(params) => {
            token_session(state, &params.token)?;
            close(CloseSessionRequest::new(params.session_id), state).await
        }
        DaemonRequest::SendSelf(params) => send_self(params, state).await,
        // Answered here, but never *signalled* here: the connection loop stops the daemon once
        // this reply has reached the socket ([`AfterReply::Shutdown`]), so the answer is written.
        DaemonRequest::Shutdown => encode_result(&wire::ShutdownResponse {}),
    }
}

/// Resolves a pending elicitation with what a client answered, refusing —
/// never repairing — a response that does not fit the form.
async fn respond_elicitation(
    params: RespondElicitationRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let elicitation_id = params.elicitation_id;
    let session_id = state
        .elicitations
        .respond(&elicitation_id.0, params.response, |resolved| {
            state.publish(Event::ElicitationResolved(resolved));
        })
        .map_err(|err| err.into_rpc(&elicitation_id.0))?;
    crate::needs_user_tool::clear(state, &session_id).await;
    publish_session_changed(state, &session_id).await;
    encode_result(&RespondElicitationResponse {})
}

/// Resolves a pending permission with the option a client picked, or as
/// `cancelled` when the client dismissed it.
///
/// Refuses three things and translates none. An id that is not pending — never
/// raised, or already answered by whoever won the race — is one error code for
/// both, because a client cannot act differently on them: either way the
/// correct handling is to dismiss the prompt. An option the agent never offered
/// is `invalid_params`, never nudged onto something nearby, because picking a
/// neighbour would be the daemon choosing an answer. An outcome other than
/// `selected` or `cancelled` is `invalid_params`. An answer
/// the agent could not be handed leaves the request pending.
async fn respond_permission(
    params: RespondPermissionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let answer = params.answer()?;
    // Broadcast, not sent to the answerer: another client may have this request on screen,
    // and `allowed elsewhere` lets its prompt say what happened rather than vanish.
    let announce = |resolved| state.publish(Event::PermissionResolved(resolved));
    let resolved = match &answer {
        PermissionAnswer::Selected(option_id) => {
            state
                .permissions
                .answer(&params.permission_id, option_id, announce)
        }
        PermissionAnswer::Dismissed => state.permissions.dismiss(&params.permission_id, announce),
    };
    let session_id = resolved.map_err(|err| match err {
        AnswerError::NotPending(outcome) => {
            RpcError::unknown_permission(&params.permission_id, outcome.as_ref())
        }
        AnswerError::AgentGone => RpcError::unreachable(format!(
            "the agent that asked for permission {} is gone",
            params.permission_id
        )),
        AnswerError::UnknownOption { offered } => RpcError::invalid_params(format!(
            "option {:?} was not offered for permission {}; the agent offered {}",
            match &answer {
                PermissionAnswer::Selected(option_id) => option_id.as_str(),
                PermissionAnswer::Dismissed => "",
            },
            params.permission_id,
            offered.join(", "),
        )),
    })?;

    crate::needs_user_tool::clear(state, &session_id).await;
    // The row just moved off `Blocked` — back to `Working` if the agent kept
    // going, or `Idle` once the turn that asked has also ended.
    publish_session_changed(state, &session_id).await;
    encode_result(&RespondPermissionResponse {})
}

fn handle_initialize(
    params: Value,
    state: &Arc<SharedState>,
) -> Result<(Promoted, Value), RpcError> {
    let params = read_request(params)?;
    let info = uniji_protocol::initialize::Implementation::new(
        "uniji-daemon",
        state.product_version.to_string(),
    );
    let profile = Profile::declared(&params);
    state.extensions.admit(&params)?;
    let (mut connection, result) = promote(profile, params.version_or_ours(), info, state)?;
    connection.prompt_suggestions = params.capabilities.declares_prompt_suggestions();
    connection.shows_forms = params.capabilities.declares_forms();
    connection.delivery = Delivery::promoted(params.declares_uniji());
    Ok((connection, encode_result(&result)?))
}

#[cfg(any(test, feature = "testing"))]
fn serves_worktree(state: &SharedState) -> bool {
    !state.fixture_withheld.worktree()
}

#[cfg(not(any(test, feature = "testing")))]
fn serves_worktree(_state: &SharedState) -> bool {
    true
}

#[cfg(any(test, feature = "testing"))]
fn serves_upload(state: &SharedState) -> bool {
    !state.fixture_withheld.upload()
}

#[cfg(not(any(test, feature = "testing")))]
fn serves_upload(_state: &SharedState) -> bool {
    true
}

fn session_capabilities(
    state: &Arc<SharedState>,
) -> uniji_protocol::initialize::SessionCapabilities {
    let declared = uniji_protocol::initialize::SessionCapabilities::new()
        .prompt(uniji_protocol::prompt::PromptCapabilities::default())
        .delete(uniji_protocol::initialize::SessionDeleteCapabilities::new())
        .archive(uniji_protocol::initialize::SessionArchiveCapabilities::new())
        .title(uniji_protocol::initialize::SessionTitleCapabilities::new())
        .options(uniji_protocol::initialize::SessionOptionsCapabilities::new())
        .fork(uniji_protocol::initialize::SessionForkCapabilities::new())
        .system_prompt(crate::system_prompt::relayed())
        .mcp(crate::client_setup::relayed_mcp())
        .additional_directories(crate::client_setup::relayed_directories());
    let declared = if serves_worktree(state) {
        declared.with(key::WORKTREE)
    } else {
        declared
    };
    declared
        .with(key::SESSION_OPTIONS)
        .with(key::START_KEY)
        .with(key::FIRST_PROMPT)
        .with(key::PAGE)
        .with_marks(&[
            uniji_protocol::initialize::MarkKind::Pinned,
            uniji_protocol::initialize::MarkKind::Parked,
        ])
}

fn promote(
    profile: Profile,
    caller: uniji_protocol::initialize::UnijiVersion,
    info: uniji_protocol::initialize::Implementation,
    state: &Arc<SharedState>,
) -> Result<(Promoted, InitializeResponse), RpcError> {
    let agreed = uniji_protocol::initialize::negotiate(
        caller,
        uniji_protocol::initialize::protocol_version(),
    )?;
    tracing::info!(
        profile = ?profile,
        caller = %caller,
        agreed = %agreed,
        "connection promoted",
    );
    // What this daemon is running, so a client can decide whether reusing it
    // is the right move before it hands a user to it.
    let mut capabilities = uniji_protocol::initialize::AgentCapabilities::new();
    if let Ok(value) = serde_json::to_value(&state.adapter_specs) {
        capabilities.declare(key::AGENTS, value);
    }
    // Canonicalized, because every path a client compares it against is (`/tmp` is a symlink
    // on a Mac). Omitted when unresolvable, and a client then shows the whole path.
    if let Some(home) = dirs::home_dir()
        .and_then(|home| std::fs::canonicalize(home).ok())
        .and_then(|home| home.to_str().map(ToString::to_string))
    {
        capabilities.declare(key::HOME, serde_json::Value::String(home));
    }
    if let Some(cwd) = std::env::current_dir()
        .ok()
        .and_then(|cwd| std::fs::canonicalize(cwd).ok())
        .and_then(|cwd| cwd.to_str().map(ToString::to_string))
    {
        capabilities.declare(key::DEFAULT_CWD, serde_json::Value::String(cwd));
    }
    // A capability rather than a `protocol_version()` bump: it also names the topics resume
    // works on, which a version could not.
    if let Ok(value) = serde_json::to_value(crate::sequence::declared_subscriptions(
        state.usage.advertised(),
    )) {
        capabilities.declare(key::SUBSCRIPTIONS, value);
    }
    // Adapters spawn on their first session, so none has declared its prompt
    // capabilities yet; `{}` is the baseline every adapter accepts.
    capabilities.session = Some(session_capabilities(state));
    capabilities.declare(key::DIRECTORIES, serde_json::json!({}));
    if serves_upload(state)
        && let Ok(value) = serde_json::to_value(uniji_protocol::initialize::UploadCapability {
            max_size: uniji_server::upload::MAX_UPLOAD,
        })
    {
        capabilities.declare(key::UPLOAD, value);
    }
    let fetch = uniji_protocol::initialize::FetchCapability::links(crate::media::MAX_FETCH);
    if let Ok(value) = serde_json::to_value(fetch.with_paths()) {
        capabilities.declare(key::FETCH, value);
    }
    capabilities.declare(key::AGENT_LIST, serde_json::json!({}));
    capabilities.declare(key::PUSH, serde_json::json!(crate::push::capability()));
    capabilities.declare(wire::key::SHUTDOWN, serde_json::json!({}));
    if state.extensions.offers(crate::extension::SESSION_SERVER) {
        capabilities.declare(wire::key::SESSION_TOOLS, serde_json::json!({}));
    }
    for (name, value) in state.extensions.capabilities() {
        capabilities.declare(name, value);
    }
    if state.usage.advertised() {
        capabilities.declare(
            key::ACCOUNTS,
            serde_json::json!(uniji_protocol::initialize::AccountsCapability::usage()),
        );
    }
    let result = InitializeResponse::uniji_server(
        info,
        capabilities,
        &uniji_protocol::initialize::InitializeResponseMeta { version: agreed },
    );
    let connection = Promoted {
        profile,
        protocol_version: agreed,
        delivery: Delivery::promoted(true),
        accounts: None,
        prompt_suggestions: false,
        repeatable: true,
        shows_forms: false,
    };
    Ok((connection, result))
}

/// A session's status, derived from live daemon state on every read.
///
/// `errored` first, for the reason it always was: an adapter that has gone is
/// not working and is not blocked, whatever the turn counter and the permission
/// registry still say. Both outlive the process they describe. A permission
/// raised by an adapter that has since died is not a question anyone can
/// answer, so it outranks `blocked` too.
///
/// Unboundness second, and it is the fact this function was previously unable
/// to report at all: a session with no agent behind it reported `idle`, which
/// is what a live session waiting for a prompt reports.
///
/// `last_error` is deliberately **not** consulted. A session whose turns are
/// failing is bound and idle, and saying so is honest; that it cannot currently
/// succeed is reported beside its status, not folded into it.
pub(crate) fn status_of(
    state: &Arc<SharedState>,
    id: &SessionId,
    entry: &SessionEntry,
) -> SessionState {
    if entry.errored {
        return SessionState::Lost;
    }
    if state.drains.holds(id) {
        return SessionState::Running;
    }
    if entry.live_prompt_tx().is_none() {
        return SessionState::Asleep;
    }
    uniji_server::state::bound_status(
        state.blocks_turn(id),
        entry.turn.as_ref().is_some_and(TurnControl::is_running),
    )
}

/// Builds the session list's row for one session, from live daemon state.
///
/// **The one place a [`SessionInfo`] is built from a [`SessionEntry`].**
/// [`list_sessions`] and [`publish_session_changed`] both call this rather than
/// each assembling their own literal — if the snapshot and the push built a row
/// differently, they could disagree, and a client would have no way to tell
/// which one is right.
///
/// **Two fields are a deliberate exception to "a pushed row is complete":
/// `last_activity_at` and `headline`.** Both move with every recorded entry —
/// a streamed chunk included — and publishing on that cadence would flood the
/// `sessions` topic, so nothing does. A pushed row's pair can therefore lag the
/// session's real last activity until the next session list publish (a turn ending,
/// a rename, and so on). Every other field here is current as of the moment
/// this ran; these two are current only as of the last transition that
/// happened to publish.
///
/// **Takes this session's transcript lock**, second after the session list the
/// caller holds — the global order [`crate::transcript::record_entry`]
/// documents — so a caller must not already hold it.
pub(crate) async fn summary_of(
    state: &Arc<SharedState>,
    id: &SessionId,
    entry: &SessionEntry,
) -> SessionInfo {
    let headline = entry.transcript.headline().await;
    let status = status_of(state, id, entry);
    let capabilities = if status.is_bound() {
        let mut capabilities = SessionInfoCapabilities::bound(entry.steer_handle.is_some());
        capabilities.fork = entry.forks.then(|| ForkCapability {
            history: vec![ForkHistory::Verbatim],
        });
        capabilities.rewind = entry.forks.then(|| RewindCapability {
            modes: if entry.worktree.is_some() {
                vec![
                    RewindMode::Conversation,
                    RewindMode::Files,
                    RewindMode::Both,
                ]
            } else {
                vec![RewindMode::Conversation]
            },
            during_turn: uniji_protocol::session::RewindDuringTurn::Stop,
        });
        #[cfg(any(test, feature = "testing"))]
        {
            if let Some(rewind) = state.fixture_rewind.capability() {
                capabilities.rewind = Some(rewind);
            }
            if let Some(fork) = state.fixture_fork.capability() {
                capabilities.fork = Some(fork);
            }
        }
        capabilities
    } else {
        SessionInfoCapabilities::default()
    };
    let mut row = SessionInfo {
        id: id.clone(),
        title: entry.label.clone(),
        cwd: entry.cwd.clone(),
        updated_at: entry.last_activity_at.map(rfc3339_from_millis),
        additional_directories: entry.client_setup.additional_directories.clone(),
        archived: Some(entry.archived_at.is_some()),
        uniji: SessionInfoMeta {
            adapter: entry.adapter.clone(),
            created_at: entry.created_at,
            state: Some(status),
            last_error: entry.last_error.clone(),
            headline,
            capabilities,
            prompt_capabilities: Box::new(entry.prompt_capabilities.clone().unwrap_or_default()),
            archived_at: entry.archived_at,
            usage: entry.usage.clone(),
            account: None,
            settings: Some(settings_of(&entry.config)),
            checkout: Checkout::of(
                entry
                    .worktree
                    .as_ref()
                    .map(crate::worktree::ManagedWorktree::checkout),
                entry.repo.clone(),
            ),
            last_prompt_at: entry.last_prompt_at,
            turn_started_at: None,
            agent_session_id: entry.acp_session_id.clone(),
            background: entry.async_tasks.background(),
            unread_since: entry.unread_since,
            mark: entry.mark.clone(),
            needs_user: uniji_server::state::needs_user(
                entry.needs_user.clone(),
                state.has_background_ask(id),
            ),
            unattended: entry.unattended,
        },
        extensions: serde_json::Map::new(),
    };
    if entry.scripted {
        crate::wire::mark_scripted(&mut row);
    }
    if let Some(parent) = &entry.parent {
        crate::wire::mark_parent(&mut row, parent.clone());
    }
    row
}

/// Labelled as `session/options` presents them, as `uniji_server::model_config::readings` does.
pub(crate) fn settings_of(
    config: &crate::config::SessionConfig,
) -> Vec<uniji_protocol::session::SettingReading> {
    uniji_protocol::session_options::readings(&config.presented())
}

async fn list_sessions(
    params: ListSessionsRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    uniji_server::check_list_sessions(&params)?;
    let sessions = state.sessions.lock().await;
    let mut list = Vec::with_capacity(sessions.len());
    let admits = params.admits();
    for (id, entry) in sessions.iter() {
        let summary = summary_of(state, id, entry).await;
        if admits(&summary) {
            list.push(summary);
        }
    }
    uniji_server::most_recent_first(&mut list);
    // Read while `sessions` is held: creation and `publish_session_changed` raise it in the same
    // critical section, so the snapshot cannot miss a row this sequence covers.
    let seq = state.sequences.session_list();
    // Test-only seam (`crate::stall::Stalls::list`), placed with `sessions` still held to force
    // the interleaving under test.
    #[cfg(test)]
    state.stalls.list.wait().await;
    drop(sessions);
    encode_result(&ListSessionsResponse::new(list, seq))
}

/// Publishes this session's row as it now stands.
///
/// Called at every transition a session list row can show, so a client never has to
/// derive one. Re-reads the entry rather than taking a summary argument: the
/// caller has usually just mutated the session under a lock it has since
/// dropped, and the summary a reader wants is the one that is true now.
///
/// **Takes the session-list lock, and holds it across the send.** Every
/// caller must not already hold it — see the lock order documented on
/// [`SharedState::sessions`] — and must not hold any one session's transcript
/// lock either, since that lock is taken second in the order this daemon
/// observes throughout.
///
/// **Building the summary and publishing it are one critical section**: taken
/// separately, two publishers of the same session can
/// interleave — one reads `Working`, the other reads `Idle`, and whichever
/// publishes *second* wins the sequence number regardless of which read
/// happened first. A client applying `session_changed` in sequence order (
/// `sessions[s.id] = s`) would then hold the stale value permanently, with
/// nothing to correct it — exactly the failure mode a whole-summary push
/// exists to rule out. Safe to hold across: [`SharedState::publish`] never
/// awaits, and the sequence number it assigns is a bare `fetch_add`.
///
/// Silently does nothing for a session that has since vanished: a caller
/// racing a session's removal has nothing left to tell anyone about.
pub(crate) async fn publish_session_changed(state: &Arc<SharedState>, id: &SessionId) {
    let sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get(id) else {
        return;
    };
    let summary = summary_of(state, id, entry).await;
    observe_for_push(state, &summary, entry);
    // Test-only seam (`crate::stall::Stalls::publish`), between the read and the send with
    // `sessions` still held, to force the interleaving under test.
    #[cfg(test)]
    state.stalls.publish.wait(id).await;
    state.publish(Event::SessionChanged(SessionChangedNotification {
        session: summary,
    }));
}

/// What a phone was already told is not told again by a bind or a re-attach after
/// a restart. Runs before the re-attach, which marks the requests its hosts hold.
pub async fn seed_push_with_restored(state: &Arc<SharedState>) {
    let sessions = state.sessions.lock().await;
    for (id, entry) in sessions.iter() {
        if let Some(reason) = &entry.needs_user {
            state.push.restored(
                id.clone(),
                crate::push::Waiting {
                    needs_user: Some(reason.clone()),
                    asking: false,
                },
            );
        }
    }
}

/// The sender a client names, with the title this daemon holds for it; a
/// client never vouches for a review or a title.
async fn named_sender(
    session_id: Option<SessionId>,
    state: &SharedState,
) -> Result<Option<uniji_server::sender::Sender>, RpcError> {
    let Some(session_id) = session_id else {
        return Ok(None);
    };
    let title = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .map(|entry| entry.label.clone())
        .ok_or_else(|| {
            RpcError::invalid_params(format!(
                "the sender {session_id} is not in the session list"
            ))
        })?;
    Ok(Some(uniji_server::sender::Sender {
        session_id,
        title: Some(title),
    }))
}

async fn prompt_sender(
    params: &PromptRequest,
    state: &SharedState,
) -> Result<Option<uniji_server::sender::Sender>, RpcError> {
    named_sender(
        uniji_protocol::prompt::named_sender(params.meta.as_ref()),
        state,
    )
    .await
}

async fn note_a_person_wrote(state: &SharedState, session_id: &str) {
    if let Some(entry) = state.sessions.lock().await.get_mut(session_id) {
        entry.last_prompt_at = Some(crate::transcript::now_ms());
    }
}

/// A daemon going down takes its adapters with it, and that is not a session
/// being lost.
fn observe_for_push(state: &SharedState, summary: &SessionInfo, entry: &SessionEntry) {
    if state.shutdown.is_triggered() {
        return;
    }
    state.push.observe(crate::push::Observation {
        session_id: summary.id.clone(),
        status: summary.status().clone(),
        upkeep: entry.turn.as_ref().is_some_and(TurnControl::is_upkeep),
        background_open: summary.uniji.background.is_some(),
        failed: summary.uniji.last_error.is_some(),
        parked: summary.uniji.mark == SessionMark::Parked,
        notify: entry.notify,
        unattended: entry.unattended,
        needs_user: summary.uniji.needs_user.clone(),
        last_prompt_at: summary.uniji.last_prompt_at,
        said: crate::push::Said {
            title: summary.title.clone(),
            headline: summary.uniji.headline.clone(),
            last_error: summary.uniji.last_error.clone(),
            permission: state
                .permissions
                .pending_for(&summary.id)
                .into_iter()
                .next()
                .map(|permission| permission.title),
        },
    });
}

/// Check a client's chosen working directory against the host.
///
/// The daemon's job rather than the client's: a client on another machine
/// cannot stat a path here, and ACP requires `cwd` absolute. Refusing up front
/// beats letting the adapter fail after the session has a place in the list.
///
/// The path is named in every message — the caller sent it, but a client
/// composing it from a base and a relative part cannot otherwise see which
/// composition it actually sent.
/// The stat is `tokio::fs` rather than `std::fs` because the path is the
/// caller's: one naming a hung network mount would block a runtime worker for
/// as long as the mount takes to answer, and enough of them would starve the
/// runtime that serves every other session.
pub(crate) async fn validated_cwd(cwd: Option<PathBuf>) -> Result<Option<PathBuf>, RpcError> {
    let Some(cwd) = cwd else {
        return Ok(None);
    };
    uniji_server::check_cwd(&cwd)?;
    match tokio::fs::metadata(&cwd).await {
        Ok(meta) if meta.is_dir() => Ok(Some(cwd)),
        Ok(_) => Err(RpcError::cwd_unavailable(
            cwd.display(),
            format!("cwd is not a directory: {}", cwd.display()),
            None,
        )),
        Err(err) => Err(RpcError::cwd_unavailable(
            cwd.display(),
            format!("cwd is not readable: {} ({err})", cwd.display()),
            None,
        )),
    }
}

/// Serve one directory listing, or the root set when no path was named.
///
/// All the judgment is in [`crate::browse`]; this is the translation of its
/// refusals into the wire's errors. Deliberately thin: any branching added here
/// on *why* a browsable-looking path was refused would reintroduce exactly the
/// disclosure the roots exist to prevent.
async fn list_directory(
    params: uniji_protocol::directory::ListDirectoryRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    // Named as the caller sent it, not as canonicalized — echoing a resolved
    // path would report what a symlink points at, a fact about the host.
    let requested = params
        .path
        .as_deref()
        .unwrap_or(Path::new("<the browsable roots>"));
    match state.roots.list(params.path.as_deref()).await {
        Ok(listing) => encode_result(&listing),
        Err(Refusal::Relative) => Err(uniji_server::directory::not_absolute(requested)),
        Err(Refusal::NotBrowsable) => Err(RpcError::path_not_browsable(requested.display())),
    }
}

/// What `cwd` would start a session with, from an adapter that advertises
/// `session/options`; `None` from one that does not.
async fn adapter_session_options(
    cmd_tx: &tokio::sync::mpsc::UnboundedSender<DaemonCommand>,
    cwd: Option<PathBuf>,
    roots: Vec<PathBuf>,
) -> Option<Vec<uniji_protocol::session_options::SessionConfigOption>> {
    let cwd = match cwd {
        Some(cwd) => cwd,
        None => std::env::current_dir().ok()?,
    };
    let (reply, answer) = tokio::sync::oneshot::channel();
    cmd_tx
        .send(DaemonCommand::SessionOptions { cwd, roots, reply })
        .ok()?;
    answer.await.ok().flatten()
}

/// Options before a session exists: asked of an adapter that advertises
/// `session/options`, else answered from what the last matching session declared.
async fn session_options(
    params: SessionOptionsRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    if let Some(session_id) = &params.session_id {
        return current_options(session_id, &params.additional_directories, state).await;
    }
    let SessionOptionsMeta {
        adapter,
        config_options: starting,
    } = params.uniji();
    let cwd = validated_cwd(params.cwd).await?;
    let cmd_tx = adapter_sender(state, adapter.as_deref())
        .await
        .map_err(|err| err.named_refusal())?;
    let available_commands = adapter
        .as_deref()
        .or(state.adapters.default_name())
        .zip(state.command_record.lock().ok())
        .map(|(adapter, record)| record.answer(adapter, cwd.as_deref()))
        .unwrap_or_default();
    if !params.additional_directories.is_empty() {
        let (reply, replied) = tokio::sync::oneshot::channel();
        cmd_tx
            .send(DaemonCommand::BindOffer {
                acp_session_id: None,
                reply,
            })
            .map_err(|_| RpcError::unreachable("adapter connection is not running"))?;
        let (_, offered, _) = replied
            .await
            .map_err(|_| RpcError::unreachable("adapter connection dropped the reply"))?;
        uniji_protocol::session::check_additional_directories(
            &params.additional_directories,
            offered,
        )?;
    }
    let rooted = !params.additional_directories.is_empty();
    if let Some(declared) =
        adapter_session_options(&cmd_tx, cwd.clone(), params.additional_directories).await
    {
        let mut config_options = uniji_server::model_config::present(&declared);
        crate::preview::start_at_each(&mut config_options, &starting);
        return encode_result(
            &SessionOptionsResponse::new()
                .config_options(config_options)
                .available_commands(available_commands),
        );
    }
    let key = PreviewKey::new(adapter.as_deref(), cwd.as_deref(), &starting);
    // A preview is recorded for a rootless session only, so it answers no roots.
    let config_options = state
        .config_previews
        .lock()
        .ok()
        .filter(|_| !rooted)
        .map(|previews| previews.answer(&key))
        .unwrap_or_default();
    encode_result(
        &SessionOptionsResponse::new()
            .config_options(config_options)
            .available_commands(available_commands),
    )
}

/// A session's own options, read with its own roots: naming others asks for
/// options no bound or rebound agent answers.
async fn current_options(
    session_id: &SessionId,
    roots: &[PathBuf],
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get(session_id) else {
        return Err(RpcError::unknown_session(session_id));
    };
    if !roots.is_empty() && entry.client_setup.additional_directories != roots {
        return Err(RpcError::invalid_params(
            "a session's options are read with its own additionalDirectories; omit sessionId to preview others",
        ));
    }
    encode_result(
        &SessionOptionsResponse::new()
            .config_options(entry.config.presented())
            .available_commands(entry.available_commands.clone()),
    )
}

async fn new_session(
    params: NewSessionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let mut uniji = params.uniji();
    let key = uniji.start_key.take();
    let prompt = uniji.prompt.take();
    let state = Arc::clone(state);
    // A task of its own, so a client that hangs up mid-bind leaves no session unprompted.
    let starting = tokio::spawn(async move {
        let making = {
            let state = Arc::clone(&state);
            async move {
                let starting = params.config_options.clone();
                let started = make_session(params, uniji, None, Arc::clone(&state)).await?;
                match prompt {
                    Some(prompt) => prompt_first(started, &starting, prompt, &state).await,
                    None => Ok(started),
                }
            }
        };
        match key {
            Some(key) => state.start_keys.once(key.to_string(), making).await,
            None => making.await,
        }
    });
    starting
        .await
        .map_err(|error| RpcError::internal_error(format!("starting the session: {error}")))?
}

/// Answers once the prompt is accepted, not inserted; a refused one deletes the
/// session, so none is left that never got it.
async fn prompt_first(
    started: Value,
    starting: &[InitialSessionConfigOption],
    prompt: Vec<ContentBlock>,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let created = serde_json::from_value::<NewSessionResponse>(started.clone())
        .map_err(|error| RpcError::internal_error(error.to_string()))?;
    let session_id = created.session_id;
    let admitted = match untaken(&created.config_options, starting) {
        Some(refusal) => Err(refusal),
        None => submit(PromptRequest::new(session_id.clone(), prompt), state)
            .await
            .map(drop),
    };
    match admitted {
        Ok(()) => Ok(started),
        Err(refusal) if abandon(&session_id.to_string(), state).await => Err(refusal),
        Err(refusal) => Err(refusal.with_member("sessionId", session_id.to_string())),
    }
}

/// The first starting value the session does not hold, as a refusal.
fn untaken(
    options: &[uniji_protocol::session_options::SessionConfigOption],
    starting: &[InitialSessionConfigOption],
) -> Option<RpcError> {
    use uniji_protocol::session_options::{
        SessionConfigKind, SessionConfigOption, SessionConfigOptionValue,
    };
    let holds = |option: &SessionConfigOption, value: &SessionConfigOptionValue| {
        if let SessionConfigKind::Select(select) = &option.kind {
            return matches!(value, SessionConfigOptionValue::Id { value }
                if select.current_value == *value);
        }
        let mut probe = option.clone();
        crate::preview::start_at(&mut probe, value);
        probe == *option
    };
    starting
        .iter()
        .find(|starting| {
            !options.iter().any(|option| {
                option.config_id == starting.config_id && holds(option, &starting.value)
            })
        })
        .map(|starting| {
            RpcError::invalid_params(format!(
                "the agent did not take the starting value of {}",
                starting.config_id
            ))
        })
}

/// Deletes a start whose first prompt was refused, with the worktree made for
/// it, unless another client has prompted it since it was listed.
async fn abandon(session_id: &str, state: &Arc<SharedState>) -> bool {
    let (prompted, worktree) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return true;
        };
        let prompted = entry.turn.as_ref().is_some_and(TurnControl::is_running)
            || entry
                .transcript
                .lock()
                .await
                .iter()
                .any(|entry| entry.body.is_prompt());
        (prompted, entry.worktree.clone())
    };
    if prompted {
        return false;
    }
    if let Err(error) = delete(DeleteSessionRequest::new(session_id.to_string()), state).await {
        tracing::warn!(%session_id, ?error, "an unprompted session was not deleted");
        return false;
    }
    if let Some(worktree) = worktree {
        crate::worktree::remove(&worktree).await;
    }
    true
}

async fn make_session(
    params: NewSessionRequest,
    uniji: SessionNewMeta,
    parent: Option<SessionId>,
    state: Arc<SharedState>,
) -> Result<Value, RpcError> {
    let state = &state;
    let title = crate::wire::asked_title(&params)
        .map_err(|error| RpcError::invalid_params(format!("a session title is text: {error}")))?
        .as_deref()
        .map(checked_title)
        .transpose()?;
    let params = crate::wire::titled(params, title);
    // Before the adapter is asked for: starting one, only to refuse the
    // session it was started for, leaves a process running for nothing.
    let cwd = validated_cwd(params.cwd.clone()).await?;
    let key = PreviewKey::new(
        uniji.adapter.as_deref(),
        cwd.as_deref(),
        &params.config_options,
    );
    if uniji.worktree.is_none() {
        return start_session(params, &uniji, parent, cwd, None, key, state).await;
    }
    let source = match cwd {
        Some(cwd) => cwd,
        None => std::env::current_dir().map_err(|error| {
            RpcError::internal_error(format!("resolving the working directory: {error}"))
        })?,
    };
    let root = state.sessions_dir.with_file_name("worktrees");
    let worktree = crate::worktree::create(&source, &root, state.worktrees_excluded_from_backups)
        .await
        .map_err(|error| match error {
            crate::worktree::CreateError::NotARepository(ref cwd) => {
                RpcError::not_a_repository(cwd.display(), error.to_string())
            }
            crate::worktree::CreateError::NoCommits(ref cwd) => {
                RpcError::no_commits(cwd.display(), error.to_string())
            }
            crate::worktree::CreateError::Git(ref said)
            | crate::worktree::CreateError::RemovalUnfinished(ref said) => {
                RpcError::worktree_failed(source.display(), error.to_string(), Some(said))
            }
        })?;
    let made = worktree.clone();
    let started = start_session(
        params,
        &uniji,
        parent,
        Some(worktree.path.clone()),
        Some(worktree),
        key,
        state,
    )
    .await;
    if started.is_err() {
        crate::worktree::remove(&made).await;
    }
    started
}

/// A refused value leaves its option where the agent put it, and the session is
/// still created.
pub(crate) async fn take_starting_values(
    session_id: &SessionId,
    values: &[InitialSessionConfigOption],
    state: &Arc<SharedState>,
) {
    for starting in values {
        let set = SetSessionConfigOptionRequest::new(
            session_id.clone(),
            starting.config_id.clone(),
            starting.value.clone(),
        );
        if let Err(error) = set_config_option(set, state).await {
            tracing::info!(%session_id, ?error, "a starting value was not taken");
        }
    }
}

async fn start_session(
    params: NewSessionRequest,
    uniji: &SessionNewMeta,
    parent: Option<SessionId>,
    cwd: Option<PathBuf>,
    worktree: Option<crate::worktree::ManagedWorktree>,
    key: PreviewKey,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    // An unknown adapter name is refused, never routed to the default adapter's vendor.
    let cmd_tx = adapter_sender(state, uniji.adapter.as_deref())
        .await
        .map_err(|err| err.named_refusal())?;

    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    if cmd_tx
        .send(DaemonCommand::NewSession {
            cwd,
            worktree,
            notify: uniji.notifies(),
            scripted: crate::wire::asks_scripted(&params),
            unattended: uniji.is_unattended(),
            parent,
            title: crate::wire::asked_title(&params).ok().flatten(),
            config: params.config_options.clone(),
            system_prompt: params.system_prompt.clone(),
            setup: ClientSetup {
                mcp_servers: params.mcp_servers.clone(),
                additional_directories: params.additional_directories.clone(),
            },
            reply: reply_tx,
        })
        .is_err()
    {
        return Err(RpcError::unreachable("adapter connection is not running"));
    }
    match reply_rx.await {
        Ok(Ok(session_id)) => {
            let started_with_config = state
                .sessions
                .lock()
                .await
                .get(&session_id)
                .is_some_and(|entry| entry.started_with_config);
            if !started_with_config {
                take_starting_values(&session_id, &params.config_options, state).await;
            }
            // Read back off the session list: `DaemonCommand::NewSession` answers with an id only,
            // and the options are recorded beside it by then.
            let (config_options, available_commands) = {
                let sessions = state.sessions.lock().await;
                let entry = sessions.get(&session_id);
                if let (Some(entry), Ok(mut record)) = (entry, state.command_record.lock()) {
                    record.record(
                        &entry.adapter,
                        entry.cwd.as_deref(),
                        &entry.available_commands,
                    );
                }
                entry
                    .map(|entry| {
                        (
                            state.answered_options(&session_id, entry),
                            entry.available_commands.clone(),
                        )
                    })
                    .unwrap_or_default()
            };
            // A scripted session's cwd can carry settings of its own (a reviewer's
            // plan-only sandbox), so its declaration never answers a person's draft.
            if !config_options.is_empty()
                && params.additional_directories.is_empty()
                && !crate::wire::asks_scripted(&params)
                && let Ok(mut previews) = state.config_previews.lock()
            {
                previews.record(key, config_options.clone());
            }
            encode_result(
                &NewSessionResponse::new(session_id)
                    .config_options(config_options)
                    .available_commands(available_commands),
            )
        }
        Ok(Err(refusal)) => Err(refusal),
        Err(_) => Err(RpcError::unreachable(
            "adapter connection dropped the reply",
        )),
    }
}

async fn open_session(
    params: OpenSessionRequest,
    state: &Arc<SharedState>,
    hold: &SnapshotHold,
) -> Result<Value, RpcError> {
    uniji_server::page::refuse_empty(params.limit)?;
    let sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get(&params.session_id) else {
        return Err(RpcError::unknown_session(&params.session_id));
    };
    // Bound, not a temporary: the sequence below must be read while the guard is held.
    let transcript = entry.transcript.lock().await;
    hold.begin();
    let page = uniji_server::page::newest(&transcript, params.limit);
    // Read with the transcript: opening a session is the only way a client that dropped
    // mid-turn, or never prompted it, learns a turn is running.
    let status = status_of(state, &params.session_id, entry);
    // Read under the same lock: a client has no other way to learn the current model or mode.
    let config_options = entry.config.presented();
    let available_commands = entry.available_commands.clone();
    let prompt_suggestions = entry.prompt_suggestions.shown().to_vec();
    // A client not connected when the request was broadcast finds it here.
    let pending_permissions = state.permissions.pending_for(&params.session_id);
    let pending_elicitations = state.elicitations.pending_for(&params.session_id);
    // Read under the transcript lock, which every persist that raises it holds
    // (`transcript::record_entry`), so the number covers exactly this snapshot.
    let seq = state
        .sequences
        .session(&params.session_id)
        .await
        .current()
        .await;
    drop(transcript);
    drop(sessions);
    #[cfg(test)]
    state.stalls.snapshot.wait(&params.session_id).await;
    encode_result(&OpenSessionResponse {
        session_id: params.session_id,
        transcript: page.entries,
        pending_permissions,
        pending_elicitations,
        state: status,
        seq,
        config_options,
        available_commands,
        prompt_suggestions,
        earlier: page.earlier,
    })
}

/// Answers `_sh.uniji/session/page` with one page of a session's transcript.
async fn page_session(
    params: PageRequest,
    state: &Arc<SharedState>,
    hold: &SnapshotHold,
) -> Result<Value, RpcError> {
    uniji_server::page::refuse_empty(Some(params.limit))?;
    let sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get(&params.session_id) else {
        return Err(RpcError::unknown_session(&params.session_id));
    };
    let transcript = entry.transcript.lock().await;
    hold.begin();
    let page = uniji_server::page::before(&transcript, params.before, params.limit);
    // Under the transcript lock, for the reason `open_session` reads its own there.
    let seq = state
        .sequences
        .session(&params.session_id)
        .await
        .current()
        .await;
    drop(transcript);
    drop(sessions);
    #[cfg(test)]
    state.stalls.snapshot.wait(&params.session_id).await;
    encode_result(&PageResponse {
        session_id: params.session_id,
        transcript: page.entries,
        earlier: page.earlier,
        seq,
    })
}

/// What no agent's capabilities can excuse in a prompt.
pub(crate) async fn refuse_unservable(
    prompt: &[ContentBlock],
    uploader: &str,
    state: &SharedState,
) -> Result<(), RpcError> {
    check_prompt(
        prompt,
        &uniji_protocol::prompt::PromptCapabilities::new()
            .image(uniji_protocol::prompt::PromptImageCapabilities::new())
            .audio(uniji_protocol::prompt::PromptAudioCapabilities::new())
            .embedded_context(uniji_protocol::prompt::PromptEmbeddedContextCapabilities::new()),
    )?;
    crate::media::refuse_unheld(prompt, uploader, &state.sessions_dir).await
}

/// Where an accepted prompt stands: inserted already, or queued behind a turn
/// until the task driving the session hands it over.
pub struct Insertion {
    /// Resolves with the prompt's message id once the agent has it, or with why a steer failed;
    /// closes when the prompt is discarded first.
    pub answered: oneshot::Receiver<Result<v2::MessageId, RpcError>>,
    pub(crate) withdrawal: Option<Withdrawal>,
    /// A turn was running when the prompt was accepted.
    pub(crate) queued: bool,
}

impl std::fmt::Debug for Insertion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Insertion")
            .field("withdrawable", &self.withdrawal.is_some())
            .finish_non_exhaustive()
    }
}

/// Accepts a `session/prompt`, answering its held answer and how to withdraw it. A keyed
/// one is accepted once, whichever of its attempts asks first.
/// <https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#retrying-a-prompt>
async fn submit(
    params: PromptRequest,
    state: &Arc<SharedState>,
) -> Result<(HeldAnswer, Option<Withdrawal>), RpcError> {
    let Some(key) = params.idempotency_key.clone() else {
        let sender = prompt_sender(&params, state).await?;
        let mut insertion = accept_prompt(params, sender, serde_json::Map::new(), state).await?;
        let withdrawal = insertion.withdrawal.take();
        return Ok((Box::pin(answer(insertion)), withdrawal));
    };
    let (submitting, mut attempt) = state.submissions.attempt(&params.session_id.0, &key);
    if let Some(submitting) = submitting {
        // A task of its own, so a client that hangs up leaves its retry an answer.
        tokio::spawn(submit_keyed(params, key, submitting, Arc::clone(state)));
    }
    let withdrawal = attempt.admitted().await?.flatten();
    Ok((
        Box::pin(async move { attempt.answered().await }),
        withdrawal,
    ))
}

async fn submit_keyed(
    params: PromptRequest,
    key: IdempotencyKey,
    submitting: Submitting<Option<Withdrawal>>,
    state: Arc<SharedState>,
) {
    let reply = match recorded(&params.session_id.0, &key, &state).await {
        Some(message_id) => encode_result(&PromptResponse::new(message_id)),
        None => insert_keyed(params, &submitting, &state).await,
    };
    submitting.answer(reply);
}

async fn recorded(
    session_id: &str,
    key: &IdempotencyKey,
    state: &SharedState,
) -> Option<v2::MessageId> {
    let transcript = state
        .sessions
        .lock()
        .await
        .get(session_id)?
        .transcript
        .clone();
    transcript.lock().await.recorded(key)
}

async fn insert_keyed(
    params: PromptRequest,
    submitting: &Submitting<Option<Withdrawal>>,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let sender = prompt_sender(&params, state).await?;
    let insertion = accept_prompt(params, sender, serde_json::Map::new(), state).await?;
    submitting.admit(insertion.withdrawal.clone());
    answer(insertion).await
}

async fn answer(insertion: Insertion) -> Result<Value, RpcError> {
    encode_result(&PromptResponse::new(inserted(insertion).await?))
}

async fn inserted(insertion: Insertion) -> Result<v2::MessageId, RpcError> {
    insertion.answered.await.unwrap_or_else(|_| {
        Err(RpcError::request_cancelled(
            "the prompt was withdrawn before it reached the agent",
        ))
    })
}

pub(crate) async fn accept_prompt(
    params: PromptRequest,
    sender: Option<uniji_server::sender::Sender>,
    extension_meta: serde_json::Map<String, serde_json::Value>,
    state: &Arc<SharedState>,
) -> Result<Insertion, RpcError> {
    let uploader = params.session_id.0.to_string();
    accept_uploaded_prompt(
        params,
        &uploader,
        sender,
        extension_meta,
        Revive::Yes,
        state,
    )
    .await
}

/// A fork's first prompt, whose uploads were made against `source`.
/// `docs/protocol/files.md` § Uploading a file
pub(crate) async fn prompt_fork(
    params: PromptRequest,
    source: &str,
    state: &Arc<SharedState>,
) -> Result<(), RpcError> {
    let sender = prompt_sender(&params, state).await?;
    let insertion = accept_uploaded_prompt(
        params,
        source,
        sender,
        serde_json::Map::new(),
        Revive::Yes,
        state,
    )
    .await?;
    inserted(insertion).await.map(drop)
}

fn archived(session_id: &str) -> RpcError {
    RpcError::invalid_params(format!("session {session_id} is archived"))
}

/// Whether a prompt to an archived session unarchives it, or is refused.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Revive {
    Yes,
    No,
}

async fn accept_uploaded_prompt(
    params: PromptRequest,
    uploader: &str,
    sender: Option<uniji_server::sender::Sender>,
    extension_meta: serde_json::Map<String, serde_json::Value>,
    revive: Revive,
    state: &Arc<SharedState>,
) -> Result<Insertion, RpcError> {
    let delivery = params.delivery()?;
    let _in_flight = state.shutdown.admitting();
    if state.shutdown.is_draining() {
        return Err(RpcError::unreachable(
            "the daemon is restarting and takes no new turns; retry once it is back",
        ));
    }
    // What no agent's capabilities can excuse is refused before the implied resume.
    refuse_unservable(&params.prompt, uploader, state).await?;
    let hops = crate::message_hops::next_hops(state, sender.as_ref()).await?;
    reopen_unless(&params.session_id.0, revive, state).await?;
    let admission = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&*params.session_id.0) else {
            return Err(RpcError::unknown_session(&params.session_id.0));
        };
        entry.admission.clone()
    };
    let _admitting = admission.read().await;
    // The lock is released before binding: the bind records its result in the session list,
    // so holding it across that round trip would deadlock.
    let (transcript, prompt_tx) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&*params.session_id.0) else {
            return Err(RpcError::unknown_session(&params.session_id.0));
        };
        // An armed archive can land between `reopen_unless` and the admission lock.
        if revive == Revive::No && entry.archived_at.is_some() {
            return Err(archived(&params.session_id.0));
        }
        (entry.transcript.clone(), entry.live_prompt_tx())
    };

    // A session restored from disk has no ACP session until first prompted; binding it here
    // makes the restore transparent.
    let prompt_tx = match prompt_tx {
        Some(prompt_tx) => prompt_tx,
        None => bind_session(&params.session_id.0, &transcript, state).await?,
    };

    // Read after the bind: a session bound by this call had no turn control or declared
    // capabilities before it.
    let (turn, steer_handle, capabilities) = {
        let sessions = state.sessions.lock().await;
        let entry = sessions.get(&*params.session_id.0);
        (
            entry.and_then(|entry| entry.turn.clone()),
            entry.and_then(|entry| entry.steer_handle.clone()),
            entry
                .and_then(|entry| entry.prompt_capabilities.clone())
                .unwrap_or_default(),
        )
    };
    check_prompt(&params.prompt, &capabilities)?;
    // docs/protocol/steering.md § Delivery
    let steering = delivery == Some(PromptDelivery::Steer)
        && turn.as_ref().is_some_and(TurnControl::is_running);
    if steering && steer_handle.is_none() {
        return Err(RpcError::steering_unsupported(&params.session_id.0));
    }
    crate::archive_tool::disarm(state, &params.session_id.0).await;
    if steering {
        crate::needs_user_tool::clear(state, &params.session_id.to_string()).await;
    }
    if sender.is_none() {
        note_a_person_wrote(state, &params.session_id.0).await;
    }
    // A steer's agent can act on it before the steer is recorded, so the count rises now.
    if steering {
        crate::message_hops::raise(state, &params.session_id.0, hops).await;
    }
    let queued = turn.as_ref().is_some_and(TurnControl::is_running);

    // The turn task records the prompt as it takes it, then answers, so a prompt is never
    // recorded without its turn (`docs/protocol/prompt-turn.md` § Where the prompt is recorded).
    let (reply, answered) = QueuedReply::new();
    // Counted before the send: the session task can finish the turn once it is queued, and a
    // count raised afterwards could be lowered first, leaving a turn reported running forever.
    if let Some(turn) = &turn {
        turn.accepted_prompt(&reply);
    }
    let insertion = Insertion {
        answered,
        queued,
        withdrawal: turn
            .as_ref()
            .map(|turn| reply.withdrawal(params.session_id.clone().to_string(), turn.clone())),
    };
    if turn.is_some() && !steering {
        // The row just moved to `Working`, which a client offering a stop control needs now.
        publish_session_changed(state, &params.session_id.to_string()).await;
    }
    let handed = HandedPrompt {
        prompt: params.prompt,
        key: params.idempotency_key,
        sender,
        hops,
        extension_meta,
        reply,
        steer: steer_handle.filter(|_| steering),
    };
    let sent = match &turn {
        Some(turn) if steering => turn.steer(handed),
        _ => prompt_tx.send(handed).is_ok(),
    };
    if !sent {
        if let Some(turn) = &turn {
            turn.finished();
        }
        // Every path that lowers a turn count publishes the row. No turn ran, so no turn ends.
        publish_session_changed(state, &params.session_id.to_string()).await;
        return Err(RpcError::unreachable("session task is no longer running"));
    }
    Ok(insertion)
}

async fn rewind(params: RewindRequest, state: &Arc<SharedState>) -> Result<Value, RpcError> {
    #[cfg(any(test, feature = "testing"))]
    if let Some(outcome) = state.fixture_rewind.take() {
        return crate::rewind_fixture::serve(params, state, outcome).await;
    }
    Box::pin(crate::rewind::serve(params, state)).await
}

fn token_session(state: &SharedState, token: &str) -> Result<SessionId, RpcError> {
    state
        .extensions
        .session_tokens()
        .session(token)
        .ok_or_else(crate::archive_tool::session_gone)
}

/// The session a token is bound to naming itself. The agent acts for the person, who has no
/// other way to call the tool, so the title is the person's and replaces any title.
async fn set_self_title(
    params: wire::SetSelfTitleRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = token_session(state, &params.token)?;
    rename(SetSessionTitleRequest::new(session_id, params.title), state).await
}

async fn fork_self(
    params: wire::ForkSelfRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = token_session(state, &params.token)?;
    let title = params.title.as_deref().map(checked_title).transpose()?;
    let transcript = {
        let sessions = state.sessions.lock().await;
        let entry = sessions
            .get(&session_id)
            .ok_or_else(crate::archive_tool::session_gone)?;
        entry.transcript.clone()
    };
    let cut = crate::fork::self_cut(&transcript.lock().await);
    let request = ForkSessionRequest::new(session_id);
    let request = match cut {
        Some(before) => request.with_message_id(before),
        None => request,
    };
    Box::pin(fork(request, title, state)).await
}

/// Runs under the daemon's configuration for the adapter, never the caller's.
async fn start_self(
    params: wire::StartSelfRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let parent = token_session(state, &params.token)?;
    let title = params.title.as_deref().map(checked_title).transpose()?;
    let cwd = match params.cwd {
        Some(cwd) => Some(PathBuf::from(cwd)),
        None => state
            .sessions
            .lock()
            .await
            .get(&parent)
            .ok_or_else(crate::archive_tool::session_gone)?
            .cwd
            .clone(),
    };
    let mut request = wire::titled(
        wire::scripted(
            NewSessionRequest {
                cwd,
                config_options: params.config_options.clone(),
                ..NewSessionRequest::default()
            }
            .with_adapter(params.adapter),
        ),
        title,
    );
    if params.worktree == Some(true) {
        request = request.with_worktree(uniji_protocol::session::NewWorktree {});
    }
    if params.unattended == Some(true) {
        request = request.with_unattended(true);
    }
    let uniji = request.uniji();
    let started = Box::pin(make_session(
        request,
        uniji,
        Some(parent.clone()),
        Arc::clone(state),
    ))
    .await?;
    let created = serde_json::from_value::<NewSessionResponse>(started.clone())
        .map_err(|error| RpcError::internal_error(error.to_string()))?;
    let session_id = created.session_id.to_string();
    let started_with = |error: RpcError| error.with_member("sessionId", &session_id);
    if let Some(refusal) = untaken(&created.config_options, &params.config_options) {
        return Err(started_with(refusal));
    }
    if let Some(prompt) = params.prompt.filter(|prompt| !prompt.is_empty()) {
        let mut request = PromptRequest::text(session_id.clone(), prompt);
        uniji_protocol::prompt::name_sender(&mut request.meta, parent);
        Box::pin(handle_request(ClientRequest::Prompt(request), state))
            .await
            .map_err(started_with)?;
    }
    Ok(started)
}

/// Answers once the message is accepted, without waiting for the turn it queues behind.
async fn send_self(
    params: wire::SendSelfRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let caller = token_session(state, &params.token)?;
    if params.message.trim().is_empty() {
        return Err(RpcError::invalid_params("the message is empty"));
    }
    if params.session_id == caller {
        return Err(RpcError::invalid_params("a session cannot message itself"));
    }
    let sender = named_sender(Some(caller), state)
        .await?
        .ok_or_else(crate::archive_tool::session_gone)?;
    let uploader = params.session_id.clone();
    let prompt = PromptRequest::text(params.session_id, framed(&sender, &params.message));
    let accepted = accept_uploaded_prompt(
        prompt,
        &uploader,
        Some(sender),
        serde_json::Map::new(),
        Revive::No,
        state,
    )
    .await?;
    // Dropping the insertion leaves a queued prompt queued (`state.rs` `QueuedReply`).
    let queued = accepted.queued;
    drop(accepted);
    encode_result(&wire::SendSelfResponse { queued })
}

fn framing(sender: &uniji_server::sender::Sender) -> String {
    let id = &sender.session_id;
    let named = match &sender.title {
        Some(title) => format!("{id} (“{title}”)"),
        None => id.clone(),
    };
    format!(
        "From session {named}, another agent, not the person. \
         If it needs an answer, reply with send_message to {id}."
    )
}

fn framed(sender: &uniji_server::sender::Sender, message: &str) -> String {
    format!("{}\n\n{message}", framing(sender))
}

/// A prompt's text without the line [`send_self`] put before it.
pub(crate) fn unframed<'a>(sender: &uniji_server::sender::Sender, text: &'a str) -> &'a str {
    text.strip_prefix(&framing(sender))
        .and_then(|rest| rest.strip_prefix("\n\n"))
        .unwrap_or(text)
}

async fn fork(
    params: ForkSessionRequest,
    title: Option<String>,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    #[cfg(any(test, feature = "testing"))]
    if state.fixture_fork.is_serving() {
        return Box::pin(crate::fork_fixture::serve(params, title, state)).await;
    }
    Box::pin(crate::fork::serve(params, title, state)).await
}

/// ACP's `session/cancel`: stops the turn running on a session. Nothing is answered, so an
/// `Err` says only what the cancel found to stop, for the log.
///
/// # Errors
///
/// An unknown session, a session with no turn running, or an adapter the stop cannot reach.
pub async fn cancel_session(
    params: CancelSessionNotification,
    state: &Arc<SharedState>,
) -> Result<(), RpcError> {
    let session_id = params.session_id.to_string();
    // Read out and release: the notification is sent without the session-list
    // lock, which nothing on the turn's own path may find held.
    let turn = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        entry.turn.clone()
    };

    let Some(turn) = turn.filter(TurnControl::is_running) else {
        return Err(RpcError::no_turn_running(&session_id));
    };

    stop_turn(state, &session_id, || turn.cancel())
        .await
        .map_err(|err| RpcError::unreachable(format!("could not reach the adapter: {err}")))?;

    tracing::info!(session_id = %params.session_id, "forwarded a cancel to the agent");
    Ok(())
}

/// Sends a stop for the running turn. The asks are swept after it goes out, so the wire reads
/// in the order of events, and again when the turn ends, catching one registered later.
pub(crate) async fn stop_turn(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    send: impl FnOnce() -> Result<(), agent_client_protocol::Error>,
) -> Result<(), agent_client_protocol::Error> {
    // Before the send: the turn can end as soon as it is sent.
    crate::archive_tool::disarm(state, session_id).await;
    crate::needs_user_tool::clear(state, session_id).await;
    send()?;
    state.resolve_turn_asks(session_id);
    publish_session_changed(state, session_id).await;
    Ok(())
}

/// Stops one call's AIR task.
///
/// **Acknowledges that the adapter took it, never the stop**, as [`cancel`]
/// does: the call's final status arrives as its own update.
async fn cancel_tool_call(
    params: CancelToolCallRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.to_string();
    let not_cancellable = || {
        RpcError::invalid_params(format!(
            "tool call {} cannot be cancelled",
            params.tool_call_id
        ))
    };
    let (turn, task_id) = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        let turn = entry.turn.clone().ok_or_else(not_cancellable)?;
        let task_id = entry
            .async_tasks
            .claim_stop(&params.tool_call_id.0)
            .ok_or_else(not_cancellable)?;
        crate::transcript::record_background(state, &session_id, entry.async_tasks.kept()).await;
        (turn, task_id)
    };
    let stopped = turn.stop_async_task(task_id.clone()).await;
    if !matches!(stopped, Ok(true))
        && let Some(entry) = state.sessions.lock().await.get_mut(&session_id)
    {
        entry.async_tasks.release_stop(&task_id);
        crate::transcript::record_background(state, &session_id, entry.async_tasks.kept()).await;
    }
    match stopped {
        Ok(true) => encode_result(&CancelToolCallResponse::new()),
        Ok(false) => Err(not_cancellable()),
        Err(err) => Err(RpcError::unreachable(format!(
            "could not reach the adapter: {err}"
        ))),
    }
}

/// Refused locally unless the held `terminal_update` advertises `capabilities.cancel`
/// and has no `exitStatus`, so the adapter only hears what ACP lets a client send.
async fn cancel_terminal(
    params: CancelTerminalRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.to_string();
    let terminal_id = params.terminal_id.to_string();
    let not_cancellable =
        || RpcError::invalid_params(format!("terminal {terminal_id} cannot be cancelled"));
    let (turn, transcript) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        (entry.turn.clone(), Arc::clone(&entry.transcript))
    };
    let cancellable = transcript
        .lock()
        .await
        .iter()
        .rev()
        .find_map(|entry| match &entry.body {
            uniji_protocol::entry::EntryBody::TerminalUpdate(terminal)
                if terminal.terminal_id.to_string() == terminal_id =>
            {
                Some(
                    !terminal.exit_status.is_value()
                        && terminal
                            .capabilities
                            .value()
                            .is_some_and(|capabilities| capabilities.cancel.is_some()),
                )
            }
            _ => None,
        })
        .unwrap_or(false);
    let turn = turn.filter(|_| cancellable).ok_or_else(not_cancellable)?;
    match turn.cancel_terminal(terminal_id.clone()).await {
        Ok(()) => encode_result(&CancelTerminalResponse::new()),
        Err(err) if err.code == agent_client_protocol::ErrorCode::INVALID_PARAMS => {
            Err(not_cancellable())
        }
        Err(err) => Err(RpcError::unreachable(format!(
            "could not reach the adapter: {err}"
        ))),
    }
}

// docs/protocol/steering.md § When a steer fails
pub(crate) fn steer_failure(error: &agent_client_protocol::Error) -> RpcError {
    let message = format!("steering the adapter: {error}");
    if never_sent(error) {
        RpcError::unreachable(message)
    } else if no_agent_answered(error) {
        RpcError::unanswered(message)
    } else {
        RpcError::agent_failed(message, Some(&error.message))
    }
}

/// Releases the ACP session bound behind one Uniji session.
///
/// **Close, not delete.** The session row stays, with its id, its label and its
/// transcript; the next prompt binds a fresh ACP session through
/// [`bind_session`], exactly as it does for a session restored from disk. This
/// is the same end state [`crate::adapter::fail_adapter_sessions`] reaches, and
/// reaching it deliberately is the whole verb — until now the only ways there
/// were a crash and a daemon restart.
///
/// **`errored` is not set.** That flag says the adapter went away under the
/// session, which is a different fact from a client being finished with it, and
/// a client renders the two differently.
///
/// **A running turn is stopped first.** Dropping the sender alone would not
/// reach the agent: the task driving the session is parked inside the turn and
/// only notices a closed channel once that turn ends, so a close on a busy
/// session would leave the agent working for a session nobody is watching —
/// the opposite of freeing it. The cancel is best-effort: an agent already
/// unreachable is one more reason to release, not a reason to refuse.
///
/// **Already unbound is a no-op, not a refusal** — the one place this parts
/// company with `cancel`. Cancelling names an action that either happened or
/// did not, so "nothing to stop" is worth reporting; closing names a state the
/// caller wants the session in, and it is in that state either way. A client
/// closing a session another client already closed has nothing to correct.
///
/// **What the binding lock does not cover.** A `prompt` that already cloned the
/// sender before this ran still holds a live one, so its text queues and the
/// driver runs that turn before its `recv` reports the channel closed. The
/// session list is correct throughout — the session reads unbound from the
/// moment this returns — and the extra turn is bounded at the one already in
/// flight, but a client racing its own close against its own prompt can see a
/// turn end on a session it just closed. Closing that window means the event
/// stream carrying a binding generation, which is a wider change than this
/// verb.
async fn set_mark(params: SetMarkRequest, state: &Arc<SharedState>) -> Result<Value, RpcError> {
    if let SessionMark::Other(unknown) = &params.mark {
        return Err(RpcError::invalid_params(format!(
            "`{unknown}` is not a session mark"
        )));
    }
    let changed = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(&params.session_id) else {
            return Err(RpcError::unknown_session(&params.session_id));
        };
        if entry.archived_at.is_some() {
            return Err(RpcError::session_archived(
                "an archived session carries no mark; resume it first",
            ));
        }
        let changed = entry.mark != params.mark;
        if changed {
            entry.mark.clone_from(&params.mark);
            crate::transcript::record_mark(state, &params.session_id, &params.mark).await;
        }
        changed
    };
    if changed {
        publish_session_changed(state, &params.session_id).await;
    }
    encode_result(&SetMarkResponse::default())
}

async fn close(params: CloseSessionRequest, state: &Arc<SharedState>) -> Result<Value, RpcError> {
    release(&params.session_id.to_string(), state, Release::Close).await;
    encode_result(&CloseSessionResponse::new())
}

/// ACP's archive frees the session as `session/close` would, so the adapter is
/// sent one or the other, never both.
pub(crate) async fn archive(
    params: ArchiveSessionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.to_string();
    let (adapter, generation, acp_session_id) = adapter_session(&session_id, state).await?;
    if !release(&session_id, state, Release::Archive).await {
        return Err(RpcError::unknown_session(&session_id));
    }
    if let Some(acp_session_id) = acp_session_id {
        send_if_running(
            state,
            &adapter,
            generation,
            DaemonCommand::ArchiveAcpSession { acp_session_id },
        )
        .await;
    }
    encode_result(&ArchiveSessionResponse::new())
}

async fn unarchive(
    params: UnarchiveSessionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.to_string();
    let (adapter, generation, acp_session_id) = adapter_session(&session_id, state).await?;
    reopen(&session_id, state).await?;
    if let Some(acp_session_id) = acp_session_id {
        send_if_running(
            state,
            &adapter,
            generation,
            DaemonCommand::UnarchiveAcpSession { acp_session_id },
        )
        .await;
    }
    encode_result(&UnarchiveSessionResponse::new())
}

async fn adapter_session(
    session_id: &str,
    state: &Arc<SharedState>,
) -> Result<(String, u64, Option<String>), RpcError> {
    let sessions = state.sessions.lock().await;
    let entry = sessions
        .get(session_id)
        .ok_or_else(|| RpcError::unknown_session(session_id))?;
    Ok((
        entry.adapter.clone(),
        entry.generation,
        entry.acp_session_id.clone(),
    ))
}

/// What a release does beyond freeing the agent.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Release {
    /// ACP's close: the adapter is sent `session/close`, and the session stays listed.
    Close,
    /// ACP's archive: the caller tells the adapter, and the session is filed away.
    Archive,
}

/// Closes or archives one session, as `kind` says; false when no such session is there.
async fn release(session_id: &SessionId, state: &Arc<SharedState>, kind: Release) -> bool {
    let params = CloseSessionRequest::new(session_id.clone());
    // Read out and release: the cancel notification travels the turn's own
    // path, which nothing may find the session-list lock held on.
    let (binding, turn) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return false;
        };
        (entry.binding.clone(), entry.turn.clone())
    };

    // Held across the release, in `bind_session`'s order (this lock, then the session list),
    // so a concurrent bind cannot publish a sender after this close observed `None`.
    let _binding = binding.lock().await;
    crate::archive_tool::disarm(state, session_id).await;

    if let Some(turn) = turn.filter(TurnControl::is_running) {
        // Failure is logged rather than returned: the caller asked for the
        // session to be released, and it is about to be.
        if let Err(err) = turn.cancel() {
            tracing::warn!(
                session_id = %params.session_id,
                %err,
                "could not stop the running turn before closing; releasing anyway"
            );
        }
    }

    let released = {
        let mut sessions = state.sessions.lock().await;
        // Re-read rather than reuse: the session-list lock was released for the
        // cancel above, and the session could have gone away over it.
        let Some(entry) = sessions.get_mut(session_id) else {
            return false;
        };
        // Dropping the sender is what ends the task driving the turns, which
        // drops the ACP session with it.
        let released = entry.release_binding();
        let acp_session_id = entry.acp_session_id.clone().filter(|_| released);
        (
            released,
            entry.adapter.clone(),
            entry.generation,
            acp_session_id,
        )
    };
    let (released, adapter, generation, acp_session_id) = released;
    crate::needs_user_tool::clear(state, session_id).await;
    state.extensions.closed(session_id).await;

    if let Some(acp_session_id) = acp_session_id.filter(|_| kind == Release::Close) {
        send_if_running(
            state,
            &adapter,
            generation,
            DaemonCommand::CloseAcpSession { acp_session_id },
        )
        .await;
    }
    if released {
        // The agent never answers a permission once unbound, so the cards are swept as on a cancel.
        state.resolve_pending_asks(session_id);
    }

    let (closed_now, abandoned_calls, transcript) = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return false;
        };
        let closed_now = kind == Release::Archive && entry.archived_at.is_none();
        let abandoned_calls = if released || closed_now {
            entry.async_tasks.abandon()
        } else {
            None
        };
        if closed_now {
            let at = crate::transcript::now_ms();
            entry.archived_at = Some(at);
            // A close is not an adapter exit, so a lost session closes `asleep`
            // (`docs/protocol/session-setup.md` § Closing a session).
            entry.errored = false;
            // Replay unmarks and reads on the `closed` record, so no `marked` or `unread` one is
            // written.
            entry.mark = SessionMark::Unmarked;
            entry.unread_since = None;
            crate::transcript::record_closed(state, session_id, Some(at)).await;
        }
        (closed_now, abandoned_calls, Arc::clone(&entry.transcript))
    };
    crate::air_tasks::settle_abandoned(state, session_id, &transcript, abandoned_calls).await;

    if released {
        state.emit_lifecycle(Lifecycle::SessionClosed {
            session_id: params.session_id.clone().to_string(),
            reason: CloseReason::ClientRequested,
        });
    }
    if closed_now {
        crate::air_suggestions::clear(state, session_id).await;
    }
    if released || closed_now {
        publish_session_changed(state, session_id).await;
        tracing::info!(session_id = %params.session_id, "closed the session at a client's request");
    }
    let state = Arc::clone(state);
    tokio::spawn(async move { crate::worktree_removal::sweep(&state).await });
    true
}

/// To the connection that holds the session's ACP session, else to whichever
/// of the adapter's runs: an asleep session's own connection may be gone.
pub(crate) async fn send_if_running(
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    command: DaemonCommand,
) {
    let own = crate::adapter::sender_for(state, adapter, generation).await;
    let reachable = match own {
        Some(cmd_tx) => Some(cmd_tx),
        None => crate::adapter::running_sender(state, adapter).await,
    };
    if let Some(cmd_tx) = reachable {
        let _ = cmd_tx.send(command);
    }
}

fn an_open_session_runs_in(
    sessions: &HashMap<SessionId, SessionEntry>,
    worktree: &crate::worktree::ManagedWorktree,
) -> bool {
    sessions.values().any(|entry| {
        entry.archived_at.is_none()
            && entry
                .cwd
                .as_deref()
                .is_some_and(|cwd| cwd.starts_with(&worktree.path))
    })
}

/// Clears a session's `archivedAt`, persisting and publishing the change. A
/// session that is not archived is left alone.
async fn reopen(session_id: &str, state: &Arc<SharedState>) -> Result<(), RpcError> {
    reopen_unless(session_id, Revive::Yes, state).await
}

async fn reopen_unless(
    session_id: &str,
    revive: Revive,
    state: &Arc<SharedState>,
) -> Result<(), RpcError> {
    let _no_removal = crate::worktree_removal::hold_off_removal().await;
    let (reopened, worktree) = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return Err(RpcError::unknown_session(session_id));
        };
        if revive == Revive::No && entry.archived_at.is_some() {
            return Err(archived(session_id));
        }
        let reopened = entry.archived_at.take().is_some();
        if reopened {
            crate::transcript::record_closed(state, session_id, None).await;
        }
        let cwd = entry.cwd.clone();
        let worktree = cwd.and_then(|cwd| crate::worktree::holding(&sessions, &cwd));
        (reopened, worktree)
    };
    if reopened {
        if let Some((owner, worktree)) = &worktree
            && crate::worktree::hold(worktree, owner).await == crate::worktree::Hold::Released
        {
            crate::worktree::mark_released(state, owner).await;
        }
        publish_session_changed(state, &session_id.to_string()).await;
    }
    Ok(())
}

async fn resume(params: ResumeSessionRequest, state: &Arc<SharedState>) -> Result<Value, RpcError> {
    let replacement = Replacement {
        system_prompt: params.system_prompt,
        mcp_servers: params.mcp_servers,
        additional_directories: params.additional_directories,
    };
    refuse_unappliable_bind(&params.session_id, &replacement, state).await?;
    reopen(&params.session_id, state).await?;
    keep_for_the_next_bind(&params.session_id, replacement, state).await?;
    take_starting_values(&params.session_id, &params.config_options, state).await;
    let (config_options, available_commands) = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(&params.session_id)
            .map(|entry| {
                (
                    state.answered_options(&params.session_id, entry),
                    entry.available_commands.clone(),
                )
            })
            .unwrap_or_default()
    };
    encode_result(
        &ResumeSessionResponse::new()
            .config_options(config_options)
            .available_commands(available_commands),
    )
}

/// A resume binds nothing, so what it names waits on an unbound session for the bind a prompt
/// makes. A bound session already holds it: `refuse_unappliable_bind` refused anything else.
async fn keep_for_the_next_bind(
    session_id: &str,
    replacement: Replacement,
    state: &Arc<SharedState>,
) -> Result<(), RpcError> {
    let mut sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get_mut(session_id) else {
        return Err(RpcError::unknown_session(session_id));
    };
    if entry.live_prompt_tx().is_some() {
        return Ok(());
    }
    if let Some(system_prompt) = replacement.system_prompt {
        entry.system_prompt = Some(system_prompt);
    }
    entry.client_setup = std::mem::take(&mut entry.client_setup)
        .replaced(replacement.mcp_servers, replacement.additional_directories);
    Ok(())
}

async fn delete(params: DeleteSessionRequest, state: &Arc<SharedState>) -> Result<Value, RpcError> {
    let session_id = params.session_id.to_string();
    let binding = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .map(|entry| entry.binding.clone());
    let Some(binding) = binding else {
        return encode_result(&DeleteSessionResponse::new());
    };
    release(&session_id, state, Release::Close).await;
    // Held through the removal, so a resume racing this delete either finds no
    // row or left a binding released below; `bind_session` takes it first too.
    let _binding = binding.lock().await;
    let removed = {
        let mut sessions = state.sessions.lock().await;
        let removed = sessions.remove(&session_id);
        // Published under the lock, for `publish_session_changed`'s reason: a
        // `session/list` snapshot and its `seq` must agree on this row.
        if removed.is_some() {
            state.push.forget(params.session_id.clone().to_string());
            state.publish(Event::SessionDeleted(SessionDeletedNotification {
                session_id: params.session_id.clone().to_string(),
            }));
        }
        removed
    };
    let Some(mut entry) = removed else {
        return encode_result(&DeleteSessionResponse::new());
    };
    if entry.prompt_tx.take().is_some() {
        if let Some(turn) = entry.turn.take().filter(TurnControl::is_running) {
            let _ = turn.cancel();
        }
        state.resolve_pending_asks(&session_id);
        if let Some(acp_session_id) = entry.acp_session_id.clone() {
            send_if_running(
                state,
                &entry.adapter,
                entry.generation,
                DaemonCommand::CloseAcpSession { acp_session_id },
            )
            .await;
        }
    }
    crate::transcript::remove_session_file(state, &session_id).await;
    state.extensions.deleted(&session_id).await;
    if let Some(worktree) = &entry.worktree {
        crate::checkpoint::forget(&worktree.main_checkout, &session_id).await;
        let in_use = an_open_session_runs_in(&*state.sessions.lock().await, worktree);
        if !in_use {
            crate::worktree::unlock(worktree, &session_id).await;
        }
    }
    if let Some(acp_session_id) = entry.acp_session_id {
        // Started if it is down, so the agent's own copy goes too.
        match crate::adapter::adapter_sender(state, Some(&entry.adapter)).await {
            Ok(cmd_tx) => {
                let _ = cmd_tx.send(DaemonCommand::DeleteAcpSession { acp_session_id });
            }
            Err(error) => tracing::warn!(
                session_id = %params.session_id,
                %error,
                "the agent keeps its copy: its adapter could not be started"
            ),
        }
    }
    tracing::info!(session_id = %params.session_id, "deleted the session at a client's request");
    encode_result(&DeleteSessionResponse::new())
}

/// Sets a session's label.
///
/// Changes one of the agent's own settings, and tells everyone watching.
///
/// The session-list lock is taken **twice, and deliberately not held across the
/// ACP call**. Talking to the agent is a round trip over a pipe to another
/// process: held across it, this lock would block every other client's
/// `list_sessions` on an agent that is thinking, and one wedged adapter would
/// freeze the whole daemon rather than one session. The first hold reads how to
/// speak to this agent; the second folds in what it answered.
///
/// Nothing here gates on turn state. ACP says an option is settable "whether
/// the Agent is idle or actively generating a response", so a daemon that
/// deferred it until a turn ended would silently not apply it to the turn the
/// person was watching when they asked for it.
async fn set_config_option(
    params: SetSessionConfigOptionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.0.to_string();
    let config_id = &*params.config_id.0;
    reopen(&session_id, state).await?;
    let unbound = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        entry
            .config_handle
            .is_none()
            .then(|| entry.transcript.clone())
    };
    if let Some(transcript) = unbound {
        bind_session(&session_id, &transcript, state).await?;
    }

    // Read after the bind, which may have replaced the declared set.
    let (handle, is_legacy_mode, value) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        let Some(handle) = entry.config_handle.clone() else {
            return Err(RpcError::unreachable(format!(
                "session {session_id} has no agent bound to configure"
            )));
        };
        (
            handle,
            entry.config.is_legacy_mode(config_id),
            entry.config.upstream_value(config_id, &params.value),
        )
    };

    let (options, row_moved) = if is_legacy_mode {
        // The older mechanism answers with nothing, so the resulting set is
        // the daemon's own record with the new current value folded into it.
        let Some(mode_id) = config::mode_id(&params.value) else {
            return Err(RpcError::invalid_params(
                "a session mode is chosen from its declared list".to_string(),
            ));
        };
        handle
            .set_mode(mode_id.to_string())
            .await
            .map_err(|err| config_refusal(&err))?;

        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        let before = settings_of(&entry.config);
        entry.config.set_current_mode(mode_id);
        record_config(state, &session_id, &entry.config).await;
        (
            entry.config.presented(),
            before != settings_of(&entry.config),
        )
    } else {
        // The reply is the whole option set, since setting one option can move another,
        // so it replaces the record rather than patching one field.
        let declared = handle
            .set_config_option(config_id.to_string(), config::acp_value(&value))
            .await
            .map_err(|err| config_refusal(&err))?;

        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        let before = settings_of(&entry.config);
        let restated = entry.config.restated(&declared);
        entry.config.replace(restated);
        record_config(state, &session_id, &entry.config).await;
        (
            entry.config.presented(),
            before != settings_of(&entry.config),
        )
    };

    if row_moved {
        publish_session_changed(state, &session_id).await;
    }

    encode_result(&SetSessionConfigOptionResponse::new(options))
}

/// Only a closed connection is unavailable: the agent's error code cannot say
/// so, since agents on ACP's TypeScript SDK refuse with `-32603`.
fn config_refusal(error: &agent_client_protocol::Error) -> RpcError {
    if no_agent_answered(error) {
        return RpcError::unreachable(error.to_string());
    }
    if error.code == agent_client_protocol::ErrorCode::AUTH_REQUIRED {
        return RpcError::new(uniji_protocol::error_code::AUTH_REQUIRED, error.to_string());
    }
    RpcError::option_refused(error.to_string(), Some(&error.message))
}

/// The SDK's own failures for a request no agent answered, which carry no
/// marker: their text is matched, from agent-client-protocol 5.0.0's
/// `SentRequest::block_task` and `subscribe` (`jsonrpc.rs`).
const UNANSWERED: [&str; 2] = ["` never received: ", NEVER_SENT];
const NEVER_SENT: &str = "`: connection is no longer running";

pub(crate) fn no_agent_answered(error: &agent_client_protocol::Error) -> bool {
    agent_client_protocol::is_incoming_transport_closed(error)
        || agent_client_protocol::is_connection_terminated(error)
        || failed_locally(error)
}

fn failed_locally(error: &agent_client_protocol::Error) -> bool {
    UNANSWERED.iter().any(|text| fails_saying(error, text))
}

fn never_sent(error: &agent_client_protocol::Error) -> bool {
    fails_saying(error, NEVER_SENT)
}

fn fails_saying(error: &agent_client_protocol::Error, text: &str) -> bool {
    error.code == agent_client_protocol::ErrorCode::INTERNAL_ERROR
        && error
            .data
            .as_ref()
            .and_then(Value::as_str)
            .is_some_and(|data| data.contains(text))
}

/// The only way a label changes in core: nothing here derives one from what the
/// session contains. Naming a session is manual in core.
///
/// The session-list lock is held across the persist rather than only across the
/// memory write, which is [`record_entry`]'s own discipline for the same
/// reason: release it in between and two concurrent renames can reach memory in
/// one order and the file in the other, leaving a restart contradicting the
/// daemon that is running. Deadlock-free because [`record_rename`] takes no
/// transcript mutex and only appends.
///
/// [`record_entry`]: crate::transcript::record_entry
fn checked_title(title: &str) -> Result<String, RpcError> {
    let label = title.trim();
    if label.is_empty() {
        return Err(RpcError::title_empty());
    }
    // Characters, not bytes: a byte cap would refuse a shorter label in another script.
    if label.chars().count() > LABEL_LIMIT {
        return Err(RpcError::title_too_long(LABEL_LIMIT));
    }
    Ok(label.to_string())
}

async fn rename(
    params: SetSessionTitleRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.to_string();
    let label = checked_title(&params.title)?;
    let generated = uniji_protocol::session::is_generated_title(&params);

    {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        if generated && entry.label_origin == LabelOrigin::Renamed {
            return encode_result(&SetSessionTitleResponse::new(entry.label.clone()));
        }
        // `label_n` stays: freeing it would let `next_label` mint the label this one still shows.
        entry.label.clone_from(&label);
        if generated {
            entry.label_origin = LabelOrigin::Generated;
            crate::transcript::record_generated(state, &session_id, &label).await;
        } else {
            entry.label_origin = LabelOrigin::Renamed;
            record_rename(state, &session_id, &label).await;
        }
    }

    // Sent after the session-list lock drops, as every other emitter on this
    // daemon does: a broadcast has no reason to hold it.
    publish_session_changed(state, &session_id).await;

    encode_result(&SetSessionTitleResponse::new(label))
}

const STILL_FINISHING: &str = "this session's last turn is still finishing on an adapter host \
                               this daemon cannot attach to; prompt again once it ends";

/// Binds a restored session whose adapter outlived the previous daemon.
pub(crate) async fn bind_held(
    state: &Arc<SharedState>,
    session_id: &str,
    inherited_turn: Option<crate::state::InheritedTurn>,
) -> Result<(), RpcError> {
    let transcript = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return Err(RpcError::unknown_session(session_id));
        };
        entry.transcript.clone()
    };
    bind_session_inheriting(
        session_id,
        &transcript,
        state,
        inherited_turn,
        Replacement::default(),
    )
    .await
    .map(|_| ())
}

/// Binds a fresh ACP session to an existing Uniji session, on the adapter the
/// session was created against.
async fn bind_session(
    session_id: &str,
    transcript: &Arc<Transcript>,
    state: &Arc<SharedState>,
) -> Result<PromptTx, RpcError> {
    bind_session_inheriting(session_id, transcript, state, None, Replacement::default()).await
}

async fn bind_session_inheriting(
    session_id: &str,
    transcript: &Arc<Transcript>,
    state: &Arc<SharedState>,
    inherited_turn: Option<crate::state::InheritedTurn>,
    replacement: Replacement,
) -> Result<PromptTx, RpcError> {
    let (adapter, binding, acp_session_id, cwd, worktree) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return Err(RpcError::unknown_session(session_id));
        };
        (
            entry.adapter.clone(),
            entry.binding.clone(),
            entry.acp_session_id.clone(),
            entry.cwd.clone(),
            entry.worktree.clone(),
        )
    };

    // One bind at a time per session: two clients prompting an unbound session would otherwise
    // each start an ACP session streaming into one transcript.
    let _binding = binding.lock().await;
    let (already_bound, closed, held, offer, held_setup, setup_offer) = {
        let sessions = state.sessions.lock().await;
        let entry = sessions.get(session_id);
        (
            entry.and_then(SessionEntry::live_prompt_tx),
            entry.is_some_and(|entry| entry.archived_at.is_some()),
            entry.and_then(|entry| entry.system_prompt.clone()),
            entry.and_then(|entry| entry.system_prompt_offer.clone()),
            entry
                .map(|entry| entry.client_setup.clone())
                .unwrap_or_default(),
            entry.map(|entry| entry.setup_offer).unwrap_or_default(),
        )
    };
    // A close that landed between the caller's reopen and this lock wins.
    if closed {
        return Err(RpcError::unreachable(format!(
            "session {session_id} was closed"
        )));
    }
    if let Some(prompt_tx) = already_bound {
        keeps_bound_system_prompt(
            replacement.system_prompt.as_deref(),
            held.as_deref(),
            offer.as_ref(),
        )?;
        keeps_bound_setup(&replacement, &held_setup, setup_offer)?;
        return Ok(prompt_tx);
    }
    if worktree.is_none() {
        crate::worktree::restore_shared(state, session_id)
            .await
            .map_err(|error| RpcError::unreachable(error.to_string()))?;
    }
    if state.drains.holds(session_id) {
        return Err(RpcError::unreachable(STILL_FINISHING));
    }

    // An adapter no longer declared is refused, never swapped for another vendor. Both
    // `AdapterError` kinds are `agent_unavailable`: the caller named no adapter of its own.
    let cmd_tx = adapter_sender(state, Some(&adapter))
        .await
        .map_err(|err| err.unavailable())?;

    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    if cmd_tx
        .send(DaemonCommand::ResumeSession {
            session_id: session_id.to_string(),
            acp_session_id,
            cwd,
            worktree,
            transcript: transcript.clone(),
            inherited_turn,
            system_prompt: replacement.system_prompt.or(held),
            setup: held_setup.replaced(replacement.mcp_servers, replacement.additional_directories),
            reply: reply_tx,
        })
        .is_err()
    {
        return Err(RpcError::unreachable("adapter connection is not running"));
    }
    match reply_rx.await {
        Ok(Ok(prompt_tx)) => Ok(prompt_tx),
        Ok(Err(refused)) => Err(refused),
        Err(_) => Err(RpcError::unreachable(
            "adapter connection dropped the reply",
        )),
    }
}

/// `_meta` carries nothing a server may act on, so it tells no two prompts apart.
fn same_instructions(held: &SystemPrompt, asked: &SystemPrompt) -> bool {
    held.mode == asked.mode && held.content == asked.content
}

/// What a `session/resume` names to replace a session's own; `None` keeps it.
#[derive(Default)]
struct Replacement {
    system_prompt: Option<Box<SystemPrompt>>,
    mcp_servers: Option<Vec<McpServer>>,
    additional_directories: Option<Vec<PathBuf>>,
}

impl Replacement {
    fn names_setup(&self) -> bool {
        self.mcp_servers.is_some() || self.additional_directories.is_some()
    }
}

/// Asked before `reopen`, so a refused resume leaves an archived session archived.
async fn refuse_unappliable_bind(
    session_id: &str,
    replacement: &Replacement,
    state: &Arc<SharedState>,
) -> Result<(), RpcError> {
    if replacement.system_prompt.is_none() && !replacement.names_setup() {
        return Ok(());
    }
    let prompt = replacement.system_prompt.as_deref();
    let (adapter, acp_session_id, bound, held, offer, held_setup, setup_offer) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return Err(RpcError::unknown_session(session_id));
        };
        (
            entry.adapter.clone(),
            entry.acp_session_id.clone(),
            entry.live_prompt_tx().is_some(),
            entry.system_prompt.clone(),
            entry.system_prompt_offer.clone(),
            entry.client_setup.clone(),
            entry.setup_offer,
        )
    };
    if bound {
        keeps_bound_system_prompt(prompt, held.as_deref(), offer.as_ref())?;
        return keeps_bound_setup(replacement, &held_setup, setup_offer);
    }
    let cmd_tx = adapter_sender(state, Some(&adapter))
        .await
        .map_err(|err| err.unavailable())?;
    let (reply, replied) = tokio::sync::oneshot::channel();
    cmd_tx
        .send(DaemonCommand::BindOffer {
            acp_session_id,
            reply,
        })
        .map_err(|_| RpcError::unreachable("adapter connection is not running"))?;
    let (offered, setup_offered, held_by_host) = replied
        .await
        .map_err(|_| RpcError::unreachable("adapter connection dropped the reply"))?;
    if held_by_host {
        return Err(match prompt {
            Some(_) => crate::acp::outlived_its_daemon(),
            None => setup_outlived_its_daemon(replacement),
        });
    }
    if prompt.is_some() {
        check_system_prompt(prompt, offered.as_ref())?;
    }
    let (own, unbound) = state.extensions.session_servers(setup_offered.http);
    let checked = held_setup
        .replaced(
            replacement.mcp_servers.clone(),
            replacement.additional_directories.clone(),
        )
        .check(setup_offered, &own);
    drop(unbound);
    checked
}

/// A restored session holds no client servers or roots, so naming any for a
/// host's held session asks its agent for what only a rebind can give.
fn setup_outlived_its_daemon(replacement: &Replacement) -> RpcError {
    RpcError::session_setup_bound(if replacement.mcp_servers.is_some() {
        "mcpServers"
    } else {
        "additionalDirectories"
    })
}

/// A bound agent keeps the servers and roots it was bound with.
fn keeps_bound_setup(
    replacement: &Replacement,
    held: &ClientSetup,
    offer: SetupOffer,
) -> Result<(), RpcError> {
    if !replacement.names_setup() {
        return Ok(());
    }
    let wanted = held.clone().replaced(
        replacement.mcp_servers.clone(),
        replacement.additional_directories.clone(),
    );
    wanted.check(offer, &[])?;
    if wanted.mcp_servers != held.mcp_servers {
        return Err(RpcError::session_setup_bound("mcpServers"));
    }
    if wanted.additional_directories != held.additional_directories {
        return Err(RpcError::session_setup_bound("additionalDirectories"));
    }
    Ok(())
}

/// A bound agent cannot take another `systemPrompt` without a rebind.
fn keeps_bound_system_prompt(
    replacement: Option<&SystemPrompt>,
    held: Option<&SystemPrompt>,
    offer: Option<&SessionSystemPromptCapabilities>,
) -> Result<(), RpcError> {
    let Some(replacement) = replacement else {
        return Ok(());
    };
    check_system_prompt(Some(replacement), offer)?;
    if held.is_some_and(|held| same_instructions(held, replacement)) {
        return Ok(());
    }
    Err(RpcError::system_prompt_bound(
        "the session's agent is bound with another systemPrompt; close the session to bind one with this",
    ))
}

fn decode_params<T: serde::de::DeserializeOwned>(params: Value) -> Result<T, RpcError> {
    serde_json::from_value(params).map_err(|err| RpcError::invalid_params(err.to_string()))
}

/// Like [`decode_params`], but an absent `params` decodes as the default. Only
/// for verbs whose every field is optional — otherwise a caller omitting
/// required params would get a confusing default instead of `-32602`.
fn decode_optional_params<T: serde::de::DeserializeOwned + Default>(
    params: Value,
) -> Result<T, RpcError> {
    if params.is_null() {
        return Ok(T::default());
    }
    decode_params(params)
}

pub(crate) fn encode_result<T: serde::Serialize>(result: &T) -> Result<Value, RpcError> {
    serde_json::to_value(result).map_err(|err| RpcError::internal_error(err.to_string()))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use uniji_protocol::initialize::AgentCapabilitiesExt;
    use uniji_protocol::initialize::{CapabilitiesExt, InitializeRequest};

    use serde_json::json;

    use tokio::sync::Mutex;
    use uniji_protocol::entry::TranscriptEntry;

    use super::*;
    use crate::transcript::record_entry;
    use crate::turn_end::clear_last_error;
    use uniji_protocol::entry::v2;

    use crate::permission::{AskScope, RequestedPermission};
    use crate::pre_acp::text_chunk;
    use crate::proxy::TraceLog;
    use crate::testing::{
        PermissionLog, StubProposal, agent_text, asking_stub_runner, erroring_stub_runner, harness,
        harness_at, named_failing_runner, said, stub_runner, user_text,
    };
    use uniji_protocol::{RequestId, ResponsePayload, error_code, prompt::PromptRequestExt};

    fn test_state() -> Arc<SharedState> {
        let (state, _events) = harness(vec![(
            "stub".to_string(),
            stub_runner(
                "stub-session",
                None,
                TraceLog::new(),
                Arc::new(AtomicUsize::new(0)),
            ),
        )]);
        state
    }

    /// What the delivery task would make of this connection's state.
    ///
    /// Asked of the snapshot rather than of `Promoted`, because the snapshot
    /// is what production consults — a convenience wrapper on `Promoted`
    /// would be a second reading of the filter, testable and unused.
    fn delivered_to(connection: &Promoted, event: &SequencedEvent) -> bool {
        Delivering::of(Some(connection)).wants(event)
    }

    fn activate(connection: &mut Promoted, session_id: &str) {
        connection
            .delivery
            .answered(&SetUpVerb::Resumed(session_id.to_owned()), Some(&json!({})));
    }

    fn request(id: i64, method: &str, params: Value) -> String {
        serde_json::to_string(&Envelope::request(id, method, params)).expect("serializes")
    }

    /// These tests drive the dispatcher without a socket, and every one of them
    /// is about a *session* verb — so they get a detached connection rather than
    /// each minting one.
    ///
    /// Shadows [`super::handle_line`] deliberately: an item beats a glob import,
    /// so the calls below read as they did before the connection existed.
    async fn handle_line(
        line: &str,
        promoted: &mut Option<Promoted>,
        state: &Arc<SharedState>,
    ) -> Handled {
        let (notices_tx, _notices_rx) = mpsc::unbounded_channel();
        let connection = Connection {
            presence: state.push.connection(),
            device: None,
            lease: ConnectionLease::new(state.clone()),
            notices_tx,
            replays_tx: mpsc::unbounded_channel().0,
            pauses_tx: mpsc::unbounded_channel().0,
            snapshot_hold: SnapshotHold::none(),
            reply_order: ReplyOrder::new().0,
            queued: QueuedPrompts::default(),
            activity_tx: tokio::sync::watch::channel(ActiveSessions::default()).0,
            asked: AskedQuestions::default(),
        };
        super::handle_line(line, promoted, &connection, state).await
    }

    /// The same shadowing, one layer down, for the tests that skip the envelope; it settles the
    /// sessions active on the connection as `answer_line` does.
    async fn dispatch(
        method_name: &str,
        params: Value,
        promoted: &mut Option<Promoted>,
        state: &Arc<SharedState>,
    ) -> Result<Value, RpcError> {
        let (notices_tx, _notices_rx) = mpsc::unbounded_channel();
        let connection = Connection {
            presence: state.push.connection(),
            device: None,
            lease: ConnectionLease::new(state.clone()),
            notices_tx,
            replays_tx: mpsc::unbounded_channel().0,
            pauses_tx: mpsc::unbounded_channel().0,
            snapshot_hold: SnapshotHold::none(),
            reply_order: ReplyOrder::new().0,
            queued: QueuedPrompts::default(),
            activity_tx: tokio::sync::watch::channel(ActiveSessions::default()).0,
            asked: AskedQuestions::default(),
        };
        let verb = SetUpVerb::of(method_name, &params);
        let answered =
            match super::dispatch(method_name, params, promoted, &connection, state).await {
                Ok(Dispatched::Answered(result)) => Ok(result),
                Ok(Dispatched::Followed(reply)) => Ok(reply.result),
                Ok(Dispatched::Deferred { held, .. }) => held.await,
                Err(refused) => Err(refused),
            };
        if let (Some(promoted), Some(verb)) = (promoted.as_mut(), &verb) {
            promoted.delivery.answered(verb, answered.as_ref().ok());
        }
        answered
    }

    fn error_of(envelope: &Envelope) -> &RpcError {
        match envelope {
            Envelope::Response {
                payload: ResponsePayload::Error(error),
                ..
            } => error,
            other => panic!("expected an error response, got {other:?}"),
        }
    }

    fn is_result(envelope: &Envelope) -> bool {
        matches!(
            envelope,
            Envelope::Response {
                payload: ResponsePayload::Result(_),
                ..
            }
        )
    }

    fn initialize_params(profile: Profile) -> Value {
        serde_json::to_value(crate::wire::initialize_as(
            uniji_protocol::initialize::Implementation::new("uniji-test", "0.0.0"),
            profile,
        ))
        .expect("serializes")
    }

    async fn initialize(promoted: &mut Option<Promoted>, state: &Arc<SharedState>) {
        initialize_as(Profile::Client, promoted, state).await;
    }

    async fn initialize_as(
        profile: Profile,
        promoted: &mut Option<Promoted>,
        state: &Arc<SharedState>,
    ) {
        let params = initialize_params(profile);
        handle_line(&request(1, method::INITIALIZE, params), promoted, state).await;
    }

    fn result_of(envelope: &Envelope) -> &Value {
        match envelope {
            Envelope::Response {
                payload: uniji_protocol::ResponsePayload::Result(result),
                ..
            } => result,
            other => panic!("expected a result response, got {other:?}"),
        }
    }

    async fn initialize_result_from(state: &Arc<SharedState>) -> InitializeResponse {
        let mut promoted = None;
        let result = dispatch(
            method::INITIALIZE,
            initialize_params(Profile::Client),
            &mut promoted,
            state,
        )
        .await
        .expect("the handshake succeeds");
        serde_json::from_value(result).expect("an initialize result")
    }

    async fn initialize_result_for_test() -> InitializeResponse {
        let (state, _events) = crate::testing::harness(vec![(
            "claude".to_string(),
            crate::testing::failing_runner(),
        )]);
        initialize_result_from(&state).await
    }

    #[tokio::test]
    async fn the_handshake_info_carries_the_daemons_release() {
        let (state, _events) = crate::testing::harness(vec![(
            "claude".to_string(),
            crate::testing::failing_runner(),
        )]);
        let result = initialize_result_from(&state).await;
        assert_eq!(result.info.version, state.product_version.to_string());
    }

    #[tokio::test]
    async fn a_method_nobody_defines_is_unknown_to_the_trusted_profile() {
        let state = test_state();
        let mut promoted = None;
        initialize_as(Profile::Trusted, &mut promoted, &state).await;

        let response = handle_line(
            &request(2, "_sh.uniji/not/a/method", json!({})),
            &mut promoted,
            &state,
        )
        .await
        .expect("answered");

        assert_eq!(error_of(&response).code, error_code::METHOD_NOT_FOUND);
    }

    #[tokio::test]
    async fn the_trusted_profile_is_granted_adapter_list() {
        let state = test_state();
        let mut promoted = None;
        initialize_as(Profile::Trusted, &mut promoted, &state).await;

        let response = handle_line(
            &request(2, method::LIST_AGENTS, json!(null)),
            &mut promoted,
            &state,
        )
        .await
        .expect("answered");

        assert!(result_of(&response).get("agents").is_some());
    }

    async fn presence_from(profile: Profile, state: &Arc<SharedState>) -> bool {
        let mut promoted = None;
        initialize_as(profile, &mut promoted, state).await;
        let (notices_tx, _notices_rx) = mpsc::unbounded_channel();
        let connection = Connection {
            presence: state.push.connection(),
            device: None,
            lease: ConnectionLease::new(state.clone()),
            notices_tx,
            replays_tx: mpsc::unbounded_channel().0,
            pauses_tx: mpsc::unbounded_channel().0,
            snapshot_hold: SnapshotHold::none(),
            reply_order: ReplyOrder::new().0,
            queued: QueuedPrompts::default(),
            activity_tx: tokio::sync::watch::channel(ActiveSessions::default()).0,
            asked: AskedQuestions::default(),
        };
        super::receive_notification(
            notification::CLIENT_PRESENCE,
            Some(&json!({"visible": true, "sinceActivity": 0})),
            promoted.as_ref(),
            &connection,
            state,
        );
        state.push.anyone_present()
    }

    #[tokio::test]
    async fn a_trusted_profiles_client_presence_is_dropped() {
        let state = test_state();
        assert!(!presence_from(Profile::Trusted, &state).await);
        assert!(presence_from(Profile::Client, &state).await);
    }

    #[tokio::test]
    async fn the_trusted_profile_is_not_granted_close() {
        let state = test_state();
        let mut promoted = None;
        initialize_as(Profile::Trusted, &mut promoted, &state).await;

        let response = handle_line(
            &request(2, method::CLOSE, json!({"sessionId": "abc"})),
            &mut promoted,
            &state,
        )
        .await
        .expect("answered");

        assert_eq!(error_of(&response).code, error_code::METHOD_NOT_GRANTED);
        assert_ne!(error_of(&response).code, error_code::METHOD_NOT_FOUND);
        // Refused on the profile, before the session list is consulted.
        assert_ne!(error_of(&response).code, error_code::RESOURCE_NOT_FOUND);
    }

    #[tokio::test]
    async fn the_trusted_profile_is_not_granted_delete() {
        let state = test_state();
        let mut promoted = None;
        initialize_as(Profile::Trusted, &mut promoted, &state).await;

        let response = handle_line(
            &request(2, method::DELETE, json!({"sessionId": "abc"})),
            &mut promoted,
            &state,
        )
        .await
        .expect("answered");

        assert_eq!(error_of(&response).code, error_code::METHOD_NOT_GRANTED);
    }

    #[tokio::test]
    async fn the_trusted_profile_is_not_granted_set_mark() {
        let state = test_state();
        let mut promoted = None;
        initialize_as(Profile::Trusted, &mut promoted, &state).await;

        let response = handle_line(
            &request(
                2,
                method::SET_MARK,
                json!({"sessionId": "abc", "mark": "pinned"}),
            ),
            &mut promoted,
            &state,
        )
        .await
        .expect("answered");

        assert_eq!(error_of(&response).code, error_code::METHOD_NOT_GRANTED);
    }

    #[tokio::test]
    async fn the_trusted_profile_is_not_granted_mark_read() {
        let state = test_state();
        let mut promoted = None;
        initialize_as(Profile::Trusted, &mut promoted, &state).await;

        let response = handle_line(
            &request(2, method::MARK_READ, json!({"sessionId": "abc"})),
            &mut promoted,
            &state,
        )
        .await
        .expect("answered");

        assert_eq!(error_of(&response).code, error_code::METHOD_NOT_GRANTED);
    }

    /// And the other half: a `client` reaches the session list, so the refusal
    /// above is about the profile rather than about the verb being unreachable.
    #[tokio::test]
    async fn a_client_profile_is_granted_close_and_an_unknown_session_is_answered() {
        let state = test_state();
        let mut promoted = None;
        initialize_as(Profile::Client, &mut promoted, &state).await;

        let response = handle_line(
            &request(2, method::CLOSE, json!({"sessionId": "abc"})),
            &mut promoted,
            &state,
        )
        .await
        .expect("answered");

        assert_eq!(result_of(&response), &json!({}));
    }

    #[tokio::test]
    async fn a_verb_before_initialize_is_rejected_and_does_not_promote() {
        let state = test_state();
        let mut promoted = None;

        let response = handle_line(
            &request(1, method::LIST_SESSIONS, Value::Null),
            &mut promoted,
            &state,
        )
        .await
        .expect("a request is answered");

        assert_eq!(
            error_of(&response),
            &RpcError::initialize_required(method::LIST_SESSIONS)
        );
        assert!(
            promoted.is_none(),
            "a rejected verb must not promote the connection"
        );
    }

    #[tokio::test]
    async fn an_unknown_method_before_initialize_reports_the_handshake_not_the_method() {
        let state = test_state();
        let mut promoted = None;

        let response = handle_line(&request(1, "subscribe", Value::Null), &mut promoted, &state)
            .await
            .expect("a request is answered");

        assert_eq!(
            error_of(&response),
            &RpcError::initialize_required("subscribe")
        );
    }

    #[tokio::test]
    async fn an_acp_initialize_is_answered_as_acp_and_promotes_a_client() {
        let state = test_state();
        let mut promoted = None;
        let params = json!({
            "protocolVersion": 2,
            "info": {"name": "zed", "version": "0.200.0"},
            "capabilities": {"elicitation": {"form": {}}},
        });

        let response = handle_line(
            &request(1, method::INITIALIZE, params),
            &mut promoted,
            &state,
        )
        .await
        .expect("initialize is answered");

        let result: uniji_protocol::entry::v2::InitializeResponse =
            serde_json::from_value(result_of(&response).clone())
                .expect("an ACP client decodes the result");
        assert_eq!(
            result.protocol_version,
            uniji_protocol::initialize::ACP_PROTOCOL_VERSION
        );
        assert_eq!(result.info.name, "uniji-daemon");
        assert!(result.capabilities.session.is_some());
        assert_eq!(
            promoted.as_ref().map(|connection| connection.profile),
            Some(Profile::Client)
        );
        let listed = handle_line(
            &request(2, method::LIST_SESSIONS, Value::Null),
            &mut promoted,
            &state,
        )
        .await
        .expect("a request is answered");
        assert!(is_result(&listed), "got {listed:?}");
    }

    #[tokio::test]
    async fn the_trusted_profile_completes_the_handshake_and_gains_the_granted_verbs() {
        let state = test_state();
        let mut promoted = None;

        let response = handle_line(
            &request(1, method::INITIALIZE, initialize_params(Profile::Trusted)),
            &mut promoted,
            &state,
        )
        .await
        .expect("initialize is answered");

        let result: InitializeResponse =
            serde_json::from_value(result_of(&response).clone()).expect("decodes");
        let uniji = result.uniji().expect("Uniji's members");
        assert_eq!(
            result_of(&response)["_meta"]["sh.uniji/initialize"].get("profile"),
            None,
            "the profile is not echoed"
        );
        assert_eq!(
            uniji.version,
            uniji_protocol::initialize::protocol_version()
        );
        assert!(promoted.is_some());

        let response = handle_line(
            &request(3, method::LIST_SESSIONS, Value::Null),
            &mut promoted,
            &state,
        )
        .await
        .expect("a request is answered");
        assert!(
            is_result(&response),
            "the trusted profile is granted session/list, got {response:?}"
        );
    }

    #[tokio::test]
    async fn a_different_version_is_refused() {
        let state = test_state();
        let mut promoted = None;

        let mut params = InitializeRequest::uniji_client(
            uniji_protocol::initialize::Implementation::new("uniji-test", "0.0.0"),
        );
        uniji_protocol::meta::put(
            &mut params.meta,
            uniji_protocol::meta::key::INITIALIZE,
            &uniji_protocol::initialize::InitializeRequestMeta {
                version: Some(uniji_protocol::initialize::protocol_version().next_break()),
            },
        );
        let response = handle_line(
            &request(
                1,
                method::INITIALIZE,
                serde_json::to_value(params).expect("serializes"),
            ),
            &mut promoted,
            &state,
        )
        .await
        .expect("initialize is answered");

        assert_eq!(
            error_of(&response).code,
            error_code::UNSUPPORTED_PROTOCOL_VERSION
        );
        assert!(promoted.is_none(), "a refused initialize must not promote");
    }

    #[tokio::test]
    async fn a_repeated_initialize_replaces_the_previous_until_another_request() {
        let state = test_state();
        let mut promoted = None;
        initialize(&mut promoted, &state).await;

        initialize_as(Profile::Trusted, &mut promoted, &state).await;
        let refused = handle_line(
            &request(3, method::INITIALIZE, json!({"protocolVersion": 1})),
            &mut promoted,
            &state,
        )
        .await
        .expect("initialize is answered");

        assert_eq!(error_of(&refused).code, error_code::UNSUPPORTED_ACP_VERSION);
        let profile = promoted.as_ref().map(|peer| peer.profile);
        assert_eq!(profile, Some(Profile::Trusted));

        handle_line(&request(4, "hello", json!({})), &mut promoted, &state).await;
        let late = handle_line(
            &request(5, method::INITIALIZE, initialize_params(Profile::Client)),
            &mut promoted,
            &state,
        )
        .await
        .expect("initialize is answered");

        assert_eq!(error_of(&late), &RpcError::already_initialized());
    }

    #[tokio::test]
    async fn a_resume_refused_for_its_replay_still_counts_as_a_request() {
        let state = test_state();
        let mut promoted = None;
        initialize(&mut promoted, &state).await;
        let params = json!({"sessionId": "s1", "replayFrom": {"type": "entry"}});
        let refused = handle_line(&request(2, method::RESUME, params), &mut promoted, &state)
            .await
            .expect("the resume is answered");
        assert_eq!(error_of(&refused).code, error_code::INVALID_PARAMS);

        let late = handle_line(
            &request(3, method::INITIALIZE, initialize_params(Profile::Client)),
            &mut promoted,
            &state,
        )
        .await
        .expect("initialize is answered");

        assert_eq!(error_of(&late), &RpcError::already_initialized());
    }

    #[tokio::test]
    async fn hello_is_an_unknown_method() {
        let state = test_state();
        let mut promoted = None;
        initialize(&mut promoted, &state).await;

        let response = handle_line(&request(2, "hello", json!({})), &mut promoted, &state)
            .await
            .expect("a request is answered");

        assert_eq!(error_of(&response).code, error_code::METHOD_NOT_FOUND);
    }

    #[tokio::test]
    async fn an_upload_for_a_session_the_daemon_lacks_is_refused() {
        let state = test_state();
        let mut promoted = None;
        initialize(&mut promoted, &state).await;

        let params = json!({"sessionId": "x", "name": "a", "mimeType": "text/plain", "data": ""});
        let response = handle_line(
            &request(2, method::FILE_UPLOAD, params),
            &mut promoted,
            &state,
        )
        .await
        .expect("a request is answered");

        assert_eq!(error_of(&response), &RpcError::unknown_session("x"));
    }

    #[tokio::test]
    async fn an_unknown_method_after_initialize_is_method_not_found() {
        let state = test_state();
        let mut promoted = None;
        initialize(&mut promoted, &state).await;

        // A name nothing will plausibly claim later.
        let response = handle_line(
            &request(2, "no_such_verb", Value::Null),
            &mut promoted,
            &state,
        )
        .await
        .expect("a request is answered");

        assert_eq!(error_of(&response).code, error_code::METHOD_NOT_FOUND);
    }

    #[tokio::test]
    async fn a_malformed_line_is_answered_not_dropped() {
        let state = test_state();
        let mut promoted = None;

        let response = handle_line("{not json", &mut promoted, &state)
            .await
            .expect("a malformed line is answered");

        assert_eq!(error_of(&response).code, error_code::PARSE_ERROR);
        assert!(matches!(response, Envelope::Response { id: None, .. }));
    }

    #[tokio::test]
    async fn valid_json_that_is_not_an_envelope_is_an_invalid_request_not_a_parse_error() {
        let state = test_state();
        let mut promoted = None;

        // Parses as JSON, but is none of the three envelope shapes.
        let response = handle_line(r#"{"jsonrpc":"2.0","id":1}"#, &mut promoted, &state)
            .await
            .expect("answered");

        assert_eq!(error_of(&response).code, error_code::INVALID_REQUEST);
    }

    #[tokio::test]
    async fn a_foreign_jsonrpc_version_is_an_invalid_request() {
        let state = test_state();
        let mut promoted = None;

        let response = handle_line(
            r#"{"jsonrpc":"1.0","id":1,"method":"hello"}"#,
            &mut promoted,
            &state,
        )
        .await
        .expect("answered");

        assert_eq!(error_of(&response).code, error_code::INVALID_REQUEST);
    }

    /// The compatibility contract the adapter work established, carried onto
    /// the envelope: a client predating named adapters calls `new_session`
    /// with no params at all, and still gets the default adapter.
    #[tokio::test]
    async fn a_bare_new_session_still_routes_to_the_default_adapter() {
        let state = test_state();
        let mut promoted = None;
        initialize(&mut promoted, &state).await;

        let line = serde_json::to_string(&Envelope::Request {
            id: RequestId::Number(2),
            method: method::NEW_SESSION.to_string(),
            params: None,
        })
        .expect("serializes");

        let response = handle_line(&line, &mut promoted, &state)
            .await
            .expect("answered");
        assert!(
            is_result(&response),
            "a params-less new_session must succeed, got {response:?}"
        );
    }

    /// The prompt path is the one live call site `record_entry`'s signature
    /// change touched outside the `transcript` module itself: a user's prompt has to
    /// land in the transcript as a `message` body with `role: user`, not
    /// silently vanish because the call site still built the old shape.
    #[tokio::test]
    async fn a_prompt_lands_in_the_transcript_as_a_user_message() {
        let state = test_state();
        let mut promoted = None;
        initialize(&mut promoted, &state).await;

        let created = dispatch(
            method::NEW_SESSION,
            json!({"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}),
            &mut promoted,
            &state,
        )
        .await
        .expect("a new session is created");
        let created: NewSessionResponse =
            serde_json::from_value(created).expect("a session_created result");

        dispatch(
            method::PROMPT,
            json!({
                "sessionId": created.session_id,
                "prompt": [{"type": "text", "text": "hello there"}],
            }),
            &mut promoted,
            &state,
        )
        .await
        .expect("the prompt is accepted");

        let sessions = state.sessions.lock().await;
        let entry = sessions
            .get(&*created.session_id.0)
            .expect("the session is in the session list");
        let transcript = entry.transcript.lock().await;
        assert_eq!(
            transcript.iter().find_map(said),
            Some(("user_message", "hello there".to_string())),
            "the prompt must be recorded as a user message, not dropped"
        );
    }

    #[tokio::test]
    async fn a_prompt_records_its_blocks_in_one_user_message() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let sessions_dir = dir.path().join("sessions");
        let (state, _events) = harness_at(sessions_dir.clone(), stub_adapter());
        let mut promoted = None;
        initialize(&mut promoted, &state).await;
        let created = dispatch(
            method::NEW_SESSION,
            json!({"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}),
            &mut promoted,
            &state,
        )
        .await
        .expect("a new session is created");
        let created: NewSessionResponse =
            serde_json::from_value(created).expect("a session_created result");

        dispatch(
            method::PROMPT,
            json!({
                "sessionId": created.session_id,
                "prompt": [
                    {"type": "text", "text": "what is in"},
                    {"type": "image", "data": "AAAA", "mimeType": "image/png"},
                    {"type": "resource_link", "name": "a.rs", "uri": "file:///tmp/a.rs"},
                    {"type": "text", "text": "this file?"}
                ],
            }),
            &mut promoted,
            &state,
        )
        .await
        .expect("the prompt is accepted");

        let sessions = state.sessions.lock().await;
        let entry = sessions
            .get(&*created.session_id.0)
            .expect("the session is in the session list");
        let transcript = entry.transcript.lock().await;
        assert_eq!(
            transcript
                .iter()
                .filter(|entry| matches!(said(entry), Some(("user_message", _))))
                .count(),
            1,
            "{transcript:?}"
        );
        let id = transcript[0].id;
        let body = serde_json::to_value(&transcript[0].body).expect("serialises");
        let image_uri = body["content"][1]["uri"].as_str().unwrap_or_default();
        let media_id = uniji_protocol::prompt::media_id(image_uri)
            .unwrap_or_else(|| panic!("the image is linked into the media scheme: {body}"))
            .to_string();
        assert_eq!(
            body,
            json!({
                "sessionUpdate": "user_message",
                "messageId": format!("msg-{id}"),
                "content": [
                    {"type": "text", "text": "what is in"},
                    {
                        "type": "resource_link",
                        "name": "image.png",
                        "uri": image_uri,
                        "mimeType": "image/png",
                        "size": 3
                    },
                    {"type": "resource_link", "name": "a.rs", "uri": "file:///tmp/a.rs"},
                    {"type": "text", "text": "this file?"}
                ]
            })
        );
        let kept = std::fs::read(dir.path().join("media").join(&media_id))
            .expect("the image is in the media store");
        assert_eq!(
            kept,
            [0, 0, 0],
            "the image's decoded bytes are what is kept"
        );
    }

    #[tokio::test]
    async fn an_unknown_adapter_is_refused_rather_than_silently_defaulted() {
        let state = test_state();
        let mut promoted = None;
        initialize(&mut promoted, &state).await;

        let response = handle_line(
            &request(
                2,
                method::NEW_SESSION,
                json!({"_meta": {"sh.uniji/sessionNew": {"agent": "nonesuch"}}}),
            ),
            &mut promoted,
            &state,
        )
        .await
        .expect("answered");

        assert_eq!(error_of(&response).code, error_code::INVALID_PARAMS);
    }

    /// A client has to be able to tell *what this daemon is running* before
    /// deciding whether to reuse it — that is the whole health check.
    #[tokio::test]
    async fn initialize_declares_a_baseline_prompt_delete_archive_titles_system_prompts_mcp_worktrees_and_marks()
     {
        let result = initialize_result_from(&test_state()).await;

        assert_eq!(
            result.capabilities.session_capabilities(),
            uniji_protocol::initialize::SessionCapabilities::new()
                .prompt(uniji_protocol::prompt::PromptCapabilities::default())
                .delete(uniji_protocol::initialize::SessionDeleteCapabilities::new())
                .archive(uniji_protocol::initialize::SessionArchiveCapabilities::new())
                .title(uniji_protocol::initialize::SessionTitleCapabilities::new())
                .options(uniji_protocol::initialize::SessionOptionsCapabilities::new())
                .fork(uniji_protocol::initialize::SessionForkCapabilities::new())
                .system_prompt(
                    uniji_protocol::session::SessionSystemPromptCapabilities::new().mode(
                        uniji_protocol::session::SessionSystemPromptModeCapabilities::new()
                            .override_(
                            uniji_protocol::session::SessionSystemPromptOverrideCapabilities::new(),
                        ),
                    ),
                )
                .mcp(
                    uniji_protocol::session::McpCapabilities::new()
                        .stdio(uniji_protocol::session::McpStdioCapabilities::new())
                        .http(uniji_protocol::session::McpHttpCapabilities::new())
                )
                .additional_directories(
                    uniji_protocol::session::SessionAdditionalDirectoriesCapabilities::new()
                )
                .with(key::WORKTREE)
                .with(key::SESSION_OPTIONS)
                .with(key::START_KEY)
                .with(key::FIRST_PROMPT)
                .with(key::PAGE)
                .with_marks(&[
                    uniji_protocol::initialize::MarkKind::Pinned,
                    uniji_protocol::initialize::MarkKind::Parked
                ])
        );
        assert_eq!(
            serde_json::to_value(&result.capabilities).unwrap_or_default()["session"],
            json!({"prompt": {}, "delete": {}, "archive": {}, "title": {}, "options": {}, "fork": {}, "systemPrompt": {"mode": {"override": {}}}, "mcp": {"stdio": {}, "http": {}}, "additionalDirectories": {}, "_meta": {
                "sh.uniji/worktree": {},
                "sh.uniji/sessionOptions": {},
                "sh.uniji/startKey": {},
                "sh.uniji/firstPrompt": {},
                "sh.uniji/page": {},
                "sh.uniji/mark": {"marks": ["pinned", "parked"]},
            }})
        );
    }

    #[tokio::test]
    async fn initialize_advertises_no_accounts() {
        let result = initialize_result_from(&test_state()).await;

        assert_eq!(result.capabilities.accounts(), None);
        assert_eq!(subscribed_topics(&result), ["sessions"]);
    }

    fn subscribed_topics(result: &uniji_protocol::initialize::InitializeResponse) -> Vec<String> {
        result
            .capabilities
            .subscriptions()
            .expect("the daemon serves `_sh.uniji/subscribe`")
            .topics
    }

    #[tokio::test]
    async fn subscribing_to_accounts_is_refused_where_none_are_advertised() {
        let state = test_state();
        let mut promoted = None;
        initialize(&mut promoted, &state).await;

        let error = dispatch(
            method::SUBSCRIBE,
            json!({"topic": "accounts"}),
            &mut promoted,
            &state,
        )
        .await
        .expect_err("a topic this daemon does not serve is refused");
        assert_eq!(error.code, error_code::INVALID_PARAMS);
    }

    #[tokio::test]
    async fn a_daemon_reading_usage_advertises_it_and_lists_it() {
        let state = test_state();
        let account = uniji_usage::source::fake::account("claude:openusage", "claude");
        crate::usage::serving(&state, vec![account.clone()]);
        let mut promoted = None;

        let handled = handle_line(
            &request(1, method::INITIALIZE, initialize_params(Profile::Client)),
            &mut promoted,
            &state,
        )
        .await;
        let result = initialize_result_from(&state).await;
        assert_eq!(
            serde_json::to_value(&result.capabilities).unwrap_or_default()["_meta"]
                [uniji_protocol::meta::key::ACCOUNTS],
            json!({"role": "usage"})
        );
        assert_eq!(subscribed_topics(&result), ["sessions", "accounts"]);
        assert_eq!(
            handled.after_reply,
            AfterReply::Nothing,
            "nothing is sent to a connection that did not ask"
        );
        let listed = dispatch(method::LIST_ACCOUNTS, json!(null), &mut promoted, &state)
            .await
            .expect("listed");
        assert_eq!(listed, json!({"accounts": [account], "seq": 1}));
        let subscribed = dispatch(
            method::SUBSCRIBE,
            json!({"topic": "accounts"}),
            &mut promoted,
            &state,
        )
        .await
        .expect("an advertised topic is served");
        assert_eq!(subscribed, json!({"topic": "accounts", "seq": 1}));
    }

    #[tokio::test]
    async fn a_trusted_connection_neither_lists_accounts_nor_hears_of_them() {
        let state = test_state();
        crate::usage::serving(&state, Vec::new());
        let mut promoted = None;
        initialize_as(Profile::Trusted, &mut promoted, &state).await;

        for (name, params) in [
            (method::LIST_ACCOUNTS, json!(null)),
            (method::SUBSCRIBE, json!({"topic": "accounts"})),
        ] {
            let error = dispatch(name, params, &mut promoted, &state)
                .await
                .expect_err("withheld");
            assert_eq!(error.code, error_code::METHOD_NOT_GRANTED, "{name}");
        }
    }

    #[tokio::test]
    async fn a_daemon_reading_no_usage_serves_no_account_list() {
        let state = test_state();
        let mut promoted = None;
        initialize(&mut promoted, &state).await;

        let error = dispatch(method::LIST_ACCOUNTS, json!(null), &mut promoted, &state)
            .await
            .expect_err("not served");
        assert_eq!(error.code, error_code::METHOD_NOT_FOUND);
    }

    #[tokio::test]
    async fn only_a_subscriber_hears_of_accounts_and_hears_of_everything_else_too() {
        let state = test_state();
        let usage = |at| {
            let mut account = uniji_usage::source::fake::account("claude:openusage", "claude");
            account.observed_at = at;
            vec![account]
        };
        crate::usage::serving(&state, usage(1));
        let mut wire = Wire::open(&state).await;

        crate::usage::serving(&state, usage(2));
        assert_eq!(
            heard(&mut wire, &state).await,
            [notification::SESSION_DELETED, "server/on_no_topic"],
            "a session not active on the connection is heard of only on the list"
        );

        let reply = ask(
            &mut wire,
            2,
            method::SUBSCRIBE,
            json!({"topic": "accounts"}),
        )
        .await;
        assert_eq!(reply["result"]["seq"], 2);
        crate::usage::serving(&state, usage(3));
        assert_eq!(
            heard(&mut wire, &state).await,
            [
                notification::ACCOUNT_CHANGED,
                notification::SESSION_DELETED,
                "server/on_no_topic"
            ],
            "the topic narrows none of the others"
        );
    }

    #[tokio::test]
    async fn initialize_advertises_the_declared_adapters() {
        let (state, _events) = crate::testing::harness_with_specs(
            vec![("claude".to_string(), crate::testing::failing_runner())],
            vec![uniji_protocol::initialize::AdvertisedAgent::new(
                "claude",
                "npx -y some-adapter",
            )],
        );

        let result = initialize_result_from(&state).await;

        let adapters = result.capabilities.adapters();
        assert_eq!(adapters.len(), 1);
        assert_eq!(adapters[0].name, "claude");
        assert_eq!(adapters[0].command, "npx -y some-adapter");
    }

    #[tokio::test]
    async fn adapter_list_answers_the_declared_adapters() {
        let declared = vec![uniji_protocol::initialize::AdvertisedAgent::new(
            "claude",
            "npx -y some-adapter",
        )];
        let (state, _events) = crate::testing::harness_with_specs(
            vec![("claude".to_string(), crate::testing::failing_runner())],
            declared.clone(),
        );

        let result = initialize_result_from(&state).await;
        assert!(result.capabilities.adapter_list());
        let listed = handle_request(ClientRequest::ListAgents, &state)
            .await
            .expect("lists");
        let listed: uniji_protocol::session::AgentList =
            serde_json::from_value(listed).expect("decodes");

        assert_eq!(listed.agents, declared);
    }

    #[tokio::test]
    async fn initialize_advertises_session_options() {
        let result = initialize_result_for_test().await;
        assert_eq!(
            result.capabilities.session_options(),
            uniji_protocol::initialize::SessionOptionsSupport {
                preview: true,
                starting_values: true
            }
        );
    }

    #[tokio::test]
    async fn initialize_advertises_directories() {
        let result = initialize_result_for_test().await;
        assert!(result.capabilities.directories());
    }

    #[tokio::test]
    async fn initialize_advertises_the_directory_a_cwdless_session_runs_in() {
        let result = initialize_result_for_test().await;
        let expected =
            std::fs::canonicalize(std::env::current_dir().expect("cwd")).expect("canonical");
        assert_eq!(
            result
                .capabilities
                .default_cwd()
                .map(std::path::PathBuf::from),
            Some(expected)
        );
    }

    #[tokio::test]
    async fn initialize_declares_push() {
        let result = initialize_result_for_test().await;
        assert_eq!(result.capabilities.push(), Some(crate::push::capability()));
    }

    #[tokio::test]
    async fn initialize_declares_shutdown() {
        let result = initialize_result_for_test().await;
        assert!(
            result
                .capabilities
                .meta
                .as_ref()
                .is_some_and(|meta| meta.contains_key(crate::wire::key::SHUTDOWN))
        );
    }

    #[tokio::test]
    async fn the_daemon_advertises_session_tools() {
        let result = initialize_result_for_test().await;
        assert!(
            result
                .capabilities
                .meta
                .as_ref()
                .is_some_and(|meta| meta.contains_key(crate::wire::key::SESSION_TOOLS))
        );
    }

    #[tokio::test]
    async fn a_server_turned_off_is_not_advertised() {
        let state = test_state();
        state.extensions.turn_off(std::collections::BTreeSet::from([
            "uniji".to_string(),
            "other".to_string(),
        ]));
        state.extensions.link(vec![Arc::new(
            crate::extension::stub::StubExtension::serving("other"),
        )]);
        let advertised = initialize_result_from(&state)
            .await
            .capabilities
            .meta
            .expect("capabilities");
        assert!(!advertised.contains_key(crate::wire::key::SESSION_TOOLS));
        assert!(!advertised.contains_key(crate::extension::stub::CAPABILITY));
        assert!(
            state
                .extensions
                .owner(crate::extension::stub::FOLLOWED)
                .is_none()
        );
        state.extensions.mount(vec![crate::mcp_http::HttpMount {
            server: "other",
            path: "/mcp/other",
            tokens: state.extensions.session_tokens().clone(),
            open: Arc::new(|_| Box::pin(async { anyhow::bail!("not reached") })),
        }]);
        assert!(state.extensions.mounts().is_none());
    }

    #[tokio::test]
    async fn a_server_turned_off_still_follows_the_sessions_lifecycle() {
        let state = test_state();
        state
            .extensions
            .turn_off(std::collections::BTreeSet::from(["other".to_string()]));
        let stub = Arc::new(crate::extension::stub::StubExtension::serving("other"));
        state.extensions.link(vec![stub.clone()]);
        state
            .extensions
            .serve_at(std::path::PathBuf::from("/tmp/uniji-extension.sock"));
        let (from, to) = ("stub:1:a".to_string(), "stub:1:b".to_string());

        state.extensions.forked(&from, &to, 4).await;
        state.extensions.rewound(&from, 2).await;
        state.extensions.closed(&to).await;
        state.extensions.deleted(&to).await;

        assert_eq!(
            stub.calls(),
            [
                format!("forked {from} {to} 4"),
                format!("rewound {from} 2"),
                format!("closed {to}"),
                format!("deleted {to}"),
            ]
        );
        assert!(
            state
                .extensions
                .owner(crate::extension::stub::FOLLOWED)
                .is_none()
        );
        assert_eq!(state.extensions.capabilities().count(), 0);
        let (servers, _pending) = state.extensions.session_servers(false);
        assert!(
            servers
                .iter()
                .all(|server| !matches!(server, agent_client_protocol::v1::schema::McpServer::Stdio(stdio) if stdio.name == "other")),
            "{servers:?}"
        );
    }

    #[tokio::test]
    async fn turning_the_session_tools_off_drops_the_tokens_agents_still_hold() {
        let state = test_state();
        let tokens = state.extensions.session_tokens();
        let held = tokens.mint().expect("mints");
        tokens.bind(&held, "stub:1:a".to_string());

        state
            .extensions
            .turn_off(std::collections::BTreeSet::from(["other".to_string()]));
        state.extensions.revoke_tokens_turned_off();
        assert!(tokens.session(&held).is_some());

        let state = test_state();
        let tokens = state.extensions.session_tokens();
        let held = tokens.mint().expect("mints");
        tokens.bind(&held, "stub:1:a".to_string());
        state
            .extensions
            .turn_off(std::collections::BTreeSet::from(["uniji".to_string()]));
        assert!(
            tokens.session(&held).is_some(),
            "kept until the start holds"
        );
        state.extensions.revoke_tokens_turned_off();
        assert_eq!(tokens.session(&held), None);
    }

    #[tokio::test]
    async fn set_title_on_an_archived_session_answers_the_trimmed_title_and_does_not_resume() {
        let (state, _events) = harness(vec![(
            "stub".to_string(),
            stub_runner(
                "stub-session",
                None,
                TraceLog::new(),
                Arc::new(AtomicUsize::new(0)),
            ),
        )]);
        let session_id = mint(&state).await;
        handle_request(
            ClientRequest::Archive(ArchiveSessionRequest::new(session_id.clone())),
            &state,
        )
        .await
        .expect("archived");

        let answer = handle_request(
            ClientRequest::SetTitle(SetSessionTitleRequest::new(
                session_id.clone(),
                "  Fix the parser  ".to_string(),
            )),
            &state,
        )
        .await
        .expect("set_title is served on an archived session");

        assert_eq!(answer, json!({"title": "Fix the parser"}));
        let sessions = state.sessions.lock().await;
        let entry = sessions.get(&session_id).expect("the session");
        assert_eq!(entry.label, "Fix the parser");
        assert!(entry.archived_at.is_some(), "still archived");
    }

    #[tokio::test]
    async fn the_handshake_advertises_what_this_build_serves() {
        let result = initialize_result_for_test().await;
        assert_eq!(
            result.capabilities.upload(),
            Some(uniji_protocol::initialize::UploadCapability {
                max_size: uniji_server::upload::MAX_UPLOAD
            })
        );
        assert_eq!(
            result.capabilities.fetch(),
            Some(
                uniji_protocol::initialize::FetchCapability::links(crate::media::MAX_FETCH)
                    .with_paths()
            )
        );
        assert_eq!(
            result.uniji().map(|uniji| uniji.version),
            Some(uniji_protocol::initialize::protocol_version()),
            "the widening rides the capability, not the version"
        );
    }

    /// The ordering the whole verb turns on: `shutdown` produces its answer
    /// and asks the connection loop to stop the daemon *afterwards*, leaving
    /// the flag untouched until the reply has been written. Signalling from
    /// inside the verb — as this used to — let `serve` return, and the runtime
    /// drop the connection, while the reply was still an unwritten `Value`.
    #[tokio::test]
    async fn shutdown_answers_first_and_defers_the_signal_to_the_written_reply() {
        let (state, _events) = crate::testing::harness(vec![(
            "claude".to_string(),
            crate::testing::failing_runner(),
        )]);
        let mut promoted = None;
        initialize(&mut promoted, &state).await;

        let handled = handle_line(
            &request(2, crate::wire::method::SHUTDOWN, Value::Null),
            &mut promoted,
            &state,
        )
        .await;

        assert!(
            is_result(handled.response.as_ref().expect("shutdown is answered")),
            "shutdown answers, got {:?}",
            handled.response
        );
        assert!(
            !state.shutdown.is_triggered(),
            "the daemon must not be told to stop while its reply is still unwritten"
        );
        assert_eq!(
            handled.after_reply,
            AfterReply::Shutdown,
            "...but the connection loop must be told to stop it once it has written"
        );
    }

    /// The companion refusal: a `shutdown` the daemon rejects stops nothing.
    #[tokio::test]
    async fn a_refused_shutdown_leaves_nothing_to_do_after_the_reply() {
        let (state, _events) = crate::testing::harness(vec![(
            "claude".to_string(),
            crate::testing::failing_runner(),
        )]);
        let mut promoted = None;

        let handled = handle_line(
            &request(1, crate::wire::method::SHUTDOWN, Value::Null),
            &mut promoted,
            &state,
        )
        .await;

        assert_eq!(handled.after_reply, AfterReply::Nothing);
        assert!(!state.shutdown.is_triggered());
    }

    /// The connection an agent's own tools use must not stop the daemon running the agent.
    #[tokio::test]
    async fn the_trusted_profile_is_not_granted_shutdown() {
        let (state, _events) = crate::testing::harness(vec![(
            "claude".to_string(),
            crate::testing::failing_runner(),
        )]);
        let mut promoted = None;
        initialize_as(Profile::Trusted, &mut promoted, &state).await;

        let handled = handle_line(
            &request(2, crate::wire::method::SHUTDOWN, Value::Null),
            &mut promoted,
            &state,
        )
        .await;

        let response = handled.response.as_ref().expect("shutdown is answered");
        assert_eq!(error_of(response).code, error_code::METHOD_NOT_GRANTED);
        assert_eq!(handled.after_reply, AfterReply::Nothing);
        assert!(!state.shutdown.is_triggered());
    }

    #[tokio::test]
    async fn shutdown_requires_the_handshake() {
        let (state, _events) = crate::testing::harness(vec![(
            "claude".to_string(),
            crate::testing::failing_runner(),
        )]);

        let mut promoted = None;
        let error = dispatch(
            crate::wire::method::SHUTDOWN,
            serde_json::Value::Null,
            &mut promoted,
            &state,
        )
        .await
        .expect_err("an un-handshaken caller must not stop the daemon");
        assert!(error.message.to_lowercase().contains("handshake"));
    }

    /// The companion to the test above, and the reason the mapping cannot be
    /// a blanket one: a bring-up failure is not the caller's mistake, so it
    /// must not arrive wearing the code that says it was. A client sorting on
    /// the code has to be able to tell "you named a bad adapter" from "the
    /// adapter would not start".
    #[tokio::test]
    async fn an_adapter_that_cannot_start_is_unavailable_not_invalid_params() {
        let (state, _events) = harness(vec![(
            "broken".to_string(),
            named_failing_runner("npx is not on PATH"),
        )]);
        let mut promoted = None;
        initialize(&mut promoted, &state).await;

        let response = handle_line(
            &request(
                2,
                method::NEW_SESSION,
                json!({"_meta": {"sh.uniji/sessionNew": {"agent": "broken"}}}),
            ),
            &mut promoted,
            &state,
        )
        .await
        .expect("answered");

        assert_eq!(error_of(&response).code, error_code::AGENT_UNAVAILABLE);
    }

    /// SDK 5 marks its own termination errors with a private origin, so a
    /// test reaches them only through a real connection.
    async fn a_set_left_unanswered(peer_hangs_up: bool) -> agent_client_protocol::Error {
        use agent_client_protocol::v1::schema::SetSessionConfigOptionRequest;
        use agent_client_protocol::{
            Channel, ConnectionTo, RawJsonRpcMessage, TransportFrame, role::UntypedRole,
        };
        use futures::StreamExt as _;
        use futures::channel::oneshot;

        let (transport, mut peer) = Channel::duplex();
        let (escaped_tx, escaped_rx) = oneshot::channel::<ConnectionTo<UntypedRole>>();
        let driver = UntypedRole.builder().connect_with(transport, async |cx| {
            escaped_tx.send(cx).expect("requester is alive");
            assert!(matches!(
                peer.rx.next().await,
                Some(TransportFrame::Single(RawJsonRpcMessage::Request(_)))
            ));
            if peer_hangs_up {
                drop(peer);
                std::future::pending::<()>().await;
            }
            Ok(())
        });
        let requester = async {
            let cx = escaped_rx.await.expect("connection escaped");
            cx.send_request(SetSessionConfigOptionRequest::new("acp-1", "model", "fast"))
                .block_task()
                .await
                .expect_err("nobody answers the set")
        };
        if peer_hangs_up {
            tokio::select! {
                error = requester => error,
                ended = driver => panic!("the connection ended before the set failed: {ended:?}"),
            }
        } else {
            let (ended, error) = futures::future::join(driver, requester).await;
            ended.expect("the foreground succeeds");
            error
        }
    }

    #[tokio::test]
    async fn a_connection_that_closed_under_a_set_is_unavailable() {
        let closed = a_set_left_unanswered(true).await;
        assert!(agent_client_protocol::is_incoming_transport_closed(&closed));
        assert_eq!(config_refusal(&closed).code, error_code::AGENT_UNAVAILABLE);
    }

    #[tokio::test]
    async fn a_connection_that_terminated_under_a_set_is_unavailable() {
        let terminated = a_set_left_unanswered(false).await;
        assert!(
            agent_client_protocol::is_connection_terminated(&terminated),
            "{terminated:?}"
        );
        assert_eq!(
            config_refusal(&terminated).code,
            error_code::AGENT_UNAVAILABLE
        );
    }

    #[test]
    fn a_fork_cursor_is_invalid_params() {
        for cursor in [json!("c"), json!(1), json!(true), json!("")] {
            let params = json!({"sessionId": "s", "cursorId": cursor});
            let refused = decode_request(method::FORK, params).expect_err("refused");
            assert_eq!(refused.code, error_code::INVALID_PARAMS, "{cursor}");
        }
        decode_request(method::FORK, json!({"sessionId": "s"})).expect("unchanged");
        decode_request(method::FORK, json!({"sessionId": "s", "cursorId": null}))
            .expect("a null cursor is absent");
    }

    #[test]
    fn a_list_whose_archived_filter_is_not_one_of_acps_three_answers_invalid_params() {
        for filter in [json!(3), json!("all"), json!("_recent")] {
            let params = json!({"archived": filter});
            let refused = decode_request(method::LIST_SESSIONS, params).expect_err("refused");
            assert_eq!(refused.code, error_code::INVALID_PARAMS, "{filter}");
        }
    }

    #[test]
    fn a_peer_error_shaped_like_a_termination_is_not_one() {
        let forged = agent_client_protocol::Error::internal_error().data(json!({
            "reason": agent_client_protocol::CONNECTION_TERMINATED_REASON,
            "method": "session/set_config_option",
        }));
        assert_eq!(config_refusal(&forged).code, error_code::INVALID_PARAMS);
    }

    #[test]
    fn a_set_the_sdk_could_not_deliver_or_hear_back_is_unavailable() {
        for data in [
            "response to `session/set_config_option` never received: channel closed",
            "failed to send outgoing request `session/set_config_option`: connection is no longer running",
        ] {
            let failed = agent_client_protocol::Error::internal_error().data(data);
            assert_eq!(
                config_refusal(&failed).code,
                error_code::AGENT_UNAVAILABLE,
                "{data}"
            );
        }
    }

    #[test]
    fn an_agents_internal_error_on_a_set_is_its_refusal() {
        let refusal = agent_client_protocol::Error::internal_error().data("no such option");
        let error = config_refusal(&refusal);
        assert_eq!(error.code, error_code::INVALID_PARAMS);
        assert!(
            error.message.contains("no such option"),
            "{}",
            error.message
        );
    }

    #[test]
    fn an_agents_auth_required_on_a_set_is_relayed() {
        let refusal = agent_client_protocol::Error::auth_required();
        assert_eq!(config_refusal(&refusal).code, error_code::AUTH_REQUIRED);
    }

    /// Mints one session on the stub adapter and answers with its id.
    ///
    /// A helper rather than repeated inline: four of the tests below need a
    /// session on the session list and none of them is about how it got there.
    async fn mint(state: &Arc<SharedState>) -> String {
        mint_with(state, json!({})).await
    }

    async fn mint_with(state: &Arc<SharedState>, params: Value) -> String {
        let mut promoted = None;
        initialize_as(Profile::Client, &mut promoted, state).await;
        let response = handle_line(
            &request(1, method::NEW_SESSION, params),
            &mut promoted,
            state,
        )
        .await
        .expect("answered");
        serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(
            result_of(&response).clone(),
        )
        .expect("a session id")
        .session_id
        .to_string()
    }

    #[tokio::test]
    async fn a_start_whose_prompt_is_refused_keeps_the_child_and_names_it() {
        let state = test_state();
        let parent = mint(&state).await;
        let tokens = state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, parent.clone());
        state.shutdown.begin_drain();

        let refused = start_self(
            wire::StartSelfRequest {
                token,
                prompt: Some("go".to_string()),
                ..wire::StartSelfRequest::default()
            },
            &state,
        )
        .await
        .expect_err("a draining daemon takes no new turn");

        let child = refused
            .data
            .as_ref()
            .and_then(|data| data.get("sessionId"))
            .and_then(Value::as_str)
            .expect("the error names the child")
            .to_string();
        let sessions = state.sessions.lock().await;
        assert_eq!(
            sessions
                .get(&child)
                .and_then(|entry| entry.parent.as_deref()),
            Some(parent.as_str()),
            "the child is kept"
        );
    }

    #[tokio::test]
    async fn a_scripted_start_reads_scripted_on_its_row() {
        let state = test_state();
        let scripted = mint_with(
            &state,
            json!({"_meta": {"sh.uniji/daemon": {"scripted": true}}}),
        )
        .await;
        let plain = mint(&state).await;

        let listed = list_sessions(ListSessionsRequest::default(), &state)
            .await
            .expect("the list is served");
        let result: ListSessionsResponse = serde_json::from_value(listed).expect("it decodes");
        let scripted_of = |id: &str| {
            result
                .sessions
                .iter()
                .find(|row| row.id == id)
                .map(crate::wire::is_scripted)
        };
        assert_eq!(scripted_of(&scripted), Some(true));
        assert_eq!(scripted_of(&plain), Some(false));
    }

    /// A rebound session keeps its minted id while the agent's own id moves on, so
    /// a client holding only the agent's id (`CLAUDE_CODE_SESSION_ID`) can find its
    /// session only through this field.
    #[tokio::test]
    async fn a_listed_session_carries_the_agents_own_id() {
        let state = test_state();
        let session_id = mint(&state).await;
        state
            .sessions
            .lock()
            .await
            .get_mut(&session_id)
            .expect("the session")
            .acp_session_id = Some("rebound-agent-id".to_string());

        let listed = list_sessions(ListSessionsRequest::default(), &state)
            .await
            .expect("the list is served");
        let result: ListSessionsResponse = serde_json::from_value(listed).expect("it decodes");
        let row = result
            .sessions
            .iter()
            .find(|row| row.id == session_id)
            .expect("the session is listed");

        assert_eq!(
            row.uniji.agent_session_id.as_deref(),
            Some("rebound-agent-id")
        );
    }

    /// Ordering by `created_at` says nothing about a long-lived session, and a
    /// row that finished a turn a minute ago is drawn like one untouched for a
    /// week. The transcript already knows; the summary did not carry it.
    #[tokio::test]
    async fn a_session_reports_when_it_last_did_anything() {
        let state = test_state();
        let session_id = mint(&state).await;

        let before = {
            let sessions = state.sessions.lock().await;
            sessions
                .get(&session_id)
                .expect("the session")
                .last_activity_at
        };
        assert_eq!(before, None, "a session that has done nothing says nothing");

        let transcript = {
            let sessions = state.sessions.lock().await;
            sessions
                .get(&session_id)
                .expect("the session")
                .transcript
                .clone()
        };
        record_entry(&state, &session_id, &transcript, user_text("hello")).await;

        let after = {
            let sessions = state.sessions.lock().await;
            sessions
                .get(&session_id)
                .expect("the session")
                .last_activity_at
        };
        assert!(
            after.is_some(),
            "recording an entry is what makes a session recently active"
        );
    }

    #[tokio::test]
    async fn the_list_runs_most_recently_active_first() {
        async fn listed_ids(state: &Arc<SharedState>) -> Vec<SessionId> {
            let listed = list_sessions(ListSessionsRequest::default(), state)
                .await
                .expect("the list is served");
            let result: ListSessionsResponse = serde_json::from_value(listed).expect("it decodes");
            result.sessions.into_iter().map(|row| row.id).collect()
        }

        let state = test_state();
        let older = mint(&state).await;
        let newer = mint(&state).await;
        let transcript = {
            let mut sessions = state.sessions.lock().await;
            sessions
                .get_mut(&newer)
                .expect("the newer session")
                .created_at = 2_000;
            let entry = sessions.get_mut(&older).expect("the older session");
            entry.created_at = 1_000;
            entry.transcript.clone()
        };
        assert_eq!(
            listed_ids(&state).await,
            [newer.clone(), older.clone()],
            "with no activity, the newer session leads"
        );

        record_entry(&state, &older, &transcript, user_text("hello")).await;
        assert_eq!(
            listed_ids(&state).await,
            [older, newer],
            "an entry in the older session moves it to the top"
        );
    }

    #[tokio::test]
    async fn a_session_outside_a_managed_worktree_names_its_repo_in_its_checkout() {
        async fn checkout_in(
            state: &Arc<SharedState>,
            session_id: &SessionId,
            repo: Option<&str>,
        ) -> Option<Box<Checkout>> {
            let mut sessions = state.sessions.lock().await;
            let entry = sessions.get_mut(session_id).expect("the session");
            entry.repo = repo.map(ToString::to_string);
            summary_of(state, session_id, entry).await.uniji.checkout
        }
        let state = test_state();
        let session_id = mint(&state).await;
        assert_eq!(checkout_in(&state, &session_id, None).await, None);
        assert_eq!(
            checkout_in(&state, &session_id, Some("app")).await,
            Some(Box::new(Checkout::in_repo("app".to_string())))
        );
    }

    /// Entries are pushed straight onto the transcript vector rather than
    /// through `record_entry`, so no writer touches the session entry: a
    /// headline that still follows them is read, not maintained.
    #[tokio::test]
    async fn a_sessions_headline_follows_its_transcript_with_no_writer() {
        let state = test_state();
        let session_id = mint(&state).await;
        let headline_now = || async {
            let sessions = state.sessions.lock().await;
            let entry = sessions.get(&session_id).expect("the session");
            summary_of(&state, &session_id, entry).await.uniji.headline
        };
        let transcript = state
            .sessions
            .lock()
            .await
            .get(&session_id)
            .expect("the session")
            .transcript
            .clone();
        let push = |text: &str| {
            let transcript = transcript.clone();
            let body = agent_text(text)(0);
            async move {
                transcript.lock().await.push(TranscriptEntry {
                    id: 0,
                    turn: 0,
                    recorded_at: 0,
                    updated_at: 0,
                    body,
                });
            }
        };

        assert_eq!(headline_now().await, None);
        push("reading src/lib.rs").await;
        assert_eq!(headline_now().await.as_deref(), Some("reading src/lib.rs"));
        push("opened PR #57").await;
        assert_eq!(headline_now().await.as_deref(), Some("opened PR #57"));
    }

    /// The other half of `a_session_reports_when_it_last_did_anything`, and
    /// the one nothing pinned before this: a *new* entry is activity, but a
    /// streaming append or a body rewrite on an entry already recorded is
    /// not. `append_entry` and `update_entry` never touch `state.sessions`,
    /// unlike `record_entry` — this is what confirms it rather than assuming
    /// it from reading the two functions.
    #[tokio::test]
    async fn appending_or_updating_an_entry_leaves_last_activity_at_alone() {
        use crate::transcript::{append_entry, update_entry};

        let state = test_state();
        let session_id = mint(&state).await;

        let transcript = {
            let sessions = state.sessions.lock().await;
            sessions
                .get(&session_id)
                .expect("the session")
                .transcript
                .clone()
        };
        let entry_id = record_entry(&state, &session_id, &transcript, agent_text("hello")).await;

        let after_record = {
            let sessions = state.sessions.lock().await;
            sessions
                .get(&session_id)
                .expect("the session")
                .last_activity_at
        };
        assert!(after_record.is_some(), "the new entry is activity");

        // `last_activity_at` is second-granularity: crossing a second boundary first is what
        // makes the assertion below discriminate.
        tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;

        append_entry(
            &state,
            &session_id,
            &transcript,
            entry_id,
            text_chunk(" world"),
        )
        .await;
        update_entry(
            &state,
            &session_id,
            &transcript,
            entry_id,
            agent_text("hello there")(entry_id),
        )
        .await;

        let after_growth = {
            let sessions = state.sessions.lock().await;
            sessions
                .get(&session_id)
                .expect("the session")
                .last_activity_at
        };
        assert_eq!(
            after_record, after_growth,
            "a streaming append or a body rewrite is not new activity"
        );
    }

    /// The counterpart of the test above, and the reason the two stamps are
    /// separate fields: an append and an update are *not* new session
    /// activity, but they are new entry activity, and the entry has to say
    /// so. `recorded_at` stays put — it is when the entry opened — while
    /// `updated_at` follows the last chunk.
    #[tokio::test]
    async fn appending_or_updating_an_entry_moves_its_own_stamp() {
        use crate::transcript::{append_entry, update_entry};

        let state = test_state();
        let session_id = mint(&state).await;

        let transcript = {
            let sessions = state.sessions.lock().await;
            sessions
                .get(&session_id)
                .expect("the session")
                .transcript
                .clone()
        };
        let entry_id = record_entry(&state, &session_id, &transcript, agent_text("hello")).await;

        let opened = {
            let held = transcript.lock().await;
            let entry = held.last().expect("the entry");
            assert!(entry.recorded_at > 0, "a live entry is stamped");
            assert_eq!(
                entry.updated_at, 0,
                "an entry that has not moved says so with a zero, not by repeating its stamp"
            );
            entry.recorded_at
        };

        append_entry(
            &state,
            &session_id,
            &transcript,
            entry_id,
            text_chunk(" world"),
        )
        .await;

        let grown = {
            let held = transcript.lock().await;
            let entry = held.last().expect("the entry");
            assert_eq!(entry.recorded_at, opened, "the open time does not move");
            assert!(
                entry.updated_at >= opened,
                "the chunk's time is the entry's now"
            );
            entry.updated_at
        };

        update_entry(
            &state,
            &session_id,
            &transcript,
            entry_id,
            agent_text("hello there")(entry_id),
        )
        .await;

        let held = transcript.lock().await;
        let entry = held.last().expect("the entry");
        assert_eq!(entry.recorded_at, opened);
        assert!(entry.updated_at >= grown, "a body swap moves the stamp too");
    }

    /// A continuation naming an entry with no text to grow is dropped, and
    /// dropping it must move nothing: an entry reporting growth it never took
    /// is a reading no consumer can tell from a real one.
    #[tokio::test]
    async fn a_dropped_continuation_moves_no_stamp() {
        use crate::transcript::append_entry;

        let state = test_state();
        let session_id = mint(&state).await;

        let transcript = {
            let sessions = state.sessions.lock().await;
            sessions
                .get(&session_id)
                .expect("the session")
                .transcript
                .clone()
        };
        let entry_id = record_entry(&state, &session_id, &transcript, |_| {
            uniji_protocol::entry::EntryBody::TurnEnd(uniji_protocol::entry::TurnEndBody {
                stop_reason: "end_turn".to_string(),
            })
        })
        .await;

        append_entry(
            &state,
            &session_id,
            &transcript,
            entry_id,
            text_chunk(" nope"),
        )
        .await;

        let held = transcript.lock().await;
        assert_eq!(
            held.last().expect("the entry").updated_at,
            0,
            "a turn_end has no text to grow, so nothing about it moved"
        );
    }

    #[tokio::test]
    async fn renaming_sets_the_label_and_broadcasts_it() {
        let (state, mut events) = harness(vec![(
            "stub".to_string(),
            stub_runner(
                "stub-session",
                None,
                TraceLog::new(),
                Arc::new(AtomicUsize::new(0)),
            ),
        )]);
        let session_id = mint(&state).await;

        handle_request(
            ClientRequest::SetTitle(SetSessionTitleRequest::new(
                session_id.clone(),
                "  auth work  ".to_string(),
            )),
            &state,
        )
        .await
        .expect("rename is accepted");

        // Trimmed on the way in, so the session list never shows padding the
        // caller did not mean to send.
        assert_eq!(
            state
                .sessions
                .lock()
                .await
                .get(&session_id)
                .expect("the session")
                .label,
            "auth work"
        );

        // Skipped past the mint's own `session_changed`: this asserts the rename's broadcast.
        let renamed = loop {
            if let Event::SessionChanged(params) = events.recv().await.expect("a broadcast").event
                && params.session.id == session_id
                && params.session.title == "auth work"
            {
                break params.session;
            }
        };
        assert_eq!(renamed.id, session_id);
        assert_eq!(renamed.title, "auth work");
    }

    /// The status the old vocabulary could not express: no agent behind the session,
    /// and nothing wrong. `activity` called this `idle`, which is what a live
    /// session waiting for a prompt also reports.
    #[tokio::test]
    async fn a_released_session_reads_asleep_rather_than_idle() {
        let state = test_state();
        let session_id = mint(&state).await;

        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(&session_id).expect("the session");
        // What `close` does: drops the sender, and with it the turn.
        entry.prompt_tx = None;
        entry.turn = None;

        assert_eq!(
            status_of(&state, &session_id, entry),
            SessionState::Asleep,
            "a session with no agent behind it is not idle"
        );
    }

    /// `Lost` outranks `Asleep`: both are unbound, and only one has something to
    /// say about why.
    #[tokio::test]
    async fn an_exited_adapter_reads_lost_rather_than_asleep() {
        let state = test_state();
        let session_id = mint(&state).await;

        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(&session_id).expect("the session");
        // The watchdog's half of an adapter death, verbatim from `adapter.rs`.
        entry.errored = true;
        entry.prompt_tx = None;

        assert_eq!(
            status_of(&state, &session_id, entry),
            SessionState::Lost,
            "an adapter that died under a session is more than merely absent"
        );
    }

    /// Carries over `activity_of`'s own version of this test, which pinned the
    /// same rule for `Activity::Working`: `errored` has to outrank a turn
    /// counter that has not caught up yet, because the two are briefly
    /// disagreeing in exactly the window a client reads in. The watchdog that
    /// sets `errored` clears the prompt sender and the config handle but does
    /// not touch the turn — the count is lowered separately, when the driving
    /// task notices the dead pipe.
    #[tokio::test]
    async fn an_exited_adapter_reads_lost_before_its_turn_task_notices() {
        let state = test_state();
        let session_id = mint(&state).await;

        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(&session_id).expect("the session");
        entry.errored = true;
        entry.prompt_tx = None;
        if let Some(turn) = &entry.turn {
            turn.accepted();
            assert!(
                turn.is_running(),
                "the fixture is wrong if the turn is not still counted as running"
            );
        }

        assert_eq!(
            status_of(&state, &session_id, entry),
            SessionState::Lost,
            "an adapter that has gone is not working, whatever its turn counter still says"
        );
    }

    /// The other half of what `activity_of`'s tests pinned: a permission raised
    /// by an adapter that has since died is not a question anyone can answer,
    /// so `errored` outranks a pending permission too — a separate assertion
    /// from the turn-counter one above, since `Blocked` and `Working` are
    /// reached through different checks in `status_of`.
    #[tokio::test]
    async fn an_exited_adapter_outranks_a_permission_left_pending() {
        let state = test_state();
        let session_id = mint(&state).await;

        // A real registration, since `has_pending_for` reads the registry. The receiver is held:
        // dropping it is how an answered permission goes away.
        let (_params, _answer) = state.permissions.register(
            None,
            session_id.clone(),
            RequestedPermission::default(),
            AskScope::Turn,
            |_| Ok(()),
        );
        assert!(
            state.permissions.has_pending_for(&session_id, None),
            "the fixture is wrong if nothing is pending"
        );

        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(&session_id).expect("the session");
        entry.errored = true;

        assert_eq!(
            status_of(&state, &session_id, entry),
            SessionState::Lost,
            "nobody is left to act on a permission whose adapter is gone"
        );
    }

    /// The failing session: bound, alive, and unable to do any work. It reads
    /// `Idle`, deliberately — its trouble is `last_error`'s to report, not this
    /// field's. Task 3 gives it that field; this asserts the status does not move.
    #[tokio::test]
    async fn a_bound_session_with_no_turn_reads_idle() {
        let state = test_state();
        let session_id = mint(&state).await;

        let sessions = state.sessions.lock().await;
        let entry = sessions.get(&session_id).expect("the session");

        assert_eq!(
            status_of(&state, &session_id, entry),
            SessionState::Idle,
            "a bound session between turns is idle"
        );
    }

    /// An expired credential or a provider 429 fails every turn while the
    /// adapter stays alive: the driver loop keeps running, `prompt_tx` stays
    /// open, and `errored` is never set. Nothing on the summary said so.
    #[tokio::test]
    async fn a_failing_session_keeps_its_status_and_reports_its_trouble() {
        let state = test_state();
        let session_id = mint(&state).await;

        {
            let mut sessions = state.sessions.lock().await;
            let entry = sessions.get_mut(&session_id).expect("the session");
            entry.last_error = Some("401 Unauthorized: token expired".to_string());
        }

        let sessions = state.sessions.lock().await;
        let entry = sessions.get(&session_id).expect("the session");

        assert_eq!(
            status_of(&state, &session_id, entry),
            SessionState::Idle,
            "a failing session is still bound and still idle; its trouble is a separate fact"
        );
        assert_eq!(
            entry.last_error.as_deref(),
            Some("401 Unauthorized: token expired"),
            "and the trouble is reported"
        );
    }

    #[test]
    fn a_steer_failure_says_whether_the_message_may_have_arrived() {
        let failed = |data: &str| agent_client_protocol::Error::internal_error().data(data);
        let refused = agent_client_protocol::Error::invalid_request();
        let reason = |error: &agent_client_protocol::Error| {
            let refusal = steer_failure(error);
            assert_eq!(refusal.code, error_code::AGENT_UNAVAILABLE);
            refusal.reason().map(str::to_string)
        };

        assert_eq!(
            reason(&failed(
                "failed to send outgoing request `_session/steering`: connection is no longer running"
            ))
            .as_deref(),
            Some("unreachable")
        );
        assert_eq!(
            reason(&failed(
                "response to `_session/steering` never received: the channel closed"
            ))
            .as_deref(),
            Some("unanswered")
        );
        assert_eq!(reason(&refused).as_deref(), Some("agentFailed"));
    }

    /// Held until something works, not until something is tried: a session
    /// that keeps failing stays flagged.
    #[tokio::test]
    async fn a_successful_turn_clears_the_last_error() {
        let state = test_state();
        let session_id = mint(&state).await;

        {
            let mut sessions = state.sessions.lock().await;
            let entry = sessions.get_mut(&session_id).expect("the session");
            entry.last_error = Some("429 Too Many Requests".to_string());
        }

        clear_last_error(&state, &session_id).await;

        let sessions = state.sessions.lock().await;
        assert_eq!(
            sessions.get(&session_id).expect("the session").last_error,
            None,
            "a turn that succeeded is what says the trouble is over"
        );
    }

    /// The test above pins `clear_last_error` in isolation, called directly —
    /// nothing drove a real turn through `drive_turns`'s own outcome match, so
    /// swapping its two arms (`Ok(()) => clear_last_error` with
    /// `Err(_) => set_last_error`) would have been completely invisible. This
    /// drives an actual prompt to a real, successful end and checks the
    /// outcome that match produced, not merely that something published.
    ///
    /// Verified by the mutation itself: swapping the two arms in the `acp`
    /// module's `drive_turns` turns this test red — `last_error`
    /// comes back `Some("429 Too Many Requests")` instead of `None`, because
    /// the successful turn ran `set_last_error` instead of `clear_last_error`.
    #[tokio::test]
    async fn a_real_successful_turn_clears_a_stale_last_error() {
        let state = test_state();
        let session_id = mint(&state).await;

        {
            let mut sessions = state.sessions.lock().await;
            let entry = sessions.get_mut(&session_id).expect("the session");
            entry.last_error = Some("429 Too Many Requests".to_string());
        }

        handle_request(
            ClientRequest::Prompt(PromptRequest::text(session_id.clone(), "hello".to_string())),
            &state,
        )
        .await
        .expect("prompt is accepted");
        wait_for_turn_to_finish(&state, &session_id).await;

        // The error is cleared once the turn has stopped counting as running.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while state.sessions.lock().await[&session_id]
                .last_error
                .is_some()
            {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a turn that actually ran and succeeded is what says the trouble is over");
    }

    #[tokio::test]
    async fn list_sessions_returns_only_the_sessions_working_in_cwd() {
        let state = test_state();
        let here = std::env::temp_dir();
        let in_here = mint_with(&state, json!({ "cwd": here })).await;
        let _elsewhere = mint_with(&state, json!({ "cwd": "/" })).await;

        let params = ListSessionsRequest::new().cwd(here);
        let listed = list_sessions(params, &state)
            .await
            .expect("the list is served");
        let result: ListSessionsResponse = serde_json::from_value(listed).expect("it decodes");

        let ids: Vec<String> = result.sessions.into_iter().map(|row| row.id).collect();
        assert_eq!(ids, [in_here]);
    }

    #[tokio::test]
    async fn list_sessions_refuses_a_relative_cwd() {
        let state = test_state();
        let params = ListSessionsRequest::new().cwd(PathBuf::from("work"));
        let refused = list_sessions(params, &state).await.expect_err("refused");
        assert_eq!(refused.code, error_code::INVALID_PARAMS);
    }

    /// A snapshot with no sequence cannot be ordered against the pushes it
    /// races. `open_session` already carries the one its transcript reflects;
    /// the session list snapshot needs the same, or a stale list silently overwrites
    /// a newer row.
    #[tokio::test]
    async fn list_sessions_carries_the_sequence_its_snapshot_reflects() {
        let state = test_state();
        let _ = mint(&state).await;

        let listed = list_sessions(ListSessionsRequest::default(), &state)
            .await
            .expect("the list is served");
        let result: ListSessionsResponse = serde_json::from_value(listed).expect("it decodes");

        let current = state.sequences.session_list();
        assert_eq!(
            result.seq(),
            current,
            "the snapshot names the session list sequence it was taken at"
        );
    }

    /// The test above pins the *value* `seq` carries; it cannot tell a
    /// sequence read under the lock from one read after it dropped, because
    /// nothing races it. This pins the *ordering*: `list_sessions` must not
    /// be able to hand back a `seq` sampled once `sessions` is free to move
    /// again, or a concurrent writer could land between the snapshot and the
    /// sequence naming it — the same race `open_session` closed for its own
    /// pair, one step further along.
    ///
    /// **Forced, not raced for** — the same discipline
    /// `publishing_a_session_holds_the_lock_across_the_send` uses for the
    /// identical shape of claim. `list_stall` holds `list_sessions` open
    /// exactly where the sequence is read, still inside the `sessions`
    /// critical section; this test then tries, on a real multi-threaded
    /// runtime, to acquire `state.sessions` from a second task while the
    /// first is parked there. Against the code as written, that second task
    /// cannot proceed. Against a version where the sequence read has moved
    /// past `drop(sessions)` — checked by mutation: see the task report —
    /// the lock would already be free by the time the stall is reached, and
    /// the second task would acquire it immediately.
    #[tokio::test(flavor = "multi_thread")]
    async fn list_sessions_holds_the_lock_across_the_sequence_read() {
        let state = test_state();
        let _ = mint(&state).await;

        let armed = state.stalls.list.arm();
        let listing = tokio::spawn({
            let state = Arc::clone(&state);
            async move { list_sessions(ListSessionsRequest::default(), &state).await }
        });
        // Waits for `list_sessions` to have genuinely reached the seam — not
        // a guess about timing, an actual signal from inside it.
        armed.reached().await;

        // Still inside the `sessions` critical section. Bounded: the claim is that this cannot
        // succeed while `list_sessions` is held, so a passing run must time out, not hang.
        let blocked =
            tokio::time::timeout(std::time::Duration::from_millis(200), state.sessions.lock())
                .await;
        assert!(
            blocked.is_err(),
            "a second task acquired `sessions` while the sequence had not yet been read under \
             it — the snapshot and the sequence naming it are not one critical section"
        );

        armed.release();
        listing
            .await
            .expect("the stalled call completes once released")
            .expect("the list is served");

        // And now that the call has returned, the lock is free again —
        // ruling out a version that simply never releases it.
        let _freed =
            tokio::time::timeout(std::time::Duration::from_millis(200), state.sessions.lock())
                .await
                .expect("the lock frees once list_sessions has actually returned");
    }

    #[tokio::test]
    async fn a_generated_title_leaves_a_persons_title_alone() {
        let state = test_state();
        let session_id = mint(&state).await;
        let set = |title: &str, generated: bool| {
            let request = SetSessionTitleRequest::new(session_id.clone(), title.to_string());
            ClientRequest::SetTitle(if generated {
                uniji_protocol::session::generated_title(request)
            } else {
                request
            })
        };
        let stored = |answer: Value| {
            serde_json::from_value::<SetSessionTitleResponse>(answer)
                .expect("a title")
                .title
        };

        let answer = handle_request(set("Fix the parser", true), &state)
            .await
            .expect("a generated title is accepted");
        assert_eq!(stored(answer), "Fix the parser");
        assert_eq!(
            state.sessions.lock().await[&session_id].label_origin,
            LabelOrigin::Generated
        );

        handle_request(set("Mine", false), &state)
            .await
            .expect("a person's title is accepted");
        let answer = handle_request(set("Another guess", true), &state)
            .await
            .expect("a generated title over a person's is answered");
        assert_eq!(stored(answer), "Mine");
        let entry = &state.sessions.lock().await[&session_id];
        assert_eq!(
            (entry.label.as_str(), entry.label_origin),
            ("Mine", LabelOrigin::Renamed)
        );
    }

    #[tokio::test]
    async fn a_renamed_session_lists_under_its_new_label() {
        let state = test_state();
        let session_id = mint(&state).await;

        handle_request(
            ClientRequest::SetTitle(SetSessionTitleRequest::new(
                session_id.clone(),
                "auth work".to_string(),
            )),
            &state,
        )
        .await
        .expect("rename is accepted");

        // Asserted through `list_sessions`, since `SessionInfo.title` is what a client reads.
        let listed = handle_request(
            ClientRequest::ListSessions(ListSessionsRequest::default()),
            &state,
        )
        .await
        .expect("lists");
        let sessions =
            serde_json::from_value::<uniji_protocol::session::ListSessionsResponse>(listed)
                .expect("a session list")
                .sessions;
        assert_eq!(
            sessions
                .iter()
                .find(|session| session.id == session_id)
                .expect("the session is listed")
                .title,
            "auth work"
        );
    }

    #[tokio::test]
    async fn renaming_leaves_the_label_ordinal_alone() {
        let state = test_state();
        let session_id = mint(&state).await;

        handle_request(
            ClientRequest::SetTitle(SetSessionTitleRequest::new(
                session_id.clone(),
                "auth work".to_string(),
            )),
            &state,
        )
        .await
        .expect("rename is accepted");

        assert_eq!(
            state
                .sessions
                .lock()
                .await
                .get(&session_id)
                .expect("the session")
                .label_n,
            1,
            "the ordinal `next_label` mints from must survive a rename"
        );
    }

    #[tokio::test]
    async fn renaming_an_unknown_session_is_refused() {
        let state = test_state();

        let error = handle_request(
            ClientRequest::SetTitle(SetSessionTitleRequest::new(
                "nope".to_string(),
                "auth work".to_string(),
            )),
            &state,
        )
        .await
        .expect_err("an unknown session is refused");

        assert_eq!(error, RpcError::unknown_session("nope"));
    }

    #[tokio::test]
    async fn an_empty_or_oversized_title_is_refused() {
        let state = test_state();
        let session_id = mint(&state).await;
        let before = state
            .sessions
            .lock()
            .await
            .get(&session_id)
            .expect("the session")
            .label
            .clone();

        let oversized = "x".repeat(201);
        for title in ["", "   ", oversized.as_str()] {
            let error = handle_request(
                ClientRequest::SetTitle(SetSessionTitleRequest::new(
                    session_id.clone(),
                    title.to_string(),
                )),
                &state,
            )
            .await
            .expect_err("an empty or over-cap title is refused");
            assert_eq!(error.code, error_code::INVALID_PARAMS);
        }

        // Refused means unchanged, not partially applied.
        assert_eq!(
            state
                .sessions
                .lock()
                .await
                .get(&session_id)
                .expect("the session")
                .label,
            before
        );
    }

    #[tokio::test]
    async fn the_trusted_profile_is_granted_rename() {
        let state = test_state();
        let mut promoted = None;
        initialize_as(Profile::Trusted, &mut promoted, &state).await;

        let response = handle_line(
            &request(
                2,
                method::SET_TITLE,
                json!({"sessionId": "abc", "title": "x"}),
            ),
            &mut promoted,
            &state,
        )
        .await
        .expect("answered");

        // It reached the session list, which is the claim: no session by that
        // name, rather than no permission to ask.
        assert_eq!(error_of(&response), &RpcError::unknown_session("abc"));
        assert_ne!(error_of(&response).code, error_code::METHOD_NOT_GRANTED);
    }

    #[tokio::test]
    async fn the_trusted_profile_is_granted_elicitation_respond() {
        let state = test_state();
        let mut promoted = None;
        initialize_as(Profile::Trusted, &mut promoted, &state).await;

        let response = handle_line(
            &request(
                2,
                method::ELICITATION_RESPOND,
                json!({"elicitationId": "elicitation-9", "response": {"action": "decline"}}),
            ),
            &mut promoted,
            &state,
        )
        .await
        .expect("answered");

        assert_eq!(error_of(&response).code, error_code::UNKNOWN_ELICITATION);
    }
    /// The claim the whole design rests on: a record's `seq` is its ordinal in
    /// the file. Asserted against the file itself rather than against a second
    /// counter, because two counters agreeing is exactly the thing this is not.
    #[tokio::test]
    async fn a_records_seq_is_its_ordinal_in_the_file() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
        let session_id = "stub:1:s";
        let transcript = Arc::new(Transcript::held(Vec::new()));

        crate::transcript::persist_header(
            &state,
            &crate::transcript::SessionHeader {
                version: crate::stored::FORMAT_VERSION,
                session_id: session_id.to_string(),
                label: "Session 1".to_string(),
                label_n: 1,
                adapter: "stub".to_string(),
                generation: 1,
                created_at: 1,
                acp_session_id: None,
                cwd: None,
                worktree: None,
                repo: None,
                notify: true,
                scripted: false,
                unattended: false,
                parent: None,
            },
        )
        .await;
        for text in ["one", "two", "three"] {
            record_entry(&state, session_id, &transcript, user_text(text)).await;
        }

        let contents = tokio::fs::read_to_string(
            dir.path()
                .join(crate::transcript::transcript_file_name(session_id)),
        )
        .await
        .expect("the transcript exists");

        // Header + three entries: four lines, and the counter says four.
        assert_eq!(contents.lines().count(), 4);
        assert_eq!(state.sequences.session(session_id).await.current().await, 4);
    }

    #[tokio::test]
    async fn prompt_suggestions_reach_only_a_connection_that_declares_them() {
        let state = test_state();
        let suggestions = SequencedEvent::unsequenced(Event::SessionPromptSuggestionsUpdate(
            uniji_protocol::prompt::SessionPromptSuggestionsUpdateNotification {
                session_id: "a".to_string(),
                suggestions: Vec::new(),
            },
        ));
        let mut declaring = None;
        initialize(&mut declaring, &state).await;
        let mut declaring = declaring.expect("promoted");
        activate(&mut declaring, "a");
        assert!(delivered_to(&declaring, &suggestions));

        let mut params = initialize_params(Profile::Client);
        if let Some(capabilities) = params["capabilities"].as_object_mut() {
            capabilities.remove("session");
        }
        let mut silent = None;
        handle_line(&request(1, method::INITIALIZE, params), &mut silent, &state).await;
        let mut silent = silent.expect("promoted");
        activate(&mut silent, "a");
        assert!(!delivered_to(&silent, &suggestions));
    }

    /// `docs/protocol/subscriptions.md` § What a connection receives
    #[tokio::test]
    async fn a_connection_receives_the_session_list_and_the_sessions_active_on_it() {
        let state = test_state();
        let mut promoted = None;
        initialize(&mut promoted, &state).await;
        let mut connection = promoted.expect("promoted");
        let heard = |connection: &Promoted, event| {
            delivered_to(connection, &SequencedEvent::unsequenced(event))
        };

        assert!(connection.delivery.topics().is_none(), "nothing was named");
        assert!(heard(&connection, session_list_event()));
        assert!(heard(&connection, stub::changed()));
        assert!(!heard(&connection, session_event("a")));

        activate(&mut connection, "a");
        assert!(heard(&connection, session_event("a")));
        assert!(!heard(&connection, session_event("b")));
    }

    /// A session's events follow its activity, so its topic is not one a connection names.
    #[tokio::test]
    async fn a_session_topic_is_refused() {
        let state = test_state();
        let mut promoted = None;
        initialize(&mut promoted, &state).await;
        state.sessions.lock().await.insert(
            "a".to_string(),
            entry_for("a", Arc::new(Transcript::held(Vec::new()))),
        );

        for topic in ["session:a", "session:never-existed"] {
            let error = dispatch(
                method::SUBSCRIBE,
                json!({"topic": topic}),
                &mut promoted,
                &state,
            )
            .await
            .expect_err("a session topic is refused");
            assert_eq!(error.code, error_code::INVALID_PARAMS, "{topic}");
        }
        let connection = promoted.expect("promoted");
        assert!(
            connection.delivery.topics().is_none(),
            "nothing was recorded"
        );
        assert!(!delivered_to(
            &connection,
            &SequencedEvent::unsequenced(session_event("a"))
        ));
    }

    #[tokio::test]
    async fn an_unknown_topic_is_refused_rather_than_silently_accepted() {
        let state = test_state();
        let mut promoted = None;
        initialize(&mut promoted, &state).await;

        let error = dispatch(
            method::SUBSCRIBE,
            json!({"topic": "readouts:usage"}),
            &mut promoted,
            &state,
        )
        .await
        .expect_err("an unknown topic is refused");

        assert_eq!(error.code, error_code::INVALID_PARAMS);
    }

    #[tokio::test]
    async fn the_session_list_is_subscribed_as_sessions() {
        let state = test_state();
        let mut promoted = None;
        initialize(&mut promoted, &state).await;

        dispatch(
            method::SUBSCRIBE,
            json!({"topic": "sessions"}),
            &mut promoted,
            &state,
        )
        .await
        .expect("the session list's topic is `sessions`");
    }

    /// The reply names the session list's count.
    #[tokio::test]
    async fn a_subscription_answers_its_topics_current_seq() {
        let state = test_state();
        state.publish(session_event_on_the_list(1));
        let mut promoted = None;
        initialize(&mut promoted, &state).await;
        let result = dispatch(
            method::SUBSCRIBE,
            json!({"topic": "sessions"}),
            &mut promoted,
            &state,
        )
        .await
        .expect("subscribed");
        assert_eq!(
            result,
            json!({"topic": "sessions", "seq": state.session_list_seq()})
        );
    }

    /// `open_session` hands back the sequence number its snapshot reflects —
    /// the field that closes the duplicate-entry defect.
    #[tokio::test]
    async fn open_session_carries_the_sequence_its_snapshot_reflects() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
        let session_id = "stub:1:s";
        let transcript = Arc::new(Transcript::held(Vec::new()));
        for text in ["one", "two"] {
            record_entry(&state, session_id, &transcript, user_text(text)).await;
        }
        state.sessions.lock().await.insert(
            session_id.to_string(),
            SessionEntry {
                last_prompt_at: None,
                label_origin: LabelOrigin::Ordinal,
                label: "Session 1".to_string(),
                label_n: 1,
                adapter: "stub".to_string(),
                generation: 1,
                created_at: 1,
                acp_session_id: None,
                cwd: None,
                repo: None,
                worktree: None,
                source_worktree: None,
                errored: false,
                prompt_tx: None,
                binding: Arc::new(Mutex::new(())),
                admission: Arc::default(),
                turn: None,
                transcript: Arc::clone(&transcript),
                last_activity_at: None,
                last_error: None,
                config: crate::config::SessionConfig::default(),
                config_handle: None,
                steer_handle: None,
                prompt_capabilities: None,
                forks: false,
                system_prompt: None,
                system_prompt_offer: None,
                client_setup: crate::client_setup::ClientSetup::default(),
                setup_offer: uniji_protocol::session::SetupOffer::default(),
                started_with_config: false,
                archived_at: None,
                usage: None,
                available_commands: Vec::new(),
                async_tasks: crate::air_tasks::AsyncTasks::default(),
                prompt_suggestions: crate::air_suggestions::Predicted::default(),
                message_hops: 0,
                unread_since: None,
                pending_context_lost: None,
                pending_worktree_recut: None,
                mark: uniji_protocol::session::SessionMark::Unmarked,
                archive_armed: false,
                needs_user: None,
                needs_user_after: None,
                notify: true,
                scripted: false,
                unattended: false,
                parent: None,
            },
        );

        let opened = handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: session_id.to_string(),
                limit: None,
            }),
            &state,
        )
        .await
        .expect("the session opens");
        let opened: OpenSessionResponse = serde_json::from_value(opened).expect("decodes");

        assert_eq!(opened.transcript.len(), 2);
        assert_eq!(
            opened.seq, 2,
            "the snapshot holds both records, so it reflects seq 2"
        );
    }

    /// A subscription begins at the sequence it was answered with, so the
    /// broadcast of a record at or below it, already queued in this
    /// connection's receiver since promotion, is dropped: a snapshot carries it.
    #[tokio::test]
    async fn a_subscription_drops_events_at_or_below_its_replys_seq() {
        let state = test_state();
        state.publish(session_event_on_the_list(1));
        state.publish(session_event_on_the_list(2));
        let mut promoted = None;
        initialize(&mut promoted, &state).await;
        let result = dispatch(
            method::SUBSCRIBE,
            json!({"topic": "sessions"}),
            &mut promoted,
            &state,
        )
        .await
        .expect("subscribed");
        let through = result["seq"].as_u64().expect("a seq");
        let connection = promoted.expect("promoted");

        let listed = |seq| SequencedEvent::at(session_event_on_the_list(seq), seq);
        assert!(!delivered_to(&connection, &listed(through)));
        assert!(
            delivered_to(&connection, &listed(through + 1)),
            "past the reply's seq, live"
        );
    }

    /// A client end of a served connection, reading one JSON frame per line.
    struct Wire {
        lines: tokio::io::Lines<tokio::io::BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>,
        write: tokio::io::WriteHalf<tokio::io::DuplexStream>,
    }

    impl Wire {
        async fn open(state: &Arc<SharedState>) -> Self {
            let params =
                serde_json::to_value(uniji_protocol::initialize::InitializeRequest::uniji_client(
                    uniji_protocol::initialize::Implementation::new("test", "0.0.0"),
                ))
                .expect("encodes");
            Self::open_with(state, params).await
        }

        async fn open_acp(state: &Arc<SharedState>) -> Self {
            let params = json!({"protocolVersion": 2, "info": {"name": "zed", "version": "0.0.0"}});
            Self::open_with(state, params).await
        }

        async fn open_with(state: &Arc<SharedState>, params: Value) -> Self {
            use tokio::io::AsyncBufReadExt as _;
            let (client, server) = tokio::io::duplex(1 << 20);
            let (server_read, server_write) = tokio::io::split(server);
            tokio::spawn(serve_connection(
                ByteLines::new(server_read),
                ByteSink(server_write),
                Arc::clone(state),
            ));
            let (read, write) = tokio::io::split(client);
            let mut wire = Self {
                lines: tokio::io::BufReader::new(read).lines(),
                write,
            };
            wire.send(
                json!({"jsonrpc": "2.0", "id": 1, "method": method::INITIALIZE, "params": params}),
            )
            .await;
            wire.read_until("the handshake reply", |frames| answers(frames, 1).is_some())
                .await;
            wire
        }

        async fn send(&mut self, frame: Value) {
            self.send_raw(&frame.to_string()).await;
        }

        async fn send_raw(&mut self, frame: &str) {
            use tokio::io::AsyncWriteExt as _;
            let line = format!("{frame}\n");
            self.write.write_all(line.as_bytes()).await.expect("writes");
        }

        async fn next_within(&mut self, wait: std::time::Duration) -> Option<Value> {
            let line = tokio::time::timeout(wait, self.lines.next_line())
                .await
                .ok()?
                .expect("reads")?;
            Some(serde_json::from_str(&line).expect("a JSON frame"))
        }

        async fn read_until(&mut self, what: &str, done: impl Fn(&[Value]) -> bool) -> Vec<Value> {
            const DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);
            let deadline = tokio::time::Instant::now() + DEADLINE;
            let mut frames = Vec::new();
            while !done(&frames) {
                let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                match self.next_within(left).await {
                    Some(frame) => frames.push(frame),
                    None => panic!("waited {DEADLINE:?} for {what}; got {frames:?}"),
                }
            }
            frames
        }

        /// Like `read_until`, then any extra frame that arrives within a quiet
        /// window, so the caller's assertion sees it.
        async fn read_settled(
            &mut self,
            what: &str,
            done: impl Fn(&[Value]) -> bool,
        ) -> Vec<Value> {
            const QUIET: std::time::Duration = std::time::Duration::from_millis(300);
            let mut frames = self.read_until(what, done).await;
            while let Some(frame) = self.next_within(QUIET).await {
                frames.push(frame);
            }
            frames
        }

        async fn expect_frames(&mut self, count: usize) -> Vec<Value> {
            self.read_settled(&format!("{count} frame(s)"), |frames| frames.len() >= count)
                .await
        }
    }

    #[tokio::test]
    async fn an_event_being_forwarded_precedes_a_repeated_initialize_result() {
        let state = test_state();
        let mut wire = Wire::open(&state).await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let stall = state.stalls.forward.arm();
        state.publish(Event::SessionDeleted(
            uniji_protocol::session::SessionDeletedNotification {
                session_id: "s1".to_string(),
            },
        ));
        stall.reached().await;

        wire.send(
            json!({"jsonrpc": "2.0", "id": 2, "method": method::INITIALIZE,
            "params": {"protocolVersion": 2, "info": {"name": "acp", "version": "0"}}}),
        )
        .await;
        let early = wire
            .next_within(std::time::Duration::from_millis(200))
            .await;
        assert_eq!(
            early, None,
            "the result waits for the event being forwarded"
        );
        stall.release();

        let frames = wire.expect_frames(2).await;
        assert_eq!(
            frames[0]["method"], "_sh.uniji/session/deleted",
            "{frames:?}"
        );
        assert_eq!(answers(&frames, 2), Some(1), "{frames:?}");
    }

    fn answers(frames: &[Value], id: u64) -> Option<usize> {
        frames.iter().position(|frame| frame["id"] == id)
    }

    fn says(frame: &Value, text: &str) -> bool {
        frame["method"] == "session/update" && frame.to_string().contains(text)
    }

    async fn prompted(wire: &mut Wire, id: u64, session_id: &str, text: &str) -> Vec<Value> {
        wire.send(json!({"jsonrpc": "2.0", "id": id, "method": method::PROMPT,
            "params": {"sessionId": session_id, "prompt": [{"type": "text", "text": text}]}}))
            .await;
        wire.read_until("the prompt's turn to end", |frames| {
            answers(frames, id).is_some()
                && frames.iter().any(|frame| {
                    frame["params"]["sessionId"] == session_id
                        && frame["params"]["update"]["sessionUpdate"] == "state_update"
                        && frame["params"]["update"]["stopReason"].is_string()
                })
        })
        .await
    }

    async fn created(wire: &mut Wire, id: u64) -> String {
        wire.send(
            json!({"jsonrpc": "2.0", "id": id, "method": method::NEW_SESSION,
            "params": {"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}}),
        )
        .await;
        let frames = wire
            .read_until("the new session", |frames| answers(frames, id).is_some())
            .await;
        let reply = &frames[answers(&frames, id).expect("answered")];
        reply["result"]["sessionId"]
            .as_str()
            .expect("a session id")
            .to_owned()
    }

    async fn quiet(wire: &mut Wire) -> Vec<Value> {
        let mut frames = Vec::new();
        while let Some(frame) = wire
            .next_within(std::time::Duration::from_millis(300))
            .await
        {
            frames.push(frame);
        }
        frames
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_acp_client_hears_a_session_from_its_resume_to_its_close() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
        let mut uniji = Wire::open(&state).await;
        let mut acp = Wire::open_acp(&state).await;

        let session_id = created(&mut uniji, 2).await;
        let first = prompted(&mut uniji, 3, &session_id, "first-prompt").await;
        assert!(first.iter().any(|frame| says(frame, "first-prompt")));
        assert!(
            first
                .iter()
                .any(|frame| frame["method"] == "_sh.uniji/session/changed"),
            "a Uniji client still reads the sessions topic: {first:#?}"
        );
        assert_eq!(quiet(&mut acp).await, Vec::<Value>::new());

        acp.send(json!({"jsonrpc": "2.0", "id": 2, "method": method::RESUME,
            "params": {"sessionId": session_id, "replayFrom": {"type": "start"}}}))
            .await;
        let resumed = acp
            .read_until("the resume reply", |frames| answers(frames, 2).is_some())
            .await;
        let reply = answers(&resumed, 2).expect("answered");
        assert!(resumed[reply].get("result").is_some(), "{resumed:#?}");
        assert!(
            resumed[..reply]
                .iter()
                .any(|frame| says(frame, "first-prompt")),
            "the replay precedes the reply: {resumed:#?}"
        );

        prompted(&mut uniji, 4, &session_id, "second-prompt").await;
        let live = acp
            .read_until("the second prompt", |frames| {
                frames.iter().any(|frame| says(frame, "second-prompt"))
            })
            .await;
        let live = [live, quiet(&mut acp).await].concat();
        assert!(
            live.iter().all(|frame| frame["method"] == "session/update"
                && frame["params"]["sessionId"] == session_id),
            "only the resumed session's updates: {live:#?}"
        );

        acp.send(json!({"jsonrpc": "2.0", "id": 3, "method": method::CLOSE,
            "params": {"sessionId": session_id}}))
            .await;
        acp.read_until("the close reply", |frames| answers(frames, 3).is_some())
            .await;
        quiet(&mut acp).await;
        prompted(&mut uniji, 5, &session_id, "third-prompt").await;
        assert_eq!(quiet(&mut acp).await, Vec::<Value>::new());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_acp_client_s_escaped_resume_and_close_still_set_up_and_end_delivery() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
        let mut uniji = Wire::open(&state).await;
        let mut acp = Wire::open_acp(&state).await;
        let session_id = created(&mut uniji, 2).await;

        let resume = format!(
            r#"{{"jsonrpc":"2.0","id":2,"method":"session/\u0072esume","params":{{"sessionId":"{session_id}"}}}}"#
        );
        acp.send_raw(&resume).await;
        acp.read_until("the resume reply", |frames| answers(frames, 2).is_some())
            .await;
        prompted(&mut uniji, 3, &session_id, "heard-prompt").await;
        acp.read_until("the prompt", |frames| {
            frames.iter().any(|frame| says(frame, "heard-prompt"))
        })
        .await;

        let close = format!(
            r#"{{"jsonrpc":"2.0","id":3,"method":"session/\u0063lose","params":{{"sessionId":"{session_id}"}}}}"#
        );
        acp.send_raw(&close).await;
        acp.read_until("the close reply", |frames| answers(frames, 3).is_some())
            .await;
        quiet(&mut acp).await;
        prompted(&mut uniji, 4, &session_id, "unheard-prompt").await;
        assert_eq!(quiet(&mut acp).await, Vec::<Value>::new());
    }

    fn modes_adapter(
        modes: &crate::testing::ModeLog,
    ) -> Vec<(String, crate::adapter::AdapterRunner)> {
        vec![(
            "stub".to_string(),
            crate::testing::modes_stub_runner("stub-session", modes.clone()),
        )]
    }

    fn mode_starting_at(value: &str) -> Value {
        json!([{"configId": crate::config::MODE_CONFIG_ID, "type": "id", "value": value}])
    }

    fn mode_in(result: &Value) -> Option<&str> {
        result["configOptions"]
            .as_array()?
            .iter()
            .find(|option| option["configId"] == crate::config::MODE_CONFIG_ID)?["currentValue"]
            .as_str()
    }

    fn is_config_update(frame: &Value) -> bool {
        frame["params"]["update"]["sessionUpdate"] == "config_option_update"
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_starting_value_list_acp_fails_whole_is_refused_and_starts_nothing() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let modes = crate::testing::ModeLog::new();
        let (state, _events) = harness_at(dir.path().to_path_buf(), modes_adapter(&modes));
        let mut acp = Wire::open_acp(&state).await;
        let refused = [
            json!([{"configId": "mode", "type": "id"}]),
            json!([{"configId": "mode", "type": "boolean", "value": "plan"}]),
            json!([{"configId": "mode", "type": "id", "value": "plan"},
                   {"configId": "mode", "type": "id", "value": "normal"}]),
        ];
        for (id, config_options) in (2u64..).zip(refused) {
            acp.send(
                json!({"jsonrpc": "2.0", "id": id, "method": method::NEW_SESSION,
                "params": {"configOptions": config_options,
                           "_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}}),
            )
            .await;
            let frames = acp
                .read_until("the refusal", |frames| answers(frames, id).is_some())
                .await;
            let reply = &frames[answers(&frames, id).expect("answered")];
            assert_eq!(
                reply["error"]["code"],
                error_code::INVALID_PARAMS,
                "{reply}"
            );
        }
        assert!(state.sessions.lock().await.is_empty());
        assert_eq!(modes.selected(), Vec::<String>::new());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_acp_client_hears_no_config_update_for_the_values_it_started_with() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let modes = crate::testing::ModeLog::new();
        let (state, _events) = harness_at(dir.path().to_path_buf(), modes_adapter(&modes));
        let mut acp = Wire::open_acp(&state).await;
        acp.send(
            json!({"jsonrpc": "2.0", "id": 2, "method": method::NEW_SESSION,
            "params": {"configOptions": mode_starting_at(crate::testing::MODES[1].0),
                       "_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}}),
        )
        .await;
        let frames = acp
            .read_until("the new session", |frames| answers(frames, 2).is_some())
            .await;
        let reply = &frames[answers(&frames, 2).expect("answered")];
        assert_eq!(mode_in(&reply["result"]), Some(crate::testing::MODES[1].0));
        assert_eq!(
            modes.selected(),
            vec![crate::testing::MODES[1].0.to_string()]
        );
        let heard = [frames.clone(), quiet(&mut acp).await].concat();
        assert!(!heard.iter().any(is_config_update), "{heard:#?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_resume_takes_its_values_before_its_replay_and_tells_the_others() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let modes = crate::testing::ModeLog::new();
        let (state, _events) = harness_at(dir.path().to_path_buf(), modes_adapter(&modes));
        let mut uniji = Wire::open(&state).await;
        let session_id = created(&mut uniji, 2).await;
        prompted(&mut uniji, 3, &session_id, "first-prompt").await;
        quiet(&mut uniji).await;

        let mut acp = Wire::open_acp(&state).await;
        acp.send(json!({"jsonrpc": "2.0", "id": 2, "method": method::RESUME,
            "params": {"sessionId": session_id, "replayFrom": {"type": "start"},
                       "configOptions": mode_starting_at(crate::testing::MODES[1].0)}}))
            .await;
        let first = acp
            .next_within(std::time::Duration::from_secs(10))
            .await
            .expect("the replay");
        assert_eq!(first["method"], "session/update", "{first}");
        assert_eq!(
            modes.selected(),
            vec![crate::testing::MODES[1].0.to_string()],
            "the value is taken before the replay starts"
        );
        let frames = acp
            .read_until("the resume reply", |frames| answers(frames, 2).is_some())
            .await;
        let reply = &frames[answers(&frames, 2).expect("answered")];
        assert_eq!(mode_in(&reply["result"]), Some(crate::testing::MODES[1].0));
        let heard = [vec![first], frames.clone(), quiet(&mut acp).await].concat();
        assert!(!heard.iter().any(is_config_update), "{heard:#?}");
        assert!(
            quiet(&mut uniji).await.iter().any(is_config_update),
            "another connection hears the change"
        );
    }

    #[test]
    fn a_subscribe_spelled_with_an_escaped_letter_still_changes_topics() {
        assert!(changes_topics(
            r#"{"jsonrpc":"2.0","id":3,"method":"_sh.uniji/\u0073ubscribe","params":{"topic":"sessions"}}"#
        ));
        assert!(changes_topics(
            r#"{"jsonrpc":"2.0","id":3,"method":"_sh.uniji\/subscribe","params":{"topic":"sessions"}}"#
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_acp_client_hears_the_session_it_created_and_no_other() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
        let mut uniji = Wire::open(&state).await;
        let mut acp = Wire::open_acp(&state).await;

        let own = created(&mut acp, 2).await;
        let other = created(&mut uniji, 2).await;
        prompted(&mut uniji, 3, &other, "other-prompt").await;
        let heard = prompted(&mut acp, 3, &own, "own-prompt").await;
        let heard = [heard, quiet(&mut acp).await].concat();
        assert!(heard.iter().any(|frame| says(frame, "own-prompt")));
        assert!(
            heard
                .iter()
                .filter(|frame| frame.get("method").is_some())
                .all(|frame| frame["params"]["sessionId"] == own.as_str()),
            "{heard:#?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_uniji_client_that_subscribed_reads_what_it_read_before() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
        let mut uniji = Wire::open(&state).await;
        let mut listing = Wire::open(&state).await;
        listing
            .send(
                json!({"jsonrpc": "2.0", "id": 2, "method": method::SUBSCRIBE,
                "params": {"topic": "sessions"}}),
            )
            .await;
        listing
            .read_until("the subscription", |frames| answers(frames, 2).is_some())
            .await;

        let session_id = created(&mut uniji, 2).await;
        prompted(&mut uniji, 3, &session_id, "first-prompt").await;
        let listed = quiet(&mut listing).await;
        assert!(
            listed
                .iter()
                .any(|frame| frame["method"] == "_sh.uniji/session/changed")
        );
        assert!(
            listed
                .iter()
                .all(|frame| frame["method"] != "session/update"),
            "{listed:#?}"
        );
    }

    #[tokio::test]
    async fn an_event_landing_while_an_acp_client_sets_up_its_session_is_held_then_delivered() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
        let (_connection, asked) = Connection::opened(&state, None);
        let verb = SetUpVerb::Resumed("s1".into());
        let mut delivery = Delivery::promoted(false);
        delivery.setting_up(&verb);
        let delivering = |delivery: &Delivery| Delivering {
            profile: Some(Profile::Client),
            delivery: delivery.clone(),
            accounts: None,
            prompt_suggestions: false,
        };
        let (delivering_tx, delivering_rx) = tokio::sync::watch::channel(delivering(&delivery));
        let (outbound_tx, mut outbound_rx) = mpsc::channel(16);
        let listening = state.numbered.tx.receiver_count();
        tokio::spawn(push_loop(
            Arc::clone(&state),
            delivering_rx,
            asked,
            outbound_tx,
        ));
        while state.numbered.tx.receiver_count() == listening {
            tokio::task::yield_now().await;
        }
        let running = |session_id: &str| {
            Event::StateUpdate(uniji_protocol::prompt::StateUpdateNotification {
                session_id: session_id.to_string(),
                state: uniji_protocol::prompt::TurnState::Running,
                stop_reason: None,
                error: None,
            })
        };
        state.publish(running("s1"));
        state.publish(running("s2"));
        let early = tokio::time::timeout(std::time::Duration::from_millis(200), outbound_rx.recv());
        assert!(
            early.await.is_err(),
            "nothing leaves while the set-up is in flight"
        );

        delivery.answered(&verb, Some(&json!({})));
        delivering_tx
            .send(delivering(&delivery))
            .expect("the push task listens");
        state.publish(Event::StateUpdate(
            uniji_protocol::prompt::StateUpdateNotification::turn_ended(
                "s1".into(),
                "end_turn".into(),
                None,
            ),
        ));
        let mut states = Vec::new();
        while states.len() < 2 {
            let next = tokio::time::timeout(std::time::Duration::from_secs(5), outbound_rx.recv());
            let Ok(Some(Outbound::Peer { envelopes, .. })) = next.await else {
                panic!("no held event arrived: {states:?}");
            };
            for envelope in envelopes {
                let frame = serde_json::to_value(&envelope).expect("encodes");
                assert_eq!(frame["params"]["sessionId"], "s1", "{frame}");
                states.push(frame["params"]["update"]["state"].clone());
            }
        }
        assert_eq!(
            states,
            [json!("running"), json!("idle")],
            "held first, in order"
        );
    }

    #[test]
    fn a_replay_drops_the_live_transcript_it_reflects_and_keeps_a_permission() {
        let replayed_through = HashMap::from([(
            "s1".to_string(),
            ReplayCoverage {
                state: 5,
                transcript: 5,
            },
        )]);
        let turn_end =
            Event::StateUpdate(uniji_protocol::prompt::StateUpdateNotification::turn_ended(
                "s1".into(),
                "end_turn".into(),
                None,
            ));
        let permission = Event::from_notification(
            notification::PERMISSION_RESOLVED,
            json!({"sessionId": "s1", "permissionId": "p", "outcome": {"outcome": "cancelled"}}),
        )
        .expect("known")
        .expect("decodes");

        assert!(already_replayed(&replayed_through, &turn_end, 5));
        assert!(!already_replayed(&replayed_through, &turn_end, 6));
        assert!(!already_replayed(&replayed_through, &permission, 3));
    }

    fn seq_of(frame: &Value) -> Option<u64> {
        frame["result"]["seq"]
            .as_u64()
            .or_else(|| frame["result"]["_meta"]["sh.uniji/sessionList"]["seq"].as_u64())
            .or_else(|| frame["params"]["_meta"]["sh.uniji/seq"]["seq"].as_u64())
    }

    /// Whether the reply to `id` has arrived, followed by an event at `seq`.
    fn answered_then_seq(frames: &[Value], id: u64, seq: u64) -> bool {
        answers(frames, id).is_some_and(|reply| {
            frames[reply + 1..]
                .iter()
                .any(|frame| seq_of(frame) == Some(seq))
        })
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_record_and_a_state_change_landing_during_a_resume_replay_arrive_once() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
        let session_id = "stub:1:s";
        let transcript = Arc::new(Transcript::held(Vec::new()));
        record_entry(&state, session_id, &transcript, user_text("one")).await;
        state.sessions.lock().await.insert(
            session_id.to_string(),
            entry_for(session_id, Arc::clone(&transcript)),
        );
        let mut wire = Wire::open(&state).await;

        let stall = state.stalls.replay.arm(session_id);
        wire.send(json!({"jsonrpc": "2.0", "id": 2, "method": method::RESUME,
            "params": {"sessionId": session_id, "replayFrom": {"type": "start"}}}))
            .await;
        stall.reached().await;
        state.publish(Event::StateUpdate(
            uniji_protocol::prompt::StateUpdateNotification {
                session_id: session_id.to_string(),
                state: uniji_protocol::prompt::TurnState::Running,
                stop_reason: None,
                error: None,
            },
        ));
        record_entry(&state, session_id, &transcript, user_text("two")).await;
        stall.release();

        let frames = wire
            .read_settled("the resume reply", |frames| answers(frames, 2).is_some())
            .await;
        let mut whole: Vec<u64> = frames
            .iter()
            .filter(|frame| frame["params"]["_meta"]["sh.uniji/entry"]["op"] == "add")
            .filter_map(|frame| frame["params"]["_meta"]["sh.uniji/entry"]["id"].as_u64())
            .collect();
        whole.sort_unstable();
        assert_eq!(
            whole,
            [1, 2],
            "each entry once, the replay's and the one landing in it"
        );
        let last_state = frames
            .iter()
            .rfind(|frame| frame["params"]["update"]["sessionUpdate"] == "state_update")
            .map(|frame| frame["params"]["update"]["state"].clone());
        assert_eq!(last_state, Some(json!("running")), "{frames:#?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_state_change_landing_during_a_resume_replay_follows_replay_complete() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
        let session_id = "stub:1:s";
        let transcript = Arc::new(Transcript::held(Vec::new()));
        record_entry(&state, session_id, &transcript, user_text("one")).await;
        state.sessions.lock().await.insert(
            session_id.to_string(),
            entry_for(session_id, Arc::clone(&transcript)),
        );
        let mut wire = Wire::open(&state).await;

        let stall = state.stalls.replay.arm(session_id);
        wire.send(json!({"jsonrpc": "2.0", "id": 2, "method": method::RESUME,
            "params": {"sessionId": session_id, "replayFrom": {"type": "start"}}}))
            .await;
        stall.reached().await;
        state.publish(Event::StateUpdate(
            uniji_protocol::prompt::StateUpdateNotification {
                session_id: session_id.to_string(),
                state: uniji_protocol::prompt::TurnState::Running,
                stop_reason: None,
                error: None,
            },
        ));
        stall.release();

        let frames = wire
            .read_settled("the resume reply", |frames| answers(frames, 2).is_some())
            .await;
        let tag = |frame: &Value| frame["params"]["update"]["sessionUpdate"].clone();
        let markers: Vec<usize> = (0..frames.len())
            .filter(|&at| tag(&frames[at]) == "replay_complete")
            .collect();
        let [marker] = markers[..] else {
            panic!("one replay_complete, not {markers:?}: {frames:#?}");
        };
        let running = frames
            .iter()
            .position(|frame| frame["params"]["update"]["state"] == "running")
            .expect("the live state change");
        assert!(
            marker < running,
            "the live state overtook the marker: {frames:#?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_notice_raised_while_a_replaying_resume_is_dispatched_follows_replay_complete() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
        let session_id = "stub:1:s";
        let transcript = Arc::new(Transcript::held(Vec::new()));
        record_entry(&state, session_id, &transcript, user_text("one")).await;
        let mut archived = entry_for(session_id, Arc::clone(&transcript));
        archived.archived_at = Some(1);
        state
            .sessions
            .lock()
            .await
            .insert(session_id.to_string(), archived);
        let mut wire = Wire::open(&state).await;

        let stall = state.stalls.publish.arm(session_id);
        wire.send(json!({"jsonrpc": "2.0", "id": 2, "method": method::RESUME,
            "params": {"sessionId": session_id, "replayFrom": {"type": "start"}}}))
            .await;
        stall.reached().await;
        state.publish(Event::SessionNotice(
            uniji_protocol::prompt::SessionNoticeNotification {
                session_id: session_id.to_string(),
                notice: v2::Notice::new(v2::NoticeSeverity::Warning, "raised mid-resume"),
            },
        ));
        stall.release();

        let frames = wire
            .read_settled("the resume reply", |frames| answers(frames, 2).is_some())
            .await;
        let at = |tag: &str| {
            frames
                .iter()
                .position(|frame| frame["params"]["update"]["sessionUpdate"] == tag)
                .unwrap_or_else(|| panic!("no {tag}: {frames:#?}"))
        };
        assert!(
            at("replay_complete") < at("notice"),
            "the notice overtook the marker: {frames:#?}"
        );
    }

    #[tokio::test]
    async fn a_session_gone_before_its_replay_fails_the_resume() {
        let (go, _going) = tokio::sync::oneshot::channel();
        let (done, written) = tokio::sync::oneshot::channel();
        let gone = replay(&"s".to_string(), Replaying::History, &test_state())
            .await
            .expect_err("an unknown session replays nothing, not an empty history");
        assert_eq!(gone.code, uniji_protocol::error_code::RESOURCE_NOT_FOUND);
        done.send(Err(gone)).expect("unread");
        let held = HeldReplay { go, written };
        let refused = held.write().await.expect_err("refused");
        assert_eq!(refused.code, uniji_protocol::error_code::RESOURCE_NOT_FOUND);
    }

    /// `docs/protocol/session-state.md` § Turn state in a list
    #[tokio::test]
    async fn a_connection_hears_a_turn_of_a_session_not_active_on_it_from_its_row() {
        let state = test_state();
        let mut turning = session_list_event();
        if let Event::SessionChanged(changed) = &mut turning {
            changed.session.uniji.state = Some(SessionState::Running);
        }
        let mut narrowed = Wire::open(&state).await;
        narrowed
            .send(
                json!({"jsonrpc": "2.0", "id": 2, "method": method::SUBSCRIBE,
                "params": {"topic": "sessions"}}),
            )
            .await;
        narrowed
            .read_until("the reply", |frames| answers(frames, 2).is_some())
            .await;
        let mut whole = Wire::open(&state).await;

        state.publish(turning);
        state.publish(session_event_on_the_list(1));

        let ended = |frames: &[Value]| {
            frames
                .iter()
                .any(|frame| frame["method"] == notification::SESSION_DELETED)
        };
        let told = |frames: &[Value]| -> Vec<String> {
            frames
                .iter()
                .filter_map(|frame| {
                    let update = &frame["params"]["update"];
                    let row = &frame["params"]["session"]["_meta"]["sh.uniji/session"];
                    match update["sessionUpdate"].as_str() {
                        Some("state_update") => Some(format!("state {}", update["state"])),
                        _ if row.is_object() => Some(format!("row {:?}", row.get("state"))),
                        _ => None,
                    }
                })
                .collect()
        };
        let heard = narrowed.read_settled("the last event", ended).await;
        let row = r#"row Some(String("running"))"#;
        assert_eq!(told(&heard), [row]);
        let heard = whole.read_settled("the last event", ended).await;
        assert_eq!(told(&heard), [row]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_sessions_publish_in_flight_is_not_marked_as_seen() {
        for _ in 0..8 {
            let state = test_state();
            let mut wire = Wire::open(&state).await;
            let publisher = {
                let state = Arc::clone(&state);
                std::thread::spawn(move || {
                    for n in 0..20 {
                        state.publish(session_event_on_the_list(n));
                    }
                })
            };
            wire.send(
                json!({"jsonrpc": "2.0", "id": 2, "method": method::SUBSCRIBE,
                "params": {"topic": "sessions"}}),
            )
            .await;
            publisher.join().expect("publishes");
            let frames = wire
                .read_settled("the reply, then every event up to seq 20", |frames| {
                    answers(frames, 2).is_some_and(|reply| {
                        frames[reply]["result"]["seq"] == 20 || answered_then_seq(frames, 2, 20)
                    })
                })
                .await;
            let reply = answers(&frames, 2).expect("answered");
            let mark = frames[reply]["result"]["seq"].as_u64().expect("a seq");
            let after: Vec<u64> = frames[reply + 1..]
                .iter()
                .filter_map(|frame| frame["params"]["_meta"]["sh.uniji/seq"]["seq"].as_u64())
                .collect();
            let expected: Vec<u64> = (mark + 1..=20).collect();
            assert_eq!(
                after, expected,
                "every sessions event above the mark arrives"
            );
        }
    }

    fn session_event_on_the_list(n: u64) -> Event {
        Event::SessionDeleted(uniji_protocol::session::SessionDeletedNotification {
            session_id: format!("s{n}"),
        })
    }

    async fn ask(wire: &mut Wire, id: u64, name: &str, params: Value) -> Value {
        wire.send(json!({"jsonrpc": "2.0", "id": id, "method": name, "params": params}))
            .await;
        let frames = wire
            .read_until("the reply", |frames| answers(frames, id).is_some())
            .await;
        frames[answers(&frames, id).expect("answered")].clone()
    }

    async fn heard(wire: &mut Wire, state: &Arc<SharedState>) -> Vec<String> {
        state.publish(session_event_on_the_list(1));
        state.publish(Event::SessionConfigChanged(
            uniji_protocol::session_options::SessionConfigChangedNotification {
                session_id: "stub:1:s".to_string(),
                config_options: Vec::new(),
            },
        ));
        state.publish(Event::Extension(uniji_protocol::event::ExtensionEvent {
            method: "server/on_no_topic",
            session_id: None,
            params: json!({}),
        }));
        wire.read_settled("the event on no topic", |frames| {
            frames
                .iter()
                .any(|frame| frame["method"] == "server/on_no_topic")
        })
        .await
        .iter()
        .map(|frame| frame["method"].as_str().expect("a push").to_string())
        .collect()
    }

    async fn a_wire_on_one_recorded_session() -> (Arc<SharedState>, Wire, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
        let session_id = "stub:1:s";
        let transcript = Arc::new(Transcript::held(Vec::new()));
        record_entry(&state, session_id, &transcript, user_text("one")).await;
        state.sessions.lock().await.insert(
            session_id.to_string(),
            entry_for(session_id, Arc::clone(&transcript)),
        );
        let wire = Wire::open(&state).await;
        (state, wire, dir)
    }

    #[tokio::test]
    async fn a_subscribe_in_a_batch_is_refused() {
        let (_state, mut wire, _dir) = a_wire_on_one_recorded_session().await;

        wire.send(json!([
            {"jsonrpc": "2.0", "id": 3, "method": method::SUBSCRIBE,
             "params": {"topic": "session:stub:1:s"}},
        ]))
        .await;
        let frames = wire.expect_frames(1).await;

        assert_eq!(frames.len(), 1, "nothing follows the refusal: {frames:?}");
        assert_eq!(frames[0]["id"], Value::Null);
        assert_eq!(frames[0]["error"]["code"], error_code::INVALID_REQUEST);
    }

    fn entry_for(session_id: &str, transcript: Arc<Transcript>) -> SessionEntry {
        let _ = session_id;
        SessionEntry {
            last_prompt_at: None,
            label_origin: LabelOrigin::Ordinal,
            label: "Session 1".to_string(),
            label_n: 1,
            adapter: "stub".to_string(),
            generation: 1,
            created_at: 1,
            acp_session_id: None,
            cwd: None,
            repo: None,
            worktree: None,
            source_worktree: None,
            errored: false,
            prompt_tx: None,
            binding: Arc::new(Mutex::new(())),
            admission: Arc::default(),
            turn: None,
            transcript,
            last_activity_at: None,
            last_error: None,
            config: crate::config::SessionConfig::default(),
            config_handle: None,
            steer_handle: None,
            prompt_capabilities: None,
            forks: false,
            system_prompt: None,
            system_prompt_offer: None,
            client_setup: crate::client_setup::ClientSetup::default(),
            setup_offer: uniji_protocol::session::SetupOffer::default(),
            started_with_config: false,
            archived_at: None,
            usage: None,
            available_commands: Vec::new(),
            async_tasks: crate::air_tasks::AsyncTasks::default(),
            prompt_suggestions: crate::air_suggestions::Predicted::default(),
            message_hops: 0,
            unread_since: None,
            pending_context_lost: None,
            pending_worktree_recut: None,
            mark: uniji_protocol::session::SessionMark::Unmarked,
            archive_armed: false,
            needs_user: None,
            needs_user_after: None,
            notify: true,
            scripted: false,
            unattended: false,
            parent: None,
        }
    }

    fn stub_adapter() -> Vec<(String, crate::adapter::AdapterRunner)> {
        vec![(
            "stub".to_string(),
            stub_runner(
                "stub-session",
                None,
                TraceLog::new(),
                Arc::new(AtomicUsize::new(0)),
            ),
        )]
    }

    fn session_list_event() -> Event {
        Event::SessionChanged(SessionChangedNotification {
            session: SessionInfo {
                id: "a".to_string(),
                title: "x".to_string(),
                cwd: None,
                updated_at: None,
                additional_directories: Vec::new(),
                archived: None,
                uniji: SessionInfoMeta {
                    adapter: "default".to_string(),
                    created_at: 0,
                    state: Some(SessionState::Idle),
                    last_error: None,
                    headline: None,
                    capabilities: SessionInfoCapabilities::default(),
                    prompt_capabilities: Box::default(),
                    archived_at: None,
                    usage: None,
                    account: None,
                    settings: None,
                    checkout: None,
                    last_prompt_at: None,
                    turn_started_at: None,
                    agent_session_id: None,
                    background: None,
                    unread_since: None,
                    mark: uniji_protocol::session::SessionMark::Unmarked,
                    needs_user: None,
                    unattended: false,
                },
                extensions: serde_json::Map::new(),
            },
        })
    }

    fn session_event(session_id: &str) -> Event {
        Event::StateUpdate(uniji_protocol::prompt::StateUpdateNotification::turn_ended(
            session_id.to_string(),
            "end_turn".to_string(),
            None,
        ))
    }

    /// Drains whatever a broadcast receiver already holds, in arrival order.
    /// `broadcast::Receiver` has no `iter()` of its own, so this is what makes
    /// the tests below read the way the daemon's other publish-asserting tests
    /// do — a `Vec` to search, gathered without waiting for anything more.
    fn drain(events: &mut broadcast::Receiver<SequencedEvent>) -> Vec<Event> {
        let mut collected = Vec::new();
        while let Ok(event) = events.try_recv() {
            collected.push(event.event);
        }
        collected
    }

    /// Reading the row and publishing it used to be two steps: lock, build
    /// the summary, drop the lock, *then* call `state.publish` — which is
    /// where the sequence number is assigned. Two publishers of the same
    /// session could interleave across that gap: A reads `Working`, B reads
    /// `Idle`, B's send lands first (a lower sequence number) and A's lands
    /// second — a client applying `session_changed` in sequence order
    /// (`sessions[s.id] = s`) ends holding `Working` for an idle session,
    /// permanently, with nothing to correct it. The fix is to hold one lock
    /// across build *and* send.
    ///
    /// **Forced, not raced for** — the same discipline
    /// `a_stalled_recording_cannot_be_overtaken_on_disk` (the `transcript` module)
    /// uses for the identical shape of claim, and for the identical reason:
    /// a test that merely *usually* fails against the unfixed code is not a
    /// regression test. `stall` holds `publish_session_changed` open exactly
    /// between the read and the send; this test then tries, on a real
    /// multi-threaded runtime, to acquire `state.sessions` from a second
    /// task while the first is held there. Against the fix, that second
    /// task cannot proceed — `sessions` is still held across the stall.
    /// Against the two-step shape this replaces (checked by mutation: see
    /// the task report), the lock would already have been dropped by the
    /// time the stall is reached, and the second task would acquire it
    /// immediately.
    #[tokio::test(flavor = "multi_thread")]
    async fn publishing_a_session_holds_the_lock_across_the_send() {
        let state = test_state();
        let session_id = mint(&state).await;

        let armed = state.stalls.publish.arm(&session_id);
        let publishing = tokio::spawn({
            let state = state.clone();
            let session_id = session_id.clone();
            async move { publish_session_changed(&state, &session_id).await }
        });
        // Waits for the publish to have genuinely reached the seam — not a
        // guess about timing, an actual signal from inside it.
        armed.reached().await;

        // Still inside the `sessions` critical section. Bounded: the claim is that this cannot
        // succeed while the publish is held, so a passing run must time out, not hang.
        let blocked =
            tokio::time::timeout(std::time::Duration::from_millis(200), state.sessions.lock())
                .await;
        assert!(
            blocked.is_err(),
            "a second task acquired `sessions` while the read summary had not yet been sent — \
             the build and the send are not one critical section"
        );

        armed.release();
        publishing
            .await
            .expect("the stalled publish completes once released");

        // And now that the publish has gone out, the lock is free again —
        // ruling out a version that simply never releases it.
        let _freed =
            tokio::time::timeout(std::time::Duration::from_millis(200), state.sessions.lock())
                .await
                .expect("the lock frees once the publish has actually gone out");
    }

    /// Creation only ever published `session_created`. A client whose session
    /// list logic is `sessions[s.id] = s` on `session_changed` alone — the whole
    /// point of this task — would never learn a freshly created session
    /// exists, and it worked only by accident, riding a notification Task 9
    /// deletes.
    #[tokio::test]
    async fn creating_a_session_tells_every_client_the_row_exists() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, mut events) = harness_at(dir.path().to_path_buf(), stub_adapter());

        let session_id = mint(&state).await;

        let changed = drain(&mut events)
            .into_iter()
            .find_map(|event| match event {
                Event::SessionChanged(params) if params.session.id == session_id => {
                    Some(params.session.uniji.state)
                }
                _ => None,
            })
            .expect("creating a session publishes a session list change");

        assert_eq!(
            changed,
            Some(SessionState::Idle),
            "a session announced at creation is bound and runs nothing"
        );
    }

    /// Releasing a session told nobody. It emitted a lifecycle event and no client
    /// event, so every other client's row went quietly stale with nothing to
    /// prompt a re-read.
    #[tokio::test]
    async fn closing_a_session_tells_every_client_it_is_asleep() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, mut events) = harness_at(dir.path().to_path_buf(), stub_adapter());
        let session_id = mint(&state).await;
        // `mint` publishes its own `session_changed`; drained so only `close`'s is found below.
        drain(&mut events);

        handle_request(
            ClientRequest::Close(CloseSessionRequest::new(session_id.clone())),
            &state,
        )
        .await
        .expect("the close is served");

        let changed = drain(&mut events)
            .into_iter()
            .find_map(|event| match event {
                Event::SessionChanged(params) if params.session.id == session_id => {
                    Some(params.session.uniji.state)
                }
                _ => None,
            })
            .expect("a close publishes a session list change");

        assert_eq!(
            changed,
            Some(SessionState::Asleep),
            "and it says the session now has no agent behind it"
        );
    }

    async fn finish_a_turn(state: &Arc<SharedState>, session_id: &str) -> Option<u64> {
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                session_id.to_string(),
                "hello".to_string(),
            )),
            state,
        )
        .await
        .expect("prompt is accepted");
        wait_for_turn_to_finish(state, session_id).await;
        state.sessions.lock().await[session_id].unread_since
    }

    async fn mark_read(state: &Arc<SharedState>, session_id: &str) {
        let answer = handle_request(
            ClientRequest::MarkRead(uniji_protocol::session::MarkReadRequest {
                session_id: session_id.to_string(),
            }),
            state,
        )
        .await
        .expect("a mark_read is served");
        assert_eq!(answer, json!({}));
    }

    #[tokio::test]
    async fn a_turn_end_stays_unread_until_marked_read_across_a_restart() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, mut events) = harness_at(dir.path().to_path_buf(), stub_adapter());
        let session_id = mint(&state).await;

        let first = finish_a_turn(&state, &session_id).await;
        assert!(first.is_some(), "a turn end is unread");
        let second = finish_a_turn(&state, &session_id).await;
        assert_eq!(second, first, "the earliest unread turn end is kept");

        let restored = crate::restore::restore(dir.path()).await;
        assert_eq!(
            restored.sessions[&session_id].unread_since, first,
            "a restart keeps it"
        );

        drain(&mut events);
        mark_read(&state, &session_id).await;
        let pushed = drain(&mut events)
            .into_iter()
            .find_map(|event| match event {
                Event::SessionChanged(params) if params.session.id == session_id => {
                    Some(params.session.uniji.unread_since)
                }
                _ => None,
            });
        assert_eq!(pushed, Some(None), "marking read pushes the row without it");
        mark_read(&state, &session_id).await;
        assert!(
            drain(&mut events).is_empty(),
            "a second mark changes nothing"
        );

        let restored = crate::restore::restore(dir.path()).await;
        assert_eq!(
            restored.sessions[&session_id].unread_since, None,
            "a restart keeps it read"
        );
    }

    #[tokio::test]
    async fn marking_read_an_unknown_session_is_refused() {
        let state = test_state();
        let refused = handle_request(
            ClientRequest::MarkRead(uniji_protocol::session::MarkReadRequest {
                session_id: "nope".to_string(),
            }),
            &state,
        )
        .await
        .expect_err("an unknown session is refused");
        assert_eq!(refused, RpcError::unknown_session("nope"));
    }

    /// The cancel's sweep runs before the ask is held, while its call is still being applied.
    #[tokio::test]
    async fn a_cancel_sent_before_an_ask_is_held_withdraws_it() {
        let asked = PermissionLog::new();
        let mut adapters = stub_adapter();
        adapters.push((
            "asking".to_string(),
            asking_stub_runner("asking-session", asked.clone(), StubProposal::default()),
        ));
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, mut events) = harness_at(dir.path().to_path_buf(), adapters);
        let asking = mint_on(&state, "asking").await;
        let held = state.stalls.ask.arm(&asking);
        drive_prompt(&state, &asking, "write the file").await;
        held.reached().await;

        cancel_session(CancelSessionNotification::new(asking.clone()), &state)
            .await
            .expect("cancels");
        held.release();

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let event = events.recv().await.expect("publishing");
                if matches!(event.event, Event::PermissionResolved(_)) {
                    return;
                }
            }
        })
        .await
        .expect("the ask is withdrawn");
        assert_eq!(state.permissions.pending_for(&asking).len(), 0);
    }

    /// A cancel is best-effort — it does not promise the turn stopped — so
    /// the pending permissions it withdraws (`resolve_turn_asks`)
    /// have to be announced immediately rather than left for the turn's own
    /// eventual end to cover: that window is unbounded, since nothing here
    /// guarantees the agent honours the cancel at all.
    #[tokio::test]
    async fn cancelling_a_blocked_turn_tells_every_client_it_is_no_longer_blocked() {
        let asked = PermissionLog::new();
        let mut adapters = stub_adapter();
        adapters.push((
            "asking".to_string(),
            asking_stub_runner("asking-session", asked, StubProposal::default()),
        ));
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, mut events) = harness_at(dir.path().to_path_buf(), adapters);
        let (asking, _permission_id) = raise_permission(&state, &mut events).await;
        drain(&mut events);

        cancel_session(CancelSessionNotification::new(asking.clone()), &state)
            .await
            .expect("the cancel is accepted");

        let changed = drain(&mut events)
            .into_iter()
            .find_map(|event| match event {
                Event::StateUpdate(params) if params.session_id == asking => Some(params.state),
                _ => None,
            })
            .expect("a cancel publishes the session's state");

        assert_eq!(
            changed,
            uniji_protocol::prompt::TurnState::Running,
            "the pending permission was withdrawn, and nothing here confirms the turn \
             actually stopped"
        );
    }

    /// The bind site: not one of [`SessionListTransition`]'s variants (the brief
    /// enumerates eight, and this is not among them), but `resume_session`
    /// (the `acp` module) is one of the seven publish sites the task calls for, and
    /// closing a session and prompting it again is the one real path that
    /// reaches it — every other bind in this suite starts a session already
    /// bound (`spawn_session`), and never touches this function at all.
    #[tokio::test]
    async fn rebinding_a_closed_session_tells_every_client_it_is_no_longer_asleep() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (state, mut events) = harness_at(dir.path().to_path_buf(), stub_adapter());
        let session_id = mint(&state).await;

        handle_request(
            ClientRequest::Archive(uniji_protocol::session::ArchiveSessionRequest::new(
                session_id.clone(),
            )),
            &state,
        )
        .await
        .expect("the close is served");
        drain(&mut events);

        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                session_id.clone(),
                "hello again".to_string(),
            )),
            &state,
        )
        .await
        .expect("the prompt rebinds and is accepted");

        // The first row after the bind: the prompt's later publish reads `Working` and would mask
        // a deleted `resume_session` publish.
        let mut rows = drain(&mut events)
            .into_iter()
            .filter_map(|event| match event {
                Event::SessionChanged(params) if params.session.id == session_id => {
                    Some(params.session)
                }
                _ => None,
            });
        let reopened = rows.next().expect("the implied resume publishes first");
        assert_eq!(
            (reopened.uniji.state, reopened.uniji.archived_at),
            (Some(SessionState::Asleep), None)
        );
        let changed = rows
            .next()
            .map(|session| session.uniji.state)
            .expect("the bind publishes a session list change");

        assert_eq!(
            changed,
            Some(SessionState::Idle),
            "the bind's own publish is the first: an agent is behind the session again, \
             but nothing has been accepted onto it yet"
        );
    }

    /// Like [`mint`], but on a named adapter rather than the daemon's default —
    /// the permission transitions below need one that actually asks, and the
    /// default "stub" adapter never does.
    async fn mint_on(state: &Arc<SharedState>, adapter: &str) -> String {
        let result = handle_request(
            ClientRequest::NewSession(
                NewSessionRequest {
                    cwd: None,
                    config_options: Vec::new(),
                    ..NewSessionRequest::default()
                }
                .with_adapter(adapter.to_string()),
            ),
            state,
        )
        .await
        .expect("the adapter starts");
        serde_json::from_value::<NewSessionResponse>(result)
            .expect("decodes")
            .session_id
            .to_string()
    }

    /// Polls until `session_id`'s turn is no longer running.
    ///
    /// A real turn needs the *actual* end to have happened — the whole point
    /// of driving one rather than hand-setting `last_error` — and `prompt`
    /// returns as soon as the text is queued, well before the task driving
    /// the session picks it up.
    async fn wait_for_turn_to_finish(state: &Arc<SharedState>, session_id: &str) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let running = {
                    let sessions = state.sessions.lock().await;
                    sessions
                        .get(session_id)
                        .and_then(|entry| entry.turn.as_ref())
                        .is_some_and(TurnControl::is_running)
                };
                if !running {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the turn never finished");
    }

    /// Waits, under a bound, for a `session_changed` naming `session_id` whose
    /// `session.status` is `want`.
    ///
    /// **Deliberately not "any `session_changed` arrived."** Several
    /// transitions below mint or prompt a session before doing the thing under
    /// test, and that setup step publishes its own row — reading `Working`,
    /// from `prompt`'s own `turn_accepted` site — before the transition's own
    /// publish has any chance to run. A generic "did *something* fire" check
    /// would be satisfied by that setup alone and could never fail if the
    /// transition's own site were deleted; that is exactly the hole an early
    /// draft of this test had; see the task report. Waiting for the specific
    /// status only the transition's own site can produce closes it: skipping
    /// straight to `Idle` after `close`, say, cannot happen unless whatever
    /// published `Working` for the prompt is later followed by a *second*,
    /// distinct publish this session's own transition is responsible for.
    /// A Uniji client reads a bound row's turn state from its `state_update`,
    /// which follows only a `session/changed` that moved it, and the rest from
    /// the row.
    fn client_reads(event: &Event, session_id: &str, want: &SessionState) -> bool {
        let state = match want {
            SessionState::Running => Some(uniji_protocol::prompt::TurnState::Running),
            SessionState::RequiresAction => Some(uniji_protocol::prompt::TurnState::RequiresAction),
            _ => None,
        };
        match event {
            Event::StateUpdate(params) => {
                params.session_id == session_id && Some(params.state) == state
            }
            Event::SessionChanged(params) => {
                params.session.id == session_id && params.session.uniji.state.as_ref() == Some(want)
            }
            _ => false,
        }
    }

    async fn wait_for_listed_status(
        events: &mut broadcast::Receiver<SequencedEvent>,
        session_id: &str,
        want: SessionState,
    ) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let received = events
                    .recv()
                    .await
                    .expect("the broadcast channel outlives this wait");
                if client_reads(&received.event, session_id, &want) {
                    return;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no session_changed moved {session_id} to {want:?} in time"));
    }

    /// Waits, under a bound, for a `session_changed` naming `session_id` that
    /// reports a *failed* turn: idle, bound, and carrying a `last_error`.
    ///
    /// [`wait_for_listed_status`] is not enough for that transition on its own.
    /// A failing session's status is `Idle` — `status_of` does not consult
    /// `last_error`, because a session between turns and a session whose last
    /// turn failed are both bound and both running nothing — and `Idle` is also
    /// what minting the session published a moment earlier. Waiting on the
    /// status alone would therefore pass on the setup step, which is the hole
    /// [`wait_for_listed_status`]'s own doc comment describes. `last_error` is
    /// the part only `drive_turns`' `Err` arm can produce.
    async fn wait_for_listed_failure(
        events: &mut broadcast::Receiver<SequencedEvent>,
        session_id: &str,
    ) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let received = events
                    .recv()
                    .await
                    .expect("the broadcast channel outlives this wait");
                if let Event::SessionChanged(params) = received.event
                    && params.session.id == session_id
                    && params.session.uniji.state == Some(SessionState::Idle)
                    && params.session.uniji.last_error.is_some()
                {
                    return;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no session_changed reported {session_id}'s turn as failed"));
    }

    /// Sends a prompt and waits for it to be accepted — the common first step
    /// of every prompt-driven transition below.
    async fn drive_prompt(state: &Arc<SharedState>, session_id: &str, text: &str) {
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                session_id.to_string(),
                text.to_string(),
            )),
            state,
        )
        .await
        .expect("prompt is accepted");
    }

    /// Mints a session on the "asking" adapter and prompts it, waiting for
    /// the permission it always raises. Returns the session id and the
    /// pending request's id.
    async fn raise_permission(
        state: &Arc<SharedState>,
        events: &mut broadcast::Receiver<SequencedEvent>,
    ) -> (String, String) {
        let asking = mint_on(state, "asking").await;
        drive_prompt(state, &asking, "write the file").await;
        // Synchronizes on the raise's publish: by then `state.permissions` holds the request.
        wait_for_listed_status(events, &asking, SessionState::RequiresAction).await;
        let permission_id = state
            .permissions
            .pending_for(&asking)
            .into_iter()
            .next()
            .expect("the wait above only returns once one is pending")
            .permission_id;
        (asking, permission_id)
    }

    /// Every transition a session list row can show.
    ///
    /// `all()` is what makes adding one without a publish site fail
    /// [`every_session_list_transition_publishes_a_session_changed`] rather than ship
    /// silently, the guard turn-count transitions already have.
    ///
    /// **One exception to that guarantee.** A permission withdrawn by
    /// `PermissionLease::drop` (the `permission` module) moves a row off `Blocked` with
    /// no publish at all — a synchronous `Drop` cannot `await` — so there is no
    /// variant here for `all()` to name it by, and no test can pin what does
    /// not exist as a case.
    #[derive(Debug, Clone, Copy)]
    enum SessionListTransition {
        Rename,
        Close,
        AdapterDied,
        TurnAccepted,
        TurnFinished,
        TurnFailed,
        PermissionRaised,
        PermissionResolved,
    }

    impl SessionListTransition {
        fn all() -> Vec<Self> {
            vec![
                Self::Rename,
                Self::Close,
                Self::AdapterDied,
                Self::TurnAccepted,
                Self::TurnFinished,
                Self::TurnFailed,
                Self::PermissionRaised,
                Self::PermissionResolved,
            ]
        }

        /// Drives this transition against `session_id`, a session already
        /// minted on `state`'s default ("stub") adapter — except
        /// [`Self::PermissionRaised`] and [`Self::PermissionResolved`], which
        /// mint their own session on an adapter that actually asks
        /// permission, since the default stub never does.
        ///
        /// Returning is itself the assertion: every arm ends by waiting, on
        /// `events`, for the specific listed status only its own publish site
        /// can produce — see [`wait_for_listed_status`] — and panics under a
        /// bound if that publish never arrives.
        async fn drive(
            &self,
            state: &Arc<SharedState>,
            session_id: &SessionId,
            events: &mut broadcast::Receiver<SequencedEvent>,
        ) {
            match self {
                Self::Rename => {
                    handle_request(
                        ClientRequest::SetTitle(SetSessionTitleRequest::new(
                            session_id.clone(),
                            "renamed".to_string(),
                        )),
                        state,
                    )
                    .await
                    .expect("rename is accepted");
                    // A rename does not itself move `state`; the session was
                    // `Idle` (bound, no turn) since `mint`, and stays so.
                    wait_for_listed_status(events, session_id, SessionState::Idle).await;
                }
                Self::Close => {
                    handle_request(
                        ClientRequest::Close(CloseSessionRequest::new(session_id.clone())),
                        state,
                    )
                    .await
                    .expect("close is accepted");
                    wait_for_listed_status(events, session_id, SessionState::Asleep).await;
                }
                Self::AdapterDied => {
                    // `next_generation` starts at 1, and this test spawns one connection of "stub".
                    crate::adapter::fail_adapter_sessions(state, "stub", 1, "adapter died").await;
                    wait_for_listed_status(events, session_id, SessionState::Lost).await;
                }
                Self::TurnAccepted => {
                    drive_prompt(state, session_id, "hello").await;
                    wait_for_listed_status(events, session_id, SessionState::Running).await;
                }
                Self::TurnFinished => {
                    drive_prompt(state, session_id, "hello").await;
                    // A row published before the prompt reads `Idle` too, so only
                    // one published after the turn's end is this site's.
                    tokio::time::timeout(std::time::Duration::from_secs(5), async {
                        loop {
                            let received = events
                                .recv()
                                .await
                                .expect("the broadcast channel outlives this wait");
                            if received
                                .event
                                .turn_end()
                                .is_some_and(|ended| ended.session_id == *session_id)
                            {
                                return;
                            }
                        }
                    })
                    .await
                    .expect("the turn ends");
                    wait_for_listed_status(events, session_id, SessionState::Idle).await;
                }
                Self::TurnFailed => {
                    // Driven, not hand-set: an adapter that errors every `session/prompt`,
                    // as an expired credential or a provider 429 does.
                    let failing = mint_on(state, "erroring").await;
                    drive_prompt(state, &failing, "hello").await;
                    // `status_of` ignores `last_error`, so only waiting on the error proves the
                    // production site set it; see `wait_for_listed_failure`.
                    wait_for_listed_failure(events, &failing).await;
                }
                Self::PermissionRaised => {
                    raise_permission(state, events).await;
                }
                Self::PermissionResolved => {
                    let (asking, permission_id) = raise_permission(state, events).await;
                    handle_request(
                        ClientRequest::RespondPermission(RespondPermissionRequest {
                            permission_id,
                            outcome: v2::RequestPermissionOutcome::Selected(
                                v2::SelectedPermissionOutcome::new("allow"),
                            ),
                        }),
                        state,
                    )
                    .await
                    .expect("the answer is accepted");
                    // Answering moves the row off `Blocked`, back to `Working`.
                    wait_for_listed_status(events, &asking, SessionState::Running).await;
                }
            }
        }
    }

    /// A transition that publishes nothing leaves every client's row stale
    /// until something else happens to prompt a read, so the session list gets
    /// the guard turn-count transitions already have.
    #[tokio::test]
    async fn every_session_list_transition_publishes_a_session_changed() {
        for transition in SessionListTransition::all() {
            let asked = PermissionLog::new();
            let mut adapters = stub_adapter();
            adapters.push((
                "asking".to_string(),
                asking_stub_runner("asking-session", asked, StubProposal::default()),
            ));
            adapters.push((
                "erroring".to_string(),
                erroring_stub_runner("erroring-session", "the credential expired"),
            ));
            let dir = tempfile::tempdir().expect("a temp dir");
            let (state, mut events) = harness_at(dir.path().to_path_buf(), adapters);
            let session_id = mint(&state).await;
            drain(&mut events);

            // `drive` is itself the assertion; see its doc and `wait_for_listed_status`.
            transition.drive(&state, &session_id, &mut events).await;
        }
    }

    #[tokio::test]
    async fn a_daemon_without_extensions_serves_no_review() {
        let state = test_state();
        let result = initialize_result_from(&state).await;
        assert_eq!(
            result.capabilities.capability::<Value>("sh.uniji/review"),
            None
        );

        let mut promoted = None;
        initialize(&mut promoted, &state).await;
        let refused = dispatch(
            "review/list",
            json!({"sessionId": "stub:1:s"}),
            &mut promoted,
            &state,
        )
        .await
        .expect_err("refused");
        assert_eq!(refused.code, error_code::METHOD_NOT_FOUND);
    }

    #[tokio::test]
    async fn a_linked_extension_owns_its_prefix_and_capability() {
        let state = test_state();
        state.extensions.link(vec![Arc::new(
            crate::extension::stub::StubExtension::default(),
        )]);
        let result = initialize_result_from(&state).await;
        assert_eq!(
            result
                .capabilities
                .capability::<Value>(crate::extension::stub::CAPABILITY),
            Some(json!({}))
        );

        let mut promoted = None;
        initialize(&mut promoted, &state).await;
        let answered = dispatch("stub/echo", json!({"n": 1}), &mut promoted, &state)
            .await
            .expect("routed to the extension");
        assert_eq!(answered, json!({"method": "stub/echo", "params": {"n": 1}}));

        let unowned = dispatch("stubborn", json!({}), &mut promoted, &state)
            .await
            .expect_err("no owner");
        assert_eq!(unowned.code, error_code::METHOD_NOT_FOUND);
    }

    use crate::extension::stub;

    fn stub_linked() -> (Arc<SharedState>, Arc<stub::StubExtension>) {
        let state = test_state();
        let stub = Arc::new(stub::StubExtension::default());
        state.extensions.link(vec![stub.clone()]);
        (state, stub)
    }

    #[tokio::test]
    async fn an_extensions_method_is_withheld_from_the_trusted_profile_unless_granted() {
        let (state, _stub) = stub_linked();
        let mut promoted = None;
        initialize_as(Profile::Trusted, &mut promoted, &state).await;

        let refused = dispatch("stub/echo", json!({}), &mut promoted, &state)
            .await
            .expect_err("withheld");
        assert_eq!(refused.code, error_code::METHOD_NOT_GRANTED);

        dispatch(stub::TRUSTED, json!({}), &mut promoted, &state)
            .await
            .expect("granted");
    }

    #[tokio::test]
    async fn what_an_extension_owes_after_its_reply_follows_it() {
        let (state, _stub) = stub_linked();
        let mut promoted = None;
        initialize_as(Profile::Client, &mut promoted, &state).await;

        let handled = handle_line(
            &request(2, stub::FOLLOWED, json!({})),
            &mut promoted,
            &state,
        )
        .await;

        assert!(is_result(handled.response.as_ref().expect("answered")));
        assert_eq!(
            handled.after_reply,
            AfterReply::Notify(vec![Envelope::notification(stub::FOLLOWED, json!({}))])
        );
    }

    #[tokio::test]
    async fn an_extension_refuses_an_initialize_before_the_connection_is_promoted() {
        let (state, _stub) = stub_linked();
        let mut promoted = None;
        let mut params = initialize_params(Profile::Client);
        params["_meta"][stub::REFUSED] = json!(true);

        let refused = dispatch(method::INITIALIZE, params, &mut promoted, &state)
            .await
            .expect_err("refused");

        assert_eq!(refused.code, error_code::INVALID_PARAMS);
        assert!(promoted.is_none());
    }

    #[tokio::test]
    async fn an_extension_hears_of_a_connection_ending() {
        let (state, stub) = stub_linked();
        let lease = ConnectionLease::new(state.clone());
        let id = lease.id();
        assert_eq!(stub.calls(), Vec::<String>::new());

        drop(lease);

        assert_eq!(stub.calls(), [format!("disconnected {id}")]);
    }

    #[tokio::test]
    async fn an_extension_notifies_the_connection_that_asked_and_no_other() {
        let (state, _stub) = stub_linked();
        let mut asking = Wire::open(&state).await;
        let mut other = Wire::open(&state).await;

        asking
            .send(json!({"jsonrpc": "2.0", "id": 2, "method": stub::NOTIFIED, "params": {}}))
            .await;
        asking
            .read_until("the notification", |frames| {
                frames.iter().any(|frame| frame["method"] == stub::NOTIFIED)
            })
            .await;

        other
            .send(json!({"jsonrpc": "2.0", "id": 2, "method": method::LIST_SESSIONS}))
            .await;
        let before_the_reply = other
            .read_until("the reply", |frames| answers(frames, 2).is_some())
            .await;
        assert!(
            before_the_reply
                .iter()
                .all(|frame| frame["method"] != stub::NOTIFIED),
            "got {before_the_reply:?}"
        );
    }

    mod wire_properties {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use proptest::prelude::*;
        use proptest::sample::select;
        use proptest::test_runner::{TestCaseError, TestRunner};

        use super::*;

        #[derive(Clone, Copy, Debug)]
        enum Stage {
            BeforeHandshake,
            Client,
            Trusted,
        }

        struct Answer {
            response: Option<Envelope>,
            deferred: Option<RequestId>,
        }

        /// Every verb `decode_request` and `dispatch` name, so a generated
        /// request reaches each decoder rather than `method_not_found`.
        const VERBS: &[&str] = &[
            method::INITIALIZE,
            method::LIST_SESSIONS,
            method::NEW_SESSION,
            method::SESSION_OPTIONS,
            method::OPEN_SESSION,
            method::PAGE,
            method::PROMPT,
            method::FILE_UPLOAD,
            method::FILE_FETCH,
            crate::wire::method::SHUTDOWN,
            method::PERMISSION_RESPOND,
            method::ELICITATION_RESPOND,
            method::SET_TITLE,
            method::TOOL_CALL_CANCEL,
            method::TERMINAL_CANCEL,
            method::REWIND,
            method::FORK,
            method::CLOSE,
            method::RESUME,
            method::DELETE,
            method::ARCHIVE,
            method::UNARCHIVE,
            crate::wire::method::SELF_ARCHIVE,
            crate::wire::method::SELF_NEEDS_USER,
            crate::wire::method::SELF_SET_TITLE,
            crate::wire::method::SELF_FORK,
            crate::wire::method::SELF_START,
            crate::wire::method::SELF_LIST,
            crate::wire::method::SELF_CLOSE,
            method::MARK_READ,
            method::SET_MARK,
            method::PUSH_REGISTER,
            method::SET_CONFIG_OPTION,
            method::SUBSCRIBE,
            method::LIST_DIRECTORY,
            method::LIST_AGENTS,
        ];

        /// The verbs a bare `null` is a complete request for, and that touch
        /// nothing but the daemon's own state.
        const ANSWERED_WITHOUT_PARAMS: &[&str] = &[
            method::LIST_SESSIONS,
            method::LIST_AGENTS,
            crate::wire::method::SHUTDOWN,
        ];

        fn runtime() -> tokio::runtime::Runtime {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime")
        }

        fn serve(rt: &tokio::runtime::Runtime, stage: Stage, line: &str) -> Answer {
            rt.block_on(async {
                let daemon = test_state();
                let mut promoted = None;
                match stage {
                    Stage::BeforeHandshake => {}
                    Stage::Client => initialize_as(Profile::Client, &mut promoted, &daemon).await,
                    Stage::Trusted => initialize_as(Profile::Trusted, &mut promoted, &daemon).await,
                }
                let handled = handle_line(line, &mut promoted, &daemon).await;
                Answer {
                    response: handled.response,
                    deferred: handled.deferred.map(|(id, _)| id),
                }
            })
        }

        fn stage() -> impl Strategy<Value = Stage> {
            prop_oneof![
                1 => Just(Stage::BeforeHandshake),
                2 => Just(Stage::Client),
                1 => Just(Stage::Trusted),
            ]
        }

        fn json_value() -> impl Strategy<Value = Value> {
            let leaf = prop_oneof![
                Just(Value::Null),
                any::<bool>().prop_map(Value::from),
                any::<i64>().prop_map(Value::from),
                any::<f64>().prop_map(Value::from),
                any::<String>().prop_map(Value::from),
            ];
            leaf.prop_recursive(3, 24, 4, |inner| {
                prop_oneof![
                    prop::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
                    prop::collection::hash_map(".{0,6}", inner, 0..4)
                        .prop_map(|fields| Value::Object(fields.into_iter().collect())),
                ]
            })
        }

        fn request_id() -> impl Strategy<Value = RequestId> {
            prop_oneof![
                any::<i64>().prop_map(RequestId::Number),
                any::<String>().prop_map(RequestId::Text),
            ]
        }

        fn envelope_line(envelope: &Envelope) -> String {
            serde_json::to_string(envelope).expect("an envelope serializes")
        }

        /// Text, JSON that is mostly not an envelope, and well-formed
        /// envelopes under invented and real method names.
        fn line() -> impl Strategy<Value = String> {
            prop_oneof![
                any::<String>(),
                json_value().prop_map(|value| value.to_string()),
                (request_id(), any::<String>(), json_value()).prop_map(|(id, name, params)| {
                    envelope_line(&Envelope::request(id, name, params))
                }),
                (
                    prop_oneof![
                        Just(notification::CLIENT_PRESENCE.to_owned()),
                        any::<String>()
                    ],
                    json_value()
                )
                    .prop_map(|(name, params)| envelope_line(
                        &Envelope::notification(name, params)
                    )),
            ]
        }

        #[test]
        fn arbitrary_text_never_panics_and_malformed_lines_are_answered_by_kind() {
            let runtime = runtime();
            let parse_errors = AtomicUsize::new(0);
            let invalid_requests = AtomicUsize::new(0);

            TestRunner::default()
                .run(&(stage(), line()), |(stage, line)| {
                    let answer = serve(&runtime, stage, &line);
                    let expected = match serde_json::from_str::<Value>(&line) {
                        Err(_) => Some((error_code::PARSE_ERROR, &parse_errors)),
                        Ok(value) if serde_json::from_value::<Envelope>(value.clone()).is_err() => {
                            Some((error_code::INVALID_REQUEST, &invalid_requests))
                        }
                        Ok(_) => None,
                    };
                    let Some((code, counter)) = expected else {
                        return Ok(());
                    };
                    counter.fetch_add(1, Ordering::Relaxed);
                    let Some(Envelope::Response {
                        id: None,
                        payload: ResponsePayload::Error(error),
                    }) = &answer.response
                    else {
                        return Err(TestCaseError::fail(format!(
                            "a malformed line was not answered with an id-less error: {:?}",
                            answer.response
                        )));
                    };
                    prop_assert_eq!(error.code, code);
                    Ok(())
                })
                .expect("a malformed line is answered with the code its kind owns");

            assert!(
                parse_errors.load(Ordering::Relaxed) > 0,
                "the generator never produced text that is not JSON"
            );
            assert!(
                invalid_requests.load(Ordering::Relaxed) > 0,
                "the generator never produced JSON that is not an envelope"
            );
        }

        #[test]
        fn a_real_method_with_arbitrary_params_answers_with_the_requests_id() {
            let runtime = runtime();
            let requests = AtomicUsize::new(0);
            let results = AtomicUsize::new(0);
            let arbitrary = (stage(), request_id(), select(VERBS), json_value());
            let bare = (
                stage(),
                request_id(),
                select(ANSWERED_WITHOUT_PARAMS),
                Just(Value::Null),
            );

            TestRunner::default()
                .run(
                    &prop_oneof![arbitrary, bare],
                    |(stage, id, name, params)| {
                        requests.fetch_add(1, Ordering::Relaxed);
                        let line = envelope_line(&Envelope::request(id.clone(), name, params));
                        let answer = serve(&runtime, stage, &line);
                        match (answer.response, answer.deferred) {
                            (
                                Some(Envelope::Response {
                                    id: Some(answered),
                                    payload,
                                }),
                                None,
                            ) => {
                                prop_assert_eq!(answered, id);
                                if matches!(payload, ResponsePayload::Result(_)) {
                                    results.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            (None, Some(held)) => prop_assert_eq!(held, id),
                            (response, deferred) => {
                                return Err(TestCaseError::fail(format!(
                                    "{name} was not answered: {response:?}, deferred {deferred:?}"
                                )));
                            }
                        }
                        Ok(())
                    },
                )
                .expect("every request is answered, or held, under its own id");

            let requests = requests.load(Ordering::Relaxed);
            let results = results.load(Ordering::Relaxed);
            assert!(
                results * 10 >= requests,
                "only {results} of {requests} requests reached a result; the generator is \
                 exercising refusals alone"
            );
        }
    }
}
