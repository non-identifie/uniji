//! The one seam every turn is driven through, however its session was obtained.
//!
//! The daemon holds every ACP session the same way: an `AttachedSession`, which
//! routes one session's notifications off the shared connection through a
//! dynamic handler and sends prompts as plain requests. Both the fresh path
//! (`session/new`) and the resumed one (`session/load`) end here.
//!
//! **The SDK's own `ActiveSession` is deliberately not used.** It cannot serve
//! the resumed path at all — `ConnectionTo::attach_session` is `pub(crate)`,
//! `ActiveSessionHandler` is private, and `ActiveSession`'s fields are private,
//! so there is no public route to one for a session the SDK did not just
//! create. And it cannot serve the fresh path either without losing something:
//! it keeps only the session id, the modes and `_meta` from
//! `NewSessionResponse`, dropping the `config_options` an agent declared. The
//! daemon sends its own `session/new` (see [`crate::config`]) to keep them, which
//! leaves nothing for `ActiveSession` to do.
//!
//! So the hand-rolled path is the *only* path, and `SessionChannel` bounds
//! it: `run_turn` is written once against this trait and never branches on how
//! a session was obtained.
//!
//! The trait deliberately speaks the daemon's vocabulary (`TurnUpdate`) rather than
//! the SDK's `SessionMessage`: extracting a session id from a raw `Dispatch`
//! needs `Dispatch::get_session_id`, which is also `pub(crate)`, so the channel
//! routes on the raw `sessionId` and types the update afterwards.

use agent_client_protocol::util::MatchDispatchFrom;
use agent_client_protocol::v1::schema::{
    CancelNotification, ContentBlock, LoadSessionRequest, PromptRequest, PromptResponse,
    ResumeSessionRequest, SessionNotification, SetSessionModeRequest, SetSessionTitleRequest,
    StopReason,
};
use agent_client_protocol::{
    Agent, BoxFuture, ConnectionTo, Dispatch, DynamicHandlerGuard, HandleDispatchFrom, Handled,
    JsonRpcMessage, JsonRpcNotification, UntypedMessage,
};
use futures::StreamExt;
use futures::channel::mpsc;
use serde::Deserialize as _;
use tokio::sync::oneshot;
use uniji_protocol::entry::v2;

use crate::air_subagents::{ChildUpdate, SubagentRoutes};
use crate::config::{DeclaredLoad, SessionConfig, SetConfigOption, ask_reading};
use crate::steer::{SteeringRequest, SteeringResponse};
use uniji_adapter_host::attach::{
    ADAPTER_EXITED_METHOD, HOST_SEQ_META, HostExit, OVERFLOWED_METHOD, TURN_ENDED_METHOD,
};
use uniji_adapter_host::host_ack::{HostAcks, Route, take_error_host_seq, take_host_seq};

/// One thing that can happen to a turn in flight.
///
/// The seam types each `session/update` as a [`SessionNotification`] once, for
/// every consumer; what fails to type is kept as [`TurnUpdate::Unknown`].
#[allow(
    clippy::large_enum_variant,
    reason = "Notifications vastly outnumber Ended — one per streamed chunk against one per turn — and each is consumed immediately by `run_turn`. Boxing would put an allocation on the hot path to shrink a value that never outlives the match. The SDK's own `SessionMessage` is shaped this way for the same reason."
)]
pub(crate) enum TurnUpdate {
    Notification(SessionNotification),
    /// A `session/update` for this session that the SDK cannot type: the raw
    /// `update` object, kept as an `_sh.uniji/unknown` entry.
    Unknown(serde_json::Value),
    /// The prompt completed.
    Ended(StopReason),
    /// A permission subject's call, queued behind the updates that arrived before it.
    Asked {
        call: Box<v2::ToolCallUpdate>,
        /// Told once the call is in the transcript.
        applied: oneshot::Sender<()>,
    },
    /// A turn the previous daemon prompted is over, as its adapter host says.
    HandedOver(Result<StopReason, agent_client_protocol::Error>),
    /// An update of a sub-agent's child session.
    Child(ChildUpdate),
    /// The agent answered the prompt with an error. The turn is over, having
    /// produced nothing.
    ///
    /// A turn outcome rather than a silence. Without this variant an agent
    /// error had nowhere to go but *out of the response handler*, where the SDK
    /// reads it as a failure of the connection itself and tears the connection
    /// down — so one refused prompt was reported as the adapter exiting, taking
    /// every other session on that adapter with it, and the agent's own message
    /// reached `last_error` never and the `lost` row only as the text of a
    /// connection error. An expired credential, a provider 429, an exhausted
    /// quota and a refused model all arrive this way, so this is the common
    /// failure rather than an exotic one.
    ///
    /// The distinction the variant buys is exactly the one
    /// the `lost` status should never have had to carry: the
    /// session survives this. The agent is still there, still bound, and the
    /// next prompt may well succeed.
    Failed(agent_client_protocol::Error),
}

/// Stops the turn running on one ACP session, from outside the task driving it.
///
/// A handle rather than a method on `SessionChannel` because of where the two
/// live: the channel is owned by the task looping on `read_update`, which is
/// parked on exactly the await a cancel has to interrupt. Nothing can reach it
/// while it waits, so the ability to cancel is lifted out to a value the session
/// list can hold and any connection can fire.
///
/// Cloneable and `Send` for that reason — one per session in
/// [`crate::state::SessionEntry`], fired from whichever connection asked.
#[derive(Clone)]
pub(crate) struct CancelHandle {
    cx: ConnectionTo<Agent>,
    /// The **agent's** id for the session, not the daemon's: this goes out on ACP.
    acp_session_id: String,
}

impl std::fmt::Debug for CancelHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CancelHandle")
            .field("acp_session_id", &self.acp_session_id)
            .finish_non_exhaustive()
    }
}

impl CancelHandle {
    #[must_use]
    pub(crate) fn new(cx: ConnectionTo<Agent>, acp_session_id: String) -> Self {
        Self { cx, acp_session_id }
    }

    /// # Errors
    ///
    /// When the notification could not be written.
    pub(crate) fn cancel(&self) -> Result<(), agent_client_protocol::Error> {
        self.cancel_other(&self.acp_session_id)
    }

    /// # Errors
    ///
    /// When the notification could not be written.
    pub(crate) fn cancel_other(
        &self,
        acp_session_id: &str,
    ) -> Result<(), agent_client_protocol::Error> {
        self.cx
            .send_notification(CancelNotification::new(acp_session_id.to_string()))
    }

    /// Sends AIR's `_session/async_task/stop`, answering whether the adapter
    /// took it. Taken means asked to stop: the end arrives as the task's state.
    ///
    /// # Errors
    ///
    /// When the request could not be sent or the adapter answered with an error.
    pub(crate) async fn stop_async_task(
        &self,
        async_task_id: String,
    ) -> Result<bool, agent_client_protocol::Error> {
        let reply = self
            .cx
            .send_request(crate::air_tasks::StopRequest {
                session_id: self.acp_session_id.clone(),
                async_task_id,
            })
            .block_task()
            .await?;
        Ok(reply.stopped)
    }

    // docs/protocol/tool-calls.md#background-work
    /// Taken means asked to stop, as `stop_async_task`'s reply does.
    pub(crate) async fn cancel_terminal(
        &self,
        terminal_id: String,
    ) -> Result<(), agent_client_protocol::Error> {
        self.cx
            .send_request(crate::terminal_cancel::TerminalCancelRequest {
                session_id: self.acp_session_id.clone(),
                terminal_id,
            })
            .block_task()
            .await?;
        Ok(())
    }
}

/// Changes one of the agent's own settings on a session, from outside the task
/// driving it.
///
/// A handle, held beside the session's cancel handle, for the same reason: the connection
/// belongs to the task looping on `read_update`, and a config change arrives on
/// whichever client connection asked. ACP is explicit that an option is
/// settable while a turn is running, so this must not be routed through
/// anything that waits for the turn to finish.
#[derive(Clone)]
pub struct ConfigHandle {
    cx: ConnectionTo<Agent>,
    /// The **agent's** id for the session, not the daemon's: this goes out on ACP.
    acp_session_id: String,
}

impl std::fmt::Debug for ConfigHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConfigHandle")
            .field("acp_session_id", &self.acp_session_id)
            .finish_non_exhaustive()
    }
}

impl ConfigHandle {
    #[must_use]
    pub(crate) fn new(cx: ConnectionTo<Agent>, acp_session_id: String) -> Self {
        Self { cx, acp_session_id }
    }

    /// Sends `session/set_config_option`, answering with the agent's resulting
    /// option set.
    ///
    /// The whole set rather than the one that moved, because that is what ACP
    /// replies with: setting a model can narrow the reasoning levels that model
    /// offers, and a caller told only about its own write would show the rest
    /// as they were before.
    pub(crate) async fn set_config_option(
        &self,
        config_id: String,
        value: serde_json::Value,
    ) -> Result<Vec<serde_json::Value>, agent_client_protocol::Error> {
        let result = self
            .cx
            .send_request(SetConfigOption {
                session_id: self.acp_session_id.clone(),
                config_id,
                value,
            })
            .block_task()
            .await?;
        Ok(result.config_options)
    }

    /// Sends `session/set_mode` — the older mechanism, for an adapter that
    /// declared `modes` rather than a `mode` config option.
    ///
    /// Answers with nothing: `SetSessionModeResponse` is empty, so the caller's
    /// own record of the declared modes is what the new current value is folded
    /// into. That asymmetry with [`Self::set_config_option`] is ACP's, not
    /// the daemon's.
    pub(crate) async fn set_mode(
        &self,
        mode_id: String,
    ) -> Result<(), agent_client_protocol::Error> {
        self.cx
            .send_request(SetSessionModeRequest::new(
                self.acp_session_id.clone(),
                mode_id,
            ))
            .block_task()
            .await?;
        Ok(())
    }
}

/// Names a session in its agent's own list. Held only for a session whose adapter advertised
/// `sessionCapabilities.title`.
#[derive(Clone)]
pub struct TitleHandle {
    cx: ConnectionTo<Agent>,
    /// The **agent's** id for the session, not the daemon's: this goes out on ACP.
    acp_session_id: String,
}

impl std::fmt::Debug for TitleHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TitleHandle")
            .field("acp_session_id", &self.acp_session_id)
            .finish_non_exhaustive()
    }
}

impl TitleHandle {
    #[must_use]
    pub(crate) fn new(cx: ConnectionTo<Agent>, acp_session_id: String) -> Self {
        Self { cx, acp_session_id }
    }

    /// Queues `session/set_title` before returning, so titles reach the agent in the order they
    /// were set. A refusal is only logged: the title is Uniji's either way.
    pub(crate) fn send(&self, title: &str) {
        let sent = self.cx.send_request(SetSessionTitleRequest::new(
            self.acp_session_id.clone(),
            title,
        ));
        let acp_session_id = self.acp_session_id.clone();
        tokio::spawn(async move {
            if let Err(error) = sent.block_task().await {
                tracing::warn!(%acp_session_id, %error, "the agent did not take the session's title");
            }
        });
    }
}

/// Injects a message into the turn running on a session, from outside the
/// task driving it.
///
/// A handle, held beside the session's cancel handle, for the same reason: the connection
/// belongs to the task parked on `read_update`, and a steer has to reach the
/// agent *while* that task is parked — the whole point is landing inside the
/// turn it is waiting on. Held only for a session whose adapter advertised
/// the extension (`crate::steer::advertised`), so its presence is the
/// capability.
#[derive(Clone)]
pub struct SteerHandle {
    cx: ConnectionTo<Agent>,
    /// The **agent's** id for the session, not the daemon's: this goes out on ACP.
    acp_session_id: String,
}

impl std::fmt::Debug for SteerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SteerHandle")
            .field("acp_session_id", &self.acp_session_id)
            .finish_non_exhaustive()
    }
}

impl SteerHandle {
    #[must_use]
    pub(crate) fn new(cx: ConnectionTo<Agent>, acp_session_id: String) -> Self {
        Self { cx, acp_session_id }
    }

    /// Sends `_session/steering`, answering with what the agent did.
    ///
    /// A request rather than a notification, unlike a cancel: the agent
    /// decides whether the message went into a running turn, and only it can
    /// say.
    pub(crate) async fn steer(
        &self,
        prompt: Vec<ContentBlock>,
    ) -> Result<SteeringResponse, agent_client_protocol::Error> {
        self.cx
            .send_request(SteeringRequest::new(self.acp_session_id.clone(), prompt))
            .block_task()
            .await
    }
}

/// Puts a permission's call in one session's update queue, from outside the task reading it.
#[derive(Debug, Clone)]
pub(crate) struct CallQueue(mpsc::UnboundedSender<Sequenced>);

impl CallQueue {
    /// Resolves once the call is applied, and errs when the queue is dropped first; `None`
    /// when nothing reads it any more.
    pub(crate) fn queue(&self, call: v2::ToolCallUpdate) -> Option<oneshot::Receiver<()>> {
        let (applied, told) = oneshot::channel();
        let asked = TurnUpdate::Asked {
            call: Box::new(call),
            applied,
        };
        self.0.unbounded_send((asked, None)).ok()?;
        Some(told)
    }
}

/// Sending prompts into one ACP session and reading what comes back.
///
/// Object-safe on purpose — the two impls are chosen at runtime, per session, by
/// whether the adapter could load it — which is why the futures are boxed rather
/// than written as `async fn`.
pub(crate) trait SessionChannel: Send {
    /// Start a turn. Returns once the prompt is *sent*; the turn ends when
    /// [`Self::read_update`] yields [`TurnUpdate::Ended`].
    fn send_prompt(
        &mut self,
        prompt: Vec<ContentBlock>,
    ) -> Result<(), agent_client_protocol::Error>;

    /// Await the next update in the current turn.
    fn read_update(&mut self) -> BoxFuture<'_, Result<TurnUpdate, agent_client_protocol::Error>>;

    /// A handle that stops this session's turn from outside this channel.
    ///
    /// Taken from the channel rather than assembled by the caller so the ACP
    /// session id a cancel names is the one the prompts actually go to — the
    /// resumed path can be bound to an id the caller never chose, and the two
    /// disagreeing would cancel a session nobody is watching.
    fn cancel_handle(&self) -> CancelHandle;

    /// The update [`Self::read_update`] last returned is in the transcript.
    fn handled(&mut self) {}

    /// This session's update queue, for a channel that has one.
    fn call_queue(&self) -> Option<CallQueue> {
        None
    }

    /// Acknowledges this session's updates to the adapter host it runs on.
    fn ack_to(&mut self, _acks: &HostAcks) {}

    /// The sub-agents' child sessions whose updates this channel takes.
    fn subagent_routes(&self) -> Option<SubagentRoutes> {
        None
    }

    /// Whether an adapter host reports this session's adapter exiting.
    fn is_hosted(&self) -> bool {
        false
    }
}

/// An update and the sequence number its adapter host stamped it with.
type Sequenced = (TurnUpdate, Option<u64>);

/// One ACP session, driven from public API only.
///
/// A dynamic handler filtering this session's notifications out of the shared
/// connection, an unbounded channel to carry them, and a prompt sent as a plain
/// request whose response is folded back into the same channel as
/// [`TurnUpdate::Ended`]. Reached two ways — [`Self::attach`] for a session the daemon
/// just created, [`Self::load`] for one the agent already had.
pub(crate) struct AttachedSession {
    session_id: String,
    cx: ConnectionTo<Agent>,
    updates_tx: mpsc::UnboundedSender<Sequenced>,
    updates_rx: mpsc::UnboundedReceiver<Sequenced>,
    /// Dropping this deregisters the handler, so it lives as long as the
    /// session does.
    _handler: DynamicHandlerGuard<Agent>,
    last_seq: Option<u64>,
    acks: Option<(HostAcks, Route)>,
    routes: SubagentRoutes,
}

impl AttachedSession {
    /// Asks the agent to load `acp_session_id`, and on success returns a channel
    /// driving it, with whatever configuration the reply declared — see
    /// [`SessionConfig::loaded`].
    ///
    /// The handler is registered **before** the request goes out: an agent
    /// replaying a loaded session's history streams `session/update`s while
    /// `session/load` is still in flight, and anything arriving before the
    /// handler exists would be dropped by the connection's default handler.
    pub(crate) async fn load(
        cx: ConnectionTo<Agent>,
        acp_session_id: String,
        cwd: std::path::PathBuf,
        handed: crate::client_setup::Handed,
        system_prompt: Option<agent_client_protocol::v1::schema::SystemPrompt>,
    ) -> Result<(Self, Option<SessionConfig>), agent_client_protocol::Error> {
        let mut session = Self::attach(cx, acp_session_id)?;

        let request = LoadSessionRequest::new(session.session_id.clone(), cwd)
            .mcp_servers(handed.servers)
            .additional_directories(handed.roots)
            .system_prompt(system_prompt);
        let declared: DeclaredLoad = ask_reading(&session.cx, request).await?;

        // `session/load` replays history before answering; left queued, the next prompt reads it as
        // its reply. Drain only here: order is preserved and no prompt has been sent yet.
        let mut replayed = 0usize;
        while session.updates_rx.try_recv().is_ok() {
            replayed += 1;
        }
        if replayed > 0 {
            tracing::debug!(
                acp_session_id = %session.session_id,
                replayed,
                "discarded the loaded session's replayed history"
            );
        }

        Ok((session, SessionConfig::loaded(&declared)))
    }

    /// [`Self::load`] for an agent that offers `session/resume` instead: its
    /// context comes back with no history streamed, so there is nothing to drain.
    pub(crate) async fn resume(
        cx: ConnectionTo<Agent>,
        acp_session_id: String,
        cwd: std::path::PathBuf,
        handed: crate::client_setup::Handed,
        system_prompt: Option<agent_client_protocol::v1::schema::SystemPrompt>,
    ) -> Result<(Self, Option<SessionConfig>), agent_client_protocol::Error> {
        let session = Self::attach(cx, acp_session_id)?;
        let request = ResumeSessionRequest::new(session.session_id.clone(), cwd)
            .mcp_servers(handed.servers)
            .additional_directories(handed.roots)
            .system_prompt(system_prompt);
        let declared: DeclaredLoad = ask_reading(&session.cx, request).await?;
        Ok((session, SessionConfig::loaded(&declared)))
    }

    /// Routes an ACP session's notifications off `cx`, asking the agent for
    /// nothing.
    ///
    /// The half [`Self::load`] shares with a session the daemon has just created. A
    /// fresh session registers its handler **after** `session/new` answers,
    /// because the id to filter on is what the answer carries — the same
    /// ordering the SDK's own `attach_session` uses, and the same narrow window
    /// it lives with. A load registers **before** its request goes out, because
    /// a loaded session's replayed history starts arriving while the request is
    /// still in flight.
    pub(crate) fn attach(
        cx: ConnectionTo<Agent>,
        acp_session_id: String,
    ) -> Result<Self, agent_client_protocol::Error> {
        let (updates_tx, updates_rx) = mpsc::unbounded();
        let routes = SubagentRoutes::default();
        let handler = cx.add_dynamic_handler(AttachedSessionHandler {
            session_id: acp_session_id.clone(),
            updates_tx: updates_tx.clone(),
            routes: routes.clone(),
        })?;

        Ok(Self {
            session_id: acp_session_id,
            cx,
            updates_tx,
            updates_rx,
            _handler: handler,
            last_seq: None,
            acks: None,
            routes,
        })
    }
}

impl SessionChannel for AttachedSession {
    fn send_prompt(
        &mut self,
        prompt: Vec<ContentBlock>,
    ) -> Result<(), agent_client_protocol::Error> {
        let updates_tx = self.updates_tx.clone();
        let acks = self.acks.as_ref().map(|(acks, _)| acks.clone());
        self.cx
            .send_request_to(Agent, PromptRequest::new(self.session_id.clone(), prompt))
            .on_receiving_result(async move |result| {
                // An error is sent as a turn outcome: returned from the closure, the SDK would read
                // it as the connection failing, and the receiver never sees a close.
                let (update, seq) = match result {
                    Ok(PromptResponse {
                        stop_reason,
                        mut meta,
                        ..
                    }) => {
                        let seq = meta
                            .as_mut()
                            .and_then(|meta| meta.remove(HOST_SEQ_META))
                            .and_then(|seq| seq.as_u64());
                        let update = match meta.as_ref().and_then(crate::air_failure::read) {
                            Some(reported) => TurnUpdate::Failed(reported.turn_error()),
                            None => TurnUpdate::Ended(stop_reason),
                        };
                        (update, seq)
                    }
                    Err(mut error) => {
                        let seq = take_error_host_seq(&mut error);
                        (TurnUpdate::Failed(error), seq)
                    }
                };
                updates_tx.unbounded_send((update, seq)).map_err(|closed| {
                    if let (Some(acks), Some(seq)) = (&acks, seq) {
                        acks.abandoned(seq);
                    }
                    agent_client_protocol::Error::into_internal_error(closed)
                })
            })
    }

    fn read_update(&mut self) -> BoxFuture<'_, Result<TurnUpdate, agent_client_protocol::Error>> {
        Box::pin(async move {
            let (update, seq) = self.updates_rx.next().await.ok_or_else(|| {
                agent_client_protocol::Error::internal_error()
                    .data("session channel closed unexpectedly")
            })?;
            if let (Some(seq), Some((acks, _))) = (seq, &self.acks) {
                acks.taken(seq);
            }
            crate::session_file::take_lost_write();
            self.last_seq = seq;
            Ok(update)
        })
    }

    fn cancel_handle(&self) -> CancelHandle {
        CancelHandle::new(self.cx.clone(), self.session_id.clone())
    }

    fn call_queue(&self) -> Option<CallQueue> {
        Some(CallQueue(self.updates_tx.clone()))
    }

    /// An update whose record was lost stays unacked, for the host to replay to the next daemon.
    fn handled(&mut self) {
        let seq = self.last_seq.take();
        if crate::session_file::take_lost_write() {
            tracing::warn!(acp_session_id = %self.session_id, ?seq, "not acknowledging an update whose record was not written");
            return;
        }
        if let (Some(seq), Some((acks, _))) = (seq, &self.acks) {
            acks.done(seq);
        }
    }

    fn ack_to(&mut self, acks: &HostAcks) {
        self.acks = Some((acks.clone(), acks.route(&self.session_id)));
        self.routes.ack_to(acks);
    }

    fn subagent_routes(&self) -> Option<SubagentRoutes> {
        Some(self.routes.clone())
    }

    fn is_hosted(&self) -> bool {
        self.acks.is_some()
    }
}

impl Drop for AttachedSession {
    fn drop(&mut self) {
        self.routes.release();
        release(self.acks.take(), self.last_seq, &mut self.updates_rx);
    }
}

/// Every stamped update a channel took and will never handle is acked, or the
/// host's acknowledgements stall behind it. The queue closes before it drains, so
/// an update sent after the drain finds it closed, and the route then acks what is
/// still on its way and stops routing, so an update arriving afterwards is acked as
/// unrouted.
fn release(
    acks: Option<(HostAcks, Route)>,
    unhandled: Option<u64>,
    updates: &mut mpsc::UnboundedReceiver<Sequenced>,
) {
    updates.close();
    let Some((_, route)) = acks else {
        return;
    };
    let queued = std::iter::from_fn(|| updates.try_recv().ok()).filter_map(|(_, seq)| seq);
    route.discard(unhandled.into_iter().chain(queued));
}

/// Routes one loaded session's notifications off the shared connection.
///
/// Mirrors the SDK's own private session handler: a connection carries
/// every session on the adapter, so a handler that grabbed everything would
/// steal another session's updates. Anything not ours is handed back untouched.
struct AttachedSessionHandler {
    session_id: String,
    updates_tx: mpsc::UnboundedSender<Sequenced>,
    routes: SubagentRoutes,
}

impl HandleDispatchFrom<Agent> for AttachedSessionHandler {
    async fn handle_dispatch_from(
        &mut self,
        message: Dispatch,
        cx: ConnectionTo<Agent>,
    ) -> Result<Handled<Dispatch>, agent_client_protocol::Error> {
        MatchDispatchFrom::new(message, &cx)
            .if_notification_from(Agent, async |notification: LooseSessionUpdate| {
                let own = notification.session_id() == Some(self.session_id.as_str());
                let top = match notification.session_id() {
                    Some(id) if !own => self.routes.top_of(id),
                    _ => None,
                };
                if !own && top.is_none() {
                    return Ok(Handled::No {
                        message: notification,
                        retry: false,
                    });
                }
                // Before the update goes on: the child's own updates may follow at once.
                if let Some(child) = notification.spawned_child() {
                    self.routes.admit(child, top.as_deref());
                }
                let update = match top {
                    Some(top) => notification.into_child_update(top),
                    None => notification.into_turn_update(),
                };
                // A closed receiver means the session was torn down; the
                // update has nowhere to go and dropping it is correct.
                let _ = self.updates_tx.unbounded_send(update);
                Ok(Handled::Yes)
            })
            .await
            .done()
    }

    fn describe_chain(&self) -> impl std::fmt::Debug {
        format!("AttachedSessionHandler({})", self.session_id)
    }
}

/// An adapter host's own frames on a hosted connection. Runs ahead of every
/// session's handler: it acks at once an update no session channel routes,
/// since nobody else will, and claims only the frames the host itself sends.
pub(crate) struct HostFrames<F> {
    acks: Option<HostAcks>,
    overflowed: F,
}

impl<F: Fn() + Send + Sync> HostFrames<F> {
    pub(crate) fn new(acks: Option<HostAcks>, overflowed: F) -> Self {
        Self { acks, overflowed }
    }
}

impl<F: Fn() + Send + Sync> HandleDispatchFrom<Agent> for HostFrames<F> {
    async fn handle_dispatch_from(
        &mut self,
        message: Dispatch,
        cx: ConnectionTo<Agent>,
    ) -> Result<Handled<Dispatch>, agent_client_protocol::Error> {
        let Some(acks) = &self.acks else {
            return Ok(Handled::No {
                message,
                retry: false,
            });
        };
        let overflowed = &self.overflowed;
        MatchDispatchFrom::new(message, &cx)
            .if_notification_from(Agent, async |update: LooseSessionUpdate| {
                if let Some(seq) = update.host_seq() {
                    acks.done_unless_routed(update.session_id(), seq);
                }
                Ok(Handled::No {
                    message: update,
                    retry: false,
                })
            })
            .await
            .if_notification_from(Agent, async |_: HostOverflowed| {
                overflowed();
                Ok(())
            })
            .await
            .if_notification_from(Agent, async |HostExited(exit): HostExited| {
                if let Some(exit) = exit {
                    acks.exited(exit);
                } else {
                    tracing::warn!("ignoring a malformed adapter-exited notification");
                }
                Ok(())
            })
            .await
            .done()
    }

    fn describe_chain(&self) -> impl std::fmt::Debug {
        "HostFrames"
    }
}

#[derive(Debug, Clone)]
struct HostOverflowed;

impl JsonRpcMessage for HostOverflowed {
    fn matches_method(method: &str) -> bool {
        method == OVERFLOWED_METHOD
    }

    fn method(&self) -> &str {
        OVERFLOWED_METHOD
    }

    fn to_untyped_message(&self) -> Result<UntypedMessage, agent_client_protocol::Error> {
        UntypedMessage::new(OVERFLOWED_METHOD, serde_json::json!({}))
    }

    fn parse_message(
        method: &str,
        _params: &serde_json::Value,
    ) -> Result<Self, agent_client_protocol::Error> {
        if method == OVERFLOWED_METHOD {
            Ok(Self)
        } else {
            Err(agent_client_protocol::Error::method_not_found())
        }
    }
}

impl JsonRpcNotification for HostOverflowed {}

/// `None` when the params do not parse: a parse error here would end the connection, and an
/// exit read as `HostExit::default()` would claim a clean exit at sequence zero.
#[derive(Debug, Clone)]
struct HostExited(Option<HostExit>);

impl JsonRpcMessage for HostExited {
    fn matches_method(method: &str) -> bool {
        method == ADAPTER_EXITED_METHOD
    }

    fn method(&self) -> &str {
        ADAPTER_EXITED_METHOD
    }

    fn to_untyped_message(&self) -> Result<UntypedMessage, agent_client_protocol::Error> {
        UntypedMessage::new(ADAPTER_EXITED_METHOD, self.0.unwrap_or_default())
    }

    fn parse_message(
        method: &str,
        params: &serde_json::Value,
    ) -> Result<Self, agent_client_protocol::Error> {
        if method != ADAPTER_EXITED_METHOD {
            return Err(agent_client_protocol::Error::method_not_found());
        }
        Ok(Self(HostExit::deserialize(params).ok()))
    }
}

impl JsonRpcNotification for HostExited {}

/// A `session/update` taken as raw params, so one the SDK cannot type reaches
/// the session as [`TurnUpdate::Unknown`] rather than failing the dispatch.
#[derive(Debug, Clone)]
pub(crate) struct LooseSessionUpdate {
    method: &'static str,
    params: serde_json::Value,
}

const SESSION_UPDATE: &str = "session/update";

impl LooseSessionUpdate {
    pub(crate) fn session_id(&self) -> Option<&str> {
        self.params
            .get("sessionId")
            .and_then(serde_json::Value::as_str)
    }

    pub(crate) fn host_seq(&self) -> Option<u64> {
        self.params
            .get("_meta")?
            .get(uniji_adapter_host::attach::HOST_SEQ_META)?
            .as_u64()
    }

    /// The child session a `subagent_spawned` announces.
    fn spawned_child(&self) -> Option<&str> {
        let update = self.params.get("update")?;
        crate::air_subagents::spawned_child(update)
    }

    fn into_child_update(mut self, top: String) -> Sequenced {
        let seq = take_host_seq(&mut self.params);
        let from = self.session_id().unwrap_or_default().to_string();
        let subagent = self
            .params
            .get("update")
            .and_then(crate::air_subagents::SubagentUpdate::parse)
            .and_then(Result::ok);
        let notification = SessionNotification::parse_message(SESSION_UPDATE, &self.params)
            .ok()
            .map(Box::new);
        let child = ChildUpdate {
            top,
            from,
            notification,
            subagent,
            seq,
        };
        (TurnUpdate::Child(child), seq)
    }

    fn into_turn_update(mut self) -> Sequenced {
        let seq = take_host_seq(&mut self.params);
        if self.method == TURN_ENDED_METHOD {
            return (turn_ended(&self.params), seq);
        }
        let update = match SessionNotification::parse_message(SESSION_UPDATE, &self.params) {
            Ok(notification) => TurnUpdate::Notification(notification),
            Err(err) => {
                tracing::debug!(%err, "keeping a session/update the SDK cannot type as _sh.uniji/unknown");
                TurnUpdate::Unknown(match self.params {
                    serde_json::Value::Object(mut params) => {
                        params.remove("update").unwrap_or_default()
                    }
                    _ => serde_json::Value::Null,
                })
            }
        };
        (update, seq)
    }
}

/// What an adapter host sends for a turn the previous daemon prompted.
fn turn_ended(params: &serde_json::Value) -> TurnUpdate {
    if let Some(error) = params.get("error") {
        let error = serde_json::from_value(error.clone())
            .unwrap_or_else(|_| agent_client_protocol::Error::internal_error());
        return TurnUpdate::HandedOver(Err(error));
    }
    let reported = params
        .get("_meta")
        .and_then(serde_json::Value::as_object)
        .and_then(crate::air_failure::read);
    if let Some(reported) = reported {
        return TurnUpdate::HandedOver(Err(reported.turn_error()));
    }
    let stop_reason = params
        .get("stopReason")
        .cloned()
        .and_then(|reason| serde_json::from_value(reason).ok())
        .unwrap_or(StopReason::EndTurn);
    TurnUpdate::HandedOver(Ok(stop_reason))
}

impl JsonRpcMessage for LooseSessionUpdate {
    fn matches_method(method: &str) -> bool {
        method == SESSION_UPDATE || method == TURN_ENDED_METHOD
    }

    fn method(&self) -> &str {
        self.method
    }

    fn to_untyped_message(&self) -> Result<UntypedMessage, agent_client_protocol::Error> {
        UntypedMessage::new(self.method, &self.params)
    }

    fn parse_message(
        method: &str,
        params: &serde_json::Value,
    ) -> Result<Self, agent_client_protocol::Error> {
        let method = match method {
            SESSION_UPDATE => SESSION_UPDATE,
            TURN_ENDED_METHOD => TURN_ENDED_METHOD,
            _ => return Err(agent_client_protocol::Error::method_not_found()),
        };
        Ok(Self {
            method,
            params: params.clone(),
        })
    }
}

impl JsonRpcNotification for LooseSessionUpdate {}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn loose(params: &serde_json::Value) -> LooseSessionUpdate {
        LooseSessionUpdate::parse_message(SESSION_UPDATE, params).expect("any params parse")
    }

    fn turn_ended(params: &serde_json::Value) -> Sequenced {
        LooseSessionUpdate::parse_message(uniji_adapter_host::attach::TURN_ENDED_METHOD, params)
            .expect("a turn end parses")
            .into_turn_update()
    }

    #[test]
    fn a_malformed_adapter_exit_reads_as_no_exit_rather_than_a_clean_one() {
        let parse = |params| HostExited::parse_message(ADAPTER_EXITED_METHOD, &params);
        let HostExited(malformed) = parse(json!({"seq": "seven"})).expect("never refused");
        assert_eq!(malformed, None);
        let HostExited(exit) = parse(json!({"seq": 7, "code": 1})).expect("parses");
        assert_eq!(
            exit,
            Some(HostExit {
                seq: 7,
                code: Some(1),
                signal: None
            })
        );
    }

    #[test]
    fn a_channel_dropped_by_a_leaving_daemon_acks_nothing_it_did_not_handle() {
        let dir = tempfile::tempdir().expect("tempdir");
        let acks = HostAcks::new(dir.path().join("stub.1.sock"));
        let route = acks.route("s");
        let (tx, mut rx) = mpsc::unbounded::<Sequenced>();
        tx.unbounded_send((TurnUpdate::Unknown(json!({})), Some(2)))
            .expect("queued");
        acks.stop();
        release(Some((acks.clone(), route)), Some(1), &mut rx);
        assert_eq!(acks.acked(), 0);
        acks.done_unless_routed(Some("s"), 1);
        assert_eq!(acks.acked(), 0, "what arrives next is still the session's");
    }

    #[test]
    fn a_channel_dropped_with_updates_queued_acks_them_and_stops_routing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let acks = HostAcks::new(dir.path().join("stub.1.sock"));
        let route = acks.route("s");
        let (tx, mut rx) = mpsc::unbounded::<Sequenced>();
        tx.unbounded_send((TurnUpdate::Unknown(json!({})), Some(2)))
            .expect("queued");
        release(Some((acks.clone(), route)), Some(1), &mut rx);
        assert_eq!(acks.acked(), 2, "the unread and the unhandled are acked");
        acks.done_unless_routed(Some("s"), 3);
        assert_eq!(acks.acked(), 3, "a later update is no longer routed");
    }

    #[test]
    fn a_channel_closed_with_a_routed_update_in_dispatch_acks_past_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let acks = HostAcks::new(dir.path().join("stub.1.sock"));
        let route = acks.route("s");
        let (tx, mut rx) = mpsc::unbounded::<Sequenced>();
        acks.done_unless_routed(Some("s"), 1);
        acks.done_unless_routed(Some("s"), 2);
        tx.unbounded_send((TurnUpdate::Unknown(json!({})), Some(1)))
            .expect("queued");
        release(Some((acks.clone(), route)), None, &mut rx);
        assert!(
            tx.unbounded_send((TurnUpdate::Unknown(json!({})), Some(2)))
                .is_err(),
            "the update in dispatch finds the queue closed"
        );
        assert_eq!(acks.acked(), 2, "the queued and the in-dispatch are acked");
    }

    #[test]
    fn a_handed_over_turn_end_reads_as_the_turns_end_with_its_seq() {
        let (update, seq) = turn_ended(&json!({
            "sessionId": "acp-1",
            "stopReason": "max_tokens",
            "_meta": {"sh.uniji/hostSeq": 4},
        }));
        assert!(matches!(
            update,
            TurnUpdate::HandedOver(Ok(StopReason::MaxTokens))
        ));
        assert_eq!(seq, Some(4));
    }

    #[test]
    fn a_handed_over_air_failure_reads_as_a_failed_turn() {
        let (update, seq) = turn_ended(&json!({
            "sessionId": "acp-1",
            "stopReason": "end_turn",
            "_meta": {"sh.uniji/hostSeq": 5, "jetbrains": {"air": {"version": 1, "sessionFailure": {
                "category": "limit", "severity": "error",
                "title": "Claude is temporarily rate limited.", "actions": ["retry"]
            }}}},
        }));
        assert!(matches!(
            update,
            TurnUpdate::HandedOver(Err(error)) if error.message == "Claude is temporarily rate limited."
        ));
        assert_eq!(seq, Some(5));
    }

    #[test]
    fn a_handed_over_turn_error_reads_as_a_failed_turn() {
        let (update, _) = turn_ended(&json!({
            "sessionId": "acp-1",
            "error": {"code": -32603, "message": "boom"},
        }));
        assert!(matches!(update, TurnUpdate::HandedOver(Err(error)) if error.message == "boom"));
    }

    #[test]
    fn an_update_the_sdk_cannot_type_becomes_unknown_with_its_raw_update() {
        let update = json!({"sessionUpdate": "hologram", "x": 1});
        let notification = loose(&json!({"sessionId": "acp-1", "update": update}));
        assert_eq!(notification.session_id(), Some("acp-1"));
        assert!(matches!(
            notification.into_turn_update().0,
            TurnUpdate::Unknown(raw) if raw == update
        ));
    }

    #[test]
    fn an_update_the_sdk_types_stays_a_notification() {
        let notification = loose(&json!({
            "sessionId": "acp-1",
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "hi"}}
        }));
        assert!(matches!(
            notification.into_turn_update().0,
            TurnUpdate::Notification(_)
        ));
    }

    #[test]
    fn another_sessions_update_is_handed_back_untouched() {
        let params = json!({"sessionId": "acp-2", "update": {"sessionUpdate": "hologram"}});
        let untyped = loose(&params).to_untyped_message().expect("re-serialises");
        assert_eq!(
            (untyped.method(), untyped.params()),
            (SESSION_UPDATE, &params)
        );
        assert!(!LooseSessionUpdate::matches_method("session/prompt"));
    }
}
