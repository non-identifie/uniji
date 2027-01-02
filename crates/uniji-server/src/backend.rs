//! What a Uniji protocol server asks of whatever backs it.

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use crate::upstream_link::UpstreamLink;
use serde_json::Value;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use uniji_protocol::account::AccountListResponse;
use uniji_protocol::auth::{AgentAuthStatusRequest, AgentLoginRequest, AgentLogoutRequest};
use uniji_protocol::backend::AdvertisedBackend;
use uniji_protocol::directory::ListDirectoryRequest;
use uniji_protocol::elicitation::RespondElicitationRequest;
use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload, RpcError};
use uniji_protocol::event::Event;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::initialize::{
    AccountsCapability, AdvertisedAgent, AgentCapabilities, Implementation, InitializeRequest,
    PushCapability, UpstreamCapability,
};
use uniji_protocol::method;
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_protocol::prompt::{
    CancelSessionNotification, CancelTerminalRequest, CancelToolCallRequest, PromptDelivery,
    PromptRequest,
};
use uniji_protocol::push::{ClientPresenceNotification, PushRegisterRequest};
use uniji_protocol::sequence::{Seq, Topic};
use uniji_protocol::session::{
    ArchiveSessionRequest, CloseSessionRequest, CloseSessionResponse, DeleteSessionRequest,
    DetachRequest, DisarmArchiveRequest, DismissAttentionRequest, ExplainRequest, ForkCapability,
    ForkSessionRequest, GenerateTitleRequest, ListSessionsRequest, MarkReadRequest,
    NewSessionRequest, OpenSessionRequest, PageRequest, ResumeSessionRequest, RewindRequest,
    SessionDiffRequest, SessionReferencesRequest, SetMarkRequest, SetParentRequest,
    SetSessionTitleRequest, UnarchiveSessionRequest,
};
use uniji_protocol::session_options::{SessionOptionsRequest, SetSessionConfigOptionRequest};

use crate::questions::Pending;
use crate::serve::{Origin, RequestAsks};
use crate::snapshot::SnapshotHold;
use crate::submissions::Submissions;

/// A request's answer: the result to send, or the error the client reads.
pub type Reply = Result<Value, RpcError>;

/// A client's `$/cancel_request` for one `session/prompt`, and the backend's
/// word that the prompt queued behind a running turn. A queued prompt can be
/// withdrawn; one already running cannot.
#[derive(Debug)]
pub struct Withdrawal {
    withdrawn: Option<oneshot::Receiver<()>>,
    queued: Option<oneshot::Sender<()>>,
}

impl Withdrawal {
    /// The withdraw handle, the queued signal, and what the backend is handed.
    pub fn new() -> (oneshot::Sender<()>, oneshot::Receiver<()>, Self) {
        let (withdraw, withdrawn) = oneshot::channel();
        let (queued, signal) = oneshot::channel();
        let withdrawal = Self {
            withdrawn: Some(withdrawn),
            queued: Some(queued),
        };
        (withdraw, signal, withdrawal)
    }

    /// A withdrawal no client can request, for a prompt sent where none can be withdrawn.
    pub fn never() -> Self {
        Self {
            withdrawn: None,
            queued: None,
        }
    }

    /// Splits off what withdraws the prompt, for a server whose other requests may
    /// withdraw it too, and what still resolves when this request's client asks.
    pub(crate) fn shared(mut self) -> (Withdraw, Self, Self) {
        let (withdraw, withdrawn) = oneshot::channel();
        let shared = Self {
            withdrawn: Some(withdrawn),
            queued: self.queued.take(),
        };
        (Withdraw::new(withdraw), shared, self)
    }

    /// Sent once the prompt queues behind a running turn, so the requests after
    /// it are served meanwhile, out of arrival order.
    pub fn queued(&mut self) -> Option<oneshot::Sender<()>> {
        self.queued.take()
    }

    /// Resolves at most once; never once the connection is gone.
    pub async fn requested(&mut self) {
        if let Some(withdrawn) = self.withdrawn.as_mut() {
            let asked = withdrawn.await.is_ok();
            self.withdrawn = None;
            if asked {
                return;
            }
        }
        std::future::pending::<()>().await;
    }
}

/// Withdraws one prompt, from any of the requests that ask for it.
#[derive(Clone, Debug)]
pub struct Withdraw(Arc<Mutex<Option<oneshot::Sender<()>>>>);

impl Withdraw {
    fn new(withdraw: oneshot::Sender<()>) -> Self {
        Self(Arc::new(Mutex::new(Some(withdraw))))
    }

    pub(crate) fn request(&self) {
        let withdraw = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(withdraw) = withdraw {
            let _ = withdraw.send(());
        }
    }
}

/// An event as a backend emits it, with the sequence number it carries, if any.
pub type Emitted = (Event, Option<Seq>);

/// What a backend asks of one connection alone, as [`Backend::notices`] hands it on.
#[derive(Debug)]
#[allow(
    clippy::exhaustive_enums,
    reason = "a kind the server skipped would be lost"
)]
pub enum Notice {
    /// A notification or a request to send it.
    Send {
        /// What the connection is sent.
        envelope: Envelope,
        /// Fired once the notice is queued on the connection.
        taken: Option<oneshot::Sender<()>>,
    },
    /// Close the connection, whatever is queued on it.
    Close,
}

/// A verb the backend has no equivalent for.
pub fn not_served(name: &str) -> impl Future<Output = Reply> + Send + use<> {
    std::future::ready(Err(RpcError::method_not_found(name)))
}

/// The events one connection hears, in the order the backend sent them.
#[derive(Debug)]
pub struct LiveEvents(Heard);

#[derive(Debug)]
enum Heard {
    Numbered(broadcast::Receiver<Numbered>),
    Counted(broadcast::Receiver<Emitted>, u64),
}

impl From<broadcast::Receiver<Numbered>> for LiveEvents {
    fn from(events: broadcast::Receiver<Numbered>) -> Self {
        Self(Heard::Numbered(events))
    }
}

/// For a backend whose replay reflects none of its events: numbered as this connection hears them.
impl From<broadcast::Receiver<Emitted>> for LiveEvents {
    fn from(events: broadcast::Receiver<Emitted>) -> Self {
        Self(Heard::Counted(events, 0))
    }
}

impl LiveEvents {
    /// The next event. Cancel safe.
    ///
    /// # Errors
    ///
    /// When this connection fell behind, or the backend is gone.
    pub async fn recv(&mut self) -> Result<Numbered, broadcast::error::RecvError> {
        match &mut self.0 {
            Heard::Numbered(events) => events.recv().await,
            Heard::Counted(events, number) => {
                let emitted = events.recv().await?;
                *number += 1;
                Ok(Numbered {
                    number: *number,
                    emitted,
                    via: None,
                })
            }
        }
    }

    /// How many events were sent and not yet received here.
    #[must_use]
    pub fn waiting(&self) -> usize {
        match &self.0 {
            Heard::Numbered(events) => events.len(),
            Heard::Counted(events, _) => events.len(),
        }
    }

    /// `None` when the backend numbers its own events.
    #[must_use]
    pub fn queued_through(&self) -> Option<u64> {
        match &self.0 {
            Heard::Numbered(_) => None,
            Heard::Counted(events, number) => Some(
                u64::try_from(events.len()).map_or(*number, |queued| number.saturating_add(queued)),
            ),
        }
    }
}

/// An event as every connection hears it, numbered in send order so that a
/// replay can name the last one it reflects.
#[derive(Debug, Clone)]
pub struct Numbered {
    /// The event's place in send order, counted from 1.
    pub number: u64,
    /// The event as the backend emitted it.
    pub emitted: Emitted,
    /// For a sub-agent's event, its root session: the event reaches every connection the root
    /// is active on.
    pub via: Option<String>,
}

/// What `session/resume` with no `replayFrom` sends, and the number of the last [`Numbered`] it
/// reflects.
pub type History = (Vec<Event>, u64);

/// What `session/resume`'s `replayFrom: {type: "start"}` sends, and the number of the last
/// [`Numbered`] each half reflects: a state read before the transcript reflects less.
#[derive(Debug)]
pub struct Replayed {
    /// The transcript, then the session's state and usage.
    pub events: Vec<Event>,
    /// The last event the state and usage reflect.
    pub state_through: u64,
    /// The last event the transcript reflects.
    pub transcript_through: u64,
}

impl From<History> for Replayed {
    fn from((events, through): History) -> Self {
        Self {
            events,
            state_through: through,
            transcript_through: through,
        }
    }
}

/// Whatever backs a server: it answers each verb, and [`serve`](crate::serve) reads the
/// connection, frames the answers and keeps their order. A verb with a default is optional.
pub trait Backend: Send + Sync + 'static {
    /// What a person is shown for it.
    const NAME: &'static str;
    /// What it is, as `sh.uniji/backends` spells it.
    const KIND: &'static str;

    /// Held for as long as one connection is greeted.
    type Client: Send + Sync + 'static;

    /// The server's name and version, as `initialize` reports them.
    fn implementation(&self) -> Implementation;
    /// The one entry under `sh.uniji/backends`, which every agent names: the backend itself.
    fn identity(&self) -> AdvertisedBackend {
        AdvertisedBackend::new(self.implementation().name, Self::NAME, Self::KIND)
    }
    /// Inserted before `adapters`, in the order given.
    fn capabilities(&self) -> AgentCapabilities;
    /// [`Self::capabilities`] as declared to a peer admitted as `origin`, for a backend that
    /// serves some peers more than others; the same for every peer by default.
    fn capabilities_for(&self, _origin: &Origin) -> AgentCapabilities {
        self.capabilities()
    }
    /// The transcript entry kinds the backend emits. Not on the wire: the backends table
    /// reads it ([`crate::features`]).
    fn entry_kinds(&self) -> &'static [&'static str] {
        uniji_protocol::entry::ENTRY_KINDS
    }
    /// The adapters `initialize` advertises, which a new session may run on.
    fn adapters(&self) -> impl Future<Output = Vec<AdvertisedAgent>> + Send;
    /// Whether `initialize` advertises `sh.uniji/accounts`; not by default.
    fn advertises_accounts(&self) -> bool {
        false
    }
    /// What `_sh.uniji/account/list` answers, beginning `hold` under the lock it is read in.
    /// Asked only of a backend that advertises accounts; none by default.
    fn accounts(&self, _hold: &SnapshotHold) -> impl Future<Output = AccountListResponse> + Send {
        std::future::ready(AccountListResponse::default())
    }
    /// What `sh.uniji/accounts` declares, for a backend that advertises accounts.
    fn accounts_capability(&self) -> AccountsCapability {
        AccountsCapability::default()
    }
    /// The topics besides `accounts` a connection may subscribe to, which `initialize` declares;
    /// none by default.
    fn topics(&self) -> Vec<Topic> {
        Vec::new()
    }
    /// The `seq` a subscription to `topic`, one of [`Backend::topics`], starts after: a snapshot
    /// read now carries every event up to it.
    fn topic_seq(&self, _topic: &Topic) -> Option<Seq> {
        None
    }
    /// The root of `session_id` when it is a sub-agent's session: a `session/cancel` naming it
    /// counts as the root's activity.
    fn root_of(&self, _session_id: &str) -> Option<String> {
        None
    }
    /// The number of the last [`Numbered`] the options a set-up of `session_id` answered with
    /// reflect: its config changes numbered up to it are not heard again.
    fn options_through(&self, _session_id: &str) -> Option<u64> {
        None
    }
    /// The home directory `initialize` declares, when known; none by default.
    fn home(&self) -> Option<&str> {
        None
    }
    /// Where a `session/new` naming no `cwd` runs, when known.
    fn default_cwd(&self) -> Option<String>;
    /// What `initialize` declares of the upstream server a translator speaks to, if any.
    fn upstream(&self) -> Option<UpstreamCapability>;

    /// What `sh.uniji/push` declares, `None` while push is not served.
    fn push(&self) -> Option<PushCapability> {
        None
    }

    /// The notifications and requests meant for `client`'s connection alone, taken once when it is greeted;
    /// none by default.
    fn notices(&self, _client: &Self::Client) -> Option<mpsc::UnboundedReceiver<Notice>> {
        None
    }

    /// Takes the response to a request one of `client`'s [`Notice`]s carried, and hands back one
    /// to any other; every one by default.
    fn take_response(
        &self,
        _client: &Self::Client,
        _id: &RequestId,
        response: ResponsePayload,
    ) -> Option<ResponsePayload> {
        Some(response)
    }

    /// Work that waits until the reply to `client`'s `method`, a success or not, has been
    /// written or has failed to be, awaited before the connection reads its next request;
    /// none by default.
    fn after_reply(
        &self,
        _client: &Self::Client,
        _method: &str,
        _succeeded: bool,
    ) -> Option<impl Future<Output = ()> + Send> {
        None::<std::future::Ready<()>>
    }

    /// The link to the server a translator speaks to, as it moves after the handshake. Each
    /// greeted connection that hears it is told `_sh.uniji/backend/changed` for this backend's
    /// own entry; none by default, which reads as always live.
    fn upstream_link(&self) -> Option<watch::Receiver<UpstreamLink>> {
        None
    }

    /// Resolves when the server is stopping. Each greeted connection is then told
    /// `_sh.uniji/server/stopping`, if it hears that topic, as the last thing it is sent, and is
    /// closed. Never resolves by default.
    fn stopping(&self) -> impl Future<Output = ()> + Send {
        std::future::pending()
    }

    /// Whether `method`, one the protocol does not define or a `session/options` this backend
    /// serves for no session, waits on none of the connection's requests and holds none of them: it is served alongside them, and dropped when its
    /// `$/cancel_request` arrives or the connection ends. False by default.
    fn serves_beside(&self, _method: &str) -> bool {
        false
    }

    /// Whether `client` may send `method`, asked of every request and notification once the
    /// connection is greeted. A refused request is answered with the error, a refused
    /// notification is dropped, and a client that may not answer a question is asked none.
    ///
    /// # Errors
    ///
    /// The refusal a request for `method` is answered with.
    fn admit(
        &self,
        _client: &Self::Client,
        _method: &str,
        _params: &Value,
    ) -> Result<(), RpcError> {
        Ok(())
    }

    /// Answers a client's request for a method the protocol does not define; not served by
    /// default.
    fn extension(
        &self,
        _client: &Self::Client,
        method: &str,
        _params: Value,
    ) -> impl Future<Output = Reply> + Send {
        not_served(method)
    }

    /// Answers `_sh.uniji/push/register`; not served by default.
    fn push_register(
        &self,
        _client: &Self::Client,
        _params: PushRegisterRequest,
    ) -> impl Future<Output = Reply> + Send {
        not_served(uniji_protocol::method::PUSH_REGISTER)
    }

    /// Takes a client's presence notification; ignored by default.
    fn presence(
        &self,
        _client: &Self::Client,
        _params: ClientPresenceNotification,
    ) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }

    /// What one connection holds once its first `initialize` is accepted, dropped with the
    /// connection.
    ///
    /// # Errors
    ///
    /// The error that `initialize` is answered with, leaving the connection ungreeted.
    fn connected(
        &self,
        origin: &Origin,
        initialize: &InitializeRequest,
    ) -> Result<Self::Client, RpcError>;
    /// Takes a repeated `initialize` into `client`, which is left as it was when refused.
    ///
    /// # Errors
    ///
    /// The error the repeat is answered with, leaving the previous `initialize` in effect.
    fn reconnected(
        &self,
        _client: &mut Self::Client,
        _initialize: &InitializeRequest,
    ) -> Result<(), RpcError> {
        Ok(())
    }
    /// How long one write to `client` may take before its connection is dropped; unbounded by
    /// default.
    fn write_within(&self, _client: &Self::Client) -> Option<std::time::Duration> {
        None
    }
    /// The live events a newly greeted connection hears.
    fn greet(&self) -> impl Future<Output = LiveEvents> + Send;
    /// Makes `session_id`'s history ready for [`Backend::replay`], before the live stream is
    /// held back for it. By default opens the session, outside any snapshot.
    ///
    /// # Errors
    ///
    /// The error the `session/resume` is answered with, such as an unknown session.
    fn seed_known(&self, session_id: &str) -> impl Future<Output = Result<(), RpcError>> + Send {
        let open = OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        };
        async move {
            self.open_session(open, &SnapshotHold::none())
                .await
                .map(|_| ())
        }
    }
    /// What a `session/resume` replaying from the start sends for `session_id`. By default the
    /// backend replays no history, and the resume is refused.
    ///
    /// # Errors
    ///
    /// The error the `session/resume` is answered with, such as an unknown session.
    fn replay(&self, _session_id: &str) -> impl Future<Output = Result<Replayed, RpcError>> + Send {
        std::future::ready(Err(RpcError::invalid_params(
            "this server replays no history",
        )))
    }
    /// What a `session/resume` with no `replayFrom` sends for `session_id`, its state and usage
    /// ([`crate::replay::current`]), and the number of the last [`Numbered`] it reflects: 0 for a
    /// backend whose events are numbered as each connection hears them, whose connection counts
    /// what it had queued before asking ([`LiveEvents::queued_through`]).
    ///
    /// # Errors
    ///
    /// [`RpcError::unknown_session`] for a session gone since the resume answered.
    fn current_state(
        &self,
        session_id: &str,
    ) -> impl Future<Output = Result<History, RpcError>> + Send;

    /// Whether the server lists `session_id`, without binding it.
    ///
    /// # Errors
    ///
    /// [`RpcError::unknown_session`] for one it does not list, or the reason it cannot tell.
    fn known_session(&self, session_id: &str) -> impl Future<Output = Result<(), RpcError>> + Send;

    /// Answers `session/list`.
    fn list_sessions(&self, params: ListSessionsRequest) -> impl Future<Output = Reply> + Send;
    /// Answers `_sh.uniji/session/open`, beginning `hold` under the lock its snapshot is read in.
    fn open_session(
        &self,
        params: OpenSessionRequest,
        hold: &SnapshotHold,
    ) -> impl Future<Output = Reply> + Send;

    /// What `session_id` holds pending, as [`Backend::open_session`] lists it, asked of a
    /// connection the session becomes active on. The forwarder waits on it, so it reads what the
    /// backend already holds and asks its upstream nothing.
    fn pending_questions(&self, session_id: &str) -> impl Future<Output = Pending> + Send;

    /// Answers `_sh.uniji/session/page` with a page of transcript entries, beginning `hold` as
    /// [`Backend::open_session`] does; not served by default.
    fn page(
        &self,
        _params: PageRequest,
        _hold: &SnapshotHold,
    ) -> impl Future<Output = Reply> + Send {
        not_served(uniji_protocol::method::PAGE)
    }

    /// The prompts sent with an `idempotencyKey`, which every connection to this backend shares.
    /// A keyed prompt reaches [`Backend::prompt`] once, however many requests ask for it.
    fn submissions(&self) -> &Submissions<Withdraw>;
    /// Answers `session/prompt` once its message is inserted; `withdrawal` resolves if the client
    /// withdraws it while it waits. Its queued signal says the backend accepted the prompt and
    /// holds it, so the requests after it are served meanwhile. With no turn running, `delivery`
    /// changes nothing.
    fn prompt(
        &self,
        params: PromptRequest,
        delivery: Option<PromptDelivery>,
        withdrawal: Withdrawal,
    ) -> impl Future<Output = Reply> + Send;
    /// Answers `_sh.uniji/file/upload`.
    fn upload(&self, params: UploadFileRequest) -> impl Future<Output = Reply> + Send;
    /// Answers `_sh.uniji/file/fetch`.
    fn fetch(&self, params: FetchFileRequest) -> impl Future<Output = Reply> + Send;
    /// Answers `_sh.uniji/session/rewind`.
    fn rewind(&self, params: RewindRequest) -> impl Future<Output = Reply> + Send;
    /// The session's `capabilities.fork` as it is bound now, which
    /// [`crate::fork::admit`] reads before [`Backend::fork`] is called.
    fn fork_capability(
        &self,
        session_id: &str,
    ) -> impl Future<Output = Result<Option<ForkCapability>, RpcError>> + Send;
    /// Called only for a fork [`crate::fork::admit`] let through.
    fn fork(&self, params: ForkSessionRequest) -> impl Future<Output = Reply> + Send;
    /// Takes ACP's `session/cancel` notification, which stops the running turn. Nothing is
    /// answered: a refusal is logged and the reply discarded.
    fn cancel(&self, params: CancelSessionNotification) -> impl Future<Output = Reply> + Send;
    /// Answers `tool_call/cancel`. A translator's calls advertise no
    /// `capabilities.cancel`, so ACP's answer to naming one is `-32602`, the default.
    fn cancel_tool_call(
        &self,
        params: CancelToolCallRequest,
    ) -> impl Future<Output = Reply> + Send {
        async move {
            self.known_session(&params.session_id.0).await?;
            Err(RpcError::invalid_params(format!(
                "tool call {} cannot be cancelled",
                params.tool_call_id
            )))
        }
    }
    /// Answers `terminal/cancel`. A translator whose terminals advertise no
    /// `capabilities.cancel` keeps this default, ACP's `-32602`.
    fn cancel_terminal(&self, params: CancelTerminalRequest) -> impl Future<Output = Reply> + Send {
        async move {
            self.known_session(&params.session_id.0).await?;
            Err(RpcError::invalid_params(format!(
                "terminal {} cannot be cancelled",
                params.terminal_id
            )))
        }
    }
    /// Answers `session/set_title`.
    fn rename(&self, params: SetSessionTitleRequest) -> impl Future<Output = Reply> + Send;
    /// Answers `session/set_title` with no `title`, by generating one. A server that does not
    /// declare `sh.uniji/generateTitle` keeps this default, ACP's `-32602` for the missing member.
    fn generate_title(&self, _params: GenerateTitleRequest) -> impl Future<Output = Reply> + Send {
        std::future::ready(Err(RpcError::invalid_params(
            "missing `title`: this server generates none",
        )))
    }
    /// Answers `_sh.uniji/permission/respond` with the client's choice for a pending request, once
    /// the agent has accepted it. Whatever the answer, a request that has resolved by then has
    /// had its resolution sent to the live events.
    fn respond_permission(
        &self,
        params: RespondPermissionRequest,
    ) -> impl Future<Output = Reply> + Send;
    /// Answers `_sh.uniji/elicitation/respond` with the client's answer to a pending question, as
    /// [`Backend::respond_permission`] does.
    fn respond_elicitation(
        &self,
        params: RespondElicitationRequest,
    ) -> impl Future<Output = Reply> + Send;
    /// Answers `session/set_config_option`.
    fn set_config_option(
        &self,
        params: SetSessionConfigOptionRequest,
    ) -> impl Future<Output = Reply> + Send;
    /// Answers `session/new`.
    fn new_session(&self, params: NewSessionRequest) -> impl Future<Output = Reply> + Send;
    /// Answers `session/options`: a preview of a new session, or, naming a `sessionId`, that
    /// session's current set and commands, read with the request's `additionalDirectories`.
    fn session_options(&self, params: SessionOptionsRequest) -> impl Future<Output = Reply> + Send;
    /// Answers `_sh.uniji/directory/list`.
    fn list_directory(&self, params: ListDirectoryRequest) -> impl Future<Output = Reply> + Send;
    /// Answers `session/close`. ACP's close stops the running turn and leaves the session
    /// listed. A backend that can free an agent only by filing it, as every translator's can,
    /// serves no more than that. A session that does not exist is answered too, and a cancel
    /// that fails does not fail the close (the protocol specification's *Session setup* page,
    /// § Closing a session).
    fn close(&self, params: CloseSessionRequest) -> impl Future<Output = Reply> + Send {
        async move {
            let cancel = CancelSessionNotification::new(params.session_id);
            let _ = self.cancel(cancel).await;
            encoded(&CloseSessionResponse::new())
        }
    }
    /// Answers `session/resume`, which binds no agent unless it carries `configOptions` and
    /// refuses an archived session with [`archived`](crate::placement::archived).
    fn resume(&self, params: ResumeSessionRequest) -> impl Future<Output = Reply> + Send;
    /// Answers `session/delete`.
    fn delete(&self, params: DeleteSessionRequest) -> impl Future<Output = Reply> + Send;
    /// Answers `_sh.uniji/session/mark_read`.
    fn mark_read(&self, params: MarkReadRequest) -> impl Future<Output = Reply> + Send;

    /// Answers `_sh.uniji/session/set_mark`, which pins a session or sets it aside; not served by default.
    fn set_mark(&self, _params: SetMarkRequest) -> impl Future<Output = Reply> + Send {
        not_served(uniji_protocol::method::SET_MARK)
    }

    /// Answers `_sh.uniji/session/set_parent`, checked with
    /// [`placement::check_move`](crate::placement::check_move); not served by default.
    fn set_parent(&self, _params: SetParentRequest) -> impl Future<Output = Reply> + Send {
        not_served(uniji_protocol::method::SET_PARENT)
    }

    /// Answers `_sh.uniji/session/detach`, checked with
    /// [`placement::check_detach`](crate::placement::check_detach); not served by default.
    fn detach(&self, _params: DetachRequest) -> impl Future<Output = Reply> + Send {
        not_served(uniji_protocol::method::DETACH)
    }

    /// Answers `_sh.uniji/session/dismiss_attention`; not served by default.
    fn dismiss_attention(
        &self,
        _params: DismissAttentionRequest,
    ) -> impl Future<Output = Reply> + Send {
        not_served(uniji_protocol::method::DISMISS_ATTENTION)
    }

    /// Answers `_sh.uniji/session/disarm_archive`; not served by default.
    fn disarm_archive(&self, _params: DisarmArchiveRequest) -> impl Future<Output = Reply> + Send {
        not_served(uniji_protocol::method::DISARM_ARCHIVE)
    }

    /// Answers `_sh.uniji/session/diff`; not served by default. It may run beside the
    /// connection's other requests.
    fn diff(&self, _params: SessionDiffRequest) -> impl Future<Output = Reply> + Send {
        not_served(uniji_protocol::method::DIFF)
    }

    /// Answers `_sh.uniji/session/references`; not served by default. It may run beside the
    /// connection's other requests.
    fn references(&self, _params: SessionReferencesRequest) -> impl Future<Output = Reply> + Send {
        not_served(uniji_protocol::method::REFERENCES)
    }

    /// Answers `_sh.uniji/session/explain`; not served by default. Called for a session whose row
    /// grants `explain`, and for one that does not, which it refuses.
    fn explain(&self, _params: ExplainRequest) -> impl Future<Output = Reply> + Send {
        not_served(uniji_protocol::method::EXPLAIN)
    }

    /// Whether an agent is signed in, and how it can be. Served with the two below where
    /// `sh.uniji/auth` is declared.
    fn auth_status(&self, _params: AgentAuthStatusRequest) -> impl Future<Output = Reply> + Send {
        not_served(method::AUTH_STATUS)
    }
    /// Signs an agent in, asking the calling client alone through `asks`. Served beside the
    /// connection's other requests, and dropped when the client cancels it or is gone.
    fn auth_login(
        &self,
        _params: AgentLoginRequest,
        _asks: RequestAsks,
    ) -> impl Future<Output = Reply> + Send {
        not_served(method::AUTH_LOGIN)
    }
    /// Signs an agent out.
    fn auth_logout(&self, _params: AgentLogoutRequest) -> impl Future<Output = Reply> + Send {
        not_served(method::AUTH_LOGOUT)
    }
    /// Answers `session/archive`.
    fn archive(&self, params: ArchiveSessionRequest) -> impl Future<Output = Reply> + Send;

    /// Answers `session/unarchive`, which succeeds and changes nothing for an active session.
    fn unarchive(&self, params: UnarchiveSessionRequest) -> impl Future<Output = Reply> + Send;
}

/// Refuses a `session/options` naming a session, for a backend that cannot read a session's set
/// without binding it. One naming none passes.
///
/// # Errors
///
/// [`Backend::known_session`]'s for a session not held, else `INVALID_PARAMS`.
pub async fn refuse_named_session<B: Backend + ?Sized>(
    backend: &B,
    params: &SessionOptionsRequest,
) -> Result<(), RpcError> {
    let Some(session_id) = &params.session_id else {
        return Ok(());
    };
    backend.known_session(session_id).await?;
    Err(RpcError::invalid_params(format!(
        "session/options for session {session_id} is not served here"
    )))
}

/// The client of a [`Backend`] that tells no connection apart: `()`, which every `initialize`
/// is greeted with. Used inside `impl Backend`.
#[macro_export]
macro_rules! anonymous_clients {
    () => {
        type Client = ();

        fn connected(
            &self,
            _: &$crate::serve::Origin,
            _: &::uniji_protocol::initialize::InitializeRequest,
        ) -> ::std::result::Result<(), ::uniji_protocol::envelope::RpcError> {
            Ok(())
        }
    };
}

/// Answers each named [`Backend`] verb with the inherent method of the same name on `$hub`, which
/// takes what the verb takes and answers what it answers. Used inside `impl Backend for $hub`.
/// `pending_questions` reads a synchronous method, and `prompt` hands a steer to `$hub::steer`
/// and anything else to `$hub::prompt`, each taking the request and its withdrawal.
#[macro_export]
macro_rules! answer_with {
    ($hub:ident: $($verb:ident),+ $(,)?) => {
        $($crate::answer_with!(@verb $hub $verb);)+
    };
    (@verb $hub:ident current_state) => {
        fn current_state(
            &self,
            session_id: &str,
        ) -> impl ::std::future::Future<
            Output = ::std::result::Result<$crate::backend::History, ::uniji_protocol::envelope::RpcError>,
        > + Send {
            $hub::current_state(self, session_id)
        }
    };
    (@verb $hub:ident seed_known) => {
        fn seed_known(
            &self,
            session_id: &str,
        ) -> impl ::std::future::Future<
            Output = ::std::result::Result<(), ::uniji_protocol::envelope::RpcError>,
        > + Send {
            $hub::seed_known(self, session_id)
        }
    };
    (@verb $hub:ident known_session) => {
        fn known_session(
            &self,
            session_id: &str,
        ) -> impl ::std::future::Future<
            Output = ::std::result::Result<(), ::uniji_protocol::envelope::RpcError>,
        > + Send {
            $hub::known_session(self, session_id)
        }
    };
    (@verb $hub:ident pending_questions) => {
        fn pending_questions(
            &self,
            session_id: &str,
        ) -> impl ::std::future::Future<Output = $crate::questions::Pending> + Send {
            ::std::future::ready($hub::pending_questions(self, session_id))
        }
    };
    (@verb $hub:ident prompt) => {
        async fn prompt(
            &self,
            params: ::uniji_protocol::prompt::PromptRequest,
            delivery: ::std::option::Option<::uniji_protocol::prompt::PromptDelivery>,
            withdrawal: $crate::backend::Withdrawal,
        ) -> $crate::backend::Reply {
            match delivery {
                Some(::uniji_protocol::prompt::PromptDelivery::Steer) => {
                    $hub::steer(self, params, withdrawal).await
                }
                _ => $hub::prompt(self, params, withdrawal).await,
            }
        }
    };
    (@verb $hub:ident open_session) => {
        $crate::answer_with!(@held $hub open_session session::OpenSessionRequest);
    };
    (@verb $hub:ident page) => {
        $crate::answer_with!(@held $hub page session::PageRequest);
    };
    (@verb $hub:ident list_sessions) => { $crate::answer_with!(@fn $hub list_sessions session::ListSessionsRequest); };
    (@verb $hub:ident upload) => { $crate::answer_with!(@fn $hub upload file::UploadFileRequest); };
    (@verb $hub:ident fetch) => { $crate::answer_with!(@fn $hub fetch file::FetchFileRequest); };
    (@verb $hub:ident rewind) => { $crate::answer_with!(@fn $hub rewind session::RewindRequest); };
    (@verb $hub:ident fork) => { $crate::answer_with!(@fn $hub fork session::ForkSessionRequest); };
    (@verb $hub:ident cancel) => { $crate::answer_with!(@fn $hub cancel prompt::CancelSessionNotification); };
    (@verb $hub:ident cancel_tool_call) => { $crate::answer_with!(@fn $hub cancel_tool_call prompt::CancelToolCallRequest); };
    (@verb $hub:ident cancel_terminal) => { $crate::answer_with!(@fn $hub cancel_terminal prompt::CancelTerminalRequest); };
    (@verb $hub:ident rename) => { $crate::answer_with!(@fn $hub rename session::SetSessionTitleRequest); };
    (@verb $hub:ident respond_permission) => { $crate::answer_with!(@fn $hub respond_permission permission::RespondPermissionRequest); };
    (@verb $hub:ident respond_elicitation) => { $crate::answer_with!(@fn $hub respond_elicitation elicitation::RespondElicitationRequest); };
    (@verb $hub:ident set_config_option) => { $crate::answer_with!(@fn $hub set_config_option session_options::SetSessionConfigOptionRequest); };
    (@verb $hub:ident new_session) => { $crate::answer_with!(@fn $hub new_session session::NewSessionRequest); };
    (@verb $hub:ident session_options) => { $crate::answer_with!(@fn $hub session_options session_options::SessionOptionsRequest); };
    (@verb $hub:ident list_directory) => { $crate::answer_with!(@fn $hub list_directory directory::ListDirectoryRequest); };
    (@verb $hub:ident close) => { $crate::answer_with!(@fn $hub close session::CloseSessionRequest); };
    (@verb $hub:ident resume) => { $crate::answer_with!(@fn $hub resume session::ResumeSessionRequest); };
    (@verb $hub:ident delete) => { $crate::answer_with!(@fn $hub delete session::DeleteSessionRequest); };
    (@verb $hub:ident mark_read) => { $crate::answer_with!(@fn $hub mark_read session::MarkReadRequest); };
    (@verb $hub:ident detach) => { $crate::answer_with!(@fn $hub detach session::DetachRequest); };
    (@verb $hub:ident set_mark) => { $crate::answer_with!(@fn $hub set_mark session::SetMarkRequest); };
    (@verb $hub:ident archive) => { $crate::answer_with!(@fn $hub archive session::ArchiveSessionRequest); };
    (@verb $hub:ident unarchive) => { $crate::answer_with!(@fn $hub unarchive session::UnarchiveSessionRequest); };
    (@fn $hub:ident $verb:ident $module:ident :: $request:ident) => {
        fn $verb(
            &self,
            params: ::uniji_protocol::$module::$request,
        ) -> impl ::std::future::Future<Output = $crate::backend::Reply> + Send {
            $hub::$verb(self, params)
        }
    };
    (@held $hub:ident $verb:ident $module:ident :: $request:ident) => {
        fn $verb(
            &self,
            params: ::uniji_protocol::$module::$request,
            hold: &$crate::snapshot::SnapshotHold,
        ) -> impl ::std::future::Future<Output = $crate::backend::Reply> + Send {
            $hub::$verb(self, params, hold)
        }
    };
}

/// A verb's answer as the wire carries it.
///
/// # Errors
///
/// An internal error when `answer` cannot be serialised.
pub fn encoded(answer: &impl serde::Serialize) -> Reply {
    serde_json::to_value(answer).map_err(|error| RpcError::internal_error(error.to_string()))
}

#[cfg(test)]
mod tests {
    use uniji_protocol::event::Event;
    use uniji_protocol::prompt::StateUpdateNotification;

    use super::*;

    #[tokio::test]
    async fn numbering_events_counts_them_in_order() {
        let (events, heard) = broadcast::channel(8);
        let mut numbered = LiveEvents::from(heard);
        let turn_end = Event::StateUpdate(StateUpdateNotification::turn_ended(
            "s1".into(),
            "end_turn".into(),
            None,
        ));

        events
            .send((turn_end.clone(), Some(3)))
            .expect("a listener");
        events.send((turn_end.clone(), None)).expect("a listener");
        assert_eq!(numbered.waiting(), 2);

        let first = numbered.recv().await.expect("numbered");
        let second = numbered.recv().await.expect("numbered");
        assert_eq!(
            (first.number, first.emitted),
            (1, (turn_end.clone(), Some(3)))
        );
        assert_eq!((second.number, second.emitted), (2, (turn_end, None)));
    }

    #[tokio::test]
    async fn an_unserved_verb_is_method_not_found() {
        let error = not_served("_sh.uniji/session/rewind")
            .await
            .expect_err("refused");

        assert_eq!(
            error.code,
            uniji_protocol::envelope::error_code::METHOD_NOT_FOUND
        );
    }
}
