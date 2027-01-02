//! The daemon as a [`Backend`]: `uniji_server::serve` runs every connection, and each verb is
//! answered by the daemon's handlers in [`crate::ipc`].

use std::future::{Future, ready};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use tokio::sync::mpsc;
use uniji_protocol::account::AccountListResponse;
use uniji_protocol::auth::{AgentAuthStatusRequest, AgentLoginRequest, AgentLogoutRequest};
use uniji_protocol::backend::AdvertisedBackend;
use uniji_protocol::directory::ListDirectoryRequest;
use uniji_protocol::elicitation::RespondElicitationRequest;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::initialize::{
    AccountsCapability, AdvertisedAgent, AgentCapabilities, CapabilitiesExt, Implementation,
    InitializeRequest, InitializeRequestExt as _, PushCapability, UnijiVersion, UpstreamCapability,
};
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_protocol::prompt::{
    CancelSessionNotification, CancelTerminalRequest, CancelToolCallRequest, PromptDelivery,
    PromptRequest,
};
use uniji_protocol::push::{ClientPresenceNotification, PushRegisterRequest, PushRegisterResponse};
use uniji_protocol::sequence::{SubscribeRequest, Topic};
use uniji_protocol::session::{
    ArchiveSessionRequest, CloseSessionRequest, DeleteSessionRequest, DetachRequest,
    DisarmArchiveRequest, DismissAttentionRequest, ExplainRequest, ForkCapability,
    ForkSessionRequest, GenerateTitleRequest, ListSessionsRequest, MarkReadRequest,
    NewSessionRequest, OpenSessionRequest, PageRequest, ResumeSessionRequest, RewindRequest,
    SessionDiffRequest, SessionReferencesRequest, SetMarkRequest, SetParentRequest,
    SetSessionTitleRequest, UnarchiveSessionRequest,
};
use uniji_protocol::session_options::{SessionOptionsRequest, SetSessionConfigOptionRequest};
use uniji_protocol::{
    Envelope, RequestId, ResponsePayload, RpcError, error_code, method, notification,
};
use uniji_server::backend::{
    Backend, History, LiveEvents, Notice, Replayed, Reply, Withdraw, Withdrawal,
};
use uniji_server::devices::DeviceId;
use uniji_server::questions::Pending;
use uniji_server::serve::{Origin, RequestAsks};
use uniji_server::snapshot::SnapshotHold;
use uniji_server::submissions::Submissions;
use uniji_server::sync::locked;

use crate::extension::Peer;
use crate::ipc;
use crate::peer_requests::PeerRequests;
use crate::state::{ConnectionLease, SharedState};
use uniji_protocol::daemon::{self, DaemonRequest, Profile};

/// The daemon behind one listener's connections.
pub(crate) struct DaemonBackend {
    state: Arc<SharedState>,
    /// Canonicalized, because every path a client compares it against is (`/tmp` is a symlink
    /// on a Mac). `None` when unresolvable, and a client then shows the whole path.
    home: Option<String>,
}

impl DaemonBackend {
    /// Serves `state`.
    #[must_use]
    pub(crate) fn new(state: Arc<SharedState>) -> Self {
        let home = dirs::home_dir()
            .and_then(|home| std::fs::canonicalize(home).ok())
            .and_then(|home| home.to_str().map(ToString::to_string));
        Self { state, home }
    }

    fn promoted(
        &self,
        initialize: &InitializeRequest,
    ) -> Result<(Profile, UnijiVersion), RpcError> {
        let profile = Profile::declared(initialize);
        self.state.extensions.admit(initialize)?;
        let protocol_version = uniji_protocol::initialize::negotiate(
            initialize.version_or_ours(),
            uniji_protocol::initialize::protocol_version(),
        )?;
        tracing::info!(profile = ?profile, agreed = %protocol_version, "connection promoted");
        Ok((profile, protocol_version))
    }
}

/// What the daemon holds for one greeted connection, or for the extension seam, which calls a
/// verb with no connection behind it.
pub(crate) struct DaemonClient {
    profile: Profile,
    protocol_version: UnijiVersion,
    device: Option<DeviceId>,
    local: bool,
    connection: Option<Connection>,
    notify: mpsc::UnboundedSender<Notice>,
    notices: Mutex<Option<mpsc::UnboundedReceiver<Notice>>>,
    requests: Arc<PeerRequests>,
    /// What an extension's reply owes the connection once it is written.
    follow_ups: Mutex<Vec<Envelope>>,
}

/// A connection's hold on the daemon, released when it drops. The seam holds none, so a verb it
/// calls never reads to push as a client being connected.
struct Connection {
    lease: ConnectionLease,
    presence: crate::push::ConnectionPresence,
}

impl DaemonClient {
    fn new(profile: Profile, protocol_version: UnijiVersion, device: Option<DeviceId>) -> Self {
        let (notify, notices) = mpsc::unbounded_channel();
        Self {
            profile,
            protocol_version,
            device,
            local: false,
            connection: None,
            notify,
            notices: Mutex::new(Some(notices)),
            requests: Arc::default(),
            follow_ups: Mutex::default(),
        }
    }

    /// The extension seam's caller: trusted, on this daemon's own protocol version.
    pub(crate) fn seam() -> Self {
        Self::new(
            Profile::Trusted,
            uniji_protocol::initialize::protocol_version(),
            None,
        )
    }

    fn peer(&self) -> Option<Peer> {
        self.connection.as_ref().map(|connection| Peer {
            id: connection.lease.id(),
            profile: self.profile,
            protocol_version: self.protocol_version,
            notices: self.notify.clone(),
            requests: Arc::clone(&self.requests),
        })
    }
}

fn subscribes_to_sign_ins(params: &Value) -> bool {
    serde_json::from_value::<SubscribeRequest>(params.clone())
        .is_ok_and(|request| matches!(request.topic, Topic::Accounts | Topic::Auth))
}

fn canonical_cwd() -> Option<String> {
    std::env::current_dir()
        .ok()
        .and_then(|cwd| std::fs::canonicalize(cwd).ok())
        .and_then(|cwd| cwd.to_str().map(ToString::to_string))
}

impl Backend for DaemonBackend {
    const NAME: &str = "Uniji";
    const KIND: &str = "uniji";

    type Client = DaemonClient;

    fn implementation(&self) -> Implementation {
        Implementation::new("uniji-daemon", self.state.product_version.to_string())
    }

    fn identity(&self) -> AdvertisedBackend {
        AdvertisedBackend::new(self.state.listed_id(), Self::NAME, Self::KIND)
    }

    fn capabilities(&self) -> AgentCapabilities {
        ipc::capabilities(&self.state)
    }

    fn capabilities_for(&self, origin: &Origin) -> AgentCapabilities {
        let mut capabilities = self.capabilities();
        if origin.local {
            let timeout = self.state.hooks.longest_requested_event();
            capabilities.declare(
                daemon::key::RUN_HOOKS,
                serde_json::json!(daemon::RunHooksCapability { timeout }),
            );
        }
        capabilities
    }

    fn adapters(&self) -> impl Future<Output = Vec<AdvertisedAgent>> + Send {
        ready(self.state.adapter_specs())
    }

    fn advertises_accounts(&self) -> bool {
        self.state.usage.advertised()
    }

    fn accounts(&self, hold: &SnapshotHold) -> impl Future<Output = AccountListResponse> + Send {
        ready(self.state.usage.list(hold))
    }

    fn accounts_capability(&self) -> AccountsCapability {
        AccountsCapability::usage()
    }

    fn topics(&self) -> Vec<Topic> {
        vec![Topic::Sessions, Topic::Auth]
    }

    fn topic_seq(&self, topic: &Topic) -> Option<uniji_protocol::sequence::Seq> {
        match topic {
            Topic::Sessions => Some(self.state.session_list_seq()),
            Topic::Auth => Some(self.state.auth_seq()),
            _ => None,
        }
    }

    fn root_of(&self, session_id: &str) -> Option<String> {
        crate::subagent_sessions::root_of(&self.state, session_id)
    }

    fn options_through(&self, session_id: &str) -> Option<u64> {
        self.state.take_answered_config(session_id)
    }

    fn home(&self) -> Option<&str> {
        self.home.as_deref()
    }

    fn default_cwd(&self) -> Option<String> {
        canonical_cwd()
    }

    fn upstream(&self) -> Option<UpstreamCapability> {
        None
    }

    fn push(&self) -> Option<PushCapability> {
        Some(crate::push::capability())
    }

    fn connected(
        &self,
        origin: &Origin,
        initialize: &InitializeRequest,
    ) -> Result<DaemonClient, RpcError> {
        let (profile, protocol_version) = self.promoted(initialize)?;
        let mut client = DaemonClient::new(profile, protocol_version, origin.device.clone());
        client.local = origin.local;
        client.connection = Some(Connection {
            lease: ConnectionLease::new(Arc::clone(&self.state)),
            presence: self.state.push.connection(),
        });
        if let Some(peer) = client.peer() {
            self.state.extensions.joined(&peer, initialize);
        }
        Ok(client)
    }

    fn reconnected(
        &self,
        client: &mut DaemonClient,
        initialize: &InitializeRequest,
    ) -> Result<(), RpcError> {
        (client.profile, client.protocol_version) = self.promoted(initialize)?;
        if let Some(peer) = client.peer() {
            self.state.extensions.joined(&peer, initialize);
        }
        Ok(())
    }

    fn serves_beside(&self, method: &str) -> bool {
        let extension = self.state.extensions.owner(method);
        method == daemon::method::RUN_HOOKS
            || extension.is_some_and(|extension| extension.serves_beside(method))
    }

    fn admit(&self, client: &DaemonClient, method: &str, params: &Value) -> Result<(), RpcError> {
        if self.state.extensions.owner(method).is_some() {
            return Ok(());
        }
        if !daemon::granted(client.profile, method) {
            return Err(daemon::withheld(method));
        }
        // It runs the machine's own commands, in a directory the caller names.
        if method == daemon::method::RUN_HOOKS && !client.local {
            return Err(RpcError::new(
                error_code::METHOD_NOT_GRANTED,
                format!("{method} is served on the daemon's own socket only"),
            ));
        }
        let only_a_client = method == notification::CLIENT_PRESENCE
            || (method == method::SUBSCRIBE && subscribes_to_sign_ins(params));
        if only_a_client && client.profile != Profile::Client {
            return Err(daemon::refused_to(client.profile, method));
        }
        Ok(())
    }

    fn write_within(&self, client: &DaemonClient) -> Option<Duration> {
        (client.profile == Profile::Trusted).then_some(self.state.trusted_write_timeout)
    }

    fn notices(&self, client: &DaemonClient) -> Option<mpsc::UnboundedReceiver<Notice>> {
        locked(&client.notices).take()
    }

    fn take_response(
        &self,
        client: &DaemonClient,
        id: &RequestId,
        response: ResponsePayload,
    ) -> Option<ResponsePayload> {
        client.requests.settle(id, response)
    }

    fn after_reply(
        &self,
        client: &DaemonClient,
        method: &str,
        succeeded: bool,
    ) -> Option<impl Future<Output = ()> + Send> {
        let shutdown = succeeded && method == daemon::method::SHUTDOWN;
        let follow_ups = std::mem::take(&mut *locked(&client.follow_ups));
        (shutdown || !follow_ups.is_empty()).then_some(async move {
            for envelope in follow_ups {
                let _ = client.notify.send(Notice::Send {
                    envelope,
                    taken: None,
                });
            }
            if shutdown {
                self.state.shutdown.trigger();
            }
        })
    }

    fn stopping(&self) -> impl Future<Output = ()> + Send {
        self.state.shutdown.wait()
    }

    fn greet(&self) -> impl Future<Output = LiveEvents> + Send {
        ready(self.state.numbered.subscribe().into())
    }

    fn seed_known(&self, session_id: &str) -> impl Future<Output = Result<(), RpcError>> + Send {
        self.known_session(session_id)
    }

    async fn replay(&self, session_id: &str) -> Result<Replayed, RpcError> {
        crate::resume_replay::history(session_id, &self.state).await
    }

    async fn current_state(&self, session_id: &str) -> Result<History, RpcError> {
        crate::resume_replay::current_state(session_id, &self.state).await
    }

    async fn known_session(&self, session_id: &str) -> Result<(), RpcError> {
        if self.state.sessions.lock().await.contains_key(session_id) {
            Ok(())
        } else {
            Err(RpcError::unknown_session(session_id))
        }
    }

    fn list_sessions(&self, params: ListSessionsRequest) -> impl Future<Output = Reply> + Send {
        ipc::list_sessions(params, &self.state)
    }

    async fn open_session(&self, params: OpenSessionRequest, hold: &SnapshotHold) -> Reply {
        ipc::open_session(params, &self.state, hold).await
    }

    fn pending_questions(&self, session_id: &str) -> impl Future<Output = Pending> + Send {
        ready(Pending {
            permissions: self.state.asks.permissions.pending_for(session_id),
            elicitations: self.state.asks.elicitations.pending_for(session_id),
        })
    }

    async fn page(&self, params: PageRequest, hold: &SnapshotHold) -> Reply {
        ipc::page_session(params, &self.state, hold).await
    }

    fn submissions(&self) -> &Submissions<Withdraw> {
        &self.state.submissions
    }

    fn prompt(
        &self,
        params: PromptRequest,
        _delivery: Option<PromptDelivery>,
        withdrawal: Withdrawal,
    ) -> impl Future<Output = Reply> + Send {
        ipc::served_prompt(params, withdrawal, &self.state)
    }

    async fn upload(&self, params: UploadFileRequest) -> Reply {
        if !self.state.fixtures.serves_upload() {
            return Err(RpcError::method_not_found(method::FILE_UPLOAD));
        }
        crate::media::upload(params, &self.state).await
    }

    fn fetch(&self, params: FetchFileRequest) -> impl Future<Output = Reply> + Send {
        crate::media::fetch(params, &self.state)
    }

    fn rewind(&self, params: RewindRequest) -> impl Future<Output = Reply> + Send {
        ipc::rewind(params, &self.state)
    }

    async fn fork_capability(&self, session_id: &str) -> Result<Option<ForkCapability>, RpcError> {
        ipc::fork_capability(session_id, &self.state).await
    }

    fn fork(&self, params: ForkSessionRequest) -> impl Future<Output = Reply> + Send {
        ipc::fork(params, None, &self.state)
    }

    async fn cancel(&self, params: CancelSessionNotification) -> Reply {
        ipc::cancel_session(params, &self.state).await?;
        Ok(Value::Null)
    }

    fn cancel_tool_call(
        &self,
        params: CancelToolCallRequest,
    ) -> impl Future<Output = Reply> + Send {
        ipc::cancel_tool_call(params, &self.state)
    }

    fn cancel_terminal(&self, params: CancelTerminalRequest) -> impl Future<Output = Reply> + Send {
        ipc::cancel_terminal(params, &self.state)
    }

    fn rename(&self, params: SetSessionTitleRequest) -> impl Future<Output = Reply> + Send {
        ipc::rename(params, &self.state)
    }

    fn generate_title(&self, params: GenerateTitleRequest) -> impl Future<Output = Reply> + Send {
        ipc::generate_title(params, &self.state)
    }

    fn respond_permission(
        &self,
        params: RespondPermissionRequest,
    ) -> impl Future<Output = Reply> + Send {
        ipc::respond_permission(params, &self.state)
    }

    fn respond_elicitation(
        &self,
        params: RespondElicitationRequest,
    ) -> impl Future<Output = Reply> + Send {
        ipc::respond_elicitation(params, &self.state)
    }

    fn set_config_option(
        &self,
        params: SetSessionConfigOptionRequest,
    ) -> impl Future<Output = Reply> + Send {
        ipc::set_config_option(params, &self.state)
    }

    fn new_session(&self, params: NewSessionRequest) -> impl Future<Output = Reply> + Send {
        crate::new_session::new_session(params, &self.state)
    }

    fn session_options(&self, params: SessionOptionsRequest) -> impl Future<Output = Reply> + Send {
        ipc::session_options(params, &self.state)
    }

    fn list_directory(&self, params: ListDirectoryRequest) -> impl Future<Output = Reply> + Send {
        ipc::list_directory(params, &self.state)
    }

    fn close(&self, params: CloseSessionRequest) -> impl Future<Output = Reply> + Send {
        ipc::close(params, &self.state)
    }

    fn resume(&self, params: ResumeSessionRequest) -> impl Future<Output = Reply> + Send {
        ipc::resume(params, &self.state)
    }

    fn delete(&self, params: DeleteSessionRequest) -> impl Future<Output = Reply> + Send {
        ipc::delete(params, &self.state)
    }

    fn mark_read(&self, params: MarkReadRequest) -> impl Future<Output = Reply> + Send {
        crate::unread::mark_read(params, &self.state)
    }

    fn set_mark(&self, params: SetMarkRequest) -> impl Future<Output = Reply> + Send {
        ipc::set_mark(params, &self.state)
    }

    fn set_parent(&self, params: SetParentRequest) -> impl Future<Output = Reply> + Send {
        ipc::set_parent(params, &self.state)
    }

    fn detach(&self, params: DetachRequest) -> impl Future<Output = Reply> + Send {
        ipc::detach(params, &self.state)
    }

    fn dismiss_attention(
        &self,
        params: DismissAttentionRequest,
    ) -> impl Future<Output = Reply> + Send {
        crate::needs_user_tool::dismiss(params, &self.state)
    }

    fn disarm_archive(&self, params: DisarmArchiveRequest) -> impl Future<Output = Reply> + Send {
        crate::archive_tool::keep(params, &self.state)
    }

    fn diff(&self, params: SessionDiffRequest) -> impl Future<Output = Reply> + Send {
        crate::session_diff::answer(params, &self.state)
    }

    fn references(&self, params: SessionReferencesRequest) -> impl Future<Output = Reply> + Send {
        crate::session_references::answer(params, &self.state)
    }

    fn explain(&self, params: ExplainRequest) -> impl Future<Output = Reply> + Send {
        crate::explain::answer(params, &self.state)
    }

    async fn auth_status(&self, params: AgentAuthStatusRequest) -> Reply {
        ipc::encode_result(&crate::agent_auth::status(&self.state, params).await?)
    }

    async fn auth_login(&self, params: AgentLoginRequest, asks: RequestAsks) -> Reply {
        ipc::encode_result(&crate::agent_auth::log_in(&self.state, params, asks).await?)
    }

    async fn auth_logout(&self, params: AgentLogoutRequest) -> Reply {
        ipc::encode_result(&crate::agent_auth::log_out(&self.state, params).await?)
    }

    fn archive(&self, params: ArchiveSessionRequest) -> impl Future<Output = Reply> + Send {
        crate::archive_tool::archive_asked(params, &self.state)
    }

    fn unarchive(&self, params: UnarchiveSessionRequest) -> impl Future<Output = Reply> + Send {
        ipc::unarchive(params, &self.state)
    }

    async fn extension(&self, client: &DaemonClient, method: &str, params: Value) -> Reply {
        if self.state.extensions.owner(method).is_some() {
            let reply = crate::extension::route(&self.state, method, params, client.peer()).await?;
            locked(&client.follow_ups).extend(reply.follow_ups);
            return Ok(reply.result);
        }
        if daemon::owns(method) {
            let request = DaemonRequest::decode(method, params)?;
            return ipc::handle_daemon_request(request, &self.state).await;
        }
        Err(RpcError::method_not_found(method))
    }

    async fn push_register(&self, client: &DaemonClient, params: PushRegisterRequest) -> Reply {
        let events = self
            .state
            .push
            .register(params, client.device.clone())
            .await?;
        ipc::encode_result(&PushRegisterResponse { events })
    }

    fn presence(
        &self,
        client: &DaemonClient,
        params: ClientPresenceNotification,
    ) -> impl Future<Output = ()> + Send {
        if let Some(connection) = &client.connection {
            connection.presence.report(params);
        }
        ready(())
    }
}
