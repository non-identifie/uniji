//! The daemon as a [`Backend`]: `uniji_server::serve` runs every connection, and each verb is
//! answered by the daemon's handlers in [`crate::ipc`].

use std::future::{Future, ready};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde_json::Value;
use tokio::sync::mpsc;
use uniji_protocol::account::AccountListResponse;
use uniji_protocol::auth::{AgentAuthStatusRequest, AgentLoginRequest, AgentLogoutRequest};
use uniji_protocol::directory::ListDirectoryRequest;
use uniji_protocol::elicitation::RespondElicitationRequest;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::initialize::{
    AccountsCapability, AdvertisedAgent, AgentCapabilities, Implementation, InitializeRequest,
    InitializeRequestExt as _, PushCapability, UnijiVersion, UpstreamCapability,
};
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_protocol::prompt::{
    CancelSessionNotification, CancelTerminalRequest, CancelToolCallRequest, PromptDelivery,
    PromptRequest,
};
use uniji_protocol::push::{ClientPresenceNotification, PushRegisterRequest, PushRegisterResponse};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::sequence::{SubscribeRequest, Topic};
use uniji_protocol::session::{
    ArchiveSessionRequest, CloseSessionRequest, DeleteSessionRequest, ForkCapability,
    ForkSessionRequest, ListSessionsRequest, MarkReadRequest, NewSessionRequest,
    OpenSessionRequest, PageRequest, ResumeSessionRequest, RewindRequest, SessionId,
    SetMarkRequest, SetSessionTitleRequest, UnarchiveSessionRequest,
};
use uniji_protocol::session_options::{SessionOptionsRequest, SetSessionConfigOptionRequest};
use uniji_protocol::{Envelope, RpcError, method, notification};
use uniji_server::backend::{
    Backend, History, LiveEvents, Notice, Replayed, Reply, Withdraw, Withdrawal,
};
use uniji_server::devices::DeviceId;
use uniji_server::questions::Pending;
use uniji_server::serve::{Origin, RequestAsks};
use uniji_server::snapshot::SnapshotHold;
use uniji_server::submissions::Submissions;

use crate::extension::Peer;
use crate::ipc;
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

    async fn request(&self, request: ClientRequest) -> Reply {
        ipc::handle_request(request, &self.state).await
    }
}

/// What the daemon holds for one greeted connection.
pub(crate) struct DaemonClient {
    profile: Profile,
    protocol_version: UnijiVersion,
    device: Option<DeviceId>,
    lease: ConnectionLease,
    presence: crate::push::ConnectionPresence,
    notify: mpsc::UnboundedSender<Notice>,
    notices: Mutex<Option<mpsc::UnboundedReceiver<Notice>>>,
    /// What an extension's reply owes the connection once it is written.
    follow_ups: Mutex<Vec<Envelope>>,
}

impl DaemonClient {
    fn peer(&self) -> Peer {
        Peer {
            id: self.lease.id(),
            profile: self.profile,
            protocol_version: self.protocol_version,
            notices: self.notify.clone(),
        }
    }
}

fn locked<T>(held: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    held.lock().unwrap_or_else(PoisonError::into_inner)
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

    fn capabilities(&self) -> AgentCapabilities {
        ipc::capabilities(&self.state)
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
        let (notify, notices) = mpsc::unbounded_channel();
        Ok(DaemonClient {
            profile,
            protocol_version,
            device: origin.device.clone(),
            lease: ConnectionLease::new(Arc::clone(&self.state)),
            presence: self.state.push.connection(),
            notify,
            notices: Mutex::new(Some(notices)),
            follow_ups: Mutex::default(),
        })
    }

    fn reconnected(
        &self,
        client: &mut DaemonClient,
        initialize: &InitializeRequest,
    ) -> Result<(), RpcError> {
        (client.profile, client.protocol_version) = self.promoted(initialize)?;
        Ok(())
    }

    fn admit(&self, client: &DaemonClient, method: &str, params: &Value) -> Result<(), RpcError> {
        if self.state.extensions.owner(method).is_some() {
            return Ok(());
        }
        if !daemon::granted(client.profile, method) {
            return Err(daemon::withheld(method));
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
                let _ = client.notify.send(Notice {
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
        self.request(ClientRequest::ListSessions(params))
    }

    async fn open_session(&self, params: OpenSessionRequest, hold: &SnapshotHold) -> Reply {
        ipc::open_session(params, &self.state, hold).await
    }

    fn pending_questions(&self, session_id: &str) -> impl Future<Output = Pending> + Send {
        ready(Pending {
            permissions: self.state.permissions.pending_for(session_id),
            elicitations: self.state.elicitations.pending_for(session_id),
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

    fn upload(&self, params: UploadFileRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::UploadFile(params))
    }

    fn fetch(&self, params: FetchFileRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::FetchFile(params))
    }

    fn rewind(&self, params: RewindRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::Rewind(params))
    }

    async fn fork_capability(&self, session_id: &str) -> Result<Option<ForkCapability>, RpcError> {
        ipc::fork_capability(session_id, &self.state).await
    }

    fn fork(&self, params: ForkSessionRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::Fork(params))
    }

    async fn cancel(&self, params: CancelSessionNotification) -> Reply {
        ipc::cancel_session(params, &self.state).await?;
        Ok(Value::Null)
    }

    fn cancel_tool_call(
        &self,
        params: CancelToolCallRequest,
    ) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::CancelToolCall(params))
    }

    fn cancel_terminal(&self, params: CancelTerminalRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::CancelTerminal(params))
    }

    fn rename(&self, params: SetSessionTitleRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::SetTitle(params))
    }

    fn respond_permission(
        &self,
        params: RespondPermissionRequest,
    ) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::RespondPermission(params))
    }

    fn respond_elicitation(
        &self,
        params: RespondElicitationRequest,
    ) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::RespondElicitation(params))
    }

    fn set_config_option(
        &self,
        params: SetSessionConfigOptionRequest,
    ) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::SetConfigOption(params))
    }

    fn new_session(&self, params: NewSessionRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::NewSession(params))
    }

    fn session_options(&self, params: SessionOptionsRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::SessionOptions(params))
    }

    fn current_options(&self, session_id: SessionId) -> impl Future<Output = Reply> + Send {
        let params = SessionOptionsRequest {
            session_id: Some(session_id),
            ..SessionOptionsRequest::default()
        };
        self.request(ClientRequest::SessionOptions(params))
    }

    fn list_directory(&self, params: ListDirectoryRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::ListDirectory(params))
    }

    fn close(&self, params: CloseSessionRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::Close(params))
    }

    fn resume(&self, params: ResumeSessionRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::Resume(params))
    }

    fn delete(&self, params: DeleteSessionRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::Delete(params))
    }

    fn mark_read(&self, params: MarkReadRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::MarkRead(params))
    }

    fn set_mark(&self, params: SetMarkRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::SetMark(params))
    }

    fn auth_status(&self, params: AgentAuthStatusRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::AuthStatus(params))
    }

    async fn auth_login(&self, params: AgentLoginRequest, asks: RequestAsks) -> Reply {
        ipc::encode_result(&crate::agent_auth::log_in(&self.state, params, asks).await?)
    }

    fn auth_logout(&self, params: AgentLogoutRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::AuthLogout(params))
    }

    fn archive(&self, params: ArchiveSessionRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::Archive(params))
    }

    fn unarchive(&self, params: UnarchiveSessionRequest) -> impl Future<Output = Reply> + Send {
        self.request(ClientRequest::Unarchive(params))
    }

    async fn extension(&self, client: &DaemonClient, method: &str, params: Value) -> Reply {
        if self.state.extensions.owner(method).is_some() {
            let reply =
                crate::extension::route(&self.state, method, params, Some(client.peer())).await?;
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
        client.presence.report(params);
        ready(())
    }
}
