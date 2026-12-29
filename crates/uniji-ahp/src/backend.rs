//! What `uniji-server` serves the Uniji protocol from, answered by the [`Hub`].

use std::future::{Future, ready};

use uniji_protocol::directory::ListDirectoryRequest;
use uniji_protocol::elicitation::RespondElicitationRequest;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::initialize::{
    AdvertisedAgent, AgentCapabilities, Implementation, SessionArchiveCapabilities,
    SessionCapabilities, SessionCapabilitiesExt, SessionDeleteCapabilities,
    SessionForkCapabilities, SessionOptionsCapabilities, SessionTitleCapabilities,
    UpstreamCapability,
};
use uniji_protocol::meta::key;
use uniji_protocol::method;
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_protocol::prompt::{CancelSessionNotification, PromptDelivery, PromptRequest};
use uniji_protocol::session::{
    ArchiveSessionRequest, ArchiveSessionResponse, CloseSessionRequest, DeleteSessionRequest,
    ForkCapability, ForkSessionRequest, ListSessionsRequest, MarkReadRequest, NewSessionRequest,
    OpenSessionRequest, PageRequest, ResumeSessionRequest, RewindRequest, SetSessionTitleRequest,
    UnarchiveSessionRequest, UnarchiveSessionResponse,
};
use uniji_protocol::session_options::{SessionOptionsRequest, SetSessionConfigOptionRequest};
use uniji_server::backend::{
    Backend, History, LiveEvents, Reply, Withdraw, Withdrawal, not_served,
};
use uniji_server::questions::Pending;
use uniji_server::snapshot::SnapshotHold;
use uniji_server::submissions::Submissions;

use crate::{hub::Hub, list};

const ENTRY_KINDS: &[&str] = &[
    "user_message",
    "agent_message",
    "agent_thought",
    "tool_call_update",
    "terminal_update",
    "_sh.uniji/permission",
    "_sh.uniji/elicitation",
    "_sh.uniji/error",
    "_sh.uniji/turn_end",
];

impl Backend for Hub {
    const NAME: &str = "AHP";
    const KIND: &str = "ahp";

    uniji_server::anonymous_clients!();

    fn implementation(&self) -> Implementation {
        Implementation::new("uniji-ahp", env!("CARGO_PKG_VERSION"))
    }

    fn entry_kinds(&self) -> &'static [&'static str] {
        ENTRY_KINDS
    }

    fn stopping(&self) -> impl Future<Output = ()> + Send {
        let given_up = self.refused();
        // A VS Code that stays away is closed, not restarting: its pipe ends unannounced.
        let announced = !self.is_vscodes();
        async move {
            if !announced {
                std::future::pending::<()>().await;
            }
            given_up.await;
        }
    }

    fn capabilities(&self) -> AgentCapabilities {
        let mut capabilities = AgentCapabilities::new();
        uniji_server::upload::declare_files(&mut capabilities, self.root().is_some());
        capabilities.session = Some(
            SessionCapabilities::new()
                .prompt(list::prompt_capabilities())
                .options(SessionOptionsCapabilities::new())
                .title(SessionTitleCapabilities::new())
                .archive(SessionArchiveCapabilities::new())
                .delete(SessionDeleteCapabilities::new())
                .fork(SessionForkCapabilities::new())
                .with(key::START_KEY)
                .with(key::SESSION_OPTIONS)
                .with(key::PAGE),
        );
        capabilities
    }

    fn adapters(&self) -> impl Future<Output = Vec<AdvertisedAgent>> + Send {
        let advertised = self
            .agents()
            .into_iter()
            .map(|agent| self.advertised(agent))
            .collect();
        ready(advertised)
    }

    fn default_cwd(&self) -> Option<String> {
        self.default_cwd.clone()
    }

    fn upstream(&self) -> Option<UpstreamCapability> {
        Some(UpstreamCapability {
            name: self
                .host
                .as_ref()
                .map_or_else(|| "AHP".to_string(), |(name, _)| name.clone()),
            version: self.host.as_ref().and_then(|(_, version)| version.clone()),
            hostname: None,
        })
    }

    fn greet(&self) -> impl Future<Output = LiveEvents> + Send {
        ready(self.events().into())
    }

    fn seed_known(&self, session_id: &str) -> impl Future<Output = Result<(), RpcError>> + Send {
        self.known_session(session_id)
    }

    fn current_state(
        &self,
        session_id: &str,
    ) -> impl Future<Output = Result<History, RpcError>> + Send {
        Hub::current_state(self, session_id)
    }

    async fn known_session(&self, session_id: &str) -> Result<(), RpcError> {
        if self.lists(session_id) {
            return Ok(());
        }
        self.list_sessions(ListSessionsRequest::default()).await?;
        if self.lists(session_id) {
            Ok(())
        } else {
            Err(RpcError::unknown_session(session_id))
        }
    }

    async fn list_sessions(&self, params: ListSessionsRequest) -> Reply {
        Hub::list_sessions(self, params).await
    }

    async fn open_session(&self, params: OpenSessionRequest, hold: &SnapshotHold) -> Reply {
        Hub::open_session(self, params, hold).await
    }

    async fn pending_questions(&self, session_id: &str) -> Pending {
        match self.live(session_id).await {
            Ok(live) => Pending {
                permissions: live.pending(),
                elicitations: live.pending_questions(),
            },
            Err(_) => Pending::default(),
        }
    }

    async fn page(&self, params: PageRequest, hold: &SnapshotHold) -> Reply {
        Hub::page(self, params, hold).await
    }

    fn submissions(&self) -> &Submissions<Withdraw> {
        &self.submissions
    }

    async fn prompt(
        &self,
        params: PromptRequest,
        delivery: Option<PromptDelivery>,
        withdrawal: Withdrawal,
    ) -> Reply {
        Hub::prompt(self, params, delivery, withdrawal).await
    }

    fn upload(&self, params: UploadFileRequest) -> impl Future<Output = Reply> + Send {
        ready(Hub::upload(self, params))
    }

    async fn fetch(&self, params: FetchFileRequest) -> Reply {
        Hub::fetch(self, &params).await
    }

    fn rewind(&self, params: RewindRequest) -> impl Future<Output = Reply> + Send {
        Hub::rewind(self, params)
    }

    fn fork_capability(
        &self,
        session_id: &str,
    ) -> impl Future<Output = Result<Option<ForkCapability>, RpcError>> + Send {
        Hub::fork_capability(self, session_id)
    }

    fn fork(&self, params: ForkSessionRequest) -> impl Future<Output = Reply> + Send {
        Hub::fork(self, params)
    }

    async fn cancel(&self, params: CancelSessionNotification) -> Reply {
        Hub::cancel(self, params).await
    }

    fn rename(&self, params: SetSessionTitleRequest) -> impl Future<Output = Reply> + Send {
        Hub::rename(self, params)
    }

    async fn respond_permission(&self, params: RespondPermissionRequest) -> Reply {
        Hub::respond_permission(self, params).await
    }

    fn respond_elicitation(
        &self,
        params: RespondElicitationRequest,
    ) -> impl Future<Output = Reply> + Send {
        Hub::respond_elicitation(self, params)
    }

    fn set_config_option(
        &self,
        params: SetSessionConfigOptionRequest,
    ) -> impl Future<Output = Reply> + Send {
        Hub::set_config_option(self, params)
    }

    fn new_session(&self, params: NewSessionRequest) -> impl Future<Output = Reply> + Send {
        Hub::new_session(self, params)
    }

    fn session_options(&self, params: SessionOptionsRequest) -> impl Future<Output = Reply> + Send {
        Hub::session_options(self, params)
    }

    async fn list_directory(&self, params: ListDirectoryRequest) -> Reply {
        if self.root().is_none() {
            return not_served(method::LIST_DIRECTORY).await;
        }
        Hub::list_directory(self, params).await
    }

    fn resume(&self, params: ResumeSessionRequest) -> impl Future<Output = Reply> + Send {
        Hub::resume(self, params)
    }

    fn close(&self, params: CloseSessionRequest) -> impl Future<Output = Reply> + Send {
        Hub::close(self, params)
    }

    fn delete(&self, params: DeleteSessionRequest) -> impl Future<Output = Reply> + Send {
        Hub::delete(self, params)
    }

    fn mark_read(&self, params: MarkReadRequest) -> impl Future<Output = Reply> + Send {
        Hub::mark_read(self, params)
    }

    async fn archive(&self, params: ArchiveSessionRequest) -> Reply {
        self.set_archived(&params.session_id.0, true).await?;
        serde_json::to_value(ArchiveSessionResponse::new())
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    async fn unarchive(&self, params: UnarchiveSessionRequest) -> Reply {
        self.set_archived(&params.session_id.0, false).await?;
        serde_json::to_value(UnarchiveSessionResponse::new())
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }
}
