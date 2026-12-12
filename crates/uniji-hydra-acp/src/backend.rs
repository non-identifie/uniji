//! What `uniji-server` serves the Uniji protocol from, answered by the [`Hub`].

use std::future::{Future, ready};

use serde_json::json;
use uniji_protocol::directory::ListDirectoryRequest;
use uniji_protocol::elicitation::RespondElicitationRequest;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::initialize::{
    AdvertisedAgent, AgentCapabilities, CapabilitiesExt, FetchCapability, Implementation,
    SessionArchiveCapabilities, SessionCapabilities, SessionCapabilitiesExt,
    SessionDeleteCapabilities, SessionForkCapabilities, SessionOptionsCapabilities,
    SessionTitleCapabilities, UploadCapability, UpstreamCapability,
};
use uniji_protocol::meta::key;
use uniji_protocol::method;
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_protocol::prompt::{
    CancelSessionNotification, PromptCapabilities, PromptDelivery, PromptImageCapabilities,
    PromptRequest,
};
use uniji_protocol::session::{
    ArchiveSessionRequest, CloseSessionRequest, DeleteSessionRequest, ForkCapability,
    ForkSessionRequest, ListSessionsRequest, MarkReadRequest, NewSessionRequest,
    OpenSessionRequest, ResumeSessionRequest, RewindRequest, SetSessionTitleRequest,
};
use uniji_protocol::session_options::{SessionOptionsRequest, SetSessionConfigOptionRequest};

use uniji_server::backend::{
    Backend, LiveEvents, Replayed, Reply, Withdraw, Withdrawal, not_served,
};
use uniji_server::snapshot::SnapshotHold;
use uniji_server::submissions::Submissions;
use uniji_server::upload::MAX_UPLOAD;

use crate::hub::Hub;

/// What the shared ACP fold records, and the turn ends read off hydra. hydra
/// relays an agent's terminal items unread, so they reach the fold when sent.
const ENTRY_KINDS: &[&str] = &[
    "user_message",
    "session_message",
    "agent_message",
    "agent_thought",
    "tool_call_update",
    "plan_update",
    "terminal_update",
    "compaction_update",
    "_sh.uniji/permission",
    "_sh.uniji/error",
    "_sh.uniji/turn_end",
];

impl Backend for Hub {
    type Client = ();

    fn implementation(&self) -> Implementation {
        Implementation::new("uniji-hydra", env!("CARGO_PKG_VERSION"))
    }

    fn entry_kinds(&self) -> &'static [&'static str] {
        ENTRY_KINDS
    }

    fn capabilities(&self) -> AgentCapabilities {
        let mut capabilities = AgentCapabilities::new();
        capabilities.session = Some(
            SessionCapabilities::new()
                .prompt(PromptCapabilities::new().image(PromptImageCapabilities::new()))
                .delete(SessionDeleteCapabilities::new())
                .archive(SessionArchiveCapabilities::new())
                .title(SessionTitleCapabilities::new())
                .options(SessionOptionsCapabilities::new())
                .fork(SessionForkCapabilities::new())
                .with(key::WORKTREE)
                .with(key::SESSION_OPTIONS),
        );
        capabilities.declare(
            key::UPLOAD,
            json!(UploadCapability {
                max_size: MAX_UPLOAD
            }),
        );
        capabilities.declare(key::FETCH, json!(FetchCapability::links(MAX_UPLOAD)));
        capabilities
    }

    async fn adapters(&self) -> Vec<AdvertisedAgent> {
        Hub::adapters(self).await
    }

    fn advertises_accounts(&self) -> bool {
        false
    }

    fn home(&self) -> Option<&str> {
        None
    }

    /// Read with the roster, which each handshake rereads before this.
    fn default_cwd(&self) -> Option<String> {
        Hub::default_cwd(self)
    }

    fn upstream(&self) -> Option<UpstreamCapability> {
        Some(self.upstream_capability())
    }

    fn connected(
        &self,
        _: &uniji_server::serve::Origin,
        _: &uniji_protocol::initialize::InitializeRequest,
    ) -> Result<Self::Client, RpcError> {
        Ok(())
    }

    fn greet(&self) -> impl Future<Output = LiveEvents> + Send {
        ready(self.events().into())
    }

    async fn seed_known(&self, session_id: &str) -> Result<(), RpcError> {
        self.open_session(
            OpenSessionRequest {
                session_id: session_id.to_string(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .map(|_| ())
    }

    fn replay(&self, _session_id: &str) -> impl Future<Output = Result<Replayed, RpcError>> + Send {
        ready(Err(RpcError::invalid_params(
            "this server replays no history",
        )))
    }

    async fn current_state(
        &self,
        session_id: &str,
    ) -> Result<uniji_server::backend::History, RpcError> {
        Hub::current_state(self, session_id).await
    }

    async fn known_session(&self, session_id: &str) -> Result<(), RpcError> {
        Hub::known_session(self, session_id).await
    }

    async fn list_sessions(&self, params: ListSessionsRequest) -> Reply {
        Hub::list_sessions(self, params).await
    }

    async fn open_session(&self, params: OpenSessionRequest, hold: &SnapshotHold) -> Reply {
        Hub::open_session(self, params, hold).await
    }

    fn pending_questions(
        &self,
        session_id: &str,
    ) -> impl Future<Output = uniji_server::questions::Pending> + Send {
        ready(Hub::pending_questions(self, session_id))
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
        match delivery {
            Some(PromptDelivery::Steer) => Hub::steer(self, params, withdrawal).await,
            _ => Hub::prompt_withdrawable(self, params, withdrawal).await,
        }
    }

    fn upload(&self, params: UploadFileRequest) -> impl Future<Output = Reply> + Send {
        ready(Hub::upload(self, params))
    }

    fn fetch(&self, params: FetchFileRequest) -> impl Future<Output = Reply> + Send {
        ready(Hub::fetch(self, &params))
    }

    async fn rewind(&self, params: RewindRequest) -> Reply {
        Hub::rewind(self, params).await
    }

    fn fork_capability(
        &self,
        _: &str,
    ) -> impl Future<Output = Result<Option<ForkCapability>, RpcError>> + Send {
        ready(Ok(Hub::fork_capability(self)))
    }

    async fn fork(&self, params: ForkSessionRequest) -> Reply {
        Hub::fork(self, params).await
    }

    async fn cancel(&self, params: CancelSessionNotification) -> Reply {
        Hub::cancel(self, params).await
    }

    async fn rename(&self, params: SetSessionTitleRequest) -> Reply {
        Hub::rename(self, params).await
    }

    async fn respond_permission(&self, params: RespondPermissionRequest) -> Reply {
        Hub::respond_permission(self, params).await
    }

    fn respond_elicitation(
        &self,
        _params: RespondElicitationRequest,
    ) -> impl Future<Output = Reply> + Send {
        not_served(method::ELICITATION_RESPOND)
    }

    async fn set_config_option(&self, params: SetSessionConfigOptionRequest) -> Reply {
        Hub::set_config_option(self, params).await
    }

    async fn new_session(&self, params: NewSessionRequest) -> Reply {
        Hub::new_session(self, params).await
    }

    async fn session_options(&self, params: SessionOptionsRequest) -> Reply {
        Hub::session_options(self, params).await
    }

    fn list_directory(&self, _params: ListDirectoryRequest) -> impl Future<Output = Reply> + Send {
        not_served(method::LIST_DIRECTORY)
    }

    async fn close(&self, params: CloseSessionRequest) -> Reply {
        Hub::close(self, params).await
    }

    async fn archive(&self, params: ArchiveSessionRequest) -> Reply {
        Hub::archive(self, params).await
    }

    async fn resume(&self, params: ResumeSessionRequest) -> Reply {
        Hub::resume(self, params).await
    }

    async fn delete(&self, params: DeleteSessionRequest) -> Reply {
        Hub::delete(self, params).await
    }

    async fn mark_read(&self, params: MarkReadRequest) -> Reply {
        Hub::mark_read(self, params).await
    }
}
