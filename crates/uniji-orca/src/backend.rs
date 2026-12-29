//! What `uniji-server` serves the Uniji protocol from, answered by the [`Hub`]. A verb not mapped,
//! or one Orca has no equivalent for such as archive, is refused as not served.

use std::future::{Future, ready};

use tokio::sync::watch;
use uniji_protocol::directory::ListDirectoryRequest;
use uniji_protocol::elicitation::RespondElicitationRequest;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::initialize::{
    AdvertisedAgent, AgentCapabilities, Implementation, SessionCapabilities,
    SessionCapabilitiesExt as _, SessionDeleteCapabilities, SessionForkCapabilities,
    SessionOptionsCapabilities, SessionTitleCapabilities, UpstreamCapability,
};
use uniji_protocol::meta::key;
use uniji_protocol::method;
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_protocol::prompt::{CancelSessionNotification, PromptDelivery, PromptRequest};
use uniji_protocol::session::{
    ArchiveSessionRequest, CloseSessionRequest, DeleteSessionRequest, ForkCapability,
    ForkSessionRequest, ListSessionsRequest, MarkReadRequest, NewSessionRequest,
    OpenSessionRequest, PageRequest, ResumeSessionRequest, RewindRequest, SetSessionTitleRequest,
    UnarchiveSessionRequest,
};
use uniji_protocol::session_options::{SessionOptionsRequest, SetSessionConfigOptionRequest};
use uniji_server::backend::{Backend, History, LiveEvents, Reply, Withdraw, Withdrawal};
use uniji_server::questions::Pending;
use uniji_server::snapshot::SnapshotHold;
use uniji_server::submissions::Submissions;
use uniji_server::upstream_link::UpstreamLink;

use crate::hub::Hub;

fn unmapped(method: &str) -> impl Future<Output = Reply> + Send + use<> {
    uniji_server::backend::not_served(method)
}

impl Backend for Hub {
    const NAME: &str = "Orca";
    const KIND: &str = "orca";

    uniji_server::anonymous_clients!();

    fn implementation(&self) -> Implementation {
        Implementation::new("uniji-orca", env!("CARGO_PKG_VERSION"))
    }

    fn entry_kinds(&self) -> &'static [&'static str] {
        crate::journal::ENTRY_KINDS
    }

    fn capabilities(&self) -> AgentCapabilities {
        let mut capabilities = AgentCapabilities::new();
        capabilities.session = Some(
            SessionCapabilities::new()
                .prompt(crate::list::prompt_capabilities())
                .options(SessionOptionsCapabilities::new())
                .delete(SessionDeleteCapabilities::new())
                .fork(SessionForkCapabilities::new())
                .title(SessionTitleCapabilities::new())
                .with(key::PAGE)
                .with(key::SESSION_OPTIONS)
                .with(key::WORKTREE),
        );
        uniji_server::upload::declare_files(&mut capabilities, true);
        capabilities
    }

    async fn adapters(&self) -> Vec<AdvertisedAgent> {
        self.agents()
            .await
            .into_iter()
            .map(|agent| AdvertisedAgent::new(&agent, format!("orca:{agent}")))
            .collect()
    }

    /// A new chat's preview waits for Orca to list models.
    fn serves_beside(&self, method: &str) -> bool {
        method == uniji_protocol::method::SESSION_OPTIONS
    }

    fn home(&self) -> Option<&str> {
        self.home.as_deref()
    }

    fn default_cwd(&self) -> Option<String> {
        Hub::default_cwd(self)
    }

    fn upstream(&self) -> Option<UpstreamCapability> {
        Some(Hub::upstream(self).clone())
    }

    fn upstream_link(&self) -> Option<watch::Receiver<UpstreamLink>> {
        Some(self.link.upstream())
    }

    fn greet(&self) -> impl Future<Output = LiveEvents> + Send {
        ready(self.events().into())
    }

    fn submissions(&self) -> &Submissions<Withdraw> {
        &self.submissions
    }

    async fn current_state(&self, session_id: &str) -> Result<History, RpcError> {
        Hub::current_state(self, session_id).await
    }

    fn known_session(&self, session_id: &str) -> impl Future<Output = Result<(), RpcError>> + Send {
        ready(self.known(session_id))
    }

    fn list_sessions(&self, params: ListSessionsRequest) -> impl Future<Output = Reply> + Send {
        ready(Hub::list_sessions(self, &params))
    }

    async fn open_session(&self, params: OpenSessionRequest, hold: &SnapshotHold) -> Reply {
        Hub::open_session(self, params, hold).await
    }

    async fn page(&self, params: PageRequest, hold: &SnapshotHold) -> Reply {
        Hub::page(self, params, hold).await
    }

    fn pending_questions(&self, session_id: &str) -> impl Future<Output = Pending> + Send {
        ready(Hub::pending_questions(self, session_id))
    }

    async fn prompt(
        &self,
        params: PromptRequest,
        delivery: Option<PromptDelivery>,
        withdrawal: Withdrawal,
    ) -> Reply {
        Hub::prompt(self, params, delivery, withdrawal).await
    }

    async fn fetch(&self, params: FetchFileRequest) -> Reply {
        Hub::fetch(self, params).await
    }

    fn upload(&self, params: UploadFileRequest) -> impl Future<Output = Reply> + Send {
        ready(Hub::upload(self, params))
    }

    async fn rewind(&self, params: RewindRequest) -> Reply {
        Hub::rewind(self, params).await
    }

    async fn fork_capability(&self, session_id: &str) -> Result<Option<ForkCapability>, RpcError> {
        Hub::fork_capability(self, session_id).await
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

    async fn close(&self, params: CloseSessionRequest) -> Reply {
        Hub::close(self, params).await
    }

    async fn respond_permission(&self, params: RespondPermissionRequest) -> Reply {
        Hub::respond_permission(self, params).await
    }

    async fn respond_elicitation(&self, params: RespondElicitationRequest) -> Reply {
        Hub::respond_elicitation(self, params).await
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

    async fn list_directory(&self, params: ListDirectoryRequest) -> Reply {
        Hub::list_directory(self, params).await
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

    async fn archive(&self, params: ArchiveSessionRequest) -> Reply {
        self.refuse_on_bot(&params.session_id.0, "archived")?;
        unmapped(method::ARCHIVE).await
    }

    async fn unarchive(&self, params: UnarchiveSessionRequest) -> Reply {
        self.refuse_on_bot(&params.session_id.0, "unarchived")?;
        uniji_server::backend::unarchive_by_resume(self, params).await
    }
}
