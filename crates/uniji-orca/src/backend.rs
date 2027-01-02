//! What `uniji-server` serves the Uniji protocol from, answered by the [`Hub`]. A verb not mapped,
//! or one Orca has no equivalent for such as archive, is refused as not served.

use std::future::{Future, ready};

use tokio::sync::watch;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::file::UploadFileRequest;
use uniji_protocol::initialize::{
    AdvertisedAgent, AgentCapabilities, Implementation, SessionCapabilities,
    SessionCapabilitiesExt as _, SessionDeleteCapabilities, SessionForkCapabilities,
    SessionOptionsCapabilities, SessionTitleCapabilities, UpstreamCapability,
};
use uniji_protocol::meta::key;
use uniji_protocol::method;
use uniji_protocol::prompt::{PromptDelivery, PromptRequest};
use uniji_protocol::session::{
    ArchiveSessionRequest, ForkCapability, ListSessionsRequest, UnarchiveSessionRequest,
    UnarchiveSessionResponse,
};
use uniji_server::backend::{Backend, LiveEvents, Reply, Withdraw, Withdrawal, encoded};
use uniji_server::questions::Pending;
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

    fn known_session(&self, session_id: &str) -> impl Future<Output = Result<(), RpcError>> + Send {
        ready(self.known(session_id))
    }

    fn list_sessions(&self, params: ListSessionsRequest) -> impl Future<Output = Reply> + Send {
        ready(Hub::list_sessions(self, &params))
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

    fn upload(&self, params: UploadFileRequest) -> impl Future<Output = Reply> + Send {
        ready(Hub::upload(self, params))
    }

    async fn fork_capability(&self, session_id: &str) -> Result<Option<ForkCapability>, RpcError> {
        Hub::fork_capability(self, session_id).await
    }

    async fn archive(&self, params: ArchiveSessionRequest) -> Reply {
        self.refuse_on_bot(&params.session_id.0, "archived")?;
        unmapped(method::ARCHIVE).await
    }

    async fn unarchive(&self, params: UnarchiveSessionRequest) -> Reply {
        self.refuse_on_bot(&params.session_id.0, "unarchived")?;
        self.known_session(&params.session_id.0).await?;
        encoded(&UnarchiveSessionResponse::new())
    }

    uniji_server::answer_with! {
        Hub: current_state, open_session, page, fetch, rewind, fork, cancel, rename, close,
        respond_permission, respond_elicitation, set_config_option, new_session, session_options,
        list_directory, resume, delete, mark_read,
    }
}
