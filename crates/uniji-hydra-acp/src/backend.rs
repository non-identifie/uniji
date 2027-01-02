//! What `uniji-server` serves the Uniji protocol from, answered by the [`Hub`].

use std::future::{Future, ready};

use serde_json::json;
use tokio::sync::watch;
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
use uniji_protocol::prompt::{
    PromptCapabilities, PromptDelivery, PromptImageCapabilities, PromptRequest,
};
use uniji_protocol::session::ForkCapability;

use uniji_server::backend::{Backend, LiveEvents, Reply, Withdraw, Withdrawal, not_served};
use uniji_server::submissions::Submissions;
use uniji_server::upload::MAX_UPLOAD;
use uniji_server::upstream_link::UpstreamLink;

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
    const NAME: &str = "hydra-acp";
    const KIND: &str = "hydra-acp";

    uniji_server::anonymous_clients!();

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

    /// Read with the roster, which each handshake rereads before this.
    fn default_cwd(&self) -> Option<String> {
        Hub::default_cwd(self)
    }

    fn upstream(&self) -> Option<UpstreamCapability> {
        Some(self.upstream_capability())
    }

    fn greet(&self) -> impl Future<Output = LiveEvents> + Send {
        ready(self.events().into())
    }

    fn upstream_link(&self) -> Option<watch::Receiver<UpstreamLink>> {
        Some(self.upstream_link.reader())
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

    fn fork_capability(
        &self,
        _: &str,
    ) -> impl Future<Output = Result<Option<ForkCapability>, RpcError>> + Send {
        ready(Ok(Hub::fork_capability(self)))
    }

    fn respond_elicitation(
        &self,
        _params: RespondElicitationRequest,
    ) -> impl Future<Output = Reply> + Send {
        not_served(method::ELICITATION_RESPOND)
    }

    fn list_directory(&self, _params: ListDirectoryRequest) -> impl Future<Output = Reply> + Send {
        not_served(method::LIST_DIRECTORY)
    }

    uniji_server::answer_with! {
        Hub: pending_questions, current_state, known_session, list_sessions, open_session, rewind, fork, cancel,
        rename, respond_permission, set_config_option, new_session, session_options, close,
        archive, unarchive, resume, delete, mark_read,
    }
}
