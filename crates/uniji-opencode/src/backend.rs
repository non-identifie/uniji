//! What `uniji-server` serves the Uniji protocol from, answered by the [`Hub`].

use std::future::{Future, ready};

use serde_json::json;
use tokio::sync::watch;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::initialize::{
    AdvertisedAgent, AgentCapabilities, CapabilitiesExt, FetchCapability, Implementation,
    SessionArchiveCapabilities, SessionCapabilities, SessionCapabilitiesExt,
    SessionDeleteCapabilities, SessionForkCapabilities, SessionOptionsCapabilities,
    SessionTitleCapabilities, UploadCapability, UpstreamCapability,
};
use uniji_protocol::meta::key;
use uniji_protocol::session::ForkCapability;
use uniji_server::backend::{Backend, LiveEvents, Reply, Withdraw};
use uniji_server::submissions::Submissions;
use uniji_server::upstream_link::UpstreamLink;

use crate::hub::Hub;
use crate::list::ADAPTER;
use crate::media::MAX_FILE;

/// The entry kinds the shared ACP fold records from the server's messages and events.
const ENTRY_KINDS: &[&str] = &[
    "user_message",
    "session_message",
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
    const NAME: &str = "OpenCode";
    const KIND: &str = "opencode";

    uniji_server::anonymous_clients!();

    fn implementation(&self) -> Implementation {
        Implementation::new("uniji-opencode", env!("CARGO_PKG_VERSION"))
    }

    fn entry_kinds(&self) -> &'static [&'static str] {
        ENTRY_KINDS
    }

    fn capabilities(&self) -> AgentCapabilities {
        let mut capabilities = AgentCapabilities::new();
        capabilities.declare(key::DIRECTORIES, json!({}));
        capabilities.session = Some(
            SessionCapabilities::new()
                .prompt(crate::list::prompt_capabilities())
                .delete(SessionDeleteCapabilities::new())
                .archive(SessionArchiveCapabilities::new())
                .title(SessionTitleCapabilities::new())
                .options(SessionOptionsCapabilities::new())
                .fork(SessionForkCapabilities::new())
                .with(key::WORKTREE)
                .with(key::SESSION_OPTIONS),
        );
        capabilities.declare(key::UPLOAD, json!(UploadCapability { max_size: MAX_FILE }));
        capabilities.declare(
            key::FETCH,
            json!(FetchCapability::links(MAX_FILE).with_paths()),
        );
        capabilities
    }

    fn adapters(&self) -> impl Future<Output = Vec<AdvertisedAgent>> + Send {
        ready(vec![AdvertisedAgent::new(ADAPTER, ADAPTER)])
    }

    fn default_cwd(&self) -> Option<String> {
        Hub::default_cwd(self).map(ToString::to_string)
    }

    fn upstream(&self) -> Option<UpstreamCapability> {
        Some(Hub::upstream(self).clone())
    }

    fn upstream_link(&self) -> Option<watch::Receiver<UpstreamLink>> {
        Some(self.upstream_link.reader())
    }

    fn greet(&self) -> impl Future<Output = LiveEvents> + Send {
        ready(self.events().into())
    }

    fn submissions(&self) -> &Submissions<Withdraw> {
        &self.submissions
    }

    fn upload(&self, params: UploadFileRequest) -> impl Future<Output = Reply> + Send {
        ready(Hub::upload(self, params))
    }

    async fn fetch(&self, params: FetchFileRequest) -> Reply {
        Hub::fetch(self, &params).await
    }

    fn fork_capability(
        &self,
        _: &str,
    ) -> impl Future<Output = Result<Option<ForkCapability>, RpcError>> + Send {
        ready(Ok(Some(crate::list::fork_capability())))
    }

    uniji_server::answer_with! {
        Hub: pending_questions, prompt, current_state, known_session, list_sessions, open_session, rewind, fork, cancel,
        cancel_tool_call, cancel_terminal, rename, respond_permission, respond_elicitation,
        set_config_option, new_session, session_options, list_directory, close, archive, unarchive, resume,
        delete, mark_read,
    }
}
