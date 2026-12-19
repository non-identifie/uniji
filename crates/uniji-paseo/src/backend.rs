//! The translator as what `uniji-server` serves.

use std::future::{Future, ready};

use serde_json::json;
use uniji_protocol::account::AccountListResponse;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::initialize::{
    AdvertisedAgent, AgentCapabilities, CapabilitiesExt, FetchCapability, Implementation,
    UploadCapability, UpstreamCapability,
};
use uniji_protocol::initialize::{
    SessionArchiveCapabilities, SessionCapabilities, SessionCapabilitiesExt,
    SessionDeleteCapabilities, SessionForkCapabilities, SessionOptionsCapabilities,
    SessionTitleCapabilities,
};
use uniji_protocol::meta::key;
use uniji_protocol::prompt::{PromptDelivery, PromptRequest};
use uniji_protocol::session::{ForkCapability, SessionId};
use uniji_server::backend::{Backend, LiveEvents, Replayed, Reply, Withdraw, Withdrawal};
use uniji_server::snapshot::SnapshotHold;
use uniji_server::submissions::Submissions;
use uniji_server::upload::MAX_UPLOAD;
use uniji_server::upstream_link::UpstreamLink;

use crate::hub::{Client, Hub};
use crate::map;

pub(crate) fn implementation() -> Implementation {
    Implementation::new("uniji-paseo", env!("CARGO_PKG_VERSION"))
}

/// Paseo's wire carries no compaction, so none is advertised.
const ENTRY_KINDS: &[&str] = &[
    "user_message",
    "session_message",
    "agent_message",
    "agent_thought",
    "tool_call_update",
    "plan_update",
    "terminal_update",
    "_sh.uniji/permission",
    "_sh.uniji/elicitation",
    "_sh.uniji/error",
    "_sh.uniji/turn_end",
];

pub(crate) fn capabilities() -> AgentCapabilities {
    let mut capabilities = AgentCapabilities::new();
    capabilities.declare(
        key::UPLOAD,
        json!(UploadCapability {
            max_size: MAX_UPLOAD
        }),
    );
    capabilities.declare(
        key::FETCH,
        json!(FetchCapability::links(MAX_UPLOAD).with_paths()),
    );
    capabilities.session = Some(
        SessionCapabilities::new()
            .prompt(map::prompt_capabilities())
            .delete(SessionDeleteCapabilities::new())
            .archive(SessionArchiveCapabilities::new())
            .title(SessionTitleCapabilities::new())
            .options(SessionOptionsCapabilities::new())
            .fork(SessionForkCapabilities::new())
            .with(key::WORKTREE)
            .with(key::SESSION_OPTIONS)
            .with(key::PAGE),
    );
    capabilities.declare(key::DIRECTORIES, json!({}));
    capabilities
}

impl Backend for Hub {
    const NAME: &str = "Paseo";
    const KIND: &str = "paseo";

    type Client = Client;

    fn implementation(&self) -> Implementation {
        implementation()
    }

    fn entry_kinds(&self) -> &'static [&'static str] {
        ENTRY_KINDS
    }

    fn capabilities(&self) -> AgentCapabilities {
        capabilities()
    }

    fn adapters(&self) -> impl Future<Output = Vec<AdvertisedAgent>> + Send {
        Hub::adapters(self)
    }

    fn advertises_accounts(&self) -> bool {
        Hub::advertises_accounts(self)
    }

    fn home(&self) -> Option<&str> {
        Hub::home(self)
    }

    fn default_cwd(&self) -> Option<String> {
        Hub::default_cwd(self).map(ToString::to_string)
    }

    fn upstream(&self) -> Option<UpstreamCapability> {
        Hub::upstream(self)
    }

    fn connected(
        &self,
        _: &uniji_server::serve::Origin,
        _: &uniji_protocol::initialize::InitializeRequest,
    ) -> Result<Client, RpcError> {
        Ok(Hub::connected(self))
    }

    fn greet(&self) -> impl Future<Output = LiveEvents> + Send {
        ready(Hub::greet(self).into())
    }

    fn accounts(&self, hold: &SnapshotHold) -> impl Future<Output = AccountListResponse> + Send {
        Hub::list_accounts(self, hold)
    }

    async fn replay(&self, session_id: &str) -> Result<Replayed, RpcError> {
        Hub::replay(self, session_id).await.map(Replayed::from)
    }

    fn fork_capability(
        &self,
        session_id: &str,
    ) -> impl Future<Output = Result<Option<ForkCapability>, RpcError>> + Send {
        Hub::fork_capability(self, session_id)
    }

    fn upstream_link(&self) -> Option<tokio::sync::watch::Receiver<UpstreamLink>> {
        Some(self.upstream.link.reader())
    }

    fn submissions(&self) -> &Submissions<Withdraw> {
        &self.submissions
    }

    /// Paseo answers a prompt when it is sent, so none queues here to withdraw.
    async fn prompt(
        &self,
        params: PromptRequest,
        delivery: Option<PromptDelivery>,
        _: Withdrawal,
    ) -> Reply {
        match delivery {
            Some(PromptDelivery::Steer) => Hub::steer(self, params).await,
            _ => Hub::prompt(self, params).await,
        }
    }

    async fn current_options(&self, session_id: SessionId) -> Reply {
        Hub::current_options(self, &session_id).await
    }

    async fn pending_questions(&self, session_id: &str) -> uniji_server::questions::Pending {
        Hub::pending_questions(self, session_id).await
    }

    uniji_server::answer_with! {
        Hub: seed_known, current_state, known_session, open_session, page, list_sessions, upload,
        fetch, rewind, cancel, rename, respond_permission, respond_elicitation, set_config_option,
        new_session, session_options, list_directory, archive, resume, delete, mark_read, fork,
    }
}

#[cfg(test)]
mod link_tests;
