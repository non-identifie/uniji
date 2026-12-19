//! What `uniji-server` serves the Uniji protocol from, answered by the [`Hub`].

use std::future::{Future, ready};

use serde_json::{Value, json};
use tokio::sync::watch;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::file::UploadFileRequest;
use uniji_protocol::initialize::{
    AdvertisedAgent, AgentCapabilities, CapabilitiesExt, FetchCapability, Implementation,
    PushCapability, SessionArchiveCapabilities, SessionCapabilities, SessionCapabilitiesExt,
    SessionDeleteCapabilities, SessionForkCapabilities, SessionOptionsCapabilities,
    SessionTitleCapabilities, UploadCapability, UpstreamCapability,
};
use uniji_protocol::meta::key;
use uniji_protocol::push::{ClientPresenceNotification, PushRegisterRequest};
use uniji_protocol::session::ForkCapability;
use uniji_server::backend::{Backend, LiveEvents, Reply, Withdraw, not_served};
use uniji_server::submissions::Submissions;
use uniji_server::upload::MAX_UPLOAD;
use uniji_server::upstream_link::UpstreamLink;

use crate::hub::{Hub, PUSH_INSTALL, PUSH_INSTALL_KEY, PUSH_SOURCE};
use crate::list;

/// What the shared ACP fold records, and the turn ends read off Hermes.
const ENTRY_KINDS: &[&str] = &[
    "user_message",
    "agent_message",
    "agent_thought",
    "tool_call_update",
    "plan_update",
    "_sh.uniji/permission",
    "_sh.uniji/elicitation",
    "_sh.uniji/error",
    "_sh.uniji/turn_end",
];

impl Backend for Hub {
    const NAME: &str = "Hermes";
    const KIND: &str = "hermes";

    uniji_server::anonymous_clients!();

    fn implementation(&self) -> Implementation {
        Implementation::new("uniji-hermes", env!("CARGO_PKG_VERSION"))
    }

    fn entry_kinds(&self) -> &'static [&'static str] {
        ENTRY_KINDS
    }

    fn capabilities(&self) -> AgentCapabilities {
        let mut capabilities = AgentCapabilities::new();
        capabilities.declare(
            key::UPLOAD,
            json!(UploadCapability {
                max_size: MAX_UPLOAD
            }),
        );
        let fetch = FetchCapability::links(MAX_UPLOAD);
        if self.root().is_some() {
            capabilities.declare(key::DIRECTORIES, json!({}));
            capabilities.declare(key::FETCH, json!(fetch.with_paths()));
        } else {
            capabilities.declare(key::FETCH, json!(fetch));
        }
        capabilities.declare(PUSH_INSTALL_KEY, json!({ "source": PUSH_SOURCE }));
        capabilities.session = Some(
            SessionCapabilities::new()
                .prompt(crate::list::prompt_capabilities())
                .delete(SessionDeleteCapabilities::new())
                .archive(SessionArchiveCapabilities::new())
                .title(SessionTitleCapabilities::new())
                .options(SessionOptionsCapabilities::new())
                .fork(SessionForkCapabilities::new())
                .with(key::SESSION_OPTIONS)
                .with(key::PAGE)
                .with_marks(&[uniji_protocol::initialize::MarkKind::Pinned]),
        );
        capabilities
    }

    async fn adapters(&self) -> Vec<AdvertisedAgent> {
        self.agents().await
    }

    fn default_cwd(&self) -> Option<String> {
        self.root().map(|root| root.to_string_lossy().into_owned())
    }

    fn upstream(&self) -> Option<UpstreamCapability> {
        None
    }

    fn upstream_link(&self) -> Option<watch::Receiver<UpstreamLink>> {
        Some(self.upstream.reader())
    }

    fn push(&self) -> Option<PushCapability> {
        self.companion().map(|version| PushCapability {
            version: Some(version),
            ..PushCapability::default()
        })
    }

    async fn extension(&self, (): &(), method: &str, params: Value) -> Reply {
        match method {
            PUSH_INSTALL if !params.is_object() => {
                Err(RpcError::invalid_params("params must be an object"))
            }
            PUSH_INSTALL => Hub::install_push(self).await,
            other => not_served(other).await,
        }
    }

    async fn push_register(&self, (): &(), params: PushRegisterRequest) -> Reply {
        Hub::push_register(self, params).await
    }

    async fn presence(&self, (): &(), params: ClientPresenceNotification) {
        Hub::presence(self, params).await;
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

    fn fork_capability(
        &self,
        _: &str,
    ) -> impl Future<Output = Result<Option<ForkCapability>, RpcError>> + Send {
        ready(Ok(Some(list::fork_capability())))
    }

    uniji_server::answer_with! {
        Hub: pending_questions, prompt, current_state, known_session, list_sessions, open_session, page, fetch, rewind, fork,
        cancel, rename, respond_permission, respond_elicitation, set_config_option, new_session,
        session_options, list_directory, archive, unarchive, resume, delete, mark_read, set_mark,
    }
}
