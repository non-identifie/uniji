//! A daemon on a temporary socket, its adapters stubs, that the integration
//! cases reach as bare `uniji` reaches its own.

use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use uniji_daemon::ipc::{self, handle_request};
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::testing::{
    ElicitationLog, ElicitationShape, Gate, ModeLog, PermissionLog, StubProposal,
    asking_stub_runner, config_options_stub_runner, eliciting_stub_runner, harness_with_specs,
    modes_stub_runner, stub_runner,
};
use uniji_protocol::initialize::AdvertisedAgent;
use uniji_protocol::prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt as _};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ArchiveSessionRequest, SessionId, SessionMark, SetMarkRequest, SetSessionTitleRequest,
    UnarchiveSessionRequest,
};
use uniji_usage::source::fake::FakeSource;

use crate::support::{Served, declared, serving};

/// Answers a prompt at once.
pub(crate) const PLAIN: &str = "plain";
/// Asks a permission on every prompt, and waits for the answer.
pub(crate) const ASKING: &str = "asking";
/// Holds every turn until its gate opens.
pub(crate) const HELD: &str = "held";
/// Asks the questions of a form on every prompt, and waits for the answer.
pub(crate) const ELICITING: &str = "eliciting";
/// Declares a mode and nothing else, and moves itself to its second mode on
/// every prompt.
pub(crate) const MODES: &str = "modes";
/// Declares a model, a thinking level and two other options, and no mode.
pub(crate) const CONFIGURED: &str = "configured";

pub(crate) struct Daemon {
    pub(crate) served: Served,
    pub(crate) held: Gate,
    /// What the [`ASKING`] adapter's permissions were answered.
    pub(crate) permissions: PermissionLog,
    /// What the [`ELICITING`] adapter's questions were answered.
    pub(crate) questions: ElicitationLog,
    /// The modes the [`MODES`] adapter was asked to switch to.
    pub(crate) modes: ModeLog,
}

pub(crate) async fn start_daemon() -> Daemon {
    start(None).await
}

/// A daemon that advertises `sh.uniji/accounts` and reads them from `source`.
pub(crate) async fn start_daemon_reading(source: FakeSource) -> Daemon {
    start(Some(source)).await
}

async fn start(usage: Option<FakeSource>) -> Daemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let held = Gate::closed();
    let permissions = PermissionLog::new();
    let questions = ElicitationLog::new();
    let modes = ModeLog::new();
    let spawns = || Arc::new(AtomicUsize::new(0));
    let adapters = vec![
        (
            PLAIN.to_string(),
            stub_runner("plain", None, TraceLog::new(), spawns()),
        ),
        (
            ASKING.to_string(),
            asking_stub_runner("asking", permissions.clone(), StubProposal::default()),
        ),
        (
            ELICITING.to_string(),
            eliciting_stub_runner(
                "eliciting",
                questions.clone(),
                ElicitationShape::Claude,
                Duration::ZERO,
            ),
        ),
        (
            HELD.to_string(),
            stub_runner("held", Some(held.clone()), TraceLog::new(), spawns()),
        ),
        (MODES.to_string(), modes_stub_runner("modes", modes.clone())),
        (
            CONFIGURED.to_string(),
            config_options_stub_runner("configured"),
        ),
    ];
    let specs: Vec<AdvertisedAgent> = adapters
        .iter()
        .map(|(name, _)| AdvertisedAgent::new(name, "stub-command"))
        .collect();
    let (state, _events) = harness_with_specs(adapters, specs.clone());
    if let Some(source) = usage {
        uniji_daemon::usage::watch(&state, vec![Arc::new(source)]);
    }

    Daemon {
        served: serving(dir, state, declared(&specs)).await,
        held,
        permissions,
        questions,
        modes,
    }
}

impl Deref for Daemon {
    type Target = Served;

    fn deref(&self) -> &Served {
        &self.served
    }
}

impl Daemon {
    pub(crate) async fn cancel(&self, id: &SessionId) {
        ipc::cancel_session(
            CancelSessionNotification::new(id.clone()),
            &self.served.state,
        )
        .await
        .expect("the daemon stops the turn");
    }

    pub(crate) async fn session(&self, adapter: &str, directory: &str) -> SessionId {
        let cwd = self.served.dir.path().join("work").join(directory);
        std::fs::create_dir_all(&cwd).expect("a working directory");
        self.served.session(adapter, cwd).await
    }

    pub(crate) async fn titled(&self, adapter: &str, directory: &str, title: &str) -> SessionId {
        let id = self.session(adapter, directory).await;
        self.served
            .ask(ClientRequest::SetTitle(SetSessionTitleRequest::new(
                id.clone(),
                title.to_string(),
            )))
            .await;
        id
    }

    /// Returns once the prompt is accepted, its turn perhaps still running.
    pub(crate) async fn prompt(&self, id: &str) {
        self.served
            .ask(ClientRequest::Prompt(PromptRequest::text(
                id.to_string(),
                "go".to_string(),
            )))
            .await;
    }

    /// A turn left running: its adapter holds it, or asks and waits.
    pub(crate) fn prompt_and_leave(&self, id: &str) {
        let state = Arc::clone(&self.served.state);
        let request = ClientRequest::Prompt(PromptRequest::text(id.to_string(), "go".to_string()));
        tokio::spawn(async move {
            let _ = handle_request(request, &state).await;
        });
    }

    pub(crate) async fn mark(&self, id: &str, mark: SessionMark) {
        self.served
            .ask(ClientRequest::SetMark(SetMarkRequest {
                session_id: id.to_string(),
                mark,
            }))
            .await;
    }

    pub(crate) async fn archive(&self, id: &str) {
        self.served
            .ask(ClientRequest::Archive(ArchiveSessionRequest::new(
                id.to_string(),
            )))
            .await;
    }

    pub(crate) async fn unarchive(&self, id: &str) {
        self.served
            .ask(ClientRequest::Unarchive(UnarchiveSessionRequest::new(
                id.to_string(),
            )))
            .await;
    }
}
