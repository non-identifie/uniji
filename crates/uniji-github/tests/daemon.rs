//! A daemon of in-process stub agents.

use std::sync::Arc;
use std::time::Duration;

use tokio::net::UnixStream;
use uniji_cli::session::{self, StartRequest, Which};
use uniji_client::UnixLink;
use uniji_config::Instance;
use uniji_daemon::agent_plugins::AgentPlugins;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{Gate, boot_restored, plain_stub_runner};
use uniji_github::{PullRequest, owners};
use uniji_plugins::PluginExtension;
use uniji_plugins::wire::{
    ITEMS_KEY, InvokeControlRequest, SessionItem, SessionItems, method::INVOKE_CONTROL,
};
use uniji_protocol::archive::forced_archive;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::envelope::{Envelope, ResponsePayload, RpcError};
use uniji_protocol::initialize::{AdvertisedAgent, Implementation};
use uniji_protocol::session::{ArchiveSessionRequest, SessionInfo};

const SOON: Duration = Duration::from_secs(20);

pub(crate) fn outside(_: &str) -> Option<String> {
    None
}

pub(crate) struct Daemon {
    pub(crate) instance: Instance,
    state: Arc<SharedState>,
    served: tokio::task::AbortHandle,
    dir: tempfile::TempDir,
}

impl Daemon {
    pub(crate) async fn start() -> Self {
        Self::start_in(tempfile::tempdir().expect("a directory"), None).await
    }

    /// One whose agent ends no turn while `gate` is closed.
    pub(crate) async fn gated(gate: Gate) -> Self {
        Self::start_in(tempfile::tempdir().expect("a directory"), Some(gate)).await
    }

    /// A daemon that restores the sessions kept in `dir`.
    async fn start_in(dir: tempfile::TempDir, gate: Option<Gate>) -> Self {
        let instance = Instance::at(dir.path().join("data"));
        std::fs::create_dir_all(instance.sessions_dir()).expect("creates");
        let agents = vec![("stub".to_string(), plain_stub_runner("stub", gate))];
        let (state, _) = boot_restored(&instance.sessions_dir(), agents).await;
        let plugins = PluginExtension::new(&AgentPlugins::default());
        state.extensions.link(vec![plugins]);
        let serving = uniji_daemon::ipc::serve(instance.socket(), state.clone());
        let served = tokio::spawn(serving).abort_handle();
        until(|| std::os::unix::net::UnixStream::connect(instance.socket()).is_ok()).await;
        Self {
            instance,
            state,
            served,
            dir,
        }
    }

    pub(crate) async fn restarted(self) -> Self {
        self.served.abort();
        std::fs::remove_file(self.instance.socket()).expect("removes");
        Self::start_in(self.dir, None).await
    }

    pub(crate) async fn session(&self) -> SessionInfo {
        let agent = AdvertisedAgent::new("stub", String::new());
        let wanted = uniji_client::daemon::Wanted {
            client: Implementation::new("test", "0"),
            adapters: vec![uniji_config::DeclaredAdapter::new(
                agent.name,
                agent.command,
            )],
            settings: Vec::new(),
        };
        let request = StartRequest {
            cwd: self.dir.path().to_path_buf(),
            ..StartRequest::default()
        };
        let mut out = Vec::new();
        session::start(&self.instance, &wanted, request, &outside, true, &mut out)
            .await
            .expect("starts");
        let started: serde_json::Value = serde_json::from_slice(&out).expect("JSON");
        let id = started["sessionId"].as_str().expect("an id").to_string();
        session::named(&self.instance.socket(), &Which::Id(id), &outside)
            .await
            .expect("listed")
    }

    pub(crate) async fn archive(&self, session: &SessionInfo) {
        let which = Which::Id(session.id.clone());
        session::archive(&self.instance.socket(), &which, &outside, &mut Vec::new())
            .await
            .expect("archives");
    }

    pub(crate) fn owner(&self, of: &PullRequest) -> Option<String> {
        owners(&self.instance).all().expect("reads").remove(of)
    }

    pub(crate) async fn row(&self, session: &str) -> SessionInfo {
        let which = Which::Id(session.to_string());
        session::named(&self.instance.socket(), &which, &outside)
            .await
            .expect("listed")
    }

    /// The items on `session`'s row.
    pub(crate) async fn items(&self, session: &str) -> Vec<SessionItem> {
        let row = self.row(session).await;
        let held = row.extensions.get(ITEMS_KEY).cloned();
        held.map_or_else(Vec::new, |held| {
            serde_json::from_value::<SessionItems>(held)
                .expect("items")
                .items
        })
    }

    /// Uses a control as a client does.
    pub(crate) async fn uses(
        &self,
        session: &str,
        item: &str,
        control: &str,
        value: Option<bool>,
    ) -> Result<(), RpcError> {
        let used = InvokeControlRequest {
            session_id: session.to_string(),
            plugin: "github".to_string(),
            item: item.to_string(),
            control: control.to_string(),
            value: value.map(Into::into),
        };
        let used = serde_json::to_value(used).expect("encodes");
        self.asks(INVOKE_CONTROL, used).await
    }

    /// Archives `session` as a swipe does, or as *Archive anyway* when `forced`.
    pub(crate) async fn swipes(&self, session: &str, forced: bool) -> Result<(), RpcError> {
        let request = ArchiveSessionRequest::new(session.to_string());
        let request = if forced {
            forced_archive(request)
        } else {
            request
        };
        let request = serde_json::to_value(request).expect("encodes");
        self.asks("session/archive", request).await
    }

    /// What the daemon answers a client's request.
    async fn asks(&self, method: &'static str, params: serde_json::Value) -> Result<(), RpcError> {
        let stream = UnixStream::connect(self.instance.socket()).await;
        let stream = UnixLink::new(stream.expect("connects"));
        let client = Implementation::new("test", "0");
        let connected = uniji_client::handshake(stream, &client).await;
        let mut connection = connected.expect("greets");
        let sent = connection.writer.send_method(method, params).await;
        let (sent, _) = sent.expect("sends");
        loop {
            let line = connection.lines.next_line().await.expect("reads");
            let line = line.expect("an answer");
            if let Ok(Envelope::Response {
                id: Some(id),
                payload,
            }) = serde_json::from_str(&line)
                && id == sent
            {
                return match payload {
                    ResponsePayload::Error(refused) => Err(refused),
                    _ => Ok(()),
                };
            }
        }
    }

    /// The text of every prompt `session` took, oldest first.
    pub(crate) async fn prompts(&self, session: &str) -> Vec<String> {
        let transcript = self.state.sessions.lock().await[session].transcript.clone();
        let transcript = transcript.lock().await;
        transcript
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::UserMessage(said) => Some(serde_json::to_value(said).expect("JSON")),
                _ => None,
            })
            .map(|said| {
                said["content"][0]["text"]
                    .as_str()
                    .expect("a text")
                    .to_string()
            })
            .collect()
    }
}

pub(crate) async fn until(mut holds: impl FnMut() -> bool) {
    tokio::time::timeout(SOON, async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("in time");
}
