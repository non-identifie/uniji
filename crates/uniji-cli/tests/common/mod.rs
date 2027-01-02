//! A real daemon on a real Unix socket, backed by in-process stub adapters —
//! shared by every suite that drives a CLI verb end to end.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use tokio::net::UnixStream;
use tokio::sync::broadcast;

use uniji_cli::session::{self, Filters, Which};
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    Gate, fixture_git, harness_at, harness_hooked, harness_with_specs, stub_runner,
};
use uniji_protocol::initialize::AdvertisedAgent;
use uniji_protocol::session::{SessionId, SessionInfo};

/// What every fixture adapter advertises.
pub(crate) const ADAPTER_COMMAND: &str = "stub-command";

pub(crate) struct TestDaemon {
    pub instance: uniji_config::Instance,
    pub state: Arc<SharedState>,
    pub events: broadcast::Receiver<SequencedEvent>,
    /// What a client run against this daemon asks for: exactly what it
    /// advertises, or the staleness check refuses it.
    pub wanted: uniji_client::daemon::Wanted,
    _dir: tempfile::TempDir,
}

impl TestDaemon {
    /// The session ids the daemon currently holds.
    #[allow(
        dead_code,
        reason = "each test binary compiles this module; not all read it"
    )]
    pub(crate) async fn session_ids(&self) -> Vec<SessionId> {
        self.state.sessions.lock().await.keys().cloned().collect()
    }
}

pub(crate) async fn start_daemon(runner: AdapterRunner) -> TestDaemon {
    start_daemon_with(vec![("default".to_string(), runner)]).await
}

/// A daemon declaring each of `adapters`, all advertised as [`ADAPTER_COMMAND`].
pub(crate) async fn start_daemon_with(adapters: Vec<(String, AdapterRunner)>) -> TestDaemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let specs: Vec<_> = adapters
        .iter()
        .map(|(name, _)| AdvertisedAgent::new(name.clone(), ADAPTER_COMMAND))
        .collect();
    let (state, events) = harness_with_specs(adapters, specs.clone());
    serve(dir, state, events, specs).await
}

/// A daemon keeping its sessions under the instance, so it can cut worktrees.
#[allow(
    dead_code,
    reason = "each test binary compiles this module; not all read it"
)]
pub(crate) async fn start_daemon_keeping(adapters: Vec<(String, AdapterRunner)>) -> TestDaemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let specs: Vec<_> = adapters
        .iter()
        .map(|(name, _)| AdvertisedAgent::new(name.clone(), String::new()))
        .collect();
    let (state, events) = harness_at(dir.path().join("data/sessions"), adapters);
    serve(dir, state, events, specs).await
}

/// A daemon running `hooks`.
#[allow(
    dead_code,
    reason = "each test binary compiles this module; not all read it"
)]
pub(crate) async fn start_daemon_hooked(
    runner: AdapterRunner,
    hooks: Vec<uniji_config::Hook>,
) -> TestDaemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let adapters = vec![("default".to_string(), runner)];
    let specs = vec![AdvertisedAgent::new("default", String::new())];
    let (state, events) = harness_hooked(dir.path().join("data/sessions"), adapters, hooks);
    serve(dir, state, events, specs).await
}

async fn serve(
    dir: tempfile::TempDir,
    state: Arc<SharedState>,
    events: broadcast::Receiver<SequencedEvent>,
    specs: Vec<AdvertisedAgent>,
) -> TestDaemon {
    let instance = uniji_config::Instance::at(dir.path());
    let socket_path = instance.socket();
    let wanted = uniji_client::daemon::Wanted {
        client: uniji_protocol::initialize::Implementation::new("test-client", "0"),
        adapters: specs
            .into_iter()
            .map(|spec| uniji_config::DeclaredAdapter {
                label: spec.label,
                ..uniji_config::DeclaredAdapter::new(spec.name, spec.command)
            })
            .collect(),
        settings: Vec::new(),
    };

    let serve_state = state.clone();
    let serve_path = socket_path.clone();
    tokio::spawn(async move {
        let _ = ipc::serve(serve_path, serve_state).await;
    });
    wait_for_socket(&socket_path).await;

    TestDaemon {
        instance,
        state,
        events,
        wanted,
        _dir: dir,
    }
}

async fn wait_for_socket(path: &std::path::Path) {
    for _ in 0..100 {
        if UnixStream::connect(path).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("daemon did not bind {} in time", path.display());
}

pub(crate) fn stub(id_prefix: &'static str, gate: Option<Gate>) -> AdapterRunner {
    stub_runner(
        id_prefix,
        gate,
        TraceLog::new(),
        Arc::new(AtomicUsize::new(0)),
    )
}

/// The environment the daemon gives an agent hosting `row`.
pub(crate) fn inside(row: &SessionInfo) -> impl Fn(&str) -> Option<String> + Sync + use<> {
    let adapter = row.uniji.adapter.clone();
    let agent = row.uniji.agent_session_id.clone();
    move |name| match name {
        "UNIJI_ADAPTER" => Some(adapter.clone()),
        "UNIJI_GENERATION" => Some("1".to_string()),
        "CLAUDE_CODE_SESSION_ID" => agent.clone(),
        _ => None,
    }
}

pub(crate) async fn row_of(daemon: &TestDaemon, id: &str) -> SessionInfo {
    let mut out = Vec::new();
    session::show(
        &daemon.instance.socket(),
        &Which::Id(id.to_string()),
        &|_| None,
        true,
        &mut out,
    )
    .await
    .expect("shown");
    serde_json::from_slice(&out).expect("the wire's row")
}

pub(crate) async fn listed(daemon: &TestDaemon, filters: &Filters) -> Vec<String> {
    let mut out = Vec::new();
    session::list(
        &daemon.instance.socket(),
        filters,
        true,
        &mut out,
        &mut Vec::new(),
    )
    .await
    .expect("listed");
    let printed: serde_json::Value = serde_json::from_slice(&out).expect("json");
    let rows: Vec<SessionInfo> = serde_json::from_value(printed["sessions"].clone()).expect("rows");
    rows.into_iter().map(|row| row.id).collect()
}

/// A repository at `at`, which must not exist yet, holding one commit.
pub(crate) fn repository(at: &Path) {
    std::fs::create_dir(at).expect("repo dir");
    for args in [
        &["init", "-q", "-b", "main"][..],
        &["commit", "-q", "--allow-empty", "-m", "first"][..],
    ] {
        let ran = fixture_git(at).args(args).output().expect("git runs");
        assert!(ran.status.success(), "{ran:?}");
    }
}
