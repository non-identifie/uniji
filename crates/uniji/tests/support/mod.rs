//! How a test starts and serves a daemon, and stops what it started.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::Path;
use std::process::{Child, Command};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::{Duration, Instant};

use rustix::process::{Pid, Signal, kill_process};
use tokio::sync::broadcast;

use uniji_client::daemon::Connection;
use uniji_config::Instance;
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc::{self, handle_request};
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{harness_with_specs, stub_runner};
use uniji_protocol::initialize::{AdvertisedAgent, Implementation};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse, SetSessionTitleRequest};

pub(crate) const ADAPTER_COMMAND: &str = "stub-command";

/// A child [`stop`]ped when the test ends.
pub(crate) struct Stopped(pub(crate) Child);

impl Drop for Stopped {
    fn drop(&mut self) {
        stop(&mut self.0);
    }
}

/// The binary with `home` as its home, and none of the caller's Uniji variables.
pub(crate) fn uniji(home: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_uniji"));
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("UNIJI_") {
            command.env_remove(name);
        }
    }
    command
        .env_remove("RUST_LOG")
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join("config"));
    command
}

/// Writes `source` as the configuration file [`uniji`] reads under `home`.
pub(crate) fn configure(home: &Path, source: &str) {
    let dir = home.join("config/uniji");
    std::fs::create_dir_all(&dir).expect("a config dir");
    std::fs::write(dir.join("config.toml"), source).expect("writes the config");
}

/// The connection to `instance`'s daemon, once it answers.
pub(crate) async fn answering(instance: &Instance) -> Connection {
    let connected = async {
        loop {
            if let Ok(Some(connection)) = uniji_client::daemon::connect_existing(
                &instance.socket(),
                &Implementation::new("test", "0"),
            )
            .await
            {
                return connection;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), connected)
        .await
        .unwrap_or_else(|_| panic!("no daemon came up at {}", instance.socket().display()))
}

/// A daemon in this process on the socket of the instance at `data`.
pub(crate) fn serve(
    data: &Path,
    runner: AdapterRunner,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    let instance = Instance::at(data);
    let specs = vec![AdvertisedAgent::new("default", ADAPTER_COMMAND)];
    let (state, events) = harness_with_specs(vec![("default".to_string(), runner)], specs);
    std::fs::create_dir_all(instance.data_dir()).expect("a data dir");
    let listener = ipc::bind(&instance.socket()).expect("binds");
    tokio::spawn(ipc::serve_on(listener, Arc::clone(&state)));
    (state, events)
}

/// [`serve`] with one session in `cwd`, titled `title`.
pub(crate) async fn serve_holding(data: &Path, cwd: &Path, title: &str) {
    let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    let (state, _events) = serve(data, runner);
    let request = NewSessionRequest {
        cwd: Some(cwd.to_path_buf()),
        ..NewSessionRequest::default()
    };
    let made = handle_request(ClientRequest::NewSession(request), &state)
        .await
        .expect("the adapter starts a session");
    let id = serde_json::from_value::<NewSessionResponse>(made)
        .expect("decodes")
        .session_id
        .to_string();
    handle_request(
        ClientRequest::SetTitle(SetSessionTitleRequest::new(id, title.to_string())),
        &state,
    )
    .await
    .expect("the daemon titles it");
}

/// Ends `child` with SIGTERM, and SIGKILL only if it outlives the grace period.
// A SIGKILLed child never writes its coverage profile, which is written at exit.
pub(crate) fn stop(child: &mut Child) {
    if matches!(child.try_wait(), Ok(Some(_))) {
        return;
    }
    if kill_process(Pid::from_child(child), Signal::TERM).is_ok() {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if matches!(child.try_wait(), Ok(Some(_))) {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    let _ = child.kill();
    let _ = child.wait();
}
