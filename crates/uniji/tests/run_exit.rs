//! `uniji run`'s exit codes, read from the built binary.
//!
//! The daemon runs in this process
//! with stub adapters; the client is the binary a script would start.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use tokio::net::UnixStream;
use tokio::sync::broadcast;

use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    CHUNKS, CancelLog, Gate, PermissionLog, asking_stub_runner, cancellable_stub_runner,
    erroring_stub_runner, harness_with_specs, named_failing_runner, said, stub_runner,
    writing_main,
};
use uniji_protocol::event::Event;
use uniji_protocol::initialize::AdvertisedAgent;

const ADAPTER_COMMAND: &str = "stub-command";

struct Daemon {
    home: tempfile::TempDir,
    state: Arc<SharedState>,
    events: broadcast::Receiver<SequencedEvent>,
}

impl Daemon {
    fn data_dir(&self) -> PathBuf {
        self.home.path().join("data")
    }

    fn run(&self, args: &[&str]) -> Command {
        uniji(self.home.path(), &self.data_dir(), args)
    }

    async fn session_ids(&self) -> Vec<String> {
        self.state.sessions.lock().await.keys().cloned().collect()
    }

    async fn await_prompt(&mut self, text: &str) {
        let recorded = async {
            loop {
                if let Event::TranscriptEntry(params) = self
                    .events
                    .recv()
                    .await
                    .expect("the daemon broadcasts")
                    .event
                    && said(&params.entry) == Some(("user_message", text.to_string()))
                {
                    return;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(20), recorded)
            .await
            .expect("the prompt reaches the session");
    }
}

/// The binary with an isolated home whose configuration declares the one
/// adapter the in-process daemon advertises.
fn uniji(home: &Path, data_dir: &Path, args: &[&str]) -> Command {
    let config = home.join("config").join("uniji");
    std::fs::create_dir_all(&config).expect("a config dir");
    std::fs::write(
        config.join("config.toml"),
        format!("[agents.default]\ncommand = \"{ADAPTER_COMMAND}\"\n"),
    )
    .expect("writes the config");
    let mut command = Command::new(env!("CARGO_BIN_EXE_uniji"));
    command
        .args(args)
        .arg("--data-dir")
        .arg(data_dir)
        .current_dir(home)
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join("config"))
        .env_remove("UNIJI_INSTANCE")
        .env_remove("RUST_LOG")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

async fn start(runner: AdapterRunner) -> Daemon {
    let home = tempfile::tempdir().expect("tempdir");
    let instance = uniji_config::Instance::at(home.path().join("data"));
    let specs = vec![AdvertisedAgent::new("default", ADAPTER_COMMAND)];
    let (state, events) = harness_with_specs(vec![("default".to_string(), runner)], specs);
    let socket = instance.socket();
    std::fs::create_dir_all(instance.data_dir()).expect("a data dir");
    let serving = state.clone();
    let path = socket.clone();
    tokio::spawn(async move {
        let _ = ipc::serve(path, serving).await;
    });
    for _ in 0..100 {
        if UnixStream::connect(&socket).await.is_ok() {
            return Daemon {
                home,
                state,
                events,
            };
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the daemon did not bind {}", socket.display());
}

async fn finished(child: Child) -> Output {
    let waited = tokio::task::spawn_blocking(move || child.wait_with_output());
    tokio::time::timeout(Duration::from_secs(30), waited)
        .await
        .expect("the run exits")
        .expect("joins")
        .expect("waits")
}

async fn exit_of(command: &mut Command) -> (i32, String) {
    let output = finished(command.spawn().expect("spawns uniji")).await;
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    (output.status.code().expect("an exit code"), stderr)
}

#[tokio::test(flavor = "multi_thread")]
async fn no_daemon_is_three() {
    let home = tempfile::tempdir().expect("tempdir");
    let (code, stderr) = exit_of(&mut uniji(
        home.path(),
        &home.path().join("data"),
        &["session", "list"],
    ))
    .await;
    assert_eq!(code, 3, "{stderr}");
    assert!(
        stderr.starts_with("uniji: no Uniji daemon is running"),
        "{stderr}"
    );
}

/// Something listens but does not answer Uniji's handshake.
#[tokio::test(flavor = "multi_thread")]
async fn a_socket_that_is_not_a_daemon_is_three() {
    let home = tempfile::tempdir().expect("tempdir");
    let instance = uniji_config::Instance::at(home.path().join("data"));
    std::fs::create_dir_all(instance.data_dir()).expect("a data dir");
    let listener = tokio::net::UnixListener::bind(instance.socket()).expect("binds");
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            drop(stream);
        }
    });
    for verb in [&["run", "hi"][..], &["session", "list"]] {
        let (code, stderr) = exit_of(&mut uniji(home.path(), instance.data_dir(), verb)).await;
        assert_eq!(code, 3, "{verb:?}: {stderr}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_that_cannot_start_is_four() {
    let daemon = start(named_failing_runner("node is not installed")).await;
    let (code, stderr) = exit_of(&mut daemon.run(&["run", "hi"])).await;
    assert_eq!(code, 4, "{stderr}");
    assert!(stderr.contains("node is not installed"), "{stderr}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_agent_is_four() {
    let daemon = start(named_failing_runner("never started")).await;
    let (code, stderr) = exit_of(&mut daemon.run(&["run", "--agent", "nonesuch", "hi"])).await;
    assert_eq!(code, 4, "{stderr}");
    assert!(stderr.contains("no agent named nonesuch"), "{stderr}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_turn_is_five() {
    let daemon = start(erroring_stub_runner("stub", "the credential expired")).await;
    let (code, stderr) = exit_of(&mut daemon.run(&["run", "hi"])).await;
    assert_eq!(code, 5, "{stderr}");
    assert!(stderr.contains("the credential expired"), "{stderr}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_permission_nobody_answers_is_six() {
    let asked = PermissionLog::new();
    let daemon = start(asking_stub_runner("stub", asked.clone(), writing_main())).await;
    let (code, stderr) = exit_of(&mut daemon.run(&["run", "write it"])).await;
    assert_eq!(code, 6, "{stderr}");
    assert_eq!(
        stderr,
        "uniji: Write src/main.rs needs permission; the turn was cancelled\n"
    );
    assert!(asked.selected().is_empty(), "{:?}", asked.outcomes());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_busy_session_is_seven() {
    let held = Gate::closed();
    let mut daemon = start(cancellable_stub_runner(
        "stub",
        Some(held.clone()),
        CancelLog::new(),
    ))
    .await;
    let first = daemon.run(&["run", "first"]).spawn().expect("spawns uniji");
    daemon.await_prompt("first").await;
    let [session] = daemon.session_ids().await.try_into().expect("one session");

    let (code, stderr) = exit_of(&mut daemon.run(&["run", "--session", &session, "second"])).await;
    assert_eq!(code, 7, "{stderr}");

    held.open();
    assert_eq!(finished(first).await.status.code(), Some(0));
}

async fn interrupted(signal: rustix::process::Signal) {
    let cancels = CancelLog::new();
    let daemon = start(cancellable_stub_runner(
        "stub",
        Some(Gate::closed()),
        cancels.clone(),
    ))
    .await;
    let child = daemon.run(&["run", "hello"]).spawn().expect("spawns uniji");
    tokio::time::timeout(Duration::from_secs(20), cancels.holding())
        .await
        .expect("the agent is handed the prompt within 20s");

    rustix::process::kill_process(rustix::process::Pid::from_child(&child), signal)
        .expect("signals");
    let output = finished(child).await;

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(130), "{stderr}");
    assert_eq!(stderr, "uniji: interrupted; the turn was cancelled\n");
    let cancelled = tokio::time::timeout(Duration::from_secs(10), cancels.cancelled(1))
        .await
        .expect("the stub records the cancel within 10s");
    assert_eq!(cancelled.len(), 1, "the turn was cancelled once");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_interrupt_cancels_the_turn_and_is_one_thirty() {
    interrupted(rustix::process::Signal::INT).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_terminate_cancels_the_turn_and_is_one_thirty() {
    interrupted(rustix::process::Signal::TERM).await;
}

/// One object on standard output, whatever the result.
async fn document_of(command: &mut Command) -> (i32, serde_json::Value, String) {
    let output = finished(command.spawn().expect("spawns uniji")).await;
    let stdout = String::from_utf8(output.stdout).expect("utf-8");
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    let document = serde_json::from_str(&stdout)
        .unwrap_or_else(|error| panic!("not one JSON document ({error}): {stdout:?} / {stderr}"));
    (
        output.status.code().expect("an exit code"),
        document,
        stderr,
    )
}

fn answering_runner() -> AdapterRunner {
    stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_json_run_prints_the_reply_and_its_stop_reason() {
    let daemon = start(answering_runner()).await;
    let (code, document, stderr) = document_of(&mut daemon.run(&["run", "--json", "hi"])).await;
    assert_eq!(code, 0, "{stderr}");
    let session = daemon.session_ids().await.pop().expect("a session");
    assert_eq!(
        document,
        serde_json::json!({
            "sessionId": session,
            "stopReason": "end_turn",
            "text": CHUNKS.concat(),
            "error": null,
        })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_json_run_still_prints_its_document_and_exit_code() {
    let daemon = start(erroring_stub_runner("stub", "the credential expired")).await;
    let (code, document, stderr) = document_of(&mut daemon.run(&["run", "--json", "hi"])).await;
    assert_eq!(code, 5, "{stderr}");
    assert!(stderr.contains("the credential expired"), "{stderr}");
    let session = daemon.session_ids().await.pop().expect("a session");
    assert_eq!(document["sessionId"], session.as_str());
    assert_eq!(document["error"]["kind"], "turnFailed");
    let message = document["error"]["message"].as_str().expect("a message");
    assert!(message.contains("the credential expired"), "{message}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_json_run_that_never_had_a_session_names_none() {
    let daemon = start(named_failing_runner("never started")).await;
    let (code, document, stderr) =
        document_of(&mut daemon.run(&["run", "--json", "--agent", "nonesuch", "hi"])).await;
    assert_eq!(code, 4, "{stderr}");
    assert_eq!(document["sessionId"], serde_json::Value::Null);
    assert_eq!(document["text"], "");
    assert_eq!(document["error"]["kind"], "agentUnavailable");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_the_daemon_lacks_is_ten() {
    let daemon = start(answering_runner()).await;
    let (code, document, stderr) =
        document_of(&mut daemon.run(&["run", "--json", "--session", "no-such-session", "hi"]))
            .await;
    assert_eq!(code, 10, "{stderr}");
    assert_eq!(document["error"]["kind"], "notFound");
    assert!(stderr.contains("no session no-such-session"), "{stderr}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_detached_json_run_prints_the_session_id_alone() {
    let mut daemon = start(answering_runner()).await;
    let (code, document, stderr) =
        document_of(&mut daemon.run(&["run", "--json", "--detach", "hi"])).await;
    assert_eq!(code, 0, "{stderr}");
    daemon.await_prompt("hi").await;
    let session = daemon.session_ids().await.pop().expect("a session");
    assert_eq!(document, serde_json::json!({"sessionId": session}));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_busy_json_run_still_names_the_session() {
    let held = Gate::closed();
    let mut daemon = start(cancellable_stub_runner(
        "stub",
        Some(held.clone()),
        CancelLog::new(),
    ))
    .await;
    let first = daemon.run(&["run", "first"]).spawn().expect("spawns uniji");
    daemon.await_prompt("first").await;
    let [session] = daemon.session_ids().await.try_into().expect("one session");

    let (code, document, stderr) =
        document_of(&mut daemon.run(&["run", "--json", "--session", &session, "second"])).await;
    assert_eq!(code, 7, "{stderr}");
    assert_eq!(document["sessionId"], session.as_str());
    assert_eq!(document["error"]["kind"], "sessionBusy");

    held.open();
    assert_eq!(finished(first).await.status.code(), Some(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_json_run_past_its_timeout_is_eight_and_says_so() {
    let daemon = start(cancellable_stub_runner(
        "stub",
        Some(Gate::closed()),
        CancelLog::new(),
    ))
    .await;
    let (code, document, stderr) =
        document_of(&mut daemon.run(&["run", "--json", "--timeout", "1", "hi"])).await;
    assert_eq!(code, 8, "{stderr}");
    assert_eq!(document["error"]["kind"], "timedOut");
}
