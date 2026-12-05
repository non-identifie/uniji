//! `uniji run --detach` end to end: a session started over a real Unix socket, and the
//! CLI gone before its turn is.

use crate::common;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use anyhow::Result;
use tokio::net::UnixListener;
use tokio::sync::broadcast;

use uniji_cli::print::Target;
use uniji_cli::start::{self, StartRequest};
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::testing::{
    CHUNKS, Gate, PermissionLog, StubProposal, asking_stub_runner, said, stub_runner,
};
use uniji_protocol::entry::v2;
use uniji_protocol::event::Event;
use uniji_protocol::permission::{PermissionId, RespondPermissionRequest};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::SessionId;

use common::{TestDaemon, start_daemon, start_daemon_with};
use uniji_client::daemon::Wanted;

fn runner(gate: Option<Gate>) -> AdapterRunner {
    stub_runner(
        "stub-session",
        gate,
        TraceLog::new(),
        Arc::new(AtomicUsize::new(0)),
    )
}

fn request_on(prompt: &str, agent: Option<&str>, cwd: PathBuf) -> StartRequest {
    StartRequest {
        prompt: prompt.to_string(),
        target: Target::New {
            agent: agent.map(str::to_string),
            cwd,
            unattended: false,
        },
    }
}

fn request(prompt: &str, cwd: PathBuf) -> StartRequest {
    request_on(prompt, None, cwd)
}

fn a_directory() -> tempfile::TempDir {
    tempfile::tempdir().expect("temp dir")
}

/// Bounded, so a regression that waits on the turn fails rather than hangs the suite.
async fn start_at(
    instance: &uniji_config::Instance,
    wanted: &Wanted,
    request: StartRequest,
) -> Result<String> {
    let mut sink = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(10),
        start::run(instance, wanted, request, &mut sink),
    )
    .await
    .expect("`uniji run --detach` returns without waiting on the turn")?;
    Ok(String::from_utf8(sink).expect("utf-8"))
}

async fn start(daemon: &TestDaemon, request: StartRequest) -> Result<String> {
    start_at(&daemon.instance, &daemon.wanted, request).await
}

async fn await_event<T>(
    events: &mut broadcast::Receiver<SequencedEvent>,
    mut pick: impl FnMut(Event) -> Option<T>,
) -> T {
    let found = async {
        loop {
            let event = events
                .recv()
                .await
                .expect("the daemon keeps broadcasting")
                .event;
            if let Some(found) = pick(event) {
                return found;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(10), found)
        .await
        .expect("the event arrives")
}

async fn await_turn_end(events: &mut broadcast::Receiver<SequencedEvent>, session: &SessionId) {
    await_event(events, |event| match event {
        Event::StateUpdate(params)
            if params.session_id == *session && params.stop_reason.is_some() =>
        {
            Some(())
        }
        _ => None,
    })
    .await;
}

async fn agent_text(daemon: &TestDaemon, session: &SessionId) -> String {
    let sessions = daemon.state.sessions.lock().await;
    let transcript = sessions[session].transcript.lock().await;
    transcript
        .iter()
        .filter_map(|entry| match said(entry) {
            Some(("agent_message", text)) => Some(text),
            _ => None,
        })
        .collect()
}

/// The whole contract: the id comes back while the turn is still held open at
/// the agent, and the turn then finishes with nobody attached.
#[tokio::test]
async fn it_prints_the_session_id_and_leaves_the_turn_running() {
    let held = Gate::closed();
    let daemon = start_daemon(runner(Some(held.clone()))).await;
    let mut events = daemon.events.resubscribe();
    let dir = a_directory();

    let printed = start(&daemon, request("hello?", dir.path().to_path_buf()))
        .await
        .expect("the prompt is accepted");

    let [session] = daemon.session_ids().await.try_into().expect("one session");
    assert_eq!(
        printed,
        format!("{session}\n"),
        "stdout is the id and nothing else, so a launcher can capture it"
    );

    held.open();
    await_turn_end(&mut events, &session).await;
    assert_eq!(
        agent_text(&daemon, &session).await,
        CHUNKS.concat(),
        "the reply lands in the session although the CLI that asked is gone"
    );
}

/// A permission blocks the turn, not the CLI, and whoever opens the session
/// next answers it.
#[tokio::test]
async fn a_permission_request_waits_for_another_client() {
    let asked = PermissionLog::new();
    let daemon = start_daemon(asking_stub_runner(
        "stub-session",
        asked.clone(),
        StubProposal::default(),
    ))
    .await;
    let mut events = daemon.events.resubscribe();
    let dir = a_directory();

    start(&daemon, request("write it", dir.path().to_path_buf()))
        .await
        .expect("the run returns with the permission still pending");
    let [session] = daemon.session_ids().await.try_into().expect("one session");

    let permission: PermissionId = await_event(&mut events, |event| match event {
        Event::PermissionRequested(params) if params.session_id == session => {
            Some(params.permission_id)
        }
        _ => None,
    })
    .await;
    assert!(
        asked.outcomes().is_empty(),
        "`uniji run --detach` must never answer a permission on anyone's behalf"
    );

    ipc::handle_request(
        ClientRequest::RespondPermission(RespondPermissionRequest {
            permission_id: permission,
            outcome: v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new(
                "allow",
            )),
        }),
        &daemon.state,
    )
    .await
    .expect("another client answers it");

    await_turn_end(&mut events, &session).await;
    assert_eq!(asked.selected(), ["allow"]);
}

#[tokio::test]
async fn the_session_runs_on_the_named_adapter_in_the_given_directory() {
    let names = ["one", "two"];
    let daemon = start_daemon_with(
        names
            .iter()
            .map(|name| (name.to_string(), runner(None)))
            .collect(),
    )
    .await;
    let dir = a_directory();

    let printed = start(
        &daemon,
        request_on("hello?", Some("two"), dir.path().to_path_buf()),
    )
    .await
    .expect("the prompt is accepted");

    let sessions = daemon.state.sessions.lock().await;
    let entry = &sessions[printed.trim_end()];
    assert_eq!(entry.adapter, "two", "not the default adapter, `one`");
    assert_eq!(entry.cwd.as_deref(), Some(dir.path()));
}

/// `--detach --session` prompts that session rather than minting another.
#[tokio::test]
async fn a_named_session_is_prompted_rather_than_a_new_one_minted() {
    let daemon = start_daemon(runner(None)).await;
    let dir = a_directory();
    let first = start(&daemon, request("hello?", dir.path().to_path_buf()))
        .await
        .expect("the prompt is accepted");
    let session = first.trim_end().to_string();

    let second = start(
        &daemon,
        StartRequest {
            prompt: "again".to_string(),
            target: Target::Continue(session.clone()),
        },
    )
    .await
    .expect("the prompt is accepted");

    assert_eq!(second.trim_end(), session);
    assert_eq!(daemon.session_ids().await, [session]);
}

/// Each refusal names what was wrong, and none of them leaves a session behind.
#[tokio::test]
async fn a_bad_adapter_or_directory_is_refused_and_creates_nothing() {
    let daemon = start_daemon(runner(None)).await;
    let dir = a_directory();

    let cases = [
        (
            request_on("hello?", Some("nope"), dir.path().to_path_buf()),
            "no agent named nope",
        ),
        (request("hello?", PathBuf::from("relative/dir")), "absolute"),
        (
            request("hello?", dir.path().join("does-not-exist")),
            "does-not-exist",
        ),
    ];

    for (request, named) in cases {
        let error = start(&daemon, request)
            .await
            .expect_err("a refused start must not exit 0");
        let message = format!("{error:#}");
        assert!(
            message.contains(named),
            "expected the message to name {named:?}; got {message}"
        );
    }
    assert_eq!(daemon.session_ids().await, [] as [String; 0]);
}

/// Something listening that is not a Uniji daemon is reported, not waited on.
#[tokio::test]
async fn an_unreachable_daemon_fails_the_run() {
    let dir = a_directory();
    let socket = dir.path().join("uniji.sock");
    let listener = UnixListener::bind(&socket).expect("binds");
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            drop(stream);
        }
    });

    let error = start_at(
        &uniji_config::Instance::at(dir.path()),
        &Wanted {
            client: uniji_protocol::initialize::Implementation::new("test-client", "0"),
            adapters: Vec::new(),
            settings: Vec::new(),
        },
        request("hello?", dir.path().to_path_buf()),
    )
    .await
    .expect_err("no daemon answered, so nothing was started");
    assert!(
        format!("{error:#}").contains(&socket.display().to_string()),
        "the message names the socket it could not use; got {error:#}"
    );
}
