//! The `uniji run` round-trip, end to end over a real Unix socket.
//!
//! Every layer is real — CLI-level entry point, handshake, uniji-protocol, daemon,
//! ACP conductor chain — except the adapter subprocess, which is an in-process
//! stub agent. That is what makes a full round-trip checkable in CI without
//! `npx`, a network, or a subscription.

use crate::common;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow};
use futures::future::BoxFuture;
use tokio::sync::broadcast;

use uniji_cli::exit;
use uniji_cli::print::{self, Permissions, PrintRequest, Target};
use uniji_daemon::acp::run_agent_connection;
use uniji_daemon::adapter::{AdapterCtx, AdapterRunner};
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::session_file;
use uniji_daemon::testing::{
    CHUNKS, CancelLog, ElicitationLog, ElicitationShape, Gate, PermissionLog, agent_text,
    asking_stub_runner, cancellable_stub_runner, eliciting_stub_runner, named_failing_runner,
    relay_daemons, said, stub_agent, writing_main,
};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::StateUpdateNotification;

use common::{TestDaemon, start_daemon};

/// The plain stub: answers every prompt with [`CHUNKS`].
fn stub_runner() -> AdapterRunner {
    gated_runner(None, None)
}

/// A stub whose turn can be held open, and whose connection can be killed out
/// from under a live session — the two knobs the failure tests need, which no
/// single shared fixture carries.
fn gated_runner(prompt_gate: Option<Gate>, stop: Option<Gate>) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let prompt_gate = prompt_gate.clone();
        let stop = stop.clone();
        Box::pin(async move {
            let connection = run_agent_connection(
                ctx.name,
                ctx.generation,
                stub_agent("stub-session", prompt_gate),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            );
            let Some(stop) = stop else {
                return connection.await;
            };
            tokio::select! {
                result = connection => result,
                () = stop.wait() => Err(anyhow!("adapter process exited")),
            }
        }) as BoxFuture<'static, Result<()>>
    })
}

/// One print-mode run against `daemon`, returning what reached stdout.
async fn print(daemon: &TestDaemon, request: PrintRequest) -> Result<String> {
    let mut sink = Vec::new();
    print::run(&daemon.instance, &daemon.wanted, request, &mut sink).await?;
    Ok(String::from_utf8(sink).expect("utf-8"))
}

fn ask_in(prompt: &str, cwd: std::path::PathBuf) -> PrintRequest {
    PrintRequest {
        prompt: prompt.to_string(),
        target: Target::New {
            agent: None,
            cwd,
            unattended: false,
        },
        permissions: Permissions::Fail,
        timeout: None,
    }
}

fn ask(prompt: &str) -> PrintRequest {
    ask_in(prompt, std::env::temp_dir())
}

/// The whole point of the mode: prompt in, the agent's reply out, exit.
#[tokio::test]
async fn a_prompt_round_trips_and_prints_only_the_reply() {
    let daemon = start_daemon(stub_runner()).await;

    let printed = print(&daemon, ask("hello?")).await.expect("the turn ends");

    assert_eq!(
        printed,
        format!("{}\n", CHUNKS.concat()),
        "stdout carries the agent's text and a single terminating newline — \
         nothing about the prompt, the session, or the daemon"
    );
    assert_eq!(
        daemon.session_ids().await.len(),
        1,
        "a run with no session named mints exactly one"
    );
}

/// A waiting run sends the directory it was asked for, so the session does not
/// run wherever the daemon was started.
#[tokio::test]
async fn a_new_session_runs_in_the_directory_it_was_asked_for() {
    let daemon = start_daemon(stub_runner()).await;
    let dir = tempfile::tempdir().expect("temp dir");

    print(&daemon, ask_in("hello?", dir.path().to_path_buf()))
        .await
        .expect("the turn ends");

    let [session_id] = daemon.session_ids().await.try_into().expect("one session");
    let sessions = daemon.state.sessions.lock().await;
    assert_eq!(sessions[&session_id].cwd.as_deref(), Some(dir.path()));
}

/// An adapter that cannot start is reported rather than hung on, and the run
/// fails — a scripted caller has to be able to tell.
#[tokio::test]
async fn an_adapter_that_cannot_start_fails_the_run() {
    let daemon = start_daemon(named_failing_runner("node is not installed")).await;

    let error = print(&daemon, ask("hello?"))
        .await
        .expect_err("a run that never reached an agent must not report success");

    let message = format!("{error:#}");
    assert!(
        message.contains("node is not installed"),
        "the reason the adapter could not start has to survive to the caller; got {message}"
    );
    assert_eq!(exit::code_of(&error), 4, "{message}");
}

/// The adapter dying mid-turn is the other failure the exit code has to carry:
/// nothing ends the turn, so a run that only watched for the turn's end would
/// hang forever.
#[tokio::test]
async fn an_adapter_dying_mid_turn_fails_the_run() {
    let held = Gate::closed();
    let stop = Gate::closed();
    let daemon = start_daemon(gated_runner(Some(held), Some(stop.clone()))).await;

    let instance = daemon.instance.clone();
    let wanted = daemon.wanted.clone();
    let run = tokio::spawn(async move {
        let mut sink = Vec::new();
        print::run(&instance, &wanted, ask("hello?"), &mut sink).await
    });

    // Kill the adapter only once the prompt is actually in flight — the turn is
    // held open by `held`, which never opens, so there is no race with a reply.
    await_prompt(&mut daemon.events.resubscribe(), "hello?").await;
    stop.open();

    let error = run
        .await
        .expect("the run task does not panic")
        .expect_err("an adapter that went away is not a completed turn");

    let message = format!("{error:#}");
    assert_eq!(
        message, "the agent exited before the turn finished",
        "the run has to say what went wrong, in one wording whichever frame told it first"
    );
    assert_eq!(exit::code_of(&error), 4);
}

/// Waits until the daemon has recorded `text` against a session, which is the
/// point that prompt is provably in flight — it is the last thing `prompt`
/// does before handing the turn to the adapter.
///
/// Matched by text rather than by "any prompt": with two runs in flight, the
/// wrong one's entry would otherwise be read as this one's.
async fn await_prompt(events: &mut broadcast::Receiver<SequencedEvent>, text: &str) {
    let recorded = async {
        loop {
            if let Event::TranscriptEntry(params) = events
                .recv()
                .await
                .expect("the daemon keeps broadcasting")
                .event
                && said(&params.entry) == Some(("user_message", text.to_string()))
            {
                return;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(10), recorded)
        .await
        .expect("the prompt reaches the session");
}

/// The scripting case the flag exists for: a second run continues the first
/// conversation instead of minting a session beside it.
#[tokio::test]
async fn a_named_session_is_continued_rather_than_replaced() {
    let daemon = start_daemon(stub_runner()).await;

    print(&daemon, ask("first")).await.expect("the turn ends");
    let minted = daemon.session_ids().await;
    let [session_id] = minted.as_slice() else {
        panic!("the first run mints exactly one session, got {minted:?}");
    };

    let printed = print(
        &daemon,
        PrintRequest {
            prompt: "second".to_string(),
            target: Target::Continue(session_id.clone()),
            permissions: Permissions::Fail,
            timeout: None,
        },
    )
    .await
    .expect("the turn ends");

    assert_eq!(printed, format!("{}\n", CHUNKS.concat()));
    assert_eq!(
        daemon.session_ids().await,
        minted,
        "naming a session must continue it, not open a second one beside it"
    );

    // ...and the continued session holds both turns, which is what makes it a
    // conversation rather than two runs that happened to share an id.
    let sessions = daemon.state.sessions.lock().await;
    let transcript = sessions[session_id].transcript.lock().await;
    let prompts: Vec<String> = transcript
        .iter()
        .filter_map(|entry| match said(entry) {
            Some(("user_message", text)) => Some(text),
            _ => None,
        })
        .collect();
    assert_eq!(prompts, ["first", "second"]);
}

#[tokio::test]
async fn a_named_session_on_a_relayed_server_is_continued() {
    let remote = start_daemon(stub_runner()).await;
    print(&remote, ask("first")).await.expect("the turn ends");
    let [session_id] = remote.session_ids().await.try_into().expect("one session");
    let runner = cancellable_stub_runner("local", None, CancelLog::new());
    let hub = start_daemon(runner).await;
    let tokens = tempfile::tempdir().expect("temp dir");
    relay_daemons(
        &hub.state,
        &[("remote", None, Arc::clone(&remote.state))],
        &tokens.path().join("tokens.json"),
    );

    let printed = print(
        &hub,
        PrintRequest {
            prompt: "second".to_string(),
            target: Target::Continue(session_id),
            permissions: Permissions::Fail,
            timeout: None,
        },
    )
    .await
    .expect("the relayed session answers");

    assert_eq!(printed, format!("{}\n", CHUNKS.concat()));
    assert_eq!(hub.session_ids().await, Vec::<String>::new());
}

#[tokio::test]
async fn an_unknown_session_is_refused_rather_than_silently_minted() {
    let daemon = start_daemon(stub_runner()).await;

    let error = print(
        &daemon,
        PrintRequest {
            prompt: "hello?".to_string(),
            target: Target::Continue("no-such-session".to_string()),
            permissions: Permissions::Fail,
            timeout: None,
        },
    )
    .await
    .expect_err("a session that does not exist is not something to invent");

    let message = format!("{error:#}");
    assert!(
        message.contains("could not open that session"),
        "got {message}"
    );
    assert!(
        daemon.session_ids().await.is_empty(),
        "a refused run must not leave a session behind"
    );
}

/// Another session's traffic arrives on this run's own connection — the daemon
/// broadcasts every event to every promoted client — and must not reach its
/// stdout or end its turn.
///
/// The foreign events are injected into the daemon's bus rather than produced
/// by a second print-mode run: a stub's turn is dispatched on the adapter's one
/// ACP connection, so holding one turn open to overlap it with another blocks
/// the second session's creation behind it. Injecting is what makes the
/// overlap deterministic instead of a race the test would usually lose.
#[tokio::test]
async fn another_sessions_traffic_never_reaches_this_runs_output() {
    let held = Gate::closed();
    let daemon = start_daemon(gated_runner(Some(held.clone()), None)).await;
    let mut events = daemon.events.resubscribe();

    let run = spawn_run(&daemon, "ours");
    // Held at the agent, so the run is provably mid-turn and reading when the
    // foreign events land.
    await_prompt(&mut events, "ours").await;

    let elsewhere = Arc::new(uniji_daemon::session_file::Transcript::held(Vec::new()));
    let foreign = session_file::record_entry(
        &daemon.state,
        "some-other-session",
        &elsewhere,
        agent_text("not ours"),
    )
    .await;
    session_file::append_entry(
        &daemon.state,
        "some-other-session",
        &elsewhere,
        foreign,
        uniji_daemon::pre_acp::text_chunk(" either"),
    )
    .await;
    // The dangerous one: a foreign turn ending would end this run early, and it
    // would exit 0 having printed a partial reply.
    daemon
        .state
        .publish(Event::StateUpdate(StateUpdateNotification::turn_ended(
            "some-other-session".to_string(),
            "end_turn".to_string(),
            None,
        )));

    held.open();

    let printed = run
        .await
        .expect("the run task does not panic")
        .expect("the turn ends");

    assert_eq!(
        printed,
        format!("{}\n", CHUNKS.concat()),
        "only this session's reply, and all of it — a foreign turn must neither \
         be printed nor cut ours short"
    );
}

#[tokio::test]
async fn a_question_is_cancelled_and_the_turn_ends() {
    for permissions in [Permissions::Fail, Permissions::AllowAll] {
        question_is_cancelled(permissions).await;
    }
}

async fn question_is_cancelled(permissions: Permissions) {
    let asked = ElicitationLog::new();
    let daemon = start_daemon(eliciting_stub_runner(
        "stub-session",
        asked.clone(),
        ElicitationShape::Claude,
        Duration::ZERO,
    ))
    .await;

    let printed = tokio::time::timeout(
        Duration::from_secs(10),
        print(
            &daemon,
            PrintRequest {
                permissions,
                ..ask("ask me something")
            },
        ),
    )
    .await
    .expect("a cancelled elicitation does not leave the turn waiting")
    .expect("the turn ends");

    assert!(printed.contains("answered:"), "got {printed}");
    let [response] = asked
        .responses()
        .try_into()
        .expect("one elicitation, one answer");
    assert!(
        format!("{response:?}").to_lowercase().contains("cancel"),
        "the agent is told the user skipped, got {response:?}"
    );
}

#[tokio::test]
async fn a_permission_request_cancels_the_turn_and_fails_the_run() {
    let asked = PermissionLog::new();
    let daemon = start_daemon(asking_stub_runner(
        "stub-session",
        asked.clone(),
        writing_main(),
    ))
    .await;

    let error = tokio::time::timeout(Duration::from_secs(10), print(&daemon, ask("write it")))
        .await
        .expect("the run does not wait on the permission")
        .expect_err("a permission nobody answers fails the run");

    assert_eq!(exit::code_of(&error), 6, "{error:#}");
    assert_eq!(
        format!("{error:#}"),
        "Write src/main.rs needs permission; the turn was cancelled"
    );
    assert!(
        asked.selected().is_empty(),
        "nothing is answered on the person's behalf, got {:?}",
        asked.outcomes()
    );
}

#[tokio::test]
async fn a_turn_past_its_timeout_is_cancelled_and_times_the_run_out() {
    let cancels = CancelLog::new();
    let daemon = start_daemon(cancellable_stub_runner(
        "stub-session",
        Some(Gate::closed()),
        cancels.clone(),
    ))
    .await;
    let limit = Duration::from_secs(60);

    let run = spawn_request(
        &daemon,
        PrintRequest {
            timeout: Some(limit),
            ..ask("never ends")
        },
    );
    tokio::time::timeout(Duration::from_secs(20), cancels.holding())
        .await
        .expect("the turn is under way");
    tokio::time::pause();
    tokio::time::advance(limit).await;
    tokio::time::resume();

    let error = tokio::time::timeout(Duration::from_secs(10), run)
        .await
        .expect("the run stops at its timeout")
        .expect("the run task joins")
        .expect_err("a turn past its timeout fails the run");

    assert_eq!(exit::code_of(&error), 8, "{error:#}");
    assert_eq!(format!("{error:#}"), "timed out; the turn was cancelled");
    assert_eq!(
        cancels.cancelled(1).await.len(),
        1,
        "the turn was cancelled"
    );
}

/// Two turns on one session would share one reply stream with no turn
/// identity to tell them apart.
#[tokio::test]
async fn a_session_with_a_turn_in_flight_is_refused() {
    let held = Gate::closed();
    let daemon = start_daemon(gated_runner(Some(held.clone()), None)).await;
    let mut events = daemon.events.resubscribe();

    let first = spawn_run(&daemon, "first");
    await_prompt(&mut events, "first").await;
    let [session_id] = daemon.session_ids().await.try_into().expect("one session");

    let error = print(
        &daemon,
        PrintRequest {
            prompt: "second".to_string(),
            target: Target::Continue(session_id.clone()),
            permissions: Permissions::Fail,
            timeout: None,
        },
    )
    .await
    .expect_err("a busy session is refused");
    assert_eq!(exit::code_of(&error), 7, "{error:#}");

    held.open();
    first
        .await
        .expect("the first run does not panic")
        .expect("the first turn ends");
    let sessions = daemon.state.sessions.lock().await;
    let transcript = sessions[&session_id].transcript.lock().await;
    assert!(
        !transcript
            .iter()
            .any(|entry| said(entry) == Some(("user_message", "second".to_string()))),
        "the refused prompt never reached the session"
    );
}

/// A print-mode run on its own task, so a second one can start while this one is
/// still mid-turn.
fn spawn_run(daemon: &TestDaemon, prompt: &str) -> tokio::task::JoinHandle<Result<String>> {
    spawn_request(daemon, ask(prompt))
}

fn spawn_request(
    daemon: &TestDaemon,
    request: PrintRequest,
) -> tokio::task::JoinHandle<Result<String>> {
    let instance = daemon.instance.clone();
    let wanted = daemon.wanted.clone();
    tokio::spawn(async move {
        let mut sink = Vec::new();
        print::run(&instance, &wanted, request, &mut sink).await?;
        Ok(String::from_utf8(sink).expect("utf-8"))
    })
}
