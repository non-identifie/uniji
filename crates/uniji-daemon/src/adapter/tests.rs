use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::broadcast;

use serde_json::Value;
use uniji_protocol::{
    RpcError,
    event::Event,
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        ListSessionsResponse, NewSessionRequest, NewSessionResponse, OpenSessionRequest,
        OpenSessionResponse, SessionInfo, SessionState,
    },
};

use super::*;
use crate::acp::run_agent_connection;
use crate::ipc::handle_request;
use crate::proxy::{Direction, TraceLog};
use crate::testing::{
    CHUNKS, Gate, NewSessionLog, dies_once_runner, failing_runner, harness, logging_stub_runner,
    named_failing_runner, plain_stub_runner, stoppable_runner, stub_runner,
};

#[tokio::test]
async fn an_adopted_connection_keeps_its_generation_and_later_spawns_advance_past_it() {
    let (state, _events) = harness(vec![("stub".to_string(), stub(TraceLog::new(), counter()))]);
    let (end_tx, end_rx) = tokio::sync::oneshot::channel::<()>();
    let held = vec!["a".to_string()];
    adopt(&state, "stub", 7, held, move |ctx: AdapterCtx| {
        Box::pin(async move {
            tokio::select! {
                ended = run_agent_connection(
                    ctx.name,
                    ctx.generation,
                    crate::testing::stub_agent("adopted", None),
                    TraceLog::new(),
                    ctx.cmd_rx,
                    ctx.state,
                    ctx.ready,
                ) => ended,
                _ = end_rx => Ok(()),
            }
        }) as BoxFuture<'static, Result<()>>
    })
    .await
    .expect("the adopted connection comes up");

    assert!(state.adapters.take_held("stub", 7, "a"));
    assert!(!state.adapters.take_held("stub", 7, "b"));
    assert!(running_sender(&state, "stub").await.is_some());
    let on_adopted = created(new_session(&state, Some("stub")).await);
    assert!(on_adopted.starts_with("stub:7:"), "{on_adopted}");

    let _ = end_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), async {
        while running_sender(&state, "stub").await.is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the ended connection is cleared");
    assert!(!state.adapters.take_held("stub", 7, "a"));
    let respawned = created(new_session(&state, Some("stub")).await);
    assert!(respawned.starts_with("stub:8:"), "{respawned}");
}

/// After a re-attached session's first bind, a close may have reached the
/// adapter, so any later bind asks the adapter rather than assuming.
#[tokio::test]
async fn a_held_session_attaches_only_once() {
    let (state, _events) = harness(vec![("stub".to_string(), stub(TraceLog::new(), counter()))]);
    adopt(
        &state,
        "stub",
        3,
        vec!["a".to_string()],
        |ctx: AdapterCtx| {
            Box::pin(run_agent_connection(
                ctx.name,
                ctx.generation,
                crate::testing::stub_agent("adopted", None),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )) as BoxFuture<'static, Result<()>>
        },
    )
    .await
    .expect("the adopted connection comes up");

    assert!(state.adapters.take_held("stub", 3, "a"));
    assert!(!state.adapters.take_held("stub", 3, "a"));
}

#[tokio::test]
async fn adopting_an_undeclared_adapter_is_refused() {
    let (state, _events) = harness(vec![("stub".to_string(), stub(TraceLog::new(), counter()))]);
    let refused = adopt(&state, "ghost", 2, Vec::new(), |_ctx: AdapterCtx| {
        Box::pin(async { Ok(()) }) as BoxFuture<'static, Result<()>>
    })
    .await;
    assert!(
        matches!(refused, Err(AdapterError::Unknown { ref name, .. }) if name == "ghost"),
        "{refused:?}"
    );
}

fn silent(ctx: AdapterCtx) -> BoxFuture<'static, Result<()>> {
    Box::pin(async move {
        let _unanswered = ctx.ready;
        std::future::pending().await
    })
}

#[tokio::test(start_paused = true)]
async fn an_adopted_connection_that_never_initializes_leaves_its_slot() {
    let (state, _events) = harness(vec![("stub".to_string(), stub(TraceLog::new(), counter()))]);
    let refused = tokio::time::timeout(
        Duration::from_secs(60),
        adopt(&state, "stub", 4, vec!["a".to_string()], silent),
    )
    .await
    .expect("the adoption gives up on its own");
    assert!(
        matches!(refused, Err(AdapterError::BringUp { ref message, .. }) if message.contains("initialize")),
        "{refused:?}"
    );
    assert!(running_sender(&state, "stub").await.is_none());
    assert!(!state.adapters.take_held("stub", 4, "a"));
    let fresh = created(new_session(&state, Some("stub")).await);
    assert!(fresh.starts_with("stub:5:"), "{fresh}");
}

#[tokio::test(start_paused = true)]
async fn a_first_start_is_waited_on_however_long_it_takes() {
    let (state, _events) = harness(vec![("stub".to_string(), Arc::new(silent))]);
    let started =
        tokio::time::timeout(Duration::from_secs(3600), adapter_sender(&state, None)).await;
    assert!(started.is_err(), "an hour in, the start is still waited on");
}

fn never_runner() -> AdapterRunner {
    Arc::new(|_ctx: AdapterCtx| Box::pin(async { Ok(()) }) as BoxFuture<'static, Result<()>>)
}

fn counter() -> Arc<AtomicUsize> {
    Arc::new(AtomicUsize::new(0))
}

/// A stub adapter that mints `stub-session-N` ids — deliberately the same
/// prefix for every adapter, so any two adapters collide on ACP session
/// ids unless the daemon namespaces its own.
fn stub(trace: TraceLog, spawns: Arc<AtomicUsize>) -> AdapterRunner {
    stub_runner("stub-session", None, trace, spawns)
}

/// The verbs return an encoded JSON-RPC result now, so these helpers
/// decode it back into the typed shape the assertions below read.
type Verb = Result<Value, RpcError>;

async fn new_session(state: &Arc<SharedState>, adapter: Option<&str>) -> Verb {
    handle_request(
        ClientRequest::NewSession(
            NewSessionRequest {
                cwd: None,
                config_options: Vec::new(),
                ..NewSessionRequest::default()
            }
            .with_adapter(adapter.map(str::to_string)),
        ),
        state,
    )
    .await
}

fn created(response: Verb) -> String {
    match response {
        Ok(result) => serde_json::from_value::<NewSessionResponse>(result)
            .expect("a created session")
            .session_id
            .to_string(),
        Err(error) => panic!("expected a created session, got {error:?}"),
    }
}

async fn session_list(state: &Arc<SharedState>) -> Vec<SessionInfo> {
    match handle_request(
        ClientRequest::ListSessions(uniji_protocol::session::ListSessionsRequest::default()),
        state,
    )
    .await
    {
        Ok(result) => {
            serde_json::from_value::<ListSessionsResponse>(result)
                .expect("a session list")
                .sessions
        }
        Err(error) => panic!("expected a session list, got {error:?}"),
    }
}

async fn opened(state: &Arc<SharedState>, session_id: &str) -> OpenSessionResponse {
    match handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    {
        Ok(result) => {
            serde_json::from_value::<OpenSessionResponse>(result).expect("an opened session")
        }
        Err(error) => panic!("expected an opened session, got {error:?}"),
    }
}

async fn prompt(state: &Arc<SharedState>, session_id: &str) -> Verb {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            "ping".to_string(),
        )),
        state,
    )
    .await
}

/// Waits up to `within` for `session_id`'s turn to end. Returns false on
/// timeout, which is how "this turn is still in flight" is asserted.
async fn turn_end(
    events: &mut broadcast::Receiver<SequencedEvent>,
    session_id: &str,
    within: Duration,
) -> bool {
    ended_turn(events, session_id, within).await.is_some()
}

async fn ended_turn(
    events: &mut broadcast::Receiver<SequencedEvent>,
    session_id: &str,
    within: Duration,
) -> Option<uniji_protocol::prompt::StateUpdateNotification> {
    tokio::time::timeout(within, async {
        loop {
            match events.recv().await {
                Ok(SequencedEvent { event, .. })
                    if event
                        .turn_end()
                        .is_some_and(|ended| ended.session_id == session_id) =>
                {
                    return event.turn_end().cloned();
                }
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    })
    .await
    .ok()
    .flatten()
}

/// The status is derived from live turn state; the gate holds the turn open so the middle
/// reading cannot be a lucky sample.
#[tokio::test]
async fn the_session_list_reports_a_turn_as_running_and_idle_once_it_ends() {
    let gate = Gate::closed();
    let (state, mut events) = harness(vec![(
        "stub".to_string(),
        plain_stub_runner("stub-session", Some(gate.clone())),
    )]);

    let session = created(new_session(&state, None).await);
    assert_eq!(
        *session_list(&state).await[0].status(),
        SessionState::Idle,
        "a session nothing has prompted is not working"
    );

    assert!(prompt(&state, &session).await.is_ok());
    assert_eq!(
        *session_list(&state).await[0].status(),
        SessionState::Running,
        "a session with a turn in flight reports working"
    );

    gate.open();
    assert!(turn_end(&mut events, &session, Duration::from_secs(10)).await);
    // The count drops just after the turn end is broadcast; this read holds only because
    // reaching the session list awaits, so it pins the derivation, not the ordering.
    assert_eq!(
        *session_list(&state).await[0].status(),
        SessionState::Idle,
        "a session whose turn has ended is idle again"
    );
}

/// The separator has to stay unambiguous, or
/// `<adapter>:<generation>:<acp id>` is not injective: `("a:b", "c")` and
/// `("a", "b:c")` would name one session. The configuration parser guards
/// this for declarations; the registry guards it for callers that never
/// went through one.
#[test]
fn registry_rejects_a_name_carrying_the_id_separator() {
    assert!(AdapterRegistry::new(vec![("a:b".to_string(), never_runner())]).is_err());
}

#[test]
fn registry_rejects_duplicate_names() {
    let entries = vec![
        ("claude".to_string(), never_runner()),
        ("claude".to_string(), never_runner()),
    ];
    assert!(AdapterRegistry::new(entries).is_err());
}

/// The rules a client applies before deciding a daemon is stale are the
/// daemon's own, so the two must agree on every configuration: anything
/// `resolve_adapters` accepts has to build a registry, and anything it
/// refuses must be one the registry would have refused too. A client that
/// is more permissive here shuts down a healthy daemon for a replacement
/// that then cannot start.
#[test]
fn the_registry_accepts_exactly_what_the_shared_resolver_accepts() {
    let accepted = [
        vec![],
        vec!["claude=a".to_string(), "codex=b".to_string()],
        vec!["  claude  =  a  ".to_string()],
    ];
    for declared in accepted {
        let adapters =
            uniji_config::resolve_adapters_with(&uniji_config::UserConfig::default(), &declared)
                .expect("the resolver accepts");
        let entries = adapters
            .iter()
            .map(|adapter| (adapter.name.clone(), never_runner()))
            .collect();
        assert!(
            AdapterRegistry::new(entries).is_ok(),
            "the daemon must be able to run {declared:?}"
        );
    }

    let refused = [
        vec!["a:b=cmd".to_string()],
        vec!["claude=one".to_string(), "claude=two".to_string()],
        vec!["no-separator".to_string()],
        vec!["claude=".to_string()],
    ];
    for declared in refused {
        assert!(
            uniji_config::resolve_adapters_with(&uniji_config::UserConfig::default(), &declared)
                .is_err(),
            "the resolver must refuse {declared:?} — the daemon does"
        );
    }
}

#[tokio::test]
async fn an_empty_registry_builds_and_has_no_default() {
    let registry = AdapterRegistry::new(Vec::new()).expect("builds");
    assert_eq!(registry.default_name(), None);

    let (state, _events) = harness(Vec::new());
    let err = adapter_sender(&state, None)
        .await
        .expect_err("none declared");
    assert!(matches!(err, AdapterError::NoneDeclared));
    assert_eq!(err.to_string(), uniji_config::NO_ADAPTER_HINT);
}

#[test]
fn the_first_declared_adapter_is_the_default() {
    let registry = AdapterRegistry::new(vec![
        ("claude".to_string(), never_runner()),
        ("codex".to_string(), never_runner()),
    ])
    .expect("builds");

    assert_eq!(registry.default_name().as_deref(), Some("claude"));
    assert_eq!(registry.names(), ["claude", "codex"]);
}

/// Declaring adapters must be free. Three declared, one used: exactly one
/// runner ever ran.
#[tokio::test]
async fn adapters_spawn_lazily_on_first_use() {
    let (claude, codex, gemini) = (counter(), counter(), counter());
    let (state, _events) = harness(vec![
        ("claude".to_string(), stub(TraceLog::new(), claude.clone())),
        ("codex".to_string(), stub(TraceLog::new(), codex.clone())),
        ("gemini".to_string(), stub(TraceLog::new(), gemini.clone())),
    ]);

    assert_eq!(claude.load(Ordering::SeqCst), 0);
    assert!(!state.adapters.is_running("claude").await);
    assert!(!state.adapters.is_running("codex").await);

    created(new_session(&state, Some("codex")).await);

    assert_eq!(codex.load(Ordering::SeqCst), 1, "the used adapter ran");
    assert_eq!(
        (claude.load(Ordering::SeqCst), gemini.load(Ordering::SeqCst)),
        (0, 0),
        "declaring an adapter must not cost a subprocess"
    );
    assert!(state.adapters.is_running("codex").await);
    assert!(!state.adapters.is_running("claude").await);
}

/// Routing a session to the wrong vendor is worse than refusing it, so an
/// unknown name is an error — never a panic, never the default adapter.
#[tokio::test]
async fn an_unknown_adapter_name_is_an_error_not_a_fallback() {
    let spawns = counter();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        stub(TraceLog::new(), spawns.clone()),
    )]);

    let response = new_session(&state, Some("codex")).await;

    let Err(error) = response else {
        panic!("expected an error for an undeclared adapter, got {response:?}");
    };
    let message = error.message;
    assert_eq!(
        message,
        "no agent named codex is configured; this daemon declares: claude. Run `uniji config check`, or check the agents the daemon was started with"
    );
    assert_eq!(
        spawns.load(Ordering::SeqCst),
        0,
        "a bad name must not fall back to the default adapter"
    );
    assert_eq!(
        session_list(&state).await,
        [] as [uniji_protocol::session::SessionInfo; 0]
    );
}

#[tokio::test]
async fn a_session_naming_no_adapter_goes_to_the_default() {
    let (first, second) = (counter(), counter());
    let (state, _events) = harness(vec![
        ("claude".to_string(), stub(TraceLog::new(), first.clone())),
        ("codex".to_string(), stub(TraceLog::new(), second.clone())),
    ]);

    created(new_session(&state, None).await);

    let sessions = session_list(&state).await;
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].uniji.adapter, "claude");
    assert_eq!(second.load(Ordering::SeqCst), 0);
}

/// The headline criterion: two sessions on two adapters, both live, both
/// in the session list, and a turn in flight on one does not block a prompt to
/// the other.
/// `claude`'s turn is held open while `codex` completes one, so serialised turns deadlock.
#[tokio::test]
async fn two_adapters_run_sessions_simultaneously() {
    let gate = Gate::closed();
    let (state, _events) = harness(vec![
        (
            "claude".to_string(),
            plain_stub_runner("stub-session", Some(gate.clone())),
        ),
        ("codex".to_string(), stub(TraceLog::new(), counter())),
    ]);

    let claude_session = created(new_session(&state, Some("claude")).await);
    let codex_session = created(new_session(&state, Some("codex")).await);

    // Both adapters mint `stub-session-1`; the daemon's ids must still differ.
    assert_ne!(
        claude_session, codex_session,
        "adapter-colliding ACP session ids must not collapse into one session row"
    );

    let sessions = session_list(&state).await;
    let mut named: Vec<(String, String)> = sessions
        .iter()
        .map(|session| (session.id.clone(), session.uniji.adapter.clone()))
        .collect();
    named.sort();
    assert_eq!(
        named,
        vec![
            (claude_session.clone(), "claude".to_string()),
            (codex_session.clone(), "codex".to_string()),
        ],
        "the session list answers which agent each session is on"
    );

    let mut claude_events = state.events_tx.subscribe();
    let mut codex_events = state.events_tx.subscribe();

    assert!(prompt(&state, &claude_session).await.is_ok());
    assert!(prompt(&state, &codex_session).await.is_ok());

    // codex streams back and finishes while claude's turn is still held.
    assert!(
        turn_end(&mut codex_events, &codex_session, Duration::from_secs(10)).await,
        "codex's turn should complete even though claude's is in flight"
    );
    assert!(
        !turn_end(
            &mut claude_events,
            &claude_session,
            Duration::from_millis(200)
        )
        .await,
        "claude's turn was supposed to still be held open by the gate"
    );

    gate.open();
    assert!(
        turn_end(&mut claude_events, &claude_session, Duration::from_secs(10)).await,
        "claude's turn should complete once released"
    );

    // Both transcripts carry their adapter's streamed reply, coalesced.
    for session_id in [&claude_session, &codex_session] {
        let sessions = state.sessions.lock().await;
        let entry = sessions.get(session_id).expect("session is live");
        let transcript = entry.transcript.lock().await;
        let agent_text: String = transcript
            .iter()
            .filter_map(crate::testing::said)
            .filter(|(kind, _)| *kind == "agent_message")
            .map(|(_, text)| text)
            .collect();
        assert_eq!(agent_text, CHUNKS.concat(), "for session {session_id}");
    }
}

/// The proxy chain is the boundary a proxy extends, so it must wrap every adapter
/// rather than only the first one connected.
#[tokio::test]
async fn each_adapter_gets_its_own_conductor_chain() {
    let (claude_trace, codex_trace) = (TraceLog::new(), TraceLog::new());
    let (state, _events) = harness(vec![
        ("claude".to_string(), stub(claude_trace.clone(), counter())),
        ("codex".to_string(), stub(codex_trace.clone(), counter())),
    ]);

    let claude_session = created(new_session(&state, Some("claude")).await);
    created(new_session(&state, Some("codex")).await);

    let mut events = state.events_tx.subscribe();
    assert!(prompt(&state, &claude_session).await.is_ok());
    assert!(turn_end(&mut events, &claude_session, Duration::from_secs(10)).await);

    let claude_downstream = claude_trace.methods(Direction::Downstream);
    let codex_downstream = codex_trace.methods(Direction::Downstream);

    assert!(
        claude_downstream.iter().any(|m| m == "session/prompt"),
        "claude's own chain should have seen its prompt; saw {claude_downstream:?}"
    );
    assert!(
        codex_downstream.iter().any(|m| m == "session/new"),
        "codex's chain should be wired too, not just claude's; saw {codex_downstream:?}"
    );
    assert!(
        !codex_downstream.iter().any(|m| m == "session/prompt"),
        "codex's chain must not see claude's traffic; saw {codex_downstream:?}"
    );
    assert!(
        !claude_trace.methods(Direction::Upstream).is_empty(),
        "claude's chain should observe both directions"
    );
}

/// Losing one adapter must not take the daemon — or the other adapter's
/// sessions — down with it.
#[tokio::test]
async fn an_adapter_exiting_errors_only_its_own_sessions() {
    let stop = Gate::closed();
    let (state, _events) = harness(vec![
        (
            "flaky".to_string(),
            stoppable_runner("stub-session", None, stop.clone()),
        ),
        ("steady".to_string(), stub(TraceLog::new(), counter())),
    ]);

    let flaky_session = created(new_session(&state, Some("flaky")).await);
    let steady_session = created(new_session(&state, Some("steady")).await);

    let mut events = state.events_tx.subscribe();
    stop.open();

    // The exit is reported to clients, not swallowed.
    let reported = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match events.recv().await {
                Ok(SequencedEvent {
                    event: Event::SessionChanged(changed),
                    ..
                }) if changed.session.id == flaky_session
                    && *changed.session.status() == SessionState::Lost =>
                {
                    return changed.session.uniji.last_error;
                }
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    })
    .await
    .expect("the adapter's exit should be reported");
    assert!(
        reported.is_some_and(|message| message.contains("flaky")),
        "the error should name the adapter that died"
    );

    let sessions = session_list(&state).await;
    let flaky = sessions
        .iter()
        .find(|session| session.id == flaky_session)
        .expect("the dead adapter's session stays in the session list");
    let steady = sessions
        .iter()
        .find(|session| session.id == steady_session)
        .expect("the other adapter's session is untouched");
    assert_eq!(
        *flaky.status(),
        SessionState::Lost,
        "the dead adapter's session reads lost"
    );
    assert_ne!(
        *steady.status(),
        SessionState::Lost,
        "the live adapter's session is not"
    );

    // And the surviving adapter still runs a full turn.
    let mut steady_events = state.events_tx.subscribe();
    assert!(prompt(&state, &steady_session).await.is_ok());
    assert!(
        turn_end(&mut steady_events, &steady_session, Duration::from_secs(10)).await,
        "the surviving adapter should still complete turns"
    );
}

#[tokio::test]
async fn an_adapter_exiting_after_its_answer_ends_no_turn() {
    let stop = Gate::closed();
    let (state, mut events) = harness(vec![(
        "flaky".to_string(),
        stoppable_runner("stub-session", None, stop.clone()),
    )]);
    let session = created(new_session(&state, Some("flaky")).await);
    state.fixtures.turn_end.arm();
    assert!(prompt(&state, &session).await.is_ok());
    tokio::time::timeout(Duration::from_secs(10), async {
        while !state.fixtures.turn_end.reached() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the answer arrives");

    stop.open();

    tokio::time::timeout(Duration::from_secs(10), async {
        while let Ok(SequencedEvent { event, .. }) = events.recv().await {
            if matches!(&event, Event::SessionChanged(changed)
                if *changed.session.status() == SessionState::Lost)
            {
                return;
            }
        }
    })
    .await
    .expect("the exit is announced");
    tokio::time::sleep(Duration::from_millis(100)).await;
    let recorded = opened(&state, &session).await.transcript;
    assert!(
        !recorded.iter().any(|entry| matches!(
            entry.body,
            uniji_protocol::entry::EntryBody::Error(_)
                | uniji_protocol::entry::EntryBody::TurnEnd(_)
        )),
        "{recorded:?}"
    );
}

#[tokio::test]
async fn a_session_bound_to_a_connection_that_just_ended_reads_lost() {
    let (state, _events) = harness(vec![("late".to_string(), stub(TraceLog::new(), counter()))]);
    let _ending = state.adapters.hold("late", 1);
    state.adapters.record_ended(
        "late",
        1,
        Ended {
            headline: "adapter \"late\" exited with code 1".to_string(),
            stderr: Some("boom".to_string()),
        },
    );

    let session = created(new_session(&state, Some("late")).await);

    let row = session_list(&state)
        .await
        .into_iter()
        .find(|row| row.id == session)
        .expect("listed");
    assert_eq!(*row.status(), SessionState::Lost);
    assert_eq!(
        row.uniji.last_error.as_deref(),
        Some("adapter \"late\" exited with code 1\nboom")
    );
}

#[tokio::test]
async fn a_bind_finishing_after_its_connection_ended_reads_lost_and_is_then_forgotten() {
    let stop = Gate::closed();
    let (state, _events) = harness(vec![(
        "late".to_string(),
        stoppable_runner("stub-session", None, stop.clone()),
    )]);
    state.fixtures.bind.arm();
    let binding = tokio::spawn({
        let state = state.clone();
        async move { new_session(&state, Some("late")).await }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !state.fixtures.bind.reached() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the agent answers the bind");

    stop.open();
    tokio::time::timeout(Duration::from_secs(5), async {
        while state.adapters.is_running("late").await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the connection ends and is cleared");
    assert_eq!(
        state.adapters.generations_kept(),
        1,
        "the unfinished bind keeps how its connection ended"
    );

    state.fixtures.bind.release();
    let session = created(binding.await.expect("the bind finishes"));
    let row = session_list(&state)
        .await
        .into_iter()
        .find(|row| row.id == session)
        .expect("listed");
    assert_eq!(*row.status(), SessionState::Lost);
    assert!(row.uniji.last_error.is_some(), "{row:?}");
    tokio::time::timeout(Duration::from_secs(5), async {
        while state.adapters.generations_kept() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the finished bind lets the record go");
}

#[tokio::test]
async fn ended_connections_leave_nothing_kept_once_their_sessions_are_told() {
    let exits = Arc::new(tokio::sync::Notify::new());
    let runner: AdapterRunner = {
        let exits = exits.clone();
        Arc::new(move |ctx: AdapterCtx| {
            let exits = exits.clone();
            Box::pin(async move {
                tokio::select! {
                    ended = run_agent_connection(
                        ctx.name,
                        ctx.generation,
                        crate::testing::stub_agent("brief", None),
                        TraceLog::new(),
                        ctx.cmd_rx,
                        ctx.state,
                        ctx.ready,
                    ) => ended,
                    () = exits.notified() => Err(anyhow!("adapter process exited")),
                }
            }) as BoxFuture<'static, Result<()>>
        })
    };
    let (state, _events) = harness(vec![("brief".to_string(), runner)]);

    for _ in 0..4 {
        let session = created(new_session(&state, Some("brief")).await);
        exits.notify_one();
        tokio::time::timeout(Duration::from_secs(5), async {
            while opened(&state, &session).await.state != SessionState::Lost
                || state.adapters.is_running("brief").await
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("each connection ends and is cleared");
    }

    tokio::time::timeout(Duration::from_secs(5), async {
        while state.adapters.generations_kept() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "{} ended connections are still kept",
            state.adapters.generations_kept()
        )
    });
}

/// An adapter dying with a turn in flight must **close that turn on the
/// wire**, not only report the session errored.
/// The stub parks on `hold` before streaming, so the adapter dies with the turn outstanding.
#[tokio::test]
async fn an_adapter_dying_mid_turn_ends_the_turn_on_the_wire() {
    let hold = Gate::closed();
    let stop = Gate::closed();
    let (state, _events) = harness(vec![(
        "flaky".to_string(),
        stoppable_runner("stub-session", Some(hold.clone()), stop.clone()),
    )]);

    let session = created(new_session(&state, Some("flaky")).await);

    let mut events = state.events_tx.subscribe();
    assert!(prompt(&state, &session).await.is_ok());
    assert_eq!(
        session_list(&state)
            .await
            .iter()
            .find(|summary| summary.id == session)
            .map(|summary| summary.status().clone()),
        Some(SessionState::Running),
        "the turn should be outstanding before the adapter dies"
    );

    stop.open();

    let ended = ended_turn(&mut events, &session, Duration::from_secs(10))
        .await
        .expect("an adapter dying mid-turn should close the turn, not strand it");
    assert_eq!(
        ended.stop_reason.as_deref(),
        Some(uniji_protocol::prompt::STOP_ERROR)
    );
    assert_eq!(
        ended.error.map(|error| error.code),
        Some(uniji_protocol::error_code::AGENT_UNAVAILABLE)
    );
    assert_eq!(opened(&state, &session).await.state, SessionState::Lost);
    // The turn count has to fall with it, which `Lost` hides: a raised count
    // would read as a running turn once the session is bound again.
    assert!(
        !state.sessions.lock().await[&session]
            .turn
            .as_ref()
            .is_some_and(crate::state::TurnControl::is_running),
        "a session whose adapter died should count no running turn"
    );
    assert!(
        session_list(&state)
            .await
            .iter()
            .find(|summary| summary.id == session)
            .is_some_and(|summary| summary.uniji.unread_since.is_some()),
        "a turn the adapter's death ended is unread like any other"
    );
    let recorded = opened(&state, &session).await.transcript;
    let [.., failure, end] = recorded.as_slice() else {
        panic!("a failure and an end, got {recorded:?}");
    };
    assert!(
        matches!(
            &failure.body,
            uniji_protocol::entry::EntryBody::Error(error)
                if error.code == Some(uniji_protocol::error_code::AGENT_UNAVAILABLE.to_string())
        ),
        "the code outlives the state update, for a reader that opens the session later"
    );
    assert!(matches!(
        &end.body,
        uniji_protocol::entry::EntryBody::TurnEnd(_)
    ));
}

#[tokio::test]
async fn prompts_queued_behind_a_dead_adapters_turn_are_answered_request_cancelled() {
    let hold = Gate::closed();
    let stop = Gate::closed();
    let (state, _events) = harness(vec![(
        "flaky".to_string(),
        stoppable_runner("stub-session", Some(hold.clone()), stop.clone()),
    )]);
    let session = created(new_session(&state, Some("flaky")).await);
    let mut events = state.events_tx.subscribe();
    assert!(prompt(&state, &session).await.is_ok());
    let queued: Vec<_> = (0..2)
        .map(|_| {
            let (state, session) = (state.clone(), session.clone());
            tokio::spawn(async move { prompt(&state, &session).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(50)).await;

    stop.open();

    ended_turn(&mut events, &session, Duration::from_secs(10))
        .await
        .expect("the running turn ends");
    for answer in queued {
        let answer = tokio::time::timeout(Duration::from_secs(5), answer)
            .await
            .expect("a prompt queued behind a dead adapter's turn is answered")
            .expect("joins");
        assert_eq!(
            answer.expect_err("it never ran").code,
            uniji_protocol::error_code::REQUEST_CANCELLED
        );
    }
    let users = opened(&state, &session)
        .await
        .transcript
        .iter()
        .filter(|entry| matches!(entry.body, uniji_protocol::entry::EntryBody::UserMessage(_)))
        .count();
    assert_eq!(users, 1, "the queued prompts are not recorded");
}

/// An adapter that died and came back must not have the replacement's
/// sessions marked dead by the old connection's cleanup — the failure is
/// keyed on the connection generation, not just the adapter name.
#[tokio::test]
async fn a_replacement_connection_survives_the_old_ones_cleanup() {
    let stop = Gate::closed();
    let (state, _events) = harness(vec![(
        "flaky".to_string(),
        dies_once_runner("stub-session", stop.clone()),
    )]);

    let first = created(new_session(&state, Some("flaky")).await);

    let mut events = state.events_tx.subscribe();
    stop.open();
    assert!(
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match events.recv().await {
                    Ok(SequencedEvent {
                        event: Event::SessionChanged(changed),
                        ..
                    }) if changed.session.id == first
                        && *changed.session.status() == SessionState::Lost =>
                    {
                        return true;
                    }
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => return false,
                }
            }
        })
        .await
        .unwrap_or(false),
        "the first connection's session should be marked errored"
    );

    // A fresh session respawns the adapter on a new generation.
    let second = created(new_session(&state, Some("flaky")).await);
    assert_ne!(first, second);

    let sessions = session_list(&state).await;
    let second_summary = sessions
        .iter()
        .find(|session| session.id == second)
        .expect("the replacement's session is in the session list");
    assert_ne!(
        *second_summary.status(),
        SessionState::Lost,
        "the replacement connection's session must not inherit the old one's failure"
    );

    // And it actually works.
    let mut second_events = state.events_tx.subscribe();
    assert!(prompt(&state, &second).await.is_ok());
    assert!(
        turn_end(&mut second_events, &second, Duration::from_secs(10)).await,
        "the respawned adapter should complete turns"
    );
}

fn start_under(key: &str) -> ClientRequest {
    let key = uniji_protocol::prompt::IdempotencyKey::new(key).expect("a key");
    ClientRequest::NewSession(NewSessionRequest::default().with_start_key(key))
}

#[tokio::test]
async fn one_start_key_makes_one_session_even_while_the_first_is_running() {
    let news = NewSessionLog::new();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        logging_stub_runner("s", None, news.clone()),
    )]);

    let request = start_under("press-1");
    let (first, in_flight) = tokio::join!(
        handle_request(request.clone(), &state),
        handle_request(request.clone(), &state),
    );
    let after = handle_request(request, &state).await;

    let id = |reply: Result<Value, RpcError>| {
        serde_json::from_value::<NewSessionResponse>(reply.expect("created"))
            .expect("decodes")
            .session_id
            .to_string()
    };
    let first = id(first);
    assert_eq!(id(in_flight), first);
    assert_eq!(id(after), first);
    assert_eq!(news.cwds().len(), 1);
}

#[tokio::test]
async fn two_start_keys_make_two_sessions() {
    let news = NewSessionLog::new();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        logging_stub_runner("s", None, news.clone()),
    )]);

    handle_request(start_under("press-1"), &state)
        .await
        .expect("created");
    handle_request(start_under("press-2"), &state)
        .await
        .expect("created");

    assert_eq!(news.cwds().len(), 2);
}

#[tokio::test]
async fn a_refused_start_is_tried_again_under_its_key() {
    let news = NewSessionLog::refusing(agent_client_protocol::Error::internal_error());
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        logging_stub_runner("s", None, news.clone()),
    )]);

    for _ in 0..2 {
        handle_request(start_under("press-1"), &state)
            .await
            .expect_err("refused");
    }

    assert_eq!(news.cwds().len(), 2);
}

#[tokio::test]
async fn an_agents_auth_required_is_relayed_unchanged() {
    let refusal = agent_client_protocol::Error::auth_required().data("log in with `claude`");
    let message = refusal.message.clone();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        logging_stub_runner("s", None, NewSessionLog::refusing(refusal)),
    )]);

    let error = new_session(&state, Some("claude"))
        .await
        .expect_err("the agent refused session/new");

    assert_eq!(error.code, -32000);
    assert_eq!(error.message, message);
}

#[tokio::test]
async fn an_agents_overload_is_relayed_unchanged() {
    let refusal = agent_client_protocol::Error::new(-32004, "Overloaded");
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        logging_stub_runner("s", None, NewSessionLog::refusing(refusal)),
    )]);

    let error = new_session(&state, Some("claude"))
        .await
        .expect_err("the agent refused session/new");

    assert_eq!(error.code, uniji_protocol::error_code::OVERLOADED);
    assert_eq!(error.message, "Overloaded");
}

#[tokio::test]
async fn any_other_agent_refusal_of_session_new_is_agent_unavailable() {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        logging_stub_runner(
            "s",
            None,
            NewSessionLog::refusing(agent_client_protocol::Error::internal_error()),
        ),
    )]);

    let error = new_session(&state, Some("claude"))
        .await
        .expect_err("the agent refused session/new");

    assert_eq!(error.code, uniji_protocol::error_code::AGENT_UNAVAILABLE);
    assert_eq!(error.reason(), Some("agentFailed"));
}

#[tokio::test]
async fn a_session_new_no_agent_answered_is_unreachable() {
    let unanswered = agent_client_protocol::Error::internal_error()
        .data("response to `session/new` never received: the channel closed");
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        logging_stub_runner("s", None, NewSessionLog::refusing(unanswered)),
    )]);

    let error = new_session(&state, Some("claude"))
        .await
        .expect_err("no agent answered session/new");

    assert_eq!(error.code, uniji_protocol::error_code::AGENT_UNAVAILABLE);
    assert_eq!(error.reason(), Some("unreachable"));
}

/// An adapter whose command cannot start at all fails the request rather
/// than panicking the daemon.
#[tokio::test]
async fn an_adapter_that_cannot_start_fails_the_request() {
    let (state, _events) = harness(vec![
        ("broken".to_string(), failing_runner()),
        ("steady".to_string(), stub(TraceLog::new(), counter())),
    ]);

    let response = new_session(&state, Some("broken")).await;
    assert!(response.is_err(), "expected an error, got {response:?}");

    // The daemon is still serving, and the other adapter still works.
    created(new_session(&state, Some("steady")).await);
    assert_eq!(session_list(&state).await.len(), 1);
}

/// The headline criterion: the *reason* bring-up failed has to reach the
/// client, not just the fact that something did. A stranger without Node
/// must not be told "adapter connection dropped the reply".
#[tokio::test]
async fn a_bring_up_failure_reaches_the_client_with_its_reason() {
    let (state, _events) = harness(vec![(
        "broken".to_string(),
        named_failing_runner("npx is not on PATH — it needs Node 22+"),
    )]);

    let response = new_session(&state, Some("broken")).await;

    let Err(error) = response else {
        panic!("expected an error, got {response:?}");
    };
    assert!(
        error.message.contains("npx is not on PATH"),
        "the real bring-up reason must survive to the client; got {:?}",
        error.message
    );
    assert!(
        error.message.contains("Node 22+"),
        "the actionable half must survive too; got {:?}",
        error.message
    );
    assert!(
        !error.message.contains("dropped the reply"),
        "the opaque message must be gone; got {:?}",
        error.message
    );
}

/// The failure names which adapter could not start — with several vendors
/// declared, "an adapter failed" is not actionable.
#[tokio::test]
async fn a_bring_up_failure_names_the_adapter() {
    let (state, _events) = harness(vec![("claude".to_string(), named_failing_runner("boom"))]);

    let error = new_session(&state, Some("claude"))
        .await
        .expect_err("bring-up failed, so the request must fail");
    assert!(error.message.contains("claude"), "got {:?}", error.message);
}

/// Naming the adapter once is the point; naming it twice — and saying both
/// "failed to start" and "exited" — is the noise a stranger reads first.
/// The framing belongs to `AdapterError::BringUp` alone, so the reason it
/// wraps must arrive bare.
#[tokio::test]
async fn a_bring_up_failure_frames_the_adapter_once() {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        named_failing_runner("npx is not on PATH"),
    )]);

    let error = new_session(&state, Some("claude"))
        .await
        .expect_err("bring-up failed, so the request must fail");

    assert_eq!(
        error.message.matches("claude").count(),
        1,
        "the adapter is named once; got {:?}",
        error.message
    );
    assert!(
        !error.message.contains("exited"),
        "a bring-up that never came up did not `exit`; got {:?}",
        error.message
    );
    assert!(
        error
            .message
            .ends_with("failed to start: npx is not on PATH"),
        "one frame around the raw reason; got {:?}",
        error.message
    );
}

/// A broken adapter must not deny the working ones — this is why the daemon
/// serves rather than refusing to start.
#[tokio::test]
async fn a_broken_adapter_does_not_take_down_a_working_one() {
    let (state, _events) = harness(vec![
        ("broken".to_string(), named_failing_runner("boom")),
        ("steady".to_string(), stub(TraceLog::new(), counter())),
    ]);

    assert!(new_session(&state, Some("broken")).await.is_err());
    created(new_session(&state, Some("steady")).await);
    assert_eq!(session_list(&state).await.len(), 1);
}

/// A failed bring-up must not leave a poisoned connection slot behind: the
/// next session has to get a fresh attempt, which is what makes the daemon
/// self-heal once the runtime is installed.
#[tokio::test]
async fn a_later_session_retries_bring_up_after_a_failure() {
    let attempts = counter();
    let attempts_for_runner = attempts.clone();
    let runner: AdapterRunner = Arc::new(move |ctx: AdapterCtx| {
        let attempts = attempts_for_runner.clone();
        Box::pin(async move {
            let n = attempts.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                return Err(anyhow!("first attempt fails"));
            }
            run_agent_connection(
                ctx.name,
                ctx.generation,
                crate::testing::plain_stub_agent(),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    });
    let (state, _events) = harness(vec![("flaky".to_string(), runner)]);

    assert!(new_session(&state, Some("flaky")).await.is_err());
    created(new_session(&state, Some("flaky")).await);
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        2,
        "the second session retried"
    );
}
