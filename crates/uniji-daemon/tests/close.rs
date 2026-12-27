//! Closing a session, driven end to end against an in-process ACP adapter.
//!
//! The claim the verb exists for is not visible at the wire boundary: `close`
//! answers `{}` whatever it did, so what it did has to be read off the session
//! list, off the adapter it did *not* stop, and off the turn a later prompt can
//! still run. Every assertion here is about state on the far side of the
//! acknowledgement rather than about the acknowledgement.
//!
//! Two of them are separations rather than behaviours, and both are the whole
//! point of a *client-requested* close: it must not look like an adapter dying
//! (`errored` stays clear), and it must not take one down (a second session on
//! the same adapter keeps working).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::broadcast;
use uniji_daemon::adapter::fail_adapter_sessions;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::lifecycle::{CloseReason, Lifecycle};
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{
    CancelLog, Gate, LoadLog, cancellable_stub_runner, harness, loadable_stub_runner, stub_runner,
};
use uniji_protocol::{
    RpcError,
    event::Event,
    prompt::{PromptRequest, PromptRequestExt, TurnState},
    request::ClientRequest,
    session::{
        ArchiveSessionRequest, CloseSessionRequest, ListSessionsResponse, NewSessionRequest,
        NewSessionResponse, OpenSessionRequest, OpenSessionResponse, SessionId,
    },
};

/// How long a test waits for something that should happen.
const SOON: Duration = Duration::from_secs(5);

/// A daemon on one plain adapter, plus the count of times that adapter was
/// started. The count is what makes "closing a session left the adapter
/// running" a fact rather than an absence of evidence.
fn daemon() -> (
    Arc<SharedState>,
    broadcast::Receiver<SequencedEvent>,
    Arc<AtomicUsize>,
) {
    let spawns = Arc::new(AtomicUsize::new(0));
    let (state, events) = harness(vec![(
        "claude".to_string(),
        stub_runner("acp", None, TraceLog::new(), spawns.clone()),
    )]);
    (state, events, spawns)
}

async fn new_session(state: &Arc<SharedState>) -> SessionId {
    let result = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn prompt(state: &Arc<SharedState>, session_id: &str, text: &str) -> Result<(), RpcError> {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            text.to_string(),
        )),
        state,
    )
    .await
    .map(|_| ())
}

async fn close(state: &Arc<SharedState>, session_id: &str) -> Result<serde_json::Value, RpcError> {
    handle_request(
        ClientRequest::Close(CloseSessionRequest::new(session_id.to_string())),
        state,
    )
    .await
}

async fn archive(
    state: &Arc<SharedState>,
    session_id: &str,
) -> Result<serde_json::Value, RpcError> {
    handle_request(
        ClientRequest::Archive(ArchiveSessionRequest::new(session_id.to_string())),
        state,
    )
    .await
}

async fn row(state: &Arc<SharedState>, session_id: &str) -> uniji_protocol::session::SessionInfo {
    list_sessions(state)
        .await
        .sessions
        .into_iter()
        .find(|session| session.id == session_id)
        .expect("listed")
}

async fn list_sessions(state: &Arc<SharedState>) -> ListSessionsResponse {
    let result = handle_request(
        ClientRequest::ListSessions(
            uniji_protocol::session::ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        ),
        state,
    )
    .await
    .expect("listing always answers");
    serde_json::from_value(result).expect("decodes")
}

async fn open_session(state: &Arc<SharedState>, session_id: &str) -> OpenSessionResponse {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("the session is in the session list");
    serde_json::from_value(result).expect("decodes")
}

/// Whether an ACP session is bound behind this Uniji session right now.
async fn is_bound(state: &Arc<SharedState>, session_id: &str) -> bool {
    let sessions = state.sessions.lock().await;
    sessions
        .get(session_id)
        .expect("the session is in the session list")
        .prompt_tx
        .is_some()
}

async fn is_errored(state: &Arc<SharedState>, session_id: &str) -> bool {
    let sessions = state.sessions.lock().await;
    sessions
        .get(session_id)
        .expect("the session is in the session list")
        .errored
}

/// The ACP session id currently bound behind a Uniji session, which is the agent's
/// own and not the daemon's. A rebind mints a new one, so this is how "a *fresh* ACP
/// session" is asserted rather than argued.
async fn acp_session_id(state: &Arc<SharedState>, session_id: &str) -> Option<String> {
    let sessions = state.sessions.lock().await;
    sessions
        .get(session_id)
        .expect("the session is in the session list")
        .acp_session_id
        .clone()
}

/// Which adapter connection a session lives on — the pair
/// `fail_adapter_sessions` is keyed on, and what makes "two sessions on *one*
/// adapter" a checked premise rather than an assumption about the registry.
async fn placement(state: &Arc<SharedState>, session_id: &str) -> (String, u64) {
    let sessions = state.sessions.lock().await;
    let entry = sessions
        .get(session_id)
        .expect("the session is in the session list");
    (entry.adapter.clone(), entry.generation)
}

/// Reads the stream until this session's turn ends, and reports how.
async fn turn_ends(events: &mut broadcast::Receiver<SequencedEvent>, session_id: &str) -> String {
    tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::StateUpdate(params),
                ..
            }) = events.recv().await
                && params.session_id == session_id
                && let Some(stop_reason) = params.stop_reason
            {
                return stop_reason;
            }
        }
    })
    .await
    .expect("the turn must end")
}

/// Waits until the binding a close dropped has actually gone away on the
/// adapter's side.
///
/// `close` drops the sender, and the task driving the turns notices on its next
/// `recv` — so the *daemon's* state is settled the moment close returns, while
/// the task's exit is not. Nothing in these tests depends on the task, but
/// waiting for it is what keeps a later "the adapter is still running" claim
/// from being read a moment too early.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(50)).await;
}

/// Waits until the session is actually running a turn — `prompt` acknowledges
/// the send, not the start.
async fn turn_running(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        loop {
            {
                let sessions = state.sessions.lock().await;
                let entry = sessions
                    .get(session_id)
                    .expect("the session is in the session list");
                if entry.turn.as_ref().is_some_and(TurnControl::is_handed) {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the prompt must start a turn");
}

/// The shape of the whole verb: the binding goes, everything identifying the
/// session stays.
#[tokio::test]
async fn a_closed_session_keeps_its_row_its_id_and_its_transcript() {
    let (state, mut events, _spawns) = daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "hello")
        .await
        .expect("accepted");
    turn_ends(&mut events, &session_id).await;

    let before = open_session(&state, &session_id).await.transcript;
    assert!(
        !before.is_empty(),
        "the turn must have written something for the close to preserve"
    );
    assert!(is_bound(&state, &session_id).await);

    close(&state, &session_id).await.expect("closes");

    assert!(
        !is_bound(&state, &session_id).await,
        "close releases the ACP binding"
    );

    let listed = list_sessions(&state).await;
    let row = listed
        .sessions
        .iter()
        .find(|session| session.id == session_id)
        .expect("a closed session is still in the session list");
    assert_eq!(row.id, session_id, "and under the same id");

    assert_eq!(
        open_session(&state, &session_id).await.transcript,
        before,
        "the transcript survives the close unchanged"
    );
}

/// The other half of "close, not delete": the session is still usable, and
/// re-binding is exercised rather than argued from the adapter-exit path's
/// similarity.
///
/// The adapter here does **not** advertise `loadSession`, which is what makes
/// the new binding a brand-new ACP session. An adapter that does advertise it
/// resumes the agent's own session instead — the same fallback ladder an
/// adapter exit rebinds through, and covered by the test below. Both are "a
/// fresh binding"; only this one is a fresh ACP *identity*.
#[tokio::test]
async fn a_prompt_after_a_close_binds_a_new_acp_session_when_the_agent_cannot_load() {
    let (state, mut events, _spawns) = daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "first")
        .await
        .expect("accepted");
    turn_ends(&mut events, &session_id).await;

    let first_acp = acp_session_id(&state, &session_id)
        .await
        .expect("a bound session knows the agent's id for it");

    close(&state, &session_id).await.expect("closes");
    settle().await;

    prompt(&state, &session_id, "second")
        .await
        .expect("a closed session still takes a prompt");
    assert_eq!(
        turn_ends(&mut events, &session_id).await,
        "end_turn",
        "the rebound session runs a real turn, not a stub of one"
    );

    let second_acp = acp_session_id(&state, &session_id)
        .await
        .expect("the rebind recorded the agent's new id");
    assert_ne!(
        first_acp, second_acp,
        "the prompt bound a *fresh* ACP session rather than reviving the released one"
    );
    assert!(is_bound(&state, &session_id).await);
}

/// Closing keeps the agent's own session id, so an adapter that can `session/load`
/// resumes the conversation rather than starting one over.
///
/// This is the point of close being a *release* and not a forget: the session row
/// keeps its transcript, and the agent keeps its context to match. Clearing the
/// ACP identity here would make every close destructive in the one way "close,
/// not delete" promises it is not — and would diverge from the adapter-exit path
/// this verb is modelled on, which retains the id for exactly this reason.
#[tokio::test]
async fn a_closed_session_resumes_the_agents_own_session_when_the_adapter_can_load_it() {
    let loads = LoadLog::new();
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        loadable_stub_runner("acp", loads.clone(), TraceLog::new()),
    )]);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "first")
        .await
        .expect("accepted");
    turn_ends(&mut events, &session_id).await;

    let before = acp_session_id(&state, &session_id)
        .await
        .expect("a bound session knows the agent's id for it");
    assert!(
        loads.ids().is_empty(),
        "nothing has been resumed yet — the session was minted, not loaded"
    );

    close(&state, &session_id).await.expect("closes");
    settle().await;

    prompt(&state, &session_id, "second")
        .await
        .expect("a closed session still takes a prompt");
    assert_eq!(turn_ends(&mut events, &session_id).await, "end_turn");

    assert_eq!(
        loads.ids(),
        vec![before.clone()],
        "the rebind resumed the agent's own session rather than starting a new one"
    );
    assert_eq!(
        acp_session_id(&state, &session_id).await,
        Some(before),
        "and the identity is unchanged, which is what made the resume possible"
    );
}

/// An overload is one a later attempt can get past, so it does not cost the agent's own session:
/// the prompt is refused with ACP's `-32004` and the next bind can still load it.
#[tokio::test]
async fn an_overloaded_load_is_relayed_rather_than_replaced_by_a_fresh_session() {
    let loads = LoadLog::new();
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        loadable_stub_runner("acp", loads.clone(), TraceLog::new()),
    )]);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "first")
        .await
        .expect("accepted");
    turn_ends(&mut events, &session_id).await;
    let before = acp_session_id(&state, &session_id).await;
    close(&state, &session_id).await.expect("closes");
    settle().await;

    loads.overload();
    let refused = prompt(&state, &session_id, "second")
        .await
        .expect_err("the rebind was refused");

    assert_eq!(refused.code, uniji_protocol::error_code::OVERLOADED);
    assert_eq!(loads.ids().len(), 1, "the load was tried");
    assert_eq!(
        acp_session_id(&state, &session_id).await,
        before,
        "no fresh session replaced the agent's own"
    );
}

/// The separation `errored` exists for. Both paths reach `prompt_tx: None`, and
/// only one of them means something broke — a client that conflated them would
/// show every closed session as a dead agent.
#[tokio::test]
async fn a_close_does_not_flag_the_session_as_errored_but_an_adapter_exit_does() {
    // Two adapters, so failing one cannot touch the other's session: each session must take
    // exactly one of the two paths.
    let (state, _events) = harness(vec![
        (
            "claude".to_string(),
            stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
        ),
        (
            "codex".to_string(),
            stub_runner(
                "other",
                None,
                TraceLog::new(),
                Arc::new(AtomicUsize::new(0)),
            ),
        ),
    ]);

    let closed = new_session_on(&state, "claude").await;
    let died = new_session_on(&state, "codex").await;

    close(&state, &closed).await.expect("closes");

    let (adapter, generation) = placement(&state, &died).await;
    fail_adapter_sessions(&state, &adapter, generation, "the adapter went away").await;

    assert!(
        !is_bound(&state, &closed).await && !is_bound(&state, &died).await,
        "both paths end at the same unbound state, which is why the flag has to separate them"
    );
    assert!(
        !is_errored(&state, &closed).await,
        "a client that is finished with a session did not break it"
    );
    assert!(
        is_errored(&state, &died).await,
        "an adapter exiting under a session still flags it"
    );
}

/// Mints a session on a named adapter.
async fn new_session_on(state: &Arc<SharedState>, adapter: &str) -> SessionId {
    let result = handle_request(
        ClientRequest::NewSession(
            NewSessionRequest {
                cwd: None,
                config_options: Vec::new(),
                ..NewSessionRequest::default()
            }
            .with_adapter(adapter.to_string()),
        ),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string()
}

/// The event is how an extension learns a session went away, and the reason is how it
/// learns which of the two ways it went.
#[tokio::test]
async fn closing_emits_session_closed_with_the_client_requested_reason() {
    let (state, _events, _spawns) = daemon();
    let session_id = new_session(&state).await;
    let mut hooks = state.lifecycle_tx.subscribe();

    close(&state, &session_id).await.expect("closes");

    let delivered = tokio::time::timeout(SOON, hooks.recv())
        .await
        .expect("a close emits a hook")
        .expect("the channel is open");
    assert_eq!(
        delivered,
        Lifecycle::SessionClosed {
            session_id,
            reason: CloseReason::ClientRequested,
        }
    );
}

/// Closing names a state the caller wants the session in, not an action that
/// either happened or did not — so a second close is answered, not refused.
/// A session that does not exist is answered too, as ACP has it.
#[tokio::test]
async fn closing_twice_or_closing_an_unknown_session_is_answered() {
    let (state, _events, _spawns) = daemon();
    let session_id = new_session(&state).await;

    close(&state, &session_id).await.expect("closes");
    settle().await;
    close(&state, &session_id)
        .await
        .expect("closing an already-closed session is a no-op, not a refusal");
    assert!(!is_bound(&state, &session_id).await);

    // And no second hook: nothing closed the second time, so nothing is
    // announced. A reader counting closures must not count this one.
    let mut hooks = state.lifecycle_tx.subscribe();
    close(&state, &session_id).await.expect("still a no-op");
    let quiet = tokio::time::timeout(Duration::from_millis(200), hooks.recv()).await;
    assert!(
        quiet.is_err(),
        "a close that released nothing must not emit SessionEnd, got {quiet:?}"
    );

    close(&state, "no-such-session")
        .await
        .expect("an unknown session is answered");
}

/// Adapters are shared. Releasing one session's binding must not take the
/// connection — or its neighbours — down with it.
#[tokio::test]
async fn closing_one_session_leaves_the_adapter_and_its_other_sessions_running() {
    let (state, mut events, spawns) = daemon();
    let closing = new_session(&state).await;
    let surviving = new_session(&state).await;

    // The premise, checked rather than assumed: one adapter connection behind
    // both sessions is what makes this test about sharing at all.
    assert_eq!(
        placement(&state, &closing).await,
        placement(&state, &surviving).await,
        "both sessions must live on one adapter connection"
    );
    let started = spawns.load(Ordering::SeqCst);
    assert_eq!(
        started, 1,
        "one connection was started for the two sessions"
    );

    close(&state, &closing).await.expect("closes");
    settle().await;

    assert!(
        is_bound(&state, &surviving).await,
        "the neighbour's binding is untouched"
    );
    prompt(&state, &surviving, "still here")
        .await
        .expect("the surviving session still takes a prompt");
    assert_eq!(turn_ends(&mut events, &surviving).await, "end_turn");

    assert_eq!(
        spawns.load(Ordering::SeqCst),
        started,
        "the adapter was neither stopped nor respawned — the turn above ran on the original connection"
    );
}

/// A close on a busy session frees the agent rather than half-closing it.
///
/// Dropping the sender alone would not reach the agent: the task driving the
/// session is parked inside the turn and only notices a closed channel once that
/// turn ends. Without the cancel, a closed session would leave an agent working
/// for nobody — which is the state the verb exists to end.
#[tokio::test]
async fn closing_a_session_mid_turn_stops_the_turn() {
    let cancels = CancelLog::new();
    let gate = Gate::closed();
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(gate), cancels.clone()),
    )]);
    let session_id = new_session(&state).await;

    prompt(&state, &session_id, "take a while")
        .await
        .expect("accepted");
    turn_running(&state, &session_id).await;

    close(&state, &session_id).await.expect("closes");

    // The gate is never opened: a turn that cannot finish on its own is what
    // makes "the close ended it" a fact rather than a coincidence of timing.
    assert_eq!(turn_ends(&mut events, &session_id).await, "cancelled");
    assert_eq!(
        cancels.sessions().len(),
        1,
        "the agent was actually told, rather than the daemon merely forgetting the session"
    );
    assert!(!is_bound(&state, &session_id).await);
}

/// An agent that never answers its cancel does not hold the close, and its turn still ends.
#[tokio::test(start_paused = true)]
async fn closing_a_session_whose_agent_ignores_the_cancel_ends_the_turn_cancelled() {
    let cancels = CancelLog::unheeded();
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(Gate::closed()), cancels.clone()),
    )]);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "take a while")
        .await
        .expect("accepted");
    turn_running(&state, &session_id).await;

    close(&state, &session_id).await.expect("closes");
    settle().await;
    assert_eq!(cancels.sessions().len(), 1, "the agent was asked to stop");

    let mut follower = uniji_server::state::StateFollower::default();
    let mut rests = Vec::new();
    while let Ok(SequencedEvent { event, .. }) = events.try_recv() {
        let implied = follower.follow(&event);
        for event in [Some(event), implied].into_iter().flatten() {
            if let Event::StateUpdate(update) = event
                && update.state == TurnState::Idle
            {
                rests.push(update.stop_reason);
            }
        }
    }
    assert_eq!(rests, [Some("cancelled".to_string())]);
    assert!(!is_bound(&state, &session_id).await);
}

#[tokio::test]
async fn closing_a_bound_session_releases_it_and_leaves_it_listed_active() {
    let (state, _events, _) = daemon();
    let session_id = new_session(&state).await;

    close(&state, &session_id).await.expect("closes");

    assert!(!is_bound(&state, &session_id).await);
    let row = row(&state, &session_id).await;
    assert_eq!(*row.status(), uniji_protocol::session::SessionState::Asleep);
    assert_eq!(row.uniji.archived_at, None, "a close files nothing");
    assert_ne!(row.archived, Some(true));
}

#[tokio::test]
async fn closing_mid_turn_cancels_and_does_not_archive() {
    let cancels = CancelLog::new();
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(Gate::closed()), cancels.clone()),
    )]);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "take a while")
        .await
        .expect("accepted");
    turn_running(&state, &session_id).await;

    close(&state, &session_id).await.expect("closes");

    assert_eq!(turn_ends(&mut events, &session_id).await, "cancelled");
    assert_eq!(row(&state, &session_id).await.uniji.archived_at, None);
}

#[tokio::test]
async fn closing_an_archived_session_changes_nothing() {
    let (state, _events, _) = daemon();
    let session_id = new_session(&state).await;
    archive(&state, &session_id).await.expect("archives");
    let filed = row(&state, &session_id).await.uniji.archived_at;

    close(&state, &session_id).await.expect("answered");

    assert!(filed.is_some());
    assert_eq!(row(&state, &session_id).await.uniji.archived_at, filed);
}

#[tokio::test]
async fn archiving_still_files_the_session() {
    let (state, _events, _) = daemon();
    let session_id = new_session(&state).await;

    archive(&state, &session_id).await.expect("archives");

    let row = row(&state, &session_id).await;
    assert!(row.uniji.archived_at.is_some());
    assert_eq!(row.archived, Some(true));
    assert!(!is_bound(&state, &session_id).await);
}
