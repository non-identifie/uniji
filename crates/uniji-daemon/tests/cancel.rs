//! Stopping a turn, driven end to end against an in-process ACP adapter.
//!
//! The adapter is a real ACP agent whose turn is really held open, so the
//! `session/cancel` the daemon forwards is really received and the turn really
//! ends because of it. No `npx`, no socket, no subprocess.
//!
//! Two claims are load-bearing here and neither is visible at the wire boundary
//! alone: a cancelled turn ends through the **existing** idle `state_update` carrying
//! the agent's own stop reason, and a permission the agent will now never act on
//! is **resolved** rather than left pending in every client's prompt.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast;
use uniji_daemon::asks::AskScope;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::permission::RequestedPermission;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{
    CancelLog, Gate, PermissionLog, StubProposal, asking_stub_runner, cancellable_stub_runner,
    harness,
};
use uniji_protocol::entry::v2::{CancelledPermissionOutcome, RequestPermissionOutcome};
use uniji_protocol::{
    RpcError, error_code,
    event::Event,
    prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt, TurnState},
    request::ClientRequest,
    session::{
        ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewSessionResponse,
        OpenSessionRequest, OpenSessionResponse, SessionId, SessionInfo, SessionState,
    },
};

/// How long a test waits for something that should happen.
const SOON: Duration = Duration::from_secs(5);

/// A daemon whose one adapter holds every turn until it is cancelled.
///
/// The gate is never opened by these tests: a turn that cannot finish on its own
/// is what makes "the cancel ended it" a fact rather than a coincidence of
/// timing.
fn held_daemon() -> (
    Arc<SharedState>,
    broadcast::Receiver<SequencedEvent>,
    CancelLog,
) {
    let (state, events, cancels, _gate) = held_daemon_with_gate();
    (state, events, cancels)
}

/// The same daemon, keeping the gate — for the one test that needs a turn to end
/// *without* being cancelled.
fn held_daemon_with_gate() -> (
    Arc<SharedState>,
    broadcast::Receiver<SequencedEvent>,
    CancelLog,
    Gate,
) {
    let cancels = CancelLog::new();
    let gate = Gate::closed();
    let (state, events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(gate.clone()), cancels.clone()),
    )]);
    (state, events, cancels, gate)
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

async fn prompt(state: &Arc<SharedState>, session_id: &str) {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            "take a while".to_string(),
        )),
        state,
    )
    .await
    .expect("the prompt is accepted");
}

async fn cancel(state: &Arc<SharedState>, session_id: &str) -> Result<(), RpcError> {
    uniji_daemon::ipc::cancel_session(
        CancelSessionNotification::new(session_id.to_string()),
        state,
    )
    .await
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
    .expect("a cancelled turn must still end")
}

/// Waits until the session is actually running a turn.
///
/// `prompt` acknowledges the *send*, not the start: the turn is driven by a task
/// the acknowledgement does not wait for, so cancelling straight after it would
/// race the flag rather than test it.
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

/// The shape the whole verb exists for: the agent is told, and the turn ends
/// through the frame every other turn ends through.
#[tokio::test]
async fn a_cancelled_turn_ends_through_state_update_with_the_agents_stop_reason() {
    let (state, mut events, cancels) = held_daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;

    cancel(&state, &session_id)
        .await
        .expect("a running turn can be cancelled");

    // The agent's own reason, not one the daemon invented: `StateUpdateNotification` carries
    // whatever ACP produced.
    assert_eq!(turn_ends(&mut events, &session_id).await, "cancelled");

    // The *ACP* session id, which is not the daemon's: a cancel naming the daemon's id would
    // reach an agent that has never heard of it.
    let cancelled = cancels.sessions();
    assert_eq!(cancelled.len(), 1, "one cancel, for one turn");
    assert!(
        session_id.ends_with(&cancelled[0]),
        "the daemon's id is the adapter-namespaced form of the ACP id the agent was told: \
         {session_id} vs {}",
        cancelled[0],
    );
}

/// The window a client actually cancels in.
///
/// `prompt` acknowledges once the text is queued, which is before the task
/// driving the session picks it up — and a client that offers a stop control on
/// that answer can press it inside that gap. Counting
/// the turn where the turn *starts* answers `NO_TURN_RUNNING` for a turn that is
/// about to run, so this cancels with no wait at all rather than polling until
/// it is safe.
#[tokio::test]
async fn a_prompt_can_be_cancelled_the_moment_it_is_accepted() {
    let (state, mut events, cancels) = held_daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;

    cancel(&state, &session_id)
        .await
        .expect("an accepted prompt is cancellable, running yet or not");

    assert_eq!(turn_ends(&mut events, &session_id).await, "cancelled");
    assert!(
        cancels.sessions().len() <= 1,
        "the agent hears of the cancel only if it was handed the prompt first"
    );
}

/// The counter's own failure mode, which a flag does not have: a turn that ends
/// must not leave the session reporting busy forever, and must not report idle
/// with another prompt already queued behind it.
#[tokio::test]
async fn a_session_reports_idle_again_after_each_turn() {
    let (state, mut events, _cancels) = held_daemon();
    let session_id = new_session(&state).await;

    for _ in 0..2 {
        prompt(&state, &session_id).await;
        cancel(&state, &session_id)
            .await
            .expect("it is outstanding");
        assert_eq!(turn_ends(&mut events, &session_id).await, "cancelled");
    }

    let error = cancel(&state, &session_id)
        .await
        .expect_err("both turns are over");
    assert_eq!(
        error.code,
        error_code::NO_TURN_RUNNING,
        "a count that never came back down would report this session busy forever",
    );
}

/// The session's `state_update`s, in order, through its first `idle`; cancels
/// once when the turn first `requires_action`.
async fn states_through_idle(
    state: &Arc<SharedState>,
    events: &mut broadcast::Receiver<SequencedEvent>,
    session_id: &str,
) -> Vec<(TurnState, Option<String>)> {
    let mut heard = Vec::new();
    tokio::time::timeout(SOON, async {
        loop {
            let Ok(SequencedEvent {
                event: Event::StateUpdate(update),
                ..
            }) = events.recv().await
            else {
                continue;
            };
            if update.session_id != session_id {
                continue;
            }
            let now = update.state;
            if now == TurnState::RequiresAction && !heard.iter().any(|(was, _)| *was == now) {
                cancel(state, session_id)
                    .await
                    .expect("the turn is running");
            }
            heard.push((now, update.stop_reason));
            if now == TurnState::Idle {
                return;
            }
        }
    })
    .await
    .expect("the turn ends");
    heard
}

/// The protocol's prompt-turn page § Session state. The stub answers a
/// withdrawn permission by ending its turn `end_turn`, which is relayed as is.
#[tokio::test]
async fn a_blocked_turn_reads_running_requires_action_running_idle() {
    let asked = PermissionLog::new();
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        asking_stub_runner("acp", asked, StubProposal::default()),
    )]);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;

    assert_eq!(
        states_through_idle(&state, &mut events, &session_id).await,
        [
            (TurnState::Running, None),
            (TurnState::RequiresAction, None),
            (TurnState::Running, None),
            (TurnState::Idle, Some("end_turn".to_string())),
        ]
    );
}

#[tokio::test]
async fn a_cancelled_turn_clears_the_last_error() {
    let (state, mut events, _cancels) = held_daemon();
    let session_id = new_session(&state).await;
    state
        .sessions
        .lock()
        .await
        .get_mut(&session_id)
        .expect("listed")
        .last_error = Some("out of quota".to_string());
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;
    cancel(&state, &session_id).await.expect("it is running");
    assert_eq!(turn_ends(&mut events, &session_id).await, "cancelled");

    let error = tokio::time::timeout(SOON, async {
        loop {
            let error = state.sessions.lock().await[&session_id].last_error.clone();
            if error.is_none() {
                return error;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("any stop reason but `error` clears it");
    assert_eq!(error, None);
}

#[tokio::test]
async fn a_cancelled_turn_reads_idle_with_the_agents_cancelled() {
    let (state, mut events, _cancels) = held_daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;
    cancel(&state, &session_id)
        .await
        .expect("a running turn can be cancelled");

    assert_eq!(
        states_through_idle(&state, &mut events, &session_id).await,
        [
            (TurnState::Running, None),
            (TurnState::Idle, Some("cancelled".to_string())),
        ]
    );
}

/// Refused rather than answered as a no-op: a client that cannot tell "stopped
/// it" from "there was nothing to stop" has no way to notice it is cancelling
/// the wrong session.
#[tokio::test]
async fn cancelling_a_session_with_no_turn_running_is_refused() {
    let (state, _events, cancels) = held_daemon();
    let session_id = new_session(&state).await;

    let error = cancel(&state, &session_id)
        .await
        .expect_err("nothing is running");
    assert_eq!(error.code, error_code::NO_TURN_RUNNING);
    assert!(
        cancels.sessions().is_empty(),
        "a refused cancel must not reach the agent",
    );
}

#[tokio::test]
async fn cancelling_an_unknown_session_is_refused() {
    let (state, _events, _cancels) = held_daemon();

    let error = cancel(&state, "no-such-session")
        .await
        .expect_err("there is no such session");
    assert_eq!(error, RpcError::unknown_session("no-such-session"));
}

/// A turn that ended is a turn that can no longer be cancelled — the flag is
/// cleared on the way out, not left set for the next caller to trip over.
#[tokio::test]
async fn a_turn_that_has_ended_can_no_longer_be_cancelled() {
    let (state, mut events, _cancels) = held_daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;
    cancel(&state, &session_id).await.expect("it is running");
    turn_ends(&mut events, &session_id).await;

    let error = cancel(&state, &session_id)
        .await
        .expect_err("the turn is over");
    assert_eq!(error.code, error_code::NO_TURN_RUNNING);
}

/// The interaction with the permission frame, which is the reason this verb
/// lands after it: a request the agent will now never act on has to leave, or
/// every client's card sits there waiting for an answer nobody will give.
#[tokio::test]
async fn a_pending_permission_is_resolved_when_its_turn_is_cancelled() {
    let asked = PermissionLog::new();
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        asking_stub_runner("acp", asked.clone(), StubProposal::default()),
    )]);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;

    // The turn is blocked on the request, which is the state being cancelled.
    let permission_id = tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::PermissionRequested(params),
                ..
            }) = events.recv().await
            {
                return params.permission_id;
            }
        }
    })
    .await
    .expect("the agent asks before it acts");

    cancel(&state, &session_id)
        .await
        .expect("the turn is running");

    let resolved = tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::PermissionResolved(params),
                ..
            }) = events.recv().await
            {
                return params;
            }
        }
    })
    .await
    .expect("a cancelled turn must not leave its request pending");

    assert_eq!(resolved.permission_id, permission_id);
    assert_eq!(resolved.session_id, session_id);
    assert_eq!(
        resolved.outcome,
        RequestPermissionOutcome::Cancelled(CancelledPermissionOutcome::new()),
        "cancelled, not selected — the daemon still chooses no answer",
    );

    // ...and the registry agrees, so a client opening the session afterwards is
    // not handed a request that has already gone.
    assert!(
        state.asks.permissions.pending_for(&session_id).is_empty(),
        "the withdrawn request must be gone from the registry too",
    );
}

/// The sweep a cancel alone cannot do.
///
/// A permission is registered by the agent's own in-flight
/// `session/request_permission`, which cancelling the *prompt* does not cancel —
/// so one can land after a cancel has already swept. The turn's own end sweeps
/// again, and a turn that has ended can have no legitimately pending permission
/// behind it.
///
/// Driven through a turn that ends **normally**, with no cancel anywhere in it:
/// the backstop must hold on its own rather than only behind the path that
/// motivated it, and a cancel here would resolve the request through its own
/// sweep and prove nothing.
#[tokio::test]
async fn a_permission_outliving_its_turn_is_resolved_when_the_turn_ends() {
    let (state, mut events, _cancels, gate) = held_daemon_with_gate();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;

    // Registered behind the daemon's back: the state a request arriving after a sweep leaves,
    // without having to win a race to produce it.
    let (params, _answer) = state.asks.permissions.register(
        None,
        session_id.clone(),
        RequestedPermission {
            title: "late".to_string(),
            ..RequestedPermission::default()
        },
        AskScope::Turn,
        |_| Ok(()),
    );
    assert_ne!(
        state.asks.permissions.pending_for(&session_id),
        [] as [uniji_protocol::permission::PermissionRequestedNotification; 0]
    );

    gate.open();
    assert_eq!(
        turn_ends(&mut events, &session_id).await,
        "end_turn",
        "this turn finishes on its own — the sweep is not a cancel's doing",
    );

    // Announced, not merely dropped: a client holding the card needs telling.
    let resolved = tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::PermissionResolved(resolved),
                ..
            }) = events.recv().await
                && resolved.permission_id == params.permission_id
            {
                return resolved;
            }
        }
    })
    .await
    .expect("a turn that ended must not leave a request pending");
    assert_eq!(
        resolved.outcome,
        RequestPermissionOutcome::Cancelled(CancelledPermissionOutcome::new())
    );
    assert_eq!(
        state.asks.permissions.pending_for(&session_id),
        [] as [uniji_protocol::permission::PermissionRequestedNotification; 0]
    );
}

fn background_permission(
    state: &Arc<SharedState>,
    session_id: &str,
) -> (
    uniji_protocol::permission::PermissionRequestedNotification,
    tokio::sync::oneshot::Receiver<RequestPermissionOutcome>,
) {
    state.asks.permissions.register(
        None,
        session_id.to_string(),
        RequestedPermission {
            title: "background".to_string(),
            ..RequestedPermission::default()
        },
        AskScope::Background,
        |_| Ok(()),
    )
}

async fn listed(state: &Arc<SharedState>, session_id: &str) -> SessionInfo {
    let result = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        state,
    )
    .await
    .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(result)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|session| session.id == session_id)
        .expect("listed")
}

/// docs/protocol/session-state.md § State, rule 3
#[tokio::test]
async fn a_background_ask_leaves_the_session_idle_and_reads_needs_user() {
    let (state, _events, _cancels) = held_daemon();
    let session_id = new_session(&state).await;
    let (_params, _answer) = background_permission(&state, &session_id);

    let row = listed(&state, &session_id).await;
    assert_eq!(row.uniji.state, Some(SessionState::Idle));
    assert_eq!(
        row.uniji.needs_user.as_deref(),
        Some(uniji_server::state::BACKGROUND_ASK)
    );
    assert_eq!(row.uniji.attention, None);
    assert_eq!(
        open_session(&state, &session_id).await.state,
        SessionState::Idle
    );
}

/// A background ask pending under a running turn does not block it.
#[tokio::test]
async fn a_background_ask_does_not_make_a_running_turn_require_action() {
    let (state, _events, _cancels) = held_daemon();
    let session_id = new_session(&state).await;
    let (_params, _answer) = background_permission(&state, &session_id);
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;

    assert_eq!(
        listed(&state, &session_id).await.uniji.state,
        Some(SessionState::Running)
    );
}

/// docs/protocol/cancellation.md § Pending permissions and elicitations leave with the turn
#[tokio::test]
async fn a_cancel_leaves_background_works_asks_pending() {
    let (state, mut events, _cancels) = held_daemon();
    let session_id = new_session(&state).await;
    let (background, _background_answer) = background_permission(&state, &session_id);
    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;
    let (_turns, _turn_answer) = state.asks.permissions.register(
        None,
        session_id.clone(),
        RequestedPermission {
            title: "the turn's".to_string(),
            ..RequestedPermission::default()
        },
        AskScope::Turn,
        |_| Ok(()),
    );

    cancel(&state, &session_id)
        .await
        .expect("the cancel is sent");
    assert_eq!(turn_ends(&mut events, &session_id).await, "cancelled");

    let pending: Vec<_> = state
        .asks
        .permissions
        .pending_for(&session_id)
        .into_iter()
        .map(|asked| asked.permission_id)
        .collect();
    assert_eq!(pending, [background.permission_id]);
}

/// A session opened *into* a live turn says so.
///
/// The one thing a reconnecting client cannot reconstruct: it saw the turn
/// start and nothing since, and a turn another client started it never saw at
/// all. Without this the recovered page renders a composer over a busy session
/// and hides the control that would stop it.
#[tokio::test]
async fn opening_a_session_reports_whether_a_turn_is_running() {
    let (state, mut events, _cancels) = held_daemon();
    let session_id = new_session(&state).await;

    let opened = open_session(&state, &session_id).await;
    assert_eq!(
        opened.state,
        SessionState::Idle,
        "nothing has been prompted yet"
    );

    prompt(&state, &session_id).await;
    turn_running(&state, &session_id).await;
    assert_eq!(
        open_session(&state, &session_id).await.state,
        SessionState::Running,
        "a client opening this session now is opening into a live turn",
    );

    cancel(&state, &session_id).await.expect("it is running");
    turn_ends(&mut events, &session_id).await;
    assert_eq!(
        open_session(&state, &session_id).await.state,
        SessionState::Idle,
        "and settled once the turn is over",
    );
}
