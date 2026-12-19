//! An agent answering `session/prompt` with an error, driven end to end
//! against an in-process ACP adapter.
//!
//! The failure this covers is the common one, not an exotic one: an expired
//! credential, a provider 429, an exhausted quota and a refused model all reach
//! the daemon as an error response to the prompt. What makes it worth a file of its
//! own is where that error used to go — out of `channel.rs`'s response handler,
//! where the SDK could only read it as the *connection* failing. One refused
//! prompt killed the connection and was reported as the adapter exiting, taking
//! every sibling session on that adapter down with it, and the agent's own
//! message never reached `last_error` at all.
//!
//! So every assertion here is about what a client is *told*: the turn's idle
//! `state_update` carries the reason, as ACP's `error` object.
//!
//! The separation against an adapter death is the other half, and the half that
//! used to be wrong. That one is `adapter.rs`'s business and takes the session
//! down with it; this one leaves the session bound and promptable, which is
//! exactly why `last_error` exists.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::lifecycle::Lifecycle;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{erroring_stub_runner, harness, refusing_stub_runner};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::{
    error_code,
    event::Event,
    prompt::{PromptRequest, PromptRequestExt, STOP_ERROR},
    request::ClientRequest,
    session::{
        ListSessionsResponse, NewSessionRequest, NewSessionResponse, OpenSessionRequest,
        OpenSessionResponse, SessionId, SessionInfo, SessionState,
    },
};

/// How long a test waits for something that should happen.
const SOON: Duration = Duration::from_secs(5);

/// What the stub agent refuses every turn with. Asserted on rather than merely
/// present: a `last_error` that did not carry the agent's own words would be
/// useless for the credential case the field was added for.
const REFUSAL: &str = "the credential expired";

fn daemon() -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    harness(vec![(
        "claude".to_string(),
        erroring_stub_runner("acp", REFUSAL),
    )])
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

async fn prompt(state: &Arc<SharedState>, session_id: &SessionId) {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(session_id.clone(), "hello".to_string())),
        state,
    )
    .await
    .expect("the prompt is accepted");
}

async fn row(state: &Arc<SharedState>, session_id: &SessionId) -> SessionInfo {
    let result = handle_request(
        ClientRequest::ListSessions(uniji_protocol::session::ListSessionsRequest::default()),
        state,
    )
    .await
    .expect("the list is served");
    serde_json::from_value::<ListSessionsResponse>(result)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|session| &session.id == session_id)
        .expect("the session is still listed")
}

/// Collects published events until the turn's end arrives, returning them in
/// order.
async fn until_turn_end(events: &mut broadcast::Receiver<SequencedEvent>) -> Vec<Event> {
    let mut seen = Vec::new();
    tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the stream stays open").event;
            let ended = event.turn_end().is_some();
            seen.push(event);
            if ended {
                return;
            }
        }
    })
    .await
    .expect("the turn ends");
    seen
}

/// The turn ends, and its `idle` says *why*: the agent's refusal travels in
/// the `error` object, and no separate `agent_error` is published.
#[tokio::test]
async fn an_agent_error_ends_the_turn_and_says_why() {
    let (state, mut events) = daemon();
    let session_id = new_session(&state).await;

    prompt(&state, &session_id).await;
    let seen = until_turn_end(&mut events).await;

    assert!(
        seen.iter().all(|event| event.method() != "agent_error"),
        "no agent_error is published, got {seen:?}"
    );
    let ended = seen
        .last()
        .and_then(Event::turn_end)
        .expect("`until_turn_end` returns only once it has seen one");
    assert_eq!(
        ended.stop_reason.as_deref(),
        Some(STOP_ERROR),
        "a failed turn is distinguishable from a clean one"
    );
    let error = ended
        .error
        .as_ref()
        .expect("a failed turn carries its error");
    assert!(
        error
            .data
            .as_ref()
            .is_some_and(|data| data.to_string().contains(REFUSAL)),
        "the agent's own words reach the client, got {error:?}"
    );
}

/// The session is *not* taken down with the turn.
///
/// This is the separation against an adapter death, which is the other failure
/// that reaches a client as a turn ending. There the agent is gone and the row
/// goes `Lost`; here it is still bound, still listed `Idle`, and still
/// promptable — which is the state `last_error` was added to describe and, until
/// this path existed, could never actually reach.
#[tokio::test]
async fn a_failed_turn_leaves_the_session_bound_and_promptable() {
    let (state, mut events) = daemon();
    let session_id = new_session(&state).await;

    prompt(&state, &session_id).await;
    until_turn_end(&mut events).await;

    let row = row(&state, &session_id).await;
    assert_eq!(
        *row.status(),
        SessionState::Idle,
        "a session whose turn failed is idle, not working and not lost"
    );
    assert_eq!(
        row.uniji
            .last_error
            .as_deref()
            .map(|error| error.contains(REFUSAL)),
        Some(true),
        "`last_error` carries the agent's message, got {:?}",
        row.uniji.last_error
    );

    // The turn count really fell: the *next* turn is accepted, not merely displayed as possible.
    prompt(&state, &session_id).await;
    until_turn_end(&mut events).await;
}

/// The turn boundary is history, not only live state.
///
/// Without the entry, a reloaded transcript renumbers every turn after a failed
/// one: the fold counts boundaries, and one that never happened on disk is one
/// the restored transcript cannot see.
#[tokio::test]
async fn a_failed_turn_records_its_boundary_in_the_transcript() {
    let (state, mut events) = daemon();
    let session_id = new_session(&state).await;

    prompt(&state, &session_id).await;
    until_turn_end(&mut events).await;

    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.clone(),
            limit: None,
        }),
        &state,
    )
    .await
    .expect("the session opens");
    let opened: OpenSessionResponse = serde_json::from_value(result).expect("decodes");

    // A turn left counted as running keeps a reconnecting client's composer locked.
    assert_eq!(
        opened.state,
        SessionState::Idle,
        "a client opening the session is not told a turn is still in flight"
    );

    let ends: Vec<&String> = opened
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::TurnEnd(end) => Some(&end.stop_reason),
            _ => None,
        })
        .collect();
    assert_eq!(
        ends,
        vec![STOP_ERROR],
        "the failed turn closes in the transcript too"
    );
}

/// Anything outside the daemon hears the ending as well.
///
/// The hook is the third of the trio `transcript::end_turn` emits, and the one
/// with no client to notice it missing — so it is asserted rather than assumed.
#[tokio::test]
async fn a_failed_turn_reaches_the_hooks() {
    let (state, mut events) = daemon();
    let mut hooks = state.lifecycle_tx.subscribe();
    let session_id = new_session(&state).await;

    prompt(&state, &session_id).await;
    until_turn_end(&mut events).await;

    let ended = tokio::time::timeout(SOON, async {
        loop {
            if let Lifecycle::TurnEnded {
                session_id,
                stop_reason,
            } = hooks.recv().await.expect("the hook stream stays open")
            {
                return (session_id, stop_reason);
            }
        }
    })
    .await
    .expect("a turn-ended hook fires");

    assert_eq!(ended, (session_id.clone(), STOP_ERROR.to_string()));
}

/// The protocol's prompt-turn page § A turn that fails
#[tokio::test]
async fn a_failed_turn_ends_with_the_agents_error_object_and_reads_idle() {
    let (state, mut events) = daemon();
    let session_id = new_session(&state).await;

    prompt(&state, &session_id).await;
    let seen = until_turn_end(&mut events).await;
    let ended = seen
        .last()
        .and_then(Event::turn_end)
        .expect("`until_turn_end` returns only once it has seen one");
    assert_eq!(ended.session_id, session_id);
    assert_eq!(ended.stop_reason.as_deref(), Some(STOP_ERROR));
    let error = ended
        .error
        .clone()
        .expect("a failed turn carries its error");
    assert_eq!(
        error.code,
        error_code::INTERNAL_ERROR,
        "the agent's own code"
    );
    assert!(
        error
            .data
            .as_ref()
            .is_some_and(|data| data.to_string().contains(REFUSAL)),
        "the agent's own detail, got {error:?}"
    );

    let opened: OpenSessionResponse = serde_json::from_value(
        handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: session_id.clone(),
                limit: None,
            }),
            &state,
        )
        .await
        .expect("the session opens"),
    )
    .expect("decodes");
    let codes: Vec<Option<&str>> = opened
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::Error(recorded) => Some(recorded.code.as_deref()),
            _ => None,
        })
        .collect();
    assert_eq!(
        codes,
        [Some("-32603")],
        "the `_sh.uniji/error` keeps the code"
    );
}

/// The protocol's errors page § `-32004` OVERLOADED
#[tokio::test]
async fn an_overloaded_turn_ends_with_acps_overloaded_code() {
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        refusing_stub_runner(
            "acp",
            agent_client_protocol::Error::new(-32004, "Overloaded"),
        ),
    )]);
    let session_id = new_session(&state).await;

    prompt(&state, &session_id).await;
    let seen = until_turn_end(&mut events).await;
    let error = seen
        .last()
        .and_then(Event::turn_end)
        .and_then(|ended| ended.error.clone())
        .expect("a failed turn carries its error");
    assert_eq!(error.code, error_code::OVERLOADED);

    let opened: OpenSessionResponse = serde_json::from_value(
        handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id,
                limit: None,
            }),
            &state,
        )
        .await
        .expect("the session opens"),
    )
    .expect("decodes");
    let codes: Vec<Option<&str>> = opened
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::Error(recorded) => Some(recorded.code.as_deref()),
            _ => None,
        })
        .collect();
    assert_eq!(codes, [Some("-32004")]);
}
