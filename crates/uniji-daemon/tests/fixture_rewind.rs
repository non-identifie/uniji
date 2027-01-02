//! The fixture daemon's rewind: the shipped daemon refuses `_sh.uniji/session/rewind`,
//! but the client tests need one that serves it, so the `testing` feature arms
//! one on the state. Driven in-process against the plain stub agent.

use crate::calls::{listed, new_session_on, prompted, user_messages};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{FixtureRewind, stub_runner};
use uniji_protocol::{
    event::Event,
    request::ClientRequest,
    session::{RewindMode, RewindRequest},
};

fn daemon() -> (Arc<SharedState>, Receiver<SequencedEvent>) {
    uniji_daemon::testing::harness(vec![(
        "stub".to_string(),
        stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
    )])
}

async fn rewind(
    state: &Arc<SharedState>,
    session_id: &str,
    message_id: &str,
) -> Result<serde_json::Value, uniji_protocol::RpcError> {
    handle_request(
        ClientRequest::Rewind(RewindRequest {
            session_id: session_id.to_string(),
            message_id: message_id.to_string(),
            mode: RewindMode::Both,
        }),
        state,
    )
    .await
}

fn replaced(events: &mut Receiver<SequencedEvent>, session_id: &str) -> bool {
    while let Ok(event) = events.try_recv() {
        if matches!(&event.event, Event::TranscriptReplaced(params) if params.session_id == session_id)
        {
            return true;
        }
    }
    false
}

#[tokio::test]
async fn a_fixture_rewind_cuts_before_the_prompt_and_pushes_first() {
    let (state, mut events) = daemon();
    state.fixtures.rewind.serve();
    let session_id = new_session_on(&state, "stub").await;
    let ids = prompted(&state, &session_id, &["one", "two"]).await;
    while events.try_recv().is_ok() {}

    rewind(&state, &session_id, &ids[1])
        .await
        .expect("the fixture serves the rewind");

    assert!(
        replaced(&mut events, &session_id),
        "the push is published before the reply"
    );
    assert_eq!(user_messages(&state, &session_id).await, ["one"]);
}

#[tokio::test]
async fn a_refused_fixture_rewind_changes_nothing() {
    let (state, mut events) = daemon();
    state.fixtures.rewind.serve();
    state.fixtures.rewind.next_once(FixtureRewind::Refuse);
    let session_id = new_session_on(&state, "stub").await;
    let ids = prompted(&state, &session_id, &["one", "two"]).await;
    while events.try_recv().is_ok() {}

    let error = rewind(&state, &session_id, &ids[1])
        .await
        .expect_err("the fixture refuses this one");

    assert!(error.is_rewind_unsupported(), "{error:?}");
    assert!(!replaced(&mut events, &session_id));
    assert_eq!(user_messages(&state, &session_id).await, ["one", "two"]);
    rewind(&state, &session_id, &ids[1])
        .await
        .expect("a refusal is one-shot");
}

#[tokio::test]
async fn an_unanswered_fixture_rewind_pushes_and_errors() {
    let (state, mut events) = daemon();
    state.fixtures.rewind.serve();
    state.fixtures.rewind.next_once(FixtureRewind::Unanswered);
    let session_id = new_session_on(&state, "stub").await;
    let ids = prompted(&state, &session_id, &["one", "two"]).await;
    while events.try_recv().is_ok() {}

    rewind(&state, &session_id, &ids[1])
        .await
        .expect_err("the backend never answered");

    assert!(replaced(&mut events, &session_id));
    assert_eq!(user_messages(&state, &session_id).await, ["one"]);
}

#[tokio::test]
async fn a_fixture_rewind_to_an_unknown_prompt_is_refused() {
    let (state, mut events) = daemon();
    state.fixtures.rewind.serve();
    let session_id = new_session_on(&state, "stub").await;
    prompted(&state, &session_id, &["one", "two"]).await;
    while events.try_recv().is_ok() {}

    rewind(&state, &session_id, "nowhere")
        .await
        .expect_err("no such prompt");

    assert!(!replaced(&mut events, &session_id));
    assert_eq!(user_messages(&state, &session_id).await, ["one", "two"]);
}

#[tokio::test]
async fn a_fixture_session_advertises_every_rewind_mode() {
    let (state, _events) = daemon();
    let session_id = new_session_on(&state, "stub").await;
    let modes = async || {
        listed(&state)
            .await
            .into_iter()
            .find(|session| session.id == session_id)
            .and_then(|session| session.uniji.capabilities.rewind)
            .map(|rewind| rewind.modes)
    };

    assert_eq!(modes().await, None, "unarmed, the daemon serves none");
    state.fixtures.rewind.serve();
    assert_eq!(
        modes().await,
        Some(vec![
            RewindMode::Conversation,
            RewindMode::Files,
            RewindMode::Both
        ])
    );
}

#[tokio::test]
async fn an_unarmed_daemon_still_refuses_rewind() {
    let (state, _events) = daemon();
    let session_id = new_session_on(&state, "stub").await;
    let ids = prompted(&state, &session_id, &["one", "two"]).await;

    let error = rewind(&state, &session_id, &ids[1])
        .await
        .expect_err("the shipped daemon serves no rewind");

    assert!(error.is_rewind_unsupported(), "{error:?}");
}
