//! The daemon leaves for its supervisor after its binary changed on disk and
//! after SIGTERM, with a turn still running: its adapter host keeps the turn.
//! Only a prompt still being admitted holds it. The turn is held open by a gate.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::restart::{leave, watch_binary};
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{Gate, harness, stub_runner};
use uniji_protocol::{
    error_code,
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{NewSessionRequest, NewSessionResponse, SessionId},
};

const SOON: Duration = Duration::from_secs(5);
const POLL: Duration = Duration::from_millis(20);
const SETTLED: Duration = Duration::from_millis(250);

fn daemon(gate: &Gate) -> Arc<SharedState> {
    let (state, _events) = harness(vec![(
        "stub".to_string(),
        stub_runner(
            "stub",
            Some(gate.clone()),
            TraceLog::new(),
            Arc::new(AtomicUsize::new(0)),
        ),
    )]);
    state
}

async fn new_session(state: &Arc<SharedState>) -> SessionId {
    let result = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default().with_adapter("stub".to_string())),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string()
}

/// Returns once the prompt is admitted; the closed gate keeps its turn running.
async fn running_turn(state: &Arc<SharedState>) {
    let session_id = new_session(state).await;
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(session_id, "work".to_string())),
        state,
    )
    .await
    .expect("the prompt is accepted");
}

fn binary_in(dir: &tempfile::TempDir) -> std::path::PathBuf {
    let path = dir.path().join("uniji");
    std::fs::write(&path, "build one").expect("writes the binary");
    path
}

fn swap(path: &std::path::Path) {
    std::fs::write(path, "build two, longer").expect("swaps the binary");
}

#[tokio::test]
async fn a_swapped_binary_leaves_with_a_turn_running() {
    let gate = Gate::closed();
    let state = daemon(&gate);
    running_turn(&state).await;
    let dir = tempfile::tempdir().expect("a directory");
    let path = binary_in(&dir);
    watch_binary(state.clone(), path.clone(), POLL);

    swap(&path);
    tokio::time::timeout(SOON, state.shutdown.wait())
        .await
        .expect("leaves without waiting for the turn");
}

#[tokio::test]
async fn a_prompt_still_being_admitted_holds_off_leaving() {
    let state = daemon(&Gate::closed());
    let admitting = state.shutdown.admitting();
    let leaving = tokio::spawn({
        let state = state.clone();
        async move { leave(&state).await }
    });

    tokio::time::sleep(SETTLED).await;
    assert!(!state.shutdown.is_triggered(), "left over an admission");

    drop(admitting);
    tokio::time::timeout(SOON, leaving)
        .await
        .expect("leaves once the admission is over")
        .expect("the leave finishes");
}

#[tokio::test]
async fn an_unchanged_binary_stays() {
    let state = daemon(&Gate::closed());
    let dir = tempfile::tempdir().expect("a directory");
    let path = binary_in(&dir);
    watch_binary(state.clone(), path, POLL);

    tokio::time::sleep(SETTLED).await;
    assert!(!state.shutdown.is_triggered());
}

#[tokio::test]
async fn a_binary_that_cannot_be_read_mid_swap_is_not_a_change() {
    let state = daemon(&Gate::closed());
    let dir = tempfile::tempdir().expect("a directory");
    let path = binary_in(&dir);
    watch_binary(state.clone(), path.clone(), POLL);

    std::fs::remove_file(&path).expect("removes the binary");
    tokio::time::sleep(SETTLED).await;
    assert!(!state.shutdown.is_triggered());
}

#[tokio::test]
async fn sigterm_leaves_with_a_turn_running_and_refuses_a_new_turn() {
    let state = daemon(&Gate::closed());
    running_turn(&state).await;

    tokio::time::timeout(SOON, leave(&state))
        .await
        .expect("leaves without waiting for the turn");
    assert!(state.shutdown.is_triggered());

    let elsewhere = new_session(&state).await;
    let refused = handle_request(
        ClientRequest::Prompt(PromptRequest::text(elsewhere, "more".to_string())),
        &state,
    )
    .await
    .expect_err("a new turn is refused once leaving");
    assert_eq!(refused.code, error_code::AGENT_UNAVAILABLE);
}
