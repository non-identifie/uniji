//! The archive tool as the daemon serves it: a turn really held open, so "armed
//! during the turn" and "archived at its end" are staged rather than raced.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use crate::support::started;
use serde_json::Value;
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::restore::restore_unsettled;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    CancelLog, Gate, PromptLog, SteerAnswer, SteerLog, Wake, cancellable_stub_runner,
    gated_erroring_stub_runner, harness, harness_at, prompt_stub_runner, steering_stub_runner,
    stoppable_runner, stub_runner, waking_stub_runner,
};
use uniji_protocol::daemon::DaemonRequest;
use uniji_protocol::daemon::{ArchiveSelfOutcome, ArchiveSelfRequest, ArchiveSelfResponse};
use uniji_protocol::{
    RpcError,
    event::Event,
    prompt::{
        CancelSessionNotification, ContentBlock, ImageContent, PromptRequest, PromptRequestExt,
    },
    request::ClientRequest,
    session::{
        ArchiveSessionRequest, DisarmArchiveRequest, ListSessionsRequest, ListSessionsResponse,
        PendingArchive, SessionInfo,
    },
};

const SOON: Duration = Duration::from_secs(5);

async fn call(state: &Arc<SharedState>, request: ClientRequest) -> Result<Value, RpcError> {
    handle_request(request, state).await
}

async fn prompt(state: &Arc<SharedState>, session_id: &str, text: &str) {
    call(
        state,
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            text.to_string(),
        )),
    )
    .await
    .expect("accepted");
}

/// A prompt behind a running turn is answered only when handed over, so nothing
/// can wait on it here.
async fn queue_prompt(state: &Arc<SharedState>, session_id: &str, text: &str) {
    let ahead = accepted_turns(state, session_id).await;
    let (queuing, session, text) = (state.clone(), session_id.to_string(), text.to_string());
    tokio::spawn(async move { prompt(&queuing, &session, &text).await });
    tokio::time::timeout(SOON, async {
        while accepted_turns(state, session_id).await == ahead {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the queued prompt is admitted");
}

async fn accepted_turns(state: &Arc<SharedState>, session_id: &str) -> usize {
    let sessions = state.sessions.lock().await;
    let turn = sessions[session_id].turn.as_ref();
    turn.expect("a bound session").accepted_turns()
}

async fn arm(state: &Arc<SharedState>, token: &str) -> Result<ArchiveSelfResponse, RpcError> {
    archive_naming(state, token, None).await
}

async fn archive_naming(
    state: &Arc<SharedState>,
    token: &str,
    session_id: Option<&str>,
) -> Result<ArchiveSelfResponse, RpcError> {
    let answer = handle_daemon_request(
        DaemonRequest::ArchiveSelf(ArchiveSelfRequest {
            token: token.to_string(),
            session_id: session_id.map(str::to_string),
            note: None,
            force: None,
        }),
        state,
    )
    .await?;
    Ok(serde_json::from_value(answer).expect("decodes"))
}

async fn summary(state: &Arc<SharedState>, session_id: &str) -> SessionInfo {
    let listed = call(
        state,
        ClientRequest::ListSessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        ),
    )
    .await
    .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|session| session.id == session_id)
        .expect("listed")
}

async fn is_armed(state: &Arc<SharedState>, session_id: &str) -> bool {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .is_some_and(uniji_daemon::state::SessionEntry::is_archive_armed)
}

async fn until_disarmed(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        while is_armed(state, session_id).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("disarmed");
}

async fn until_summary(
    state: &Arc<SharedState>,
    session_id: &str,
    reached: impl Fn(&SessionInfo) -> bool,
) -> SessionInfo {
    tokio::time::timeout(SOON, async {
        loop {
            let row = summary(state, session_id).await;
            if reached(&row) {
                return row;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the row moves")
}

fn is_running(row: &SessionInfo) -> bool {
    *row.status() == uniji_protocol::session::SessionState::Running
}

fn held(gate: &Gate) -> Arc<SharedState> {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(gate.clone()), CancelLog::new()),
    )]);
    state
}

fn idle() -> Arc<SharedState> {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
    )]);
    state
}

/// The turn's end has been published and the session stayed open; time for a
/// wrongly fired archive to land.
async fn stays_open(state: &Arc<SharedState>, session_id: &str) {
    until_summary(state, session_id, |row| !is_running(row)).await;
    assert!(!is_armed(state, session_id).await);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(summary(state, session_id).await.uniji.archived_at.is_none());
}

#[tokio::test]
async fn the_call_returns_during_the_turn_and_the_archive_waits_for_its_end() {
    let gate = Gate::closed();
    let state = held(&gate);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;

    let answer = tokio::time::timeout(SOON, arm(&state, &token))
        .await
        .expect("answered while the turn runs")
        .expect("arms");

    assert_eq!(answer.outcome, ArchiveSelfOutcome::Armed);
    let armed = summary(&state, &session_id).await;
    assert!(is_armed(&state, &session_id).await);
    assert!(armed.uniji.archived_at.is_none());
    assert!(is_running(&armed), "{armed:?}");

    gate.open();
    let archived = until_summary(&state, &session_id, |row| row.uniji.archived_at.is_some()).await;
    assert!(!is_armed(&state, &session_id).await);
    assert_eq!(archived.archived, Some(true));
}

#[tokio::test]
async fn naming_its_own_session_arms_as_naming_none_does() {
    let gate = Gate::closed();
    let state = held(&gate);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;

    let answer = tokio::time::timeout(SOON, archive_naming(&state, &token, Some(&session_id)))
        .await
        .expect("answered while the turn runs")
        .expect("arms");

    assert_eq!(answer.outcome, ArchiveSelfOutcome::Armed);
    assert!(is_armed(&state, &session_id).await);
    gate.open();
}

#[tokio::test]
async fn naming_another_session_archives_it_at_once() {
    let gate = Gate::closed();
    let state = held(&gate);
    let (caller, token) = started(&state).await;
    let (other, _) = started(&state).await;
    prompt(&state, &caller, "work").await;

    let answer = tokio::time::timeout(SOON, archive_naming(&state, &token, Some(&other)))
        .await
        .expect("answered while the caller's turn runs")
        .expect("archives");

    assert_eq!(answer.outcome, ArchiveSelfOutcome::Archived);
    assert!(summary(&state, &other).await.uniji.archived_at.is_some());
    assert!(!is_armed(&state, &caller).await);
    assert!(summary(&state, &caller).await.uniji.archived_at.is_none());
    gate.open();
}

#[tokio::test]
async fn a_cancel_disarms() {
    let gate = Gate::closed();
    let state = held(&gate);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await.expect("arms");

    uniji_daemon::ipc::cancel_session(CancelSessionNotification::new(session_id.clone()), &state)
        .await
        .expect("cancels");

    assert!(!is_armed(&state, &session_id).await);
    stays_open(&state, &session_id).await;
}

async fn keep(state: &Arc<SharedState>, session_id: &str) -> Result<Value, RpcError> {
    let params = DisarmArchiveRequest {
        session_id: session_id.to_string(),
    };
    call(state, ClientRequest::DisarmArchive(params)).await
}

#[tokio::test]
async fn an_armed_row_says_so_and_a_person_keeping_it_lets_the_turn_run_on() {
    let gate = Gate::closed();
    let state = held(&gate);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await.expect("arms");
    let armed = summary(&state, &session_id).await;
    assert_eq!(armed.uniji.pending_archive, Some(PendingArchive::Armed));

    let answer = keep(&state, &session_id).await.expect("keeps");

    assert_eq!(answer, serde_json::json!({}));
    let kept = summary(&state, &session_id).await;
    assert_eq!(kept.uniji.pending_archive, None);
    assert!(is_running(&kept), "{kept:?}");
    gate.open();
    stays_open(&state, &session_id).await;
}

#[tokio::test]
async fn keeping_a_session_that_is_not_armed_changes_nothing() {
    let state = idle();
    let (session_id, _token) = started(&state).await;
    let before = summary(&state, &session_id).await;

    let answer = keep(&state, &session_id).await.expect("answers");

    assert_eq!(answer, serde_json::json!({}));
    assert_eq!(summary(&state, &session_id).await, before);
    let unknown = keep(&state, "claude:1:nobody").await.expect_err("unknown");
    assert_eq!(unknown.code, RpcError::unknown_session("x").code);
}

/// Every change to the row's archive reaches a client that only listens.
#[tokio::test]
async fn arming_and_keeping_are_each_published() {
    let gate = Gate::closed();
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        steering_stub_runner(
            "acp",
            Some(gate.clone()),
            SteerLog::answering(SteerAnswer::Injected),
            PromptLog::new(),
        ),
    )]);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    let mut published = async || {
        let mut last = None;
        while let Ok(sent) = events.try_recv() {
            if let Event::SessionChanged(changed) = sent.event {
                last = Some(changed.session.uniji.pending_archive);
            }
        }
        last
    };
    published().await;

    arm(&state, &token).await.expect("arms");
    assert_eq!(published().await, Some(Some(PendingArchive::Armed)));

    keep(&state, &session_id).await.expect("keeps");
    assert_eq!(published().await, Some(None));

    arm(&state, &token).await.expect("arms");
    published().await;
    let steer = PromptRequest::text(session_id.clone(), "and run the tests").steering();
    call(&state, ClientRequest::Prompt(steer))
        .await
        .expect("steers");
    assert_eq!(published().await, Some(None));
    gate.open();
}

#[tokio::test]
async fn a_failed_turn_disarms() {
    let gate = Gate::closed();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        gated_erroring_stub_runner("acp", "expired", gate.clone()),
    )]);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    assert_eq!(
        arm(&state, &token).await.expect("arms").outcome,
        ArchiveSelfOutcome::Armed
    );

    gate.open();

    until_summary(&state, &session_id, |row| row.uniji.last_error.is_some()).await;
    stays_open(&state, &session_id).await;
}

#[tokio::test]
async fn a_new_prompt_disarms() {
    let gate = Gate::closed();
    let state = held(&gate);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await.expect("arms");

    queue_prompt(&state, &session_id, "and one more thing").await;

    until_disarmed(&state, &session_id).await;
    gate.open();
    stays_open(&state, &session_id).await;
}

#[tokio::test]
async fn a_prompt_queued_before_the_call_keeps_the_session() {
    let gate = Gate::closed();
    let state = held(&gate);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    queue_prompt(&state, &session_id, "waiting behind it").await;
    assert_eq!(
        arm(&state, &token).await.expect("arms").outcome,
        ArchiveSelfOutcome::Armed
    );

    gate.open();

    stays_open(&state, &session_id).await;
}

#[tokio::test]
async fn a_steer_disarms() {
    let gate = Gate::closed();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        steering_stub_runner(
            "acp",
            Some(gate.clone()),
            SteerLog::answering(SteerAnswer::Injected),
            PromptLog::new(),
        ),
    )]);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await.expect("arms");

    call(
        &state,
        ClientRequest::Prompt(
            PromptRequest::text(session_id.clone(), "and run the tests").steering(),
        ),
    )
    .await
    .expect("steers");

    assert!(!is_armed(&state, &session_id).await);
    gate.open();
    stays_open(&state, &session_id).await;
}

#[tokio::test]
async fn an_adapter_exit_disarms() {
    let stop = Gate::closed();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        stoppable_runner("acp", Some(Gate::closed()), stop.clone()),
    )]);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await.expect("arms");

    stop.open();

    let lost = until_summary(&state, &session_id, |row| !is_running(row)).await;
    until_disarmed(&state, &session_id).await;
    assert!(lost.uniji.archived_at.is_none());
}

#[tokio::test]
async fn with_no_turn_running_the_call_archives_at_once() {
    let state = idle();
    let (session_id, token) = started(&state).await;

    let answer = arm(&state, &token).await.expect("archives");

    assert_eq!(answer.outcome, ArchiveSelfOutcome::Archived);
    assert!(
        summary(&state, &session_id)
            .await
            .uniji
            .archived_at
            .is_some()
    );
}

#[tokio::test]
async fn a_closed_sessions_token_is_gone() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    call(
        &state,
        ClientRequest::Archive(ArchiveSessionRequest::new(session_id.clone())),
    )
    .await
    .expect("archives");

    let refused = arm(&state, &token).await.expect_err("refused");

    assert!(
        refused.message.contains("this session is gone"),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_client_archive_during_an_armed_turn_cancels_and_archives() {
    let gate = Gate::closed();
    let state = held(&gate);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await.expect("arms");

    call(
        &state,
        ClientRequest::Archive(ArchiveSessionRequest::new(session_id.clone())),
    )
    .await
    .expect("archives");

    let archived = summary(&state, &session_id).await;
    assert!(archived.uniji.archived_at.is_some());
    assert!(!is_armed(&state, &session_id).await);
}

#[tokio::test]
async fn a_token_never_minted_has_no_session() {
    let state = idle();

    let refused = arm(&state, "never minted").await.expect_err("refused");

    assert!(
        refused.message.contains("this session is gone"),
        "{refused:?}"
    );
}

#[tokio::test]
async fn an_unprompted_turn_ending_fires_the_armed_archive() {
    let wake = Wake::new();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        waking_stub_runner(
            "acp",
            None,
            CancelLog::new(),
            wake.clone(),
            PromptLog::new(),
            None,
        ),
    )]);
    let (session_id, token) = started(&state).await;
    let acp_session_id = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .and_then(|entry| entry.acp_session_id.clone())
        .expect("bound");
    wake.start(&acp_session_id).expect("the stub is up");
    until_summary(&state, &session_id, is_running).await;

    assert_eq!(
        arm(&state, &token).await.expect("arms").outcome,
        ArchiveSelfOutcome::Armed
    );
    wake.end(&acp_session_id).expect("the stub is up");

    until_summary(&state, &session_id, |row| row.uniji.archived_at.is_some()).await;
    assert!(!is_armed(&state, &session_id).await);
}

#[tokio::test]
async fn a_refused_prompt_leaves_the_session_armed() {
    let gate = Gate::closed();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        prompt_stub_runner("acp", Some(gate.clone()), PromptLog::imageless()),
    )]);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await.expect("arms");

    let image = ContentBlock::Image(ImageContent::new("UklGRg==", "image/webp"));
    call(
        &state,
        ClientRequest::Prompt(PromptRequest::new(session_id.clone(), vec![image])),
    )
    .await
    .expect_err("this adapter takes no images");

    assert!(is_armed(&state, &session_id).await);
    gate.open();
    until_summary(&state, &session_id, |row| row.uniji.archived_at.is_some()).await;
}

#[tokio::test]
async fn a_steer_the_turn_ends_under_keeps_the_session() {
    let gate = Gate::closed();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        steering_stub_runner(
            "acp",
            Some(gate.clone()),
            SteerLog::answering(SteerAnswer::PromptRequiredAfterTurn),
            PromptLog::new(),
        ),
    )]);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await.expect("arms");

    call(
        &state,
        ClientRequest::Prompt(
            PromptRequest::text(session_id.clone(), "and run the tests").steering(),
        ),
    )
    .await
    .expect("answered");

    stays_open(&state, &session_id).await;
}

#[tokio::test]
async fn the_call_waits_for_a_prompt_being_admitted() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    let admission = state.sessions.lock().await[&session_id].admission.clone();
    let admitting = admission.read().await;

    let call = tokio::spawn({
        let state = state.clone();
        async move { arm(&state, &token).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert!(!call.is_finished());
    assert!(
        summary(&state, &session_id)
            .await
            .uniji
            .archived_at
            .is_none()
    );
    drop(admitting);
    tokio::time::timeout(SOON, call)
        .await
        .expect("answered once admission is free")
        .expect("does not panic")
        .expect("archives");
}

fn held_at(dir: &std::path::Path, gate: &Gate) -> Arc<SharedState> {
    let (state, _events) = harness_at(
        dir.to_path_buf(),
        vec![(
            "claude".to_string(),
            cancellable_stub_runner("acp", Some(gate.clone()), CancelLog::new()),
        )],
    );
    state
}

/// An adapter host keeps the turn across a restart, so the next daemon must
/// still owe its archive.
#[tokio::test]
async fn an_arm_survives_a_restart() {
    let dir = tempfile::tempdir().expect("temp dir");
    let gate = Gate::closed();
    let session_id = {
        let state = held_at(dir.path(), &gate);
        let (session_id, token) = started(&state).await;
        prompt(&state, &session_id, "work").await;
        assert_eq!(
            arm(&state, &token).await.expect("arms").outcome,
            ArchiveSelfOutcome::Armed
        );
        session_id
    };

    let (restored, _unsettled) = restore_unsettled(dir.path()).await;

    assert!(restored.sessions[&session_id].is_archive_armed());
    gate.open();
}

#[tokio::test]
async fn a_disarm_survives_a_restart() {
    let dir = tempfile::tempdir().expect("temp dir");
    let gate = Gate::closed();
    let session_id = {
        let state = held_at(dir.path(), &gate);
        let (session_id, token) = started(&state).await;
        prompt(&state, &session_id, "work").await;
        arm(&state, &token).await.expect("arms");
        queue_prompt(&state, &session_id, "one more thing").await;
        assert!(!is_armed(&state, &session_id).await);
        session_id
    };

    let (restored, _unsettled) = restore_unsettled(dir.path()).await;

    assert!(!restored.sessions[&session_id].is_archive_armed());
    gate.open();
}

#[tokio::test]
async fn a_person_keeping_a_session_survives_a_restart() {
    let dir = tempfile::tempdir().expect("temp dir");
    let gate = Gate::closed();
    let session_id = {
        let state = held_at(dir.path(), &gate);
        let (session_id, token) = started(&state).await;
        prompt(&state, &session_id, "work").await;
        arm(&state, &token).await.expect("arms");
        keep(&state, &session_id).await.expect("keeps");
        session_id
    };

    let (restored, _unsettled) = restore_unsettled(dir.path()).await;

    assert!(!restored.sessions[&session_id].is_archive_armed());
    gate.open();
}
