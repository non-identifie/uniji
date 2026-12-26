//! `needs_user` as the daemon serves it: a turn really held open, so what the
//! call does during the turn and after it are staged rather than raced.
//! The protocol's session-setup page § The attention tool

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use serde_json::Value;
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::restore::restore;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    CancelLog, Gate, PermissionLog, PromptLog, SteerAnswer, SteerLog, StubProposal, Wake,
    asking_stub_runner, brief_stub_runner, cancellable_stub_runner, gated_erroring_stub_runner,
    harness, harness_at, steering_stub_runner, stoppable_runner, stub_runner, waking_stub_runner,
};
use uniji_protocol::daemon::DaemonRequest;
use uniji_protocol::daemon::{NeedsUserRequest, NeedsUserResponse};
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::{
    RpcError, error_code,
    event::Event,
    permission::RespondPermissionRequest,
    prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt, name_sender},
    request::ClientRequest,
    session::{
        ArchiveSessionRequest, AttentionRequest, CloseSessionRequest, DismissAttentionRequest,
        ListSessionsRequest, ListSessionsResponse, MarkReadRequest, NewSessionRequest,
        NewSessionResponse, SessionArchiveFilter, SessionId, SessionInfo, SessionState,
    },
};

const SOON: Duration = Duration::from_secs(5);
const REASON: &str = "The draft is ready for a read";

async fn call(state: &Arc<SharedState>, request: ClientRequest) -> Result<Value, RpcError> {
    handle_request(request, state).await
}

async fn started(state: &Arc<SharedState>) -> (SessionId, String) {
    let created = call(
        state,
        ClientRequest::NewSession(NewSessionRequest::default()),
    )
    .await
    .expect("starts");
    let session_id = serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string();
    let tokens = state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    tokens.bind(&token, session_id.clone());
    (session_id, token)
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
    let (state, session_id, text) = (state.clone(), session_id.to_string(), text.to_string());
    tokio::spawn(async move { prompt(&state, &session_id, &text).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
}

/// An agent calls the tool from inside its turn, so the turn's start is behind
/// the call. A prompt's answer can come before that start, which the stub cannot
/// signal.
async fn prompt_and_start(state: &Arc<SharedState>, session_id: &str, text: &str) {
    prompt(state, session_id, text).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
}

async fn ask(
    state: &Arc<SharedState>,
    token: &str,
    reason: &str,
    details: Option<&str>,
) -> Result<NeedsUserResponse, RpcError> {
    let answer = handle_daemon_request(
        DaemonRequest::NeedsUser(NeedsUserRequest {
            token: token.to_string(),
            reason: reason.to_string(),
            details: details.map(str::to_string),
        }),
        state,
    )
    .await?;
    Ok(serde_json::from_value(answer).expect("decodes"))
}

async fn needs_user(state: &Arc<SharedState>, token: &str, reason: &str) -> Result<(), RpcError> {
    ask(state, token, reason, None).await.map(|_| ())
}

async fn dismiss(state: &Arc<SharedState>, session_id: &str, reason: &str) {
    let answer = call(
        state,
        ClientRequest::DismissAttention(DismissAttentionRequest {
            session_id: session_id.to_string(),
            reason: reason.to_string(),
        }),
    )
    .await
    .expect("answers");
    assert_eq!(answer, serde_json::json!({}));
}

/// What the row says a person is asked: the reason, and the details beside it.
async fn asked(
    state: &Arc<SharedState>,
    session_id: &str,
) -> (Option<String>, Option<AttentionRequest>) {
    let row = summary(state, session_id).await.uniji;
    (row.needs_user, row.attention)
}

fn request(reason: &str, details: Option<&str>) -> (Option<String>, Option<AttentionRequest>) {
    let attention = AttentionRequest {
        details: details.map(str::to_string),
    };
    (Some(reason.to_string()), Some(attention))
}

async fn is_silenced(state: &Arc<SharedState>, token: &str, reason: &str) -> bool {
    ask(state, token, reason, None)
        .await
        .expect("answers")
        .dismissed
}

async fn summary(state: &Arc<SharedState>, session_id: &str) -> SessionInfo {
    let listed = call(
        state,
        ClientRequest::ListSessions(
            ListSessionsRequest::default().archived(SessionArchiveFilter::Include),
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

fn is_idle(row: &SessionInfo) -> bool {
    *row.status() == SessionState::Idle
}

fn is_running(row: &SessionInfo) -> bool {
    *row.status() == SessionState::Running
}

fn held(gate: &Gate) -> Arc<SharedState> {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(gate.clone()), CancelLog::new()),
    )]);
    state
}

fn held_briefly(gate: &Gate) -> Arc<SharedState> {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        brief_stub_runner("acp", Some(gate.clone())),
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

#[tokio::test]
async fn a_call_during_a_turn_reads_once_the_turn_ends() {
    let gate = Gate::closed();
    let state = held_briefly(&gate);
    let (session_id, token) = started(&state).await;
    prompt_and_start(&state, &session_id, "work").await;

    needs_user(&state, &token, REASON).await.expect("declares");

    let during = summary(&state, &session_id).await;
    assert_eq!(*during.status(), SessionState::Running);
    assert_eq!(during.uniji.needs_user.as_deref(), Some(REASON));
    gate.open();
    let after = until_summary(&state, &session_id, is_idle).await;
    assert_eq!(after.uniji.needs_user.as_deref(), Some(REASON));
}

/// What the agent's announcement of a call records, as the fold would.
async fn announce_call(state: &Arc<SharedState>, session_id: &str, id: &str, name: &str) {
    let transcript = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .expect("listed")
        .transcript
        .clone();
    let call = v2::ToolCallUpdate::new(id.to_string()).name(name.to_string());
    uniji_daemon::session_file::record_entry(state, session_id, &transcript, |_| {
        EntryBody::ToolCallUpdate(call)
    })
    .await;
}

#[tokio::test]
async fn a_call_started_after_it_in_the_turn_clears_it_when_the_turn_ends() {
    let gate = Gate::closed();
    let state = held(&gate);
    let (session_id, token) = started(&state).await;
    prompt_and_start(&state, &session_id, "work").await;
    needs_user(&state, &token, REASON).await.expect("declares");

    gate.open();

    // The stub runs a tool call past the gate.
    until_summary(&state, &session_id, |row| {
        is_idle(row) && row.uniji.needs_user.is_none()
    })
    .await;
}

#[tokio::test]
async fn its_own_call_announced_late_keeps_it() {
    let gate = Gate::closed();
    let state = held_briefly(&gate);
    let (session_id, token) = started(&state).await;
    prompt_and_start(&state, &session_id, "work").await;
    needs_user(&state, &token, REASON).await.expect("declares");

    announce_call(
        &state,
        &session_id,
        "toolu_1",
        "mcp__uniji__request_attention",
    )
    .await;

    gate.open();
    let after = until_summary(&state, &session_id, is_idle).await;
    assert_eq!(after.uniji.needs_user.as_deref(), Some(REASON));
}

#[tokio::test]
async fn a_prompted_turn_starting_after_the_call_clears_it() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    needs_user(&state, &token, REASON).await.expect("declares");
    assert_eq!(
        summary(&state, &session_id)
            .await
            .uniji
            .needs_user
            .as_deref(),
        Some(REASON)
    );

    prompt(&state, &session_id, "the PR is merged").await;

    until_summary(&state, &session_id, |row| row.uniji.needs_user.is_none()).await;
}

#[tokio::test]
async fn an_unprompted_turn_starting_after_the_call_clears_it() {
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
    needs_user(&state, &token, REASON).await.expect("declares");
    let acp_session_id = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .and_then(|entry| entry.acp_session_id.clone())
        .expect("bound");

    wake.start(&acp_session_id).expect("the stub is up");

    until_summary(&state, &session_id, |row| {
        is_running(row) && row.uniji.needs_user.is_none()
    })
    .await;
}

#[tokio::test]
async fn a_prompt_queued_before_the_call_clears_it_when_it_starts() {
    let gate = Gate::closed();
    let state = held(&gate);
    let (session_id, token) = started(&state).await;
    prompt_and_start(&state, &session_id, "work").await;
    queue_prompt(&state, &session_id, "waiting behind it").await;
    needs_user(&state, &token, REASON).await.expect("declares");
    assert_eq!(
        summary(&state, &session_id)
            .await
            .uniji
            .needs_user
            .as_deref(),
        Some(REASON)
    );

    gate.open();

    until_summary(&state, &session_id, |row| row.uniji.needs_user.is_none()).await;
}

#[tokio::test]
async fn a_queued_prompt_never_shows_the_ending_turn_as_awaited() {
    let gate = Gate::closed();
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        cancellable_stub_runner("acp", Some(gate.clone()), CancelLog::new()),
    )]);
    let (session_id, token) = started(&state).await;
    prompt_and_start(&state, &session_id, "work").await;
    queue_prompt(&state, &session_id, "waiting behind it").await;
    needs_user(&state, &token, REASON).await.expect("declares");
    while events.try_recv().is_ok() {}

    gate.open();

    until_summary(&state, &session_id, |row| row.uniji.needs_user.is_none()).await;
    while let Ok(sequenced) = events.try_recv() {
        if let Event::SessionChanged(params) = sequenced.event {
            assert_eq!(params.session.uniji.needs_user, None);
        }
    }
}

async fn prompt_recorded_at(state: &Arc<SharedState>, session_id: &str) -> u64 {
    let transcript = state.sessions.lock().await[session_id].transcript.clone();
    let entries = transcript.lock().await;
    entries
        .iter()
        .find(|entry| matches!(entry.body, EntryBody::UserMessage(_)))
        .expect("the prompt is recorded")
        .recorded_at
}

#[tokio::test]
async fn a_prompt_sets_when_a_person_last_wrote_and_a_restart_keeps_it() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (session_id, recorded_at) = {
        let state = stub_at(dir.path());
        let (session_id, _token) = started(&state).await;
        assert_eq!(
            summary(&state, &session_id).await.uniji.last_prompt_at,
            None
        );
        prompt(&state, &session_id, "work").await;
        assert!(
            summary(&state, &session_id)
                .await
                .uniji
                .last_prompt_at
                .is_some()
        );
        let recorded_at = prompt_recorded_at(&state, &session_id).await;
        (session_id, recorded_at)
    };

    let restored = restore(dir.path()).await;

    assert_eq!(
        restored.sessions[&session_id].last_prompt_at,
        Some(recorded_at)
    );
}

#[tokio::test]
async fn a_steer_clears_it() {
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
    prompt_and_start(&state, &session_id, "work").await;
    needs_user(&state, &token, REASON).await.expect("declares");

    call(
        &state,
        ClientRequest::Prompt(
            PromptRequest::text(session_id.clone(), "and run the tests").steering(),
        ),
    )
    .await
    .expect("steers");

    assert_eq!(summary(&state, &session_id).await.uniji.needs_user, None);
    gate.open();
}

#[tokio::test]
async fn a_cancel_clears_it() {
    let gate = Gate::closed();
    let state = held(&gate);
    let (session_id, token) = started(&state).await;
    prompt_and_start(&state, &session_id, "work").await;
    needs_user(&state, &token, REASON).await.expect("declares");

    uniji_daemon::ipc::cancel_session(CancelSessionNotification::new(session_id.clone()), &state)
        .await
        .expect("cancels");

    assert_eq!(summary(&state, &session_id).await.uniji.needs_user, None);
}

#[tokio::test]
async fn a_failed_turn_clears_it() {
    let gate = Gate::closed();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        gated_erroring_stub_runner("acp", "expired", gate.clone()),
    )]);
    let (session_id, token) = started(&state).await;
    prompt_and_start(&state, &session_id, "work").await;
    needs_user(&state, &token, REASON).await.expect("declares");

    gate.open();

    until_summary(&state, &session_id, |row| {
        row.uniji.last_error.is_some() && row.uniji.needs_user.is_none()
    })
    .await;
}

#[tokio::test]
async fn an_adapter_exit_clears_it() {
    let stop = Gate::closed();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        stoppable_runner("acp", Some(Gate::closed()), stop.clone()),
    )]);
    let (session_id, token) = started(&state).await;
    prompt_and_start(&state, &session_id, "work").await;
    needs_user(&state, &token, REASON).await.expect("declares");

    stop.open();

    until_summary(&state, &session_id, |row| {
        !is_running(row) && row.uniji.needs_user.is_none()
    })
    .await;
}

#[tokio::test]
async fn close_clears_it() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    needs_user(&state, &token, REASON).await.expect("declares");

    call(
        &state,
        ClientRequest::Close(CloseSessionRequest::new(session_id.clone())),
    )
    .await
    .expect("closes");

    until_summary(&state, &session_id, |row| row.uniji.needs_user.is_none()).await;
}

#[tokio::test]
async fn archive_clears_it() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    needs_user(&state, &token, REASON).await.expect("declares");

    call(
        &state,
        ClientRequest::Archive(ArchiveSessionRequest::new(session_id.clone())),
    )
    .await
    .expect("archives");

    until_summary(&state, &session_id, |row| row.uniji.needs_user.is_none()).await;
}

#[tokio::test]
async fn mark_read_leaves_it() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    needs_user(&state, &token, REASON).await.expect("declares");

    call(
        &state,
        ClientRequest::MarkRead(MarkReadRequest {
            session_id: session_id.clone(),
        }),
    )
    .await
    .expect("marks read");

    assert_eq!(
        summary(&state, &session_id)
            .await
            .uniji
            .needs_user
            .as_deref(),
        Some(REASON)
    );
}

#[tokio::test]
async fn answering_an_ask_in_the_calling_turn_clears_it() {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        asking_stub_runner("acp", PermissionLog::new(), StubProposal::default()),
    )]);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "merge it").await;
    let permission_id = tokio::time::timeout(SOON, async {
        loop {
            if let Some(asked) = state.asks.permissions.pending_for(&session_id).pop() {
                return asked.permission_id;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the agent asks");
    needs_user(&state, &token, REASON).await.expect("declares");

    call(
        &state,
        ClientRequest::RespondPermission(RespondPermissionRequest {
            permission_id,
            outcome: v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new(
                "allow",
            )),
        }),
    )
    .await
    .expect("answers");

    until_summary(&state, &session_id, |row| {
        is_idle(row) && row.uniji.needs_user.is_none()
    })
    .await;
}

#[tokio::test]
async fn a_repeat_replaces_the_reason() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    needs_user(&state, &token, REASON).await.expect("declares");

    needs_user(&state, &token, "The draft needs a pick between two titles")
        .await
        .expect("replaces");

    assert_eq!(
        summary(&state, &session_id)
            .await
            .uniji
            .needs_user
            .as_deref(),
        Some("The draft needs a pick between two titles")
    );
}

#[tokio::test]
async fn refuses_an_empty_a_multiline_and_an_overlong_reason() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    let overlong = "é".repeat(201);

    for reason in ["", "   ", "one\ntwo", "one\rtwo", overlong.as_str()] {
        let refused = needs_user(&state, &token, reason)
            .await
            .expect_err("refused");
        assert_eq!(refused.code, error_code::INVALID_PARAMS, "{reason:?}");
    }
    assert_eq!(summary(&state, &session_id).await.uniji.needs_user, None);

    needs_user(&state, &token, &"é".repeat(200))
        .await
        .expect("200 characters fit, counted in characters");
}

#[tokio::test]
async fn a_closed_sessions_token_is_gone() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    call(
        &state,
        ClientRequest::Archive(ArchiveSessionRequest::new(session_id)),
    )
    .await
    .expect("archives");

    let refused = needs_user(&state, &token, REASON)
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert!(refused.message.contains("this session is gone"));
}

#[tokio::test]
async fn an_unbound_token_is_gone() {
    let state = idle();

    let refused = needs_user(&state, "no such token", REASON)
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
}

fn stub_at(dir: &std::path::Path) -> Arc<SharedState> {
    let (state, _events) = harness_at(
        dir.to_path_buf(),
        vec![(
            "claude".to_string(),
            stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
        )],
    );
    state
}

#[tokio::test]
async fn it_survives_a_restart() {
    let dir = tempfile::tempdir().expect("temp dir");
    let session_id = {
        let state = stub_at(dir.path());
        let (session_id, token) = started(&state).await;
        needs_user(&state, &token, REASON).await.expect("declares");
        session_id
    };

    let restored = restore(dir.path()).await;

    assert_eq!(
        restored.sessions[&session_id].attention.reason(),
        Some(REASON)
    );
}

#[tokio::test]
async fn a_clear_survives_a_restart() {
    let dir = tempfile::tempdir().expect("temp dir");
    let session_id = {
        let state = stub_at(dir.path());
        let (session_id, token) = started(&state).await;
        needs_user(&state, &token, REASON).await.expect("declares");
        prompt(&state, &session_id, "the PR is merged").await;
        until_summary(&state, &session_id, |row| row.uniji.needs_user.is_none()).await;
        session_id
    };

    let restored = restore(dir.path()).await;

    assert_eq!(restored.sessions[&session_id].attention.reason(), None);
}

#[tokio::test]
async fn details_sit_beside_the_reason_and_a_repeat_replaces_both() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    ask(&state, &token, REASON, Some("**Two** titles are left"))
        .await
        .expect("declares");
    assert_eq!(
        asked(&state, &session_id).await,
        request(REASON, Some("**Two** titles are left"))
    );

    needs_user(&state, &token, "Pick a title")
        .await
        .expect("replaces");

    assert_eq!(
        asked(&state, &session_id).await,
        request("Pick a title", None)
    );
}

#[tokio::test]
async fn refuses_empty_and_overlong_details() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    let overlong = "é".repeat(2_001);

    for details in ["", " \n ", overlong.as_str()] {
        let refused = ask(&state, &token, REASON, Some(details))
            .await
            .expect_err("refused");
        assert_eq!(refused.code, error_code::INVALID_PARAMS);
    }
    assert_eq!(asked(&state, &session_id).await, (None, None));

    ask(&state, &token, REASON, Some(&"é".repeat(2_000)))
        .await
        .expect("2,000 characters fit, counted in characters");
}

#[tokio::test]
async fn a_dismissal_clears_the_row_and_tells_every_client() {
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
    )]);
    let (session_id, token) = started(&state).await;
    ask(&state, &token, REASON, Some("Read it"))
        .await
        .expect("declares");
    while events.try_recv().is_ok() {}

    dismiss(&state, &session_id, REASON).await;

    assert_eq!(asked(&state, &session_id).await, (None, None));
    let Event::SessionChanged(changed) = events.try_recv().expect("published").event else {
        panic!("the row is published");
    };
    assert_eq!(changed.session.uniji.needs_user, None);
    assert_eq!(changed.session.uniji.attention, None);
}

#[tokio::test]
async fn a_dismissal_naming_another_reason_changes_nothing() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    dismiss(&state, &session_id, REASON).await;
    needs_user(&state, &token, REASON).await.expect("declares");

    dismiss(&state, &session_id, "Pick a title").await;

    assert_eq!(asked(&state, &session_id).await, request(REASON, None));
    assert!(!is_silenced(&state, &token, "Pick a title").await);
}

#[tokio::test]
async fn dismissing_in_an_unknown_session_is_refused() {
    let refused = call(
        &idle(),
        ClientRequest::DismissAttention(DismissAttentionRequest {
            session_id: "nope".to_string(),
            reason: REASON.to_string(),
        }),
    )
    .await
    .expect_err("refused");

    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn a_dismissed_reason_repeated_stays_silent_and_says_so() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    needs_user(&state, &token, REASON).await.expect("declares");
    dismiss(&state, &session_id, REASON).await;

    let answer = ask(&state, &token, REASON, Some("Now with details"))
        .await
        .expect("answers");

    assert!(answer.dismissed);
    assert_eq!(asked(&state, &session_id).await, (None, None));
}

#[tokio::test]
async fn a_new_reason_shows_and_replaces_the_dismissal() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    needs_user(&state, &token, REASON).await.expect("declares");
    dismiss(&state, &session_id, REASON).await;

    assert!(!is_silenced(&state, &token, "Pick a title").await);
    assert_eq!(
        asked(&state, &session_id).await,
        request("Pick a title", None)
    );
    assert!(!is_silenced(&state, &token, REASON).await);
}

#[tokio::test]
async fn a_persons_prompt_ends_the_dismissal() {
    let state = idle();
    let (session_id, token) = started(&state).await;
    needs_user(&state, &token, REASON).await.expect("declares");
    dismiss(&state, &session_id, REASON).await;

    prompt(&state, &session_id, "go on").await;
    until_summary(&state, &session_id, is_idle).await;

    assert!(!is_silenced(&state, &token, REASON).await);
    assert_eq!(asked(&state, &session_id).await, request(REASON, None));
}

fn steerable(gate: &Gate) -> Arc<SharedState> {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        steering_stub_runner(
            "acp",
            Some(gate.clone()),
            SteerLog::answering(SteerAnswer::Injected),
            PromptLog::new(),
        ),
    )]);
    state
}

#[tokio::test]
async fn a_persons_steer_ends_the_dismissal() {
    let gate = Gate::closed();
    let state = steerable(&gate);
    let (session_id, token) = started(&state).await;
    prompt_and_start(&state, &session_id, "work").await;
    needs_user(&state, &token, REASON).await.expect("declares");
    dismiss(&state, &session_id, REASON).await;
    assert!(is_silenced(&state, &token, REASON).await);

    call(
        &state,
        ClientRequest::Prompt(PromptRequest::text(session_id, "and run the tests").steering()),
    )
    .await
    .expect("steers");

    assert!(!is_silenced(&state, &token, REASON).await);
    gate.open();
}

#[tokio::test]
async fn another_sessions_message_keeps_the_dismissal() {
    let gate = Gate::closed();
    let state = steerable(&gate);
    let (session_id, token) = started(&state).await;
    let (other, _) = started(&state).await;
    needs_user(&state, &token, REASON).await.expect("declares");
    dismiss(&state, &session_id, REASON).await;

    for steering in [false, true] {
        let mut message = PromptRequest::text(session_id.clone(), "any news?");
        if steering {
            message = message.steering();
        }
        name_sender(&mut message.meta, other.clone());
        call(&state, ClientRequest::Prompt(message))
            .await
            .expect("delivers");
        until_summary(&state, &session_id, is_running).await;
        assert!(is_silenced(&state, &token, REASON).await, "{steering}");
    }
    gate.open();
}

#[tokio::test]
async fn a_dismissal_survives_a_restart() {
    let dir = tempfile::tempdir().expect("temp dir");
    let session_id = {
        let state = stub_at(dir.path());
        let (session_id, token) = started(&state).await;
        ask(&state, &token, REASON, Some("Read it"))
            .await
            .expect("declares");
        dismiss(&state, &session_id, REASON).await;
        session_id
    };
    let state = stub_at(dir.path());
    let restored = restore(dir.path()).await;
    state.sessions.lock().await.extend(restored.sessions);
    let tokens = state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    tokens.bind(&token, session_id.clone());

    assert!(is_silenced(&state, &token, REASON).await);

    assert_eq!(asked(&state, &session_id).await, (None, None));
}

#[tokio::test]
async fn details_survive_a_restart() {
    let dir = tempfile::tempdir().expect("temp dir");
    let session_id = {
        let state = stub_at(dir.path());
        let (session_id, token) = started(&state).await;
        ask(&state, &token, REASON, Some("Read it"))
            .await
            .expect("declares");
        session_id
    };

    let restored = restore(dir.path()).await;

    let request = restored.sessions[&session_id]
        .attention
        .request()
        .expect("still open");
    assert_eq!(request.details.as_deref(), Some("Read it"));
}

fn set_read_only(path: &std::path::Path, read_only: bool) {
    let mut permissions = std::fs::metadata(path)
        .expect("the session file")
        .permissions();
    permissions.set_readonly(read_only);
    std::fs::set_permissions(path, permissions).expect("permissions change");
}

#[tokio::test]
async fn a_dismissal_that_cannot_be_saved_is_refused_and_leaves_the_request() {
    let dir = tempfile::tempdir().expect("temp dir");
    let state = stub_at(dir.path());
    let (session_id, token) = started(&state).await;
    needs_user(&state, &token, REASON).await.expect("declares");
    let file = dir
        .path()
        .join(uniji_daemon::session_file::transcript_file_name(
            &session_id,
        ));

    set_read_only(&file, true);
    let refused = call(
        &state,
        ClientRequest::DismissAttention(DismissAttentionRequest {
            session_id: session_id.clone(),
            reason: REASON.to_string(),
        }),
    )
    .await
    .expect_err("refused");
    set_read_only(&file, false);

    assert_eq!(refused.code, error_code::INTERNAL_ERROR);
    assert_eq!(asked(&state, &session_id).await, request(REASON, None));
}
