//! Closing, resuming and deleting a session: the protocol's session-setup page.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use serde_json::Value;
use tokio::sync::broadcast::{self, error::TryRecvError};
use uniji_daemon::adapter::fail_adapter_sessions;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::lifecycle::{CloseReason, Lifecycle};
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::restore::restore;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    LifecycleLog, archiving_stub_runner, harness, harness_at, lifecycle_stub_runner, stub_runner,
};
use uniji_protocol::{
    RpcError, error_code,
    event::Event,
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        ArchiveSessionRequest, CloseSessionRequest, DeleteSessionRequest, ListSessionsRequest,
        ListSessionsResponse, NewSessionRequest, NewSessionResponse, OpenSessionRequest,
        ResumeSessionRequest, SessionArchiveFilter, SessionId, SessionInfo, SessionState,
        UnarchiveSessionRequest,
    },
};

const SOON: Duration = Duration::from_secs(5);
const NONE: [String; 0] = [];

fn daemon() -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    harness(vec![(
        "claude".to_string(),
        stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
    )])
}

fn daemon_at(dir: PathBuf) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    harness_at(
        dir,
        vec![(
            "claude".to_string(),
            stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
        )],
    )
}

async fn call(state: &Arc<SharedState>, request: ClientRequest) -> Result<Value, RpcError> {
    handle_request(request, state).await
}

async fn new_session(state: &Arc<SharedState>) -> SessionId {
    let created = call(
        state,
        ClientRequest::NewSession(NewSessionRequest::default()),
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn close(state: &Arc<SharedState>, session_id: &str) -> Result<Value, RpcError> {
    call(
        state,
        ClientRequest::Close(CloseSessionRequest::new(session_id.to_string())),
    )
    .await
}

async fn resume(state: &Arc<SharedState>, session_id: &str) -> Result<Value, RpcError> {
    call(
        state,
        ClientRequest::Resume(ResumeSessionRequest {
            system_prompt: None,
            mcp_servers: None,
            additional_directories: None,
            session_id: session_id.to_string(),
            replay_from: None,
            config_options: Vec::new(),
        }),
    )
    .await
}

async fn delete(state: &Arc<SharedState>, session_id: &str) -> Result<Value, RpcError> {
    call(
        state,
        ClientRequest::Delete(DeleteSessionRequest::new(session_id.to_string())),
    )
    .await
}

async fn listed(state: &Arc<SharedState>, filter: SessionArchiveFilter) -> Vec<SessionId> {
    let result = call(
        state,
        ClientRequest::ListSessions(ListSessionsRequest::default().archived(filter)),
    )
    .await
    .expect("listing always answers");
    serde_json::from_value::<ListSessionsResponse>(result)
        .expect("decodes")
        .sessions
        .into_iter()
        .map(|session| session.id)
        .collect()
}

async fn is_bound(state: &Arc<SharedState>, session_id: &str) -> bool {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .is_some_and(|entry| entry.prompt_tx.is_some())
}

async fn next_event(
    events: &mut broadcast::Receiver<SequencedEvent>,
    wanted: impl Fn(&Event) -> bool,
) -> Event {
    tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the bus stays open").event;
            if wanted(&event) {
                return event;
            }
        }
    })
    .await
    .expect("the event arrives")
}

#[tokio::test]
async fn an_archived_session_leaves_the_active_list_and_lists_as_closed() {
    let (state, mut events) = daemon();
    let session_id = new_session(&state).await;

    archive(&state, &session_id).await.expect("closes");

    assert_eq!(listed(&state, SessionArchiveFilter::Exclude).await, NONE);
    assert_eq!(
        listed(&state, SessionArchiveFilter::Only).await,
        std::slice::from_ref(&session_id)
    );
    assert!(!is_bound(&state, &session_id).await);
    let Event::SessionChanged(changed) = next_event(&mut events, |event| {
        matches!(event, Event::SessionChanged(changed) if changed.session.uniji.archived_at.is_some())
    })
    .await
    else {
        unreachable!("filtered to session_changed");
    };
    assert_eq!(changed.session.id, session_id);
}

/// `docs/protocol/session-setup.md` § Listing sessions
#[tokio::test]
async fn acps_archived_filter_answers_its_rows_and_absent_is_exclude() {
    let (state, _events) = daemon();
    let filed = new_session(&state).await;
    let kept = new_session(&state).await;
    archive(&state, &filed).await.expect("closes");

    let plain = call(
        &state,
        ClientRequest::ListSessions(ListSessionsRequest::default()),
    )
    .await
    .expect("listing always answers");
    let plain: Vec<SessionId> = serde_json::from_value::<ListSessionsResponse>(plain)
        .expect("decodes")
        .sessions
        .into_iter()
        .map(|session| session.id)
        .collect();
    assert_eq!(plain, std::slice::from_ref(&kept));
    assert_eq!(
        listed(&state, SessionArchiveFilter::Exclude).await,
        std::slice::from_ref(&kept)
    );
    assert_eq!(
        listed(&state, SessionArchiveFilter::Only).await,
        std::slice::from_ref(&filed)
    );
    let mut every = listed(&state, SessionArchiveFilter::Include).await;
    every.sort();
    let mut both = [filed, kept];
    both.sort();
    assert_eq!(every, both);
}

#[tokio::test]
async fn archiving_an_unbound_session_files_it_and_ends_no_session() {
    let (state, mut events) = daemon();
    let session_id = new_session(&state).await;
    let (adapter, generation) = {
        let sessions = state.sessions.lock().await;
        let entry = &sessions[&session_id];
        (entry.adapter.clone(), entry.generation)
    };
    fail_adapter_sessions(&state, &adapter, generation, "the adapter went away").await;
    let mut hooks = state.lifecycle_tx.subscribe();
    assert!(
        !is_bound(&state, &session_id).await,
        "an adapter exit unbinds it"
    );

    archive(&state, &session_id).await.expect("closes");

    assert_eq!(
        listed(&state, SessionArchiveFilter::Only).await,
        std::slice::from_ref(&session_id)
    );
    next_event(&mut events, |event| {
        matches!(event, Event::SessionChanged(changed) if changed.session.uniji.archived_at.is_some())
    })
    .await;
    let raised = hooks.try_recv();
    assert!(
        matches!(raised, Ok(Lifecycle::SessionArchived(_))),
        "{raised:?}"
    );
    // Empty, not lagged: no agent was released, so no SessionEnd hook.
    let after = hooks.try_recv();
    assert!(matches!(after, Err(TryRecvError::Empty)), "{after:?}");
}

#[tokio::test]
async fn archiving_a_lost_session_publishes_it_asleep() {
    let (state, mut events) = daemon();
    let session_id = new_session(&state).await;
    let (adapter, generation) = {
        let sessions = state.sessions.lock().await;
        let entry = &sessions[&session_id];
        (entry.adapter.clone(), entry.generation)
    };
    fail_adapter_sessions(&state, &adapter, generation, "the adapter went away").await;

    archive(&state, &session_id).await.expect("closes");

    let Event::SessionChanged(changed) = next_event(&mut events, |event| {
        matches!(event, Event::SessionChanged(changed) if changed.session.uniji.archived_at.is_some())
    })
    .await
    else {
        unreachable!("filtered to session_changed");
    };
    assert_eq!(
        *changed.session.status(),
        SessionState::Asleep,
        "a close is not an adapter exit, whatever came before it"
    );
}

#[tokio::test]
async fn an_adapter_exit_after_a_close_leaves_the_session_asleep() {
    let (state, _events) = daemon();
    let session_id = new_session(&state).await;
    let (adapter, generation) = {
        let sessions = state.sessions.lock().await;
        let entry = &sessions[&session_id];
        (entry.adapter.clone(), entry.generation)
    };
    close(&state, &session_id).await.expect("closes");
    let mut hooks = state.lifecycle_tx.subscribe();

    fail_adapter_sessions(&state, &adapter, generation, "the adapter went away").await;

    assert!(
        !state.sessions.lock().await[&session_id].errored,
        "a closed session had no agent left to lose"
    );
    assert!(
        hooks.try_recv().is_err(),
        "its close already emitted the one SessionEnd hook"
    );
}

#[tokio::test]
async fn closing_sends_acp_close_only_when_the_adapter_advertises_it() {
    let advertising = LifecycleLog::new();
    let silent = LifecycleLog::new();
    let (state, _events) = harness(vec![
        (
            "closable".to_string(),
            lifecycle_stub_runner("acp", advertising.clone(), true),
        ),
        (
            "plain".to_string(),
            lifecycle_stub_runner("plain", silent.clone(), false),
        ),
    ]);
    for adapter in ["closable", "plain"] {
        let created = call(
            &state,
            ClientRequest::NewSession(
                NewSessionRequest {
                    cwd: None,
                    config_options: Vec::new(),
                    ..NewSessionRequest::default()
                }
                .with_adapter(adapter.to_string()),
            ),
        )
        .await
        .expect("starts");
        let id = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        close(&state, &id).await.expect("closes");
    }

    tokio::time::timeout(SOON, async {
        while advertising.closed().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the advertising adapter is sent session/close");
    assert_eq!(advertising.closed(), ["acp-1"]);
    assert_eq!(silent.closed(), NONE);
}

#[tokio::test]
async fn an_archived_session_stays_archived_across_a_restart() {
    let dir = tempfile::tempdir().expect("temp dir");
    let session_id = {
        let (state, _events) = daemon_at(dir.path().to_path_buf());
        let session_id = new_session(&state).await;
        archive(&state, &session_id).await.expect("closes");
        session_id
    };

    let restored = restore(dir.path()).await;
    let entry = restored.sessions.get(&session_id).expect("it restores");
    assert!(entry.archived_at.is_some());
}

#[tokio::test]
async fn a_resumed_session_stays_active_across_a_restart() {
    let dir = tempfile::tempdir().expect("temp dir");
    let session_id = {
        let (state, _events) = daemon_at(dir.path().to_path_buf());
        let session_id = new_session(&state).await;
        close(&state, &session_id).await.expect("closes");
        resume(&state, &session_id).await.expect("resumes");
        session_id
    };

    let restored = restore(dir.path()).await;
    assert_eq!(restored.sessions[&session_id].archived_at, None);
}

#[tokio::test]
async fn resuming_returns_the_session_to_the_active_list_and_binds_nothing_until_a_prompt() {
    let (state, _events) = daemon();
    let session_id = new_session(&state).await;
    close(&state, &session_id).await.expect("closes");

    resume(&state, &session_id).await.expect("resumes");

    assert_eq!(
        listed(&state, SessionArchiveFilter::Exclude).await,
        std::slice::from_ref(&session_id)
    );
    assert!(
        !is_bound(&state, &session_id).await,
        "a resume binds nothing"
    );
    call(
        &state,
        ClientRequest::Prompt(PromptRequest::text(session_id.clone(), "hello".to_string())),
    )
    .await
    .expect("accepted");
    assert!(is_bound(&state, &session_id).await, "the prompt binds");
}

#[tokio::test]
async fn resuming_an_active_session_changes_nothing() {
    let (state, _events) = daemon();
    let session_id = new_session(&state).await;

    resume(&state, &session_id).await.expect("answers");

    assert_eq!(
        listed(&state, SessionArchiveFilter::Exclude).await,
        std::slice::from_ref(&session_id)
    );
    assert!(is_bound(&state, &session_id).await);
}

#[tokio::test]
async fn resuming_an_unknown_session_is_refused() {
    let (state, _events) = daemon();
    let refused = resume(&state, "nope").await.expect_err("unknown");
    assert_eq!(refused, RpcError::unknown_session("nope"));
}

#[tokio::test]
async fn prompting_a_closed_session_resumes_it() {
    let (state, mut events) = daemon();
    let session_id = new_session(&state).await;
    close(&state, &session_id).await.expect("closes");

    call(
        &state,
        ClientRequest::Prompt(PromptRequest::text(session_id.clone(), "hello".to_string())),
    )
    .await
    .expect("accepted");

    assert_eq!(
        listed(&state, SessionArchiveFilter::Exclude).await,
        std::slice::from_ref(&session_id)
    );
    let event = next_event(&mut events, |event| {
        event
            .turn_end()
            .is_some_and(|ended| ended.session_id == session_id)
    })
    .await;
    let ended = event.turn_end().expect("filtered to a turn's end");
    assert_eq!(
        ended.stop_reason.as_deref(),
        Some("end_turn"),
        "the resumed session ran the turn"
    );
}

#[tokio::test]
async fn setting_an_option_on_a_closed_session_resumes_it() {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        uniji_daemon::testing::modes_stub_runner("acp", uniji_daemon::testing::ModeLog::new()),
    )]);
    let session_id = new_session(&state).await;
    close(&state, &session_id).await.expect("closes");

    call(
        &state,
        ClientRequest::SetConfigOption(
            uniji_protocol::session_options::SetSessionConfigOptionRequest::new(
                session_id.clone(),
                uniji_daemon::config::MODE_CONFIG_ID,
                uniji_daemon::testing::MODES[1].0,
            ),
        ),
    )
    .await
    .expect("set");

    assert_eq!(
        listed(&state, SessionArchiveFilter::Exclude).await,
        std::slice::from_ref(&session_id)
    );
    assert!(is_bound(&state, &session_id).await);
}

#[tokio::test]
async fn a_refused_prompt_leaves_a_closed_session_closed() {
    let (state, _events) = daemon();
    let session_id = new_session(&state).await;
    archive(&state, &session_id).await.expect("closes");

    let refused = call(
        &state,
        ClientRequest::Prompt(PromptRequest::new(session_id.clone(), Vec::new())),
    )
    .await
    .expect_err("an empty prompt is refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(
        listed(&state, SessionArchiveFilter::Only).await,
        std::slice::from_ref(&session_id)
    );
}

#[tokio::test]
async fn deleting_twice_at_once_answers_both() {
    let (state, _events) = daemon();
    let session_id = new_session(&state).await;

    let (first, second) = tokio::join!(delete(&state, &session_id), delete(&state, &session_id));

    first.expect("the first delete answers");
    second.expect("the second delete answers too");
}

#[tokio::test]
async fn a_deleted_session_is_gone_and_announced() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (state, mut events) = daemon_at(dir.path().to_path_buf());
    let session_id = new_session(&state).await;
    close(&state, &session_id).await.expect("closes");

    delete(&state, &session_id).await.expect("deletes");

    assert_eq!(listed(&state, SessionArchiveFilter::Include).await, NONE);
    let Event::SessionDeleted(deleted) = next_event(&mut events, |event| {
        matches!(event, Event::SessionDeleted(_))
    })
    .await
    else {
        unreachable!("filtered to session/deleted");
    };
    assert_eq!(deleted.session_id, session_id);
    let opened = call(
        &state,
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.clone(),
            limit: None,
        }),
    )
    .await
    .expect_err("gone");
    assert_eq!(opened, RpcError::unknown_session(&session_id));
    assert_eq!(
        std::fs::read_dir(dir.path()).expect("readable").count(),
        0,
        "the session file is unlinked"
    );
    delete(&state, &session_id)
        .await
        .expect("deleting again answers");
}

#[tokio::test]
async fn a_delete_whose_file_stays_is_refused_and_keeps_the_session() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().expect("temp dir");
    let (state, _events) = daemon_at(dir.path().to_path_buf());
    let session_id = new_session(&state).await;
    close(&state, &session_id).await.expect("closes");
    let mode = std::fs::metadata(dir.path())
        .expect("the dir")
        .permissions();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).expect("chmod");

    let refused = delete(&state, &session_id).await;

    std::fs::set_permissions(dir.path(), mode).expect("chmod back");
    refused.expect_err("a file left behind would restore the session");
    assert_eq!(
        listed(&state, SessionArchiveFilter::Include).await,
        std::slice::from_ref(&session_id)
    );
    delete(&state, &session_id)
        .await
        .expect("deletes once it can");
    assert_eq!(listed(&state, SessionArchiveFilter::Include).await, NONE);
}

#[tokio::test]
async fn deleting_a_bound_session_closes_it_first() {
    let log = LifecycleLog::new();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        lifecycle_stub_runner("acp", log.clone(), true),
    )]);
    let session_id = new_session(&state).await;

    delete(&state, &session_id).await.expect("deletes");

    assert_eq!(listed(&state, SessionArchiveFilter::Include).await, NONE);
    tokio::time::timeout(SOON, async {
        while log.deleted().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the adapter is sent session/delete");
    assert_eq!(log.closed(), ["acp-1"]);
    assert_eq!(log.deleted(), ["acp-1"]);
}

#[tokio::test]
async fn closing_a_bound_session_still_emits_the_client_requested_hook() {
    let (state, _events) = daemon();
    let session_id = new_session(&state).await;
    let mut hooks = state.lifecycle_tx.subscribe();

    close(&state, &session_id).await.expect("closes");

    let hook = tokio::time::timeout(SOON, hooks.recv())
        .await
        .expect("a hook arrives")
        .expect("the hook bus stays open");
    assert!(
        matches!(
            &hook,
            Lifecycle::SessionClosed { session_id: closed, reason: CloseReason::ClientRequested }
                if *closed == session_id
        ),
        "{hook:?}"
    );
}

async fn archive(state: &Arc<SharedState>, session_id: &str) -> Result<Value, RpcError> {
    call(
        state,
        ClientRequest::Archive(ArchiveSessionRequest::new(session_id.to_string())),
    )
    .await
}

async fn unarchive(state: &Arc<SharedState>, session_id: &str) -> Result<Value, RpcError> {
    call(
        state,
        ClientRequest::Unarchive(UnarchiveSessionRequest::new(session_id.to_string())),
    )
    .await
}

async fn summary(state: &Arc<SharedState>, session_id: &str) -> SessionInfo {
    let result = call(
        state,
        ClientRequest::ListSessions(
            ListSessionsRequest::default().archived(SessionArchiveFilter::Include),
        ),
    )
    .await
    .expect("listing always answers");
    serde_json::from_value::<ListSessionsResponse>(result)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|session| session.id == session_id)
        .expect("the session is listed")
}

async fn session_on(state: &Arc<SharedState>, adapter: &str) -> SessionId {
    let created = call(
        state,
        ClientRequest::NewSession(
            NewSessionRequest {
                cwd: None,
                config_options: Vec::new(),
                ..NewSessionRequest::default()
            }
            .with_adapter(adapter.to_string()),
        ),
    )
    .await
    .expect("starts");
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn until(log: &LifecycleLog, heard: impl Fn(&LifecycleLog) -> bool) {
    tokio::time::timeout(SOON, async {
        while !heard(log) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the adapter hears it");
}

#[tokio::test]
async fn archiving_sends_acp_archive_and_no_close_to_an_adapter_that_archives() {
    let log = LifecycleLog::new();
    let (state, _events) = harness(vec![(
        "archiving".to_string(),
        archiving_stub_runner("acp", log.clone()),
    )]);
    let session_id = session_on(&state, "archiving").await;

    archive(&state, &session_id).await.expect("archives");

    until(&log, |log| !log.archived().is_empty()).await;
    assert_eq!(log.archived(), ["acp-1"]);
    assert_eq!(log.closed(), NONE);
}

#[tokio::test]
async fn archiving_closes_at_an_adapter_that_cannot_archive() {
    let closable = LifecycleLog::new();
    let silent = LifecycleLog::new();
    let (state, _events) = harness(vec![
        (
            "closable".to_string(),
            lifecycle_stub_runner("acp", closable.clone(), true),
        ),
        (
            "plain".to_string(),
            lifecycle_stub_runner("plain", silent.clone(), false),
        ),
    ]);
    for adapter in ["closable", "plain"] {
        let session_id = session_on(&state, adapter).await;
        archive(&state, &session_id).await.expect("archives");
        assert!(!is_bound(&state, &session_id).await);
    }

    until(&closable, |log| !log.closed().is_empty()).await;
    assert_eq!(closable.closed(), ["acp-1"]);
    assert_eq!(silent.closed(), NONE);
}

#[tokio::test]
async fn an_archived_session_lists_as_closed_and_archived() {
    let (state, _events) = daemon();
    let session_id = new_session(&state).await;
    assert_eq!(summary(&state, &session_id).await.archived, Some(false));

    archive(&state, &session_id).await.expect("archives");
    archive(&state, &session_id)
        .await
        .expect("archiving twice succeeds");

    assert_eq!(listed(&state, SessionArchiveFilter::Exclude).await, NONE);
    let archived = summary(&state, &session_id).await;
    assert_eq!(archived.archived, Some(true));
    assert!(archived.uniji.archived_at.is_some());
}

#[tokio::test]
async fn unarchiving_returns_the_session_to_the_active_list_unbound_and_tells_the_adapter() {
    let log = LifecycleLog::new();
    let (state, _events) = harness(vec![(
        "archiving".to_string(),
        archiving_stub_runner("acp", log.clone()),
    )]);
    let keeper = session_on(&state, "archiving").await;
    let session_id = session_on(&state, "archiving").await;
    archive(&state, &session_id).await.expect("archives");

    unarchive(&state, &session_id).await.expect("unarchives");
    unarchive(&state, &session_id)
        .await
        .expect("unarchiving twice succeeds");

    assert_eq!(summary(&state, &session_id).await.archived, Some(false));
    assert!(
        listed(&state, SessionArchiveFilter::Exclude)
            .await
            .contains(&session_id)
    );
    assert!(!is_bound(&state, &session_id).await);
    assert!(is_bound(&state, &keeper).await);
    until(&log, |log| !log.unarchived().is_empty()).await;
    assert_eq!(log.unarchived()[0], "acp-2");
}

#[tokio::test]
async fn archiving_or_unarchiving_an_unknown_session_is_refused() {
    let (state, _events) = daemon();
    for result in [
        archive(&state, "nope").await,
        unarchive(&state, "nope").await,
    ] {
        assert_eq!(
            result.expect_err("refused"),
            RpcError::unknown_session("nope")
        );
    }
}

#[tokio::test]
async fn a_session_whose_header_fails_to_write_is_refused_and_never_listed() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("temp dir");
    let (state, mut events) = daemon_at(dir.path().to_path_buf());
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500))
        .expect("read-only");

    let created = call(
        &state,
        ClientRequest::NewSession(NewSessionRequest::default()),
    )
    .await;
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))
        .expect("writable again");

    assert!(created.is_err(), "{created:?}");
    assert_eq!(listed(&state, SessionArchiveFilter::Exclude).await, NONE);
    while let Ok(event) = events.try_recv() {
        assert!(
            !matches!(event.event, Event::SessionChanged(_)),
            "a row was published: {:?}",
            event.event
        );
    }
}
