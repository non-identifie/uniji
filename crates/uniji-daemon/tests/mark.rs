//! Pinning and setting aside a session: the protocol's session-setup page § Pinning or
//! setting aside a session.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use serde_json::Value;
use tokio::sync::broadcast;
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::restore::restore;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::session_file::transcript_file_name;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{harness, harness_at, stub_runner};
use uniji_protocol::{
    RpcError, error_code,
    event::Event,
    request::ClientRequest,
    session::{
        ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewSessionResponse,
        ResumeSessionRequest, SessionArchiveFilter, SessionId, SessionInfo, SessionMark,
        SetMarkRequest,
    },
};

const SOON: Duration = Duration::from_secs(5);

fn stub() -> Vec<(String, AdapterRunner)> {
    vec![(
        "claude".to_string(),
        stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
    )]
}

fn daemon() -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    harness(stub())
}

fn daemon_at(dir: PathBuf) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    harness_at(dir, stub())
}

async fn new_session(state: &Arc<SharedState>) -> SessionId {
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn set_mark(
    state: &Arc<SharedState>,
    session_id: &str,
    mark: SessionMark,
) -> Result<Value, RpcError> {
    handle_request(
        ClientRequest::SetMark(SetMarkRequest {
            session_id: session_id.to_string(),
            mark,
        }),
        state,
    )
    .await
}

async fn archive(state: &Arc<SharedState>, session_id: &str) {
    handle_request(
        ClientRequest::Archive(uniji_protocol::session::ArchiveSessionRequest::new(
            session_id.to_string(),
        )),
        state,
    )
    .await
    .expect("archives");
}

async fn summary(state: &Arc<SharedState>, session_id: &str) -> SessionInfo {
    let result = handle_request(
        ClientRequest::ListSessions(
            ListSessionsRequest::default().archived(SessionArchiveFilter::Include),
        ),
        state,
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

async fn changed(
    events: &mut broadcast::Receiver<SequencedEvent>,
    session_id: &str,
    wanted: impl Fn(&SessionInfo) -> bool,
) -> SessionInfo {
    tokio::time::timeout(SOON, async {
        loop {
            if let Event::SessionChanged(params) =
                events.recv().await.expect("the bus stays open").event
                && params.session.id == session_id
                && wanted(&params.session)
            {
                return params.session;
            }
        }
    })
    .await
    .expect("the session change arrives")
}

async fn changed_to(
    events: &mut broadcast::Receiver<SequencedEvent>,
    session_id: &str,
    mark: &SessionMark,
) -> SessionInfo {
    changed(events, session_id, |session| session.uniji.mark == *mark).await
}

#[tokio::test]
async fn a_mark_is_listed_and_reaches_every_subscriber_as_a_session_change() {
    let (state, mut first) = daemon();
    let mut second = state.events_tx.subscribe();
    let session_id = new_session(&state).await;

    let reply = set_mark(&state, &session_id, SessionMark::Pinned)
        .await
        .expect("a mark is accepted");

    assert_eq!(reply, serde_json::json!({}));
    assert_eq!(
        summary(&state, &session_id).await.uniji.mark,
        SessionMark::Pinned
    );
    changed_to(&mut first, &session_id, &SessionMark::Pinned).await;
    changed_to(&mut second, &session_id, &SessionMark::Pinned).await;
}

#[tokio::test]
async fn setting_the_mark_a_session_already_has_publishes_nothing() {
    let (state, mut events) = daemon();
    let session_id = new_session(&state).await;
    set_mark(&state, &session_id, SessionMark::SetAside)
        .await
        .expect("sets aside");
    changed_to(&mut events, &session_id, &SessionMark::SetAside).await;

    set_mark(&state, &session_id, SessionMark::SetAside)
        .await
        .expect("sets aside again");

    while let Ok(sequenced) = events.try_recv() {
        assert!(
            !matches!(sequenced.event, Event::SessionChanged(ref params) if params.session.id == session_id),
            "an unchanged mark is not a session change"
        );
    }
}

#[tokio::test]
async fn the_last_mark_survives_a_restart() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (pinned, set_aside, unmarked) = {
        let (state, _events) = daemon_at(dir.path().to_path_buf());
        let pinned = new_session(&state).await;
        let set_aside = new_session(&state).await;
        let unmarked = new_session(&state).await;
        set_mark(&state, &pinned, SessionMark::SetAside)
            .await
            .expect("sets aside");
        set_mark(&state, &pinned, SessionMark::Pinned)
            .await
            .expect("pins");
        set_mark(&state, &set_aside, SessionMark::SetAside)
            .await
            .expect("sets aside");
        set_mark(&state, &unmarked, SessionMark::Pinned)
            .await
            .expect("pins");
        set_mark(&state, &unmarked, SessionMark::Unmarked)
            .await
            .expect("unmarks");
        (pinned, set_aside, unmarked)
    };

    let restored = restore(dir.path()).await;
    assert_eq!(restored.sessions[&pinned].mark, SessionMark::Pinned);
    assert_eq!(restored.sessions[&set_aside].mark, SessionMark::SetAside);
    assert_eq!(restored.sessions[&unmarked].mark, SessionMark::Unmarked);
}

#[tokio::test]
async fn a_pin_survives_beside_an_old_parked_mark() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (pinned, parked) = {
        let (state, _events) = daemon_at(dir.path().to_path_buf());
        let pinned = new_session(&state).await;
        let parked = new_session(&state).await;
        set_mark(&state, &pinned, SessionMark::Pinned)
            .await
            .expect("pins");
        set_mark(&state, &parked, SessionMark::SetAside)
            .await
            .expect("sets aside");
        (pinned, parked)
    };
    let file = dir.path().join(transcript_file_name(&parked));
    let written = std::fs::read_to_string(&file).expect("the file reads");
    let old = written.replace(r#""mark":"set_aside""#, r#""mark":"parked""#);
    assert_ne!(old, written, "the file holds the mark");
    std::fs::write(&file, old).expect("the file writes");

    let restored = restore(dir.path()).await;
    assert_eq!(restored.sessions[&pinned].mark, SessionMark::Pinned);
    assert_eq!(
        restored.sessions[&parked].mark,
        SessionMark::Other("parked".to_string())
    );
}

#[tokio::test]
async fn archiving_unmarks_and_a_restored_session_comes_back_unmarked() {
    let dir = tempfile::tempdir().expect("temp dir");
    let session_id = {
        let (state, mut events) = daemon_at(dir.path().to_path_buf());
        let session_id = new_session(&state).await;
        set_mark(&state, &session_id, SessionMark::Pinned)
            .await
            .expect("pins");

        archive(&state, &session_id).await;

        let closed = changed(&mut events, &session_id, |session| {
            session.uniji.archived_at.is_some()
        })
        .await;
        assert_eq!(closed.uniji.mark, SessionMark::Unmarked);

        handle_request(
            ClientRequest::Resume(ResumeSessionRequest {
                system_prompt: None,
                mcp_servers: None,
                additional_directories: None,
                session_id: session_id.clone(),
                replay_from: None,
                config_options: Vec::new(),
            }),
            &state,
        )
        .await
        .expect("resumes");
        assert_eq!(
            summary(&state, &session_id).await.uniji.mark,
            SessionMark::Unmarked
        );
        session_id
    };

    let restored = restore(dir.path()).await;
    assert_eq!(restored.sessions[&session_id].mark, SessionMark::Unmarked);
}

#[tokio::test]
async fn a_closed_session_refuses_a_mark() {
    let (state, _events) = daemon();
    let session_id = new_session(&state).await;
    archive(&state, &session_id).await;

    let refused = set_mark(&state, &session_id, SessionMark::Pinned)
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(refused.reason(), Some("sessionArchived"));
    assert_eq!(
        summary(&state, &session_id).await.uniji.mark,
        SessionMark::Unmarked
    );
}

#[tokio::test]
async fn an_unknown_mark_or_session_is_refused() {
    let (state, _events) = daemon();
    let session_id = new_session(&state).await;

    let unknown_mark = set_mark(
        &state,
        &session_id,
        SessionMark::Other("starred".to_string()),
    )
    .await
    .expect_err("refused");
    assert_eq!(unknown_mark.code, error_code::INVALID_PARAMS);

    let unknown_session = set_mark(&state, "nope", SessionMark::Pinned)
        .await
        .expect_err("refused");
    assert_eq!(unknown_session, RpcError::unknown_session("nope"));
}
