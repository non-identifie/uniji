//! Moving a session under another one: the protocol's session-setup page § Moving a session.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use serde_json::{Value, json};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::restore::restore;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{harness, harness_at, stub_runner};
use uniji_protocol::{
    RpcError, error_code,
    event::Event,
    meta::{self, key},
    request::ClientRequest,
    session::{
        ArchiveSessionRequest, ListSessionsRequest, ListSessionsResponse, NewSessionRequest,
        NewSessionResponse, SessionId, SessionInfo, SessionNewMeta, SessionOrigin,
        SetParentRequest,
    },
};

fn stub() -> Vec<(String, uniji_daemon::adapter::AdapterRunner)> {
    vec![(
        "stub".to_string(),
        stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
    )]
}

fn daemon() -> Arc<SharedState> {
    harness(stub()).0
}

fn daemon_at(dir: &Path) -> Arc<SharedState> {
    harness_at(dir.to_path_buf(), stub()).0
}

async fn started(state: &Arc<SharedState>, parent: Option<&str>) -> SessionId {
    let mut request = NewSessionRequest::default();
    if let Some(parent) = parent {
        meta::update(
            &mut request.meta,
            key::SESSION_NEW,
            |held: &mut SessionNewMeta| held.parent = Some(parent.to_string()),
        );
    }
    let created = handle_request(ClientRequest::NewSession(request), state)
        .await
        .expect("starts");
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn set_parent(
    state: &Arc<SharedState>,
    session: &str,
    parent: Option<&str>,
) -> Result<Value, RpcError> {
    handle_request(
        ClientRequest::SetParent(SetParentRequest {
            session_id: session.to_string(),
            parent: parent.map(str::to_string),
        }),
        state,
    )
    .await
}

async fn row(state: &Arc<SharedState>, session: &str) -> SessionInfo {
    let listed = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        state,
    )
    .await
    .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|row| row.id == session)
        .expect("listed")
}

#[tokio::test]
async fn a_moved_session_is_listed_under_its_new_parent_and_keeps_its_origin() {
    let state = daemon();
    let starter = started(&state, None).await;
    let other = started(&state, None).await;
    let child = started(&state, Some(&starter)).await;

    let answer = set_parent(&state, &child, Some(&other)).await;

    assert_eq!(answer, Ok(json!({})));
    let moved = row(&state, &child).await.uniji;
    assert_eq!(moved.parent, Some(other));
    assert_eq!(
        moved.origin,
        Some(Box::new(SessionOrigin::started(starter)))
    );

    set_parent(&state, &child, None).await.expect("moves out");
    assert_eq!(row(&state, &child).await.uniji.parent, None);
}

#[tokio::test]
async fn a_move_reaches_a_subscriber_once() {
    let state = daemon();
    let parent = started(&state, None).await;
    let child = started(&state, None).await;
    let mut events = state.events_tx.subscribe();

    for _ in 0..2 {
        set_parent(&state, &child, Some(&parent))
            .await
            .expect("moves");
    }

    let mut parents = Vec::new();
    while let Ok(sequenced) = events.try_recv() {
        if let Event::SessionChanged(changed) = sequenced.event
            && changed.session.id == child
        {
            parents.push(changed.session.uniji.parent);
        }
    }
    assert_eq!(parents, [Some(parent)]);
}

#[tokio::test]
async fn the_last_move_survives_a_restart() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (starter, other, moved, out) = {
        let state = daemon_at(dir.path());
        let starter = started(&state, None).await;
        let other = started(&state, None).await;
        let moved = started(&state, Some(&starter)).await;
        let out = started(&state, Some(&starter)).await;
        for parent in [None, Some(other.as_str())] {
            set_parent(&state, &moved, parent).await.expect("moves");
        }
        set_parent(&state, &out, None).await.expect("moves out");
        (starter, other, moved, out)
    };

    let restored = restore(dir.path()).await;

    let origin = Some(SessionOrigin::started(starter));
    assert_eq!(restored.sessions[&moved].parent, Some(other));
    assert_eq!(restored.sessions[&moved].origin, origin);
    assert_eq!(restored.sessions[&out].parent, None);
    assert_eq!(restored.sessions[&out].origin, origin);
}

#[tokio::test]
async fn a_move_the_daemon_cannot_make_is_refused_and_changes_nothing() {
    let state = daemon();
    let top = started(&state, None).await;
    let child = started(&state, Some(&top)).await;
    let grandchild = started(&state, Some(&child)).await;

    for parent in [&top, &child, &grandchild, &"nobody".to_string()] {
        let refused = set_parent(&state, &top, Some(parent))
            .await
            .expect_err("refused");
        assert_eq!(refused.code, error_code::INVALID_PARAMS, "{parent}");
    }
    assert_eq!(row(&state, &top).await.uniji.parent, None);

    let unknown = set_parent(&state, "nobody", None)
        .await
        .expect_err("refused");
    assert_eq!(unknown, RpcError::unknown_session("nobody"));
}

#[tokio::test]
async fn an_archived_session_neither_moves_nor_takes_one() {
    let state = daemon();
    let filed = started(&state, None).await;
    let other = started(&state, None).await;
    handle_request(
        ClientRequest::Archive(ArchiveSessionRequest::new(filed.clone())),
        &state,
    )
    .await
    .expect("archives");

    for (session, parent) in [(&filed, None), (&other, Some(filed.as_str()))] {
        let refused = set_parent(&state, session, parent)
            .await
            .expect_err("refused");
        assert_eq!(refused.code, error_code::INVALID_PARAMS);
        assert_eq!(refused.data.expect("a reason")["reason"], "sessionArchived");
    }
}
