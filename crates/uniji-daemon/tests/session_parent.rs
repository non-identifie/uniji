//! A `session/new` naming the session it is started from: the row lists under that
//! parent, and a parent the daemon does not hold is refused before any session exists.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::stub_runner;
use uniji_protocol::error_code;
use uniji_protocol::meta::{self, key};
use uniji_protocol::prompt::IdempotencyKey;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewSessionResponse, SessionInfo,
    SessionNewMeta, SessionOrigin,
};

fn daemon() -> Arc<SharedState> {
    let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    uniji_daemon::testing::harness(vec![("stub".to_string(), runner)]).0
}

fn under(parent: &str) -> NewSessionRequest {
    let mut request = NewSessionRequest::default();
    meta::update(
        &mut request.meta,
        key::SESSION_NEW,
        |held: &mut SessionNewMeta| {
            held.parent = Some(parent.to_string());
        },
    );
    request
}

async fn start(
    state: &Arc<SharedState>,
    request: NewSessionRequest,
) -> Result<String, uniji_protocol::RpcError> {
    let result = handle_request(ClientRequest::NewSession(request), state).await?;
    Ok(serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string())
}

async fn rows(state: &Arc<SharedState>) -> Vec<SessionInfo> {
    let result = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        state,
    )
    .await
    .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(result)
        .expect("decodes")
        .sessions
}

#[tokio::test]
async fn a_start_naming_a_parent_lists_under_it() {
    let state = daemon();
    let parent = start(&state, NewSessionRequest::default())
        .await
        .expect("starts");
    let child = start(&state, under(&parent)).await.expect("starts");

    let rows = rows(&state).await;
    let place_of = |id: &str| {
        let row = rows.iter().find(|row| row.id == id).expect("listed");
        (row.uniji.parent.clone(), row.uniji.origin.clone())
    };
    assert_eq!(
        place_of(&child),
        (
            Some(parent.clone()),
            Some(Box::new(SessionOrigin::started(parent.clone())))
        )
    );
    assert_eq!(place_of(&parent), (None, None));
}

#[tokio::test]
async fn a_start_naming_an_unknown_parent_is_refused() {
    let state = daemon();

    let refused = start(&state, under("nobody"))
        .await
        .expect_err("no such parent");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert!(refused.message.contains("nobody"), "{}", refused.message);
    assert_eq!(rows(&state).await.len(), 0);
}

#[tokio::test]
async fn a_reclaimed_start_answers_its_session_once_the_parent_is_gone() {
    let state = daemon();
    let parent = start(&state, NewSessionRequest::default())
        .await
        .expect("starts");
    let keyed = || {
        under(&parent).with_start_key(
            IdempotencyKey::new("0123456789abcdef0123456789abcdef".to_string()).expect("a key"),
        )
    };
    let child = start(&state, keyed()).await.expect("starts");
    state.sessions.lock().await.remove(&parent);

    let reclaimed = start(&state, keyed()).await.expect("reclaims");

    assert_eq!(reclaimed, child);
}
