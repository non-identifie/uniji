//! `_sh.uniji/self/list` and `_sh.uniji/self/close`: every session, under a bound token's authority.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use crate::calls::{archive, bound, new_session};
use uniji_daemon::ipc::handle_daemon_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{harness, stub_runner};
use uniji_protocol::daemon::{CloseSelfRequest, DaemonRequest, ListSelfRequest};
use uniji_protocol::session::{ListSessionsResponse, SessionId};

fn daemon() -> Arc<SharedState> {
    let runner = stub_runner("s", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    harness(vec![("stub".to_string(), runner)]).0
}

async fn listed(state: &Arc<SharedState>, token: &str, archived: Option<bool>) -> Vec<SessionId> {
    let listed = handle_daemon_request(
        DaemonRequest::ListSelf(ListSelfRequest {
            token: token.to_string(),
            archived,
        }),
        state,
    )
    .await
    .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions
        .into_iter()
        .map(|row| row.id)
        .collect()
}

#[tokio::test]
async fn a_bound_token_lists_every_session_and_archived_ones_only_when_asked() {
    let state = daemon();
    let caller = new_session(&state).await;
    let other = new_session(&state).await;
    let gone = new_session(&state).await;
    archive(&state, &gone).await;
    let token = bound(&state, &caller);

    let active = listed(&state, &token, None).await;
    assert!(
        active.contains(&caller) && active.contains(&other),
        "{active:?}"
    );
    assert!(!active.contains(&gone), "{active:?}");
    assert!(listed(&state, &token, Some(true)).await.contains(&gone));
}

#[tokio::test]
async fn a_list_names_its_caller_and_the_agent_it_would_start() {
    let state = daemon();
    let caller = new_session(&state).await;
    let request = ListSelfRequest {
        token: bound(&state, &caller),
        archived: None,
    };

    let listed = handle_daemon_request(DaemonRequest::ListSelf(request), &state)
        .await
        .expect("lists");

    assert_eq!(listed["caller"], caller.as_str());
    assert_eq!(listed["callerAgent"], "stub");
}

#[tokio::test]
async fn a_bound_token_closes_another_session() {
    let state = daemon();
    let caller = new_session(&state).await;
    let other = new_session(&state).await;
    let token = bound(&state, &caller);

    handle_daemon_request(
        DaemonRequest::CloseSelf(CloseSelfRequest {
            token,
            session_id: other.clone(),
        }),
        &state,
    )
    .await
    .expect("closes");

    assert!(
        state.sessions.lock().await[&other].prompt_tx.is_none(),
        "its agent is released"
    );
}

#[tokio::test]
async fn an_unbound_token_neither_lists_nor_closes() {
    let state = daemon();
    let other = new_session(&state).await;
    let unbound = state.extensions.session_tokens().mint().expect("mints");

    let listing = handle_daemon_request(
        DaemonRequest::ListSelf(ListSelfRequest {
            token: unbound.clone(),
            archived: None,
        }),
        &state,
    )
    .await;
    let closing = handle_daemon_request(
        DaemonRequest::CloseSelf(CloseSelfRequest {
            token: unbound,
            session_id: other,
        }),
        &state,
    )
    .await;

    for refused in [listing, closing] {
        let error = refused.expect_err("refused");
        assert!(error.message.contains("this session is gone"), "{error:?}");
    }
}
