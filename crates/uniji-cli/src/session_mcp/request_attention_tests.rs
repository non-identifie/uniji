//! `request_attention`, over the daemon's socket.

use rmcp::model::CallToolRequestParams;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    DismissAttentionRequest, ListSessionsRequest, ListSessionsResponse, SessionInfo,
};

use super::tests::{Daemon, bound_agent, daemon, refusal, text};

const REASON: &str = "Pull request 1412 is ready to merge";

fn ask(arguments: &serde_json::Value) -> CallToolRequestParams {
    CallToolRequestParams::new("request_attention")
        .with_arguments(arguments.as_object().expect("an object").clone())
}

async fn row(daemon: &Daemon) -> SessionInfo {
    let listed = uniji_daemon::ipc::handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        &daemon.state,
    )
    .await
    .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|session| session.id == daemon.session_id)
        .expect("listed")
}

async fn dismiss(daemon: &Daemon) {
    uniji_daemon::ipc::handle_request(
        ClientRequest::DismissAttention(DismissAttentionRequest {
            session_id: daemon.session_id.clone(),
            reason: REASON.to_string(),
        }),
        &daemon.state,
    )
    .await
    .expect("dismisses");
}

#[tokio::test]
async fn details_reach_the_row() {
    let daemon = daemon().await;
    let agent = bound_agent(&daemon).await;
    let details = "Checks are green: [#1412](https://example.com/pull/1412)";

    let result = agent
        .call_tool(ask(
            &serde_json::json!({"reason": REASON, "details": details}),
        ))
        .await
        .expect("answered");

    assert_ne!(result.is_error, Some(true), "{result:?}");
    let attention = row(&daemon).await.uniji.attention.expect("a request");
    assert_eq!(attention.details.as_deref(), Some(details));
}

#[tokio::test]
async fn a_dismissed_reason_says_the_person_put_it_aside() {
    let daemon = daemon().await;
    let agent = bound_agent(&daemon).await;
    agent
        .call_tool(ask(&serde_json::json!({"reason": REASON})))
        .await
        .expect("answered");
    dismiss(&daemon).await;

    let result = agent
        .call_tool(ask(
            &serde_json::json!({"reason": REASON, "details": "Still green."}),
        ))
        .await
        .expect("answered");

    assert_ne!(result.is_error, Some(true), "{result:?}");
    let answer = text(&result);
    assert!(answer.contains("put this request aside"), "{answer}");
    assert!(answer.contains("until they write"), "{answer}");
    assert_eq!(row(&daemon).await.uniji.needs_user, None);
}

#[tokio::test]
async fn a_new_reason_shows_after_a_dismissal() {
    let daemon = daemon().await;
    let agent = bound_agent(&daemon).await;
    agent
        .call_tool(ask(&serde_json::json!({"reason": REASON})))
        .await
        .expect("answered");
    dismiss(&daemon).await;

    let result = agent
        .call_tool(ask(
            &serde_json::json!({"reason": "Pull request 1413 is ready to merge"}),
        ))
        .await
        .expect("answered");

    assert_eq!(text(&result), super::wording::ATTENTION_REQUESTED);
    assert!(row(&daemon).await.uniji.needs_user.is_some());
}

#[tokio::test]
async fn overlong_details_are_a_tool_error() {
    let daemon = daemon().await;
    let agent = bound_agent(&daemon).await;

    let result = agent
        .call_tool(ask(
            &serde_json::json!({"reason": REASON, "details": "x".repeat(2001)}),
        ))
        .await
        .expect("answered");

    assert!(refusal(&result).contains("2000"), "{result:?}");
    assert_eq!(row(&daemon).await.uniji.needs_user, None);
}
