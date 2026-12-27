//! `get_session`, over the daemon's socket.

use rmcp::RoleClient;
use rmcp::service::RunningService;
use uniji_protocol::request::ClientRequest;

use super::tests::{Agent, bound_agent, call, daemon, other_session, refusal, text, with_id};

async fn details_answer(
    agent: &RunningService<RoleClient, Agent>,
    arguments: serde_json::Value,
) -> serde_json::Value {
    let result = agent
        .call_tool(call("get_session", &arguments))
        .await
        .expect("answered");
    assert_ne!(result.is_error, Some(true), "{result:?}");
    serde_json::from_str(&text(&result)).expect("a JSON object")
}

#[tokio::test]
async fn get_session_answers_another_session_and_the_caller_without_an_id() {
    let daemon = daemon().await;
    let other = other_session(&daemon).await;
    {
        let mut sessions = daemon.state.sessions.lock().await;
        sessions.get_mut(&other).expect("held").last_error = Some("out of quota".to_string());
    }
    let agent = bound_agent(&daemon).await;

    let read = details_answer(&agent, serde_json::json!({"id": other})).await;
    assert_eq!(read["id"], other.as_str());
    assert_eq!(read["agent"], "stub");
    assert_eq!(read["state"], "idle");
    assert_eq!(read["last_error"], "out of quota");
    assert_eq!(read["archived"], false);

    let own = details_answer(&agent, serde_json::json!({})).await;
    assert_eq!(own["id"], daemon.session_id.as_str());
    assert_eq!(own["last_error"], serde_json::Value::Null);
    daemon.gate.open();
}

#[tokio::test]
async fn get_session_answers_an_archived_session() {
    let daemon = daemon().await;
    let other = other_session(&daemon).await;
    uniji_daemon::ipc::handle_request(
        ClientRequest::Archive(uniji_protocol::session::ArchiveSessionRequest::new(
            other.clone(),
        )),
        &daemon.state,
    )
    .await
    .expect("archives");
    let agent = bound_agent(&daemon).await;

    let read = details_answer(&agent, serde_json::json!({"id": other})).await;

    assert_eq!(read["archived"], true);
    daemon.gate.open();
}

#[tokio::test]
async fn get_session_refuses_an_id_the_daemon_does_not_list_naming_list_sessions() {
    let daemon = daemon().await;
    let agent = bound_agent(&daemon).await;

    let refused = refusal(
        &agent
            .call_tool(with_id("get_session", "stub:1:nowhere"))
            .await
            .expect("answered"),
    );

    assert!(refused.contains("stub:1:nowhere"), "{refused}");
    assert!(refused.contains("list_sessions"), "{refused}");
    daemon.gate.open();
}
