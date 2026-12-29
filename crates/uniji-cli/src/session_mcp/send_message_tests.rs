//! `send_message`, over the daemon's socket.

use std::sync::Arc;

use rmcp::model::CallToolRequestParams;
use uniji_daemon::state::SharedState;
use uniji_protocol::request::ClientRequest;

use super::tests::{bound_agent, daemon, other_session, text};

async fn senders(state: &Arc<SharedState>, session_id: &str) -> Vec<Option<String>> {
    let opened = uniji_daemon::ipc::handle_request(
        ClientRequest::OpenSession(uniji_protocol::session::OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("opens");
    serde_json::from_value::<uniji_protocol::session::OpenSessionResponse>(opened)
        .expect("decodes")
        .transcript
        .into_iter()
        .filter_map(|entry| match entry.body {
            uniji_protocol::entry::EntryBody::UserMessage(_) => Some(None),
            uniji_protocol::entry::EntryBody::SessionMessage(message) => {
                Some(message.sender_session_id.value().map(ToString::to_string))
            }
            _ => None,
        })
        .collect()
}

fn message_to(id: &str, message: &str) -> CallToolRequestParams {
    CallToolRequestParams::new("send_message").with_arguments(
        serde_json::json!({"id": id, "message": message})
            .as_object()
            .expect("an object")
            .clone(),
    )
}

#[tokio::test]
async fn send_message_reaches_another_session_named_as_its_sender() {
    let daemon = daemon().await;
    let other = other_session(&daemon).await;
    let agent = bound_agent(&daemon).await;

    let result = agent
        .call_tool(message_to(&other, "hello"))
        .await
        .expect("answered");

    assert_ne!(result.is_error, Some(true), "{result:?}");
    assert_eq!(text(&result), format!("Sent to session {other}."));
    let recorded = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let found = senders(&daemon.state, &other).await;
            if !found.is_empty() {
                return found;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the message is recorded");
    assert_eq!(recorded, vec![Some(daemon.session_id.clone())]);
    daemon.gate.open();
}

#[tokio::test]
async fn send_message_to_itself_is_a_tool_error() {
    let daemon = daemon().await;
    let agent = bound_agent(&daemon).await;

    let result = agent
        .call_tool(message_to(&daemon.session_id, "hello"))
        .await
        .expect("answered");

    assert_eq!(result.is_error, Some(true), "{result:?}");
    assert!(
        text(&result).contains("cannot message itself"),
        "{result:?}"
    );
    daemon.gate.open();
}
