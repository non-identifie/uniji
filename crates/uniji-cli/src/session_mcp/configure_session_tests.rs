//! `configure_session`, over the daemon's socket.

use std::sync::Arc;

use rmcp::model::CallToolResult;
use uniji_daemon::testing::{Altered, ConfigOptionsStub, relay_daemons_altered};
use uniji_protocol::request::ClientRequest;

use super::tests::{Daemon, bound_agent, call, configurable, other_session, refusal, text};

async fn configure(daemon: &Daemon, arguments: serde_json::Value) -> CallToolResult {
    bound_agent(daemon)
        .await
        .call_tool(call("configure_session", &arguments))
        .await
        .expect("answered")
}

async fn settings(daemon: &Daemon, id: &str) -> serde_json::Value {
    let read = bound_agent(daemon)
        .await
        .call_tool(call("get_session", &serde_json::json!({"id": id})))
        .await
        .expect("answered");
    let row: serde_json::Value = serde_json::from_str(&text(&read)).expect("a JSON object");
    row["settings"].clone()
}

#[tokio::test]
async fn configure_session_changes_another_session_and_the_caller_without_an_id() {
    let daemon = configurable(ConfigOptionsStub::new()).await;
    let other = other_session(&daemon).await;

    let changes = serde_json::json!({"id": other, "model": "Large", "options": {"fast": true}});
    let told = configure(&daemon, changes).await;
    assert_ne!(told.is_error, Some(true), "{told:?}");
    assert_eq!(text(&told), format!("Changed session {other}."));
    let held = settings(&daemon, &other).await;
    assert_eq!(held["model"], "Large");
    assert_eq!(held["fast"], true);

    let told = configure(&daemon, serde_json::json!({"effort": "low"})).await;
    assert_eq!(text(&told), "Changed this session.");
    let held = settings(&daemon, &daemon.session_id).await;
    assert_eq!(held["effort"], "Low");
    assert_eq!(held["model"], "Standard");
}

#[tokio::test]
async fn configure_session_refuses_what_the_agent_does_not_offer_naming_what_it_does() {
    let daemon = configurable(ConfigOptionsStub::new()).await;

    let refused = refusal(&configure(&daemon, serde_json::json!({"model": "huge"})).await);
    assert!(refused.contains("only standard"), "{refused}");
    let unknown = serde_json::json!({"options": {"ultra": true}});
    let refused = refusal(&configure(&daemon, unknown).await);
    assert!(refused.contains("only model, effort"), "{refused}");
}

#[tokio::test]
async fn configure_session_says_a_value_waits_on_a_person_to_confirm_it() {
    let daemon = configurable(ConfigOptionsStub::new()).await;
    let remote = configurable(ConfigOptionsStub::new()).await;
    let dir = tempfile::tempdir().expect("tempdir");
    relay_daemons_altered(
        &daemon.state,
        &[("remote", None, Arc::clone(&remote.state))],
        &dir.path().join("tokens.json"),
        Altered::SetsUnconfirmed,
    );
    // Both daemons mint the same first id, so the remote's second one is asked for.
    let held = other_session(&remote).await;

    let changes = serde_json::json!({"id": held, "model": "large"});
    let refused = refusal(&configure(&daemon, changes).await);

    assert!(refused.contains("model: it costs more"), "{refused}");
    assert!(
        refused.contains("only once a person confirms it"),
        "{refused}"
    );
    assert_eq!(settings(&remote, &held).await["model"], "Standard");
}

#[tokio::test]
async fn configure_session_reaches_an_archived_session() {
    let daemon = configurable(ConfigOptionsStub::new()).await;
    let other = other_session(&daemon).await;
    uniji_daemon::ipc::handle_request(
        ClientRequest::Archive(uniji_protocol::session::ArchiveSessionRequest::new(
            other.clone(),
        )),
        &daemon.state,
    )
    .await
    .expect("archives");

    let told = configure(&daemon, serde_json::json!({"id": other, "model": "large"})).await;

    assert_ne!(told.is_error, Some(true), "{told:?}");
    assert_eq!(settings(&daemon, &other).await["model"], "Large");
}
