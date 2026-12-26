//! An agent that requires a protected resource is signed in to it with the server's token,
//! on each connection, and a session under it is refused while the sign-in is missing.

use std::path::PathBuf;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_ahp::Hub;
use uniji_ahp::testing::{FakeHost, redialing_signing_in};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::NewSessionRequest;
use uniji_server::backend::Backend;

use crate::common::hub;

const GITHUB: &str = "https://api.github.com";

fn agents() -> Value {
    json!([
        {
            "provider": "copilotcli", "displayName": "Copilot", "description": "", "models": [],
            "protectedResources": [
                { "resource": GITHUB, "scopes_supported": ["read:user", "user:email"] }
            ]
        },
        { "provider": "claude", "displayName": "Claude", "description": "", "models": [] }
    ])
}

fn host() -> FakeHost {
    FakeHost::speaking("1.1.0")
        .with_agents(agents())
        .accepting_token("ghp_good")
}

fn under(adapter: &str) -> NewSessionRequest {
    NewSessionRequest {
        cwd: Some(PathBuf::from("/tmp/work")),
        ..NewSessionRequest::default()
    }
    .with_adapter(adapter.to_string())
}

async fn refused(hub: &Hub, adapter: &str) -> RpcError {
    let error = Backend::new_session(hub, under(adapter))
        .await
        .expect_err("refused");
    assert_eq!(error.reason(), Some("signedOut"), "{error:?}");
    assert_eq!(
        error.data.as_ref().map(|data| &data["name"]),
        Some(&json!(adapter))
    );
    error
}

/// What a client shows a person: the resource its sentence names, then the `detail` under it.
async fn refusal(hub: &Hub, adapter: &str) -> String {
    let error = refused(hub, adapter).await;
    let member = |key: &str| {
        error
            .data
            .as_ref()
            .and_then(|data| data[key].as_str())
            .map_or_else(|| panic!("no {key}: {error:?}"), String::from)
    };
    format!("{} {}", member("resource"), member("detail"))
}

#[tokio::test]
async fn a_required_resource_is_signed_in_with_the_token_after_initialize() {
    let host = host();
    let hub = Hub::over_signing_in(host.transport(), "ghp_good")
        .await
        .expect("the hub connects");

    let sent = host.requests("authenticate");
    assert_eq!(
        sent,
        [json!({ "channel": "ahp-root://", "resource": GITHUB, "token": "ghp_good" })]
    );
    Backend::new_session(hub.as_ref(), under("copilotcli"))
        .await
        .expect("started");
    assert_eq!(host.requests("authenticate").len(), 1);
}

#[tokio::test]
async fn the_sign_in_is_sent_again_after_a_redial() {
    let host = host().with_reconnect(json!({ "type": "replay", "missing": [], "actions": [] }));
    let hub = redialing_signing_in(&host, "ghp_good")
        .await
        .expect("the hub connects");
    assert_eq!(host.requests("authenticate").len(), 1);

    host.drop_connection();

    for _ in 0..200 {
        if host.requests("authenticate").len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let sent = host.requests("authenticate");
    assert_eq!(sent.len(), 2, "{sent:#?}");
    assert_eq!(sent[1], sent[0]);
    assert_eq!(host.requests("reconnect").len(), 1);
    Backend::new_session(hub.as_ref(), under("copilotcli"))
        .await
        .expect("started");
}

#[tokio::test]
async fn a_resource_that_is_not_required_is_left_alone() {
    let host = FakeHost::speaking("1.1.0")
        .with_agents(json!([
            {
                "provider": "claude", "displayName": "Claude", "description": "", "models": [],
                "protectedResources": [{ "resource": "https://example.test", "required": false }]
            },
            {
                "provider": "copilotcli", "displayName": "Copilot", "description": "",
                "models": [], "protectedResources": [{ "resource": GITHUB }]
            }
        ]))
        .accepting_token("ghp_good");
    let hub = Hub::over_signing_in(host.transport(), "ghp_good")
        .await
        .expect("the hub connects");

    Backend::new_session(hub.as_ref(), under("claude"))
        .await
        .expect("started");

    let sent = host.requests("authenticate");
    assert_eq!(sent.len(), 1, "{sent:#?}");
    assert_eq!(sent[0]["resource"], GITHUB);
}

#[tokio::test]
async fn a_required_resource_with_no_token_refuses_a_session_under_its_agent() {
    let host = host();
    let hub = hub(&host).await;

    let message = refusal(&hub, "copilotcli").await;

    assert!(message.contains(GITHUB), "{message}");
    assert!(message.contains("no token"), "{message}");
    assert_eq!(host.requests("authenticate").len(), 0);
    assert_eq!(host.requests("createSession").len(), 0);
    Backend::new_session(hub.as_ref(), under("claude"))
        .await
        .expect("an agent that requires nothing is served");
}

#[tokio::test]
async fn a_blank_token_is_no_token() {
    let host = host().accepting_token(" ");
    let hub = Hub::over_signing_in(host.transport(), " \n")
        .await
        .expect("the hub connects");

    let message = refusal(&hub, "copilotcli").await;

    assert!(message.contains("no token"), "{message}");
    assert_eq!(host.requests("authenticate").len(), 0);
}

#[tokio::test]
async fn a_token_the_host_refuses_refuses_a_session_under_its_agent() {
    let host = host();
    let hub = Hub::over_signing_in(host.transport(), "ghp_stale")
        .await
        .expect("the hub connects");

    let message = refusal(&hub, "copilotcli").await;

    assert!(message.contains(GITHUB), "{message}");
    assert!(message.contains("invalid token"), "{message}");
    assert_eq!(host.requests("createSession").len(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_host_that_never_answers_the_sign_in_neither_stops_the_connect_nor_the_other_agents() {
    let host = host().ignoring_authentication();
    let hub = Hub::over_signing_in(host.transport(), "ghp_good")
        .await
        .expect("the hub connects");

    Backend::new_session(hub.as_ref(), under("claude"))
        .await
        .expect("an agent that requires nothing is served");
    let message = refusal(&hub, "copilotcli").await;

    assert!(message.contains(GITHUB), "{message}");
    assert!(message.contains("did not answer"), "{message}");
    assert_eq!(host.requests("createSession").len(), 1);
}

#[tokio::test]
async fn a_refusal_that_echoes_the_token_is_not_repeated() {
    let host = host().echoing_refused_tokens();
    let hub = Hub::over_signing_in(host.transport(), "ghp_stale")
        .await
        .expect("the hub connects");

    let error = refused(&hub, "copilotcli").await;
    let sent = serde_json::to_string(&error).expect("serializes");

    assert!(sent.contains("invalid token"), "{sent}");
    assert!(!sent.contains("ghp_stale"), "{sent}");
}

const OTHER: &str = "https://example.test";

fn two_resources() -> FakeHost {
    FakeHost::speaking("1.1.0")
        .with_agents(json!([
            {
                "provider": "copilotcli", "displayName": "Copilot", "description": "",
                "models": [], "protectedResources": [{ "resource": GITHUB }]
            },
            {
                "provider": "other", "displayName": "Other", "description": "",
                "models": [], "protectedResources": [{ "resource": OTHER }]
            }
        ]))
        .accepting_token("ghp_good")
}

#[tokio::test]
async fn the_token_is_sent_for_its_own_resource_only() {
    let host = two_resources();
    let hub = Hub::over_signing_in(host.transport(), "ghp_good")
        .await
        .expect("the hub connects");

    Backend::new_session(hub.as_ref(), under("copilotcli"))
        .await
        .expect("started");
    let message = refusal(&hub, "other").await;

    assert_eq!(
        host.requests("authenticate"),
        [json!({ "channel": "ahp-root://", "resource": GITHUB, "token": "ghp_good" })]
    );
    assert!(message.contains(OTHER), "{message}");
    assert!(message.contains("no token"), "{message}");
    assert_eq!(host.requests("createSession").len(), 1);
}

#[tokio::test]
async fn the_token_is_not_sent_in_the_clear_off_the_machine_and_the_tailnet() {
    for url in ["ws://desk.example:8765/", "ws://192.168.1.2:8765/"] {
        let host = host();
        let hub = Hub::over_signing_in_at(host.transport(), url, "ghp_good")
            .await
            .expect("the hub connects");

        let message = refusal(&hub, "copilotcli").await;

        assert!(message.contains(GITHUB), "{url}: {message}");
        assert!(message.contains("unencrypted"), "{url}: {message}");
        assert!(!message.contains("ghp_good"), "{url}: {message}");
        assert_eq!(host.requests("authenticate").len(), 0, "{url}");
        assert_eq!(host.requests("createSession").len(), 0, "{url}");
        Backend::new_session(hub.as_ref(), under("claude"))
            .await
            .expect("an agent that requires nothing is served");
    }
}

#[tokio::test]
async fn the_token_is_sent_over_wss_and_to_this_machine_and_the_tailnet() {
    for url in [
        "wss://desk.example/",
        "ws://127.0.0.1:8765/",
        "ws://100.101.102.103:8765/",
        "ws://desk.tail1234.ts.net:8765/",
    ] {
        let host = host();
        let hub = Hub::over_signing_in_at(host.transport(), url, "ghp_good")
            .await
            .expect("the hub connects");

        Backend::new_session(hub.as_ref(), under("copilotcli"))
            .await
            .unwrap_or_else(|error| panic!("{url}: {error:?}"));

        assert_eq!(host.requests("authenticate").len(), 1, "{url}");
    }
}
