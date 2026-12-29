//! VS Code's own host, looked up in a stand-in registry: reached once it opens, again after a
//! restart, given up while it stays closed, and left its agents' sign-ins.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_ahp::testing::FakeHost;
use uniji_ahp::vscode::Registry;
use uniji_ahp::{Error, Hub, open_vscode_pipe};
use uniji_protocol::envelope::error_code;
use uniji_protocol::session::NewSessionRequest;
use uniji_server::backend::Backend;
use uniji_server::pipe::{Delivery, OpenError};

use crate::common::{
    CHAT, SESSION, chat_state, host_with_chat, message, open, rows, session_state,
};

const FIRST: &str = "first-t0ken";
const SECOND: &str = "second-t0ken";
const AUTH_REQUIRED: i32 = -32007;

fn agents() -> Value {
    json!([{
        "provider": "copilotcli", "displayName": "Copilot", "description": "", "models": [],
        "protectedResources": [{ "resource": "https://api.github.com" }]
    }])
}

fn vscode() -> tempfile::TempDir {
    let user_data = tempfile::tempdir().expect("a data directory");
    let entries = user_data.path().join("agent-host/local-endpoint/entries");
    std::fs::create_dir_all(entries).expect("a registry");
    user_data
}

async fn connected(user_data: &Path) -> Result<Arc<Hub>, Error> {
    Hub::connect_vscode(Registry::at(user_data)).await
}

fn under_copilot() -> NewSessionRequest {
    NewSessionRequest {
        cwd: Some(PathBuf::from("/tmp/work")),
        ..NewSessionRequest::default()
    }
    .with_adapter("copilotcli".to_string())
}

async fn until(what: &str, done: impl Fn() -> bool) {
    for _ in 0..500 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never: {what}");
}

#[tokio::test]
async fn a_closed_vs_code_is_away_and_is_reached_once_it_opens() {
    let user_data = vscode();
    let registry = || Registry::at(user_data.path());
    let away = open_vscode_pipe(registry()).await.expect_err("closed");
    assert!(
        matches!(&away, OpenError::Away { reason, closed: true } if reason == "VS Code is not running"),
        "{away:?}"
    );

    let host = FakeHost::speaking("1.1.0");
    let _window = host.open_vscode(user_data.path(), FIRST).expect("opens");
    open_vscode_pipe(registry()).await.expect("reached");
    assert_eq!(host.requests("initialize").len(), 1);
}

#[tokio::test]
async fn a_host_that_does_not_answer_or_refuses_its_own_token_is_away_and_its_token_unsaid() {
    let user_data = vscode();
    let host = FakeHost::speaking("1.1.0");
    let _window = host.open_vscode(user_data.path(), FIRST).expect("opens");
    let entry = std::fs::read_dir(user_data.path().join("agent-host/local-endpoint/entries"))
        .expect("a registry")
        .next()
        .expect("an entry")
        .expect("reads")
        .path();
    let published = std::fs::read_to_string(&entry).expect("reads");

    std::fs::write(&entry, published.replace(FIRST, SECOND)).expect("writes");
    let refused = connected(user_data.path()).await.expect_err("refused");
    std::fs::write(&entry, published.replace(".sock", ".gone")).expect("writes");
    let unanswered = connected(user_data.path()).await.expect_err("no socket");

    for (error, token, says) in [(refused, SECOND, "refused"), (unanswered, FIRST, "answer")] {
        let said = format!("{error} {error:?}");
        assert!(matches!(error, Error::Away { closed: false, .. }), "{said}");
        assert!(said.contains("VS Code") && said.contains(says), "{said}");
        assert!(!said.contains(token), "{said}");
    }
}

#[tokio::test]
async fn a_vs_code_of_an_unknown_protocol_is_away_rather_than_refused() {
    let user_data = vscode();
    let newer = FakeHost::speaking("2.0.0");
    let _window = newer.open_vscode(user_data.path(), FIRST).expect("opens");
    let error = connected(user_data.path()).await.expect_err("unknown");
    assert!(
        matches!(&error, Error::Away { reason, closed: false } if reason.contains("2.0.0")),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_restarted_vs_code_is_reached_again_at_its_new_socket_with_its_new_token() {
    let user_data = vscode();
    let first = host_with_chat(chat_state(&json!([]), &Value::Null)).with_snapshot_seq(900);
    let window = first.open_vscode(user_data.path(), FIRST).expect("opens");
    let hub = connected(user_data.path()).await.expect("reached");
    open(&hub).await;

    window.close();
    let running = json!({
        "id": "t9", "startedAt": "2026-12-11T10:00:00Z", "message": message("Long job"),
        "responseParts": []
    });
    let second = host_with_chat(chat_state(&json!([]), &running))
        .with_reconnect_refused(-32008, "unknown client");
    let _window = second.open_vscode(user_data.path(), SECOND).expect("opens");

    until("a handshake with the new host", || {
        second.requests("subscribe").len() >= 2
    })
    .await;
    until_running(&hub).await;
    assert_eq!(rows(&hub).await.len(), 1);

    second.drop_connection();
    until("another resume", || second.requests("reconnect").len() == 2).await;
    assert_eq!(
        second.requests("reconnect")[1]["lastSeenServerSeq"],
        0,
        "the first host's numbering is not the second's"
    );
}

async fn until_running(hub: &Hub) {
    for _ in 0..500 {
        if open(hub).await["state"] == "running" {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the chat was never read from the new host");
}

#[tokio::test]
async fn a_vs_code_that_stays_closed_ends_the_connection() {
    let user_data = vscode();
    let host = FakeHost::speaking("1.1.0");
    let window = host.open_vscode(user_data.path(), FIRST).expect("opens");
    let hub = connected(user_data.path()).await.expect("reached");
    let given_up = hub.refused();
    window.close();
    tokio::time::pause();
    let closed = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(60), given_up)
        .await
        .expect("the connection ends");
    let waited = closed.elapsed();
    assert!(
        (Duration::from_secs(9)..Duration::from_secs(15)).contains(&waited),
        "{waited:?}"
    );
    let stopping = Backend::stopping(hub.as_ref());
    assert!(
        tokio::time::timeout(Duration::from_secs(60), stopping)
            .await
            .is_err(),
        "a closed VS Code is not told as a server that restarts"
    );
}

#[tokio::test]
async fn a_vs_code_that_stays_closed_ends_its_pipe() {
    let user_data = vscode();
    let host = FakeHost::speaking("1.1.0");
    let window = host.open_vscode(user_data.path(), FIRST).expect("opens");
    let mut pipe = open_vscode_pipe(Registry::at(user_data.path()))
        .await
        .expect("reached");
    window.close();
    tokio::time::pause();
    let ended = tokio::time::timeout(Duration::from_secs(60), pipe.next()).await;
    assert_eq!(ended.expect("the pipe ends"), Delivery::Closed(None));
}

#[tokio::test]
async fn a_session_under_an_agent_that_requires_a_sign_in_reaches_the_host_which_is_sent_none() {
    let user_data = vscode();
    let host = FakeHost::speaking("1.1.0").with_agents(agents());
    let _window = host.open_vscode(user_data.path(), FIRST).expect("opens");
    let hub = connected(user_data.path()).await.expect("reached");

    Backend::new_session(hub.as_ref(), under_copilot())
        .await
        .expect("made");

    let asked = host.requests("createSession");
    assert_eq!(asked.len(), 1, "{asked:#?}");
    assert_eq!(asked[0]["provider"], "copilotcli");
    assert_eq!(host.requests("authenticate"), Vec::<Value>::new());
}

#[tokio::test]
async fn a_session_the_host_refuses_for_want_of_a_sign_in_says_it_is_signed_out_in_vs_code() {
    let refusing = || {
        FakeHost::speaking("1.1.0")
            .with_agents(agents())
            .refusing_sessions(AUTH_REQUIRED, "Authentication is required")
    };
    let user_data = vscode();
    let host = refusing();
    let _window = host.open_vscode(user_data.path(), FIRST).expect("opens");
    let hub = connected(user_data.path()).await.expect("reached");
    let error = Backend::new_session(hub.as_ref(), under_copilot())
        .await
        .expect_err("refused");
    assert_eq!(error.reason(), Some("signedOut"), "{error:?}");
    let data = error.data.clone().expect("members");
    assert_eq!(data["name"], "copilotcli");
    assert_eq!(data.get("resource"), None);
    for said in [
        error.message.as_str(),
        data["detail"].as_str().unwrap_or_default(),
    ] {
        assert!(said.contains("Copilot is signed out in VS Code"), "{said}");
        assert!(said.contains("Authentication is required"), "{said}");
    }

    let declared = Hub::over_signing_in(refusing().transport(), "ghp_good")
        .await
        .expect("connects");
    let error = Backend::new_session(declared.as_ref(), under_copilot())
        .await
        .expect_err("refused");
    assert_eq!(error.reason(), None, "{error:?}");
    assert_eq!(error.message, "Authentication is required");
}

/// A chat whose one turn failed with `error`.
fn failed_with(error: &Value) -> Value {
    let turns = json!([{
        "id": "t1", "message": message("Go"), "state": "error",
        "responseParts": [{ "kind": "error", "error": error }]
    }]);
    chat_state(&turns, &Value::Null)
}

fn copilots_session(host: FakeHost) -> FakeHost {
    let mut session = session_state();
    session["provider"] = json!("copilotcli");
    host.with_agents(agents()).with_snapshot(SESSION, session)
}

#[tokio::test]
async fn a_turn_that_fails_for_want_of_a_sign_in_says_it_is_signed_out_in_vs_code() {
    let signed_out = [
        json!({ "errorType": "authentication", "message": "Session was not authenticated" }),
        json!({ "errorType": "sendFailed", "message": "Authentication is required to use Claude" }),
    ];
    for error in &signed_out {
        let user_data = vscode();
        let host = copilots_session(host_with_chat(failed_with(error)));
        let _window = host.open_vscode(user_data.path(), FIRST).expect("opens");
        let hub = connected(user_data.path()).await.expect("reached");
        let read = open(&hub).await.to_string();
        assert!(read.contains("Copilot is signed out in VS Code"), "{read}");
        assert!(
            read.contains(error["message"].as_str().expect("words")),
            "{read}"
        );
    }

    let other = json!({ "errorType": "quota", "message": "Out of requests" });
    let user_data = vscode();
    let host = copilots_session(host_with_chat(failed_with(&other)));
    let _window = host.open_vscode(user_data.path(), FIRST).expect("opens");
    let hub = connected(user_data.path()).await.expect("reached");
    let read = open(&hub).await.to_string();
    assert!(
        read.contains("Out of requests") && !read.contains("signed out"),
        "{read}"
    );

    let declared = copilots_session(host_with_chat(failed_with(&signed_out[0])));
    let hub = Hub::over(declared.transport()).await.expect("connects");
    let read = open(&hub).await.to_string();
    assert!(
        read.contains("Session was not authenticated") && !read.contains("signed out"),
        "{read}"
    );
}

#[tokio::test]
async fn a_session_the_host_starts_and_cannot_make_says_it_is_signed_out_in_vs_code() {
    let mut session = session_state();
    session["provider"] = json!("copilotcli");
    session["creationError"] = json!({
        "errorType": "sendFailed", "message": "Authentication is required to use Claude"
    });
    let host = host_with_chat(chat_state(&json!([]), &Value::Null))
        .with_agents(agents())
        .with_snapshot(SESSION, session);
    let user_data = vscode();
    let _window = host.open_vscode(user_data.path(), FIRST).expect("opens");
    let hub = connected(user_data.path()).await.expect("reached");
    let request = serde_json::from_value(json!({ "sessionId": SESSION })).expect("a request");
    let error = hub
        .open_session(request, &uniji_server::snapshot::SnapshotHold::none())
        .await
        .expect_err("never made");
    assert_eq!(error.reason(), Some("signedOut"), "{error:?} {CHAT}");
}

#[tokio::test]
async fn a_claude_vs_code_has_no_model_for_is_offered_with_its_remedy_and_not_started() {
    let user_data = vscode();
    let agent = |provider: &str, models: Value| json!({ "provider": provider, "displayName": provider, "description": "", "models": models });
    let model = json!([{ "id": "opus", "provider": "claude", "name": "Opus" }]);
    let host = FakeHost::speaking("1.1.0").with_agents(json!([
        agent("claude", json!([])),
        agent("codex", json!([])),
    ]));
    let _window = host.open_vscode(user_data.path(), FIRST).expect("opens");
    let hub = connected(user_data.path()).await.expect("connects");

    let offered = Backend::adapters(hub.as_ref()).await;
    let read: Vec<_> = offered
        .iter()
        .map(|agent| (agent.command.as_str(), agent.available))
        .collect();
    assert_eq!(read, [("ahp:claude", false), ("ahp:codex", true)]);
    let remedy = offered[0].remedy.as_deref().expect("a remedy");
    assert!(remedy.contains("claude.ai"), "{remedy}");

    let start = NewSessionRequest {
        cwd: Some(PathBuf::from("/tmp/work")),
        ..NewSessionRequest::default()
    };
    let refused = Backend::new_session(
        hub.as_ref(),
        start.clone().with_adapter("claude".to_string()),
    )
    .await
    .expect_err("refused");
    assert_eq!(refused.code, error_code::AGENT_UNAVAILABLE);
    assert_eq!(host.requests("createSession"), Vec::<Value>::new());
    let _ = Backend::new_session(hub.as_ref(), start).await;
    assert_eq!(host.requests("createSession")[0]["provider"], "codex");

    host.push(
        "action",
        json!({
            "channel": "ahp-root://", "serverSeq": 1,
            "action": { "type": "root/agentsChanged", "agents": [agent("claude", model)] },
        }),
    )
    .await;
    for _ in 0..500 {
        if Backend::adapters(hub.as_ref()).await[0].available {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("a Claude with a model stays unavailable");
}

#[tokio::test]
async fn an_agent_vs_code_has_not_downloaded_is_offered_with_its_remedy_until_it_is() {
    let user_data = vscode();
    let status =
        |download: &str| json!({ "vscode.agentSdkSetup.status.codex": { "download": download } });
    let host = FakeHost::speaking("1.1.0")
        .with_agents(json!([
            { "provider": "codex", "displayName": "Codex", "description": "", "models": [] }
        ]))
        .with_root_config(status("notDownloaded"));
    let _window = host.open_vscode(user_data.path(), FIRST).expect("opens");
    let hub = connected(user_data.path()).await.expect("connects");

    let offered = Backend::adapters(hub.as_ref()).await;
    assert!(!offered[0].available);
    let remedy = offered[0].remedy.as_deref().expect("a remedy");
    assert!(remedy.contains("not downloaded Codex"), "{remedy}");

    host.push(
        "action",
        json!({
            "channel": "ahp-root://", "serverSeq": 1,
            "action": { "type": "root/configChanged", "config": status("ready") },
        }),
    )
    .await;
    for _ in 0..500 {
        if Backend::adapters(hub.as_ref()).await[0].available {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("a downloaded Codex stays unavailable");
}
