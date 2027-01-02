//! A new session is made on the host, under one of the host's agents, and opened like any other.

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{Value, json};
use uniji_ahp::Hub;
use uniji_ahp::testing::FakeHost;
use uniji_protocol::event::Event;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse};
use uniji_server::backend::{Backend, Withdrawal};

use crate::common::{hub, open_id, rows, try_open};

fn agents() -> Value {
    json!([
        { "provider": "claude-acp", "displayName": "Claude", "description": "", "models": [] },
        { "provider": "codex-acp", "displayName": "Codex", "description": "", "models": [] }
    ])
}

async fn host() -> (FakeHost, Arc<Hub>) {
    let host = FakeHost::speaking("1.1.0").with_agents(agents());
    let hub = hub(&host).await;
    (host, hub)
}

fn in_directory(cwd: &str) -> NewSessionRequest {
    NewSessionRequest {
        cwd: Some(PathBuf::from(cwd)),
        ..NewSessionRequest::default()
    }
}

async fn started(hub: &Hub, params: NewSessionRequest) -> NewSessionResponse {
    let reply = Backend::new_session(hub, params).await.expect("started");
    serde_json::from_value(reply).expect("a created session")
}

#[tokio::test]
async fn the_hosts_agents_are_advertised() {
    let (_host, hub) = host().await;

    let advertised = Backend::adapters(hub.as_ref()).await;

    let named: Vec<(&str, Option<&str>)> = advertised
        .iter()
        .map(|agent| (agent.name.as_str(), agent.label.as_deref()))
        .collect();
    assert_eq!(
        named,
        [("claude-acp", Some("Claude")), ("codex-acp", Some("Codex"))]
    );
}

#[tokio::test]
async fn a_new_session_is_created_on_the_host_under_its_agent_and_directory() {
    let (host, hub) = host().await;

    let created = started(
        &hub,
        in_directory("/tmp/work").with_adapter("codex-acp".to_string()),
    )
    .await;

    let asked = host.requests("createSession");
    assert_eq!(asked.len(), 1, "{asked:#?}");
    let channel = asked[0]["channel"].as_str().expect("a channel");
    assert!(channel.starts_with("codex-acp:/"), "{channel}");
    assert_eq!(asked[0]["provider"], "codex-acp");
    assert_eq!(asked[0]["workingDirectories"], json!(["file:///tmp/work"]));
    assert_eq!(created.session_id.to_string(), channel);
}

#[tokio::test]
async fn a_new_session_without_an_agent_takes_the_hosts_first() {
    let (host, hub) = host().await;

    started(&hub, in_directory("/tmp/work")).await;

    assert_eq!(host.requests("createSession")[0]["provider"], "claude-acp");
}

#[tokio::test]
async fn a_new_session_opens_empty() {
    let (_host, hub) = host().await;
    let created = started(&hub, in_directory("/tmp/work")).await;

    let opened = open_id(&hub, &created.session_id.to_string()).await;

    assert_eq!(opened["transcript"], json!([]), "{opened:#}");
    assert_eq!(opened["state"], "idle");
}

#[tokio::test]
async fn a_start_retried_under_its_key_answers_the_session_it_made() {
    let (host, hub) = host().await;
    let key: uniji_protocol::entry::v2::IdempotencyKey =
        serde_json::from_value(json!("start-7f3a")).expect("a key");

    let first = started(&hub, in_directory("/tmp/work").with_start_key(key.clone())).await;
    let again = started(&hub, in_directory("/tmp/work").with_start_key(key)).await;

    assert_eq!(first.session_id, again.session_id);
    assert_eq!(host.requests("createSession").len(), 1);
}

#[tokio::test]
async fn a_session_the_host_fails_to_make_loses_its_row_and_announces_the_failure() {
    let (host, hub) = host().await;
    let mut events = hub.events();
    let key: uniji_protocol::entry::v2::IdempotencyKey =
        serde_json::from_value(json!("start-5b2e")).expect("a key");
    let created = started(&hub, in_directory("/tmp/work").with_start_key(key.clone())).await;
    let id = created.session_id.to_string();
    assert!(rows(&hub).await.iter().any(|row| row["sessionId"] == id));

    host.push(
        "action",
        json!({ "channel": id, "serverSeq": 1, "action": {
            "type": "session/creationFailed",
            "error": { "errorType": "backend", "message": "no such model" },
        } }),
    )
    .await;

    let (mut noticed, mut deleted) = (None, false);
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while noticed.is_none() || !deleted {
            match events.recv().await {
                Ok((Event::SessionNotice(notice), _)) if notice.session_id == id => {
                    noticed = Some(notice.notice);
                }
                Ok((Event::SessionDeleted(gone), _)) if gone.session_id == id => deleted = true,
                _ => {}
            }
        }
    })
    .await
    .expect("the failure announced and the row deleted");
    let noticed = noticed.expect("a notice");
    assert_eq!(noticed.description.as_deref(), Some("no such model"));
    assert!(rows(&hub).await.iter().all(|row| row["sessionId"] != id));
    started(&hub, in_directory("/tmp/work").with_start_key(key)).await;
    assert_eq!(host.requests("createSession").len(), 2);
}

#[tokio::test]
async fn a_session_the_host_made_failed_is_refused_on_open_with_the_hosts_message() {
    let host = FakeHost::speaking("1.1.0")
        .with_agents(agents())
        .with_snapshot(
            "claude-acp:/dead",
            json!({
                "provider": "claude-acp", "title": "", "status": 1, "lifecycle": "creationFailed",
                "activeClients": [], "chats": [],
                "creationError": { "errorType": "backend", "message": "no such model" },
            }),
        );
    let hub = hub(&host).await;

    let refused = try_open(&hub, "claude-acp:/dead", None)
        .await
        .expect_err("refused");

    assert!(refused.message.contains("no such model"), "{refused:?}");
    for _ in 0..200 {
        if host
            .requests("unsubscribe")
            .iter()
            .any(|params| params["channel"] == "claude-acp:/dead")
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the failed session's channel stayed subscribed");
}

#[tokio::test]
async fn a_start_retried_under_its_key_with_another_agent_answers_the_first_session() {
    let (host, hub) = host().await;
    let key: uniji_protocol::entry::v2::IdempotencyKey =
        serde_json::from_value(json!("start-9c1d")).expect("a key");

    let first = started(&hub, in_directory("/tmp/work").with_start_key(key.clone())).await;
    let again = started(
        &hub,
        in_directory("/tmp/work")
            .with_start_key(key)
            .with_adapter("codex-acp".to_string()),
    )
    .await;

    assert_eq!(first.session_id, again.session_id);
    assert_eq!(host.requests("createSession").len(), 1);
}

#[tokio::test]
async fn starts_racing_under_one_key_make_one_session() {
    let (host, hub) = host().await;
    let key: uniji_protocol::entry::v2::IdempotencyKey =
        serde_json::from_value(json!("start-2b8e")).expect("a key");

    let (first, again) = tokio::join!(
        started(&hub, in_directory("/tmp/work").with_start_key(key.clone())),
        started(&hub, in_directory("/tmp/work").with_start_key(key)),
    );

    assert_eq!(first.session_id, again.session_id);
    assert_eq!(host.requests("createSession").len(), 1);
}

#[tokio::test]
async fn a_first_prompt_on_a_new_session_starts_its_turn() {
    let (host, hub) = host().await;
    let created = started(&hub, in_directory("/tmp/work")).await;
    let session = created.session_id.to_string();

    let prompting = {
        let hub = Arc::clone(&hub);
        let session = session.clone();
        tokio::spawn(async move {
            let prompt = serde_json::from_value(json!({
                "sessionId": session, "prompt": [{ "type": "text", "text": "Say hi" }],
            }))
            .expect("a prompt");
            Backend::prompt(hub.as_ref(), prompt, None, Withdrawal::never()).await
        })
    };

    let started = host
        .dispatched("chat/turnStarted")
        .await
        .expect("a turn started");
    let chat = started["channel"].as_str().expect("a chat");
    let id = session.split_once(":/").expect("a provider's session").1;
    assert!(chat.starts_with("ahp-chat:") && chat.contains(id), "{chat}");
    prompting.abort();
}

#[tokio::test]
async fn an_agent_the_host_adds_is_advertised() {
    let (host, hub) = host().await;
    let mut more = agents();
    if let Some(agents) = more.as_array_mut() {
        agents.push(json!({ "provider": "gemini-acp", "displayName": "Gemini", "description": "", "models": [] }));
    }

    host.push(
        "action",
        json!({
            "channel": "ahp-root://", "serverSeq": 1,
            "action": { "type": "root/agentsChanged", "agents": more },
        }),
    )
    .await;

    let mut names = Vec::new();
    for _ in 0..50 {
        names = Backend::adapters(hub.as_ref())
            .await
            .into_iter()
            .map(|agent| agent.name)
            .collect();
        if names.len() == 3 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(names, ["claude-acp", "codex-acp", "gemini-acp"]);
}

#[tokio::test]
async fn the_hosts_default_directory_is_offered_and_a_session_without_one_starts_there() {
    let host = FakeHost::speaking("1.1.0")
        .with_agents(agents())
        .with_default_directory("file:///Users/demo/my%20project");
    let hub = hub(&host).await;

    assert_eq!(
        Backend::default_cwd(hub.as_ref()).as_deref(),
        Some("/Users/demo/my project")
    );
    started(&hub, NewSessionRequest::default()).await;
    assert_eq!(
        host.requests("createSession")[0]["workingDirectories"],
        json!(["file:///Users/demo/my%20project"])
    );
}

#[tokio::test]
async fn a_directory_is_sent_as_an_encoded_file_uri() {
    let (host, hub) = host().await;

    started(&hub, in_directory("/tmp/a b#c")).await;

    assert_eq!(
        host.requests("createSession")[0]["workingDirectories"],
        json!(["file:///tmp/a%20b%23c"])
    );
}

#[tokio::test]
async fn a_new_session_is_listed_before_the_host_lists_it() {
    let (_host, hub) = host().await;
    let created = started(&hub, in_directory("/tmp/work")).await;

    let listed = rows(&hub).await;

    let row = listed
        .iter()
        .find(|row| row["sessionId"] == created.session_id.to_string())
        .unwrap_or_else(|| panic!("not listed: {listed:#?}"));
    assert_eq!(row["cwd"], "/tmp/work");
}

#[tokio::test]
async fn a_session_archived_before_the_host_lists_it_stays_archived() {
    let host = FakeHost::speaking("1.1.0")
        .with_agents(agents())
        .confirming();
    let hub = hub(&host).await;
    let id = started(&hub, in_directory("/tmp/work"))
        .await
        .session_id
        .to_string();

    Backend::archive(
        hub.as_ref(),
        serde_json::from_value(json!({ "sessionId": id })).expect("an archive"),
    )
    .await
    .expect("archived");

    assert!(
        rows(&hub)
            .await
            .iter()
            .all(|row| row["sessionId"] != id.as_str()),
        "the list, which leaves archived sessions out, holds it again"
    );
}

#[tokio::test]
async fn a_session_made_here_whose_draft_the_host_dropped_is_deleted() {
    let host = FakeHost::speaking("1.1.0")
        .with_agents(agents())
        .forgetting_sessions();
    let hub = hub(&host).await;
    let id = started(&hub, in_directory("/tmp/work"))
        .await
        .session_id
        .to_string();

    Backend::delete(
        hub.as_ref(),
        serde_json::from_value(json!({ "sessionId": id })).expect("a delete"),
    )
    .await
    .expect("deleted");

    assert!(
        rows(&hub)
            .await
            .iter()
            .all(|row| row["sessionId"] != id.as_str()),
        "the row stays listed"
    );
}

#[tokio::test]
async fn a_title_given_at_the_start_is_set_on_the_new_session() {
    let host = FakeHost::speaking("1.1.0")
        .with_agents(agents())
        .confirming();
    let hub = hub(&host).await;
    let request = uniji_protocol::daemon::titled(in_directory("/tmp/work"), Some("é".repeat(201)));

    let created = started(&hub, request).await;

    let dispatched = host
        .dispatched("session/titleChanged")
        .await
        .expect("a title change");
    assert_eq!(dispatched["channel"], created.session_id.to_string());
    assert_eq!(dispatched["action"]["title"], "é".repeat(200));
}

#[tokio::test]
async fn a_host_refusing_the_title_still_starts_the_session() {
    let host = FakeHost::speaking("1.1.0")
        .with_agents(agents())
        .confirming()
        .rejecting("session/titleChanged", "the session has not started yet");
    let hub = hub(&host).await;
    let request = uniji_protocol::daemon::titled(
        in_directory("/tmp/work"),
        Some("Release notes".to_string()),
    );

    started(&hub, request).await;
}
