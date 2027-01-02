//! Starting a hydra session through the translator.

use uniji_server::snapshot::SnapshotHold;

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::envelope::error_code;
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, NewSessionResponse, OpenSessionRequest,
};
use uniji_protocol::session_options::SessionConfigOption;
use uniji_server::testing::ServedClient;

const TOKEN: &str = "secret";

fn model(current: &str) -> Value {
    json!({
        "id": "model",
        "name": "Model",
        "type": "select",
        "currentValue": current,
        "options": [{"value": "opus", "name": "Opus"}, {"value": "sonnet", "name": "Sonnet"}],
    })
}

fn agent(id: &str, installed: &str) -> Value {
    json!({"id": id, "name": id, "installed": installed})
}

async fn connected() -> (FakeHydra, Arc<Hub>) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.set_default_agent("claude-acp");
    hydra.put_agents(vec![agent("claude-acp", "yes"), agent("codex-acp", "yes")]);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

async fn new_session(hub: &Arc<Hub>, params: Value) -> Value {
    let mut client = ServedClient::greeted(Arc::clone(hub)).await;
    client.call("session/new", params).await
}

fn created(reply: &Value) -> NewSessionResponse {
    serde_json::from_value(reply["result"].clone())
        .unwrap_or_else(|error| panic!("{reply}: {error}"))
}

#[tokio::test]
async fn a_new_session_names_the_agent_and_cwd() {
    let (hydra, hub) = connected().await;

    let reply = new_session(
        &hub,
        json!({"cwd": "/tmp/w", "_meta": {"sh.uniji/sessionNew": {"agent": "codex-acp"}}}),
    )
    .await;

    created(&reply);
    let sent = &hydra.news()[0];
    assert_eq!(sent["cwd"], "/tmp/w");
    assert_eq!(
        sent.pointer("/_meta/hydra-acp/agentId"),
        Some(&json!("codex-acp"))
    );
    assert_eq!(
        sent.pointer("/_meta/hydra-acp/interactive"),
        Some(&json!(true))
    );
}

#[tokio::test]
async fn a_new_session_keeps_form_elicitation_from_its_agent() {
    let (hydra, hub) = connected().await;

    created(&new_session(&hub, json!({"cwd": "/tmp/w"})).await);

    assert_eq!(
        hydra.news()[0].pointer("/_meta/hydra-acp/elicitationForms"),
        Some(&json!(false))
    );
}

#[tokio::test]
async fn a_new_session_without_an_adapter_takes_hydras_default() {
    let (hydra, hub) = connected().await;

    created(&new_session(&hub, json!({"cwd": "/tmp/w"})).await);

    assert_eq!(
        hydra.news()[0].pointer("/_meta/hydra-acp/agentId"),
        Some(&json!("claude-acp"))
    );
}

#[tokio::test]
async fn a_new_session_is_listed_open_and_carries_its_options() {
    let (hydra, hub) = connected().await;
    hydra.declare_new(json!({"configOptions": [model("opus")]}));

    let session = created(&new_session(&hub, json!({"cwd": "/tmp/w"})).await);

    let ids: Vec<String> = session
        .config_options
        .iter()
        .map(|option: &SessionConfigOption| option.config_id.0.to_string())
        .collect();
    assert_eq!(ids, ["model"]);
    let listed: ListSessionsResponse = serde_json::from_value(
        hub.list_sessions(ListSessionsRequest::default())
            .await
            .expect("lists"),
    )
    .expect("a session/list result");
    assert!(
        listed
            .sessions
            .iter()
            .any(|row| *row.id == *session.session_id.0)
    );
    hub.open_session(
        OpenSessionRequest {
            session_id: session.session_id.clone().to_string(),
            limit: None,
        },
        &SnapshotHold::none(),
    )
    .await
    .expect("opens");
    assert_eq!(hydra.attaches(), Vec::<Value>::new());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_hydra_sends_right_behind_the_reply_is_held() {
    let (hydra, hub) = connected().await;
    hydra.announce_on_new(json!({
        "sessionUpdate": "available_commands_update",
        "availableCommands": [{"name": "hello", "description": "Say hello"}],
    }));
    let mut client = ServedClient::greeted(Arc::clone(&hub)).await;

    for attempt in 0..50 {
        let reply = client.call("session/new", json!({"cwd": "/tmp/w"})).await;
        let session = created(&reply);
        let held = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let opened: uniji_protocol::session::OpenSessionResponse = serde_json::from_value(
                    hub.open_session(
                        OpenSessionRequest {
                            session_id: session.session_id.clone().to_string(),
                            limit: None,
                        },
                        &SnapshotHold::none(),
                    )
                    .await
                    .expect("opens"),
                )
                .expect("a session/open result");
                if !opened.available_commands.is_empty() {
                    return opened.available_commands;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!("attempt {attempt}: the commands sent behind the reply were dropped")
        });
        let names: Vec<&str> = held
            .iter()
            .map(uniji_protocol::entry::v2::AvailableCommand::name)
            .collect();
        assert_eq!(names, ["hello"]);
    }
}

#[tokio::test]
async fn a_refused_starting_value_still_creates_the_session() {
    let (hydra, hub) = connected().await;
    hydra.declare_new(json!({"configOptions": [model("opus")]}));

    let reply = new_session(
        &hub,
        json!({"cwd": "/tmp/w", "configOptions": [{"configId": "nope", "type": "id", "value": "x"}]}),
    )
    .await;

    let session = created(&reply);
    assert_eq!(session.config_options.len(), 1);
    assert_eq!(hydra.news().len(), 1);
}

#[tokio::test]
async fn a_new_session_without_a_cwd_takes_hydras_default_cwd() {
    let (hydra, hub) = connected().await;
    hydra.set_default_cwd("/srv/home");

    created(&new_session(&hub, json!({})).await);

    assert_eq!(hydra.news()[0]["cwd"], "/srv/home");
}

#[tokio::test]
async fn a_foreign_adapter_is_refused_and_nothing_is_sent() {
    let (hydra, hub) = connected().await;

    let reply = new_session(
        &hub,
        json!({"cwd": "/tmp/w", "_meta": {"sh.uniji/sessionNew": {"agent": "claude"}}}),
    )
    .await;

    assert_eq!(
        reply["error"]["code"],
        error_code::INVALID_PARAMS,
        "{reply}"
    );
    assert_eq!(reply["error"]["data"]["reason"], "unknownAgent", "{reply}");
    assert_eq!(hydra.news(), Vec::<Value>::new());
}

#[tokio::test]
async fn an_uninstalled_agent_is_refused_with_its_remedy() {
    let (hydra, hub) = connected().await;
    hydra.put_agents(vec![agent("codex-acp", "no")]);

    let reply = new_session(
        &hub,
        json!({"cwd": "/tmp/w", "_meta": {"sh.uniji/sessionNew": {"agent": "codex-acp"}}}),
    )
    .await;

    assert_eq!(
        reply["error"]["code"],
        error_code::AGENT_UNAVAILABLE,
        "{reply}"
    );
    assert!(
        reply["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("hydra-acp agent install codex-acp")),
        "{reply}"
    );
    assert_eq!(hydra.news(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_hidden_registry_uvx_agent_is_refused_with_its_remedy() {
    let (hydra, hub) = connected().await;
    hydra.put_agents(vec![agent("fast-agent", "lazy")]);

    let reply = new_session(
        &hub,
        json!({"cwd": "/tmp/w", "_meta": {"sh.uniji/sessionNew": {"agent": "fast-agent"}}}),
    )
    .await;

    assert_eq!(
        reply["error"]["code"],
        error_code::AGENT_UNAVAILABLE,
        "{reply}"
    );
    assert!(
        reply["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("under `agents` in hydra's config")),
        "{reply}"
    );
    assert_eq!(hydra.news(), Vec::<Value>::new());
}

#[tokio::test]
async fn starting_config_is_set_after_creation() {
    let (hydra, hub) = connected().await;
    hydra.declare_new(json!({"configOptions": [model("opus")]}));

    let session = created(
        &new_session(
            &hub,
            json!({"cwd": "/tmp/w", "configOptions": [{"configId": "model", "type": "id", "value": "sonnet"}]}),
        )
        .await,
    );

    let set = &hydra.set_config_options()[0];
    assert_eq!(set["sessionId"], json!(session.session_id));
    assert_eq!(set["value"], "sonnet");
    let SessionConfigOption { kind, .. } = &session.config_options[0];
    let uniji_protocol::session_options::SessionConfigKind::Select(select) = kind else {
        panic!("model is a select");
    };
    assert_eq!(select.current_value.0.to_string(), "sonnet");
}

#[tokio::test]
async fn an_uninstalled_default_agent_is_started_for_hydra_to_install() {
    let (hydra, hub) = connected().await;
    hydra.put_agents(vec![agent("claude-acp", "no")]);

    created(
        &new_session(
            &hub,
            json!({"cwd": "/tmp/w", "_meta": {"sh.uniji/sessionNew": {"agent": "claude-acp"}}}),
        )
        .await,
    );

    assert_eq!(
        hydra.news()[0].pointer("/_meta/hydra-acp/agentId"),
        Some(&json!("claude-acp"))
    );
}

const SOURCE: &str = "/Users/someone/Code/app";

async fn listed(hub: &Arc<Hub>) -> Vec<uniji_protocol::session::SessionInfo> {
    let listed: ListSessionsResponse = serde_json::from_value(
        hub.list_sessions(ListSessionsRequest::default())
            .await
            .expect("lists"),
    )
    .expect("a session/list result");
    listed.sessions
}

fn assert_in_a_workspace(row: &uniji_protocol::session::SessionInfo, label: &str) {
    let path = format!("/Users/someone/.hydra-acp/workspaces/ab12cd34/{label}");
    assert_eq!(row.cwd.as_deref(), Some(std::path::Path::new(&path)));
    assert_eq!(row.repo(), Some("app"));
    let checkout = row.uniji.checkout.as_ref().expect("a checkout");
    assert!(checkout.is_git);
    assert_eq!(
        checkout.worktree,
        Some(uniji_protocol::session::WorktreeKind::Managed)
    );
    assert_eq!(
        checkout.branch.as_deref(),
        Some(format!("hydra/{label}").as_str())
    );
    assert_eq!(checkout.main_checkout, None);
}

#[tokio::test]
async fn a_session_asked_in_a_new_worktree_runs_in_a_hydra_workspace() {
    let (hydra, hub) = connected().await;

    let session = created(
        &new_session(
            &hub,
            json!({"cwd": SOURCE, "_meta": {"sh.uniji/sessionNew": {"worktree": {}}}}),
        )
        .await,
    );

    let sent = &hydra.news()[0];
    assert_eq!(sent["cwd"], SOURCE);
    let asked = sent
        .pointer("/_meta/hydra-acp/workspace")
        .expect("a workspace asked for");
    assert_eq!(asked["required"], true, "{sent}");
    let label = asked["label"].as_str().expect("a label");
    assert!(
        label.len() == 14
            && label.starts_with("uniji-")
            && label[6..].chars().all(|digit| digit.is_ascii_hexdigit()),
        "{label}"
    );
    let rows = listed(&hub).await;
    let row = rows
        .iter()
        .find(|row| *row.id == *session.session_id.0)
        .expect("the new session is listed");
    assert_in_a_workspace(row, label);
}

#[tokio::test]
async fn a_workspace_session_reads_the_same_from_hydras_record() {
    let (hydra, hub) = connected().await;
    let session = created(
        &new_session(
            &hub,
            json!({"cwd": SOURCE, "_meta": {"sh.uniji/sessionNew": {"worktree": {}}}}),
        )
        .await,
    );
    let label = hydra.news()[0]
        .pointer("/_meta/hydra-acp/workspace/label")
        .and_then(Value::as_str)
        .expect("a label")
        .to_string();

    let fresh = Hub::connect(&hydra.url, TOKEN).await.expect("connects");

    let rows = listed(&fresh).await;
    let row = rows
        .iter()
        .find(|row| *row.id == *session.session_id.0)
        .expect("listed from hydra's record");
    assert_in_a_workspace(row, &label);
}

#[tokio::test]
async fn a_worktree_outside_a_repository_is_refused_and_no_session_runs() {
    let (hydra, hub) = connected().await;
    hydra.outside_repository("/tmp/w");

    let reply = new_session(
        &hub,
        json!({"cwd": "/tmp/w", "_meta": {"sh.uniji/sessionNew": {"worktree": {}}}}),
    )
    .await;

    assert_eq!(
        reply["error"]["code"],
        error_code::INVALID_PARAMS,
        "{reply}"
    );
    assert_eq!(
        reply["error"]["data"],
        json!({"reason": "notARepository", "cwd": "/tmp/w"}),
        "{reply}"
    );
    assert_eq!(listed(&hub).await, Vec::new());
}

#[tokio::test]
async fn a_worktree_hydra_cannot_make_says_why() {
    for (said, data) in [
        (
            "/tmp/w has no commits yet, so there is nothing to branch from",
            json!({"reason": "noCommits", "cwd": "/tmp/w"}),
        ),
        (
            "no free name available for \"uniji\"",
            json!({
                "reason": "worktreeFailed", "cwd": "/tmp/w",
                "detail": "no free name available for \"uniji\"",
            }),
        ),
    ] {
        let (hydra, hub) = connected().await;
        hydra.refuse_workspaces("/tmp/w", said);

        let reply = new_session(
            &hub,
            json!({"cwd": "/tmp/w", "_meta": {"sh.uniji/sessionNew": {"worktree": {}}}}),
        )
        .await;

        assert_eq!(
            reply["error"]["code"],
            error_code::INVALID_PARAMS,
            "{reply}"
        );
        assert_eq!(reply["error"]["data"], data, "{reply}");
        assert_eq!(listed(&hub).await, Vec::new());
    }
}

#[tokio::test]
async fn a_session_asked_without_a_worktree_asks_hydra_for_no_workspace() {
    let (hydra, hub) = connected().await;

    created(&new_session(&hub, json!({"cwd": SOURCE})).await);

    assert_eq!(hydra.news()[0].pointer("/_meta/hydra-acp/workspace"), None);
    let rows = listed(&hub).await;
    assert_eq!(rows[0].uniji.checkout, None);
    assert_eq!(rows[0].repo(), None);
}

#[tokio::test]
async fn a_title_given_at_the_start_is_the_sessions() {
    let (hydra, hub) = connected().await;
    let title = "é".repeat(201);

    let session = created(
        &new_session(
            &hub,
            json!({"cwd": "/tmp/w", "_meta": {"sh.uniji/daemon": {"title": title}}}),
        )
        .await,
    );

    let cut = "é".repeat(200);
    assert_eq!(
        hydra.news()[0].pointer("/_meta/hydra-acp/title"),
        Some(&json!(cut))
    );
    let listed = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("listed");
    let listed: ListSessionsResponse = serde_json::from_value(listed).expect("a list");
    let row = listed
        .sessions
        .iter()
        .find(|row| row.id == session.session_id.to_string())
        .expect("the new session");
    assert_eq!(row.title, cut);
}
