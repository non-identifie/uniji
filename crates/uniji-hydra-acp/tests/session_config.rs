//! Previewing a new hydra session's options through the translator.

use crate::common;
use uniji_protocol::initialize::AgentCapabilitiesExt;
use uniji_protocol::initialize::InitializeRequestExt;

use std::sync::Arc;
use std::time::Duration;

use common::{call, handshaken};
use futures::SinkExt;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::envelope::error_code;
use uniji_protocol::session::{ListSessionsRequest, ListSessionsRequestExt, ListSessionsResponse};
use uniji_protocol::session_options::SessionOptionsResponse;
use uniji_protocol::session_options::{SessionConfigKind, SessionConfigOption};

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
    hydra.declare_new(json!({"configOptions": [model("opus")]}));
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

async fn preview(hub: &Arc<Hub>, params: Value) -> Value {
    let mut client = handshaken(Arc::clone(hub)).await;
    call(&mut client, 1, "session/options", params).await
}

fn previewed(reply: &Value) -> Vec<SessionConfigOption> {
    serde_json::from_value::<SessionOptionsResponse>(reply["result"].clone())
        .unwrap_or_else(|error| panic!("{reply}: {error}"))
        .config_options
}

fn current(options: &[SessionConfigOption], id: &str) -> String {
    let option = options
        .iter()
        .find(|option| &*option.config_id.0 == id)
        .unwrap_or_else(|| panic!("no {id} in {options:?}"));
    let SessionConfigKind::Select(select) = &option.kind else {
        panic!("{id} is a select");
    };
    select.current_value.0.to_string()
}

async fn within(condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the condition held within 5s");
}

async fn listed_ids(hub: &Arc<Hub>) -> Vec<String> {
    let listed: ListSessionsResponse = serde_json::from_value(
        hub.list_sessions(ListSessionsRequest::default().with_reread(true))
            .await
            .expect("lists"),
    )
    .expect("a session/list result");
    listed.sessions.into_iter().map(|row| row.id).collect()
}

#[tokio::test]
async fn initialize_advertises_session_options() {
    let (_hydra, hub) = connected().await;
    let mut client = common::served(Arc::clone(&hub)).await;
    let initialize =
        serde_json::to_value(uniji_protocol::initialize::InitializeRequest::uniji_client(
            uniji_protocol::initialize::Implementation::new("uniji-test", "0.0.0"),
        ))
        .expect("serialises");

    let reply = call(&mut client, 0, "initialize", initialize).await;

    let capabilities: uniji_protocol::initialize::AgentCapabilities =
        serde_json::from_value(reply["result"]["capabilities"].clone())
            .unwrap_or_else(|error| panic!("{error}: {reply}"));
    assert_eq!(
        capabilities.session_options(),
        uniji_protocol::initialize::SessionOptionsSupport {
            preview: true,
            starting_values: true
        },
        "{reply}"
    );
}

#[tokio::test]
async fn a_preview_answers_what_a_new_session_on_the_agent_starts_with() {
    let (hydra, hub) = connected().await;

    let reply = preview(
        &hub,
        json!({"cwd": "/tmp/w", "_meta": {"sh.uniji/sessionOptions": {"agent": "codex-acp"}}}),
    )
    .await;

    assert_eq!(current(&previewed(&reply), "model"), "opus");
    let sent = &hydra.news()[0];
    assert_eq!(sent["cwd"], "/tmp/w");
    assert_eq!(
        sent.pointer("/_meta/hydra-acp/agentId"),
        Some(&json!("codex-acp"))
    );
    assert_eq!(sent.pointer("/_meta/hydra-acp/interactive"), None);
}

#[tokio::test]
async fn the_throwaway_session_is_deleted_and_never_listed() {
    let (hydra, hub) = connected().await;

    previewed(&preview(&hub, json!({"cwd": "/tmp/w"})).await);

    let deleted: Vec<Value> = hydra
        .deletes()
        .iter()
        .map(|params| params["sessionId"].clone())
        .collect();
    assert_eq!(deleted, [json!("hydra_new_1")]);
    assert_eq!(listed_ids(&hub).await, Vec::<String>::new());
}

#[tokio::test]
async fn the_throwaway_is_deleted_when_the_client_leaves_mid_preview() {
    let (hydra, hub) = connected().await;
    hydra.hold_news();
    let mut client = handshaken(Arc::clone(&hub)).await;
    let request = json!({"jsonrpc": "2.0", "id": 1, "method": "session/options", "params": {"cwd": "/tmp/w"}});
    client
        .send(Message::text(request.to_string()))
        .await
        .expect("sent");
    within(|| hydra.held_news() == 1).await;

    drop(client);
    tokio::time::sleep(Duration::from_millis(100)).await;
    hydra.release_news();

    within(|| hydra.deletes().len() == 1).await;
}

#[tokio::test]
async fn previewed_values_are_set_on_the_throwaway_in_order() {
    let (hydra, hub) = connected().await;

    let reply = preview(
        &hub,
        json!({"cwd": "/tmp/w", "_meta": {"sh.uniji/sessionOptions": {"configOptions": [{"configId": "model", "type": "id", "value": "sonnet"}]}}}),
    )
    .await;

    assert_eq!(current(&previewed(&reply), "model"), "sonnet");
    let set = &hydra.set_config_options()[0];
    assert_eq!(set["sessionId"], "hydra_new_1");
    assert_eq!(set["value"], "sonnet");
    assert_eq!(hydra.deletes().len(), 1);
}

#[tokio::test]
async fn a_value_hydra_refuses_leaves_its_option_and_the_throwaway_is_deleted() {
    let (hydra, hub) = connected().await;

    let reply = preview(
        &hub,
        json!({"cwd": "/tmp/w", "_meta": {"sh.uniji/sessionOptions": {"configOptions": [{"configId": "nope", "type": "id", "value": "x"}]}}}),
    )
    .await;

    assert_eq!(current(&previewed(&reply), "model"), "opus");
    assert_eq!(hydra.deletes().len(), 1);
}

#[tokio::test]
async fn a_repeated_preview_answers_from_the_record() {
    let (hydra, hub) = connected().await;

    previewed(&preview(&hub, json!({"cwd": "/tmp/w"})).await);
    let again = preview(&hub, json!({"cwd": "/tmp/w"})).await;

    assert_eq!(current(&previewed(&again), "model"), "opus");
    assert_eq!(hydra.news().len(), 1);
}

#[tokio::test]
async fn a_new_sessions_declaration_answers_the_next_preview() {
    let (hydra, hub) = connected().await;
    let mut client = handshaken(Arc::clone(&hub)).await;
    let created = call(&mut client, 1, "session/new", json!({"cwd": "/tmp/w"})).await;
    assert!(created.get("result").is_some(), "{created}");

    let reply = call(&mut client, 2, "session/options", json!({"cwd": "/tmp/w"})).await;

    assert_eq!(current(&previewed(&reply), "model"), "opus");
    assert_eq!(hydra.news().len(), 1);
    assert_eq!(hydra.deletes(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_preview_of_another_directory_asks_again() {
    let (hydra, hub) = connected().await;

    previewed(&preview(&hub, json!({"cwd": "/tmp/w"})).await);
    previewed(&preview(&hub, json!({"cwd": "/tmp/v"})).await);

    assert_eq!(hydra.news().len(), 2);
}

#[tokio::test]
async fn an_uninstalled_agents_preview_is_refused_and_nothing_is_sent() {
    let (hydra, hub) = connected().await;
    hydra.put_agents(vec![agent("codex-acp", "no")]);

    let reply = preview(
        &hub,
        json!({"cwd": "/tmp/w", "_meta": {"sh.uniji/sessionOptions": {"agent": "codex-acp"}}}),
    )
    .await;

    assert_eq!(
        reply["error"]["code"],
        error_code::AGENT_UNAVAILABLE,
        "{reply}"
    );
    assert_eq!(hydra.news(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_preview_cleanup_refusal_fails_and_names_the_owned_session() {
    let (hydra, hub) = connected().await;
    hydra.refuse_next_delete(-32603, "delete refused");
    let reply = preview(&hub, json!({"cwd":"/tmp/w"})).await;
    assert!(reply.get("error").is_some(), "{reply}");
    assert_eq!(reply["error"]["data"]["cleanupSessionId"], "hydra_new_1");
    assert_eq!(reply["error"]["data"]["reason"], "agentFailed");
    let retried = preview(&hub, json!({"cwd":"/tmp/w"})).await;
    assert!(retried.get("result").is_some(), "{retried}");
    assert_eq!(hydra.news().len(), 2);
}
