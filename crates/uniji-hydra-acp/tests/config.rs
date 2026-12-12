//! A hydra session's modes and config options, read off attach and kept current.

use crate::common;

use std::sync::Arc;
use std::time::Duration;

use insta::assert_json_snapshot;
use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::event::Event;
use uniji_protocol::session::{OpenSessionRequest, OpenSessionResponse};
use uniji_protocol::session_options::{
    SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory,
};
use uniji_server::backend::Emitted;
use uniji_server::config::MODE_CONFIG_ID;
use uniji_server::snapshot::SnapshotHold;

const TOKEN: &str = "secret";
const SESSION: &str = "hydra_session_1";

fn model(current: &str) -> Value {
    json!({
        "id": "model",
        "name": "Model",
        "type": "select",
        "currentValue": current,
        "options": [{"value": "opus", "name": "Opus"}, {"value": "sonnet", "name": "Sonnet"}],
    })
}

fn modes(current: &str) -> Value {
    json!({
        "currentModeId": current,
        "availableModes": [{"id": "plan", "name": "Plan"}, {"id": "code", "name": "Code"}],
    })
}

async fn connected(declaration: Value) -> (FakeHydra, Arc<Hub>) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.declare(SESSION, declaration);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

async fn open(hub: &Hub) -> OpenSessionResponse {
    let opened = hub
        .open_session(
            OpenSessionRequest {
                session_id: SESSION.to_string(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opens");
    serde_json::from_value(opened).expect("a session/open result")
}

async fn config_changed(events: &mut broadcast::Receiver<Emitted>) -> Vec<SessionConfigOption> {
    loop {
        let (event, _) = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("an event")
            .expect("received");
        if let Event::SessionConfigChanged(changed) = event
            && changed.session_id == SESSION
        {
            return changed.config_options;
        }
    }
}

fn ids(options: &[SessionConfigOption]) -> Vec<&str> {
    options.iter().map(|option| &*option.config_id.0).collect()
}

fn current(options: &[SessionConfigOption], id: &str) -> String {
    let option = options
        .iter()
        .find(|option| &*option.config_id.0 == id)
        .expect("the option");
    let SessionConfigKind::Select(select) = &option.kind else {
        panic!("{id} is a select");
    };
    select.current_value.0.to_string()
}

#[tokio::test]
async fn session_open_carries_the_options_hydra_attached_with() {
    let web = json!({"id": "web", "name": "Web", "type": "boolean", "currentValue": true});
    let (_hydra, hub) = connected(json!({"configOptions": [model("opus"), web]})).await;

    let opened = open(&hub).await;

    assert_eq!(ids(&opened.config_options), ["model", "web"]);
    assert_eq!(current(&opened.config_options, "model"), "opus");
}

#[tokio::test]
async fn legacy_modes_on_attach_become_the_mode_option() {
    let (_hydra, hub) = connected(json!({"modes": modes("plan")})).await;

    let opened = open(&hub).await;

    assert_eq!(ids(&opened.config_options), [MODE_CONFIG_ID]);
    assert_eq!(
        opened.config_options[0].category,
        Some(SessionConfigOptionCategory::Mode)
    );
    assert_eq!(current(&opened.config_options, MODE_CONFIG_ID), "plan");
}

#[tokio::test]
async fn declared_options_supersede_modes_on_attach() {
    let (_hydra, hub) =
        connected(json!({"configOptions": [model("opus")], "modes": modes("plan")})).await;

    let opened = open(&hub).await;

    assert_eq!(ids(&opened.config_options), ["model"]);
}

#[tokio::test]
async fn a_config_option_update_reaches_subscribers_as_config_changed() {
    let (hydra, hub) = connected(json!({"configOptions": [model("opus")]})).await;
    open(&hub).await;
    let mut events = hub.events();

    hydra.record(
        SESSION,
        json!({"sessionUpdate": "config_option_update", "configOptions": [model("sonnet")]}),
    );

    let changed = config_changed(&mut events).await;
    assert_eq!(current(&changed, "model"), "sonnet");
    assert_eq!(current(&open(&hub).await.config_options, "model"), "sonnet");
}

#[tokio::test]
async fn a_current_mode_update_moves_the_mode_option() {
    let (hydra, hub) = connected(json!({"modes": modes("plan")})).await;
    open(&hub).await;
    let mut events = hub.events();

    hydra.record(
        SESSION,
        json!({"sessionUpdate": "current_mode_update", "currentModeId": "code"}),
    );

    let changed = config_changed(&mut events).await;
    assert_eq!(current(&changed, MODE_CONFIG_ID), "code");
}

#[tokio::test]
async fn an_unknown_option_survives_a_typed_update() {
    let budget =
        json!({"id": "budget", "name": "Budget", "type": "_vendor_slider", "currentValue": 42});
    let (hydra, hub) = connected(json!({"configOptions": [model("opus"), budget]})).await;
    assert_eq!(ids(&open(&hub).await.config_options), ["model", "budget"]);
    let mut events = hub.events();

    hydra.record(
        SESSION,
        json!({"sessionUpdate": "config_option_update", "configOptions": [model("sonnet")]}),
    );

    assert_eq!(ids(&config_changed(&mut events).await), ["model", "budget"]);
}

#[tokio::test]
async fn a_mode_update_without_a_declared_mode_is_ignored() {
    let (hydra, hub) = connected(json!({})).await;
    open(&hub).await;
    let mut events = hub.events();

    hydra.record(
        SESSION,
        json!({"sessionUpdate": "current_mode_update", "currentModeId": "code"}),
    );

    assert_eq!(ids(&config_changed(&mut events).await), [""; 0]);
    assert_eq!(ids(&open(&hub).await.config_options), [""; 0]);
}

#[tokio::test]
async fn a_reattach_declaring_nothing_keeps_the_options() {
    let (hydra, hub) = connected(json!({"configOptions": [model("opus")]})).await;
    open(&hub).await;
    let mut events = hub.events();

    hydra.declare(SESSION, json!({}));
    hydra.record_after_attach(
        SESSION,
        json!({"sessionUpdate": "current_mode_update", "currentModeId": "code"}),
    );
    hydra.drop_connections();

    assert_eq!(ids(&config_changed(&mut events).await), ["model"]);
}

#[tokio::test]
async fn a_live_update_behind_the_attach_reply_outlives_the_reply() {
    let (hydra, hub) = connected(json!({"configOptions": [model("opus")]})).await;
    hydra.record_after_attach(
        SESSION,
        json!({"sessionUpdate": "config_option_update", "configOptions": [model("sonnet")]}),
    );
    let mut events = hub.events();

    open(&hub).await;
    while current(&config_changed(&mut events).await, "model") != "sonnet" {}

    assert_eq!(current(&open(&hub).await.config_options, "model"), "sonnet");
}

#[tokio::test]
async fn setting_an_option_reaches_hydra_and_changes_the_transcripts_options() {
    let (hydra, hub) = connected(json!({"configOptions": [model("opus")]})).await;
    open(&hub).await;
    let mut events = hub.events();
    let mut client = common::handshaken(Arc::clone(&hub)).await;
    common::resumed(&mut client, 100, SESSION).await;

    let reply = common::call(
        &mut client,
        1,
        "session/set_config_option",
        json!({"sessionId": SESSION, "configId": "model", "type": "id", "value": "sonnet"}),
    )
    .await;

    let options: Vec<SessionConfigOption> =
        serde_json::from_value(reply["result"]["configOptions"].clone())
            .unwrap_or_else(|error| panic!("{reply}: {error}"));
    assert_eq!(current(&options, "model"), "sonnet");
    let _snapshots = common::snapshot_settings().bind_to_scope();
    assert_json_snapshot!(hydra.set_config_options());
    assert_eq!(
        current(&config_changed(&mut events).await, "model"),
        "sonnet"
    );
    assert_eq!(current(&open(&hub).await.config_options, "model"), "sonnet");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_behind_a_set_reply_is_not_overwritten_by_it() {
    let (hydra, hub) = connected(json!({"configOptions": [model("opus")]})).await;
    open(&hub).await;
    let mut client = common::handshaken(Arc::clone(&hub)).await;
    common::resumed(&mut client, 100, SESSION).await;

    for (attempt, (set, newer)) in [("sonnet", "opus"), ("opus", "sonnet")]
        .into_iter()
        .cycle()
        .take(30)
        .enumerate()
    {
        hydra.record_after_config_reply(
            json!({"sessionUpdate": "config_option_update", "configOptions": [model(newer)]}),
        );
        common::call(
            &mut client,
            u64::try_from(attempt).expect("small") + 1,
            "session/set_config_option",
            json!({"sessionId": SESSION, "configId": "model", "type": "id", "value": set}),
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while current(&open(&hub).await.config_options, "model") != newer {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("attempt {attempt}: the older reply overwrote {newer}"));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            current(&open(&hub).await.config_options, "model"),
            newer,
            "attempt {attempt}: the older reply overwrote {newer}"
        );
    }
}

#[tokio::test]
async fn a_reattach_with_new_options_tells_subscribers() {
    let (hydra, hub) = connected(json!({"configOptions": [model("opus")]})).await;
    open(&hub).await;
    let mut events = hub.events();

    hydra.declare(SESSION, json!({"configOptions": [model("sonnet")]}));
    hydra.drop_connections();

    assert_eq!(
        current(&config_changed(&mut events).await, "model"),
        "sonnet"
    );
}

#[tokio::test]
async fn combined_models_are_presented_separately_and_mapped_back_on_set() {
    let raw: Vec<Value> = serde_json::from_str(include_str!(
        "../../uniji-server/tests/fixtures/codex-acp-config.json"
    ))
    .unwrap();
    let (hydra, hub) = connected(json!({"configOptions": raw})).await;
    let opened = open(&hub).await;
    assert_eq!(current(&opened.config_options, "model"), "gpt-6-astra");
    let mut events = hub.events();
    let result = hub
        .set_config_option(
            uniji_protocol::session_options::SetSessionConfigOptionRequest::new(
                SESSION,
                "model",
                uniji_protocol::session_options::SessionConfigOptionValue::Id {
                    value: "gpt-6.1-sol".into(),
                },
            ),
        )
        .await
        .unwrap();
    let _snapshots = common::snapshot_settings().bind_to_scope();
    assert_json_snapshot!(hydra.set_config_options());
    assert_eq!(result["configOptions"][0]["currentValue"], "gpt-6.1-sol");
    assert_eq!(
        current(&config_changed(&mut events).await, "model"),
        "gpt-6.1-sol"
    );
}
