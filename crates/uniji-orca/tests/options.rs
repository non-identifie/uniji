//! A chat's options read by `agentSession.options` and set by `agentSession.setOption`, and a new
//! chat's previewed from `agentSession.modelCatalog`.

use std::time::Duration;

use serde_json::{Value, json};
use uniji_orca::Hub;
use uniji_orca::testing::{FakeOrca, recording};
use uniji_protocol::event::Event;
use uniji_protocol::initialize::{AgentCapabilitiesExt as _, SessionOptionsSupport};
use uniji_protocol::method;
use uniji_protocol::session::{NewSessionRequest, OpenSessionRequest};
use uniji_protocol::session_options::{SessionOptionsRequest, SetSessionConfigOptionRequest};
use uniji_server::backend::Backend as _;
use uniji_server::features::Advertises;
use uniji_server::snapshot::SnapshotHold;
use uniji_server::testing::ServedClient;

use crate::common::{connected, heard, message, opened, session_id, until};

const AHEAD_OF_THE_SET: Duration = Duration::from_millis(200);

fn models() -> Value {
    json!([
        {"id": "sonnet", "label": "Sonnet", "isDefault": true, "defaultEffort": "medium",
         "efforts": [{"value": "low", "label": "Low"}, {"value": "medium", "label": "Medium"},
            {"value": "high", "label": "High"}]},
        {"id": "opus", "label": "Opus", "isDefault": false,
         "efforts": [{"value": "high", "label": "High"}]},
    ])
}

fn unlisted() -> Value {
    json!({"origin": "unknown", "listingInProgress": true})
}

/// A draft's preview on Claude, asking for `wanted` as its starting values.
async fn previewed(hub: &Hub, wanted: Value) -> Vec<Value> {
    let request: SessionOptionsRequest = serde_json::from_value(json!({
        "_meta": {"sh.uniji/sessionOptions": {"agent": "claude", "configOptions": wanted}}}))
    .expect("a preview request");
    let preview = hub.session_options(request).await.expect("a preview");
    values(&preview["configOptions"])
}

fn current(options: &[Value], id: &str) -> Value {
    options
        .iter()
        .find(|option| option["configId"] == id)
        .map_or(Value::Null, |option| option["currentValue"].clone())
}

fn values(options: &Value) -> Vec<Value> {
    options.as_array().cloned().unwrap_or_default()
}

#[tokio::test]
async fn a_served_client_reads_an_open_chats_options_and_commands() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Hi")]);
    fake.options(
        &session_id(),
        json!({"models": models(), "current": {"model": "opus"}}),
    );
    fake.frame_fields(
        &session_id(),
        json!({"commands": [{"name": "review", "kind": "command"}]}),
    );
    let mut client = ServedClient::greeted(connected(&fake).await).await;
    client.resume(&session_id()).await;

    let asked = client
        .call(method::SESSION_OPTIONS, json!({"sessionId": session_id()}))
        .await;

    let options = values(&asked["result"]["configOptions"]);
    assert_eq!(current(&options, "model"), "opus", "{asked}");
    assert_eq!(
        asked["result"]["availableCommands"][0]["name"], "review",
        "{asked}"
    );
}

#[tokio::test]
async fn a_chats_options_are_read_after_the_set_sent_before_them() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Hi")]);
    fake.options(
        &session_id(),
        json!({"models": models(), "current": {"model": "sonnet", "permissionMode": "ask"}}),
    );
    let mut client = ServedClient::greeted(connected(&fake).await).await;
    client.resume(&session_id()).await;
    fake.hold("agentSession.setOption");
    client.send(
        "session/set_config_option",
        json!({"sessionId": session_id(), "configId": "permissionMode", "type": "id",
            "value": "full-access"}),
    );
    let asked = client.send(method::SESSION_OPTIONS, json!({"sessionId": session_id()}));
    until(|| !fake.requests("agentSession.setOption").is_empty()).await;

    let ahead = client
        .until_within(AHEAD_OF_THE_SET, |frame| frame["id"] == asked)
        .await;
    fake.release("agentSession.setOption");

    assert_eq!(ahead, None, "the options did not wait for the set");
    let answer = client.answer(asked).await;
    let options = values(&answer["result"]["configOptions"]);
    assert_eq!(
        current(&options, "permissionMode"),
        "full-access",
        "{answer}"
    );
}

#[tokio::test]
async fn a_chat_serves_and_sets_its_model_effort_and_permission_mode() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Hi")]);
    fake.options(
        &session_id(),
        json!({"models": models(), "current": {"model": "sonnet", "effort": "high",
            "permissionMode": "ask"}}),
    );
    let hub = connected(&fake).await;

    let open = serde_json::to_value(opened(&hub).await.config_options).unwrap();
    let options = values(&open);
    assert_eq!(current(&options, "model"), "sonnet");
    assert_eq!(current(&options, "effort"), "high");
    assert_eq!(current(&options, "permissionMode"), "ask");

    let choice: SetSessionConfigOptionRequest = serde_json::from_value(json!({
        "sessionId": session_id(), "configId": "permissionMode", "type": "id", "value": "full-access",
    }))
    .unwrap();
    let answered = hub.set_config_option(choice).await.expect("set");

    let [sent] = fake.requests("agentSession.setOption").try_into().unwrap();
    assert_eq!(sent["key"], "permissionMode");
    assert_eq!(sent["value"], "full-access");
    assert_eq!(sent["envelope"]["sessionId"], session_id());
    assert_eq!(
        current(&values(&answered["configOptions"]), "permissionMode"),
        "full-access"
    );

    let unknown: SetSessionConfigOptionRequest = serde_json::from_value(json!({
        "sessionId": session_id(), "configId": "fastMode", "type": "id", "value": "on",
    }))
    .unwrap();
    hub.set_config_option(unknown)
        .await
        .expect_err("not an option Orca sets here");
}

fn switchable_options() -> Value {
    json!({"models": [{"id": "sonnet", "label": "Sonnet", "isDefault": true,
            "supportsFastMode": true, "efforts": [{"value": "low", "label": "Low"}]}],
        "current": {"model": "sonnet", "permissionMode": "ask"},
        "fastModeSupport": {"supported": true}})
}

#[tokio::test]
async fn a_set_option_stands_when_reading_it_back_fails() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Hi")]);
    fake.options(&session_id(), switchable_options());
    fake.lose_options_on_set();
    let hub = connected(&fake).await;
    opened(&hub).await;

    for choice in [
        json!({"configId": "permissionMode", "type": "id", "value": "full-access"}),
        json!({"configId": "effort", "type": "id", "value": "low"}),
        json!({"configId": "fastMode", "type": "boolean", "value": true}),
    ] {
        let id = choice["configId"].as_str().expect("an id").to_string();
        let value = choice["value"].clone();
        let mut request = choice;
        request["sessionId"] = json!(session_id());
        let mut events = hub.greet().await;

        let answered = hub
            .set_config_option(serde_json::from_value(request).expect("a choice"))
            .await
            .expect("set");

        assert_eq!(current(&values(&answered["configOptions"]), &id), value);
        heard(&mut events, |event| {
            matches!(event, Event::SessionConfigChanged(changed)
                if current(&values(&json!(changed.config_options)), &id) == value)
        })
        .await;
    }

    let held = values(&json!(opened(&hub).await.config_options));
    assert_eq!(current(&held, "permissionMode"), "full-access");
    assert_eq!(current(&held, "effort"), "low");
    assert_eq!(current(&held, "fastMode"), true);
    assert!(
        !json!(held).to_string().contains("uniji:unset"),
        "an effort once set is not taken back"
    );
}

async fn set(hub: &Hub, id: &str, value: &str) -> Vec<Value> {
    let choice: SetSessionConfigOptionRequest = serde_json::from_value(json!({
        "sessionId": session_id(), "configId": id, "type": "id", "value": value,
    }))
    .expect("a choice");
    let answered = hub.set_config_option(choice).await.expect("set");
    values(&answered["configOptions"])
}

fn offered(options: &[Value], id: &str) -> Vec<String> {
    options
        .iter()
        .filter(|option| option["configId"] == id)
        .flat_map(|option| values(&option["options"]))
        .filter_map(|choice| choice["value"].as_str().map(ToString::to_string))
        .collect()
}

#[tokio::test]
async fn a_model_set_without_a_read_back_offers_what_that_model_does() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Hi")]);
    fake.options(
        &session_id(),
        json!({"models": models(), "current": {"model": "sonnet", "effort": "low"}}),
    );
    fake.lose_options_on_set();
    let hub = connected(&fake).await;
    opened(&hub).await;

    let options = set(&hub, "model", "opus").await;

    assert_eq!(current(&options, "model"), "opus");
    assert_eq!(current(&options, "effort"), "uniji:unset");
    assert_eq!(offered(&options, "effort"), ["uniji:unset", "high"]);

    let options = set(&hub, "effort", "uniji:unset").await;

    assert_eq!(offered(&options, "effort"), ["uniji:unset", "high"]);
}

#[tokio::test]
async fn a_set_option_stands_when_no_options_were_ever_read() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Hi")]);
    let hub = connected(&fake).await;

    let options = set(&hub, "permissionMode", "full-access").await;

    assert_eq!(current(&options, "permissionMode"), "full-access");
}

#[tokio::test]
async fn a_new_chat_holds_its_starting_values_when_reading_them_back_fails() {
    let fake = FakeOrca::start().await;
    fake.hold("agentSession.options");
    fake.lose_options_on_set();
    let hub = connected(&fake).await;
    let request: NewSessionRequest = serde_json::from_value(json!({
        "cwd": "/repo", "mcpServers": [],
        "configOptions": [{"configId": "permissionMode", "type": "id", "value": "full-access"}],
    }))
    .expect("a new session");
    let creating = tokio::spawn({
        let hub = hub.clone();
        async move { hub.new_session(request).await }
    });
    until(|| !fake.requests("agentSession.options").is_empty()).await;
    let asked = fake.requests("agentSession.options").remove(0);
    let id = asked["sessionId"].as_str().expect("the new chat's id");
    fake.options(id, switchable_options());
    fake.release("agentSession.options");

    creating.await.expect("joins").expect("creates");

    let reopen = OpenSessionRequest {
        session_id: id.into(),
        limit: None,
    };
    let held = hub
        .open_session(reopen, &SnapshotHold::none())
        .await
        .expect("opens");
    assert_eq!(
        current(&values(&held["configOptions"]), "permissionMode"),
        "full-access"
    );
}

#[tokio::test]
async fn a_preview_is_advertised_with_the_agent_and_starting_values_it_takes() {
    let fake = FakeOrca::start().await;
    let hub = connected(&fake).await;

    let capabilities = Advertises::capabilities(hub.as_ref())
        .await
        .expect("capabilities");

    assert_eq!(
        capabilities.session_options(),
        SessionOptionsSupport {
            preview: true,
            starting_values: true
        }
    );
}

#[tokio::test]
async fn a_new_chat_previews_the_model_catalog() {
    let fake = FakeOrca::start().await;
    fake.catalog(json!({"origin": "probe", "models": models(), "fetchedAt": 1}));
    let hub = connected(&fake).await;

    let preview = hub
        .session_options(SessionOptionsRequest::default().with_adapter("claude".to_string()))
        .await
        .expect("a preview");

    let [asked] = fake
        .requests("agentSession.modelCatalog")
        .try_into()
        .unwrap();
    assert_eq!(asked["agent"], "claude");
    let options = values(&preview["configOptions"]);
    assert_eq!(current(&options, "model"), "sonnet");
    assert_eq!(current(&options, "effort"), "medium");
}

#[tokio::test]
async fn a_new_chat_waits_for_models_orca_has_not_listed() {
    let fake = FakeOrca::start().await;
    fake.listing_catalog(
        unlisted(),
        Some(json!({"origin": "probe", "models": models(), "fetchedAt": 1})),
    );
    let hub = connected(&fake).await;

    let preview = hub
        .session_options(SessionOptionsRequest::default().with_adapter("claude".to_string()))
        .await
        .expect("a preview");

    let options = values(&preview["configOptions"]);
    assert_eq!(current(&options, "model"), "sonnet");
}

#[tokio::test]
async fn a_new_chat_waits_for_models_orca_is_checking_again() {
    let fake = FakeOrca::start().await;
    let stale = json!({"origin": "probe", "listingInProgress": true, "models": [
        {"id": "older", "label": "Older", "isDefault": true, "efforts": []}]});
    fake.listing_catalog(stale, Some(json!({"origin": "probe", "models": models()})));
    let hub = connected(&fake).await;

    let options = previewed(&hub, json!([])).await;
    assert_eq!(current(&options, "model"), "sonnet");
}

#[tokio::test]
async fn a_draft_s_choices_stand_in_its_preview_where_orca_lists_them() {
    let fake = FakeOrca::start().await;
    fake.catalog(json!({"origin": "probe", "models": models()}));
    let hub = connected(&fake).await;
    let id = |key: &str, value: &str| json!({"configId": key, "type": "id", "value": value});

    let options = previewed(&hub, json!([id("effort", "low")])).await;
    assert_eq!(current(&options, "model"), "sonnet");
    assert_eq!(current(&options, "effort"), "low");

    let options = previewed(&hub, json!([id("model", "opus"), id("effort", "high")])).await;
    assert_eq!(current(&options, "model"), "opus");
    assert_eq!(current(&options, "effort"), "high");

    let options = previewed(&hub, json!([id("model", "gone"), id("effort", "max")])).await;
    assert_eq!(current(&options, "model"), "sonnet");
    assert_eq!(current(&options, "effort"), "medium");
}

/// The one model Orca lists, whose efforts it names with no default.
fn undeclared() -> Value {
    json!([{"id": "haiku", "label": "Haiku", "isDefault": true, "efforts": [
        {"value": "low", "label": "Low"}, {"value": "high", "label": "High"}]}])
}

fn levels(options: &[Value]) -> Vec<Value> {
    let effort = options
        .iter()
        .find(|option| option["configId"] == "effort")
        .expect("an effort");
    values(&effort["options"])
        .iter()
        .map(|level| level["name"].clone())
        .collect()
}

#[tokio::test]
async fn a_draft_on_a_model_with_no_declared_effort_offers_its_levels() {
    let fake = FakeOrca::start().await;
    fake.catalog(json!({"origin": "probe", "models": undeclared()}));
    let hub = connected(&fake).await;

    let options = previewed(&hub, json!([])).await;
    assert_eq!(levels(&options), ["Default", "Low", "High"]);
    assert_eq!(current(&options, "effort"), "uniji:unset");

    let high = json!([{"configId": "effort", "type": "id", "value": "high"}]);
    let options = previewed(&hub, high).await;
    assert_eq!(
        levels(&options),
        ["Default", "Low", "High"],
        "a draft can take it back"
    );
    assert_eq!(current(&options, "effort"), "high");

    let back = json!([{"configId": "effort", "type": "id", "value": "uniji:unset"}]);
    let options = previewed(&hub, back.clone()).await;
    assert_eq!(current(&options, "effort"), "uniji:unset");

    let request: NewSessionRequest =
        serde_json::from_value(json!({"cwd": "/repo", "mcpServers": [], "configOptions": back}))
            .expect("a new session");
    hub.new_session(request).await.expect("creates");
    assert_eq!(fake.requests("agentSession.setOption"), [] as [Value; 0]);
}

#[tokio::test]
async fn a_chat_on_a_model_with_no_declared_effort_writes_only_a_level() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Hi")]);
    fake.options(
        &session_id(),
        json!({"models": undeclared(), "current": {"model": "haiku"}}),
    );
    let hub = connected(&fake).await;
    let open = values(&serde_json::to_value(opened(&hub).await.config_options).unwrap());
    assert_eq!(levels(&open), ["Default", "Low", "High"]);

    let choose = |level: &str| {
        let choice: SetSessionConfigOptionRequest = serde_json::from_value(json!({
            "sessionId": session_id(), "configId": "effort", "type": "id", "value": level,
        }))
        .unwrap();
        hub.set_config_option(choice)
    };
    choose("uniji:unset").await.expect("nothing to undo");
    let answered = choose("high").await.expect("set");
    assert_eq!(levels(&values(&answered["configOptions"])), ["Low", "High"]);
    choose("uniji:unset").await.expect_err("Orca runs on high");

    let [sent] = fake.requests("agentSession.setOption").try_into().unwrap();
    assert_eq!(sent["value"], "high");
}

#[tokio::test]
async fn a_listing_that_never_settles_answers_what_orca_has() {
    let fake = FakeOrca::start().await;
    fake.listing_catalog(unlisted(), None);
    let hub = connected(&fake).await;
    let asking = tokio::spawn(async move {
        hub.session_options(SessionOptionsRequest::default().with_adapter("claude".to_string()))
            .await
    });
    until(|| fake.requests("agentSession.modelCatalog").len() == 2).await;

    tokio::time::pause();
    let waited = tokio::time::Instant::now();
    let preview = asking
        .await
        .expect("the preview runs")
        .expect("no models rather than an error");

    assert_eq!(preview.get("configOptions"), None);
    assert!(waited.elapsed() <= std::time::Duration::from_secs(11));
}

#[tokio::test]
async fn a_mode_or_effort_changed_on_the_host_reaches_the_client() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Hi")]);
    fake.options(
        &session_id(),
        json!({"models": models(), "current": {"model": "sonnet", "effort": "high",
            "permissionMode": "ask"}}),
    );
    let hub = connected(&fake).await;
    let mut events = hub.greet().await;
    opened(&hub).await;

    fake.options(
        &session_id(),
        json!({"models": models(), "current": {"model": "sonnet", "effort": "low",
            "permissionMode": "full-access"}}),
    );
    let row = recording()["sessionFrames"][2]["sessions"][0].clone();
    fake.send_status(&json!({"type": "status", "session": row}));

    let Event::SessionConfigChanged(changed) = heard(&mut events, |event| {
        let Event::SessionConfigChanged(changed) = event else {
            return false;
        };
        let options = values(&serde_json::to_value(&changed.config_options).unwrap());
        current(&options, "effort") == "low"
    })
    .await
    else {
        unreachable!("picked a config change");
    };
    assert_eq!(changed.session_id, session_id());
    let options = values(&serde_json::to_value(&changed.config_options).unwrap());
    assert_eq!(current(&options, "effort"), "low");
    assert_eq!(current(&options, "permissionMode"), "full-access");
}

#[tokio::test]
async fn fast_mode_is_offered_where_allowed_and_set_as_a_switch() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Hi")]);
    let fast = |supported: bool, current: Value| {
        let models = json!([{"id": "claude-opus-5-5", "label": "Opus", "isDefault": true,
            "supportsFastMode": true, "defaultEffort": "high", "efforts": [
                {"value": "low", "label": "Low"}, {"value": "medium", "label": "Medium"},
                {"value": "high", "label": "High"}]}]);
        json!({"models": models, "current": current,
            "fastModeSupport": {"supported": supported}})
    };
    fake.options(&session_id(), fast(true, json!({"fastMode": false})));
    let hub = connected(&fake).await;

    let open = values(&serde_json::to_value(opened(&hub).await.config_options).unwrap());
    assert_eq!(current(&open, "fastMode"), false);
    let effort = open
        .iter()
        .find(|option| option["configId"] == "effort")
        .expect("an effort");
    let recommended: Vec<&Value> = effort["options"]
        .as_array()
        .expect("levels")
        .iter()
        .filter(|level| level["_meta"].is_object())
        .collect();
    assert_eq!(recommended.len(), 1, "{effort}");

    let choice: SetSessionConfigOptionRequest = serde_json::from_value(json!({
        "sessionId": session_id(), "configId": "fastMode", "type": "boolean", "value": true,
    }))
    .unwrap();
    let answered = hub.set_config_option(choice).await.expect("set");
    let [sent] = fake.requests("agentSession.setOption").try_into().unwrap();
    assert_eq!(
        (&sent["key"], &sent["value"]),
        (&json!("fastMode"), &json!("true"))
    );
    assert_eq!(
        current(&values(&answered["configOptions"]), "fastMode"),
        true
    );

    let preview_of = |answer: Value| {
        fake.catalog(answer);
        hub.session_options(SessionOptionsRequest::default().with_adapter("claude".to_string()))
    };
    let mut catalog = fast(true, json!({}));
    catalog["models"][0]["defaultFastMode"] = true.into();
    let preview = preview_of(catalog).await.expect("a preview");
    assert_eq!(
        current(&values(&preview["configOptions"]), "fastMode"),
        true
    );
    let preview = preview_of(fast(false, json!({}))).await.expect("a preview");
    assert_eq!(
        current(&values(&preview["configOptions"]), "fastMode"),
        Value::Null
    );
}

#[tokio::test]
async fn a_new_chat_takes_the_starting_values_it_can_and_ignores_the_rest() {
    let fake = FakeOrca::start().await;
    let hub = connected(&fake).await;
    let request: NewSessionRequest = serde_json::from_value(json!({
        "cwd": "/repo", "mcpServers": [],
        "configOptions": [
            {"configId": "verbose", "type": "boolean", "value": true},
            {"configId": "nope", "type": "id", "value": "x"},
            {"configId": "fastMode", "type": "boolean", "value": true},
        ],
    }))
    .expect("a new session");

    hub.new_session(request).await.expect("creates");

    let [sent] = fake.requests("agentSession.setOption").try_into().unwrap();
    assert_eq!(
        (&sent["key"], &sent["value"]),
        (&json!("fastMode"), &json!("true"))
    );
}
