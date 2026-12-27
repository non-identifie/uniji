//! A session's options are its agent's models, the chosen model's settings and the session's
//! own config; a model choice travels with each turn, a config change through the host.

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{Value, json};
use uniji_ahp::Hub;
use uniji_ahp::testing::FakeHost;
use uniji_protocol::event::Event;
use uniji_protocol::method;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse};
use uniji_protocol::session_options::{SessionOptionsRequest, SetSessionConfigOptionRequest};
use uniji_server::backend::{Backend, Withdrawal};
use uniji_server::testing::ServedClient;

use crate::common::{CHAT, SESSION, chat_state, hub, message, open, session_state, summary};

fn agents() -> Value {
    json!([{
        "provider": "copilot", "displayName": "Copilot", "description": "",
        "models": [
            {
                "id": "default", "provider": "copilot", "name": "Default",
                "configSchema": { "type": "object", "properties": {
                    "reasoningEffort": {
                        "type": "string", "title": "Effort",
                        "enum": ["low", "high"], "enumLabels": ["Low", "High"], "default": "low"
                    }
                } }
            },
            { "id": "opus", "provider": "copilot", "name": "Opus" }
        ]
    }])
}

fn session_config() -> Value {
    json!({
        "schema": { "type": "object", "properties": {
            "acp.fast": {
                "type": "string", "title": "Fast mode", "enum": ["off", "on"],
                "enumLabels": ["Off", "On"], "default": "off", "sessionMutable": true
            }
        } },
        "values": { "acp.fast": "off" }
    })
}

fn configured_host(turns: &Value) -> FakeHost {
    let mut session = session_state();
    session["config"] = session_config();
    FakeHost::speaking("1.1.0")
        .with_agents(agents())
        .with_session_pages(vec![vec![summary(SESSION, "Work", "2026-12-11T10:00:00Z")]])
        .with_snapshot(SESSION, session)
        .with_snapshot(CHAT, chat_state(turns, &Value::Null))
        .confirming()
}

async fn opened(host: &FakeHost) -> (Arc<Hub>, Value) {
    let hub = hub(host).await;
    let opened = open(&hub).await;
    (hub, opened)
}

fn option<'a>(options: &'a Value, id: &str) -> Option<&'a Value> {
    options
        .as_array()?
        .iter()
        .find(|option| option["configId"] == id)
}

fn ids(options: &Value) -> Vec<String> {
    options
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|option| option["configId"].as_str().map(String::from))
        .collect()
}

#[tokio::test]
async fn a_served_client_reads_an_open_sessions_options_and_commands() {
    let host = configured_host(&json!([]));
    let mut client = ServedClient::greeted(hub(&host).await).await;
    client.resume(SESSION).await;
    let opened = client.open(SESSION).await;

    let asked = client
        .call(method::SESSION_OPTIONS, json!({"sessionId": SESSION}))
        .await;

    let result = &asked["result"];
    assert!(
        option(&result["configOptions"], "acp.fast").is_some(),
        "{asked}"
    );
    assert_eq!(result["configOptions"], opened["configOptions"], "{asked}");
    assert_eq!(result["availableCommands"], opened["availableCommands"]);
}

async fn set(hub: &Hub, session: &str, id: &str, value: &str) -> Value {
    let request: SetSessionConfigOptionRequest = serde_json::from_value(json!({
        "sessionId": session, "configId": id, "type": "id", "value": value,
    }))
    .expect("a set");
    Backend::set_config_option(hub, request).await.expect("set")
}

async fn prompted(host: &FakeHost, hub: &Arc<Hub>, session: &str) -> Value {
    let prompting = {
        let hub = Arc::clone(hub);
        let prompt = serde_json::from_value(json!({
            "sessionId": session, "prompt": [{ "type": "text", "text": "Go" }],
        }))
        .expect("a prompt");
        tokio::spawn(async move {
            Backend::prompt(hub.as_ref(), prompt, None, Withdrawal::never()).await
        })
    };
    let started = host
        .dispatched("chat/turnStarted")
        .await
        .expect("a turn started");
    prompting.abort();
    started["action"]["message"]["model"].clone()
}

#[tokio::test]
async fn a_sessions_options_are_its_models_the_models_settings_and_its_config() {
    let host = configured_host(&json!([]));

    let (_hub, opened) = opened(&host).await;

    let options = &opened["configOptions"];
    assert_eq!(
        ids(options),
        ["model", "reasoningEffort", "acp.fast"],
        "{options:#}"
    );
    let model = option(options, "model").expect("a model select");
    assert_eq!(model["category"], "model");
    assert_eq!(model["currentValue"], "default");
    let effort = option(options, "reasoningEffort").expect("an effort select");
    assert_eq!(effort["category"], "thought_level");
    assert_eq!(effort["currentValue"], "low");
    assert_eq!(
        option(options, "acp.fast").expect("fast")["currentValue"],
        "off"
    );
}

#[tokio::test]
async fn a_session_keeps_the_model_its_last_message_was_sent_with() {
    let mut sent = message("Earlier");
    sent["model"] = json!({ "id": "opus" });
    let turns = json!([{ "id": "t0", "message": sent, "responseParts": [], "state": "complete" }]);
    let host = configured_host(&turns);

    let (_hub, opened) = opened(&host).await;

    let model = option(&opened["configOptions"], "model").expect("a model select");
    assert_eq!(model["currentValue"], "opus");
}

#[tokio::test]
async fn a_chosen_model_travels_with_the_next_turn_and_drops_settings_it_lacks() {
    let host = configured_host(&json!([]));
    let (hub, _) = opened(&host).await;

    let answered = set(&hub, SESSION, "model", "opus").await;

    let options = &answered["configOptions"];
    assert_eq!(
        option(options, "model").expect("model")["currentValue"],
        "opus"
    );
    assert!(option(options, "reasoningEffort").is_none(), "{options:#}");
    assert_eq!(
        prompted(&host, &hub, SESSION).await,
        json!({ "id": "opus" })
    );
}

#[tokio::test]
async fn a_models_setting_travels_in_its_selection() {
    let host = configured_host(&json!([]));
    let (hub, _) = opened(&host).await;

    set(&hub, SESSION, "reasoningEffort", "high").await;

    assert_eq!(
        prompted(&host, &hub, SESSION).await,
        json!({ "id": "default", "config": { "reasoningEffort": "high" } })
    );
}

#[tokio::test]
async fn setting_the_sessions_config_dispatches_it_on_the_session_channel() {
    let host = configured_host(&json!([]));
    let (hub, _) = opened(&host).await;

    let answered = set(&hub, SESSION, "acp.fast", "on").await;

    let dispatched = host
        .dispatched("session/configChanged")
        .await
        .expect("a config change");
    assert_eq!(dispatched["channel"], SESSION);
    assert_eq!(dispatched["action"]["config"], json!({ "acp.fast": "on" }));
    let fast = option(&answered["configOptions"], "acp.fast").expect("fast");
    assert_eq!(fast["currentValue"], "on");
}

#[tokio::test]
async fn a_config_change_from_the_host_reaches_every_client() {
    let host = configured_host(&json!([]));
    let (hub, _) = opened(&host).await;
    let mut events = hub.events();

    host.push(
        "action",
        json!({
            "channel": SESSION, "serverSeq": 1,
            "action": { "type": "session/configChanged", "config": { "acp.fast": "on" } },
        }),
    )
    .await;

    let changed = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Ok((Event::SessionConfigChanged(changed), _)) = events.recv().await {
                return changed;
            }
        }
    })
    .await
    .expect("a config change announced");
    let options = serde_json::to_value(&changed.config_options).expect("options");
    assert_eq!(
        option(&options, "acp.fast").expect("fast")["currentValue"],
        "on"
    );
}

#[tokio::test]
async fn a_new_sessions_options_are_previewed_with_the_starting_values_applied() {
    let host = FakeHost::speaking("1.1.0")
        .with_agents(agents())
        .with_resolved_config(session_config());
    let hub = hub(&host).await;
    let request = SessionOptionsRequest {
        cwd: Some(PathBuf::from("/tmp/work")),
        ..SessionOptionsRequest::default()
    }
    .with_adapter("copilot".to_string())
    .with_starting_values(vec![
        serde_json::from_value(json!({ "configId": "model", "type": "id", "value": "opus" }))
            .expect("a starting value"),
    ]);

    let previewed = Backend::session_options(hub.as_ref(), request)
        .await
        .expect("previewed");

    let options = &previewed["configOptions"];
    assert_eq!(ids(options), ["model", "acp.fast"], "{options:#}");
    assert_eq!(
        option(options, "model").expect("model")["currentValue"],
        "opus"
    );
    let asked = host.requests("resolveSessionConfig");
    assert_eq!(asked[0]["provider"], "copilot");
    assert_eq!(asked[0]["workingDirectory"], "file:///tmp/work");
}

#[tokio::test]
async fn a_new_sessions_starting_values_choose_its_model_and_config() {
    let host = FakeHost::speaking("1.1.0")
        .with_agents(agents())
        .with_resolved_config(session_config());
    let hub = hub(&host).await;
    let mut request = NewSessionRequest {
        cwd: Some(PathBuf::from("/tmp/work")),
        ..NewSessionRequest::default()
    }
    .with_adapter("copilot".to_string());
    request.config_options = serde_json::from_value(json!([
        { "configId": "model", "type": "id", "value": "opus" },
        { "configId": "acp.fast", "type": "id", "value": "on" },
    ]))
    .expect("starting values");

    let created: NewSessionResponse = serde_json::from_value(
        Backend::new_session(hub.as_ref(), request)
            .await
            .expect("started"),
    )
    .expect("a created session");

    assert_eq!(
        host.requests("createSession")[0]["config"],
        json!({ "acp.fast": "on" })
    );
    let session = created.session_id.to_string();
    assert_eq!(
        prompted(&host, &hub, &session).await,
        json!({ "id": "opus" })
    );
}

async fn refused(hub: &Hub, id: &str, value: &str) -> uniji_protocol::envelope::RpcError {
    let request: SetSessionConfigOptionRequest = serde_json::from_value(json!({
        "sessionId": SESSION, "configId": id, "type": "id", "value": value,
    }))
    .expect("a set");
    Backend::set_config_option(hub, request)
        .await
        .expect_err("refused")
}

#[tokio::test]
async fn a_value_the_options_do_not_offer_is_refused_and_changes_nothing() {
    let mut session = session_state();
    session["config"] = session_config();
    session["config"]["schema"]["properties"]["acp.plan"] =
        json!({ "type": "string", "title": "Plan", "enum": ["a", "b"] });
    session["config"]["values"]["acp.plan"] = json!("a");
    let host = FakeHost::speaking("1.1.0")
        .with_agents(agents())
        .with_session_pages(vec![vec![summary(SESSION, "Work", "2026-12-11T10:00:00Z")]])
        .with_snapshot(SESSION, session)
        .with_snapshot(CHAT, chat_state(&json!([]), &Value::Null));
    let (hub, before) = opened(&host).await;

    for (id, value) in [
        ("model", "gpt-unknown"),
        ("reasoningEffort", "extreme"),
        ("acp.fast", "maybe"),
        ("acp.plan", "b"),
        ("acp.unknown", "on"),
    ] {
        let refusal = refused(&hub, id, value).await;
        assert_eq!(
            refusal.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS,
            "{id}"
        );
    }

    assert_eq!(host.requests("dispatchAction"), Vec::<Value>::new());
    let after = open(&hub).await;
    assert_eq!(after["configOptions"], before["configOptions"]);
}

#[tokio::test]
async fn an_agent_with_no_models_leads_with_a_setting_its_session_can_change() {
    let host = FakeHost::speaking("1.1.0")
        .with_agents(json!([{
            "provider": "claude", "displayName": "Claude", "description": "", "models": []
        }]))
        .with_resolved_config(json!({
            "schema": { "type": "object", "properties": {
                "account": {
                    "type": "string", "title": "Account", "enum": ["work"],
                    "sessionMutable": true, "readOnly": true
                },
                "branch": {
                    "type": "string", "title": "Branch", "enum": ["main"],
                    "sessionMutable": false
                },
                "permissionMode": {
                    "type": "string", "title": "Approvals", "enum": ["default", "plan"],
                    "sessionMutable": true
                }
            } },
            "values": { "account": "work", "branch": "main", "permissionMode": "default" }
        }));
    let hub = hub(&host).await;

    let previewed = Backend::session_options(
        hub.as_ref(),
        serde_json::from_value::<SessionOptionsRequest>(json!({ "cwd": "/tmp" })).expect("request"),
    )
    .await
    .expect("previewed");

    assert_eq!(
        ids(&previewed["configOptions"]),
        ["permissionMode", "account", "branch"]
    );
}

async fn resumed(hub: &Hub, starting: Value) -> Value {
    let request = serde_json::from_value(json!({
        "sessionId": SESSION, "cwd": "/tmp/work", "mcpServers": [],
        "configOptions": starting,
    }))
    .expect("a resume");
    Backend::resume(hub, request).await.expect("resumed")
}

#[tokio::test]
async fn a_resume_leaves_out_the_starting_values_the_session_does_not_take() {
    let host = configured_host(&json!([]));
    let (hub, _) = opened(&host).await;

    let answered = resumed(
        &hub,
        json!([
            { "configId": "model", "type": "id", "value": "gpt-unknown" },
            { "configId": "acp.unknown", "type": "id", "value": "on" },
            { "configId": "acp.fast", "type": "id", "value": "on" },
        ]),
    )
    .await;

    let options = &answered["configOptions"];
    assert_eq!(
        option(options, "model").expect("model")["currentValue"],
        "default"
    );
    assert_eq!(
        option(options, "acp.fast").expect("fast")["currentValue"],
        "on"
    );
    let dispatched = host
        .dispatched("session/configChanged")
        .await
        .expect("a config change");
    assert_eq!(dispatched["action"]["config"], json!({ "acp.fast": "on" }));
}

#[tokio::test]
async fn a_resume_keeps_the_set_the_session_holds_when_the_host_rejects_a_value() {
    let host = configured_host(&json!([])).rejecting("session/configChanged", "not now");
    let (hub, _) = opened(&host).await;

    let answered = resumed(
        &hub,
        json!([
            { "configId": "acp.fast", "type": "id", "value": "on" },
            { "configId": "model", "type": "id", "value": "opus" },
        ]),
    )
    .await;

    let options = &answered["configOptions"];
    assert_eq!(
        option(options, "acp.fast").expect("fast")["currentValue"],
        "off"
    );
    assert_eq!(
        option(options, "model").expect("model")["currentValue"],
        "opus"
    );
}
