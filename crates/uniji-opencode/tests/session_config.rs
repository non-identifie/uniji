//! `session.options`: the model, the agent, the speed and the variant of an `OpenCode` session.

use std::path::PathBuf;
use std::time::Duration;
use uniji_protocol::initialize::AgentCapabilitiesExt;

use insta::assert_json_snapshot;
use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_opencode::Hub;
use uniji_opencode::testing::FakeOpenCode;
use uniji_protocol::envelope::error_code;
use uniji_protocol::event::Event;
use uniji_protocol::initialize::SessionOptionsSupport;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::session::{ListSessionsRequest, NewSessionRequest, SessionInfo};
use uniji_protocol::session_options::SessionConfigOptionValue;
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionOptionsRequest, SetSessionConfigOptionRequest,
};
use uniji_server::backend::{Emitted, Withdrawal};
use uniji_server::features::Advertises;

use crate::common::{connected, open, snapshots, until};

const CWD: &str = "/Users/demo/Code/app";

fn model(provider: &str, id: &str, variants: &[&str]) -> Value {
    json!({
        "id": id, "modelID": id, "providerID": provider, "name": id.to_uppercase(),
        "enabled": true, "variants": variants.iter().map(|v| json!({"id": v})).collect::<Vec<_>>(),
    })
}

fn agent(id: &str, mode: &str) -> Value {
    json!({"id": id, "name": id, "mode": mode, "hidden": false})
}

fn stocked(fake: &FakeOpenCode) {
    fake.set_models(vec![
        model("anthropic", "opus", &["low", "high"]),
        model("anthropic", "haiku", &[]),
        model("local", "tiny", &["fast"]),
    ]);
    fake.set_default_model(Some(json!({"providerID": "anthropic", "id": "opus"})));
    fake.set_agents(vec![
        agent("build", "primary"),
        agent("plan", "primary"),
        agent("explore", "subagent"),
    ]);
}

fn option<'a>(options: &'a Value, id: &str) -> Option<&'a Value> {
    options
        .as_array()?
        .iter()
        .find(|option| option["configId"] == id)
}

fn current(options: &Value, id: &str) -> Option<String> {
    option(options, id)?["currentValue"]
        .as_str()
        .map(ToString::to_string)
}

fn offered(options: &Value, id: &str) -> Vec<String> {
    let mut values = Vec::new();
    let choices = &option(options, id).expect("the option")["options"];
    for choice in choices.as_array().into_iter().flatten() {
        match choice["options"].as_array() {
            Some(group) => values.extend(group.iter().filter_map(|c| c["value"].as_str())),
            None => values.extend(choice["value"].as_str()),
        }
    }
    values.into_iter().map(ToString::to_string).collect()
}

fn set(session_id: &str, config_id: &str, value: &str) -> SetSessionConfigOptionRequest {
    serde_json::from_value(json!({
        "sessionId": session_id, "configId": config_id, "type": "id", "value": value,
    }))
    .expect("params")
}

fn starting(config_id: &str, value: &str) -> InitialSessionConfigOption {
    InitialSessionConfigOption::new(
        config_id,
        SessionConfigOptionValue::Id {
            value: value.into(),
        },
    )
}

async fn opened(hub: &Hub, id: &str) -> Value {
    open(hub, id).await["configOptions"].clone()
}

async fn created(hub: &Hub) -> String {
    let reply = hub
        .new_session(NewSessionRequest {
            cwd: Some(PathBuf::from(CWD)),
            ..NewSessionRequest::default()
        })
        .await
        .expect("started");
    reply["sessionId"].as_str().expect("an id").to_string()
}

#[tokio::test]
async fn the_translator_advertises_session_options() {
    let (_fake, hub) = connected().await;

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
async fn an_opened_session_carries_the_model_agent_and_variant_it_runs_on() {
    let (fake, hub) = connected().await;
    stocked(&fake);
    let id = created(&hub).await;
    fake.choose(
        &id,
        Some(json!({"providerID": "anthropic", "id": "opus", "variant": "high"})),
        Some("plan"),
    );

    let options = opened(&hub, &id).await;

    assert_eq!(
        current(&options, "model").as_deref(),
        Some("anthropic:opus")
    );
    assert_eq!(current(&options, "agent").as_deref(), Some("plan"));
    assert_eq!(current(&options, "variant").as_deref(), Some("high"));
    assert_eq!(offered(&options, "agent"), ["build", "plan"]);
    assert_eq!(offered(&options, "variant"), ["default", "low", "high"]);
}

#[tokio::test]
async fn a_session_that_chose_nothing_runs_on_the_locations_default() {
    let (fake, hub) = connected().await;
    stocked(&fake);
    let id = created(&hub).await;

    let options = opened(&hub, &id).await;

    assert_eq!(
        current(&options, "model").as_deref(),
        Some("anthropic:opus")
    );
    assert_eq!(current(&options, "agent").as_deref(), Some("build"));
    assert_eq!(current(&options, "variant").as_deref(), Some("default"));
}

#[tokio::test]
async fn a_model_without_variants_has_no_variant_select() {
    let (fake, hub) = connected().await;
    stocked(&fake);
    let id = created(&hub).await;
    fake.choose(
        &id,
        Some(json!({"providerID": "anthropic", "id": "haiku"})),
        None,
    );

    let options = opened(&hub, &id).await;

    assert!(option(&options, "variant").is_none());
}

#[tokio::test]
async fn a_server_with_no_models_or_agents_declares_nothing() {
    let (_fake, hub) = connected().await;
    let id = created(&hub).await;

    assert!(opened(&hub, &id).await.is_null());
}

#[tokio::test]
async fn the_preview_for_a_cwd_lists_the_models_read_there_with_the_default_selected() {
    let (fake, hub) = connected().await;
    stocked(&fake);

    let preview = hub
        .session_options(SessionOptionsRequest {
            cwd: Some(PathBuf::from(CWD)),
            ..SessionOptionsRequest::default()
        })
        .await
        .expect("previewed");

    let options = &preview["configOptions"];
    assert_eq!(current(options, "model").as_deref(), Some("anthropic:opus"));
    let mut models = offered(options, "model");
    models.sort();
    assert_eq!(models, ["anthropic:haiku", "anthropic:opus", "local:tiny"]);
    let location = "location%5Bdirectory%5D=%2FUsers%2Fdemo%2FCode%2Fapp";
    for route in ["/api/model", "/api/model/default", "/api/agent"] {
        assert!(
            fake.targets().contains(&format!("{route}?{location}")),
            "{route} was read for the cwd"
        );
    }
    assert_eq!(fake.creates(), Vec::<Value>::new());
}

#[tokio::test]
async fn the_preview_follows_the_values_chosen_so_far() {
    let (fake, hub) = connected().await;
    stocked(&fake);

    let preview = hub
        .session_options(
            SessionOptionsRequest {
                ..SessionOptionsRequest::default()
            }
            .with_starting_values(vec![
                starting("model", "local:tiny"),
                starting("variant", "nope"),
            ]),
        )
        .await
        .expect("previewed");

    let options = &preview["configOptions"];
    assert_eq!(current(options, "model").as_deref(), Some("local:tiny"));
    assert_eq!(offered(options, "variant"), ["default", "fast"]);
    assert_eq!(current(options, "variant").as_deref(), Some("default"));
}

#[tokio::test]
async fn a_new_session_starts_on_the_chosen_model_agent_and_variant() {
    let (fake, hub) = connected().await;
    stocked(&fake);

    let reply = hub
        .new_session(NewSessionRequest {
            cwd: Some(PathBuf::from(CWD)),
            config_options: vec![
                starting("model", "anthropic:opus"),
                starting("variant", "low"),
                starting("agent", "plan"),
            ],
            ..NewSessionRequest::default()
        })
        .await
        .expect("started");

    let _snapshots = snapshots().bind_to_scope();
    assert_json_snapshot!(fake.creates());
    let options = &reply["configOptions"];
    assert_eq!(current(options, "variant").as_deref(), Some("low"));
    assert_eq!(current(options, "agent").as_deref(), Some("plan"));
}

#[tokio::test]
async fn a_new_session_that_chooses_nothing_names_no_model_or_agent() {
    let (fake, hub) = connected().await;
    stocked(&fake);

    created(&hub).await;

    assert_eq!(fake.creates(), [json!({"location": {"directory": CWD}})]);
}

#[tokio::test]
async fn setting_the_model_posts_its_route_and_re_reads_the_variant_select() {
    let (fake, hub) = connected().await;
    stocked(&fake);
    let id = created(&hub).await;
    opened(&hub, &id).await;
    let mut events = hub.events();

    let reply = hub
        .set_config_option(set(&id, "variant", "high"))
        .await
        .expect("set");
    assert_eq!(
        current(&reply["configOptions"], "variant").as_deref(),
        Some("high")
    );

    let reply = hub
        .set_config_option(set(&id, "model", "local:tiny"))
        .await
        .expect("set");

    assert_eq!(
        fake.choices(),
        [
            (
                id.clone(),
                "model".to_string(),
                json!({"model": {"providerID": "anthropic", "id": "opus", "variant": "high"}})
            ),
            (
                id.clone(),
                "model".to_string(),
                json!({"model": {"providerID": "local", "id": "tiny"}})
            ),
        ]
    );
    let options = &reply["configOptions"];
    assert_eq!(current(options, "model").as_deref(), Some("local:tiny"));
    assert_eq!(offered(options, "variant"), ["default", "fast"]);
    let (mut configs, mut rows) = (0, 0);
    while let Ok((event, _)) = events.try_recv() {
        match event {
            Event::SessionConfigChanged(changed) => {
                assert_eq!(changed.session_id, id);
                configs += 1;
            }
            Event::SessionChanged(changed) => {
                assert_eq!(changed.session.id, id);
                rows += 1;
            }
            _ => {}
        }
    }
    assert_eq!(
        (configs, rows),
        (2, 2),
        "each change pushes the options and the row"
    );

    hub.prompt(
        PromptRequest::text(id.as_str(), "hello"),
        Withdrawal::never(),
    )
    .await
    .expect("prompted");
    let options = opened(&hub, &id).await;
    assert_eq!(current(&options, "model").as_deref(), Some("local:tiny"));
}

#[tokio::test]
async fn setting_the_agent_posts_its_route() {
    let (fake, hub) = connected().await;
    stocked(&fake);
    let id = created(&hub).await;
    opened(&hub, &id).await;

    let reply = hub
        .set_config_option(set(&id, "agent", "plan"))
        .await
        .expect("set");

    assert_eq!(
        fake.choices(),
        [(id, "agent".to_string(), json!({"agent": "plan"}))]
    );
    assert_eq!(
        current(&reply["configOptions"], "agent").as_deref(),
        Some("plan")
    );
}

#[tokio::test]
async fn a_value_the_session_does_not_offer_is_refused_before_anything_is_sent() {
    let (fake, hub) = connected().await;
    stocked(&fake);
    let id = created(&hub).await;
    opened(&hub, &id).await;

    for (config, value) in [
        ("agent", "explore"),
        ("model", "anthropic:nope"),
        ("variant", "ultra"),
    ] {
        let refused = hub
            .set_config_option(set(&id, config, value))
            .await
            .expect_err("refused");
        assert_eq!(refused.code, error_code::INVALID_PARAMS);
    }
    assert_eq!(fake.choices(), Vec::new());
}

#[tokio::test]
async fn another_clients_choice_reaches_the_session_as_a_config_change() {
    let (fake, hub) = connected().await;
    stocked(&fake);
    let id = created(&hub).await;
    opened(&hub, &id).await;
    let mut events = hub.events();

    fake.emit(
        "session.model.selected",
        json!({"sessionID": id, "model": {"providerID": "local", "id": "tiny", "variant": "fast"}}),
    );
    fake.emit(
        "session.agent.selected",
        json!({"sessionID": id, "agent": "plan"}),
    );

    let mut last = None;
    while last.as_ref().is_none_or(
        |changed: &uniji_protocol::session_options::SessionConfigChangedNotification| {
            current(
                &serde_json::to_value(&changed.config_options).unwrap(),
                "agent",
            )
            .as_deref()
                != Some("plan")
        },
    ) {
        let (event, _) = tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
            .await
            .expect("a change in time")
            .expect("an event");
        if let Event::SessionConfigChanged(changed) = event {
            last = Some(changed);
        }
    }
    let options = serde_json::to_value(last.expect("a change").config_options).unwrap();
    assert_eq!(current(&options, "model").as_deref(), Some("local:tiny"));
    assert_eq!(current(&options, "variant").as_deref(), Some("fast"));
}

const CATALOGUE_EVENTS: [&str; 3] = ["model.updated", "provider.updated", "agent.updated"];
const MODELS: &str = "/api/model";

fn cold(fake: &FakeOpenCode) {
    fake.set_models(Vec::new());
    fake.set_default_model(None);
    fake.set_agents(Vec::new());
}

fn choosing(config: Vec<InitialSessionConfigOption>) -> NewSessionRequest {
    NewSessionRequest {
        cwd: Some(PathBuf::from(CWD)),
        config_options: config,
        ..NewSessionRequest::default()
    }
}

async fn created_in(hub: &Hub, cwd: &str) -> String {
    let reply = hub
        .new_session(NewSessionRequest {
            cwd: Some(PathBuf::from(cwd)),
            ..NewSessionRequest::default()
        })
        .await
        .expect("started");
    reply["sessionId"].as_str().expect("an id").to_string()
}

fn model_reads(fake: &FakeOpenCode) -> usize {
    fake.targets()
        .iter()
        .filter(|target| target.split('?').next() == Some(MODELS))
        .count()
}

async fn until_followed(fake: &FakeOpenCode) {
    until("the event stream", || fake.event_streams() > 0).await;
}

/// The next session whose options were pushed, and those options.
async fn next_config(events: &mut broadcast::Receiver<Emitted>) -> (String, Value) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let (Event::SessionConfigChanged(changed), _) = events.recv().await.expect("open") {
                let options = serde_json::to_value(changed.config_options).expect("options");
                return (changed.session_id, options);
            }
        }
    })
    .await
    .expect("a config change")
}

async fn next_row(events: &mut broadcast::Receiver<Emitted>) -> SessionInfo {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let (Event::SessionChanged(changed), _) = events.recv().await.expect("open") {
                return changed.session;
            }
        }
    })
    .await
    .expect("a row")
}

#[tokio::test]
async fn each_catalogue_event_pushes_the_changed_set_to_every_held_session_of_its_location() {
    for kind in CATALOGUE_EVENTS {
        let (fake, hub) = connected().await;
        until_followed(&fake).await;
        cold(&fake);
        let mut held = vec![created(&hub).await, created(&hub).await];
        let elsewhere = created_in(&hub, "/Users/demo/Code/other").await;
        for id in held.iter().chain([&elsewhere]) {
            opened(&hub, id).await;
        }
        let mut events = hub.events();
        stocked(&fake);

        fake.emit_in(CWD, kind);

        let mut pushed = Vec::new();
        for _ in 0..2 {
            let (id, options) = next_config(&mut events).await;
            assert_eq!(
                current(&options, "model").as_deref(),
                Some("anthropic:opus")
            );
            assert_eq!(current(&options, "agent").as_deref(), Some("build"));
            pushed.push(id);
        }
        pushed.sort();
        held.sort();
        assert_eq!(pushed, held, "{kind}");
        assert_eq!(opened(&hub, &elsewhere).await, Value::Null, "{kind}");
    }
}

#[tokio::test]
async fn a_re_read_that_changes_nothing_publishes_nothing() {
    let (fake, hub) = connected().await;
    until_followed(&fake).await;
    stocked(&fake);
    let id = created(&hub).await;
    opened(&hub, &id).await;
    let mut events = hub.events();

    for kind in CATALOGUE_EVENTS {
        let reads = model_reads(&fake);
        fake.emit_in(CWD, kind);
        until("a re-read", || model_reads(&fake) > reads).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    while let Ok((event, _)) = events.try_recv() {
        assert!(
            !matches!(
                event,
                Event::SessionConfigChanged(_) | Event::SessionChanged(_)
            ),
            "pushed an unchanged set"
        );
    }
}

#[tokio::test]
async fn a_re_read_keeps_what_the_session_chose_and_moves_what_it_left_to_the_default() {
    let (fake, hub) = connected().await;
    until_followed(&fake).await;
    stocked(&fake);
    let id = created(&hub).await;
    opened(&hub, &id).await;
    hub.set_config_option(set(&id, "agent", "plan"))
        .await
        .expect("set");
    let mut events = hub.events();

    fake.set_default_model(Some(json!({"providerID": "local", "id": "tiny"})));
    fake.emit_in(CWD, "model.updated");

    let (_, options) = next_config(&mut events).await;
    assert_eq!(current(&options, "model").as_deref(), Some("local:tiny"));
    assert_eq!(current(&options, "agent").as_deref(), Some("plan"));
}

#[tokio::test]
async fn a_catalogue_event_lost_with_the_stream_is_made_up_for_on_reconnecting() {
    let (fake, hub) = connected().await;
    until_followed(&fake).await;
    hub.set_reconnect_delay(Duration::from_millis(10));
    cold(&fake);
    let id = created(&hub).await;
    opened(&hub, &id).await;
    let mut events = hub.events();

    stocked(&fake);
    fake.drop_event_streams();

    let (pushed, options) = next_config(&mut events).await;
    assert_eq!(pushed, id);
    assert_eq!(
        current(&options, "model").as_deref(),
        Some("anthropic:opus")
    );
}

#[tokio::test]
async fn a_catalogue_event_heard_while_a_session_opens_reaches_it() {
    let (fake, hub) = connected().await;
    until_followed(&fake).await;
    cold(&fake);
    let id = created(&hub).await;
    let history = format!("GET /api/session/{id}/message");
    fake.hold(&history);
    let mut events = hub.events();
    let opening = tokio::spawn({
        let (hub, id) = (std::sync::Arc::clone(&hub), id.clone());
        async move { opened(&hub, &id).await }
    });
    until("the history read", || fake.parked(&history) > 0).await;

    stocked(&fake);
    fake.emit_in(CWD, "model.updated");
    tokio::time::sleep(Duration::from_millis(100)).await;
    fake.release(&history);
    opening.await.expect("opened");

    let (pushed, options) = next_config(&mut events).await;
    assert_eq!(pushed, id);
    assert_eq!(
        current(&options, "model").as_deref(),
        Some("anthropic:opus")
    );
}

#[tokio::test]
async fn a_re_read_during_a_choice_is_not_undone_by_it() {
    let (fake, hub) = connected().await;
    until_followed(&fake).await;
    stocked(&fake);
    let id = created(&hub).await;
    opened(&hub, &id).await;
    let choice = format!("POST /api/session/{id}/agent");
    fake.hold(&choice);
    let mut events = hub.events();
    let choosing = tokio::spawn({
        let (hub, id) = (std::sync::Arc::clone(&hub), id.clone());
        async move { hub.set_config_option(set(&id, "agent", "plan")).await }
    });
    until("the choice", || fake.parked(&choice) > 0).await;

    fake.set_models(vec![
        model("anthropic", "opus", &[]),
        model("local", "new", &[]),
    ]);
    fake.emit_in(CWD, "model.updated");
    next_config(&mut events).await;
    fake.release(&choice);
    let reply = choosing.await.expect("joined").expect("set");

    let options = &reply["configOptions"];
    assert_eq!(current(options, "agent").as_deref(), Some("plan"));
    assert_eq!(offered(options, "model"), ["anthropic:opus", "local:new"]);
}

#[tokio::test]
async fn re_reads_apply_in_the_order_their_events_came() {
    let (fake, hub) = connected().await;
    until_followed(&fake).await;
    cold(&fake);
    let id = created(&hub).await;
    opened(&hub, &id).await;
    let mut events = hub.events();
    let models = format!("GET {MODELS}");

    fake.hold(&models);
    fake.set_models(vec![model("local", "tiny", &[])]);
    fake.emit_in(CWD, "provider.updated");
    until("the first re-read", || fake.parked(&models) == 1).await;
    stocked(&fake);
    fake.emit_in(CWD, "model.updated");
    tokio::time::sleep(Duration::from_millis(100)).await;
    fake.release(&models);

    let mut last = next_config(&mut events).await.1;
    while offered(&last, "model").len() != 3 {
        last = next_config(&mut events).await.1;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(opened(&hub, &id).await, last);
}

#[tokio::test]
async fn a_new_session_on_a_cold_location_starts_on_the_model_it_lists_later() {
    let (fake, hub) = connected().await;
    until_followed(&fake).await;
    cold(&fake);
    let starting_session = tokio::spawn({
        let hub = std::sync::Arc::clone(&hub);
        async move {
            hub.new_session(choosing(vec![starting("model", "local:tiny")]))
                .await
        }
    });
    until("the cold read", || model_reads(&fake) > 0).await;

    stocked(&fake);
    fake.emit_in(CWD, "model.updated");

    let reply = starting_session.await.expect("joined").expect("started");
    assert_eq!(
        current(&reply["configOptions"], "model").as_deref(),
        Some("local:tiny")
    );
    assert_eq!(
        fake.creates(),
        [json!({"location": {"directory": CWD}, "model": {"providerID": "local", "id": "tiny"}})]
    );
}

#[tokio::test]
async fn a_new_session_on_a_cold_location_waits_for_the_agent_it_names() {
    let (fake, hub) = connected().await;
    until_followed(&fake).await;
    stocked(&fake);
    fake.set_agents(vec![agent("build", "primary")]);
    let starting_session = tokio::spawn({
        let hub = std::sync::Arc::clone(&hub);
        async move {
            hub.new_session(choosing(vec![starting("agent", "plan")]))
                .await
        }
    });
    until("the cold read", || model_reads(&fake) > 0).await;

    stocked(&fake);
    fake.emit_in(CWD, "agent.updated");

    starting_session.await.expect("joined").expect("started");
    assert_eq!(
        fake.creates(),
        [json!({"location": {"directory": CWD}, "agent": "plan"})]
    );
}

#[tokio::test]
async fn a_new_session_naming_a_model_never_listed_is_refused_and_creates_nothing() {
    let (fake, hub) = connected().await;
    hub.set_starting_wait(Duration::from_millis(50));
    stocked(&fake);

    let refused = hub
        .new_session(choosing(vec![starting("model", "anthropic:nope")]))
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(refused.reason(), Some("optionRefused"));
    assert_eq!(fake.creates(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_new_session_naming_an_agent_never_listed_starts_on_the_default_one() {
    let (fake, hub) = connected().await;
    hub.set_starting_wait(Duration::from_millis(50));
    stocked(&fake);

    let reply = hub
        .new_session(choosing(vec![starting("agent", "explore")]))
        .await
        .expect("started");

    assert_eq!(
        current(&reply["configOptions"], "agent").as_deref(),
        Some("build")
    );
}

#[tokio::test]
async fn a_new_session_names_the_model_and_agent_chosen_even_where_they_are_the_defaults() {
    let (fake, hub) = connected().await;
    stocked(&fake);

    hub.new_session(choosing(vec![
        starting("model", "anthropic:opus"),
        starting("agent", "build"),
    ]))
    .await
    .expect("started");

    assert_eq!(
        fake.creates(),
        [json!({
            "location": {"directory": CWD},
            "model": {"providerID": "anthropic", "id": "opus"},
            "agent": "build",
        })]
    );
}

#[tokio::test]
async fn a_row_pushed_after_a_catalogue_event_reads_what_the_location_lists_now() {
    let (fake, hub) = connected().await;
    until_followed(&fake).await;
    cold(&fake);
    let id = created(&hub).await;
    hub.list_sessions(ListSessionsRequest::default())
        .await
        .expect("listed");
    stocked(&fake);
    let reads = model_reads(&fake);
    fake.emit_in(CWD, "model.updated");
    until("a re-read", || model_reads(&fake) > reads).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut events = hub.events();

    fake.emit(
        "session.agent.selected",
        json!({"sessionID": id, "agent": "plan"}),
    );

    let row = next_row(&mut events).await;
    let settings = row.uniji.settings.expect("settings");
    assert!(!settings.is_empty(), "the row reads the fresh catalogue");
}

#[tokio::test]
async fn choosing_what_is_the_default_is_sent_and_outlives_the_default() {
    let (fake, hub) = connected().await;
    until_followed(&fake).await;
    stocked(&fake);
    let id = created(&hub).await;
    opened(&hub, &id).await;
    for (config, value) in [("model", "anthropic:opus"), ("agent", "build")] {
        hub.set_config_option(set(&id, config, value))
            .await
            .expect("set");
    }
    let sent: Vec<String> = fake.choices().into_iter().map(|choice| choice.1).collect();
    assert_eq!(sent, ["model", "agent"]);
    let mut events = hub.events();

    fake.set_models(vec![
        model("anthropic", "opus", &[]),
        model("local", "tiny", &[]),
    ]);
    fake.set_default_model(Some(json!({"providerID": "local", "id": "tiny"})));
    fake.set_agents(vec![agent("plan", "primary"), agent("build", "primary")]);
    fake.emit_in(CWD, "model.updated");

    let (_, options) = next_config(&mut events).await;
    assert_eq!(
        current(&options, "model").as_deref(),
        Some("anthropic:opus")
    );
    assert_eq!(current(&options, "agent").as_deref(), Some("build"));
}

#[tokio::test]
async fn a_row_pushed_after_a_reconnect_reads_what_its_location_lists_now() {
    let (fake, hub) = connected().await;
    until_followed(&fake).await;
    hub.set_reconnect_delay(Duration::from_millis(10));
    cold(&fake);
    let id = created(&hub).await;
    hub.list_sessions(ListSessionsRequest::default())
        .await
        .expect("listed");
    stocked(&fake);
    let streams = fake.event_streams();
    fake.drop_event_streams();
    until("the stream to reconnect", || fake.event_streams() > streams).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut events = hub.events();

    fake.emit(
        "session.agent.selected",
        json!({"sessionID": id, "agent": "plan"}),
    );

    assert!(
        !next_row(&mut events)
            .await
            .uniji
            .settings
            .expect("settings")
            .is_empty(),
        "the row reads the fresh catalogue"
    );
}

#[tokio::test]
async fn a_fork_takes_its_starting_values_and_answers_what_it_runs_on() {
    let (fake, hub) = connected().await;
    stocked(&fake);
    let source = created(&hub).await;
    opened(&hub, &source).await;

    let forked = hub
        .fork(uniji_protocol::session::ForkSessionRequest {
            config_options: vec![starting("agent", "plan"), starting("agent", "unheard of")],
            ..uniji_protocol::session::ForkSessionRequest::new(source)
        })
        .await
        .expect("a value it cannot take refuses no fork");

    let fork = forked["sessionId"].as_str().expect("an id").to_string();
    assert_eq!(
        fake.choices(),
        [(fork, "agent".to_string(), json!({"agent": "plan"}))]
    );
    assert_eq!(
        current(&forked["configOptions"], "agent").as_deref(),
        Some("plan")
    );
}

fn speed(provider: &str, base: &str, speed: &str, variants: &[&str]) -> Value {
    let mut row = model(provider, &format!("{base}-{speed}"), variants);
    row["experimental"] = json!({"speed": {"base": base, "id": speed, "faster": speed == "fast"}});
    row
}

fn speedy(fake: &FakeOpenCode) {
    stocked(fake);
    fake.set_models(vec![
        model("openai", "gpt", &["low", "high"]),
        speed("openai", "gpt", "fast", &["low", "high"]),
        speed("openai", "gpt", "flex", &["low"]),
        model("openai", "mini", &["low"]),
        speed("openai", "mini", "fast", &["low"]),
        model("local", "tiny", &[]),
        speed("local", "gone", "fast", &[]),
    ]);
    fake.set_default_model(Some(json!({"providerID": "openai", "id": "gpt"})));
}

fn sent_models(fake: &FakeOpenCode) -> Vec<Value> {
    fake.choices()
        .into_iter()
        .map(|(_, _, body)| body["model"].clone())
        .collect()
}

#[tokio::test]
async fn a_models_speeds_are_one_select_of_their_base_model() {
    let (fake, hub) = connected().await;
    speedy(&fake);
    let id = created(&hub).await;

    let options = opened(&hub, &id).await;

    let mut models = offered(&options, "model");
    models.sort();
    assert_eq!(
        models,
        ["local:gone-fast", "local:tiny", "openai:gpt", "openai:mini"]
    );
    assert_eq!(
        option(&options, "speed"),
        Some(&json!({
            "configId": "speed", "name": "Speed", "category": "model_config", "type": "select",
            "currentValue": "standard",
            "options": [
                {"value": "standard", "name": "Standard"},
                {"value": "fast", "name": "Fast"},
                {"value": "flex", "name": "Flex"},
            ],
        }))
    );
}

#[tokio::test]
async fn a_model_without_speeds_has_no_speed_select() {
    let (fake, hub) = connected().await;
    speedy(&fake);
    for chosen in ["tiny", "gone-fast"] {
        let id = created(&hub).await;
        fake.choose(
            &id,
            Some(json!({"providerID": "local", "id": chosen})),
            None,
        );

        let options = opened(&hub, &id).await;

        assert!(option(&options, "speed").is_none(), "{chosen}");
        assert_eq!(current(&options, "model"), Some(format!("local:{chosen}")));
    }
}

#[tokio::test]
async fn choosing_a_speed_sends_its_model_and_keeps_a_variant_it_has() {
    let (fake, hub) = connected().await;
    speedy(&fake);
    let id = created(&hub).await;
    opened(&hub, &id).await;

    for (config, value) in [
        ("variant", "high"),
        ("speed", "fast"),
        ("speed", "standard"),
        ("speed", "flex"),
    ] {
        let reply = hub
            .set_config_option(set(&id, config, value))
            .await
            .expect("set");
        let options = &reply["configOptions"];
        assert_eq!(current(options, config).as_deref(), Some(value));
        assert_eq!(current(options, "model").as_deref(), Some("openai:gpt"));
    }

    assert_eq!(
        sent_models(&fake),
        [
            json!({"providerID": "openai", "id": "gpt", "variant": "high"}),
            json!({"providerID": "openai", "id": "gpt-fast", "variant": "high"}),
            json!({"providerID": "openai", "id": "gpt", "variant": "high"}),
            json!({"providerID": "openai", "id": "gpt-flex"}),
        ]
    );
}

#[tokio::test]
async fn a_model_switch_keeps_the_speed_the_new_model_has() {
    let (fake, hub) = connected().await;
    speedy(&fake);
    let id = created(&hub).await;
    opened(&hub, &id).await;

    for (config, value) in [
        ("speed", "fast"),
        ("model", "openai:gpt"),
        ("model", "openai:mini"),
        ("model", "local:tiny"),
    ] {
        hub.set_config_option(set(&id, config, value))
            .await
            .expect("set");
    }

    assert_eq!(
        sent_models(&fake),
        [
            json!({"providerID": "openai", "id": "gpt-fast"}),
            json!({"providerID": "openai", "id": "mini-fast"}),
            json!({"providerID": "local", "id": "tiny"}),
        ],
        "the model already shown is no change"
    );
}

#[tokio::test]
async fn a_speed_the_model_does_not_have_is_refused_before_anything_is_sent() {
    let (fake, hub) = connected().await;
    speedy(&fake);
    let id = created(&hub).await;
    fake.choose(
        &id,
        Some(json!({"providerID": "openai", "id": "mini"})),
        None,
    );
    opened(&hub, &id).await;

    let refused = hub
        .set_config_option(set(&id, "speed", "flex"))
        .await
        .expect_err("refused");

    assert_eq!(refused.reason(), Some("optionRefused"));
    assert_eq!(fake.choices(), Vec::new());
}

#[tokio::test]
async fn a_session_on_a_speed_reads_as_its_base_model_at_that_speed() {
    let (fake, hub) = connected().await;
    speedy(&fake);
    let id = created(&hub).await;
    fake.choose(
        &id,
        Some(json!({"providerID": "openai", "id": "gpt-fast", "variant": "high"})),
        None,
    );

    let options = opened(&hub, &id).await;

    assert_eq!(current(&options, "model").as_deref(), Some("openai:gpt"));
    assert_eq!(current(&options, "speed").as_deref(), Some("fast"));
    assert_eq!(current(&options, "variant").as_deref(), Some("high"));
    assert!(!offered(&options, "model").contains(&"openai:gpt-fast".to_string()));
}

#[tokio::test]
async fn a_session_starts_at_the_speed_chosen() {
    let (fake, hub) = connected().await;
    speedy(&fake);
    let chosen = vec![
        starting("model", "openai:gpt"),
        starting("speed", "fast"),
        starting("variant", "high"),
    ];

    let preview = hub
        .session_options(SessionOptionsRequest::default().with_starting_values(chosen.clone()))
        .await
        .expect("previewed");
    let reply = hub.new_session(choosing(chosen)).await.expect("started");

    for options in [&preview["configOptions"], &reply["configOptions"]] {
        assert_eq!(current(options, "model").as_deref(), Some("openai:gpt"));
        assert_eq!(current(options, "speed").as_deref(), Some("fast"));
        assert_eq!(current(options, "variant").as_deref(), Some("high"));
    }
    assert_eq!(
        fake.creates(),
        [json!({
            "location": {"directory": CWD},
            "model": {"providerID": "openai", "id": "gpt-fast", "variant": "high"},
        })]
    );
}

#[tokio::test]
async fn a_new_session_on_a_cold_location_waits_for_the_speed_it_names() {
    let (fake, hub) = connected().await;
    until_followed(&fake).await;
    speedy(&fake);
    fake.set_models(vec![model("openai", "gpt", &[])]);
    let starting_session = tokio::spawn({
        let hub = std::sync::Arc::clone(&hub);
        async move {
            hub.new_session(choosing(vec![
                starting("model", "openai:gpt"),
                starting("speed", "fast"),
            ]))
            .await
        }
    });
    until("the cold read", || model_reads(&fake) > 0).await;

    speedy(&fake);
    fake.emit_in(CWD, "model.updated");

    starting_session.await.expect("joined").expect("started");
    assert_eq!(
        fake.creates(),
        [json!({
            "location": {"directory": CWD},
            "model": {"providerID": "openai", "id": "gpt-fast"},
        })]
    );
}

#[tokio::test]
async fn a_new_session_naming_a_speed_never_listed_starts_at_the_standard_one() {
    let (fake, hub) = connected().await;
    hub.set_starting_wait(Duration::from_millis(50));
    speedy(&fake);

    let reply = hub
        .new_session(choosing(vec![
            starting("model", "openai:mini"),
            starting("speed", "flex"),
        ]))
        .await
        .expect("started");

    assert_eq!(
        current(&reply["configOptions"], "speed").as_deref(),
        Some("standard")
    );
}

#[tokio::test]
async fn a_default_models_speed_is_not_kept_for_a_model_named_without_one() {
    let (fake, hub) = connected().await;
    speedy(&fake);
    fake.set_default_model(Some(json!({"providerID": "openai", "id": "gpt-fast"})));
    let id = created(&hub).await;
    assert_eq!(
        current(&opened(&hub, &id).await, "speed").as_deref(),
        Some("fast")
    );

    hub.set_config_option(set(&id, "model", "openai:gpt"))
        .await
        .expect("set");

    assert_eq!(
        sent_models(&fake),
        [json!({"providerID": "openai", "id": "gpt"})]
    );
}

#[tokio::test]
async fn choosing_the_speed_that_is_the_default_is_sent() {
    let (fake, hub) = connected().await;
    speedy(&fake);
    let id = created(&hub).await;
    opened(&hub, &id).await;

    for _ in 0..2 {
        hub.set_config_option(set(&id, "speed", "standard"))
            .await
            .expect("set");
    }

    assert_eq!(
        sent_models(&fake),
        [json!({"providerID": "openai", "id": "gpt"})],
        "sent once"
    );
}
