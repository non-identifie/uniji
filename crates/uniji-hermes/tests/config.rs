//! A session's model, effort, fast mode and approval mode, read from `SessionLiveInfo` and set with
//! `config.set`.

use crate::common::{self, sent};

use insta::assert_json_snapshot;
use serde_json::{Value, json};
use uniji_hermes::testing::FakeHermes;
use uniji_protocol::event::Event;
use uniji_protocol::session::{ListSessionsRequest, NewSessionRequest, SettingValue};
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionOptionsRequest, SetSessionConfigOptionRequest,
    SetSessionConfigOptionRequestExt,
};
use uniji_protocol::session_options::{
    SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory, SessionConfigOptionValue,
    SessionConfigSelectOptions,
};

fn catalogue() -> Value {
    json!({"model": "claude-opus-5-5", "provider": "anthropic", "providers": [
        {"slug": "anthropic", "name": "Anthropic",
         "models": ["claude-opus-5-5", "claude-sonnet-5"],
         "capabilities": {
            "claude-opus-5-5": {"fast": true, "reasoning": true},
            "claude-sonnet-5": {"fast": false, "reasoning": true}}}
    ]})
}

fn accepted(key: &str, value: &str) -> Value {
    json!({"key": key, "value": value, "warning": "", "confirm_required": false,
           "confirm_message": "", "scope": "session"})
}

fn current(options: &[SessionConfigOption], id: &str) -> Value {
    let option = options
        .iter()
        .find(|option| &*option.config_id.0 == id)
        .unwrap_or_else(|| panic!("no option {id} in {options:?}"));
    match &option.kind {
        SessionConfigKind::Select(select) => json!(&*select.current_value.0),
        SessionConfigKind::Boolean(boolean) => json!(boolean.current_value),
        other => panic!("unexpected kind {other:?}"),
    }
}

fn set(config_id: &str, value: SessionConfigOptionValue) -> SetSessionConfigOptionRequest {
    SetSessionConfigOptionRequest::new(common::session(), config_id, value)
}

fn id(value: &str) -> SessionConfigOptionValue {
    SessionConfigOptionValue::Id {
        value: value.into(),
    }
}

fn options_of(reply: &Value) -> Vec<SessionConfigOption> {
    serde_json::from_value(reply["configOptions"].clone()).expect("config options")
}

fn runtime(fake: &FakeHermes) -> Value {
    fake.requests()
        .into_iter()
        .find(|request| request["method"] == "model.options")
        .map(|request| request["params"]["session_id"].clone())
        .expect("the catalogue was read for the runtime")
}

#[tokio::test]
async fn an_opened_session_offers_what_it_runs_on() {
    let (fake, hub) = common::connected().await;
    fake.answer_next("model.options", Ok(catalogue()));

    let opened = common::opened(&hub).await;

    assert_eq!(
        current(&opened.config_options, "model"),
        "anthropic:claude-opus-5-5"
    );
    assert_eq!(
        current(&opened.config_options, "reasoning_effort"),
        "medium"
    );
    assert_eq!(current(&opened.config_options, "fast"), false);
    assert_eq!(current(&opened.config_options, "mode"), "ask");
    assert_ne!(runtime(&fake), json!(common::session()));
    assert!(
        fake.requests()
            .iter()
            .filter(|request| request["method"] == "model.options")
            .all(|request| request["params"]["explicit_only"] == json!(true)),
        "only the providers the person set up"
    );
}

#[tokio::test]
async fn each_option_is_set_with_its_session_scoped_config_set() {
    let (fake, hub) = common::connected().await;
    fake.answer_next("model.options", Ok(catalogue()));
    common::opened(&hub).await;
    fake.answer_next("config.set", Ok(accepted("reasoning", "low")));
    fake.answer_next("config.set", Ok(accepted("fast", "fast")));
    fake.answer_next("config.set", Ok(accepted("yolo", "1")));
    fake.answer_next("config.set", Ok(accepted("model", "claude-sonnet-5")));

    hub.set_config_option(set("reasoning_effort", id("low")))
        .await
        .expect("effort set");
    hub.set_config_option(set(
        "fast",
        SessionConfigOptionValue::Boolean { value: true },
    ))
    .await
    .expect("fast set");
    hub.set_config_option(set("mode", id("yolo")))
        .await
        .expect("auto-approve set");
    let reply = hub
        .set_config_option(set("model", id("anthropic:claude-sonnet-5")))
        .await
        .expect("model set");

    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(sent(&fake, "config.set"));
    let options = options_of(&reply);
    assert_eq!(current(&options, "model"), "anthropic:claude-sonnet-5");
    assert_eq!(current(&options, "reasoning_effort"), "low");
    assert_eq!(current(&options, "mode"), "yolo");
    assert_eq!(
        current(&options, "fast"),
        true,
        "still on until Hermes says"
    );
}

#[tokio::test]
async fn session_info_moves_the_options_for_every_client() {
    let (fake, hub) = common::connected().await;
    fake.answer_next("model.options", Ok(catalogue()));
    common::opened(&hub).await;
    let runtime = runtime(&fake);
    let mut events = hub.events();

    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "session.info", "session_id": runtime,
        "payload": {"model": "claude-opus-5-5", "provider": "anthropic",
                    "reasoning_effort": "high", "fast": true}
    }}));

    let changed = common::until(&mut events, |event| match event {
        Event::SessionConfigChanged(changed) => Some(changed.clone()),
        _ => None,
    })
    .await;
    assert_eq!(changed.session_id, common::session());
    assert_eq!(current(&changed.config_options, "reasoning_effort"), "high");
    assert_eq!(current(&changed.config_options, "fast"), true);
}

#[tokio::test]
async fn reopening_a_held_session_offers_a_model_hermes_listed_since() {
    let (fake, hub) = common::connected().await;
    fake.answer_next("model.options", Ok(catalogue()));
    common::opened(&hub).await;
    let mut events = hub.events();
    let mut grown = catalogue();
    grown["providers"][0]["models"]
        .as_array_mut()
        .expect("models")
        .push(json!("claude-fable-5-2"));
    fake.answer_next("model.options", Ok(grown));
    fake.delay("model.options");

    let reopened = common::opened(&hub).await;

    assert!(
        !model_values(&reopened.config_options).contains(&"anthropic:claude-fable-5-2".into()),
        "the open answers with Hermes' read still outstanding"
    );
    fake.release("model.options");
    let changed = common::until(&mut events, |event| match event {
        Event::SessionConfigChanged(changed) => Some(changed.clone()),
        _ => None,
    })
    .await;
    assert!(model_values(&changed.config_options).contains(&"anthropic:claude-fable-5-2".into()));
    assert_eq!(
        current(&changed.config_options, "model"),
        "anthropic:claude-opus-5-5"
    );
}

fn model_values(options: &[SessionConfigOption]) -> Vec<String> {
    let model = options
        .iter()
        .find(|option| &*option.config_id.0 == "model")
        .expect("the model");
    let SessionConfigKind::Select(select) = &model.kind else {
        panic!("a select")
    };
    let choices = match &select.options {
        SessionConfigSelectOptions::Ungrouped(choices) => choices.iter().collect::<Vec<_>>(),
        SessionConfigSelectOptions::Grouped(groups) => {
            groups.iter().flat_map(|group| &group.options).collect()
        }
        other => panic!("unexpected options {other:?}"),
    };
    choices
        .into_iter()
        .map(|choice| choice.value.0.to_string())
        .collect()
}

#[tokio::test]
async fn a_profile_that_approves_everything_serves_auto_approve_alone_and_refuses_ask() {
    let (fake, hub) = common::connected().await;
    fake.answer_next("model.options", Ok(catalogue()));
    common::opened(&hub).await;
    let runtime = runtime(&fake);
    let mut events = hub.events();

    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "session.info", "session_id": runtime,
        "payload": {"model": "claude-opus-5-5", "provider": "anthropic",
                    "reasoning_effort": "medium", "fast": false,
                    "yolo": true, "approval_mode": "off"}
    }}));
    let changed = common::until(&mut events, |event| match event {
        Event::SessionConfigChanged(changed) => Some(changed.clone()),
        _ => None,
    })
    .await;

    assert_eq!(current(&changed.config_options, "mode"), "yolo");
    let mode = changed
        .config_options
        .iter()
        .find(|option| &*option.config_id.0 == "mode")
        .expect("the mode");
    let SessionConfigKind::Select(select) = &mode.kind else {
        panic!("a select")
    };
    let uniji_protocol::session_options::SessionConfigSelectOptions::Ungrouped(choices) =
        &select.options
    else {
        panic!("ungrouped")
    };
    assert_eq!(
        choices
            .iter()
            .map(|choice| &*choice.value.0)
            .collect::<Vec<_>>(),
        ["yolo"]
    );
    let refused = hub
        .set_config_option(set("mode", id("ask")))
        .await
        .expect_err("refused");
    assert_eq!(refused.reason(), Some("optionRefused"));
    assert_eq!(sent(&fake, "config.set"), Vec::<Value>::new());
}

#[tokio::test]
async fn a_pick_hermes_wants_confirmed_is_refused_and_changes_nothing() {
    let (fake, hub) = common::connected().await;
    fake.answer_next("model.options", Ok(catalogue()));
    common::opened(&hub).await;
    fake.answer_next(
        "config.set",
        Ok(
            json!({"key": "model", "value": "claude-sonnet-5", "confirm_required": true,
                  "confirm_message": "claude-sonnet-5 costs more", "scope": "session"}),
        ),
    );

    let refused = hub
        .set_config_option(set("model", id("anthropic:claude-sonnet-5")))
        .await
        .expect_err("refused");

    assert!(refused.message.contains("costs more"), "{refused:?}");
    let opened = common::opened(&hub).await;
    assert_eq!(
        current(&opened.config_options, "model"),
        "anthropic:claude-opus-5-5"
    );

    let confirm = refused.data.expect("data")["confirm"]
        .as_str()
        .map(ToString::to_string);
    assert!(confirm.is_some());
    fake.answer_next("config.set", Ok(accepted("model", "claude-sonnet-5")));
    hub.set_config_option(set("model", id("anthropic:claude-sonnet-5")).with_confirm(confirm))
        .await
        .expect("confirmed");
    assert_eq!(
        sent(&fake, "config.set")
            .iter()
            .map(|sent| sent["confirm_expensive_model"].clone())
            .collect::<Vec<_>>(),
        [Value::Null, json!(true)]
    );
}

#[tokio::test]
async fn a_value_hermes_does_not_take_is_invalid_params() {
    let (fake, hub) = common::connected().await;
    fake.answer_next("model.options", Ok(catalogue()));
    common::opened(&hub).await;
    fake.answer_next(
        "config.set",
        Err((4002, "fast mode is not available for this model")),
    );

    let refused = hub
        .set_config_option(set(
            "fast",
            SessionConfigOptionValue::Boolean { value: true },
        ))
        .await
        .expect_err("refused");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::RpcError::invalid_params("").code
    );
    assert_eq!(refused.reason(), Some("optionRefused"));
}

#[tokio::test]
async fn the_preview_reads_the_catalogue_and_a_new_session_starts_on_the_values_picked() {
    let (fake, hub) = common::connected().await;
    fake.answer_next("model.options", Ok(catalogue()));

    let preview = hub
        .session_options(SessionOptionsRequest::default())
        .await
        .expect("previewed");

    let options = options_of(&preview);
    assert_eq!(current(&options, "model"), "anthropic:claude-opus-5-5");
    assert_eq!(current(&options, "reasoning_effort"), "default");
    assert_eq!(
        fake.requests()
            .iter()
            .find(|request| request["method"] == "model.options")
            .map(|request| request["params"].clone()),
        Some(json!({"explicit_only": true}))
    );

    fake.answer_next("model.options", Ok(catalogue()));
    fake.answer_next("config.set", Ok(accepted("reasoning", "low")));
    let params = NewSessionRequest {
        config_options: vec![InitialSessionConfigOption::new(
            "reasoning_effort",
            id("low"),
        )],
        ..NewSessionRequest::default()
    };
    let created = hub.new_session(params).await.expect("created");

    assert_eq!(
        sent(&fake, "config.set")
            .iter()
            .map(|set| (set["key"].clone(), set["value"].clone()))
            .collect::<Vec<_>>(),
        [(json!("reasoning"), json!("low"))]
    );
    assert_eq!(current(&options_of(&created), "reasoning_effort"), "low");
}

#[tokio::test]
async fn a_starting_value_hermes_refuses_still_creates_the_session() {
    let (fake, hub) = common::connected().await;
    fake.answer_next("model.options", Ok(catalogue()));
    fake.answer_next(
        "config.set",
        Err((4002, "fast mode is not available for this model")),
    );
    let params = NewSessionRequest {
        config_options: vec![InitialSessionConfigOption::new(
            "fast",
            SessionConfigOptionValue::Boolean { value: true },
        )],
        ..NewSessionRequest::default()
    };

    let created = hub.new_session(params).await.expect("created anyway");

    assert_eq!(current(&options_of(&created), "fast"), false);
    assert_eq!(sent(&fake, "session.delete").len(), 0);
}

#[tokio::test]
async fn the_previewed_default_effort_sends_nothing_and_stays_the_default() {
    let (fake, hub) = common::connected().await;
    fake.answer_next("model.options", Ok(catalogue()));
    let unpinned = || InitialSessionConfigOption::new("reasoning_effort", id("default"));

    let preview = hub
        .session_options(
            SessionOptionsRequest {
                ..SessionOptionsRequest::default()
            }
            .with_starting_values(vec![unpinned(), unpinned()]),
        )
        .await
        .expect("previewed");
    assert_eq!(
        current(&options_of(&preview), "reasoning_effort"),
        "default"
    );

    fake.answer_next("model.options", Ok(catalogue()));
    hub.new_session(NewSessionRequest {
        config_options: vec![unpinned()],
        ..NewSessionRequest::default()
    })
    .await
    .expect("created");
    assert_eq!(sent(&fake, "config.set"), Vec::<Value>::new());
}

#[tokio::test]
async fn a_preview_checks_the_directory_as_creation_does() {
    let (_fake, hub) = common::connected().await;

    let refused = hub
        .session_options(SessionOptionsRequest {
            cwd: Some("relative/dir".into()),
            ..SessionOptionsRequest::default()
        })
        .await
        .expect_err("refused");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::RpcError::invalid_params("").code
    );
    assert_eq!(refused.reason(), Some("cwdUnavailable"));
}

/// `docs/protocol/session-state.md`: a reported setting is pushed when it changes.
#[tokio::test]
async fn a_model_switch_republishes_the_listed_row() {
    let (fake, hub) = common::connected().await;
    hub.list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    fake.answer_next("model.options", Ok(catalogue()));
    common::opened(&hub).await;
    fake.answer_next("config.set", Ok(accepted("model", "claude-sonnet-5")));
    let mut events = hub.events();

    hub.set_config_option(set("model", id("anthropic:claude-sonnet-5")))
        .await
        .expect("model set");

    let row = common::until(&mut events, |event| match event {
        Event::SessionChanged(changed) if changed.session.id == common::session() => {
            Some(changed.session.clone())
        }
        _ => None,
    })
    .await;
    let model = row
        .uniji
        .settings
        .iter()
        .flatten()
        .find(|reading| reading.category == Some(SessionConfigOptionCategory::Model))
        .map(|reading| reading.value.clone());
    assert_eq!(model, Some(SettingValue::Label("Sonnet 5".into())));
}
