//! The ids and options of a raised request, against what the push plugin seals for the same
//! one: its own tests read this fixture too.

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_protocol::elicitation::{ElicitationRequestedNotification, choices, free_text_for};
use uniji_protocol::event::Event;
use uniji_protocol::permission::PermissionRequestedNotification;

use crate::common::{connected, opened, runtime, session, until};

const FIXTURE: &str = include_str!("fixtures/push-ask.json");

fn permission(asked: &PermissionRequestedNotification) -> Value {
    let subject = serde_json::to_value(&asked.subject).expect("json");
    let options: Vec<Value> = asked
        .options
        .iter()
        .map(|option| json!({"optionId": option.option_id, "kind": option.kind}))
        .collect();
    json!({
        "permissionId": asked.permission_id,
        "command": subject["toolCall"]["title"],
        "options": options,
    })
}

fn question(asked: &ElicitationRequestedNotification) -> Value {
    let properties = &asked.requested_schema.properties;
    let typed = properties
        .iter()
        .find(|(_, property)| free_text_for(property).is_some())
        .map(|(key, _)| key);
    let (key, property) = properties
        .iter()
        .find(|(_, property)| free_text_for(property).is_none())
        .expect("a question");
    let Some(offered) = choices(property) else {
        return json!({"elicitationId": asked.elicitation_id, "textProperty": key});
    };
    let offered: Vec<Value> = offered
        .iter()
        .map(|choice| json!({"value": choice.value, "title": choice.title}))
        .collect();
    json!({
        "elicitationId": asked.elicitation_id,
        "property": key,
        "choices": offered,
        "textProperty": typed,
    })
}

#[tokio::test]
async fn a_raised_request_has_the_ids_the_plugin_seals() {
    let fixture: Value = serde_json::from_str(FIXTURE).expect("json");
    assert_eq!(fixture["sessionId"], session());
    for case in fixture["cases"].as_array().expect("cases") {
        let (fake, hub) = connected().await;
        let fake = Arc::new(fake);
        opened(&hub).await;
        let mut events = hub.events();
        let request = case["request"].clone();
        let mut params = request["params"].clone();
        params["session_id"] = json!(runtime());
        let _unanswered = tokio::spawn(async move {
            let (id, method) = (request["id"].as_str(), request["method"].as_str());
            fake.ask(id.expect("an id"), method.expect("a method"), params)
                .await
        });

        let raised = until(&mut events, |event| match event {
            Event::PermissionRequested(asked) => Some(permission(asked)),
            Event::ElicitationRequested(asked) => Some(question(asked)),
            _ => None,
        })
        .await;

        assert_eq!(raised, case["ask"], "{}", case["name"]);
    }
}
