//! A question the agent asks through the host is a form a client fills in, answered back to the
//! host as the request's completion.

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_ahp::Hub;
use uniji_ahp::testing::FakeHost;
use uniji_protocol::elicitation::RespondElicitationRequest;
use uniji_protocol::envelope::error_code;
use uniji_protocol::event::Event;
use uniji_protocol::method;
use uniji_server::backend::Backend;
use uniji_server::testing::ServedClient;

use crate::common::{CHAT, SESSION, chat_state, host_with_chat, hub, message, open};

const ELICITATION: &str = "ahp-session:/s/ahp-chat:/s/main#q1";

fn asking() -> Value {
    json!({
        "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Plan it"),
        "responseParts": [{ "kind": "inputRequest", "request": {
            "id": "q1", "message": "A few questions",
            "questions": [
                {
                    "kind": "single-select", "id": "mode", "title": "Mode", "message": "Which mode?",
                    "required": true,
                    "options": [{ "id": "fast", "label": "Fast" }, { "id": "safe", "label": "Safe" }]
                },
                { "kind": "text", "id": "note", "message": "Anything else?" }
            ]
        } }]
    })
}

async fn asked() -> (FakeHost, Arc<Hub>, Value) {
    let host = host_with_chat(chat_state(&json!([]), &asking())).confirming();
    let hub = hub(&host).await;
    let opened = open(&hub).await;
    (host, hub, opened)
}

#[tokio::test]
async fn an_input_request_raises_an_elicitation() {
    let (_host, _hub, opened) = asked().await;

    let pending = &opened["pendingElicitations"];
    assert_eq!(pending[0]["elicitationId"], ELICITATION, "{opened:#}");
    assert_eq!(pending[0]["message"], "A few questions");
    let schema = &pending[0]["requestedSchema"];
    let modes: Vec<&Value> = schema["properties"]["mode"]["oneOf"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|choice| &choice["const"])
        .collect();
    assert_eq!(modes, [&json!("fast"), &json!("safe")]);
    assert_eq!(schema["properties"]["mode"]["title"], "Mode");
    assert_eq!(schema["properties"]["note"]["type"], "string");
    assert_eq!(
        schema["properties"]["note"]["description"],
        "Anything else?"
    );
    assert_eq!(schema["required"], json!(["mode"]));
    let kinds: Vec<&Value> = opened["transcript"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|entry| &entry["body"]["sessionUpdate"])
        .collect();
    assert!(
        kinds.contains(&&json!("_sh.uniji/elicitation")),
        "{kinds:?}"
    );
}

#[tokio::test]
async fn an_answer_completes_the_request_with_its_answers() {
    let (host, hub, _) = asked().await;
    let answer: RespondElicitationRequest = serde_json::from_value(json!({
        "elicitationId": ELICITATION,
        "response": { "action": "accept", "content": { "mode": "safe", "note": "hi" } },
    }))
    .expect("an answer");

    Backend::respond_elicitation(hub.as_ref(), answer)
        .await
        .expect("answered");

    let completed = host
        .dispatched("chat/inputCompleted")
        .await
        .expect("a completion");
    assert_eq!(completed["channel"], CHAT);
    assert_eq!(completed["action"]["requestId"], "q1");
    assert_eq!(completed["action"]["response"], "accept");
    assert_eq!(
        completed["action"]["answers"],
        json!({
            "mode": { "state": "submitted", "value": { "kind": "selected", "value": "safe" } },
            "note": { "state": "submitted", "value": { "kind": "text", "value": "hi" } },
        })
    );
}

#[tokio::test]
async fn a_declined_form_completes_the_request_declined() {
    let (host, hub, _) = asked().await;
    let answer: RespondElicitationRequest = serde_json::from_value(json!({
        "elicitationId": ELICITATION, "response": { "action": "decline" },
    }))
    .expect("an answer");

    Backend::respond_elicitation(hub.as_ref(), answer)
        .await
        .expect("answered");

    let completed = host
        .dispatched("chat/inputCompleted")
        .await
        .expect("a completion");
    assert_eq!(completed["action"]["response"], "decline");
}

#[tokio::test]
async fn an_input_completed_elsewhere_resolves_it() {
    let (host, hub, _) = asked().await;
    let mut events = hub.events();

    host.push(
        "action",
        json!({
            "channel": CHAT, "serverSeq": 1,
            "action": { "type": "chat/inputCompleted", "requestId": "q1", "response": "decline" },
        }),
    )
    .await;

    let resolved = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Ok((Event::ElicitationResolved(resolved), _)) = events.recv().await {
                return resolved;
            }
        }
    })
    .await
    .expect("the ask resolved");
    assert_eq!(resolved.elicitation_id.to_string(), ELICITATION);
    let response = serde_json::to_value(&resolved.response).expect("a response");
    assert_eq!(response["action"], "decline");
    assert_eq!(open(&hub).await["pendingElicitations"], json!([]));
}

#[tokio::test]
async fn an_open_form_reads_as_waiting_and_is_restored_on_activation() {
    let (_host, hub, opened) = asked().await;

    assert_eq!(opened["state"], "requires_action", "{opened:#}");
    let pending = Backend::pending_questions(hub.as_ref(), SESSION).await;
    assert_eq!(pending.elicitations.len(), 1);
    assert_eq!(
        pending.elicitations[0].elicitation_id.to_string(),
        ELICITATION
    );
}

async fn served(host: &FakeHost) -> ServedClient {
    let mut client = ServedClient::greeted(hub(host).await).await;
    client.resume(SESSION).await;
    client.open(SESSION).await;
    client
}

fn accepting(mode: &str) -> Value {
    json!({
        "elicitationId": ELICITATION,
        "response": { "action": "accept", "content": { "mode": mode } }
    })
}

#[tokio::test]
async fn a_form_answer_the_host_rejects_is_refused_and_stays_pending() {
    let host = host_with_chat(chat_state(&json!([]), &asking()))
        .rejecting("chat/inputCompleted", "not now");
    let mut client = served(&host).await;

    let refused = client
        .call(method::ELICITATION_RESPOND, accepting("safe"))
        .await;

    let error = &refused["error"];
    assert_eq!(error["code"], error_code::INVALID_PARAMS, "{refused:#}");
    assert!(error.to_string().contains("not now"), "{refused:#}");
    let opened = client.open(SESSION).await;
    assert_eq!(
        opened["pendingElicitations"][0]["elicitationId"],
        ELICITATION
    );
}

#[tokio::test]
async fn a_second_form_answer_is_told_what_the_first_resolved() {
    let host = host_with_chat(chat_state(&json!([]), &asking())).confirming();
    let mut client = served(&host).await;
    client
        .result(method::ELICITATION_RESPOND, accepting("safe"))
        .await;

    let refused = client
        .call(method::ELICITATION_RESPOND, accepting("fast"))
        .await;

    let error = &refused["error"];
    assert_eq!(
        error["code"],
        error_code::UNKNOWN_ELICITATION,
        "{refused:#}"
    );
    assert_eq!(
        error["data"]["response"]["content"]["mode"], "safe",
        "{refused:#}"
    );
}

#[tokio::test]
async fn a_question_named_like_a_free_text_field_keeps_its_answer() {
    let asking = json!({
        "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Plan it"),
        "responseParts": [{ "kind": "inputRequest", "request": {
            "id": "q1",
            "questions": [
                {
                    "kind": "single-select", "id": "mode", "message": "Which mode?",
                    "allowFreeformInput": true, "options": [{ "id": "fast", "label": "Fast" }]
                },
                { "kind": "text", "id": "mode_other", "message": "And the other one?" }
            ]
        } }]
    });
    let host = host_with_chat(chat_state(&json!([]), &asking)).confirming();
    let mut client = served(&host).await;

    client
        .result(
            method::ELICITATION_RESPOND,
            json!({
                "elicitationId": ELICITATION,
                "response": { "action": "accept",
                              "content": { "mode": "fast", "mode_other": "slow" } },
            }),
        )
        .await;

    let completed = host
        .dispatched("chat/inputCompleted")
        .await
        .expect("a completion");
    assert_eq!(
        completed["action"]["answers"],
        json!({
            "mode": { "state": "submitted", "value": { "kind": "selected", "value": "fast" } },
            "mode_other": { "state": "submitted", "value": { "kind": "text", "value": "slow" } },
        })
    );
}

#[tokio::test]
async fn a_request_with_no_question_still_carries_a_form() {
    let asking = json!({
        "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Plan it"),
        "responseParts": [{ "kind": "inputRequest", "request": {
            "id": "q1", "message": "Sign in", "url": "https://example.com"
        } }]
    });
    let host = host_with_chat(chat_state(&json!([]), &asking));

    let hub = hub(&host).await;

    let opened = open(&hub).await;

    assert_eq!(
        opened["pendingElicitations"][0]["requestedSchema"]["required"],
        json!([]),
        "{opened:#}"
    );
}
