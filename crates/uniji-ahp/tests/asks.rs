//! A call waiting for confirmation asks the person; an answer from anywhere settles it.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_ahp::Hub;
use uniji_ahp::testing::FakeHost;
use uniji_protocol::envelope::error_code;
use uniji_protocol::event::Event;
use uniji_protocol::method;
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_server::backend::Backend;
use uniji_server::testing::ServedClient;

use crate::common::{CHAT, SESSION, chat_state, host_with_chat, hub, message, open};

const PERMISSION: &str = "ahp-session:/s/ahp-chat:/s/main#c1";

fn asking() -> Value {
    asking_with(&json!([
        { "id": "allow", "label": "Allow", "kind": "approve" },
        { "id": "deny", "label": "Deny", "kind": "deny" }
    ]))
}

fn asking_with(options: &Value) -> Value {
    json!({
        "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Clean up"),
        "responseParts": [{ "kind": "toolCall", "toolCall": {
            "status": "pending-confirmation", "toolCallId": "c1", "toolName": "shell",
            "displayName": "Shell", "invocationMessage": "rm -rf build",
            "options": options
        } }]
    })
}

async fn asked() -> (FakeHost, Arc<Hub>, Value) {
    asked_with(asking()).await
}

async fn asked_with(turn: Value) -> (FakeHost, Arc<Hub>, Value) {
    let host = host_with_chat(chat_state(&json!([]), &turn));
    let hub = hub(&host).await;
    let opened = open(&hub).await;
    (host, hub, opened)
}

#[tokio::test]
async fn a_tool_call_awaiting_confirmation_asks() {
    let (_host, _hub, opened) = asked().await;

    let pending = &opened["pendingPermissions"];
    assert_eq!(pending.as_array().map(Vec::len), Some(1), "{opened:#}");
    assert_eq!(pending[0]["permissionId"], PERMISSION);
    let options: Vec<&Value> = pending[0]["options"]
        .as_array()
        .expect("options")
        .iter()
        .map(|option| &option["optionId"])
        .collect();
    assert_eq!(options, [&json!("allow"), &json!("deny")]);
    assert_eq!(opened["state"], "requires_action", "{opened:#}");
}

#[tokio::test]
async fn answering_dispatches_tool_call_confirmed() {
    let host = host_with_chat(chat_state(&json!([]), &asking())).confirming();
    let hub = hub(&host).await;
    open(&hub).await;

    Backend::respond_permission(
        hub.as_ref(),
        RespondPermissionRequest {
            permission_id: PERMISSION.to_string(),
            outcome: uniji_server::permission::selected("deny"),
        },
    )
    .await
    .expect("answered");

    let confirmed = host
        .dispatched("chat/toolCallConfirmed")
        .await
        .expect("a confirmation");
    assert_eq!(confirmed["channel"], CHAT);
    let action = &confirmed["action"];
    assert_eq!(
        (&action["turnId"], &action["toolCallId"]),
        (&json!("t1"), &json!("c1"))
    );
    assert_eq!(action["approved"], false);
    assert_eq!(action["selectedOptionId"], "deny");
}

fn two_approvals() -> Value {
    asking_with(&json!([
        { "id": "once", "label": "Allow once", "kind": "approve" },
        { "id": "always", "label": "Always allow", "kind": "approve" },
        { "id": "deny", "label": "Deny", "kind": "deny" }
    ]))
}

async fn resolution(
    events: &mut tokio::sync::broadcast::Receiver<uniji_server::backend::Emitted>,
) -> Value {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok((Event::PermissionResolved(resolved), _)) = events.recv().await {
                return serde_json::to_value(&resolved).expect("a resolution");
            }
        }
    })
    .await
    .expect("resolved in time")
}

#[tokio::test]
async fn an_answer_from_here_the_host_records_without_its_option_resolves_with_it() {
    let (host, hub, _) = asked_with(two_approvals()).await;
    let mut events = hub.events();

    let answering = Arc::clone(&hub);
    let answer = tokio::spawn(async move {
        Backend::respond_permission(
            answering.as_ref(),
            RespondPermissionRequest {
                permission_id: PERMISSION.to_string(),
                outcome: uniji_server::permission::selected("always"),
            },
        )
        .await
    });
    host.dispatched("chat/toolCallConfirmed")
        .await
        .expect("a confirmation");
    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": 1, "action": {
            "type": "chat/toolCallConfirmed", "turnId": "t1", "toolCallId": "c1",
            "approved": true, "confirmed": "user-action"
        } }),
    )
    .await;

    assert_eq!(
        resolution(&mut events).await["outcome"]["optionId"],
        "always"
    );
    answer.abort();
}

#[tokio::test]
async fn a_confirmation_from_elsewhere_that_cannot_name_its_option_resolves_cancelled() {
    let (host, hub, _) = asked_with(two_approvals()).await;
    let mut events = hub.events();

    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": 1, "action": {
            "type": "chat/toolCallConfirmed", "turnId": "t1", "toolCallId": "c1",
            "approved": true, "confirmed": "user-action"
        } }),
    )
    .await;

    assert_eq!(
        resolution(&mut events).await["outcome"]["outcome"],
        "cancelled"
    );
}

#[tokio::test]
async fn a_confirmation_from_elsewhere_withdraws_the_card() {
    let (host, hub, _) = asked().await;
    let mut events = hub.events();

    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": 1, "action": {
            "type": "chat/toolCallConfirmed", "turnId": "t1", "toolCallId": "c1",
            "approved": true, "confirmed": "user-action"
        } }),
    )
    .await;

    let resolved = resolution(&mut events).await;
    assert_eq!(resolved["permissionId"], PERMISSION);
    assert_eq!(resolved["outcome"]["optionId"], "allow");
    let now = open(&hub).await;
    assert_eq!(now["pendingPermissions"], json!([]), "{now:#}");
}

#[tokio::test]
async fn an_ask_left_open_by_a_cancelled_turn_resolves_cancelled() {
    let (host, hub, _) = asked().await;
    let mut events = hub.events();

    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": 1, "action": {
            "type": "chat/turnCancelled", "turnId": "t1", "duration": 5
        } }),
    )
    .await;

    let resolved = resolution(&mut events).await;
    assert_eq!(resolved["outcome"]["outcome"], "cancelled");
}

#[tokio::test]
async fn a_result_awaiting_confirmation_asks_and_is_answered_on_the_host() {
    let turn = json!({
        "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Fetch it"),
        "responseParts": [{ "kind": "toolCall", "toolCall": {
            "status": "pending-result-confirmation", "toolCallId": "c1", "toolName": "fetch",
            "displayName": "Fetch", "invocationMessage": "Fetching the page",
            "success": true, "pastTenseMessage": "Fetched the page", "confirmed": "not-needed",
            "content": [{ "type": "text", "text": "page body" }]
        } }]
    });
    let host = host_with_chat(chat_state(&json!([]), &turn)).confirming();
    let hub = hub(&host).await;
    let opened = open(&hub).await;
    let pending = &opened["pendingPermissions"];
    assert_eq!(pending.as_array().map(Vec::len), Some(1), "{opened:#}");
    let permission = pending[0]["permissionId"]
        .as_str()
        .expect("an id")
        .to_string();

    Backend::respond_permission(
        hub.as_ref(),
        RespondPermissionRequest {
            permission_id: permission,
            outcome: uniji_server::permission::selected("approve"),
        },
    )
    .await
    .expect("answered");

    let confirmed = host
        .dispatched("chat/toolCallResultConfirmed")
        .await
        .expect("a result confirmation");
    assert_eq!(confirmed["action"]["toolCallId"], "c1");
    assert_eq!(confirmed["action"]["approved"], true);
}

async fn served(host: &FakeHost) -> ServedClient {
    let mut client = ServedClient::greeted(hub(host).await).await;
    client.resume(SESSION).await;
    client.open(SESSION).await;
    client
}

fn selecting(option: &str) -> Value {
    json!({
        "permissionId": PERMISSION,
        "outcome": { "outcome": "selected", "optionId": option }
    })
}

#[tokio::test]
async fn an_answer_the_host_rejects_is_refused_and_stays_pending() {
    let host = host_with_chat(chat_state(&json!([]), &asking()))
        .rejecting("chat/toolCallConfirmed", "not now");
    let mut client = served(&host).await;

    let refused = client
        .call(method::PERMISSION_RESPOND, selecting("allow"))
        .await;

    let error = &refused["error"];
    assert_eq!(error["code"], error_code::INVALID_PARAMS, "{refused:#}");
    assert!(error.to_string().contains("not now"), "{refused:#}");
    let opened = client.open(SESSION).await;
    assert_eq!(opened["pendingPermissions"][0]["permissionId"], PERMISSION);
}

#[tokio::test]
async fn a_second_answer_is_told_what_the_first_resolved() {
    let host = host_with_chat(chat_state(&json!([]), &asking())).confirming();
    let mut client = served(&host).await;
    client
        .result(method::PERMISSION_RESPOND, selecting("deny"))
        .await;

    let refused = client
        .call(method::PERMISSION_RESPOND, selecting("allow"))
        .await;

    let error = &refused["error"];
    assert_eq!(error["code"], error_code::UNKNOWN_PERMISSION, "{refused:#}");
    assert_eq!(error["data"]["outcome"]["optionId"], "deny", "{refused:#}");
}

#[tokio::test]
async fn a_rejected_option_is_not_taken_for_the_one_a_later_confirmation_omits() {
    let host = host_with_chat(chat_state(&json!([]), &two_approvals()))
        .rejecting("chat/toolCallConfirmed", "not now");
    let hub = hub(&host).await;
    open(&hub).await;
    let mut events = hub.events();
    Backend::respond_permission(
        hub.as_ref(),
        RespondPermissionRequest {
            permission_id: PERMISSION.to_string(),
            outcome: uniji_server::permission::selected("always"),
        },
    )
    .await
    .expect_err("rejected");

    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": 100, "action": {
            "type": "chat/toolCallConfirmed", "turnId": "t1", "toolCallId": "c1",
            "approved": true, "confirmed": "user-action"
        } }),
    )
    .await;

    assert_eq!(
        resolution(&mut events).await["outcome"]["outcome"],
        "cancelled"
    );
}
