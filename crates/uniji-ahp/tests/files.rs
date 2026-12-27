//! An upload rides a prompt as an attachment, and a message's attachments show as links a client
//! fetches.

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_ahp::Hub;
use uniji_ahp::testing::FakeHost;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::prompt::PromptRequest;
use uniji_server::backend::{Backend, Withdrawal};

use crate::common::{CHAT, SESSION, chat_state, host_with_chat, hub, message, open, opened};

const PNG: &str = "iVBORw0KGgo=";

async fn upload(hub: &Hub) -> Value {
    Backend::upload(
        hub,
        UploadFileRequest {
            session_id: SESSION.to_string(),
            name: "shot.png".to_string(),
            mime_type: "image/png".to_string(),
            data: PNG.to_string(),
        },
    )
    .await
    .expect("uploaded")
}

async fn fetch(hub: &Hub, uri: &str) -> Value {
    Backend::fetch(
        hub,
        FetchFileRequest {
            agent: None,
            uri: uri.to_string(),
            preview: None,
            session_id: Some(SESSION.to_string()),
        },
    )
    .await
    .expect("fetched")
}

fn prompt(blocks: &Value) -> PromptRequest {
    serde_json::from_value(json!({ "sessionId": SESSION, "prompt": blocks })).expect("a prompt")
}

/// The `resource_link` blocks of every user message in an open's transcript.
fn user_links(opened: &Value) -> Vec<Value> {
    opened["transcript"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|entry| &entry["body"])
        .filter(|body| body["sessionUpdate"] == "user_message")
        .flat_map(|body| body["content"].as_array().cloned().unwrap_or_default())
        .filter(|block| block["type"] == "resource_link")
        .collect()
}

async fn prompted(hub: &Arc<Hub>, host: &FakeHost, blocks: Value) -> Value {
    let prompting = {
        let hub = Arc::clone(hub);
        let request = prompt(&blocks);
        tokio::spawn(async move {
            Backend::prompt(hub.as_ref(), request, None, Withdrawal::never()).await
        })
    };
    let started = host
        .dispatched("chat/turnStarted")
        .await
        .expect("a turn started");
    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": 1, "action": started["action"] }),
    )
    .await;
    prompting.await.expect("joined").expect("answered");
    started["action"]["message"].clone()
}

#[tokio::test]
async fn an_upload_is_answered_with_a_link_that_fetches_its_bytes() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null));
    let hub = opened(&host).await;

    let link = upload(&hub).await;
    assert_eq!(link["type"], "resource_link");
    assert_eq!(link["name"], "shot.png");

    let fetched = fetch(&hub, link["uri"].as_str().expect("a uri")).await;
    assert_eq!(fetched["blob"], PNG);
    assert_eq!(fetched["mimeType"], "image/png");
}

#[tokio::test]
async fn a_prompt_carries_its_upload_as_an_embedded_attachment() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null));
    let hub = opened(&host).await;
    let link = upload(&hub).await;

    let message = prompted(
        &hub,
        &host,
        json!([{ "type": "text", "text": "Look" }, link.clone()]),
    )
    .await;

    assert_eq!(message["text"], "Look");
    let attachment = &message["attachments"][0];
    assert_eq!(attachment["type"], "embeddedResource");
    assert_eq!(attachment["label"], "shot.png");
    assert_eq!(attachment["contentType"], "image/png");
    assert_eq!(attachment["displayKind"], "image");
    assert_eq!(attachment["data"], PNG);
    let links = user_links(&open(&hub).await);
    assert_eq!(links.len(), 1, "{links:#?}");
    assert_eq!(links[0]["uri"], link["uri"]);
}

#[tokio::test]
async fn an_upload_is_carried_once() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null));
    let hub = opened(&host).await;
    let link = upload(&hub).await;
    prompted(&hub, &host, json!([link.clone()])).await;

    let again = Backend::prompt(
        hub.as_ref(),
        prompt(&json!([link])),
        None,
        Withdrawal::never(),
    )
    .await;

    assert!(again.is_err(), "{again:?}");
}

#[tokio::test]
async fn an_image_in_a_prompt_rides_as_an_attachment_and_shows_as_a_link() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null));
    let hub = opened(&host).await;

    let message = prompted(
        &hub,
        &host,
        json!([{ "type": "image", "mimeType": "image/png", "data": PNG }]),
    )
    .await;

    assert_eq!(message["attachments"][0]["data"], PNG);
    assert_eq!(message["attachments"][0]["displayKind"], "image");
    let links = user_links(&open(&hub).await);
    let uri = links[0]["uri"].as_str().expect("a link");
    assert_eq!(fetch(&hub, uri).await["blob"], PNG);
}

#[tokio::test]
async fn an_attachment_sent_from_elsewhere_shows_as_a_link_that_fetches() {
    let mut sent = message("See this");
    sent["attachments"] = json!([{
        "type": "embeddedResource", "label": "notes.txt", "contentType": "text/plain",
        "data": "aGVsbG8=",
    }]);
    let turns = json!([{
        "id": "t1", "message": sent, "responseParts": [], "state": "complete",
    }]);
    let host = host_with_chat(chat_state(&turns, &Value::Null));
    let hub = hub(&host).await;

    let links = user_links(&open(&hub).await);

    assert_eq!(links.len(), 1, "{links:#?}");
    assert_eq!(links[0]["name"], "notes.txt");
    let fetched = fetch(&hub, links[0]["uri"].as_str().expect("a uri")).await;
    assert_eq!(fetched["blob"], "aGVsbG8=");
    assert_eq!(fetched["mimeType"], "text/plain");
}

#[tokio::test]
async fn a_foreign_link_joins_the_message_and_an_upload_does_not() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null));
    let hub = opened(&host).await;
    let link = upload(&hub).await;

    let message = prompted(
        &hub,
        &host,
        json!([
            { "type": "text", "text": "Look" },
            { "type": "resource_link", "name": "spec", "uri": "https://example.com/spec" },
            link,
        ]),
    )
    .await;

    assert_eq!(message["text"], "Look\n\nspec: https://example.com/spec");
}
