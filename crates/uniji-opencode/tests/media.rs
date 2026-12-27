//! Files in a prompt, and media in a transcript, against the fake server.

use std::time::Duration;

use insta::assert_json_snapshot;
use serde_json::{Value, json};
use uniji_opencode::Hub;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::envelope::error_code;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::prompt::{ContentBlock, ImageContent, PromptRequest, ResourceLink};
use uniji_server::backend::Withdrawal;

use crate::common::{SESSION, connected, followed, opened, snapshots, streaming, until};

const PNG: &str = "iVBORw0K";
const TWENTY_ONE_MIB: usize = 21 * 1024 * 1024;

fn links_of(bodies: impl Iterator<Item = EntryBody>) -> Vec<Value> {
    fn collect(value: &Value, found: &mut Vec<Value>) {
        match value {
            Value::Object(fields) => {
                if fields.get("type") == Some(&json!("resource_link")) {
                    found.push(value.clone());
                }
                fields.values().for_each(|inner| collect(inner, found));
            }
            Value::Array(items) => items.iter().for_each(|inner| collect(inner, found)),
            _ => {}
        }
    }
    let mut found = Vec::new();
    for body in bodies {
        collect(&serde_json::to_value(body).expect("an entry"), &mut found);
    }
    found
}

async fn links(hub: &Hub) -> Vec<Value> {
    links_of(
        opened(hub, SESSION)
            .await
            .transcript
            .into_iter()
            .map(|entry| entry.body),
    )
}

async fn fetch(hub: &Hub, uri: &str) -> uniji_server::backend::Reply {
    hub.fetch(&FetchFileRequest {
        agent: None,
        uri: uri.into(),
        session_id: None,
        preview: None,
    })
    .await
}

fn prompt_with(blocks: Vec<ContentBlock>) -> PromptRequest {
    PromptRequest::new(SESSION, blocks)
}

fn image(mime_type: &str, data: impl Into<String>) -> ContentBlock {
    ContentBlock::Image(ImageContent::new(data.into(), mime_type))
}

async fn until_links(hub: &Hub, count: usize) -> Vec<Value> {
    for _ in 0..200 {
        let held = links(hub).await;
        if held.len() == count {
            return held;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {count} link(s)");
}

fn blob_of(fetched: &Value) -> (&str, &str) {
    (
        fetched["blob"].as_str().expect("a blob"),
        fetched["mimeType"].as_str().expect("a type"),
    )
}

#[tokio::test]
async fn an_image_block_reaches_opencode_as_a_data_uri_file() {
    let (fake, hub) = followed().await;

    hub.prompt(
        prompt_with(vec![
            ContentBlock::from("look".to_string()),
            image("image/png", PNG),
        ]),
        Withdrawal::never(),
    )
    .await
    .expect("accepted");

    let _snapshots = snapshots().bind_to_scope();
    assert_json_snapshot!(fake.prompts());
    let shown = links(&hub).await;
    assert_eq!(shown.len(), 1);
    let fetched = fetch(&hub, shown[0]["uri"].as_str().expect("a uri"))
        .await
        .expect("fetched");
    assert_eq!(blob_of(&fetched), (PNG, "image/png"));
}

#[tokio::test]
async fn an_upload_is_inlined_by_the_prompt_naming_it_and_not_twice() {
    let (fake, hub) = followed().await;
    let link = hub
        .upload(UploadFileRequest {
            session_id: SESSION.into(),
            name: "notes.txt".into(),
            mime_type: "text/plain".into(),
            data: "aGkh".into(),
        })
        .expect("held");
    assert_eq!(link["type"], "resource_link");
    let block: ContentBlock = serde_json::from_value(link.clone()).expect("a block");

    hub.prompt(prompt_with(vec![block.clone()]), Withdrawal::never())
        .await
        .expect("accepted");

    let _snapshots = snapshots().bind_to_scope();
    assert_json_snapshot!(fake.prompts());
    let again = hub
        .prompt(prompt_with(vec![block]), Withdrawal::never())
        .await
        .expect_err("already sent");
    assert_eq!(again.reason(), Some("uploadGone"));
    assert_eq!(fake.prompts().len(), 1);
    let fetched = fetch(&hub, link["uri"].as_str().expect("a uri"))
        .await
        .expect("still held");
    assert_eq!(blob_of(&fetched), ("aGkh", "text/plain"));
}

#[tokio::test]
async fn a_file_over_twenty_mib_is_refused_before_anything_is_sent() {
    let (fake, hub) = followed().await;
    let big = "A".repeat(TWENTY_ONE_MIB / 3 * 4);

    let refused = hub
        .prompt(
            prompt_with(vec![image("image/png", big.clone())]),
            Withdrawal::never(),
        )
        .await
        .expect_err("too large");
    assert_eq!(refused.reason(), Some("tooLarge"));
    assert_eq!(fake.prompts().len(), 0);

    let refused = hub
        .upload(UploadFileRequest {
            session_id: SESSION.into(),
            name: "big.bin".into(),
            mime_type: "application/octet-stream".into(),
            data: big,
        })
        .expect_err("too large");
    assert_eq!(refused.reason(), Some("tooLarge"));

    let refused = hub
        .upload(UploadFileRequest {
            session_id: SESSION.into(),
            name: "a.html".into(),
            mime_type: "text/html\r\nx-served: yes".into(),
            data: data_encoding::BASE64.encode(b"<p>"),
        })
        .expect_err("not a type/subtype");
    assert_eq!(refused.code, error_code::INVALID_PARAMS);
}

#[tokio::test]
async fn an_unknown_upload_is_not_found_and_a_foreign_uri_is_refused() {
    let (_fake, hub) = followed().await;

    let missing = fetch(&hub, "uniji://upload/never-held")
        .await
        .expect_err("not held");
    assert_eq!(missing.code, error_code::RESOURCE_NOT_FOUND);
    let foreign = fetch(&hub, "https://example.com/a.png")
        .await
        .expect_err("not issued");
    assert_eq!(foreign.code, error_code::INVALID_PARAMS);
}

#[tokio::test]
async fn a_stored_messages_files_show_once_and_fetch() {
    let (fake, hub) = connected().await;
    hub.set_reconnect_delay(Duration::from_millis(20));
    fake.set_messages(
        SESSION,
        vec![json!({
            "id": "msg_1", "type": "user", "text": "this one", "time": {"created": 1},
            "files": [{"data": PNG, "mime": "image/png", "name": "a.png", "source": {"type": "inline"}}],
        })],
    );

    opened(&hub, SESSION).await;
    let shown = until_links(&hub, 1).await;
    assert_eq!(shown[0]["name"], "a.png");
    let fetched = fetch(&hub, shown[0]["uri"].as_str().expect("a uri"))
        .await
        .expect("fetched");
    assert_eq!(blob_of(&fetched), (PNG, "image/png"));

    streaming(&fake).await;
    let read = fake.message_reads();
    fake.drop_event_streams();
    until(
        "the event stream reopened and the messages were read again",
        || fake.event_streams() == 2 && fake.message_reads() > read,
    )
    .await;
    let reread = links(&hub).await;
    assert_eq!(reread, shown);
}

#[tokio::test]
async fn a_files_a_tool_returns_show_as_links_that_fetch() {
    let (fake, hub) = followed().await;
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    let call = json!({"sessionID": SESSION, "assistantMessageID": "msg_a", "id": "call_1"});
    let mut input = call.clone();
    input["name"] = json!("read");
    fake.emit("session.tool.input.started", input);
    let mut done = call;
    done["content"] = json!([
        {"type": "file", "uri": format!("data:image/png;base64,{PNG}"),
         "mime": "image/png", "name": "shot.png"}
    ]);
    fake.emit("session.tool.success", done);

    let shown = until_links(&hub, 1).await;
    assert_eq!(shown[0]["name"], "shot.png");
    let fetched = fetch(&hub, shown[0]["uri"].as_str().expect("a uri"))
        .await
        .expect("fetched");
    assert_eq!(blob_of(&fetched), (PNG, "image/png"));
}

#[tokio::test]
async fn files_another_client_sent_show_as_links() {
    let (fake, hub) = followed().await;
    fake.emit(
        "session.inbox.enqueued",
        json!({"sessionID": SESSION, "inboxID": "msg_tui",
               "item": {"type": "user", "delivery": "steer", "payload": {
                   "text": "from the TUI",
                   "files": [{"data": PNG, "mime": "image/png", "name": "t.png", "source": {"type": "inline"}}],
               }}}),
    );

    let shown = until_links(&hub, 1).await;
    assert_eq!(shown[0]["name"], "t.png");
}

#[tokio::test]
async fn a_foreign_link_reaches_opencode_as_a_line_and_an_upload_does_not() {
    let (fake, hub) = followed().await;
    let upload = hub
        .upload(UploadFileRequest {
            session_id: SESSION.into(),
            name: "notes.txt".into(),
            mime_type: "text/plain".into(),
            data: "aGkh".into(),
        })
        .expect("held");

    hub.prompt(
        prompt_with(vec![
            ContentBlock::from("look".to_string()),
            ContentBlock::ResourceLink(ResourceLink::new("spec", "https://example.com/spec")),
            serde_json::from_value(upload).expect("a block"),
        ]),
        Withdrawal::never(),
    )
    .await
    .expect("accepted");

    assert_eq!(
        fake.prompts()[0].1["text"],
        "look\n\nspec: https://example.com/spec"
    );
    let shown: Vec<String> = opened(&hub, SESSION)
        .await
        .transcript
        .iter()
        .filter_map(|entry| entry.body.text())
        .collect();
    assert_eq!(shown, ["look"]);
}
