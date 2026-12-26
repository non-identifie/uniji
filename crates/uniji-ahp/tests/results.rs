//! What a call's result and a turn's response parts carry beyond text: edits, content the host
//! holds by reference, embedded and linked resources, and notifications.

use serde_json::{Value, json};
use uniji_ahp::testing::FakeHost;

use crate::common::{CHAT, chat_state, host_with_chat, hub, message, open, said};

const PNG: &str = "iVBORw0KGgo=";

fn turn(parts: &Value) -> Value {
    json!([{
        "id": "t1", "message": message("Go"), "state": "complete", "responseParts": parts
    }])
}

fn completed(content: &Value) -> Value {
    json!({ "kind": "toolCall", "toolCall": {
        "status": "completed", "toolCallId": "c1", "toolName": "edit",
        "displayName": "Edit", "invocationMessage": "Editing", "pastTenseMessage": "Edited",
        "success": true, "confirmed": "not-needed", "content": content
    } })
}

fn side(uri: &str, content: &str) -> Value {
    json!({ "uri": uri, "content": { "uri": content } })
}

fn call_of(opened: &Value) -> Value {
    opened["transcript"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|entry| &entry["body"])
        .find(|body| body["sessionUpdate"] == "tool_call_update")
        .unwrap_or_else(|| panic!("no call in {opened:#}"))
        .clone()
}

#[tokio::test]
async fn an_edit_reads_as_a_diff_of_the_text_the_host_holds_on_each_side() {
    let edit = json!({
        "type": "fileEdit",
        "before": side("file:///w/a.txt", "ahp-chat:/s/main/edit/c1/before"),
        "after": side("file:///w/a.txt", "ahp-chat:/s/main/edit/c1/after"),
    });
    let host = host_with_chat(chat_state(
        &turn(&json!([completed(&json!([edit]))])),
        &Value::Null,
    ))
    .with_file("ahp-chat:/s/main/edit/c1/before", "one\ntwo\n")
    .with_file("ahp-chat:/s/main/edit/c1/after", "one\n2\n");

    let opened = open(hub(&host).await.as_ref()).await;

    let content = &call_of(&opened)["content"];
    assert_eq!(content[0]["type"], "diff", "{opened:#}");
    assert_eq!(content[0]["changes"][0]["path"], "/w/a.txt", "{opened:#}");
    assert_eq!(
        content[0]["changes"][0]["operation"], "modify",
        "{opened:#}"
    );
    let patch = content[0]["patch"]["text"].as_str().expect("a patch");
    assert!(patch.contains("-two\n+2\n"), "{patch}");
    let reads = host.requests("resourceRead");
    assert!(
        reads.iter().all(|read| read["channel"] == CHAT),
        "{reads:#?}"
    );
}

#[tokio::test]
async fn a_created_file_has_no_text_before_and_an_edit_the_host_does_not_serve_is_left_out() {
    let created = json!({
        "type": "fileEdit",
        "after": side("file:///w/new.txt", "ahp-chat:/s/main/edit/c1/new"),
    });
    let unserved = json!({
        "type": "fileEdit",
        "before": side("file:///w/b.txt", "ahp-chat:/s/main/edit/c1/gone"),
        "after": side("file:///w/b.txt", "ahp-chat:/s/main/edit/c1/gone-too"),
    });
    let host = host_with_chat(chat_state(
        &turn(&json!([completed(&json!([created, unserved]))])),
        &Value::Null,
    ))
    .with_file("ahp-chat:/s/main/edit/c1/new", "hello\n");

    let opened = open(hub(&host).await.as_ref()).await;

    let content = call_of(&opened)["content"].clone();
    assert_eq!(content.as_array().map(Vec::len), Some(1), "{opened:#}");
    assert_eq!(content[0]["type"], "diff", "{opened:#}");
    assert_eq!(content[0]["changes"][0]["path"], "/w/new.txt", "{opened:#}");
    assert_eq!(content[0]["changes"][0]["operation"], "add", "{opened:#}");
    let patch = content[0]["patch"]["text"].as_str().expect("a patch");
    assert!(patch.contains("+hello"), "{patch}");
}

#[tokio::test]
async fn a_deleted_file_reads_as_a_diff_removing_every_line() {
    let deleted = json!({
        "type": "fileEdit",
        "before": side("file:///w/old.txt", "ahp-chat:/s/main/edit/c1/old"),
    });
    let host = host_with_chat(chat_state(
        &turn(&json!([completed(&json!([deleted]))])),
        &Value::Null,
    ))
    .with_file("ahp-chat:/s/main/edit/c1/old", "bye\n");

    let opened = open(hub(&host).await.as_ref()).await;

    let content = &call_of(&opened)["content"];
    assert_eq!(content[0]["changes"][0]["path"], "/w/old.txt", "{opened:#}");
    let patch = content[0]["patch"]["text"].as_str().expect("a patch");
    assert!(patch.contains("-bye"), "{patch}");
}

#[tokio::test]
async fn an_embedded_result_is_held_as_an_upload_and_a_resource_result_links_its_address() {
    let embedded = json!({ "type": "embeddedResource", "data": PNG, "contentType": "image/png" });
    let resource = json!({
        "type": "resource", "uri": "https://example.test/report.pdf",
        "contentType": "application/pdf", "sizeHint": 2048
    });
    let host = host_with_chat(chat_state(
        &turn(&json!([completed(&json!([embedded, resource]))])),
        &Value::Null,
    ));

    let opened = open(hub(&host).await.as_ref()).await;

    let content = &call_of(&opened)["content"];
    let upload = &content[0]["content"];
    assert_eq!(upload["type"], "resource_link", "{opened:#}");
    assert_eq!(upload["mimeType"], "image/png", "{opened:#}");
    assert!(
        upload["uri"]
            .as_str()
            .is_some_and(|uri| uri.contains("upload")),
        "{opened:#}"
    );
    let link = &content[1]["content"];
    assert_eq!(link["type"], "resource_link", "{opened:#}");
    assert_eq!(link["uri"], "https://example.test/report.pdf", "{opened:#}");
    assert_eq!(link["name"], "report.pdf", "{opened:#}");
    assert_eq!(link["mimeType"], "application/pdf", "{opened:#}");
}

#[tokio::test]
async fn a_content_reference_part_folds_as_the_agent_message_it_holds() {
    let parts = json!([
        { "kind": "markdown", "id": "m1", "content": "Before. " },
        { "kind": "contentRef", "uri": "ahp-chat:/s/main/content/m2", "contentType": "text/markdown" },
    ]);
    let host = host_with_chat(chat_state(&turn(&parts), &Value::Null))
        .with_file("ahp-chat:/s/main/content/m2", "Held by reference.");

    let opened = open(hub(&host).await.as_ref()).await;

    assert_eq!(
        said(&opened, "agent_message").concat(),
        "Before. Held by reference.",
        "{opened:#}"
    );
    let reads = host.requests("resourceRead");
    assert_eq!(reads.len(), 1, "{reads:#?}");
    assert_eq!(reads[0]["channel"], CHAT, "{reads:#?}");
}

#[tokio::test]
async fn a_system_notification_reaches_the_transcript_as_its_own_paragraph() {
    let parts = json!([
        { "kind": "systemNotification", "content": "Background task finished" },
        { "kind": "systemNotification", "content": { "markdown": "Task `y` was cancelled" } },
    ]);
    let host = host_with_chat(chat_state(&turn(&parts), &Value::Null));

    let opened = open(hub(&host).await.as_ref()).await;

    let said = said(&opened, "agent_message").concat();
    assert_eq!(
        said.split("\n\n")
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>(),
        ["Background task finished", "Task `y` was cancelled"],
        "{opened:#}"
    );
}

#[tokio::test]
async fn an_input_the_host_holds_by_reference_is_read_as_the_calls_raw_input() {
    let call = json!({ "kind": "toolCall", "toolCall": {
        "status": "completed", "toolCallId": "c1", "toolName": "write",
        "displayName": "Write", "invocationMessage": "Writing", "pastTenseMessage": "Wrote",
        "success": true, "confirmed": "not-needed",
        "toolInput": { "uri": "ahp-chat:/s/main/input/c1" }
    } });
    let host = host_with_chat(chat_state(&turn(&json!([call])), &Value::Null))
        .with_file("ahp-chat:/s/main/input/c1", "{\"path\": \"a.txt\"}");

    let opened = open(hub(&host).await.as_ref()).await;

    assert_eq!(
        call_of(&opened)["rawInput"],
        json!({ "path": "a.txt" }),
        "{opened:#}"
    );
}

const REFERENCE: &str = "ahp-chat:/s/main/content/m2";

fn around_a_reference() -> Value {
    turn(&json!([
        { "kind": "markdown", "id": "m1", "content": "Before." },
        { "kind": "contentRef", "uri": REFERENCE, "contentType": "text/markdown" },
        { "kind": "markdown", "id": "m3", "content": "After." },
    ]))
}

/// Moves the chat's state `times`, then waits until the last move is heard.
async fn moved(host: &FakeHost, hub: &uniji_ahp::Hub, times: u64) {
    for seq in 1..=times {
        host.push(
            "action",
            json!({ "channel": CHAT, "serverSeq": seq,
                    "action": { "type": "chat/activityChanged", "activity": "typing" } }),
        )
        .await;
    }
    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": times + 1, "action": {
            "type": "chat/turnStarted", "turnId": "t2", "startedAt": "2026-12-11T10:00:00Z",
            "message": message("Next"),
        } }),
    )
    .await;
    for _ in 0..200 {
        if said(&open(hub).await, "user_message").len() == 2 {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the chat never moved");
}

#[tokio::test]
async fn a_referenced_message_whose_read_fails_is_read_again_in_its_place() {
    let host = host_with_chat(chat_state(&around_a_reference(), &Value::Null))
        .with_file(REFERENCE, "Held by reference.")
        .failing_read(REFERENCE, -32603);
    let hub = hub(&host).await;
    assert_eq!(
        said(&open(&hub).await, "agent_message"),
        [
            "Before.",
            "[This message could not be read from the host.]",
            "After."
        ]
    );

    moved(&host, &hub, 0).await;

    assert_eq!(host.requests("resourceRead").len(), 2);
    assert_eq!(
        said(&open(&hub).await, "agent_message"),
        ["Before.", "Held by reference.", "After."]
    );
}

#[tokio::test]
async fn a_referenced_message_the_host_never_serves_is_read_three_times() {
    let host = host_with_chat(chat_state(&around_a_reference(), &Value::Null));
    let hub = hub(&host).await;
    open(&hub).await;

    moved(&host, &hub, 4).await;

    assert_eq!(host.requests("resourceRead").len(), 3);
}

#[tokio::test]
async fn a_read_a_lost_connection_cut_off_does_not_count_towards_the_three() {
    // The code the SDK gives a request its closed connection never sent an answer to.
    let lost = -32000;
    let host = host_with_chat(chat_state(&around_a_reference(), &Value::Null))
        .with_file(REFERENCE, "Held by reference.")
        .failing_read(REFERENCE, lost)
        .failing_read(REFERENCE, lost)
        .failing_read(REFERENCE, lost);
    let hub = hub(&host).await;
    open(&hub).await;

    moved(&host, &hub, 2).await;

    assert_eq!(
        said(&open(&hub).await, "agent_message"),
        ["Before.", "Held by reference.", "After."]
    );
}
