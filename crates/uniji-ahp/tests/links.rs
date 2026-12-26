//! A turn's agent messages link the files they name once it ends, through the host's reads.

use std::time::Duration;

use serde_json::{Value, json};
use uniji_protocol::file::FetchFileRequest;
use uniji_server::backend::Backend;

use crate::common::{CHAT, SESSION, chat_state, hub, message, open, session_state, summary};

const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==";

fn host(said: &str) -> uniji_ahp::testing::FakeHost {
    let mut session = session_state();
    session["workingDirectories"] = json!(["file:///home/u/work"]);
    let running = json!({
        "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Where?"),
        "responseParts": [{ "kind": "markdown", "id": "m1", "content": said }],
    });
    uniji_ahp::testing::FakeHost::speaking("1.1.0")
        .with_default_directory("file:///home/u")
        .with_session_pages(vec![vec![summary(SESSION, "Work", "2026-12-11T10:00:00Z")]])
        .with_snapshot(SESSION, session)
        .with_snapshot(CHAT, chat_state(&json!([]), &running))
        .with_file("file:///home/u/work/notes.md", "# Notes")
        .with_binary_file("file:///home/u/work/shot.png", PNG)
}

async fn ended(host: &uniji_ahp::testing::FakeHost, hub: &uniji_ahp::Hub) -> Value {
    open(hub).await;
    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": 1, "action": { "type": "chat/turnComplete", "turnId": "t1", "duration": 5 } }),
    )
    .await;
    for _ in 0..50 {
        let opened = open(hub).await;
        if opened["state"] == "idle" {
            return opened;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the turn never ended");
}

fn links(opened: &Value) -> Vec<Value> {
    opened["transcript"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entry| entry["body"]["sessionUpdate"] == "agent_message")
        .flat_map(|entry| {
            entry["body"]["_meta"]["sh.uniji/message"]["links"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .collect()
}

#[tokio::test]
async fn an_ended_turns_message_links_a_text_file_it_names_to_the_reader() {
    let host = host("Read `notes.md` first.");
    let hub = hub(&host).await;

    let linked = links(&ended(&host, &hub).await);

    assert_eq!(linked.len(), 1, "{linked:#?}");
    assert_eq!(linked[0]["uri"], "uniji://file/home/u/work/notes.md");
}

#[tokio::test]
async fn a_file_url_it_links_to_is_resolved_on_the_url() {
    let url = "file:///home/u/work/notes.md";
    let host = host(&format!("See [the notes]({url})."));
    let hub = hub(&host).await;

    let linked = links(&ended(&host, &hub).await);

    assert_eq!(linked.len(), 1, "{linked:#?}");
    assert_eq!(linked[0]["uri"], "uniji://file/home/u/work/notes.md");
    let start = "See [the notes](".len();
    assert_eq!(linked[0]["start"], start);
    assert_eq!(linked[0]["end"], start + url.len());
}

#[tokio::test]
async fn an_image_it_names_links_as_media_that_fetches_in_its_session() {
    let host = host("Here is [the shot](shot.png).");
    let hub = hub(&host).await;

    let linked = links(&ended(&host, &hub).await);

    assert_eq!(linked.len(), 1, "{linked:#?}");
    let uri = linked[0]["uri"].as_str().expect("a uri");
    assert!(uri.starts_with("uniji://media/"), "{uri}");
    let fetched = Backend::fetch(
        hub.as_ref(),
        FetchFileRequest {
            agent: None,
            uri: uri.to_string(),
            preview: None,
            session_id: Some(SESSION.to_string()),
        },
    )
    .await
    .expect("fetched");
    assert_eq!(fetched["blob"], PNG);
    assert_eq!(fetched["mimeType"], "image/png");
}

#[tokio::test]
async fn a_file_outside_the_root_or_absent_is_not_linked() {
    let host = host("See `/etc/hosts` and `missing.md`.");
    let hub = hub(&host).await;

    assert_eq!(links(&ended(&host, &hub).await), Vec::<Value>::new());
}
