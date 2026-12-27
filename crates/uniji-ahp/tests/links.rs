//! A turn's agent messages link the files they name once it ends, through the host's reads.

use std::time::Duration;

use serde_json::{Value, json};
use uniji_protocol::file::FetchFileRequest;
use uniji_server::backend::Backend;

use crate::common::{
    CHAT, SESSION, chat_state, hub, message, open, open_id, said, session_state, summary,
};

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

async fn an_image_linked_in_a_chat_beside_the_main_one_fetches_in_it(kind: &str) {
    const BESIDE: &str = "ahp-chat:/s/beside";
    let origin = json!({ "kind": kind, "chat": CHAT, "turnId": "t0" });
    let chat = json!({
        "resource": BESIDE, "title": "Aside", "status": 1,
        "modifiedAt": "2026-12-11T10:00:00Z", "origin": origin,
    });
    let running = json!({
        "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Where?"),
        "responseParts": [{ "kind": "markdown", "id": "m1", "content": "[the shot](shot.png)" }],
    });
    let mut beside = chat.clone();
    beside["turns"] = json!([]);
    beside["activeTurn"] = running;
    let mut session = session_state();
    session["workingDirectories"] = json!(["file:///home/u/work"]);
    session["chats"]
        .as_array_mut()
        .expect("a catalog")
        .push(chat);
    let host = uniji_ahp::testing::FakeHost::speaking("1.1.0")
        .with_default_directory("file:///home/u")
        .with_session_pages(vec![vec![summary(SESSION, "Work", "2026-12-11T10:00:00Z")]])
        .with_snapshot(SESSION, session)
        .with_snapshot(CHAT, chat_state(&json!([]), &json!(null)))
        .with_snapshot(BESIDE, beside)
        .with_binary_file("file:///home/u/work/shot.png", PNG);
    let hub = hub(&host).await;
    open(&hub).await;
    open_id(&hub, BESIDE).await;
    host.push(
        "action",
        json!({ "channel": BESIDE, "serverSeq": 1, "action": { "type": "chat/turnComplete", "turnId": "t1", "duration": 5 } }),
    )
    .await;
    let mut linked = Vec::new();
    for _ in 0..50 {
        linked = links(&open_id(&hub, BESIDE).await);
        if !linked.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(linked.len(), 1, "{linked:#?}");

    let fetched = Backend::fetch(
        hub.as_ref(),
        FetchFileRequest {
            agent: None,
            uri: linked[0]["uri"].as_str().expect("a uri").to_string(),
            preview: None,
            session_id: Some(BESIDE.to_string()),
        },
    )
    .await
    .expect("fetched");

    assert_eq!(fetched["blob"], PNG);
}

#[tokio::test]
async fn an_image_linked_in_a_fork_fetches_in_it() {
    an_image_linked_in_a_chat_beside_the_main_one_fetches_in_it("fork").await;
}

#[tokio::test]
async fn an_image_linked_in_a_side_chat_fetches_in_it() {
    an_image_linked_in_a_chat_beside_the_main_one_fetches_in_it("sideChat").await;
}

#[tokio::test]
async fn a_file_outside_the_root_or_absent_is_not_linked() {
    let host = host("See `/etc/hosts` and `missing.md`.");
    let hub = hub(&host).await;

    assert_eq!(links(&ended(&host, &hub).await), Vec::<Value>::new());
}

#[tokio::test]
async fn a_file_a_turn_names_twice_is_asked_for_once() {
    let host = host("Read `notes.md`, then `notes.md:1` and `/home/u/work/notes.md`.");
    let hub = hub(&host).await;

    let linked = links(&ended(&host, &hub).await);

    assert_eq!(linked.len(), 3, "{linked:#?}");
    let reads = host.requests("resourceRead");
    assert_eq!(reads.len(), 1, "{reads:#?}");
}

#[tokio::test]
async fn a_rewind_keeps_the_links_of_the_turns_before_its_prompt() {
    let host = host("Read `notes.md` first.").confirming();
    let hub = hub(&host).await;
    let linked = links(&ended(&host, &hub).await);
    assert_eq!(linked.len(), 1, "{linked:#?}");
    for (seq, action) in [
        json!({
            "type": "chat/turnStarted", "turnId": "t2", "startedAt": "2026-12-11T10:01:00Z",
            "message": message("And then?"),
        }),
        json!({ "type": "chat/turnComplete", "turnId": "t2", "duration": 5 }),
    ]
    .into_iter()
    .enumerate()
    {
        host.push(
            "action",
            json!({ "channel": CHAT, "serverSeq": seq + 2, "action": action }),
        )
        .await;
    }
    let mut prompts = Vec::new();
    for _ in 0..50 {
        let opened = open(&hub).await;
        prompts = opened["transcript"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| entry["body"]["messageId"].as_str())
            .filter(|_| opened["state"] == "idle")
            .map(String::from)
            .collect();
        if said(&opened, "user_message").len() == 2 && opened["state"] == "idle" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let second = prompts.last().expect("a second prompt");

    let request = json!({ "sessionId": SESSION, "messageId": second, "mode": "conversation" });
    Backend::rewind(
        hub.as_ref(),
        serde_json::from_value(request).expect("a rewind"),
    )
    .await
    .expect("rewound");

    let rewound = open(&hub).await;
    assert_eq!(said(&rewound, "user_message"), ["Where?"]);
    assert_eq!(links(&rewound), linked);
}
