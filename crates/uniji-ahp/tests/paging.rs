//! A chat the host keeps in windows opens with every older window loaded, and pages from there.

use serde_json::{Value, json};
use uniji_protocol::session::PageRequest;
use uniji_server::backend::Backend;
use uniji_server::snapshot::SnapshotHold;

use crate::common::{CHAT, SESSION, host_with_chat, hub, message, open, said, try_open};

fn turn(id: &str, text: &str) -> Value {
    json!({ "id": id, "message": message(text), "responseParts": [], "state": "complete" })
}

fn windowed() -> uniji_ahp::testing::FakeHost {
    let mut chat = crate::common::chat_state(&json!([turn("t3", "Third")]), &Value::Null);
    chat["turnsNextCursor"] = json!("c2");
    host_with_chat(chat)
        .with_older_turns(CHAT, "c2", &json!([turn("t2", "Second")]), Some("c1"))
        .with_older_turns(CHAT, "c1", &json!([turn("t1", "First")]), None)
}

#[tokio::test]
async fn a_windowed_chat_opens_with_its_older_turns_loaded() {
    let host = windowed();
    let hub = hub(&host).await;

    let opened = open(&hub).await;

    assert_eq!(said(&opened, "user_message"), ["First", "Second", "Third"]);
}

#[tokio::test]
async fn a_page_before_the_oldest_entry_shown_answers_the_ones_ahead_of_it() {
    let host = windowed();
    let hub = hub(&host).await;
    let opened = try_open(&hub, SESSION, Some(2)).await.expect("opened");
    assert!(opened["earlier"].as_u64().unwrap_or(0) > 0, "{opened:#}");
    let oldest = opened["transcript"][0]["id"].clone();

    let page = Backend::page(
        hub.as_ref(),
        serde_json::from_value::<PageRequest>(
            json!({ "sessionId": SESSION, "before": oldest, "limit": 10 }),
        )
        .expect("a page request"),
        &SnapshotHold::none(),
    )
    .await
    .expect("paged");

    assert_eq!(said(&page, "user_message"), ["First", "Second"]);
    assert_eq!(page["earlier"].as_u64().unwrap_or(0), 0, "{page:#}");
}
