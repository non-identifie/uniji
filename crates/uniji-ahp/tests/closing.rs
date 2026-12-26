//! A closed session stops being followed: its channel and its chats' are unsubscribed, unless
//! another open session still names a chat.

use std::time::Duration;

use serde_json::{Value, json};
use uniji_ahp::Hub;
use uniji_ahp::testing::FakeHost;
use uniji_protocol::session::CloseSessionRequest;
use uniji_server::backend::Backend;

use crate::common::{
    CHAT, SESSION, WORKER, chat_state, delegating, hub, message, open_id, rows, session_state,
    summary,
};

const SIDE: &str = "ahp-chat:/s/side";
const OTHER: &str = "ahp-session:/t";
const OTHER_CHAT: &str = "ahp-chat:/t/main";

fn chat_entry(chat: &str) -> Value {
    json!({ "resource": chat, "title": "Aside", "status": 1, "modifiedAt": "2026-12-11T10:00:00Z" })
}

fn standalone(chat: &str, title: &str) -> Value {
    json!({
        "resource": chat, "title": title, "status": 1,
        "modifiedAt": "2026-12-11T10:00:00Z", "turns": [],
    })
}

fn working() -> Value {
    let mut worker = standalone(WORKER, "Explore the crates");
    worker["activeTurn"] = json!({
        "id": "w-t1", "startedAt": "2026-12-11T10:00:01Z",
        "message": message("List every crate"), "responseParts": [],
    });
    worker
}

/// `SESSION` with a side chat and a sub-agent beside its main chat.
fn host() -> FakeHost {
    let mut session = session_state();
    session["chats"] = json!([chat_entry(CHAT), chat_entry(SIDE)]);
    FakeHost::speaking("1.1.0")
        .with_session_pages(vec![vec![summary(SESSION, "Work", "2026-12-11T10:00:00Z")]])
        .with_snapshot(SESSION, session)
        .with_snapshot(CHAT, chat_state(&json!([]), &delegating()))
        .with_snapshot(SIDE, standalone(SIDE, "Aside"))
        .with_snapshot(WORKER, working())
}

/// `host` and a second session whose main chat names the same sub-agent.
fn two_sessions() -> FakeHost {
    let mut other = session_state();
    other["chats"] = json!([chat_entry(OTHER_CHAT)]);
    other["defaultChat"] = json!(OTHER_CHAT);
    let mut other_chat = chat_state(&json!([]), &delegating());
    other_chat["resource"] = json!(OTHER_CHAT);
    host()
        .with_session_pages(vec![vec![
            summary(SESSION, "Work", "2026-12-11T10:00:00Z"),
            summary(OTHER, "More", "2026-12-11T10:00:00Z"),
        ]])
        .with_snapshot(OTHER, other)
        .with_snapshot(OTHER_CHAT, other_chat)
}

async fn close(hub: &Hub, session_id: &str) {
    Backend::close(hub, CloseSessionRequest::new(session_id.to_string()))
        .await
        .expect("closed");
}

/// The channels unsubscribed so far, once `count` of them have arrived.
async fn unsubscribed(host: &FakeHost, count: usize) -> Vec<String> {
    for _ in 0..200 {
        let mut channels: Vec<String> = host
            .requests("unsubscribe")
            .iter()
            .filter_map(|params| params["channel"].as_str().map(str::to_string))
            .collect();
        if channels.len() >= count {
            channels.sort();
            return channels;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "fewer than {count} channels unsubscribed: {:?}",
        host.requests("unsubscribe")
    );
}

fn parent_of(rows: &[Value], id: &str) -> Option<Value> {
    rows.iter()
        .find(|row| row["sessionId"] == id)
        .map(|row| row["_meta"]["sh.uniji/session"]["parent"].clone())
}

#[tokio::test]
async fn closing_a_session_unsubscribes_its_channel_and_the_chats_followed_for_it() {
    let host = host();
    let hub = hub(&host).await;
    rows(&hub).await;
    open_id(&hub, SESSION).await;
    assert!(parent_of(&rows(&hub).await, SIDE).is_some());
    assert!(parent_of(&rows(&hub).await, WORKER).is_some());

    close(&hub, SESSION).await;

    let mut expected = vec![SESSION, CHAT, SIDE, WORKER];
    expected.sort_unstable();
    assert_eq!(unsubscribed(&host, 4).await, expected);
    let rows = rows(&hub).await;
    assert!(
        parent_of(&rows, SESSION).is_some(),
        "the session stays listed"
    );
    assert!(parent_of(&rows, SIDE).is_none(), "{rows:#?}");
    assert!(parent_of(&rows, WORKER).is_none(), "{rows:#?}");
}

#[tokio::test]
async fn closing_a_running_side_chat_cancels_its_turn_and_keeps_following_it() {
    let host = host().with_snapshot(SIDE, {
        let mut side = standalone(SIDE, "Aside");
        side["activeTurn"] = json!({
            "id": "s-t1", "startedAt": "2026-12-11T10:00:01Z",
            "message": message("Think aloud"), "responseParts": [],
        });
        side
    });
    let hub = hub(&host).await;
    rows(&hub).await;
    open_id(&hub, SESSION).await;

    close(&hub, SIDE).await;

    let cancelled = host
        .dispatched("chat/turnCancelled")
        .await
        .expect("a cancelled turn");
    assert_eq!(cancelled["channel"], SIDE);
    assert_eq!(host.requests("unsubscribe").len(), 0);
    assert!(parent_of(&rows(&hub).await, SIDE).is_some());
}

#[tokio::test]
async fn a_closed_session_opens_again_from_a_fresh_subscription() {
    let host = host();
    let hub = hub(&host).await;
    rows(&hub).await;
    open_id(&hub, SESSION).await;
    let first = host.requests("subscribe").len();
    close(&hub, SESSION).await;

    open_id(&hub, SESSION).await;

    assert!(host.requests("subscribe").len() > first);
    let rows = rows(&hub).await;
    assert_eq!(parent_of(&rows, SIDE), Some(json!(SESSION)), "{rows:#?}");
}

#[tokio::test]
async fn a_chat_another_open_session_names_stays_subscribed_under_it() {
    let host = two_sessions();
    let hub = hub(&host).await;
    rows(&hub).await;
    open_id(&hub, SESSION).await;
    open_id(&hub, OTHER).await;

    close(&hub, SESSION).await;

    let mut expected = vec![SESSION, CHAT, SIDE];
    expected.sort_unstable();
    assert_eq!(unsubscribed(&host, 3).await, expected);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(host.requests("unsubscribe").len(), 3);
    assert_eq!(
        parent_of(&rows(&hub).await, WORKER),
        Some(json!(OTHER)),
        "the sub-agent now hangs from the session that still names it"
    );

    close(&hub, OTHER).await;

    let channels = unsubscribed(&host, 6).await;
    assert!(
        channels.iter().any(|channel| channel == WORKER),
        "{channels:?}"
    );
}
