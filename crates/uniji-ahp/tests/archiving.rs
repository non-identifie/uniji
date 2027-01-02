//! An archive stops the session's work on the host before it sets the flag, then stops following
//! the session.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_ahp::Hub;
use uniji_ahp::testing::FakeHost;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::session::{ArchiveSessionRequest, ListSessionsRequest, SessionState};
use uniji_server::backend::{Backend, Withdrawal};

use crate::common::{
    CHAT, SESSION, chat_state, host_with_chat, hub, message, open, open_id, opened, rows,
    session_state, summary,
};

const SIDE: &str = "ahp-chat:/s/side";
const FORK: &str = "ahp-chat:/s/fork";

fn running(turn: &str) -> Value {
    json!({
        "id": turn, "startedAt": "2026-12-11T10:00:00Z", "message": message("Go"),
        "responseParts": [],
    })
}

fn host(active: &Value) -> FakeHost {
    host_with_chat(chat_state(&json!([]), active)).confirming()
}

/// `SESSION` with a side chat and a fork beside its main chat, each running a turn.
fn host_with_chats() -> FakeHost {
    let beside = |chat: &str, kind: &str| {
        json!({
            "resource": chat, "title": "Aside", "status": 1, "modifiedAt": "2026-12-11T10:00:00Z",
            "origin": { "kind": kind, "chat": CHAT, "turnId": "t0" },
        })
    };
    let mut session = session_state();
    let chats = [beside(SIDE, "sideChat"), beside(FORK, "fork")];
    for chat in &chats {
        session["chats"]
            .as_array_mut()
            .expect("chats")
            .push(chat.clone());
    }
    let host = host(&running("t1")).with_snapshot(SESSION, session);
    chats.into_iter().fold(host, |host, mut chat| {
        let id = chat["resource"].as_str().expect("an id").to_string();
        chat["turns"] = json!([]);
        chat["activeTurn"] = running(&format!("{id}-t1"));
        host.with_snapshot(&id, chat)
    })
}

async fn archive(hub: &Hub, session_id: &str) -> Result<Value, RpcError> {
    let request: ArchiveSessionRequest =
        serde_json::from_value(json!({ "sessionId": session_id })).expect("an archive");
    Backend::archive(hub, request).await
}

/// Every action dispatched so far, as its type and channel.
fn actions(host: &FakeHost) -> Vec<(String, String)> {
    let text = |value: &Value| value.as_str().unwrap_or_default().to_string();
    host.requests("dispatchAction")
        .iter()
        .map(|sent| (text(&sent["action"]["type"]), text(&sent["channel"])))
        .collect()
}

fn sent(kind: &str, channel: &str) -> (String, String) {
    (kind.to_string(), channel.to_string())
}

async fn archived_row(hub: &Hub, session_id: &str) -> Value {
    let every: ListSessionsRequest =
        serde_json::from_value(json!({ "archived": "include" })).expect("a request");
    let listed = Backend::list_sessions(hub, every).await.expect("listed");
    let rows = listed["sessions"].as_array().cloned().unwrap_or_default();
    let row = rows.into_iter().find(|row| row["sessionId"] == session_id);
    row.expect("a row")["archived"].clone()
}

#[tokio::test]
async fn archiving_an_open_session_cancels_its_running_turn_first() {
    let host = host(&running("t1"));
    let hub = opened(&host).await;

    archive(&hub, SESSION).await.expect("archived");

    assert_eq!(
        actions(&host),
        [
            sent("chat/turnCancelled", CHAT),
            sent("session/isArchivedChanged", SESSION),
        ]
    );
}

#[tokio::test]
async fn archiving_a_session_from_the_list_cancels_its_running_turn_first() {
    let host = host(&running("t1"));
    let hub = hub(&host).await;
    rows(&hub).await;

    archive(&hub, SESSION).await.expect("archived");

    assert_eq!(
        actions(&host),
        [
            sent("chat/turnCancelled", CHAT),
            sent("session/isArchivedChanged", SESSION),
        ]
    );
}

#[tokio::test]
async fn an_archived_session_is_no_longer_followed_and_its_row_reads_archived() {
    let host = host(&Value::Null);
    let hub = hub(&host).await;
    rows(&hub).await;
    open(&hub).await;
    let mut events = hub.events();
    let announced = tokio::spawn(tokio::time::timeout(Duration::from_secs(2), async move {
        loop {
            if let Ok((Event::SessionChanged(changed), _)) = events.recv().await
                && changed.session.id == SESSION
                && changed.session.archived == Some(true)
            {
                return changed.session;
            }
        }
    }));

    archive(&hub, SESSION).await.expect("archived");

    let filed = announced.await.expect("joined").expect("a row in time");
    assert_eq!(filed.archived, Some(true));
    assert_eq!(*filed.status(), SessionState::Asleep);
    let mut channels: Vec<Value> = host
        .requests("unsubscribe")
        .iter()
        .map(|sent| sent["channel"].clone())
        .collect();
    channels.sort_by_key(ToString::to_string);
    assert_eq!(channels, [CHAT, SESSION]);
}

#[tokio::test]
async fn archiving_an_idle_session_sends_no_cancel() {
    let host = host(&Value::Null);
    let hub = opened(&host).await;

    archive(&hub, SESSION).await.expect("archived");

    assert_eq!(actions(&host), [sent("session/isArchivedChanged", SESSION)]);
}

#[tokio::test]
async fn archiving_an_archived_session_changes_nothing() {
    let mut filed = summary(SESSION, "Work", "2026-12-11T10:00:00Z");
    filed["status"] = json!(1 | 1 << 6);
    let host = host(&Value::Null).with_session_pages(vec![vec![filed]]);
    let hub = hub(&host).await;
    rows(&hub).await;

    let answered = archive(&hub, SESSION).await.expect("archived");

    assert_eq!(answered, json!({}));
    assert_eq!(actions(&host), []);
    assert_eq!(archived_row(&hub, SESSION).await, true);
}

#[tokio::test]
async fn archiving_a_session_withdraws_its_queued_prompt_before_the_running_turn_ends() {
    let host = host(&running("t1"));
    let hub = opened(&host).await;
    let prompting = {
        let hub = Arc::clone(&hub);
        let prompt =
            json!({ "sessionId": SESSION, "prompt": [{ "type": "text", "text": "Next" }] });
        let prompt = serde_json::from_value(prompt).expect("a prompt");
        tokio::spawn(async move {
            Backend::prompt(hub.as_ref(), prompt, None, Withdrawal::never()).await
        })
    };
    host.dispatched("chat/pendingMessageSet")
        .await
        .expect("a queued message");

    archive(&hub, SESSION).await.expect("archived");

    assert_eq!(
        actions(&host)[1..],
        [
            sent("chat/pendingMessageRemoved", CHAT),
            sent("chat/turnCancelled", CHAT),
            sent("session/isArchivedChanged", SESSION),
        ]
    );
    let answered = tokio::time::timeout(Duration::from_secs(2), prompting)
        .await
        .expect("answered in time")
        .expect("joined");
    assert_eq!(
        answered.expect_err("cancelled").code,
        error_code::REQUEST_CANCELLED
    );
}

#[tokio::test]
async fn archiving_a_session_cancels_the_turns_of_its_side_chats_and_not_of_its_forks() {
    let host = host_with_chats();
    let hub = hub(&host).await;
    rows(&hub).await;

    archive(&hub, SESSION).await.expect("archived");

    assert_eq!(
        actions(&host),
        [
            sent("chat/turnCancelled", CHAT),
            sent("chat/turnCancelled", SIDE),
            sent("session/isArchivedChanged", SESSION),
        ]
    );
}

#[tokio::test]
async fn archiving_a_side_chat_cancels_its_own_turn_alone_and_keeps_following_it() {
    let host = host_with_chats();
    let hub = hub(&host).await;
    rows(&hub).await;
    open_id(&hub, SESSION).await;

    archive(&hub, SIDE).await.expect("archived");

    assert_eq!(
        actions(&host),
        [
            sent("chat/turnCancelled", SIDE),
            sent("chat/isArchivedChanged", SIDE),
        ]
    );
    assert_eq!(host.requests("unsubscribe"), Vec::<Value>::new());
    assert_eq!(archived_row(&hub, SIDE).await, true);
}

#[tokio::test]
async fn a_chat_that_takes_no_archive_keeps_its_running_turn() {
    let host = host_with_chats();
    let hub = hub(&host).await;
    rows(&hub).await;
    open_id(&hub, SESSION).await;

    let refused = archive(&hub, FORK).await.expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(actions(&host), []);
}

#[tokio::test]
async fn a_session_the_host_refuses_to_archive_stays_followed() {
    let host = host(&running("t1")).rejecting("session/isArchivedChanged", "not now");
    let hub = opened(&host).await;

    let refused = archive(&hub, SESSION).await.expect_err("refused");

    assert!(refused.message.contains("not now"), "{refused:?}");
    assert_eq!(host.requests("unsubscribe"), Vec::<Value>::new());
}

/// The rows of `host_with_chats`'s session, archived by another client while open here.
async fn rows_once_archived_elsewhere() -> Vec<Value> {
    let mut filed = summary(SESSION, "Work", "2026-12-11T10:00:00Z");
    filed["status"] = json!(1 | 1 << 6);
    let mut host = host_with_chats().with_session_pages(vec![vec![filed]]);
    for (chat, kind) in [(SIDE, "sideChat"), (FORK, "fork")] {
        host = host.with_snapshot(
            chat,
            json!({
                "resource": chat, "title": "Aside", "status": 1,
                "modifiedAt": "2026-12-11T10:00:00Z", "turns": [],
                "origin": { "kind": kind, "chat": CHAT, "turnId": "t0" },
            }),
        );
    }
    let hub = hub(&host).await;
    rows(&hub).await;
    open(&hub).await;
    let every = serde_json::from_value(json!({ "archived": "include" })).expect("a request");
    let listed = Backend::list_sessions(hub.as_ref(), every).await;
    let listed = listed.expect("listed")["sessions"].clone();
    listed.as_array().cloned().unwrap_or_default()
}

fn meta_of(rows: &[Value], id: &str) -> Value {
    let row = rows.iter().find(|row| row["sessionId"] == id);
    row.expect("a row")["_meta"]["sh.uniji/session"].clone()
}

#[tokio::test]
async fn a_fork_beside_an_archived_session_still_takes_images() {
    let rows = rows_once_archived_elsewhere().await;

    let fork = meta_of(&rows, FORK);
    assert_eq!(fork["state"], "idle");
    assert!(fork["promptCapabilities"]["image"].is_object(), "{fork:#?}");
}

#[tokio::test]
async fn an_idle_side_chat_archived_with_its_session_reads_asleep() {
    let rows = rows_once_archived_elsewhere().await;

    assert_eq!(meta_of(&rows, SIDE)["state"], "_sh.uniji/asleep");
}
