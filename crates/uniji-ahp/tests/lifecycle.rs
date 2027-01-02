//! Renaming, archiving, reading and deleting a session reach the host as its own actions.

use serde_json::{Value, json};
use uniji_protocol::event::Event;
use uniji_protocol::session::{
    ArchiveSessionRequest, DeleteSessionRequest, ListSessionsRequest, MarkReadRequest,
    SetSessionTitleRequest, UnarchiveSessionRequest, generated_title,
};
use uniji_server::backend::Backend;

use uniji_ahp::testing::FakeHost;

use crate::common::{CHAT, SESSION, chat_state, host_with_chat, hub, open, session_state, summary};

fn host() -> FakeHost {
    host_with_chat(chat_state(&json!([]), &Value::Null)).confirming()
}

fn titled(title: &str) -> SetSessionTitleRequest {
    serde_json::from_value(json!({ "sessionId": SESSION, "title": title })).expect("a rename")
}

#[tokio::test]
async fn a_rename_sets_the_title_on_the_session_channel() {
    let host = host();
    let hub = hub(&host).await;

    let answered = Backend::rename(hub.as_ref(), titled("  Release notes "))
        .await
        .expect("renamed");

    let dispatched = host
        .dispatched("session/titleChanged")
        .await
        .expect("a title change");
    assert_eq!(dispatched["channel"], SESSION);
    assert_eq!(dispatched["action"]["title"], "Release notes");
    assert_eq!(answered["title"], "Release notes");
}

#[tokio::test]
async fn a_generated_title_leaves_a_title_a_person_set() {
    let host = host();
    let hub = hub(&host).await;
    Backend::rename(hub.as_ref(), titled("Mine"))
        .await
        .expect("renamed");

    let answered = Backend::rename(hub.as_ref(), generated_title(titled("Generated")))
        .await
        .expect("answered");

    assert_eq!(answered["title"], "Mine");
    host.dispatched("session/titleChanged")
        .await
        .expect("a title change");
    let titles: Vec<Value> = host
        .requests("dispatchAction")
        .into_iter()
        .filter(|params| params["action"]["type"] == "session/titleChanged")
        .map(|params| params["action"]["title"].clone())
        .collect();
    assert_eq!(titles, [json!("Mine")]);
}

#[tokio::test]
async fn archiving_and_unarchiving_set_the_sessions_archived_bit() {
    let host = host();
    let hub = hub(&host).await;

    Backend::archive(
        hub.as_ref(),
        serde_json::from_value::<ArchiveSessionRequest>(json!({ "sessionId": SESSION }))
            .expect("an archive"),
    )
    .await
    .expect("archived");
    Backend::unarchive(
        hub.as_ref(),
        serde_json::from_value::<UnarchiveSessionRequest>(json!({ "sessionId": SESSION }))
            .expect("an unarchive"),
    )
    .await
    .expect("unarchived");

    host.dispatched("session/isArchivedChanged")
        .await
        .expect("an archive change");
    let bits: Vec<Value> = host
        .requests("dispatchAction")
        .into_iter()
        .filter(|params| params["action"]["type"] == "session/isArchivedChanged")
        .map(|params| {
            assert_eq!(params["channel"], SESSION);
            params["action"]["isArchived"].clone()
        })
        .collect();
    assert_eq!(bits, [json!(true), json!(false)]);
}

#[tokio::test]
async fn marking_read_sets_the_sessions_read_bit() {
    let host = host();
    let hub = hub(&host).await;

    Backend::mark_read(
        hub.as_ref(),
        serde_json::from_value::<MarkReadRequest>(json!({ "sessionId": SESSION }))
            .expect("a mark read"),
    )
    .await
    .expect("marked read");

    let dispatched = host
        .dispatched("session/isReadChanged")
        .await
        .expect("a read change");
    assert_eq!(dispatched["channel"], SESSION);
    assert_eq!(dispatched["action"]["isRead"], true);
}

#[tokio::test]
async fn a_delete_disposes_the_session_and_drops_its_row() {
    let host = host();
    let hub = hub(&host).await;
    Backend::list_sessions(hub.as_ref(), ListSessionsRequest::default())
        .await
        .expect("listed");
    let mut events = hub.events();

    Backend::delete(
        hub.as_ref(),
        serde_json::from_value::<DeleteSessionRequest>(json!({ "sessionId": SESSION }))
            .expect("a delete"),
    )
    .await
    .expect("deleted");

    assert_eq!(host.requests("disposeSession")[0]["channel"], SESSION);
    let deleted = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Ok((Event::SessionDeleted(deleted), _)) = events.recv().await {
                return deleted;
            }
        }
    })
    .await
    .expect("the row dropped");
    assert_eq!(deleted.session_id, SESSION);
}

#[tokio::test]
async fn a_session_the_host_removes_ends_the_prompts_waiting_on_it() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null));
    let hub = hub(&host).await;
    open(&hub).await;
    let prompting = {
        let hub = std::sync::Arc::clone(&hub);
        tokio::spawn(async move {
            Backend::prompt(
                hub.as_ref(),
                serde_json::from_value(
                    json!({ "sessionId": SESSION, "prompt": [{ "type": "text", "text": "Hi" }] }),
                )
                .expect("a prompt"),
                None,
                uniji_server::backend::Withdrawal::never(),
            )
            .await
        })
    };
    host.dispatched("chat/turnStarted")
        .await
        .expect("dispatched");

    host.push(
        "root/sessionRemoved",
        json!({ "channel": "ahp-root://", "session": SESSION }),
    )
    .await;

    let answered = tokio::time::timeout(std::time::Duration::from_secs(2), prompting)
        .await
        .expect("answered in time")
        .expect("joined");
    assert!(answered.is_err(), "{answered:?}");
}

#[tokio::test]
async fn a_rename_the_host_rejects_is_refused() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null))
        .rejecting("session/titleChanged", "read-only session");
    let hub = hub(&host).await;

    let refused = Backend::rename(hub.as_ref(), titled("New"))
        .await
        .expect_err("refused");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
}

async fn resumed(hub: &uniji_ahp::Hub) -> Value {
    Backend::resume(
        hub,
        serde_json::from_value(json!({ "sessionId": SESSION })).expect("a resume"),
    )
    .await
    .expect("resumed")
}

#[tokio::test]
async fn resuming_an_archived_session_is_refused_and_tells_the_host_nothing() {
    let mut row = summary(SESSION, "Work", "2026-12-11T10:00:00Z");
    row["status"] = json!(1 | 64);
    let host = host().with_session_pages(vec![vec![row]]);
    let hub = hub(&host).await;
    Backend::list_sessions(
        hub.as_ref(),
        serde_json::from_value(json!({})).expect("a request"),
    )
    .await
    .expect("listed");

    let refused = Backend::resume(
        hub.as_ref(),
        serde_json::from_value(json!({ "sessionId": SESSION })).expect("a resume"),
    )
    .await
    .expect_err("refused");

    assert_eq!(refused.reason(), Some("sessionArchived"));
    assert_eq!(host.requests("dispatchAction"), Vec::<Value>::new());
}

#[tokio::test]
async fn resuming_an_active_session_only_binds_it() {
    let host = host();
    let hub = hub(&host).await;
    Backend::list_sessions(
        hub.as_ref(),
        serde_json::from_value(json!({})).expect("a request"),
    )
    .await
    .expect("listed");

    resumed(&hub).await;

    assert_eq!(host.requests("dispatchAction"), Vec::<Value>::new());
}

const NOT_STARTED: &str = "the session has not started yet";

/// A listed session whose start failed: the host holds it `creating` and refuses to archive it.
fn never_started() -> FakeHost {
    let mut state = session_state();
    state["lifecycle"] = json!("creating");
    FakeHost::speaking("1.1.0")
        .with_session_pages(vec![vec![summary(SESSION, "", "2026-12-11T10:00:00Z")]])
        .with_snapshot(SESSION, state)
        .with_snapshot(CHAT, chat_state(&json!([]), &Value::Null))
        .rejecting("session/isArchivedChanged", NOT_STARTED)
}

#[tokio::test]
async fn a_session_that_never_started_is_deleted_when_its_archive_is_refused() {
    let host = never_started();
    let hub = hub(&host).await;
    Backend::list_sessions(hub.as_ref(), ListSessionsRequest::default())
        .await
        .expect("listed");
    let mut events = hub.events();

    let refused = Backend::archive(
        hub.as_ref(),
        serde_json::from_value::<ArchiveSessionRequest>(json!({ "sessionId": SESSION }))
            .expect("an archive"),
    )
    .await
    .expect_err("refused");
    assert!(refused.message.contains(NOT_STARTED), "{refused:?}");
    Backend::delete(
        hub.as_ref(),
        serde_json::from_value::<DeleteSessionRequest>(json!({ "sessionId": SESSION }))
            .expect("a delete"),
    )
    .await
    .expect("deleted");

    assert_eq!(host.requests("disposeSession")[0]["channel"], SESSION);
    let deleted = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Ok((Event::SessionDeleted(deleted), _)) = events.recv().await {
                return deleted;
            }
        }
    })
    .await
    .expect("the row dropped");
    assert_eq!(deleted.session_id, SESSION);
}

#[tokio::test]
async fn a_delete_cancels_the_running_turn_before_disposing_of_the_session() {
    let running = json!({
        "id": "t1", "startedAt": "2026-12-11T10:00:00Z",
        "message": { "text": "Go", "origin": { "kind": "user" } }, "responseParts": [],
    });
    let host = host_with_chat(chat_state(&json!([]), &running)).confirming();
    let hub = hub(&host).await;
    open(&hub).await;

    Backend::delete(
        hub.as_ref(),
        serde_json::from_value::<DeleteSessionRequest>(json!({ "sessionId": SESSION }))
            .expect("a delete"),
    )
    .await
    .expect("deleted");

    let methods = host.methods();
    let disposed = methods
        .iter()
        .position(|method| method == "disposeSession")
        .expect("disposed");
    let dispatched_before = methods[..disposed]
        .iter()
        .filter(|method| *method == "dispatchAction")
        .count();
    let cancelled = host
        .requests("dispatchAction")
        .iter()
        .position(|params| params["action"]["type"] == "chat/turnCancelled")
        .expect("the running turn cancelled");
    assert!(cancelled < dispatched_before, "{methods:?}");
}
