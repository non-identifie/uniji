//! A session's background work counted on its row, and the worker chats a sub-agent runs in
//! followed as sessions of their own.

use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast::Receiver;
use uniji_protocol::event::Event;
use uniji_protocol::file::UploadFileRequest;
use uniji_protocol::session::SessionInfo;
use uniji_server::backend::{Backend, Emitted};

use crate::common::{
    CHAT, SESSION, WORKER, chat_state, delegating, host_with_chat, hub, message, open, open_id,
    rows, said,
};

async fn changed(events: &mut Receiver<Emitted>, session_id: &str) -> SessionInfo {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok((Event::SessionChanged(changed), _)) = events.recv().await
                && changed.session.id == session_id
            {
                return changed.session;
            }
        }
    })
    .await
    .expect("a row change in time")
}

fn shell_work(id: &str) -> Value {
    json!({
        "kind": "shell", "id": id, "label": "Watch tests", "startedAt": "2026-12-11T10:00:00Z",
        "command": "cargo watch",
    })
}

#[tokio::test]
async fn background_work_set_and_removed_appears_and_clears_on_the_row() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null));
    let hub = hub(&host).await;
    rows(&hub).await;
    open(&hub).await;
    let mut events = hub.events();

    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": 1, "action": {
            "type": "chat/backgroundWorkSet", "work": shell_work("w1"),
        } }),
    )
    .await;

    assert_eq!(
        changed(&mut events, SESSION).await.uniji.background,
        Some(1)
    );
    let rows = rows(&hub).await;
    assert_eq!(
        rows[0]["_meta"]["sh.uniji/session"]["background"], 1,
        "{rows:#?}"
    );

    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": 2, "action": {
            "type": "chat/backgroundWorkRemoved", "id": "w1",
        } }),
    )
    .await;

    assert_eq!(
        changed(&mut events, SESSION).await.uniji.background,
        Some(0)
    );
}

#[tokio::test]
async fn background_work_in_the_snapshot_is_counted_on_open() {
    let mut chat = chat_state(&json!([]), &Value::Null);
    chat["backgroundWork"] = json!([shell_work("w1"), shell_work("w2")]);
    let host = host_with_chat(chat);
    let hub = hub(&host).await;

    open(&hub).await;

    let rows = rows(&hub).await;
    assert_eq!(
        rows[0]["_meta"]["sh.uniji/session"]["background"], 2,
        "{rows:#?}"
    );
}

fn worker_chat() -> Value {
    json!({
        "resource": WORKER, "title": "Explore the crates", "status": 1,
        "modifiedAt": "2026-12-11T10:00:00Z", "turns": [],
        "activeTurn": {
            "id": "w-t1", "startedAt": "2026-12-11T10:00:01Z",
            "message": message("List every crate"),
            "responseParts": [{ "kind": "markdown", "id": "m1", "content": "Reading Cargo.toml." }],
        },
    })
}

fn row_of<'a>(rows: &'a [Value], id: &str) -> Option<&'a Value> {
    rows.iter().find(|row| row["sessionId"] == id)
}

#[tokio::test]
async fn deleting_a_session_drops_its_sub_agents_uploads() {
    let host =
        host_with_chat(chat_state(&json!([]), &delegating())).with_snapshot(WORKER, worker_chat());
    let hub = hub(&host).await;
    open(&hub).await;
    let upload = UploadFileRequest {
        session_id: WORKER.to_string(),
        name: "dot.png".to_string(),
        mime_type: "image/png".to_string(),
        data: "iVBORw==".to_string(),
    };
    let link = Backend::upload(hub.as_ref(), upload)
        .await
        .expect("uploaded");

    let delete = serde_json::from_value(json!({ "sessionId": SESSION })).expect("a delete");
    Backend::delete(hub.as_ref(), delete)
        .await
        .expect("deleted");

    let fetch = serde_json::from_value(json!({ "uri": link["uri"] })).expect("a fetch");
    let refused = Backend::fetch(hub.as_ref(), fetch)
        .await
        .expect_err("released");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::RESOURCE_NOT_FOUND
    );
}

#[tokio::test]
async fn a_sub_agents_worker_chat_is_its_own_session_under_its_parent() {
    let host =
        host_with_chat(chat_state(&json!([]), &delegating())).with_snapshot(WORKER, worker_chat());
    let hub = hub(&host).await;

    open(&hub).await;

    let rows = rows(&hub).await;
    let worker = row_of(&rows, WORKER).expect("the sub-agent is listed");
    let meta = &worker["_meta"]["sh.uniji/session"];
    assert_eq!(meta["subagent"], true, "{worker:#}");
    assert_eq!(meta["parent"], SESSION, "{worker:#}");
    assert_eq!(
        meta["origin"],
        json!({ "sessionId": SESSION, "kind": "subagent" }),
        "{worker:#}"
    );
    assert_eq!(meta["state"], "running", "{worker:#}");
    assert_eq!(worker["title"], "Explore the crates");
    let parent = row_of(&rows, SESSION).expect("the parent is listed");
    assert!(
        parent["_meta"]["sh.uniji/session"]
            .get("subagent")
            .is_none(),
        "{parent:#}"
    );

    let opened = open_id(&hub, WORKER).await;
    assert_eq!(
        said(&opened, "agent_message"),
        ["Reading Cargo.toml."],
        "{opened:#}"
    );
    assert_eq!(opened["state"], "running");
}

#[tokio::test]
async fn a_sub_agent_that_ends_leaves_the_list_and_takes_no_prompt() {
    let host =
        host_with_chat(chat_state(&json!([]), &delegating())).with_snapshot(WORKER, worker_chat());
    let hub = hub(&host).await;
    rows(&hub).await;
    open(&hub).await;
    let mut events = hub.events();

    host.push(
        "action",
        json!({ "channel": WORKER, "serverSeq": 1, "action": {
            "type": "chat/turnComplete", "turnId": "w-t1", "duration": 5,
        } }),
    )
    .await;

    let ended = changed(&mut events, WORKER).await;
    assert_eq!(
        serde_json::to_value(&ended.uniji.state).expect("a state"),
        "idle"
    );
    assert!(row_of(&rows(&hub).await, WORKER).is_none());
    let prompted = Backend::prompt(
        hub.as_ref(),
        serde_json::from_value(json!({
            "sessionId": WORKER, "prompt": [{ "type": "text", "text": "more" }],
        }))
        .expect("a prompt"),
        None,
        uniji_server::backend::Withdrawal::never(),
    )
    .await;
    assert!(prompted.is_err(), "{prompted:?}");
}

#[tokio::test]
async fn a_background_sub_agent_names_its_worker_chat_too() {
    let mut chat = chat_state(&json!([]), &Value::Null);
    chat["backgroundWork"] = json!([{
        "kind": "subagent", "id": "b1", "label": "Explore the crates",
        "startedAt": "2026-12-11T10:00:00Z", "chat": WORKER,
    }]);
    let host = host_with_chat(chat).with_snapshot(WORKER, worker_chat());
    let hub = hub(&host).await;

    open(&hub).await;

    let rows = rows(&hub).await;
    let worker = row_of(&rows, WORKER).expect("the sub-agent is listed");
    assert_eq!(worker["_meta"]["sh.uniji/session"]["parent"], SESSION);
    let parent = row_of(&rows, SESSION).expect("the parent is listed");
    assert_eq!(parent["_meta"]["sh.uniji/session"]["background"], 1);
}

const NESTED: &str = "ahp-chat:/s/nested";

#[tokio::test]
async fn a_sub_agent_a_sub_agent_names_is_announced_under_it() {
    let mut worker = worker_chat();
    worker["activeTurn"]["responseParts"] = json!([{ "kind": "toolCall", "toolCall": {
        "status": "running", "toolCallId": "c2", "toolName": "task",
        "displayName": "Task", "invocationMessage": "Delegating", "confirmed": "not-needed",
        "content": [{ "type": "subagent", "resource": NESTED, "title": "Read one crate" }]
    } }]);
    let mut nested = worker_chat();
    nested["resource"] = json!(NESTED);
    let host = host_with_chat(chat_state(&json!([]), &delegating()))
        .with_snapshot(WORKER, worker)
        .with_snapshot(NESTED, nested);
    let hub = hub(&host).await;
    rows(&hub).await;
    let mut events = hub.events();

    open(&hub).await;

    let announced = changed(&mut events, NESTED).await;
    assert_eq!(announced.uniji.parent.as_deref(), Some(WORKER));
    assert!(announced.uniji.subagent);
}

#[tokio::test]
async fn a_sub_agent_takes_no_cancel() {
    let host =
        host_with_chat(chat_state(&json!([]), &delegating())).with_snapshot(WORKER, worker_chat());
    let hub = hub(&host).await;
    open(&hub).await;

    let cancelled = Backend::cancel(
        hub.as_ref(),
        uniji_protocol::prompt::CancelSessionNotification::new(WORKER.to_string()),
    )
    .await;

    assert!(cancelled.is_err(), "{cancelled:?}");
    assert!(
        host.requests("dispatchAction")
            .iter()
            .all(|sent| sent["action"]["type"] != "chat/turnCancelled"),
        "no cancel reached the host"
    );
}

#[tokio::test]
async fn a_removed_parent_announces_its_sub_agent_ended() {
    let host =
        host_with_chat(chat_state(&json!([]), &delegating())).with_snapshot(WORKER, worker_chat());
    let hub = hub(&host).await;
    rows(&hub).await;
    open(&hub).await;
    let mut events = hub.events();

    host.push(
        "root/sessionRemoved",
        json!({ "channel": "ahp-root://", "session": SESSION }),
    )
    .await;

    let ended = changed(&mut events, WORKER).await;
    assert_eq!(
        serde_json::to_value(&ended.uniji.state).expect("a state"),
        "idle"
    );
}
