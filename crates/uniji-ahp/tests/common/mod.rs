//! Fixtures and helpers the integration tests share.

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_ahp::Hub;
use uniji_ahp::testing::FakeHost;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::{ListSessionsRequest, OpenSessionRequest};
use uniji_server::backend::Backend;
use uniji_server::snapshot::SnapshotHold;

pub(crate) async fn hub(host: &FakeHost) -> Arc<Hub> {
    Hub::over(host.transport()).await.expect("the hub connects")
}

pub(crate) async fn try_open(
    hub: &Hub,
    session_id: &str,
    limit: Option<u32>,
) -> Result<Value, RpcError> {
    let request = OpenSessionRequest {
        session_id: session_id.to_string(),
        limit,
    };
    Backend::open_session(hub, request, &SnapshotHold::none()).await
}

pub(crate) async fn open_id(hub: &Hub, session_id: &str) -> Value {
    try_open(hub, session_id, None).await.expect("opened")
}

pub(crate) async fn open(hub: &Hub) -> Value {
    open_id(hub, SESSION).await
}

/// A hub over `host` with [`SESSION`] open.
pub(crate) async fn opened(host: &FakeHost) -> Arc<Hub> {
    let hub = hub(host).await;
    open(&hub).await;
    hub
}

pub(crate) async fn rows(hub: &Hub) -> Vec<Value> {
    let listed = Backend::list_sessions(hub, ListSessionsRequest::new())
        .await
        .expect("listed");
    listed["sessions"].as_array().cloned().unwrap_or_default()
}

pub(crate) fn summary(resource: &str, title: &str, modified_at: &str) -> Value {
    json!({
        "resource": resource,
        "provider": "copilot",
        "title": title,
        "status": 1,
        "createdAt": "2026-12-01T09:00:00Z",
        "modifiedAt": modified_at,
        "workingDirectories": ["file:///Users/someone/work"],
    })
}

pub(crate) const SESSION: &str = "ahp-session:/s";
pub(crate) const CHAT: &str = "ahp-chat:/s/main";

pub(crate) fn session_state() -> Value {
    json!({
        "provider": "copilot",
        "title": "Work",
        "status": 1,
        "lifecycle": "ready",
        "activeClients": [],
        "chats": [{ "resource": CHAT, "title": "Main", "status": 1, "modifiedAt": "2026-12-11T10:00:00Z" }],
        "defaultChat": CHAT,
    })
}

pub(crate) fn chat_state(turns: &Value, active: &Value) -> Value {
    json!({
        "resource": CHAT,
        "title": "Main",
        "status": 1,
        "modifiedAt": "2026-12-11T10:00:00Z",
        "turns": turns,
        "activeTurn": active,
    })
}

pub(crate) const WORKER: &str = "ahp-chat:/s/worker";

/// A running turn whose call delegates to [`WORKER`].
pub(crate) fn delegating() -> Value {
    json!({
        "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Survey the repo"),
        "responseParts": [{ "kind": "toolCall", "toolCall": {
            "status": "running", "toolCallId": "c1", "toolName": "task",
            "displayName": "Task", "invocationMessage": "Delegating", "confirmed": "not-needed",
            "content": [{ "type": "subagent", "resource": WORKER, "title": "Explore the crates" }]
        } }]
    })
}

pub(crate) fn message(text: &str) -> Value {
    json!({ "text": text, "origin": { "kind": "user" } })
}

/// A host listing one session whose main chat holds `chat`.
pub(crate) fn host_with_chat(chat: Value) -> FakeHost {
    FakeHost::speaking("1.1.0")
        .with_session_pages(vec![vec![summary(SESSION, "Work", "2026-12-11T10:00:00Z")]])
        .with_snapshot(SESSION, session_state())
        .with_snapshot(CHAT, chat)
}

/// The text of every entry of `kind` in an open's transcript, each entry's blocks joined.
pub(crate) fn said(opened: &Value, kind: &str) -> Vec<String> {
    opened["transcript"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|entry| &entry["body"])
        .filter(|body| body["sessionUpdate"] == kind)
        .map(|body| {
            body["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|block| block["text"].as_str())
                .collect()
        })
        .collect()
}
