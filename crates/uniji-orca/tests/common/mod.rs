//! What the tests share: a connected hub, journal items in Orca's shapes, and readings of what the
//! hub answers.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_orca::testing::{FakeOrca, recording};
use uniji_orca::{Hub, Pairing};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::event::Event;
use uniji_protocol::file::{FetchFileRequest, PreviewSize};
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, OpenSessionRequest, OpenSessionResponse, SessionInfo,
};
use uniji_server::backend::{Backend as _, LiveEvents};
use uniji_server::snapshot::SnapshotHold;

pub(crate) const PNG: &[u8] = b"\x89PNG\r\n\x1a\nimage";
pub(crate) const PNG_BASE64: &str = "iVBORw0KGgppbWFnZQ==";

/// The recorded host's one chat.
pub(crate) fn session_id() -> String {
    recording()["sessionFrames"][2]["sessions"][0]["sessionId"]
        .as_str()
        .expect("a recorded session")
        .to_string()
}

pub(crate) async fn connected(fake: &FakeOrca) -> Arc<Hub> {
    Box::pin(Hub::connect(&Pairing::parse(&fake.pairing_link()).unwrap()))
        .await
        .expect("connects")
}

pub(crate) fn message(id: &str, role: &str, text: &str) -> Value {
    json!({"itemId": id, "turnScope": {"kind": "thread"}, "body": {
        "kind": "message", "role": role, "blocks": [{"type": "text", "text": text}]}})
}

pub(crate) fn turn(id: &str, state: &str) -> Value {
    json!({"itemId": id, "body": {"kind": "turn", "turnId": format!("t-{id}"), "state": state,
        "userItemId": "u1", "startedAt": 1}})
}

pub(crate) fn tool_call(id: &str, state: &str, output: &str) -> Value {
    call(id, "Bash", &json!({"command": "ls"}), state, output)
}

/// A `tool-call` item named `name`, its `callId` `call-<id>`.
pub(crate) fn call(id: &str, name: &str, input: &Value, state: &str, output: &str) -> Value {
    json!({"itemId": id, "body": {"kind": "tool-call", "name": name, "callId": format!("call-{id}"),
        "input": input, "state": state,
        "output": {"head": output, "byteLength": output.len(), "digest": "d", "truncated": false}}})
}

/// The item id Orca gives the `diff` repeating `/repo/a.txt` from the call `call_id`.
pub(crate) fn companion_id(call_id: &str) -> String {
    format!(
        "legacy:grok:s1:item%3Ap%3Ans%3Ans%2Fdiff%253A%255B%2522{call_id}%2522%252C%2522%252Frepo%252Fa.txt%2522%255D"
    )
}

/// Each entry's body as it goes on the wire.
pub(crate) fn bodies(opened: &OpenSessionResponse) -> Vec<Value> {
    opened
        .transcript
        .iter()
        .map(|entry| serde_json::to_value(&entry.body).expect("serialises"))
        .collect()
}

pub(crate) fn diff(id: &str) -> Value {
    json!({"itemId": id, "body": {"kind": "diff", "path": "/repo/a.txt", "patch": {
        "head": "--- a/a.txt\n+++ b/a.txt\n@@ -1 +1 @@\n-old\n+new\n",
        "byteLength": 40, "digest": "d", "truncated": false}}})
}

pub(crate) async fn opened(hub: &Hub) -> OpenSessionResponse {
    let reply = hub
        .open_session(
            OpenSessionRequest {
                session_id: session_id(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opens");
    serde_json::from_value(reply).expect("an open session")
}

/// Each entry's kind, then its text when it has one.
pub(crate) fn read(opened: &OpenSessionResponse) -> Vec<(String, String)> {
    opened
        .transcript
        .iter()
        .map(|entry| {
            let body = serde_json::to_value(&entry.body).expect("serialises");
            let kind = body["sessionUpdate"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            let text = body["content"][0]["text"]
                .as_str()
                .or_else(|| body["title"].as_str())
                .or_else(|| body["message"].as_str())
                .or_else(|| body["stopReason"].as_str())
                .unwrap_or_default()
                .to_string();
            (kind, text)
        })
        .collect()
}

pub(crate) fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|(kind, text)| ((*kind).to_string(), (*text).to_string()))
        .collect()
}

/// The transcript once it reads `expected`, or a panic naming what it read last.
pub(crate) async fn until_read(hub: &Hub, expected: &[(&str, &str)]) -> OpenSessionResponse {
    let mut last = Vec::new();
    for _ in 0..200 {
        let opened = opened(hub).await;
        last = read(&opened);
        if last == pairs(expected) {
            return opened;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the transcript never read {expected:?}; it read {last:?}");
}

pub(crate) async fn until(mut holds: impl FnMut() -> bool) {
    for _ in 0..500 {
        if holds() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never held");
}

/// What `read` answers once `holds` accepts it, or a panic naming what it answered last.
pub(crate) async fn eventually<T: std::fmt::Debug>(
    mut read: impl AsyncFnMut() -> T,
    holds: impl Fn(&T) -> bool,
) -> T {
    let mut last = read().await;
    for _ in 0..500 {
        if holds(&last) {
            return last;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        last = read().await;
    }
    panic!("never held; it last read {last:?}");
}

pub(crate) async fn fetch(
    hub: &Hub,
    uri: &str,
    preview: Option<PreviewSize>,
) -> Result<Value, RpcError> {
    let request = FetchFileRequest {
        uri: uri.to_string(),
        preview,
        session_id: Some(session_id()),
        agent: None,
    };
    hub.fetch(request).await
}

pub(crate) async fn rows(hub: &Hub) -> Vec<SessionInfo> {
    let reply = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    let listed: ListSessionsResponse = serde_json::from_value(reply).expect("a list");
    listed.sessions
}

/// The listed ids, sorted.
pub(crate) async fn listed_ids(hub: &Hub) -> Vec<String> {
    let mut ids: Vec<String> = rows(hub).await.into_iter().map(|row| row.id).collect();
    ids.sort();
    ids
}

/// An idle chat of workspace `wt:1`, shaped as a status row is.
pub(crate) fn chat(id: &str) -> Value {
    json!({"sessionId": id, "workspaceId": "wt:1", "agent": "claude", "status": null,
        "latestPrompt": "", "conversationName": id, "updatedAt": 1_797_505_000_000_u64})
}

/// Workspace `wt:1`'s frame of the tab stream, holding a chat tab per id.
pub(crate) fn tabs_of(chats: &[&str]) -> Value {
    let tabs: Vec<Value> = chats
        .iter()
        .map(|id| {
            json!({"type": "agent-session", "id": format!("agent-session:{id}"),
            "sessionId": id, "agent": "claude"})
        })
        .collect();
    json!({"type": "updated", "worktree": "wt:1", "publicationEpoch": "headless:1", "tabs": tabs})
}

pub(crate) async fn heard(events: &mut LiveEvents, pick: impl Fn(&Event) -> bool) -> Event {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let numbered = events.recv().await.expect("an event");
            if pick(&numbered.emitted.0) {
                return numbered.emitted.0;
            }
        }
    })
    .await
    .expect("heard in time")
}
