//! A daemon relaying `OpenCode` through the real translator runs its agents' tool calls as the
//! session `OpenCode` names.

#![allow(clippy::expect_used)]

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use uniji_daemon::session_home;
use uniji_opencode::testing::FakeOpenCode;

use crate::hydra_extension::{eventually, relaying};

const SESSIONS: &str = include_str!("../../uniji-opencode/tests/fixtures/sessions.json");
const SESSION: &str = "ses_01JCAAAAAAAAAAAAAAAAAAAAAA";
const REASON: &str = "Ready to merge";

async fn tools_call(tools: &str, token: &str, tool: &str, arguments: Value) -> String {
    let address = tools
        .trim_start_matches("http://")
        .trim_end_matches("/mcp/session");
    let body = json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {
        "name": tool, "arguments": arguments, "_meta": {"ai.opencode/sessionID": SESSION}}})
    .to_string();
    let request = format!(
        "POST /mcp/session HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\n\
         Accept: application/json, text/event-stream\r\nConnection: close\r\n\
         MCP-Protocol-Version: 2025-06-18\r\nAuthorization: Bearer {token}\r\n\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let mut stream = tokio::net::TcpStream::connect(address)
        .await
        .expect("connects");
    stream.write_all(request.as_bytes()).await.expect("sends");
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.expect("answers");
    answer
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_opencode_session_asks_for_a_person_and_attaches_no_file() {
    let opencode = FakeOpenCode::start("opencode-token").await;
    let sessions: Value = serde_json::from_str(SESSIONS).expect("json");
    opencode.set_pages(serde_json::from_value(sessions["pages"].clone()).expect("pages"));
    let home = tempfile::tempdir().expect("a home");
    let (state, _own, tools, token) =
        relaying("opencode", &opencode.url(), "opencode-token", home.path()).await;
    let session = SESSION.to_string();
    session_home::row(&state, &session)
        .await
        .expect("listed in time")
        .expect("listed");
    eventually("the translator follows the events", || {
        (opencode.event_streams() > 0).then_some(())
    })
    .await;
    opencode.push_message(
        SESSION,
        json!({"id": "msg_9", "type": "user", "text": "Go.", "time": {"created": 1}}),
    );
    opencode.emit("session.execution.started", json!({"sessionID": SESSION}));

    let answer = tools_call(
        &tools,
        &token,
        "request_attention",
        json!({"reason": REASON}),
    )
    .await;

    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(!answer.contains(r#""isError":true"#), "{answer}");
    let row = session_home::row(&state, &session)
        .await
        .expect("listed in time")
        .expect("listed");
    assert_eq!(row.uniji.needs_user.as_deref(), Some(REASON));

    let refused = tools_call(&tools, &token, "attach_file", json!({"path": "a.pdf"})).await;
    assert!(
        refused.contains("only to the daemon's own sessions"),
        "{refused}"
    );
}
