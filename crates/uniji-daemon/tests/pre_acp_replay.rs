//! A session file written before the transcript carried ACP v2 items, opened
//! through the current daemon.

use std::path::Path;
use std::sync::Arc;

use serde_json::{Value, json};
use tempfile::TempDir;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::session_file::transcript_file_name;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{failing_runner, harness_at};
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::{request::ClientRequest, session::OpenSessionRequest};

const SESSION_ID: &str = "default:1:preacp";

fn fixture() -> String {
    std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/corpus/pre-acp.jsonl"),
    )
    .expect("the fixture is checked in")
}

fn stage(contents: &str) -> TempDir {
    let dir = tempfile::tempdir().expect("a temp sessions dir");
    std::fs::write(dir.path().join(transcript_file_name(SESSION_ID)), contents)
        .expect("stages the file");
    dir
}

async fn boot(dir: &TempDir) -> Arc<SharedState> {
    let restored = uniji_daemon::restore::restore(dir.path()).await;
    let (state, _events) = harness_at(
        dir.path().to_path_buf(),
        vec![("default".to_string(), failing_runner())],
    );
    state.sessions.lock().await.extend(restored.sessions);
    state.sequences.seed(restored.sequences).await;
    state
}

async fn open(state: &Arc<SharedState>) -> Value {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: SESSION_ID.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("the restored session opens");
    result["transcript"].clone()
}

fn entries(transcript: &Value) -> Vec<TranscriptEntry> {
    serde_json::from_value(transcript.clone()).expect("the transcript decodes in the new shape")
}

fn holds_key(value: &Value, key: &str) -> bool {
    match value {
        Value::Object(members) => members
            .iter()
            .any(|(name, inner)| name == key || holds_key(inner, key)),
        Value::Array(items) => items.iter().any(|item| holds_key(item, key)),
        _ => false,
    }
}

#[tokio::test]
async fn a_session_written_before_acp_items_opens_in_the_new_shape() {
    let dir = stage(&fixture());
    let state = boot(&dir).await;
    let transcript = open(&state).await;
    let opened = entries(&transcript);

    assert_eq!(
        opened.iter().map(|entry| entry.id).collect::<Vec<_>>(),
        (1..=13).collect::<Vec<_>>()
    );
    assert_eq!(
        opened.iter().map(|entry| entry.turn).collect::<Vec<_>>(),
        [vec![0; 10], vec![1; 3]].concat()
    );
    assert_eq!(
        opened
            .iter()
            .map(|entry| entry.body.session_update())
            .collect::<Vec<_>>(),
        [
            "user_message",
            "agent_message",
            "agent_thought",
            "tool_call_update",
            "plan_update",
            "tool_call_update",
            "agent_message",
            "_sh.uniji/permission",
            "_sh.uniji/elicitation",
            "_sh.uniji/turn_end",
            "user_message",
            "_sh.uniji/unknown",
            "_sh.uniji/turn_end",
        ]
    );

    let body = |id: usize| &transcript[id - 1]["body"];
    assert_eq!(
        body(2)["content"],
        json!([{"type": "text", "text": "Hello"}, {"type": "text", "text": " there"}])
    );
    assert_eq!(body(4)["status"], "completed");
    assert_eq!(
        body(4)["content"],
        json!([{"type": "content", "content": {"type": "text", "text": "fn main() {}"}}])
    );
    assert_eq!(
        body(8)["outcome"],
        json!({"outcome": "selected", "optionId": "allow"})
    );
    let patch = body(6)["content"][0]["patch"]["text"]
        .as_str()
        .expect("the diff carries a patch");
    assert!(patch.starts_with("diff --git /repo/src/lib.rs"), "{patch}");

    for entry in transcript.as_array().expect("an array") {
        for old in ["role", "tool_kind", "stop_reason"] {
            assert!(!holds_key(&entry["body"], old), "{old} in {entry}");
        }
        assert!(!holds_key(entry, "recorded_at"), "{entry}");
    }
}

#[tokio::test]
async fn a_file_written_across_the_upgrade_restores_both_halves() {
    let mut contents = fixture();
    for line in [
        json!({"kind": "entry", "id": 14, "turn": 2, "recordedAt": 1_758_870_018_000_u64, "updatedAt": 0,
               "body": {"sessionUpdate": "agent_message", "messageId": "msg-14",
                        "content": [{"type": "text", "text": "Back"}]}}),
        json!({"kind": "append", "entryId": 14, "content": {"type": "text", "text": "!"}, "at": 1_758_870_019_000_u64}),
        json!({"kind": "append", "entryId": 2, "text": "?", "at": 1_758_870_020_000_u64}),
        json!({"kind": "entry", "id": 15, "turn": 2, "recordedAt": 1_758_870_021_000_u64, "updatedAt": 0,
               "body": {"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "end_turn"}}),
    ] {
        contents.push_str(&line.to_string());
        contents.push('\n');
    }
    let dir = stage(&contents);
    let state = boot(&dir).await;
    let restored = entries(&open(&state).await);

    assert_eq!(
        restored.iter().map(|entry| entry.id).collect::<Vec<_>>(),
        (1..=15).collect::<Vec<_>>()
    );
    assert_eq!(restored[1].body.text().as_deref(), Some("Hello there?"));
    assert_eq!(restored[1].updated_at, 1_758_870_020_000);
    assert!(matches!(restored[13].body, EntryBody::AgentMessage(_)));
    assert_eq!(restored[13].body.text().as_deref(), Some("Back!"));
}

#[tokio::test]
async fn a_stop_reason_recorded_in_rusts_debug_spelling_reads_as_acps() {
    let mut contents = fixture();
    for (id, recorded) in [(14, "MaxTokens"), (15, "MaxTurnRequests"), (16, "Refusal")] {
        let line = json!({"kind": "entry", "id": id, "turn": 2, "recordedAt": 1_758_870_018_000_u64,
                          "updatedAt": 0, "body": {"sessionUpdate": "_sh.uniji/turn_end", "stopReason": recorded}});
        contents.push_str(&line.to_string());
        contents.push('\n');
    }
    let dir = stage(&contents);
    let state = boot(&dir).await;
    let restored = entries(&open(&state).await);

    let stop_reasons = |entries: &[TranscriptEntry]| -> Vec<String> {
        entries
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::TurnEnd(end) => Some(end.stop_reason.clone()),
                _ => None,
            })
            .collect()
    };
    assert_eq!(
        stop_reasons(&restored),
        [
            "end_turn",
            "cancelled",
            "max_tokens",
            "max_turn_requests",
            "refusal"
        ]
    );
}
