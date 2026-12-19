//! What the format version in a session file's header changes of its reading.

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{Value, json};
use tempfile::TempDir;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::session_file::{record_entry, replay_file, transcript_file_name};
use uniji_daemon::state::SharedState;
use uniji_daemon::stored::FORMAT_VERSION;
use uniji_daemon::testing::{agent_text, failing_runner, harness_at};
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::event::Event;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::OpenSessionRequest;

const SESSION_ID: &str = "claude:2:v0";
const VERSION_0: &str = include_str!("corpus/version-0-early.jsonl");
const RESTORED: &str = include_str!("corpus/version-0-early.restored.json");

struct Staged {
    dir: TempDir,
    state: Arc<SharedState>,
}

impl Staged {
    async fn boot(contents: &str) -> Self {
        let dir = tempfile::tempdir().expect("a temp sessions dir");
        std::fs::write(dir.path().join(transcript_file_name(SESSION_ID)), contents)
            .expect("stages the file");
        let restored = uniji_daemon::restore::restore(dir.path()).await;
        let (state, _events) = harness_at(
            dir.path().to_path_buf(),
            vec![("claude".to_string(), failing_runner())],
        );
        state.sessions.lock().await.extend(restored.sessions);
        state.sequences.seed(restored.sequences).await;
        Self { dir, state }
    }

    fn path(&self) -> PathBuf {
        self.dir.path().join(transcript_file_name(SESSION_ID))
    }

    fn contents(&self) -> String {
        std::fs::read_to_string(self.path()).expect("the file reads")
    }

    async fn open(&self) -> Value {
        handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: SESSION_ID.to_string(),
                limit: None,
            }),
            &self.state,
        )
        .await
        .expect("the restored session opens")
    }

    async fn transcript(&self) -> Value {
        self.open().await["transcript"].clone()
    }
}

fn pinned() -> Value {
    let restored: Value = serde_json::from_str(RESTORED).expect("the snapshot parses");
    restored["transcript"].clone()
}

fn at_version(version: u32) -> String {
    VERSION_0.replacen(
        r#"{"kind":"header","#,
        &format!(r#"{{"kind":"header","version":{version},"#),
        1,
    )
}

fn held(folded: &mut [TranscriptEntry], id: u64) -> &mut TranscriptEntry {
    folded
        .iter_mut()
        .find(|entry| entry.id == id)
        .expect("held")
}

fn resumed(contents: &str) -> Value {
    let mut folded: Vec<TranscriptEntry> = Vec::new();
    for replayed in replay_file(SESSION_ID, contents) {
        match replayed.event {
            Event::TranscriptEntry(added) => folded.push(added.entry),
            Event::TranscriptAppend(grown) => {
                let entry = held(&mut folded, grown.entry_id);
                entry
                    .body
                    .append(&grown.target, &grown.content)
                    .expect("grows");
                entry.updated_at = grown.at;
            }
            Event::TranscriptUpdate(patched) => {
                let entry = held(&mut folded, patched.entry_id);
                entry.body.patch(&patched.body).expect("applies");
                entry.updated_at = patched.at;
            }
            _ => {}
        }
    }
    serde_json::to_value(folded).expect("serializes")
}

#[tokio::test]
async fn a_file_without_a_version_restores_as_what_it_recorded() {
    let staged = Staged::boot(VERSION_0).await;
    let transcript = staged.transcript().await;
    assert_eq!(transcript, pinned());
    assert_eq!(staged.contents(), VERSION_0, "the file is never rewritten");
}

#[tokio::test]
async fn a_resume_of_a_file_without_a_version_replays_what_a_restore_holds() {
    assert_eq!(resumed(VERSION_0), pinned());
}

#[tokio::test]
async fn an_entry_recorded_after_a_restore_joins_a_version_0_file_as_it_stands() {
    let staged = Staged::boot(VERSION_0).await;
    let transcript = staged.state.sessions.lock().await[SESSION_ID]
        .transcript
        .clone();
    record_entry(&staged.state, SESSION_ID, &transcript, agent_text("later")).await;

    let contents = staged.contents();
    assert!(contents.starts_with(VERSION_0), "{contents}");
    let reread = Staged::boot(&contents).await;
    let entries: Vec<TranscriptEntry> =
        serde_json::from_value(reread.transcript().await).expect("decodes");
    assert_eq!(
        entries.iter().map(|entry| entry.turn).collect::<Vec<_>>()[8..10],
        [1, 2]
    );
}

#[tokio::test]
async fn a_version_0_spelling_in_a_versioned_file_is_not_lifted() {
    let staged = Staged::boot(&at_version(FORMAT_VERSION)).await;
    let transcript = staged.transcript().await;
    assert_eq!(transcript[2]["body"]["sessionUpdate"], "_sh.uniji/unknown");
}

#[tokio::test]
async fn a_cancelled_turn_on_disk_reaches_a_client_in_the_wires_spelling() {
    let headers = [
        (json!({}), "_turn_end"),
        (json!({}), "_sh.uniji/turn_end"),
        (json!({"version": FORMAT_VERSION}), "_sh.uniji/turn_end"),
        (json!({"version": FORMAT_VERSION + 1}), "_sh.uniji/turn_end"),
    ];
    for (stamp, tag) in headers {
        let mut header = json!({"kind": "header", "sessionId": SESSION_ID,
            "title": "Session 4", "titleN": 4, "adapter": "claude", "generation": 2,
            "createdAt": 5});
        header
            .as_object_mut()
            .expect("an object")
            .extend(stamp.as_object().expect("an object").clone());
        let contents = format!(
            "{header}\n{}\n{}\n",
            json!({"kind": "entry", "id": 1, "turn": 0, "recordedAt": 7, "updatedAt": 0,
                "body": {"sessionUpdate": "agent_message", "messageId": "m",
                    "content": [{"type": "text", "text": "cut off"}]}}),
            json!({"kind": "entry", "id": 2, "turn": 0, "recordedAt": 8, "updatedAt": 0,
                "body": {"sessionUpdate": tag, "stopReason": "cancelled"}}),
        );

        let staged = Staged::boot(&contents).await;
        let restored = staged.transcript().await;
        assert_eq!(
            restored[1]["body"],
            json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "cancelled"}),
            "{header}"
        );
        assert_eq!(resumed(&contents), restored, "{header}");
        assert_eq!(staged.contents(), contents, "the file is never rewritten");
    }
}

#[tokio::test]
async fn a_tool_call_on_disk_reaches_a_client_in_the_wires_spelling() {
    for stamp in [
        json!({}),
        json!({"version": FORMAT_VERSION}),
        json!({"version": FORMAT_VERSION + 1}),
    ] {
        let mut header = json!({"kind": "header", "sessionId": SESSION_ID,
            "title": "Session 4", "titleN": 4, "adapter": "claude", "generation": 2,
            "createdAt": 5});
        header
            .as_object_mut()
            .expect("an object")
            .extend(stamp.as_object().expect("an object").clone());
        let contents = format!(
            "{header}\n{}\n{}\n{}\n{}\n",
            json!({"kind": "entry", "id": 1, "turn": 0, "recordedAt": 7, "updatedAt": 0,
                "body": {"sessionUpdate": "tool_call_update", "toolCallId": "edit",
                    "content": [{"type": "diff", "changes": [{"operation": "modify",
                        "path": "/a.rs", "_meta": {"sh.uniji/diffChange": {"unplaced": true}}}]}],
                    "_meta": {"sh.uniji/toolCall": {"source": {"type": "builtin"}}}}}),
            json!({"kind": "entry", "id": 2, "turn": 0, "recordedAt": 8, "updatedAt": 0,
                "body": {"sessionUpdate": "tool_call_update", "toolCallId": "report"}}),
            json!({"kind": "update", "entryId": 2, "at": 9, "patch": {
                "sessionUpdate": "tool_call_update", "toolCallId": "report",
                "_meta": {"sh.uniji/toolCall": {"role": {"type": "task_report", "origin": "edit"}}}}}),
            json!({"kind": "entry", "id": 3, "turn": 0, "recordedAt": 9, "updatedAt": 0,
                "body": {"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "end_turn"}}),
        );

        let staged = Staged::boot(&contents).await;
        let restored = staged.transcript().await;
        assert_eq!(
            restored[0]["body"]["content"][0]["changes"][0]["_meta"],
            json!({"sh.uniji/diffChange": {"unplaced": true}}),
            "{header}"
        );
        assert_eq!(
            restored[0]["body"]["_meta"],
            json!({"sh.uniji/toolCall": {"source": {"type": "builtin"}}}),
            "{header}"
        );
        assert_eq!(
            restored[1]["body"]["_meta"],
            json!({"sh.uniji/toolCall": {"role": {"type": "task_report", "origin": "edit"}}}),
            "{header}"
        );
        assert_eq!(resumed(&contents), restored, "{header}");
        assert_eq!(staged.contents(), contents, "the file is never rewritten");
    }
}

#[tokio::test]
async fn a_newer_version_restores_what_this_build_knows_and_keeps_its_file() {
    let mut contents = format!(
        "{}\n",
        json!({"kind": "header", "version": FORMAT_VERSION + 1, "sessionId": SESSION_ID,
            "title": "Session 4", "titleN": 4, "adapter": "claude", "generation": 2,
            "createdAt": 5, "shelf": "later"})
    );
    for line in [
        json!({"kind": "entry", "id": 1, "turn": 0, "recordedAt": 7, "updatedAt": 0, "shelf": 1,
            "body": {"sessionUpdate": "agent_message", "messageId": "m",
                "content": [{"type": "text", "text": "kept"}]}}),
        json!({"kind": "shelved", "at": 8}),
        json!({"kind": "entry", "id": 2, "turn": 0, "recordedAt": 9, "updatedAt": 0,
            "body": {"sessionUpdate": "_sh.uniji/later", "x": 1}}),
        json!({"kind": "entry", "id": 3, "turn": 0, "recordedAt": 10, "updatedAt": 0,
            "body": {"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "end_turn"}}),
    ] {
        contents.push_str(&line.to_string());
        contents.push('\n');
    }

    let staged = Staged::boot(&contents).await;
    let entries: Vec<TranscriptEntry> =
        serde_json::from_value(staged.transcript().await).expect("decodes");
    assert_eq!(entries[0].body.text().as_deref(), Some("kept"));
    assert!(matches!(&entries[1].body, EntryBody::Unknown(held)
            if held.update == json!({"sessionUpdate": "_sh.uniji/later", "x": 1})));
    assert!(matches!(entries[2].body, EntryBody::TurnEnd(_)));
    assert_eq!(staged.contents(), contents);

    let transcript = staged.state.sessions.lock().await[SESSION_ID]
        .transcript
        .clone();
    record_entry(&staged.state, SESSION_ID, &transcript, agent_text("later")).await;
    assert!(
        staged.contents().starts_with(&contents),
        "its version is not lowered and its unknown record is kept"
    );
}
