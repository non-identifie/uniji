use std::sync::Arc;

use serde_json::{Value, json};
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::prompt::IdempotencyKey;
use uniji_protocol::session::SessionMark;
use uniji_protocol::session_options::SessionConfigOption;

use super::{
    Record, SessionHeader, Transcript, append_entry, persist_entries, persist_header,
    persist_rebound, persist_rewound, record_archive_armed, record_background, record_child_report,
    record_closed, record_config, record_detached, record_entry, record_finish_notice,
    record_generated, record_mark, record_moved, record_needs_user, record_prompt, record_rename,
    record_title, record_unread, record_worktree_branch, record_worktree_kept,
    record_worktree_released, record_worktree_source, transcript_file_name, update_entry,
};
use crate::attention::{Attention, Request};
use crate::config::SessionConfig;
use crate::state::SharedState;
use crate::stored::FORMAT_VERSION;
use crate::testing::{failing_runner, harness_at};

const PINNED: &str = include_str!("../../tests/fixtures/session-bytes.jsonl");
const SESSION: &str = "stub:1:bytes";

fn body(value: Value) -> EntryBody {
    let body: EntryBody = serde_json::from_value(value).expect("a body decodes");
    assert!(
        !matches!(&body, EntryBody::Unknown(held)
            if held.update["sessionUpdate"] != "hologram"),
        "{body:?}"
    );
    body
}

pub(crate) fn bodies() -> Vec<Value> {
    vec![
        json!({"sessionUpdate": "session_message", "messageId": "m-1",
            "senderSessionId": "stub:1:a",
            "content": [
                {"type": "text", "text": "Look"},
                {"type": "resource_link", "uri": "uniji://media/YQ", "name": "a.png",
                    "_meta": {"sh.uniji/media": {"width": 4, "height": 3}}},
                {"type": "resource", "resource": {"uri": "file:///a.md", "text": "a",
                    "_meta": {"sh.uniji/resource": {"links": [
                        {"start": 0, "end": 1, "uri": "uniji://file/a.md"}]}}}}
            ],
            "_meta": {"vendor": 1, "sh.uniji/message": {
                "delivery": {"name": "Morning digest"}},
                "sh.uniji/review": {"id": "rv_1", "title": "Icons"}}}),
        json!({"sessionUpdate": "agent_message", "messageId": "m-2",
            "content": [{"type": "text", "text": "See a.rs"}],
            "_meta": {"sh.uniji/message": {"links": [
                {"start": 4, "end": 8, "uri": "uniji://file/a.rs", "line": 3, "heading": "H"}]}}}),
        json!({"sessionUpdate": "agent_thought", "messageId": "m-3",
            "content": [{"type": "text", "text": "Hmm"}],
            "_meta": {"sh.uniji/message": {"progressUpdate": true}}}),
        json!({"sessionUpdate": "tool_call_update", "toolCallId": "c-1", "title": "Edit a.rs",
            "kind": "edit", "status": "in_progress",
            "content": [{"type": "diff", "changes": [
                {"operation": "modify", "path": "/a.rs", "_meta": {"sh.uniji/diffChange": {"unplaced": true}}}]}],
            "locations": [{"path": "/a.rs", "line": 2,
                "_meta": {"sh.uniji/location": {"uri": "uniji://file/a.rs"}}}],
            "rawInput": {"b": 1.5, "a": {"_meta": {"uniji/tool_call": {"query": "kept"}}}},
            "_meta": {"sh.uniji/toolCall": {
                "source": {"type": "mcp", "server": "notes", "tool": "search", "plugin": "kit"},
                "role": {"type": "question", "declined": true, "questions": [
                    {"question": "Which?", "header": "H", "multiSelect": true, "answer": "A",
                        "options": [{"label": "A", "description": "First"}]}]},
                "steps": [{"name": "run", "kind": "execute", "title": "ls",
                    "source": {"type": "builtin"}}],
                "query": "q", "url": "https://example.com",
                "lastLine": 9, "later": true},
                "sh.uniji/review": {"id": "rv_1", "title": "Icons", "itemCount": 2,
                    "kinds": ["image"], "replaces": "rv_0", "state": "open", "postedAt": 12}}}),
        json!({"sessionUpdate": "plan_update", "plan": {"type": "items", "planId": "p-1",
            "entries": [{"content": "One", "priority": "high", "status": "pending"}]}}),
        json!({"sessionUpdate": "terminal_update", "terminalId": "t-1", "command": "ls"}),
        json!({"sessionUpdate": "compaction_update", "compactionId": "k-1", "status": "in_progress"}),
        json!({"sessionUpdate": "_sh.uniji/permission", "permissionId": "perm-1", "title": "Run ls",
            "description": "Lists", "subject": {"type": "tool_call", "toolCall": {
                "toolCallId": "c-1", "title": "ls",
                "_meta": {"sh.uniji/toolCall": {"source": {"type": "builtin"}}}}},
            "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}],
            "_meta": {"vendor": {"trace": 1}}, "requestedAt": 5}),
        json!({"sessionUpdate": "_sh.uniji/elicitation", "elicitationId": "e-1", "toolCallId": "c-1",
            "mode": "form", "message": "Which?",
            "requestedSchema": {"type": "object", "properties": {
                "q": {"type": "string", "title": "Q"},
                "q_custom": {"type": "string", "_meta": {"sh.uniji/property": {"freeTextFor": "q"}}}},
                "required": ["q"], "_meta": {"sh.uniji/form": {"order": ["q", "q_custom"]}}},
            "_meta": {"vendor": 1}, "requestedAt": 6}),
        json!({"sessionUpdate": "_sh.uniji/error", "message": "Not signed in", "code": "session_failure",
            "failure": {"category": "access", "reason": "expired", "details": "d", "actions": ["login"]}}),
        json!({"sessionUpdate": "hologram", "x": 1, "_meta": {"uniji/message": {"links": []}}}),
        json!({"sessionUpdate": "tool_call_update", "toolCallId": "c-2", "title": "Report",
            "_meta": {"sh.uniji/toolCall": {"source": {"type": "agent", "agentType": "explorer"},
                "role": {"type": "task_report", "origin": "c-1"}}}}),
        json!({"sessionUpdate": "tool_call_update", "toolCallId": "c-3", "title": "Load tools",
            "_meta": {"sh.uniji/toolCall": {"source": {"type": "skill", "name": "notes:find"},
                "role": {"type": "tool_search", "matches": 1, "loaded": [
                    {"name": "find", "source": {"type": "builtin"}}]}}}}),
        json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "end_turn"}),
    ]
}

async fn write_entries(state: &SharedState) {
    let transcript = Arc::new(Transcript::held(Vec::new()));
    let mut ids = Vec::new();
    for value in bodies() {
        ids.push(record_entry(state, SESSION, &transcript, |_| body(value)).await);
    }
    append_entry(
        state,
        SESSION,
        &transcript,
        ids[1],
        json!({"type": "resource_link", "uri": "uniji://media/Yg", "name": "b.png",
            "_meta": {"sh.uniji/media": {"width": 1}}}),
    )
    .await;
    let patches = [
        (
            1,
            json!({"_meta": {"sh.uniji/message": {"links": [
                {"start": 0, "end": 1, "uri": "uniji://file/b.rs"}]}}}),
        ),
        (
            3,
            json!({"status": "completed", "locations": null,
                "_meta": {"sh.uniji/toolCall": {"lastLine": 10}}}),
        ),
        (
            7,
            json!({"description": null, "decidedAt": 8,
                "outcome": {"outcome": "selected", "optionId": "allow"}}),
        ),
        (
            8,
            json!({"decidedAt": 9, "response": {"action": "accept", "content": {"q": "a"}}}),
        ),
    ];
    for (index, members) in patches {
        let mut next = bodies()[index].clone();
        if let (Value::Object(held), Value::Object(members)) = (&mut next, members) {
            held.extend(members);
            held.retain(|_, value| !value.is_null());
        }
        update_entry(state, SESSION, &transcript, ids[index], body(next)).await;
    }
    let key = IdempotencyKey::new("0c4ab1f2").expect("a key");
    let keyed = json!({"sessionUpdate": "user_message", "messageId": "m-9",
        "content": [{"type": "text", "text": "again"}]});
    record_prompt(state, SESSION, &transcript, Some(&key), |_| body(keyed)).await;
    let turn_end = |id: u64,
                    turn: u64,
                    recorded_at: u64,
                    updated_at: u64,
                    stop_reason: &str|
     -> TranscriptEntry {
        serde_json::from_value(json!({
            "id": id, "turn": turn, "recordedAt": recorded_at, "updatedAt": updated_at,
            "body": {"sessionUpdate": "_sh.uniji/turn_end", "stopReason": stop_reason},
        }))
        .expect("an entry decodes")
    };
    // A frozen file must restore unchanged: a turn left open is sealed by a written turn_end.
    let ended = turn_end(16, 1, 1, 0, "end_turn");
    let seeded = turn_end(40, 2, 3, 4, "cancelled");
    persist_entries(state, SESSION, &[ended, seeded]).await;
}

async fn write_the_rest(state: &SharedState) {
    let options: Vec<SessionConfigOption> = serde_json::from_value(json!([
        {"configId": "model", "name": "Model", "category": "model", "type": "select",
            "currentValue": "a", "options": [{"value": "a", "name": "A",
                "_meta": {"sh.uniji/choice": {"default": true, "recommended": true, "ladder": "F"}}}]},
        {"configId": "fast", "name": "Fast", "type": "boolean", "currentValue": true},
        {"configId": "dial", "name": "Dial", "type": "dial", "degrees": 1.5},
    ]))
    .expect("options decode");
    let mut config = SessionConfig::default();
    config.replace(options);
    record_config(state, SESSION, &config).await;
    persist_rebound(state, SESSION, "acp-2", Some("gone")).await;
    let dropped = serde_json::from_value(json!({
        "id": 40, "turn": 3, "body": {"sessionUpdate": "user_message", "messageId": "m-40", "content": []},
    }))
    .expect("an entry decodes");
    persist_rewound(state, SESSION, "acp-3", &dropped).await;
    record_rename(state, SESSION, "Mine", false).await;
    record_title(state, SESSION, "Its own", false).await;
    record_generated(state, SESSION, "Generated").await;
    record_closed(state, SESSION, Some(7)).await;
    record_closed(state, SESSION, None).await;
    for mark in [
        SessionMark::Pinned,
        SessionMark::Unmarked,
        SessionMark::SetAside,
        SessionMark::Other("later".to_string()),
    ] {
        record_mark(state, SESSION, &mark).await;
    }
    record_moved(state, SESSION, Some("stub:1:above")).await;
    record_moved(state, SESSION, None).await;
    record_detached(state, SESSION).await;
    let mut attention = Attention::default();
    attention.raise(Request::new("Sign in", None), 0);
    record_needs_user(state, SESSION, &attention).await;
    attention.withdraw();
    record_needs_user(state, SESSION, &attention).await;
    attention.raise(Request::new("Merge", Some("Checks are green".into())), 0);
    record_needs_user(state, SESSION, &attention).await;
    attention.dismiss("Merge");
    record_needs_user(state, SESSION, &attention).await;
    record_unread(state, SESSION, Some(11)).await;
    record_worktree_released(state, SESSION).await;
    record_worktree_branch(state, SESSION, "feat/a".to_string()).await;
    let dirty = crate::worktree::KeptTree {
        why: "dirty".to_string(),
        passes: false,
    };
    record_worktree_kept(state, SESSION, Some(dirty)).await;
    let source = serde_json::from_value(json!({
        "owner": "stub:1:a", "lastSeenBranch": "feat/b",
        "worktree": {"path": "/w", "branch": "feat/a", "mainCheckout": "/r"},
    }))
    .expect("a source worktree decodes");
    record_worktree_source(state, SESSION, source).await;
    let tasks = serde_json::from_value(json!([
        {"id": "t", "state": "paused", "toolCallId": "c-1", "canStop": true,
            "outputFile": "/o", "stopAsked": true},
        {"id": "u", "state": "running"},
    ]))
    .expect("kept tasks decode");
    record_background(state, SESSION, tasks).await;
    record_archive_armed(state, SESSION, true).await;
    let chunk = crate::air_tasks::ReportChunk {
        child: "child-1".to_string(),
        message_id: Some("m-1".to_string()),
        text: "Found it".to_string(),
        seq: Some(7),
    };
    record_child_report(state, SESSION, chunk).await;
    let notice = crate::finish_notice::FinishNotice {
        title: Some("Review the parser".to_string()),
        hops: 1,
        how: Some("finished its turn.".to_string()),
        sending: false,
    };
    record_finish_notice(state, SESSION, Some(&notice)).await;
}

fn normalized(contents: &str) -> String {
    let mut out = String::with_capacity(contents.len());
    let mut digits = String::new();
    for c in contents.chars().chain(['\0']) {
        if c.is_ascii_digit() {
            digits.push(c);
            continue;
        }
        out.push_str(if digits.len() == 13 { "1" } else { &digits });
        digits.clear();
        if c != '\0' {
            out.push(c);
        }
    }
    out
}

async fn written_in(version: u32) -> String {
    let dir = tempfile::tempdir().expect("a temp sessions dir");
    let (state, _events) = harness_at(
        dir.path().to_path_buf(),
        vec![("stub".to_string(), failing_runner())],
    );
    let header: SessionHeader = serde_json::from_value(json!({
        "version": version, "sessionId": SESSION, "title": "Session 1", "titleN": 1, "adapter": "stub",
        "generation": 1, "createdAt": 5, "acpSessionId": "bytes", "cwd": "/w",
        "worktree": {"path": "/w", "branch": "feat/a", "mainCheckout": "/r"},
        "repo": "r", "notify": false, "scripted": true,
    }))
    .expect("a header decodes");
    persist_header(&state, &header).await;
    write_entries(&state).await;
    write_the_rest(&state).await;

    let path = dir.path().join(transcript_file_name(SESSION));
    let written = std::fs::read_to_string(path).expect("the file was written");
    normalized(&written)
}

/// Writes `tests/corpus/<name>.jsonl`, what the daemon writes of every record kind.
#[tokio::test]
#[ignore = "run by `just freeze-session-file`"]
async fn freezes_a_session_file() {
    let name = std::env::var("UNIJI_FREEZE_SESSION_FILE").expect("a name to freeze under");
    let path = format!("tests/corpus/{name}.jsonl");
    let mut file = std::fs::File::create_new(&path).expect("a frozen file is never rewritten");
    std::io::Write::write_all(&mut file, written_in(FORMAT_VERSION).await.as_bytes())
        .expect("written");
}

#[tokio::test]
async fn every_record_kind_keeps_its_bytes() {
    let written = written_in(0).await.replacen(r#""version":0,"#, "", 1);
    if std::env::var_os("UPDATE_SESSION_BYTES").is_some() {
        std::fs::write("tests/fixtures/session-bytes.jsonl", &written).expect("written");
        return;
    }
    for (written, pinned) in written.lines().zip(PINNED.lines()) {
        assert_eq!(written, pinned);
    }
    assert_eq!(written.lines().count(), PINNED.lines().count());
    for kind in Record::KINDS {
        let tag = format!(r#"{{"kind":"{kind}""#);
        assert!(
            PINNED.lines().any(|line| line.starts_with(&tag)),
            "no pinned {kind} line"
        );
    }
}
