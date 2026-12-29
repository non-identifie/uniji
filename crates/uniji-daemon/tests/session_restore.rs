//! The restart round trip, driven from outside the crate: a sessions directory
//! written the way the daemon writes one, read back into a session list.
//!
//! No ACP adapter, no socket, no subprocess — the restore is the thing under
//! test, and it has to be provable without an agent to talk to.

use uniji_daemon::pre_acp::text_chunk;
use uniji_daemon::restore::restore;
use uniji_daemon::session_file::{Record, SessionHeader, transcript_file_name};
use uniji_daemon::testing::{Speaker, agent_text, said, user_text};
use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::TranscriptEntry;

fn line(record: &Record) -> String {
    serde_json::to_string(record).expect("serializes")
}

fn header(session_id: &str, label_n: u64) -> String {
    line(&Record::Header(SessionHeader {
        version: uniji_daemon::stored::FORMAT_VERSION,
        session_id: session_id.to_string(),
        label: format!("Session {label_n}"),
        label_n,
        adapter: "claude".to_string(),
        generation: 1,
        created_at: 1_700_000_000 + label_n,
        acp_session_id: Some(format!("acp-{label_n}")),
        cwd: None,
        worktree: None,
        repo: None,
        notify: true,
        scripted: false,
        unattended: false,
        parent: None,
        origin: None,
        inherits_through: None,
        unfinished_turn: None,
        subagent: false,
    }))
}

fn entry(id: EntryId, role: Speaker, text: &str) -> String {
    line(
        &Record::entry(&TranscriptEntry {
            id,
            turn: 0,
            recorded_at: 0,
            updated_at: 0,
            body: match role {
                Speaker::User => user_text(text)(id),
                Speaker::Agent => agent_text(text)(id),
            },
        })
        .expect("stores"),
    )
}

fn append(entry_id: EntryId, text: &str) -> String {
    line(&Record::append(entry_id, &text_chunk(text), 0))
}

#[tokio::test]
async fn a_sessions_directory_restores_into_a_session_list_with_coalesced_transcripts() {
    let dir = tempfile::tempdir().expect("temp dir");

    // One ordinary session, streamed in three chunks the way the daemon
    // persists them.
    let streamed = [
        header("claude:1:acp-1", 1),
        entry(1, Speaker::User, "ping"),
        entry(2, Speaker::Agent, "hello"),
        append(2, " from "),
        append(2, "the agent"),
    ]
    .join("\n");
    tokio::fs::write(
        dir.path().join(transcript_file_name("claude:1:acp-1")),
        format!("{streamed}\n"),
    )
    .await
    .expect("writes");

    // A second session carrying a corrupt line, plus a session id whose
    // characters the file name has to escape.
    let damaged = [
        header("claude:2:acp-2/x", 4),
        entry(1, Speaker::User, "before"),
        "{ truncated".to_string(),
        entry(2, Speaker::Agent, "after"),
    ]
    .join("\n");
    tokio::fs::write(
        dir.path().join(transcript_file_name("claude:2:acp-2/x")),
        format!("{damaged}\n"),
    )
    .await
    .expect("writes");

    // A file predating the header line: not restorable, and not fatal.
    tokio::fs::write(
        dir.path().join("legacy.jsonl"),
        format!("{}\n", entry(1, Speaker::User, "orphan")),
    )
    .await
    .expect("writes");

    let restored = restore(dir.path()).await;

    let mut ids: Vec<&str> = restored.sessions.keys().map(String::as_str).collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        ["claude:1:acp-1", "claude:2:acp-2/x"],
        "the headerless file is skipped and the rest still restore"
    );

    let streamed = restored
        .sessions
        .get("claude:1:acp-1")
        .expect("restored session");
    assert_eq!(streamed.label, "Session 1");
    assert_eq!(streamed.adapter, "claude");
    assert_eq!(streamed.created_at, 1_700_000_001);
    let transcript = streamed.transcript.lock().await;
    let entries: Vec<(&str, String)> = transcript.iter().filter_map(said).collect();
    assert_eq!(
        entries,
        [
            ("user_message", "ping".to_string()),
            ("agent_message", "hello from the agent".to_string())
        ],
        "the three persisted chunks rehydrate as one agent message"
    );
    drop(transcript);

    let damaged = restored
        .sessions
        .get("claude:2:acp-2/x")
        .expect("restored session");
    let transcript = damaged.transcript.lock().await;
    let texts: Vec<String> = transcript
        .iter()
        .filter_map(|entry| said(entry).map(|said| said.1))
        .collect();
    assert_eq!(
        texts,
        ["before", "after"],
        "a corrupt line costs itself, not the session around it"
    );
    drop(transcript);

    assert_eq!(
        restored.next_label, 5,
        "labels resume past the highest restored one"
    );
}
