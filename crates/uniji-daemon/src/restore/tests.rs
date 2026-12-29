use tempfile::tempdir;

use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::prompt::IdempotencyKey;
use uniji_server::fold::minted_message_id;

use super::*;
use crate::pre_acp::text_chunk;
use crate::stored::StoredPatch;
use crate::testing::{Speaker, agent_text, user_text};
use uniji_protocol::entry::BodyPatch;
use uniji_protocol::prompt::STOP_CANCELLED;

fn message(id: EntryId, role: Speaker, text: &str) -> EntryBody {
    match role {
        Speaker::User => user_text(text)(id),
        Speaker::Agent => agent_text(text)(id),
    }
}

pub(super) fn header_line(session_id: &str, label_n: u64) -> String {
    serde_json::to_string(&Record::Header(header(session_id, label_n))).expect("serializes")
}

fn header(session_id: &str, label_n: u64) -> SessionHeader {
    SessionHeader {
        version: crate::stored::FORMAT_VERSION,
        session_id: session_id.to_string(),
        label: format!("Session {label_n}"),
        label_n,
        adapter: "claude".to_string(),
        generation: 1,
        created_at: 100 + label_n,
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
    }
}

fn entry_line(id: EntryId, role: Speaker, text: &str) -> String {
    body_line(id, message(id, role, text))
}

fn append_fixture(entry_id: EntryId, text: &str) -> String {
    serde_json::to_string(&Record::append(entry_id, &text_chunk(text), 0)).expect("serializes")
}

fn line(record: &Record) -> String {
    let mut out = serde_json::to_string(record).expect("serialises");
    out.push('\n');
    out
}

fn keyed_line(id: EntryId, key: &IdempotencyKey) -> String {
    line(
        &Record::prompt(
            &TranscriptEntry {
                id,
                turn: 0,
                recorded_at: 0,
                updated_at: 0,
                body: message(id, Speaker::User, "go"),
            },
            Some(key),
        )
        .expect("stores"),
    )
}

#[test]
fn a_rewind_forgets_the_keys_of_what_it_drops() {
    let key = |text: &str| IdempotencyKey::new(text).expect("a key");
    let file = [
        header_line("claude:1:acp-1", 1) + "\n",
        keyed_line(1, &key("kept")),
        keyed_line(2, &key("dropped")),
        line(&Record::Rewound {
            acp_session_id: "acp-2".to_string(),
            from: 2,
        }),
        entry_line(2, Speaker::User, "another") + "\n",
    ]
    .concat();

    let entries = replay(&file, "a file").expect("replays").entries;

    assert_eq!(entries.len(), 2);
    let kept = minted_message_id(1);
    assert_eq!(entries.recorded(&key("kept")), Some(kept.into()));
    assert_eq!(entries.recorded(&key("dropped")), None);
}

fn labelled(records: &[Record]) -> (String, LabelOrigin) {
    let mut file = header_line("claude:1:acp-1", 1);
    file.push('\n');
    for record in records {
        file.push_str(&line(record));
    }
    let replayed = replay(&file, "fixture").expect("has a header");
    (replayed.header.label, replayed.label_origin)
}

fn configured(id: &str) -> Record {
    let mut config = SessionConfig::default();
    config.replace(vec![
        uniji_protocol::session_options::SessionConfigOption::boolean(id, id, false),
    ]);
    Record::configured(&config).expect("stores")
}

#[tokio::test]
async fn each_adapter_seeds_what_its_newest_session_declared_at_creation() {
    let dir = tempdir().expect("tempdir");
    for (label_n, records) in [
        (1, vec![configured("old")]),
        (2, vec![configured("declared"), configured("changed")]),
    ] {
        let mut file = header_line(&format!("claude:1:acp-{label_n}"), label_n);
        file.push('\n');
        for record in &records {
            file.push_str(&line(record));
        }
        tokio::fs::write(dir.path().join(format!("{label_n}.jsonl")), file)
            .await
            .expect("writes the transcript");
    }

    let restored = restore(dir.path()).await;
    let declared = &restored.declarations["claude"];
    assert_eq!(&*declared.options()[0].config_id.0, "declared");
}

#[tokio::test]
async fn sessions_restored_with_the_same_options_share_one_copy() {
    let dir = tempdir().expect("tempdir");
    for (label_n, id) in [(1, "same"), (2, "same"), (3, "other")] {
        let mut file = header_line(&format!("claude:1:acp-{label_n}"), label_n);
        file.push('\n');
        file.push_str(&line(&configured(id)));
        tokio::fs::write(dir.path().join(format!("{label_n}.jsonl")), file)
            .await
            .expect("writes the transcript");
    }

    let restored = restore(dir.path()).await;
    let config =
        |label_n: u64| &restored.sessions[format!("claude:1:acp-{label_n}").as_str()].config;

    assert!(config(1).shares_options_with(config(2)));
    assert!(!config(1).shares_options_with(config(3)));
}

#[tokio::test]
async fn a_scripted_session_seeds_no_declaration() {
    let dir = tempdir().expect("tempdir");
    let mut plain = header_line("claude:1:acp-1", 1);
    plain.push('\n');
    plain.push_str(&line(&configured("plain")));
    let mut scripted = line(&Record::Header(SessionHeader {
        scripted: true,
        ..header("claude:1:acp-2", 2)
    }));
    scripted.push_str(&line(&configured("scripted")));
    for (name, file) in [("1.jsonl", plain), ("2.jsonl", scripted)] {
        tokio::fs::write(dir.path().join(name), file)
            .await
            .expect("writes the transcript");
    }

    let restored = restore(dir.path()).await;
    let declared = &restored.declarations["claude"];
    assert_eq!(&*declared.options()[0].config_id.0, "plain");
}

#[tokio::test]
async fn a_scripted_session_comes_back_scripted_with_its_parent() {
    let dir = tempdir().expect("tempdir");
    let scripted = line(&Record::Header(SessionHeader {
        version: crate::stored::FORMAT_VERSION,
        session_id: "claude:1:acp-1".to_string(),
        label: "Session 1".to_string(),
        label_n: 1,
        adapter: "claude".to_string(),
        generation: 1,
        created_at: 101,
        acp_session_id: Some("acp-1".to_string()),
        cwd: None,
        worktree: None,
        repo: None,
        notify: true,
        scripted: true,
        unattended: false,
        parent: Some("codex:1:acp-0".to_string()),
        origin: None,
        inherits_through: None,
        unfinished_turn: None,
        subagent: false,
    }));
    let plain = format!("{}\n", header_line("claude:1:acp-2", 2));
    for (name, file) in [("1.jsonl", scripted), ("2.jsonl", plain)] {
        tokio::fs::write(dir.path().join(name), file)
            .await
            .expect("writes the transcript");
    }

    let restored = restore(dir.path()).await;
    assert!(restored.sessions["claude:1:acp-1"].scripted);
    assert!(!restored.sessions["claude:1:acp-2"].scripted);
    assert_eq!(
        restored.sessions["claude:1:acp-1"].parent.as_deref(),
        Some("codex:1:acp-0")
    );
    assert_eq!(restored.sessions["claude:1:acp-2"].parent, None);
}

fn renamed(label: &str) -> Record {
    Record::Renamed {
        label: label.to_string(),
        generated: false,
    }
}

fn titled(title: &str) -> Record {
    Record::Titled {
        title: title.to_string(),
        prompt: false,
    }
}

#[test]
fn a_session_never_titled_comes_back_with_no_title() {
    assert_eq!(
        labelled(&[]),
        ("Session 1".to_string(), LabelOrigin::Ordinal)
    );
}

#[test]
fn an_agent_title_replaces_the_minted_ordinal() {
    assert_eq!(
        labelled(&[titled("Capital of Portugal")]),
        ("Capital of Portugal".to_string(), LabelOrigin::Titled),
    );
}

#[test]
fn the_last_agent_title_wins() {
    assert_eq!(
        labelled(&[titled("first prompt text"), titled("Capital of Portugal")]),
        ("Capital of Portugal".to_string(), LabelOrigin::Titled),
        "codex re-titles a session seconds after the turn it opened with",
    );
}

#[test]
fn a_rename_survives_every_later_agent_title() {
    assert_eq!(
        labelled(&[
            titled("Capital of Portugal"),
            renamed("Lisbon notes"),
            titled("Postgres pool timeout")
        ]),
        ("Lisbon notes".to_string(), LabelOrigin::Renamed),
        "a person said what this session is; the agent does not get to take it back",
    );
}

#[test]
fn a_generated_title_outranks_the_agent_and_yields_to_a_person() {
    let generated = |title: &str| Record::Generated {
        title: title.to_string(),
    };
    assert_eq!(
        labelled(&[generated("Fix the parser"), titled("Agent's own")]),
        ("Fix the parser".to_string(), LabelOrigin::Generated),
    );
    assert_eq!(
        labelled(&[renamed("Mine"), generated("Fix the parser")]),
        ("Mine".to_string(), LabelOrigin::Renamed),
    );
    assert_eq!(
        labelled(&[generated("first"), renamed("Mine")]),
        ("Mine".to_string(), LabelOrigin::Renamed),
    );
}

#[test]
fn a_prompt_line_yields_to_any_other_title_and_replaces_none() {
    let prompt = || Record::Titled {
        title: "Fix the parser".to_string(),
        prompt: true,
    };
    assert_eq!(
        labelled(&[prompt()]),
        ("Fix the parser".to_string(), LabelOrigin::Prompt),
    );
    assert_eq!(
        labelled(&[prompt(), titled("Agent's own")]),
        ("Agent's own".to_string(), LabelOrigin::Titled),
    );
    assert_eq!(
        labelled(&[titled("Agent's own"), prompt()]),
        ("Agent's own".to_string(), LabelOrigin::Titled),
    );
}

#[test]
fn a_generated_rename_is_a_persons_over_an_earlier_one() {
    let asked_for = Record::Renamed {
        label: "Asked for".to_string(),
        generated: true,
    };
    assert_eq!(
        labelled(&[renamed("Typed"), asked_for, titled("Agent's own")]),
        ("Asked for".to_string(), LabelOrigin::Renamed),
    );
}

#[test]
fn a_rename_after_a_rename_still_wins() {
    assert_eq!(
        labelled(&[renamed("first"), renamed("second")]),
        ("second".to_string(), LabelOrigin::Renamed),
    );
}

/// Pulls the text out of a body that carries one, panicking on a body that
/// does not — every fixture in this module is built out of messages.
fn message_text(entry: &TranscriptEntry) -> String {
    entry
        .body
        .text()
        .unwrap_or_else(|| panic!("expected a text-bearing body, got {:?}", entry.body))
}

fn body_line(id: EntryId, body: EntryBody) -> String {
    serde_json::to_string(
        &Record::entry(&TranscriptEntry {
            id,
            turn: 0,
            recorded_at: 0,
            updated_at: 0,
            body,
        })
        .expect("stores"),
    )
    .expect("serializes")
}

/// A plan and a diff come back off disk as themselves, not as the hole a
/// client would render for an entry kind it could not decode.
///
/// The reload half of the pairing rule: an entry produced at the fold is
/// only useful if a session reopened tomorrow still carries it, and the
/// live path alone cannot show that.
#[test]
fn a_plan_and_a_diff_survive_a_reload() {
    let plan = EntryBody::PlanUpdate(v2::PlanUpdate::new(v2::PlanUpdateContent::Items(
        v2::PlanItems::new(
            "plan-1",
            vec![v2::PlanEntry::new(
                "read the fold",
                v2::PlanEntryPriority::High,
                v2::PlanEntryStatus::InProgress,
            )],
        ),
    )));
    let diff = EntryBody::ToolCallUpdate(
        v2::ToolCallUpdate::new("call_1")
            .kind(v2::ToolKind::Edit)
            .content(vec![v2::ToolCallContent::from(crate::diff::text_diff(
                Path::new("/repo/src/lib.rs"),
                Some("    old();\n"),
                "    new();\n",
            ))]),
    );

    let contents = format!(
        "{}\n{}\n{}\n",
        header_line("claude:1:1", 1),
        body_line(1, plan.clone()),
        body_line(2, diff.clone()),
    );

    let Replay { entries, .. } = replay(&contents, "claude:1:1.jsonl").expect("replays");

    assert_eq!(
        entries.iter().map(|entry| &entry.body).collect::<Vec<_>>(),
        vec![&plan, &diff],
        "every field is still there, hunks included"
    );
}

#[test]
fn a_plan_patch_stored_without_its_plan_keeps_the_one_held() {
    let plan = |entries: Vec<v2::PlanEntry>| {
        EntryBody::PlanUpdate(v2::PlanUpdate::new(v2::PlanUpdateContent::Items(
            v2::PlanItems::new("plan-1", entries),
        )))
    };
    let step = v2::PlanEntry::new(
        "read the fold",
        v2::PlanEntryPriority::High,
        v2::PlanEntryStatus::Pending,
    );
    let file = [
        header_line("claude:1:1", 1),
        body_line(1, plan(vec![step])),
        r#"{"kind":"update","entryId":1,"patch":{"sessionUpdate":"plan_update","plan":{"type":"items","planId":"plan-1","entries":[]}},"at":5}"#.to_string(),
        r#"{"kind":"update","entryId":1,"patch":{"sessionUpdate":"plan_update","plan":{"type":"markdown","planId":"plan-2","content":""}},"at":5}"#.to_string(),
        r#"{"kind":"update","entryId":1,"patch":{"sessionUpdate":"plan_update","_meta":{"agent.example/k":1}},"at":6}"#.to_string(),
    ]
    .join("\n");

    let Replay { entries, .. } = replay(&file, "fixture").expect("has a header");

    let EntryBody::PlanUpdate(mut next) = plan(Vec::new()) else {
        panic!("a plan");
    };
    next.meta = serde_json::json!({"agent.example/k": 1})
        .as_object()
        .cloned();
    assert_eq!(entries[0].body, EntryBody::PlanUpdate(next));
    assert_eq!(entries[0].updated_at, 6);
}

/// The trap the task calls out: the disk carries one line per streamed
/// chunk, and a line-by-line replay would turn one agent message into a
/// run of one-token entries.
#[test]
fn streamed_chunks_re_coalesce_into_one_entry() {
    let file = [
        header_line("claude:1:acp-1", 1),
        entry_line(1, Speaker::User, "ping"),
        entry_line(2, Speaker::Agent, "hello"),
        append_fixture(2, " from "),
        append_fixture(2, "the stub"),
    ]
    .join("\n");

    let Replay {
        header, entries, ..
    } = replay(&file, "fixture").expect("has a header");

    assert_eq!(header.session_id, "claude:1:acp-1");
    assert_eq!(entries.len(), 2, "got {entries:?}");
    assert_eq!(
        message_text(&entries[1]),
        "hello from the stub",
        "the three persisted chunks are one message"
    );
}

/// The case that cannot even be expressed while an append means "the last
/// entry": a continuation landing on an entry something else has followed.
#[test]
fn an_append_lands_on_the_entry_it_names_not_the_last_one() {
    let file = [
        header_line("claude:1:acp-1", 1),
        entry_line(1, Speaker::Agent, "thinking"),
        entry_line(2, Speaker::User, "interrupt"),
        append_fixture(1, " out loud"),
    ]
    .join("\n");

    let Replay { entries, .. } = replay(&file, "fixture").expect("has a header");

    assert_eq!(entries.len(), 2, "got {entries:?}");
    assert_eq!(message_text(&entries[0]), "thinking out loud");
    assert_eq!(
        message_text(&entries[1]),
        "interrupt",
        "the later entry is untouched"
    );
}

/// A transcript written before entries had ids: flat `{role, text}` lines
/// and a bare `append`, which could only have meant the entry most recently
/// recorded.
#[test]
fn a_transcript_written_before_ids_keeps_its_text_and_gets_them_minted() {
    let file = [
        header_line("claude:1:acp-1", 1),
        r#"{"kind":"entry","role":"user","text":"ping"}"#.to_string(),
        r#"{"kind":"entry","role":"agent","text":"hello"}"#.to_string(),
        r#"{"kind":"append","text":" from the stub"}"#.to_string(),
    ]
    .join("\n");

    let Replay { entries, .. } = replay(&file, "fixture").expect("has a header");

    assert_eq!(entries.len(), 2, "got {entries:?}");
    assert_eq!(message_text(&entries[1]), "hello from the stub");
    assert_eq!((entries[0].id, entries[1].id), (1, 2), "ids are minted");
}

/// A file written across the change carries entries from before ids and,
/// after them, entries the daemon numbered from where its own replay left
/// off. A mint that counted rather than tracked the maximum would collide.
#[test]
fn ids_minted_at_replay_do_not_collide_with_ids_already_on_disk() {
    let file = [
        header_line("claude:1:acp-1", 1),
        r#"{"kind":"entry","role":"user","text":"ping"}"#.to_string(),
        entry_line(2, Speaker::Agent, "pong"),
        r#"{"kind":"entry","role":"user","text":"again"}"#.to_string(),
    ]
    .join("\n");

    let Replay { entries, .. } = replay(&file, "fixture").expect("has a header");

    let ids: Vec<EntryId> = entries.iter().map(|entry| entry.id).collect();
    assert_eq!(
        ids,
        vec![1, 2, 3],
        "the mint continues past what disk already carries"
    );
}

#[test]
fn a_corrupt_line_is_skipped_and_the_rest_survives() {
    let file = [
        header_line("claude:1:acp-1", 1),
        entry_line(1, Speaker::User, "before"),
        "{not json at all".to_string(),
        entry_line(2, Speaker::Agent, "after"),
    ]
    .join("\n");

    let Replay { entries, .. } = replay(&file, "fixture").expect("has a header");

    let texts: Vec<String> = entries.iter().map(message_text).collect();
    assert_eq!(texts, ["before", "after"]);
}

/// A file truncated mid-write can end on a partial line. It must cost that
/// line, not the session.
#[test]
fn a_truncated_final_line_costs_only_itself() {
    let file = format!(
        "{}\n{}\n{{\"kind\":\"ent",
        header_line("claude:1:acp-1", 1),
        entry_line(1, Speaker::User, "kept")
    );

    let Replay { entries, .. } = replay(&file, "fixture").expect("has a header");

    assert_eq!(entries.len(), 1);
    assert_eq!(message_text(&entries[0]), "kept");
}

#[test]
fn a_file_with_no_header_is_not_restored() {
    let file = entry_line(1, Speaker::User, "orphan");

    assert!(
        replay(&file, "fixture").is_none(),
        "a headerless file has no label or creation time to restore"
    );
}

#[tokio::test]
async fn the_session_list_and_labels_come_back() {
    let dir = tempdir().expect("temp dir");
    for (id, label_n) in [("claude:1:acp-1", 1), ("claude:1:acp-2", 7)] {
        let file = [header_line(id, label_n), entry_line(1, Speaker::User, "hi")].join("\n");
        tokio::fs::write(
            dir.path()
                .join(crate::session_file::transcript_file_name(id)),
            file,
        )
        .await
        .expect("writes");
    }

    let restored = restore(dir.path()).await;

    assert_eq!(restored.sessions.len(), 2);
    let entry = restored.sessions.get("claude:1:acp-2").expect("restored");
    assert_eq!(
        entry.label, "Session 7",
        "the original label, not a new one"
    );
    assert_eq!(entry.adapter, "claude");
    assert!(
        entry.prompt_tx.is_none(),
        "a restored session is not bound to an ACP session yet"
    );
    assert_eq!(
        restored.next_label, 8,
        "numbering resumes past the highest restored label"
    );
}

#[tokio::test]
async fn a_session_nobody_opened_holds_no_entries_until_read() {
    let id = "claude:1:acp-unopened";
    let lines = [
        header_line(id, 1),
        entry_line(1, Speaker::User, "first"),
        entry_line(2, Speaker::User, "second"),
    ];
    let (_dir, restored) = restored_from(id, &lines).await;

    let entry = restored.sessions.get(id).expect("restored");
    assert!(!entry.transcript.is_held().await);
    assert_eq!(entry.transcript.headline().await.as_deref(), Some("second"));

    let texts: Vec<String> = entry
        .transcript
        .lock()
        .await
        .iter()
        .filter_map(|entry| entry.body.text())
        .collect();
    assert_eq!(texts, ["first", "second"]);
    assert!(entry.transcript.is_held().await);
}

#[tokio::test]
async fn an_idle_transcript_is_released_and_read_back_whole() {
    let id = "claude:1:acp-idle";
    let lines = [header_line(id, 1), entry_line(1, Speaker::User, "kept")];
    let (_dir, restored) = restored_from(id, &lines).await;
    let transcript = &restored.sessions.get(id).expect("restored").transcript;
    let before = transcript.lock().await.clone();

    assert!(!transcript.release_if_idle(std::time::Duration::from_secs(60)));
    assert!(transcript.release_if_idle(std::time::Duration::ZERO));
    assert!(!transcript.is_held().await);
    assert_eq!(transcript.headline().await.as_deref(), Some("kept"));
    assert_eq!(**transcript.lock().await, before);
}

#[tokio::test]
async fn a_transcript_that_cannot_be_read_back_is_read_again_by_the_next_lock() {
    use std::os::unix::fs::PermissionsExt as _;

    let id = "claude:1:acp-unreadable";
    let lines = [header_line(id, 1), entry_line(1, Speaker::User, "kept")];
    let (dir, restored) = restored_from(id, &lines).await;
    let transcript = &restored.sessions.get(id).expect("restored").transcript;
    let path = dir
        .path()
        .join(crate::session_file::transcript_file_name(id));
    let mode = std::fs::metadata(&path).expect("the file").permissions();

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).expect("chmod");
    assert!(transcript.lock().await.is_empty());
    assert!(!transcript.is_held().await, "a failed read is not kept");
    assert_eq!(transcript.headline().await.as_deref(), Some("kept"));

    std::fs::set_permissions(&path, mode).expect("chmod back");
    let texts: Vec<String> = transcript
        .lock()
        .await
        .iter()
        .filter_map(|entry| entry.body.text())
        .collect();
    assert_eq!(texts, ["kept"]);
}

fn stamped(id: EntryId, recorded_at: u64, body: serde_json::Value) -> String {
    let body = serde_json::from_value(body).expect("a body");
    line(
        &Record::entry(&TranscriptEntry {
            id,
            turn: 4,
            recorded_at,
            updated_at: 0,
            body,
        })
        .expect("stores"),
    )
}

async fn restored_from(id: &str, lines: &[String]) -> (tempfile::TempDir, Restored) {
    let dir = tempdir().expect("temp dir");
    let path = dir
        .path()
        .join(crate::session_file::transcript_file_name(id));
    tokio::fs::write(&path, lines.join("\n") + "\n")
        .await
        .expect("writes");
    let restored = restore(dir.path()).await;
    (dir, restored)
}

fn call_with(status: &str, id: EntryId, recorded_at: u64) -> String {
    stamped(
        id,
        recorded_at,
        serde_json::json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "call-1",
            "title": "cargo build",
            "status": status,
        }),
    )
}

pub(super) fn running_call(id: EntryId, recorded_at: u64) -> String {
    call_with("in_progress", id, recorded_at)
}

fn turn_end(id: EntryId, recorded_at: u64, stop_reason: &str) -> String {
    stamped(
        id,
        recorded_at,
        serde_json::json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": stop_reason}),
    )
}

#[tokio::test]
async fn a_turn_a_restart_cut_off_ends_cancelled_and_stays_ended() {
    let id = "claude:1:acp-cut";
    let lines = [header_line(id, 1), running_call(1, 1_700_000_000)];
    let (dir, restored) = restored_from(id, &lines).await;

    let entry = restored.sessions.get(id).expect("restored");
    let transcript = entry.transcript.lock().await.clone();
    let [call, end] = transcript.as_slice() else {
        panic!("the call and the turn's end, got {transcript:?}");
    };
    assert!(matches!(
        &end.body,
        EntryBody::TurnEnd(end) if end.stop_reason == STOP_CANCELLED
    ));
    assert_eq!((end.id, end.turn), (2, 4), "it closes the turn it cut off");
    assert_eq!(
        end.recorded_at, 1_700_000_000,
        "dated by the turn, not by the restart"
    );
    assert_eq!(entry.last_activity_at, Some(1_700_000_000));
    assert!(matches!(
        &call.body,
        EntryBody::ToolCallUpdate(call)
            if call.status.value() == Some(&v2::ToolCallStatus::Cancelled)
    ));
    assert_eq!(restored.sequences.get(id), Some(&4), "two records written");
    let path = dir
        .path()
        .join(crate::session_file::transcript_file_name(id));
    let on_disk = tokio::fs::read_to_string(&path).await.expect("reads");
    assert!(
        on_disk.trim_end().ends_with(
            r#""body":{"sessionUpdate":"_sh.uniji/turn_end","stopReason":"cancelled"}}"#
        ),
        "{on_disk}"
    );

    let again = restore(dir.path()).await;
    let reread = again.sessions.get(id).expect("restored");
    assert_eq!(**reread.transcript.lock().await, transcript);
    assert_eq!(again.sequences.get(id), Some(&4), "nothing written twice");
}

#[tokio::test]
async fn a_cut_off_turn_stays_open_until_settled() {
    let id = "claude:1:acp-cut";
    let dir = tempdir().expect("temp dir");
    let path = dir
        .path()
        .join(crate::session_file::transcript_file_name(id));
    let lines = [header_line(id, 1), running_call(1, 1_700_000_000)];
    tokio::fs::write(&path, lines.join("\n") + "\n")
        .await
        .expect("writes");

    let (restored, unsettled) = restore_unsettled(dir.path()).await;
    assert!(unsettled.contains_key(id));
    assert_eq!(restored.sequences.get(id), Some(&2), "nothing written yet");
    let (state, _events) =
        crate::testing::harness_keeping_tokens(dir.path().to_path_buf(), Vec::new());
    state.sequences.seed(restored.sequences.clone()).await;
    let on_disk = tokio::fs::read_to_string(&path).await.expect("reads");

    assert_eq!(
        tokio::fs::read_to_string(&path).await.expect("reads"),
        on_disk,
        "restoring writes nothing"
    );

    settle_restored(&state, unsettled).await;
    let again = restore(dir.path()).await;
    let reread = again.sessions.get(id).expect("restored");
    assert!(matches!(
        reread.transcript.lock().await.last().map(|entry| &entry.body),
        Some(EntryBody::TurnEnd(end)) if end.stop_reason == STOP_CANCELLED
    ));
    assert_eq!(state.sequences.session(id).await.current().await, 4);
}

fn compared(entry: &SessionEntry) -> String {
    format!(
        "{:?}",
        (
            (&entry.label, &entry.label_origin, entry.label_n),
            (&entry.adapter, entry.generation, entry.created_at),
            (&entry.acp_session_id, &entry.cwd, &entry.repo),
            (&entry.worktree, &entry.source_worktree, entry.errored),
            (&entry.config, entry.archived_at, &entry.mark),
            (entry.unread_since, &entry.pending_archive, &entry.attention),
            (entry.last_activity_at, entry.last_prompt_at),
            (entry.notify, entry.scripted, &entry.pending_context_lost),
        )
    )
}

/// Every shape restore reads, with duplicate ids and declaration ties whose
/// winner directory order decides, in files that take unequal time to replay.
async fn every_shape(dir: &Path) {
    for n in 1..=24_u64 {
        let id = format!("claude:{n}:acp-{n}");
        let mut lines = vec![header_line(&id, n)];
        let padding = if n % 2 == 0 { 400 } else { 1 };
        lines.extend((1..=padding).map(|at| entry_line(at, Speaker::User, "hello")));
        lines.push(append_fixture(padding, " there"));
        let last = padding + 1;
        match n % 8 {
            0 => lines.push(turn_end(last, 5, "end_turn")),
            1 => lines.push(running_call(last, 6)),
            2 => lines.extend([running_call(last, 6), armed(true)]),
            3 => lines.push(
                line(&Record::Archived { archived_at: 9 })
                    .trim()
                    .to_string(),
            ),
            4 => lines.push(line(&renamed("Renamed")).trim().to_string()),
            5 => lines.push(line(&titled("Titled")).trim().to_string()),
            6 => lines.push(line(&configured(&format!("o{n}"))).trim().to_string()),
            _ => lines.extend([
                running_call(last, 6),
                turn_end(last + 1, 7, "end_turn"),
                "not json".to_string(),
            ]),
        }
        let tail = if n % 5 == 0 { "" } else { "\n" };
        let file = lines.join("\n") + tail;
        let path = dir.join(crate::session_file::transcript_file_name(&id));
        tokio::fs::write(path, &file).await.expect("writes");
        if n % 4 == 0 {
            let twin = file.replace(&format!("Session {n}"), "Twin");
            let path = dir.join(format!("twin-{n}.jsonl"));
            tokio::fs::write(path, twin).await.expect("writes");
        }
    }
    let headless = entry_line(1, Speaker::User, "no header") + "\n";
    for (name, contents) in [("headless.jsonl", headless.as_str()), ("notes.txt", "skip")] {
        tokio::fs::write(dir.join(name), contents)
            .await
            .expect("writes");
    }
    tokio::fs::write(dir.join("not-text.jsonl"), [0xff, 0xfe])
        .await
        .expect("writes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_concurrent_restore_reads_what_a_serial_one_does() {
    let dir = tempdir().expect("temp dir");
    every_shape(dir.path()).await;
    let mut repos = RestoredRepos::default();

    let (together, left_together) = restore_at(dir.path(), REPLAYS_AT_ONCE, &mut repos).await;
    let (one_by_one, left_one_by_one) = restore_at(dir.path(), 1, &mut repos).await;

    assert_eq!(one_by_one.sessions.len(), 24);
    assert!(!left_one_by_one.is_empty());
    assert!(!one_by_one.declarations.is_empty());
    assert_eq!(left_together, left_one_by_one);
    assert_eq!(together.next_label, one_by_one.next_label);
    assert_eq!(together.generations, one_by_one.generations);
    assert_eq!(together.sequences, one_by_one.sequences);
    assert_eq!(together.declarations, one_by_one.declarations);
    assert_eq!(together.sessions.len(), one_by_one.sessions.len());
    for (id, serial) in &one_by_one.sessions {
        let concurrent = &together.sessions[id];
        assert_eq!(compared(concurrent), compared(serial), "{id}");
        assert_eq!(
            **concurrent.transcript.lock().await,
            **serial.transcript.lock().await,
            "{id}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replays_overlap_up_to_the_bound_and_keep_their_order() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let running = Arc::new(AtomicUsize::new(0));
    let most = Arc::new(AtomicUsize::new(0));
    let met = Arc::new(tokio::sync::Barrier::new(4));
    let results = at_once(4, 0..16_usize, |n| {
        let (running, most, met) = (running.clone(), most.clone(), met.clone());
        async move {
            most.fetch_max(running.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            met.wait().await;
            running.fetch_sub(1, Ordering::SeqCst);
            n
        }
    })
    .await;

    assert_eq!(results, (0..16).map(Some).collect::<Vec<_>>());
    assert_eq!(most.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn a_replay_that_panics_costs_only_its_own_file() {
    let results = at_once(2, 0..3_usize, |n| async move {
        assert_ne!(n, 1, "this file's replay panics");
        n
    })
    .await;
    assert_eq!(results, [Some(0), None, Some(2)]);
}

#[tokio::test]
async fn headers_without_a_repo_ask_git_once_per_directory() {
    let dir = tempdir().expect("temp dir");
    let project = tempdir().expect("temp dir");
    for n in 1..=6_u64 {
        let cwd = project.path().join(if n % 2 == 0 { "." } else { "gone" });
        let Ok(Record::Header(mut header)) =
            serde_json::from_str(&header_line(&format!("claude:1:acp-{n}"), n))
        else {
            panic!("a header line");
        };
        header.cwd = Some(cwd);
        header.repo = (n == 6).then(|| "kept".to_string());
        let path = dir.path().join(format!("{n}.jsonl"));
        tokio::fs::write(path, line(&Record::Header(header)))
            .await
            .expect("writes");
    }
    let mut repos = RestoredRepos::default();

    let (restored, _) = restore_at(dir.path(), REPLAYS_AT_ONCE, &mut repos).await;

    assert_eq!(repos.lookups(), 1);
    assert_eq!(
        restored.sessions["claude:1:acp-6"].repo.as_deref(),
        Some("kept")
    );
}

fn armed(armed: bool) -> String {
    line(&Record::ArchiveArmed { armed })
}

#[tokio::test]
async fn an_arm_on_a_turn_a_restart_cut_off_is_restored() {
    let id = "claude:1:acp-armed";
    let dir = tempdir().expect("temp dir");
    let path = dir
        .path()
        .join(crate::session_file::transcript_file_name(id));
    let lines = [header_line(id, 1), running_call(1, 1), armed(true)];
    tokio::fs::write(&path, lines.join("\n") + "\n")
        .await
        .expect("writes");

    let (restored, _unsettled) = restore_unsettled(dir.path()).await;

    assert!(restored.sessions[id].is_archive_armed());
}

#[tokio::test]
async fn a_turn_end_after_the_arm_leaves_it_disarmed() {
    let id = "claude:1:acp-armed";
    let lines = [
        header_line(id, 1),
        running_call(1, 1),
        armed(true),
        turn_end(2, 2, "end_turn"),
    ];

    let (_dir, restored) = restored_from(id, &lines).await;

    assert!(!restored.sessions[id].is_archive_armed());
}

#[tokio::test]
async fn a_cut_off_turn_closed_as_cancelled_leaves_it_disarmed() {
    let id = "claude:1:acp-armed";
    let lines = [header_line(id, 1), running_call(1, 1), armed(true)];

    let (dir, restored) = restored_from(id, &lines).await;

    assert!(!restored.sessions[id].is_archive_armed());
    assert!(!restore(dir.path()).await.sessions[id].is_archive_armed());
}

#[tokio::test]
async fn a_finished_turn_is_left_as_it_ended() {
    let id = "claude:1:acp-done";
    let lines = [
        header_line(id, 1),
        call_with("completed", 1, 1),
        turn_end(2, 2, "end_turn"),
    ];
    let (_dir, restored) = restored_from(id, &lines).await;

    let entry = restored.sessions.get(id).expect("restored");
    assert_eq!(entry.transcript.lock().await.len(), 2);
    assert_eq!(restored.sequences.get(id), Some(&3));
}

#[tokio::test]
async fn background_work_a_restart_killed_ends_cancelled_and_stays_ended() {
    let id = "claude:1:acp-background";
    let lines = [
        header_line(id, 1),
        running_call(1, 100),
        turn_end(2, 200, "end_turn"),
    ];
    let (dir, restored) = restored_from(id, &lines).await;

    let entry = restored.sessions.get(id).expect("restored");
    let transcript = entry.transcript.lock().await.clone();
    let [call, clean, end] = transcript.as_slice() else {
        panic!("the call, its turn's end and the cut-off's, got {transcript:?}");
    };
    assert!(matches!(
        &call.body,
        EntryBody::ToolCallUpdate(call)
            if call.status.value() == Some(&v2::ToolCallStatus::Cancelled)
    ));
    assert!(matches!(
        &clean.body,
        EntryBody::TurnEnd(end) if end.stop_reason == "end_turn"
    ));
    assert!(matches!(
        &end.body,
        EntryBody::TurnEnd(end) if end.stop_reason == STOP_CANCELLED
    ));
    assert_eq!(
        (end.id, end.turn),
        (3, clean.turn + 1),
        "a turn of its own, so the clean one keeps its single end"
    );
    assert_eq!(end.recorded_at, 200);
    assert_eq!(restored.sequences.get(id), Some(&5), "two records written");

    let again = restore(dir.path()).await;
    let reread = again.sessions.get(id).expect("restored");
    assert_eq!(**reread.transcript.lock().await, transcript);
    assert_eq!(again.sequences.get(id), Some(&5), "nothing written twice");
}

#[tokio::test]
async fn background_work_is_cut_off_only_after_a_clean_turn() {
    let id = "claude:1:acp-stopped";
    let lines = [
        header_line(id, 1),
        running_call(1, 1),
        turn_end(2, 2, "max_tokens"),
    ];
    let (_dir, restored) = restored_from(id, &lines).await;

    let entry = restored.sessions.get(id).expect("restored");
    assert_eq!(entry.transcript.lock().await.len(), 2);
    assert_eq!(restored.sequences.get(id), Some(&3));
}

#[tokio::test]
async fn a_closed_session_is_not_read_as_cut_off() {
    let id = "claude:1:acp-closed";
    let closed = line(&Record::Archived { archived_at: 5 });
    let lines = [header_line(id, 1), running_call(1, 1), closed];
    let (_dir, restored) = restored_from(id, &lines).await;

    let entry = restored.sessions.get(id).expect("restored");
    assert_eq!(entry.transcript.lock().await.len(), 1);
}

/// `recorded_at: 0` is [`TranscriptEntry::recorded_at`]'s own "unknown" —
/// written before the field existed — and downstream duration arithmetic
/// on a 1970 timestamp is silently enormous. A restored session must say
/// it has no activity, not report some the day Unix time began.
///
/// `entry_line` always writes `recorded_at: 0`, which is what makes it fit
/// this fixture without a new helper.
#[tokio::test]
async fn a_recorded_at_of_zero_restores_to_no_last_activity() {
    let dir = tempdir().expect("temp dir");
    let id = "claude:1:acp-3";
    let file = [header_line(id, 3), entry_line(1, Speaker::User, "hi")].join("\n");
    tokio::fs::write(
        dir.path()
            .join(crate::session_file::transcript_file_name(id)),
        file,
    )
    .await
    .expect("writes");

    let restored = restore(dir.path()).await;
    let entry = restored.sessions.get(id).expect("restored");
    assert_eq!(
        entry.last_activity_at, None,
        "0 must decode as unknown, not as the epoch"
    );
}

/// Seeded from the *last* entry, not the first — matching what a live
/// session's own bookkeeping does: every call to `record_entry` overwrites
/// the field with the entry it just recorded, so a restart must not
/// regress it to whichever entry happened to be recorded first.
#[tokio::test]
async fn last_activity_seeds_from_the_last_entry_not_the_first() {
    let dir = tempdir().expect("temp dir");
    let id = "claude:1:acp-4";
    let file = [
        header_line(id, 4),
        serde_json::to_string(
            &Record::entry(&TranscriptEntry {
                id: 1,
                turn: 0,
                recorded_at: 1_700_000_000,
                updated_at: 0,
                body: message(1, Speaker::User, "first"),
            })
            .expect("stores"),
        )
        .expect("serializes"),
        serde_json::to_string(
            &Record::entry(&TranscriptEntry {
                id: 2,
                turn: 0,
                recorded_at: 1_700_000_555,
                updated_at: 0,
                body: message(2, Speaker::Agent, "second"),
            })
            .expect("stores"),
        )
        .expect("serializes"),
    ]
    .join("\n");
    tokio::fs::write(
        dir.path()
            .join(crate::session_file::transcript_file_name(id)),
        file,
    )
    .await
    .expect("writes");

    let restored = restore(dir.path()).await;
    let entry = restored.sessions.get(id).expect("restored");
    assert_eq!(
        entry.last_activity_at,
        Some(1_700_000_555),
        "the last entry's time, not the first"
    );
}

/// The pre-restore behaviour, kept: an absent sessions dir boots an empty
/// daemon rather than refusing to start.
#[tokio::test]
async fn a_missing_sessions_dir_restores_nothing() {
    let restored = restore(Path::new("/nonexistent/uniji-restore-test")).await;

    assert!(restored.sessions.is_empty());
    assert_eq!(restored.next_label, 1);
}

/// The criterion the whole widening turns on: once a tool call can land
/// between a streamed message and its continuation, a fold that means
/// "the last entry" misattributes agent prose onto the call.
#[tokio::test]
async fn an_agent_message_interleaved_with_a_tool_call_keeps_its_continuation() {
    let contents = [
        line(&Record::Header(SessionHeader {
            version: crate::stored::FORMAT_VERSION,
            session_id: "stub:interleaved".to_string(),
            label: "Session 1".to_string(),
            label_n: 1,
            adapter: "stub".to_string(),
            generation: 1,
            created_at: 0,
            acp_session_id: None,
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
        })),
        format!("{}\n", entry_line(1, Speaker::Agent, "Reading ")),
        format!(
            "{}\n",
            body_line(
                2,
                EntryBody::ToolCallUpdate(
                    v2::ToolCallUpdate::new("call_1")
                        .title("Read src/lib.rs")
                        .kind(v2::ToolKind::Read)
                        .status(v2::ToolCallStatus::Pending),
                ),
            )
        ),
        format!("{}\n", append_fixture(1, "the file now.")),
    ]
    .join("");

    let Replay { entries, .. } = replay(&contents, "interleaved").expect("replays");

    assert_eq!(
        message_text(&entries[0]),
        "Reading the file now.",
        "the continuation belongs to the message, not the call between them"
    );
    assert!(matches!(entries[1].body, EntryBody::ToolCallUpdate(_)));
}

/// The restored entry must hold the same two times the live fold left on
/// it: when it was opened, and when its last chunk landed. A restart that
/// came back with only the first would make "when did this message
/// finish" answerable during a session and unanswerable after it — the
/// disagreement between a resumed transcript and a reopened one that the
/// whole replay design exists to rule out.
#[tokio::test]
async fn a_restored_entry_carries_when_it_last_grew() {
    let contents = [
        line(&Record::Header(SessionHeader {
            version: crate::stored::FORMAT_VERSION,
            session_id: "stub:stamps".to_string(),
            label: "Session 1".to_string(),
            label_n: 1,
            adapter: "stub".to_string(),
            generation: 1,
            created_at: 0,
            acp_session_id: None,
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
        })),
        line(
            &Record::entry(&TranscriptEntry {
                id: 1,
                turn: 0,
                recorded_at: 1_700_000_000_000,
                updated_at: 0,
                body: message(1, Speaker::Agent, "Reading "),
            })
            .expect("stores"),
        ),
        line(&Record::append(1, &text_chunk("the "), 1_700_000_000_400)),
        line(&Record::Append {
            entry_id: 1,
            text: Some("file.".to_string()),
            content: None,
            at: 1_700_000_001_900,
        }),
    ]
    .join("");

    let Replay { entries, .. } = replay(&contents, "stamps").expect("replays");

    assert_eq!(entries[0].recorded_at, 1_700_000_000_000);
    assert_eq!(message_text(&entries[0]), "Reading the file.");
    assert_eq!(
        entries[0].updated_at, 1_700_000_001_900,
        "the last chunk's stamp, not the first's and not the entry's"
    );
}

/// A continuation the file cannot place moves no stamp. Folding one onto
/// whichever entry happened to be nearby would report growth that entry
/// never took, and the reading is unrecoverable once written.
#[tokio::test]
async fn a_dropped_continuation_moves_no_stamp() {
    let contents = [
        line(&Record::Header(SessionHeader {
            version: crate::stored::FORMAT_VERSION,
            session_id: "stub:orphan".to_string(),
            label: "Session 1".to_string(),
            label_n: 1,
            adapter: "stub".to_string(),
            generation: 1,
            created_at: 0,
            acp_session_id: None,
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
        })),
        line(
            &Record::entry(&TranscriptEntry {
                id: 1,
                turn: 0,
                recorded_at: 1_700_000_000_000,
                updated_at: 0,
                body: message(1, Speaker::Agent, "hello"),
            })
            .expect("stores"),
        ),
        line(&Record::append(9, &text_chunk("orphan"), 1_700_000_009_000)),
    ]
    .join("");

    let Replay { entries, .. } = replay(&contents, "orphan").expect("replays");

    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].updated_at, 0, "nothing grew, so nothing moved");
}

/// A tool call replays as the daemon last held it: updates apply in order,
/// last one wins.
#[tokio::test]
async fn a_tool_calls_updates_replay_in_order() {
    let call = |status, output: &[&str]| {
        EntryBody::ToolCallUpdate(
            v2::ToolCallUpdate::new("call_1")
                .title("Read src/lib.rs")
                .kind(v2::ToolKind::Read)
                .status(status)
                .content(
                    output
                        .iter()
                        .map(|text| v2::ToolCallContent::from(*text))
                        .collect::<Vec<_>>(),
                ),
        )
    };
    let update = |held: &EntryBody, next: &EntryBody, at| Record::Update {
        entry_id: 1,
        body: None,
        patch: BodyPatch::between(held, next).as_ref().map(StoredPatch::of),
        at,
    };
    let pending = call(v2::ToolCallStatus::Pending, &[]);
    let running = call(v2::ToolCallStatus::InProgress, &[]);
    let done = call(v2::ToolCallStatus::Completed, &["fn main() {}"]);

    let contents = [
        line(&Record::Header(SessionHeader {
            version: crate::stored::FORMAT_VERSION,
            session_id: "stub:updates".to_string(),
            label: "Session 1".to_string(),
            label_n: 1,
            adapter: "stub".to_string(),
            generation: 1,
            created_at: 0,
            acp_session_id: None,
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
        })),
        line(
            &Record::entry(&TranscriptEntry {
                id: 1,
                turn: 0,
                recorded_at: 1_700_000_000,
                updated_at: 0,
                body: pending.clone(),
            })
            .expect("stores"),
        ),
        line(&update(&pending, &running, 1_700_000_001)),
        line(&update(&running, &done, 1_700_000_002)),
    ]
    .join("");

    let Replay { entries, .. } = replay(&contents, "updates").expect("replays");
    assert_eq!(entries[0].body, done);
    assert_eq!(entries[0].updated_at, 1_700_000_002);
    // A duration is computed from `recorded_at`, so an update must leave it at the start.
    assert_eq!(
        entries[0].recorded_at, 1_700_000_000,
        "an update must not restamp the entry it mutates"
    );
}

#[test]
fn a_patch_the_body_refuses_moves_no_stamp() {
    let contents = [
        header_line("claude:1:acp-1", 1),
        entry_line(1, Speaker::Agent, "hello"),
        r#"{"kind":"update","entryId":1,"patch":{"sessionUpdate":"tool_call_update","toolCallId":"c"},"at":9}"#.to_string(),
    ]
    .join("\n");

    let Replay { entries, .. } = replay(&contents, "refused").expect("replays");

    assert_eq!(entries[0].body, message(1, Speaker::Agent, "hello"));
    assert_eq!(entries[0].updated_at, 0);
}

#[test]
fn a_pre_acp_body_update_replaces_the_lifted_body_whole() {
    let contents = concat!(
        r#"{"kind":"header","sessionId":"s","title":"Session 1","titleN":1,"adapter":"stub","generation":1,"createdAt":0,"cwd":"/repo"}"#,
        "\n",
        r#"{"kind":"entry","id":1,"body":{"kind":"tool_call","tool_call_id":"c","title":"Read","tool_kind":"read","status":"pending","output":["partial"],"locations":["src/a.rs"]}}"#,
        "\n",
        r#"{"kind":"update","entryId":1,"body":{"kind":"tool_call","tool_call_id":"c","title":"Read","tool_kind":"read","status":"unknown_state","output":[],"locations":["src/a.rs"]},"at":7}"#,
        "\n",
    );

    let Replay { entries, .. } = replay(contents, "old-update").expect("replays");

    let held = serde_json::to_value(&entries[0].body).expect("serialises");
    assert_eq!(
        held,
        serde_json::json!({
            "sessionUpdate": "tool_call_update", "toolCallId": "c", "title": "Read",
            "kind": "read", "content": [], "locations": [{"path": "/repo/src/a.rs"}]
        }),
        "replaced, not merged: the status the old body dropped is gone"
    );
    assert_eq!(entries[0].updated_at, 7);
}

#[test]
fn a_pre_acp_text_chunk_aimed_at_a_tool_call_is_dropped() {
    let contents = concat!(
        r#"{"kind":"header","sessionId":"s","title":"Session 1","titleN":1,"adapter":"stub","generation":1,"createdAt":0}"#,
        "\n",
        r#"{"kind":"entry","id":1,"body":{"kind":"tool_call","tool_call_id":"c","title":"Read","tool_kind":"read","status":"pending","output":[],"locations":[]}}"#,
        "\n",
        r#"{"kind":"append","entryId":1,"text":"stray","at":7}"#,
        "\n",
    );

    let Replay { entries, .. } = replay(contents, "stray").expect("replays");

    assert_eq!(
        serde_json::to_value(&entries[0].body).expect("serialises")["content"],
        serde_json::json!([])
    );
    assert_eq!(entries[0].updated_at, 0);
}

/// The whole reason the legacy arm exists: the header parses either way, so
/// a session whose entries all fail to decode stays in the session list as an
/// empty shell — the worst outcome available.
#[tokio::test]
async fn a_pre_union_transcript_lifts_into_message_bodies() {
    let contents = concat!(
        r#"{"kind":"header","sessionId":"default:1:abc","title":"Session 1","titleN":1,"#,
        r#""adapter":"default","generation":1,"createdAt":0}"#,
        "\n",
        r#"{"kind":"entry","role":"user","text":"say hi"}"#,
        "\n",
        r#"{"kind":"entry","role":"agent","text":"Hi! 👋 "}"#,
        "\n",
        r#"{"kind":"append","text":"What can I do for you?"}"#,
        "\n",
        r#"{"kind":"entry","role":"thought","text":"a greeting"}"#,
        "\n",
    );

    let Replay { entries, .. } = replay(contents, "legacy").expect("a legacy transcript restores");

    assert_eq!(entries.len(), 3);
    assert_eq!(
        (entries[0].id, entries[0].turn, entries[0].recorded_at),
        (1, 0, 0),
        "an id is minted and the turn is zero"
    );
    assert_eq!(
        serde_json::to_value(&entries[0].body).expect("serialises"),
        serde_json::json!({
            "sessionUpdate": "user_message", "messageId": "pre-acp-1",
            "content": [{"type": "text", "text": "say hi"}]
        }),
        "the message id derives from the minted entry id"
    );
    assert!(
        matches!(entries[1].body, EntryBody::AgentMessage(_))
            && message_text(&entries[1]) == "Hi! 👋 What can I do for you?",
        "an untargeted append still folds onto the entry it meant"
    );
    assert!(
        matches!(entries[2].body, EntryBody::AgentThought(_))
            && message_text(&entries[2]) == "a greeting",
        "the old thought role becomes its own body kind"
    );
}

/// A newer daemon's line survives an older build's replay rather than
/// being skipped as unparseable.
#[tokio::test]
async fn an_unrecognised_record_is_kept_rather_than_skipped() {
    let contents = concat!(
        r#"{"kind":"header","sessionId":"default:1:abc","title":"Session 1","titleN":1,"#,
        r#""adapter":"default","generation":1,"createdAt":0}"#,
        "\n",
        r#"{"kind":"usage","input_tokens":12}"#,
        "\n",
        r#"{"kind":"entry","id":1,"turn":0,"body":{"kind":"thought","text":"ok"}}"#,
        "\n",
    );

    let Replay { entries, .. } = replay(contents, "newer").expect("replays past the unknown line");
    assert_eq!(entries.len(), 1, "the unknown record is not an entry");
    assert_eq!(entries[0].id, 1);
}

/// The stronger form of the case above: the unrecognised line sits
/// *between* two ordinary entries, and must not shift, drop, or renumber
/// either one.
#[tokio::test]
async fn an_unrecognised_record_between_two_entries_leaves_them_untouched() {
    let contents = [
        line(&Record::Header(SessionHeader {
            version: crate::stored::FORMAT_VERSION,
            session_id: "stub:sandwich".to_string(),
            label: "Session 1".to_string(),
            label_n: 1,
            adapter: "stub".to_string(),
            generation: 1,
            created_at: 0,
            acp_session_id: None,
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
        })),
        format!("{}\n", entry_line(1, Speaker::User, "before")),
        format!("{}\n", r#"{"kind":"usage","input_tokens":12}"#),
        format!("{}\n", entry_line(2, Speaker::Agent, "after")),
    ]
    .join("");

    let Replay { entries, .. } = replay(&contents, "sandwich").expect("replays");

    assert_eq!(entries.len(), 2, "the unrecognised line is not an entry");
    assert_eq!(
        entries[0],
        TranscriptEntry {
            id: 1,
            turn: 0,
            recorded_at: 0,
            updated_at: 0,
            body: message(1, Speaker::User, "before"),
        },
        "the entry before the unknown line is untouched"
    );
    assert_eq!(
        entries[1],
        TranscriptEntry {
            id: 2,
            turn: 0,
            recorded_at: 0,
            updated_at: 0,
            body: message(2, Speaker::Agent, "after"),
        },
        "the entry after the unknown line keeps its own id, not a shifted one"
    );
}

#[tokio::test]
async fn a_rename_replaces_the_label_the_header_carried() {
    let dir = tempdir().expect("temp dir");
    let file = [
        header_line("claude:1:acp-1", 1),
        r#"{"kind":"renamed","title":"auth work"}"#.to_string(),
    ]
    .join("\n");
    tokio::fs::write(
        dir.path()
            .join(crate::session_file::transcript_file_name("claude:1:acp-1")),
        file,
    )
    .await
    .expect("writes");

    let restored = restore(dir.path()).await;

    let session = restored
        .sessions
        .get("claude:1:acp-1")
        .expect("the session restores");
    assert_eq!(session.label, "auth work");
    // The ordinal a rename must not move: freeing it would let a later
    // `new_session` re-mint a label this session still shows.
    assert_eq!(session.label_n, 1);
    assert_eq!(restored.next_label, 2);
}

#[tokio::test]
async fn the_last_rename_wins() {
    let dir = tempdir().expect("temp dir");
    let file = [
        header_line("claude:1:acp-1", 1),
        r#"{"kind":"renamed","title":"first"}"#.to_string(),
        r#"{"kind":"renamed","title":"second"}"#.to_string(),
    ]
    .join("\n");
    tokio::fs::write(
        dir.path()
            .join(crate::session_file::transcript_file_name("claude:1:acp-1")),
        file,
    )
    .await
    .expect("writes");

    let restored = restore(dir.path()).await;

    assert_eq!(
        restored
            .sessions
            .get("claude:1:acp-1")
            .expect("the session restores")
            .label,
        "second"
    );
}

#[tokio::test]
async fn a_record_from_a_newer_daemon_after_a_rename_still_parses() {
    let dir = tempdir().expect("temp dir");
    let file = [
        header_line("claude:1:acp-1", 1),
        r#"{"kind":"renamed","title":"auth work"}"#.to_string(),
        r#"{"kind":"something_newer","whatever":1}"#.to_string(),
    ]
    .join("\n");
    tokio::fs::write(
        dir.path()
            .join(crate::session_file::transcript_file_name("claude:1:acp-1")),
        file,
    )
    .await
    .expect("writes");

    let restored = restore(dir.path()).await;

    // Guards the arm ordering: `Unrecognized` is untagged and must stay
    // last, or it swallows `Renamed` and the label never changes.
    assert_eq!(
        restored
            .sessions
            .get("claude:1:acp-1")
            .expect("the session restores")
            .label,
        "auth work"
    );
}
