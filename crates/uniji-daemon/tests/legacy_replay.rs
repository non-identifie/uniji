//! The two transcripts the daemon actually wrote before entries carried a body
//! union, replayed through the current restore.
//!
//! Checked in as fixtures because the alternative — letting a pre-union file
//! fall through the skip-unparseable path — is the worst outcome available:
//! the header still parses, so the session stays in the session list as a shell with
//! no history. A synthetic fixture would not have caught that; these files are
//! the exact shapes the daemon wrote, with only prose and `cwd` replaced.

use std::path::Path;

use uniji_protocol::entry::{EntryBody, TranscriptEntry};

/// Counts of the record kinds a fixture carries, parsed independently of
/// `restore` so the entry-count assertion does not hard-code a number the
/// fixture already states.
struct FixtureShape {
    session_id: String,
    entry_records: usize,
    longest_append: usize,
}

fn parse_fixture(contents: &str) -> FixtureShape {
    let mut session_id = None;
    let mut entry_records = 0;
    let mut longest_append = 0;

    for line in contents.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let record: serde_json::Value =
            serde_json::from_str(line).expect("the fixture line parses");
        match record["kind"].as_str() {
            Some("header") => {
                session_id = record["sessionId"].as_str().map(str::to_string);
            }
            Some("entry") => entry_records += 1,
            Some("append") => {
                let len = record["text"].as_str().map_or(0, str::len);
                longest_append = longest_append.max(len);
            }
            _ => {}
        }
    }

    FixtureShape {
        session_id: session_id.expect("the fixture has a header"),
        entry_records,
        longest_append,
    }
}

/// Copies a fixture into a temp sessions dir under the file name the session
/// id encodes to, since `restore` reads a directory rather than a file.
async fn restore_fixture(fixture: &str) -> (FixtureShape, Vec<TranscriptEntry>) {
    let dir = tempfile::tempdir().expect("a temp sessions dir");
    let contents = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/corpus")
            .join(fixture),
    )
    .expect("the fixture is checked in");

    let shape = parse_fixture(&contents);

    let name = uniji_daemon::session_file::transcript_file_name(&shape.session_id);
    std::fs::write(dir.path().join(name), &contents).expect("stages the fixture");

    let restored = uniji_daemon::restore::restore(dir.path()).await;
    let session = restored
        .sessions
        .get(&shape.session_id)
        .expect("the session restores");
    let entries = session.transcript.lock().await.clone();
    (shape, entries)
}

/// The whole substance of a legacy replay, applied to either fixture: not an
/// empty shell, ids minted and ascending, turns all zero, opens on the user's
/// prompt, and append folding actually happened rather than being lost or
/// left in dozens of one-chunk pieces.
async fn assert_legacy_transcript_restored(fixture: &str) {
    let (shape, entries) = restore_fixture(fixture).await;

    assert!(
        !entries.is_empty(),
        "a pre-union transcript is not an empty shell"
    );

    assert!(
        entries.iter().all(|entry| entry.id != 0),
        "every replayed entry has a minted, non-zero id"
    );
    let ids: Vec<_> = entries.iter().map(|entry| entry.id).collect();
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(ids, sorted, "minted ids are unique and ascending");

    assert!(
        entries.iter().all(|entry| entry.turn == 0),
        "a transcript written before turns existed is all turn zero"
    );

    assert!(
        matches!(&entries[0].body, EntryBody::UserMessage(_)),
        "the first entry is the prompt that opened the session; got {:?}",
        entries[0].body
    );

    assert_eq!(
        entries.len(),
        shape.entry_records,
        "the restored entry count must equal the number of `entry` records \
         in the file, not the total record count — a broken fold would either \
         balloon this past the entry count or drop text without dropping a \
         count"
    );

    let longest_agent_message = entries
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))
        .filter_map(|entry| entry.body.text().map(|text| text.len()))
        .max()
        .unwrap_or(0);
    assert!(
        longest_agent_message > shape.longest_append,
        "an agent message ({longest_agent_message} chars) must be longer than \
         any single append record ({} chars) in the file, proving chunks were \
         joined rather than dropped",
        shape.longest_append
    );
}

#[tokio::test]
async fn the_first_real_transcript_restores_with_its_entries_intact() {
    assert_legacy_transcript_restored("legacy-1.jsonl").await;
}

#[tokio::test]
async fn the_second_real_transcript_restores_with_its_entries_intact() {
    assert_legacy_transcript_restored("legacy-2.jsonl").await;
}

/// The forward half of the same promise: a line a newer daemon wrote is kept
/// rather than dropped, so replaying an old build over a new file does not
/// silently erase what it could not read.
#[tokio::test]
async fn a_newer_record_kind_does_not_take_the_session_down() {
    let dir = tempfile::tempdir().expect("a temp sessions dir");
    let contents = concat!(
        r#"{"kind":"header","sessionId":"default:9:x","title":"Session 9","titleN":9,"#,
        r#""adapter":"default","generation":9,"createdAt":0}"#,
        "\n",
        r#"{"kind":"diff","path":"a.rs","patch":"@@"}"#,
        "\n",
        r#"{"kind":"entry","id":1,"turn":0,"body":{"kind":"message","role":"user","text":"hi"}}"#,
        "\n",
    );
    let name = uniji_daemon::session_file::transcript_file_name("default:9:x");
    std::fs::write(dir.path().join(name), contents).expect("stages the file");

    let restored = uniji_daemon::restore::restore(dir.path()).await;
    let session = restored
        .sessions
        .get("default:9:x")
        .expect("the session survives a record kind this build does not know");
    assert_eq!(session.transcript.lock().await.len(), 1);
}
