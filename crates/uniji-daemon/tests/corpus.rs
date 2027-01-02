//! The frozen session files of `tests/corpus/`, each restored as its snapshot says. A
//! file is never edited once a release holds it; a snapshot follows the wire's names.
//! The protocol specification's session file page, § Frozen files.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::session_file::transcript_file_name;
use uniji_daemon::stored::FORMAT_VERSION;
use uniji_daemon::testing::{failing_runner, harness_at};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{ListSessionsRequest, OpenSessionRequest, SessionArchiveFilter};

const UPDATE: &str =
    "UPDATE_CORPUS=1 cargo test -p uniji-daemon --features testing --test integration corpus::";

struct Frozen {
    path: PathBuf,
    contents: String,
}

impl Frozen {
    fn all() -> Vec<Self> {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/corpus");
        let mut files: Vec<Self> = std::fs::read_dir(dir)
            .expect("the corpus is checked in")
            .map(|file| file.expect("reads").path())
            .filter(|path| path.extension().is_some_and(|suffix| suffix == "jsonl"))
            .map(|path| Self {
                contents: std::fs::read_to_string(&path).expect("reads"),
                path,
            })
            .collect();
        files.sort_by(|a, b| a.path.cmp(&b.path));
        assert!(files.len() >= 6, "only {} frozen files", files.len());
        files
    }

    fn name(&self) -> String {
        self.path
            .file_name()
            .expect("a file name")
            .to_string_lossy()
            .into_owned()
    }

    fn records(&self) -> Vec<Value> {
        self.contents
            .lines()
            .map(|line| serde_json::from_str(line).expect("a record is JSON"))
            .collect()
    }

    fn header(&self) -> Value {
        self.records().swap_remove(0)
    }

    fn version(&self) -> u64 {
        self.header()["version"].as_u64().unwrap_or(0)
    }

    async fn restored(&self) -> Value {
        let header = self.header();
        let session_id = header["sessionId"].as_str().expect("an id").to_string();
        let dir = tempfile::tempdir().expect("a temp sessions dir");
        let path = dir.path().join(transcript_file_name(&session_id));
        std::fs::write(&path, &self.contents).expect("stages the file");

        let restored = uniji_daemon::restore::restore(dir.path()).await;
        let adapter = header["adapter"].as_str().expect("an adapter").to_string();
        let (state, _events) =
            harness_at(dir.path().to_path_buf(), vec![(adapter, failing_runner())]);
        state.sessions.lock().await.extend(restored.sessions);
        state.sequences.seed(restored.sequences).await;

        let listed = handle_request(
            ClientRequest::ListSessions(
                ListSessionsRequest::default().archived(SessionArchiveFilter::Include),
            ),
            &state,
        )
        .await
        .expect("the sessions are listed");
        let opened = handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: session_id.clone(),
                limit: None,
            }),
            &state,
        )
        .await
        .expect("the restored session opens");

        let after = std::fs::read_to_string(&path).expect("the file reads");
        assert_eq!(after, self.contents, "{} is rewritten", self.name());
        let sessions = state.sessions.lock().await;
        let entry = &sessions[&session_id];
        json!({
            "session": kept(&listed["sessions"][0]),
            "notify": entry.notify,
            "archiveArmed": entry.is_archive_armed(),
            "sourceWorktree": entry.source_worktree,
            "background": entry.async_tasks.background(),
            "seq": opened["seq"],
            "configOptions": opened["configOptions"],
            "transcript": opened["transcript"],
        })
    }
}

/// What of a session's row its file holds, and no reading of the daemon's own.
fn kept(row: &Value) -> Value {
    let session = &row["_meta"]["sh.uniji/session"];
    let daemon = &row["_meta"][uniji_protocol::daemon::SESSION_KEY];
    let mut held = serde_json::Map::new();
    for (from, name) in [
        (row, "title"),
        (row, "cwd"),
        (row, "archived"),
        (session, "archivedAt"),
        (session, "agent"),
        (session, "createdAt"),
        (row, "updatedAt"),
        (session, "agentSessionId"),
        (session, "checkout"),
        (session, "unreadSince"),
        (session, "mark"),
        (session, "needsUser"),
        (session, "parent"),
        (session, "origin"),
        (session, "sideChat"),
        (daemon, "scripted"),
    ] {
        held.insert(name.to_string(), from[name].clone());
    }
    Value::Object(held)
}

/// `UPDATE_CORPUS` is a frozen file's name without its suffix, or `1` for every one.
fn updates(frozen: &Frozen) -> bool {
    std::env::var("UPDATE_CORPUS")
        .is_ok_and(|named| named == "1" || format!("{named}.jsonl") == frozen.name())
}

#[tokio::test]
async fn every_frozen_file_restores_as_its_snapshot_says() {
    for frozen in Frozen::all() {
        let restored = frozen.restored().await;
        let snapshot = frozen.path.with_extension("restored.json");
        if updates(&frozen) {
            let pretty = serde_json::to_string_pretty(&restored).expect("serializes");
            std::fs::write(snapshot, pretty + "\n").expect("written");
            continue;
        }
        let held = std::fs::read_to_string(&snapshot)
            .unwrap_or_else(|error| panic!("{}: {error}. Write it: {UPDATE}", frozen.name()));
        let held: Value = serde_json::from_str(&held).expect("a snapshot parses");
        assert_eq!(
            restored,
            held,
            "the session file {} no longer restores as it did. If a wire name changed and \
             nothing was lost, write the snapshots again: {UPDATE}",
            frozen.name()
        );
    }
}

#[test]
fn every_format_version_has_a_frozen_file() {
    let versions: BTreeSet<u64> = Frozen::all().iter().map(Frozen::version).collect();
    assert_eq!(versions, (0..=u64::from(FORMAT_VERSION)).collect());
}

#[test]
fn the_files_of_the_current_version_cover_every_record_and_body_kind() {
    let records: Vec<Value> = Frozen::all()
        .iter()
        .filter(|frozen| frozen.version() == u64::from(FORMAT_VERSION))
        .flat_map(Frozen::records)
        .collect();
    let held = |read: fn(&Value) -> &Value| -> BTreeSet<String> {
        records
            .iter()
            .filter_map(|record| read(record).as_str())
            .map(str::to_string)
            .collect()
    };
    assert_eq!(held(|record| &record["kind"]), described("Record", "kind"));
    assert_eq!(
        held(|record| &record["body"]["sessionUpdate"]),
        described("StoredBody", "sessionUpdate")
    );
}

fn described(union: &str, tag: &str) -> BTreeSet<String> {
    let schema = Path::new(env!("CARGO_MANIFEST_DIR")).join("schema/session-file.json");
    let schema = std::fs::read_to_string(schema).expect("the schema is checked in");
    let schema: Value = serde_json::from_str(&schema).expect("the schema parses");
    let union = &schema["$defs"][union];
    let kinds: BTreeSet<String> = ["oneOf", "anyOf"]
        .iter()
        .filter_map(|keyword| union[*keyword].as_array())
        .flatten()
        .filter_map(|kind| kind["properties"][tag]["const"].as_str())
        .map(str::to_string)
        .collect();
    assert!(kinds.len() >= 12, "{kinds:?}");
    kinds
}
