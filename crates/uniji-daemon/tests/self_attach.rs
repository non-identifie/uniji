//! `_sh.uniji/self/attach`: an agent hands the person a file, as a link in its turn.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::calls::{bound, start};
use data_encoding::BASE64;
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::media::MAX_FETCH;
use uniji_daemon::restore::restore;
use uniji_daemon::session_file::record_entry;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{
    Gate, PromptLog, agent_text, harness_attaching_from, prompt_stub_runner,
};
use uniji_protocol::daemon::{AttachSelfRequest, AttachSelfResponse, DaemonRequest};
use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
use uniji_protocol::{
    RpcError,
    directory::ListDirectoryRequest,
    error_code,
    file::FetchFileRequest,
    prompt::{BlobResourceContents, PromptRequest, PromptRequestExt, file_uri},
    request::ClientRequest,
    session::{
        NewSessionRequest, ReferenceKind, SessionReferencesRequest, SessionReferencesResponse,
    },
};

const MP4: &[u8] = b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom\x00\x00\x00\x08free";
const M4A: &[u8] =
    b"\x00\x00\x00\x20ftypM4A \x00\x00\x00\x00M4A mp42isom\x00\x00\x00\x00\x00\x00\x00\x08free";

struct Daemon {
    state: Arc<SharedState>,
    _dir: tempfile::TempDir,
    base: PathBuf,
    session_id: String,
    token: String,
    gate: Gate,
}

impl Daemon {
    /// A session whose agent holds its first turn open until [`Self::end_turn`].
    async fn new() -> Self {
        let gate = Gate::closed();
        let dir = tempfile::tempdir().expect("temp dir");
        let base = std::fs::canonicalize(dir.path()).expect("canonical");
        for sub in ["root", "outside", "sessions", "temp"] {
            std::fs::create_dir(base.join(sub)).expect("a directory");
        }
        let (state, _events) = harness_attaching_from(
            &base.join("temp"),
            base.join("sessions"),
            vec![(
                "stub".to_string(),
                prompt_stub_runner("stub", Some(gate.clone()), PromptLog::new()),
            )],
            &[base.join("root")],
        );
        let session_id = start(
            &state,
            NewSessionRequest {
                cwd: Some(base.join("root")),
                ..NewSessionRequest::default()
            },
        )
        .await;
        let token = bound(&state, &session_id);
        let daemon = Self {
            state,
            _dir: dir,
            base,
            session_id,
            token,
            gate,
        };
        daemon.start_turn().await;
        daemon
    }

    async fn start_turn(&self) {
        let (state, session_id) = (Arc::clone(&self.state), self.session_id.clone());
        tokio::spawn(async move {
            handle_request(
                ClientRequest::Prompt(PromptRequest::text(session_id, "make a demo".to_string())),
                &state,
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !self.running().await {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a turn starts");
    }

    async fn running(&self) -> bool {
        self.state.sessions.lock().await[&self.session_id]
            .turn
            .as_ref()
            .is_some_and(TurnControl::is_running)
    }

    async fn end_turn(&self) {
        self.gate.open();
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.running().await {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the turn ends");
    }

    fn file(&self, relative: &str, contents: &[u8]) -> PathBuf {
        let path = self.base.join(relative);
        std::fs::write(&path, contents).expect("a file");
        path
    }

    async fn attach(&self, path: &str) -> Result<v2::ResourceLink, RpcError> {
        let answer = handle_daemon_request(
            DaemonRequest::AttachSelf(AttachSelfRequest {
                token: self.token.clone(),
                path: path.to_string(),
            }),
            &self.state,
        )
        .await?;
        Ok(serde_json::from_value::<AttachSelfResponse>(answer)
            .expect("decodes")
            .link)
    }

    async fn transcript(&self) -> Vec<TranscriptEntry> {
        let transcript = Arc::clone(
            &self
                .state
                .sessions
                .lock()
                .await
                .get(&self.session_id)
                .expect("held")
                .transcript,
        );
        transcript.lock().await.iter().cloned().collect()
    }

    async fn fetched(&self, uri: &str) -> Vec<u8> {
        let fetched = handle_request(
            ClientRequest::FetchFile(FetchFileRequest {
                agent: None,
                uri: uri.to_string(),
                session_id: Some(self.session_id.clone()),
                preview: None,
            }),
            &self.state,
        )
        .await
        .expect("fetched");
        let blob: BlobResourceContents = serde_json::from_value(fetched).expect("a blob");
        BASE64.decode(blob.blob.as_bytes()).expect("base64")
    }
}

/// Every `resource_link` the agent's messages carry, in transcript order.
fn agent_links(entries: &[TranscriptEntry]) -> Vec<v2::ResourceLink> {
    entries
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::AgentMessage(message) => message.content.value().cloned(),
            _ => None,
        })
        .flatten()
        .filter_map(|block| match block {
            v2::ContentBlock::ResourceLink(link) => Some(link),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn an_attached_video_and_sound_are_linked_in_the_turn_with_their_types_and_kept_across_a_restore()
 {
    let daemon = Daemon::new().await;
    let video = daemon.file("root/demo.mp4", MP4);
    daemon.file("root/memo.m4a", M4A);

    let by_path = daemon
        .attach(&video.to_string_lossy())
        .await
        .expect("the video is attached");
    let relative = daemon
        .attach("memo.m4a")
        .await
        .expect("a path relative to the session's directory is attached");

    assert_eq!(by_path.name, "demo.mp4");
    assert_eq!(by_path.mime_type.as_ref().map(|t| &*t.0), Some("video/mp4"));
    assert_eq!(by_path.size, Some(MP4.len() as u64));
    assert!(by_path.uri.starts_with("uniji://media/"), "{}", by_path.uri);
    assert_eq!(relative.name, "memo.m4a");
    assert_eq!(
        relative.mime_type.as_ref().map(|t| &*t.0),
        Some("audio/mp4")
    );

    let live = agent_links(&daemon.transcript().await);
    assert_eq!(live, vec![by_path.clone(), relative.clone()]);

    std::fs::remove_file(&video).expect("the original goes");
    assert_eq!(daemon.fetched(&by_path.uri).await, MP4);

    let restored = restore(&daemon.base.join("sessions")).await;
    let held = restored.sessions.get(&daemon.session_id).expect("restored");
    let kept: Vec<TranscriptEntry> = held.transcript.lock().await.iter().cloned().collect();
    assert_eq!(agent_links(&kept), live);
}

#[tokio::test]
async fn an_attached_file_also_named_in_a_message_is_one_reference() {
    let daemon = Daemon::new().await;
    let video = daemon.file("root/demo.mp4", MP4);
    let link = daemon.attach("demo.mp4").await.expect("attached");
    let transcript = Arc::clone(&daemon.state.sessions.lock().await[&daemon.session_id].transcript);
    let text = agent_text(&format!("It is at `{}`.", video.display()));
    let named = record_entry(&daemon.state, &daemon.session_id, &transcript, text).await;
    daemon.end_turn().await;

    let answer = handle_request(
        ClientRequest::References(SessionReferencesRequest::new(&daemon.session_id)),
        &daemon.state,
    )
    .await
    .expect("answers");
    let answer: SessionReferencesResponse = serde_json::from_value(answer).expect("decodes");
    let [only] = &answer.references.expect("a list")[..] else {
        panic!("one entry");
    };
    assert_eq!(only.kind, ReferenceKind::AttachedFile);
    assert_eq!(only.label, "demo.mp4");
    assert_eq!(only.uri, Some(link.uri));
    assert_eq!(only.path, Some(video));
    assert_eq!(only.entry_id, Some(named));
}

#[tokio::test]
async fn a_missing_file_is_refused_as_missing() {
    let daemon = Daemon::new().await;
    let missing = daemon.base.join("root/gone.mp4");

    let refused = daemon
        .attach(&missing.to_string_lossy())
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
    assert!(
        refused.message.contains("there is no file at"),
        "{}",
        refused.message
    );
    assert!(refused.message.contains("gone.mp4"), "{}", refused.message);
    assert_eq!(agent_links(&daemon.transcript().await), Vec::new());
}

#[tokio::test]
async fn a_file_in_the_temporary_folder_is_attached_and_outlives_it() {
    let daemon = Daemon::new().await;
    let page = daemon.file("temp/report.html", b"<p>x");

    let link = daemon
        .attach(&page.to_string_lossy())
        .await
        .expect("attached");
    std::fs::remove_file(&page).expect("removed");

    assert_eq!(daemon.fetched(&link.uri).await, b"<p>x");
}

#[tokio::test]
async fn the_temporary_folder_is_neither_listed_nor_read_by_path() {
    let daemon = Daemon::new().await;
    let page = daemon.file("temp/report.html", b"<p>x");

    for request in [
        ClientRequest::ListDirectory(ListDirectoryRequest::at(daemon.base.join("temp"))),
        ClientRequest::FetchFile(FetchFileRequest {
            agent: None,
            uri: file_uri(&page),
            session_id: Some(daemon.session_id.clone()),
            preview: None,
        }),
    ] {
        handle_request(request, &daemon.state)
            .await
            .expect_err("refused");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_link_in_the_temporary_folder_to_a_file_elsewhere_is_refused() {
    let daemon = Daemon::new().await;
    let outside = daemon.file("outside/secret.txt", b"secret");
    let link = daemon.base.join("temp/innocent.txt");
    std::os::unix::fs::symlink(&outside, &link).expect("a link");

    daemon
        .attach(&link.to_string_lossy())
        .await
        .expect_err("refused");

    assert_eq!(agent_links(&daemon.transcript().await), Vec::new());
}

#[tokio::test]
async fn a_file_outside_the_roots_is_refused_naming_them() {
    let daemon = Daemon::new().await;
    let outside = daemon.file("outside/demo.mp4", MP4);

    let refused = daemon
        .attach(&outside.to_string_lossy())
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert!(
        refused
            .message
            .contains("is outside the directories this daemon reads"),
        "{}",
        refused.message
    );
    let root = daemon.base.join("root");
    assert!(
        refused.message.contains(&*root.to_string_lossy()),
        "{}",
        refused.message
    );
    assert_eq!(agent_links(&daemon.transcript().await), Vec::new());
}

#[tokio::test]
async fn a_directory_or_a_file_over_the_limit_is_refused_saying_which() {
    let daemon = Daemon::new().await;
    let directory = daemon.base.join("root");
    let big = daemon.file("root/huge.mp4", MP4);
    std::fs::File::options()
        .write(true)
        .open(&big)
        .expect("opens")
        .set_len(MAX_FETCH + 1)
        .expect("grows");

    let not_a_file = daemon
        .attach(&directory.to_string_lossy())
        .await
        .expect_err("refused");
    let too_large = daemon
        .attach(&big.to_string_lossy())
        .await
        .expect_err("refused");

    assert!(
        not_a_file.message.contains("is not a regular file"),
        "{}",
        not_a_file.message
    );
    assert!(
        too_large
            .message
            .contains(&format!("over the {MAX_FETCH} a client can open")),
        "{}",
        too_large.message
    );
    assert_eq!(
        too_large.data.as_ref().and_then(|data| data.get("reason")),
        Some(&serde_json::json!("tooLarge"))
    );
    assert_eq!(agent_links(&daemon.transcript().await), Vec::new());
}

#[tokio::test]
async fn an_unbound_token_attaches_nothing() {
    let daemon = Daemon::new().await;
    let video = daemon.file("root/demo.mp4", MP4);

    let refused = handle_daemon_request(
        DaemonRequest::AttachSelf(AttachSelfRequest {
            token: "never-minted".to_string(),
            path: video.to_string_lossy().into_owned(),
        }),
        &daemon.state,
    )
    .await
    .expect_err("refused");

    assert_eq!(refused.message, "this session is gone");
    assert_eq!(agent_links(&daemon.transcript().await), Vec::new());
}

#[tokio::test]
async fn a_file_attached_with_no_turn_running_is_refused() {
    let daemon = Daemon::new().await;
    let video = daemon.file("root/demo.mp4", MP4);
    daemon.end_turn().await;

    let refused = daemon
        .attach(&video.to_string_lossy())
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::NO_TURN_RUNNING);
    assert!(
        refused.message.contains("no turn is running"),
        "{}",
        refused.message
    );
    assert_eq!(agent_links(&daemon.transcript().await), Vec::new());
}

#[tokio::test]
async fn a_file_attached_once_its_turn_end_is_recorded_is_refused() {
    let daemon = Daemon::new().await;
    let video = daemon.file("root/demo.mp4", MP4);
    let transcript = Arc::clone(
        &daemon
            .state
            .sessions
            .lock()
            .await
            .get(&daemon.session_id)
            .expect("held")
            .transcript,
    );
    uniji_daemon::session_file::record_entry(
        &daemon.state,
        &daemon.session_id,
        &transcript,
        |_| {
            EntryBody::TurnEnd(uniji_protocol::entry::TurnEndBody {
                stop_reason: "end_turn".to_string(),
            })
        },
    )
    .await;
    assert!(daemon.running().await, "the turn still reads as running");

    let refused = daemon
        .attach(&video.to_string_lossy())
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::NO_TURN_RUNNING);
    assert_eq!(agent_links(&daemon.transcript().await), Vec::new());
    assert!(
        !daemon.base.join("media").exists(),
        "a refused attach stores nothing"
    );
}
