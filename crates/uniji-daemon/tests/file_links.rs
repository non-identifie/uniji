//! The file links a settled turn carries (the protocol's file-links page),
//! and those a fetched Markdown file carries (the protocol's files page).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol::v1::schema::StopReason;
use data_encoding::BASE64;
use uniji_daemon::file_links::link_turn;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::media::path_media_id;
use uniji_daemon::restore::restore;
use uniji_daemon::session_file::{amend_entry, append_entry, record_entry, update_entry};
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    Gate, PromptLog, agent_text, end_session_turn, harness_rooted_at, prompt_stub_runner,
};
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::{
    entry::EntryId,
    error_code,
    file::FetchFileRequest,
    file_link::{FileLink, blob_links, location_uri, message_links},
    prompt::{BlobResourceContents, PromptRequest, PromptRequestExt, file_uri, media_uri},
    request::ClientRequest,
    session::{
        ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewSessionResponse,
        SessionState,
    },
};

type Transcript = Arc<uniji_daemon::session_file::Transcript>;

struct Session {
    id: String,
    transcript: Transcript,
}

struct Daemon {
    state: Arc<SharedState>,
    _dir: tempfile::TempDir,
    base: PathBuf,
}

impl Daemon {
    fn new() -> Self {
        Self::holding_turns(None)
    }

    fn holding_turns(gate: Option<Gate>) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let base = std::fs::canonicalize(dir.path()).expect("canonical");
        std::fs::create_dir(base.join("root")).expect("root");
        std::fs::create_dir(base.join("outside")).expect("outside");
        std::fs::create_dir(base.join("sessions")).expect("sessions");
        let (state, _events) = harness_rooted_at(
            base.join("sessions"),
            vec![(
                "stub".to_string(),
                prompt_stub_runner("stub", gate, PromptLog::new()),
            )],
            &[base.join("root")],
        );
        Self {
            state,
            _dir: dir,
            base,
        }
    }

    fn root(&self) -> PathBuf {
        self.base.join("root")
    }

    fn outside(&self) -> PathBuf {
        self.base.join("outside")
    }

    fn sessions_dir(&self) -> PathBuf {
        self.base.join("sessions")
    }

    fn file(&self, relative: &str, contents: &[u8]) -> PathBuf {
        let path = self.root().join(relative);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("parents");
        std::fs::write(&path, contents).expect("file");
        path
    }

    async fn session(&self) -> Session {
        self.session_in(self.root()).await
    }

    async fn session_in(&self, cwd: PathBuf) -> Session {
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest {
                cwd: Some(cwd),
                ..NewSessionRequest::default()
            }),
            &self.state,
        )
        .await
        .expect("the adapter starts");
        let id = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        let transcript = Arc::clone(
            &self
                .state
                .sessions
                .lock()
                .await
                .get(&id)
                .expect("held")
                .transcript,
        );
        Session { id, transcript }
    }

    async fn without_a_cwd(&self) -> Session {
        let session = self.session().await;
        self.state
            .sessions
            .lock()
            .await
            .get_mut(&session.id)
            .expect("held")
            .cwd = None;
        session
    }

    async fn say(&self, session: &Session, text: &str) -> EntryId {
        record_entry(
            &self.state,
            &session.id,
            &session.transcript,
            agent_text(text),
        )
        .await
    }

    async fn call(&self, session: &Session, locations: Vec<v2::ToolCallLocation>) -> EntryId {
        let body = EntryBody::ToolCallUpdate(v2::ToolCallUpdate::new("t1").locations(locations));
        record_entry(&self.state, &session.id, &session.transcript, |_| body).await
    }

    async fn status(&self, session: &Session) -> SessionState {
        let listed = handle_request(
            ClientRequest::ListSessions(ListSessionsRequest::default()),
            &self.state,
        )
        .await
        .expect("a session list");
        serde_json::from_value::<ListSessionsResponse>(listed)
            .expect("decodes")
            .sessions
            .into_iter()
            .find(|listed| listed.id == session.id)
            .expect("listed")
            .status()
            .clone()
    }

    async fn settle(&self, session: &Session) {
        end_session_turn(&self.state, &session.id, Ok(StopReason::EndTurn)).await;
    }

    async fn body(&self, session: &Session, id: EntryId) -> EntryBody {
        entry_body(&session.transcript, id).await
    }

    async fn links(&self, session: &Session, id: EntryId) -> Vec<FileLink> {
        message_links(&self.body(session, id).await)
    }

    async fn linked_by(&self, session: &Session, text: &str) -> Vec<FileLink> {
        let id = self.say(session, text).await;
        self.settle(session).await;
        self.links(session, id).await
    }

    async fn fetched_links(&self, file: &Path) -> (String, Vec<FileLink>) {
        let fetched = handle_request(
            ClientRequest::FetchFile(FetchFileRequest {
                agent: None,
                uri: file_uri(file),
                session_id: None,
                preview: None,
            }),
            &self.state,
        )
        .await
        .expect("fetched");
        let blob: BlobResourceContents = serde_json::from_value(fetched).expect("a blob");
        let text =
            String::from_utf8(BASE64.decode(blob.blob.as_bytes()).expect("base64")).expect("text");
        (text, blob_links(&blob))
    }
}

async fn entry_body(transcript: &Transcript, id: EntryId) -> EntryBody {
    transcript
        .lock()
        .await
        .iter()
        .find(|entry| entry.id == id)
        .expect("entry")
        .body
        .clone()
}

fn link(start: usize, end: usize, path: &Path, line: Option<u32>) -> FileLink {
    FileLink {
        start: u32::try_from(start).expect("fits"),
        end: u32::try_from(end).expect("fits"),
        uri: file_uri(path),
        mime_type: None,
        line,
        heading: None,
    }
}

fn headed(link: FileLink, heading: &str) -> FileLink {
    FileLink {
        heading: Some(heading.to_string()),
        ..link
    }
}

fn marked<'a>(text: &'a str, link: &FileLink) -> &'a [u8] {
    &text.as_bytes()[link.start as usize..link.end as usize]
}

#[tokio::test]
async fn a_settled_message_links_a_code_span_naming_a_file_in_a_root() {
    let daemon = Daemon::new();
    let main = daemon.file("src/main.rs", b"fn main() {}\n");
    let session = daemon.session().await;
    let text = "see `src/main.rs:12` there";
    let id = daemon.say(&session, text).await;
    daemon.settle(&session).await;

    let links = daemon.links(&session, id).await;
    assert_eq!(links, vec![link(5, 19, &main, Some(12))]);
    assert_eq!(marked(text, &links[0]), b"src/main.rs:12");
}

#[tokio::test]
async fn an_absolute_path_and_a_markdown_link_link_too() {
    let daemon = Daemon::new();
    let notes = daemon.file("notes/todo.md", b"- a\n");
    let main = daemon.file("src/main.rs", b"fn main() {}\n");
    let session = daemon.session().await;
    let text = format!("`{}` and [the entry](src/main.rs:3)", notes.display());
    let id = daemon.say(&session, &text).await;
    daemon.settle(&session).await;

    let links = daemon.links(&session, id).await;
    assert_eq!(links.len(), 2);
    assert_eq!(links[0].uri, file_uri(&notes));
    assert_eq!(links[1].uri, file_uri(&main));
    assert_eq!(links[1].line, Some(3));
    assert_eq!(marked(&text, &links[1]), b"the entry");
}

#[tokio::test]
async fn a_turn_whose_message_holds_an_autolink_opening_a_bracket_ends_and_reads_idle() {
    let gate = Gate::closed();
    let daemon = Daemon::holding_turns(Some(gate.clone()));
    let session = daemon.session().await;
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(session.id.clone(), "go".to_string())),
        &daemon.state,
    )
    .await
    .expect("the prompt is accepted");
    daemon
        .say(&session, "<https://example.com/[id> and more](notes.md)")
        .await;

    gate.open();

    tokio::time::timeout(Duration::from_secs(5), async {
        while daemon.status(&session).await != SessionState::Idle {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the session reads idle");
    let stopped: Vec<String> = session
        .transcript
        .lock()
        .await
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::TurnEnd(end) => Some(end.stop_reason.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(stopped, ["end_turn"]);
}

#[tokio::test]
async fn a_streaming_message_carries_no_links() {
    let daemon = Daemon::new();
    daemon.file("src/main.rs", b"fn main() {}\n");
    let session = daemon.session().await;
    let id = daemon.say(&session, "see `src/main.rs`").await;

    assert_eq!(daemon.links(&session, id).await, vec![]);
}

#[tokio::test]
async fn a_candidate_outside_every_root_gets_no_span() {
    let daemon = Daemon::new();
    let secret = daemon.outside().join("secret.txt");
    std::fs::write(&secret, b"x").expect("file");
    let session = daemon.session().await;
    let id = daemon
        .say(&session, &format!("`{}`", secret.display()))
        .await;
    daemon.settle(&session).await;

    assert_eq!(daemon.links(&session, id).await, vec![]);
}

#[tokio::test]
async fn an_absent_path_and_a_directory_get_no_span() {
    let daemon = Daemon::new();
    std::fs::create_dir(daemon.root().join("dir.d")).expect("dir");
    let session = daemon.session().await;
    let id = daemon.say(&session, "`missing.rs` `dir.d`").await;
    daemon.settle(&session).await;

    assert_eq!(daemon.links(&session, id).await, vec![]);
}

const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR";

#[tokio::test]
async fn a_file_that_is_not_text_links_as_media_and_fetches_only_in_its_session() {
    let daemon = Daemon::new();
    let pic = daemon.file("shots/pic.txt", PNG);
    let session = daemon.session().await;

    let links = daemon.linked_by(&session, "`shots/pic.txt`").await;

    let uri = media_uri(&path_media_id(&pic));
    assert_eq!(
        links,
        vec![FileLink {
            mime_type: Some("image/png".to_string()),
            uri: uri.clone(),
            ..link(1, 14, &pic, None)
        }]
    );
    let fetch = |session_id: Option<String>| {
        handle_request(
            ClientRequest::FetchFile(FetchFileRequest {
                agent: None,
                uri: uri.clone(),
                session_id,
                preview: None,
            }),
            &daemon.state,
        )
    };
    let blob: BlobResourceContents =
        serde_json::from_value(fetch(Some(session.id.clone())).await.expect("fetched"))
            .expect("a blob");
    assert_eq!(
        blob.mime_type.as_ref().map(AsRef::as_ref),
        Some("image/png")
    );
    assert_eq!(BASE64.decode(blob.blob.as_bytes()).expect("base64"), PNG);
    let refused = fetch(None).await.expect_err("no session holds it");
    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn a_reply_naming_a_video_an_image_a_sound_a_pdf_and_a_text_line_links_each() {
    let daemon = Daemon::new();
    let media: [(&str, &[u8], &str); 4] = [
        (
            "clip.mp4",
            b"\0\0\0\x18ftypisom\0\0\x02\0isomiso2",
            "video/mp4",
        ),
        ("shot.png", PNG, "image/png"),
        (
            "memo.m4a",
            b"\0\0\0\x1cftypM4A \0\0\0\0M4A isom",
            "audio/mp4",
        ),
        (
            "spec.pdf",
            b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n",
            "application/pdf",
        ),
    ];
    let paths = media.map(|(name, bytes, _)| daemon.file(name, bytes));
    let notes = daemon.file("notes.md", b"# a\nb\n");
    let session = daemon.session().await;
    let named: Vec<String> = paths
        .iter()
        .map(|path| format!("`{}`", path.display()))
        .chain([format!("`{}:2`", notes.display())])
        .collect();

    let text = named.join(" ");

    let links = daemon.linked_by(&session, &text).await;

    let read: Vec<_> = links
        .iter()
        .map(|link| {
            (
                marked(&text, link),
                link.uri.clone(),
                link.mime_type.as_deref(),
                link.line,
            )
        })
        .collect();
    let spans: Vec<String> = named
        .iter()
        .map(|token| token.trim_matches('`').to_string())
        .collect();
    let mut expected: Vec<_> = paths
        .iter()
        .zip(media)
        .zip(&spans)
        .map(|((path, (_, _, mime)), span)| {
            (
                span.as_bytes(),
                media_uri(&path_media_id(path)),
                Some(mime),
                None,
            )
        })
        .collect();
    expected.push((spans[4].as_bytes(), file_uri(&notes), None, Some(2)));
    assert_eq!(read, expected);
}

#[tokio::test]
async fn a_bare_path_in_prose_gets_no_span() {
    let daemon = Daemon::new();
    daemon.file("src/main.rs", b"fn main() {}\n");
    let session = daemon.session().await;
    let id = daemon.say(&session, "open src/main.rs now").await;
    daemon.settle(&session).await;

    assert_eq!(daemon.links(&session, id).await, vec![]);
}

#[tokio::test]
async fn a_symlink_pointing_out_of_the_root_gets_no_span() {
    let daemon = Daemon::new();
    let secret = daemon.outside().join("secret.txt");
    std::fs::write(&secret, b"x").expect("file");
    std::os::unix::fs::symlink(&secret, daemon.root().join("escape.txt")).expect("symlink");
    let session = daemon.session().await;
    let id = daemon.say(&session, "`escape.txt`").await;
    daemon.settle(&session).await;

    assert_eq!(daemon.links(&session, id).await, vec![]);
}

#[tokio::test]
async fn offsets_count_utf8_bytes_after_multibyte_text() {
    let daemon = Daemon::new();
    daemon.file("a.md", b"# a\n");
    let session = daemon.session().await;
    let text = "é🙂 `a.md`";
    let id = daemon.say(&session, text).await;
    daemon.settle(&session).await;

    let links = daemon.links(&session, id).await;
    assert_eq!(links.len(), 1);
    assert_eq!(marked(text, &links[0]), b"a.md");
}

#[tokio::test]
async fn a_path_split_across_two_chunks_links() {
    let daemon = Daemon::new();
    let main = daemon.file("src/main.rs", b"fn main() {}\n");
    let session = daemon.session().await;
    let id = daemon.say(&session, "see `src/").await;
    append_entry(
        &daemon.state,
        &session.id,
        &session.transcript,
        id,
        serde_json::json!({"type": "text", "text": "main.rs` there"}),
    )
    .await;
    daemon.settle(&session).await;

    let body = daemon.body(&session, id).await;
    let text = body.text().expect("a message");
    let links = message_links(&body);
    assert_eq!(links.len(), 1);
    assert_eq!(links[0].uri, file_uri(&main));
    assert_eq!(marked(&text, &links[0]), b"src/main.rs");
}

#[tokio::test]
async fn a_session_without_a_cwd_drops_relative_candidates_and_keeps_absolute_ones() {
    let daemon = Daemon::new();
    let notes = daemon.file("a.md", b"# a\n");
    let session = daemon.without_a_cwd().await;
    let id = daemon
        .say(&session, &format!("`a.md` and `{}`", notes.display()))
        .await;
    daemon.settle(&session).await;

    let links = daemon.links(&session, id).await;
    assert_eq!(links.len(), 1);
    assert_eq!(links[0].uri, file_uri(&notes));
}

#[tokio::test]
async fn a_call_location_naming_a_text_file_inside_a_root_carries_the_address() {
    let daemon = Daemon::new();
    let main = daemon.file("src/main.rs", b"fn main() {}\n");
    let secret = daemon.outside().join("secret.txt");
    std::fs::write(&secret, b"x").expect("file");
    let pic = daemon.file("pic.png", PNG);
    let session = daemon.session().await;
    let id = daemon
        .call(
            &session,
            vec![
                v2::ToolCallLocation::new(main.clone()).line(3),
                v2::ToolCallLocation::new(secret),
                v2::ToolCallLocation::new(pic),
            ],
        )
        .await;
    daemon.settle(&session).await;

    let EntryBody::ToolCallUpdate(call) = daemon.body(&session, id).await else {
        panic!("a call");
    };
    let locations = call.locations.value().expect("locations");
    assert_eq!(location_uri(&locations[0]), Some(file_uri(&main).as_str()));
    assert_eq!(location_uri(&locations[1]), None);
    assert_eq!(location_uri(&locations[2]), None);
}

#[tokio::test]
async fn a_replayed_session_carries_the_spans_it_settled_with() {
    let daemon = Daemon::new();
    daemon.file("src/main.rs", b"fn main() {}\n");
    let session = daemon.session().await;
    let id = daemon.say(&session, "see `src/main.rs:12`").await;
    daemon.settle(&session).await;
    let live = daemon.links(&session, id).await;
    assert_eq!(live.len(), 1);

    let restored = restore(&daemon.sessions_dir()).await;
    let held = restored.sessions.get(&session.id).expect("restored");
    assert_eq!(message_links(&entry_body(&held.transcript, id).await), live);
}

#[tokio::test]
async fn a_failed_turn_links_too() {
    let daemon = Daemon::new();
    daemon.file("src/main.rs", b"fn main() {}\n");
    let session = daemon.session().await;
    let id = daemon.say(&session, "see `src/main.rs`").await;
    end_session_turn(
        &daemon.state,
        &session.id,
        Err(agent_client_protocol::Error::internal_error().data("the agent failed")),
    )
    .await;

    assert_eq!(daemon.links(&session, id).await.len(), 1);
}

#[tokio::test]
async fn an_amendment_is_made_to_the_body_held_when_it_lands() {
    let daemon = Daemon::new();
    let main = daemon.file("src/main.rs", b"fn main() {}\n");
    let session = daemon.session().await;
    let id = daemon
        .call(&session, vec![v2::ToolCallLocation::new(main)])
        .await;
    let EntryBody::ToolCallUpdate(call) = daemon.body(&session, id).await else {
        panic!("a call");
    };
    update_entry(
        &daemon.state,
        &session.id,
        &session.transcript,
        id,
        EntryBody::ToolCallUpdate(call.status(v2::ToolCallStatus::Failed)),
    )
    .await;

    amend_entry(
        &daemon.state,
        &session.id,
        &session.transcript,
        id,
        |held| {
            let EntryBody::ToolCallUpdate(call) = held else {
                return None;
            };
            Some(EntryBody::ToolCallUpdate(call.clone().title("amended")))
        },
    )
    .await;

    let EntryBody::ToolCallUpdate(call) = daemon.body(&session, id).await else {
        panic!("a call");
    };
    assert_eq!(call.status.value(), Some(&v2::ToolCallStatus::Failed));
    assert_eq!(call.title.value().map(String::as_str), Some("amended"));
}

#[tokio::test]
async fn a_turn_whose_links_miss_their_deadline_ends_unlinked() {
    let daemon = Daemon::new();
    daemon.file("src/main.rs", b"fn main() {}\n");
    let session = daemon.session().await;
    let id = daemon.say(&session, "see `src/main.rs`").await;

    let stalled = session.transcript.lock().await;
    link_turn(
        &daemon.state,
        &session.id,
        &session.transcript,
        std::time::Duration::from_millis(50),
    )
    .await;
    drop(stalled);

    assert_eq!(daemon.links(&session, id).await, vec![]);
}

mod wikilinks {
    use super::*;

    fn vault(daemon: &Daemon) -> PathBuf {
        std::fs::create_dir_all(daemon.root().join("vault/.obsidian")).expect("vault");
        daemon.root().join("vault")
    }

    #[tokio::test]
    async fn a_bare_wikilink_links_the_note_it_names() {
        let daemon = Daemon::new();
        let note = daemon.file("notes/todo.md", b"- a\n");
        let session = daemon.session().await;
        let text = "see [[todo]] now";

        let links = daemon.linked_by(&session, text).await;

        assert_eq!(links, vec![link(4, 12, &note, None)]);
        assert_eq!(marked(text, &links[0]), b"[[todo]]");
    }

    #[tokio::test]
    async fn an_alias_links_the_target_over_the_whole_markup() {
        let daemon = Daemon::new();
        let note = daemon.file("todo.md", b"- a\n");
        let session = daemon.session().await;
        let text = "[[todo|the list]]";

        let links = daemon.linked_by(&session, text).await;

        assert_eq!(links, vec![link(0, 17, &note, None)]);
    }

    #[tokio::test]
    async fn a_heading_rides_on_the_span() {
        let daemon = Daemon::new();
        let note = daemon.file("todo.md", b"# Later\n");
        let session = daemon.session().await;

        let links = daemon.linked_by(&session, "[[todo#Later]]").await;

        assert_eq!(links, vec![headed(link(0, 14, &note, None), "Later")]);
    }

    #[tokio::test]
    async fn a_block_reference_links_the_file_with_no_heading() {
        let daemon = Daemon::new();
        let note = daemon.file("todo.md", b"- a ^abc\n");
        let session = daemon.session().await;

        let links = daemon.linked_by(&session, "[[todo#^abc]]").await;

        assert_eq!(links, vec![link(0, 13, &note, None)]);
    }

    #[tokio::test]
    async fn an_embed_links_from_its_bang() {
        let daemon = Daemon::new();
        let note = daemon.file("todo.md", b"- a\n");
        let session = daemon.session().await;
        let text = "a ![[todo]]";

        let links = daemon.linked_by(&session, text).await;

        assert_eq!(links, vec![link(2, 11, &note, None)]);
        assert_eq!(marked(text, &links[0]), b"![[todo]]");
    }

    #[tokio::test]
    async fn a_target_with_an_extension_is_taken_as_written() {
        let daemon = Daemon::new();
        let log = daemon.file("run.log", b"ok\n");
        daemon.file("run.log.md", b"not this\n");
        let session = daemon.session().await;

        let links = daemon.linked_by(&session, "[[run.log]]").await;

        assert_eq!(links, vec![link(0, 11, &log, None)]);
    }

    #[tokio::test]
    async fn a_wikilink_in_a_code_span_or_fence_is_not_a_link() {
        let daemon = Daemon::new();
        daemon.file("todo.md", b"- a\n");
        let session = daemon.session().await;

        let links = daemon
            .linked_by(&session, "`[[todo]]`\n```\n[[todo]]\n```")
            .await;

        assert_eq!(links, vec![]);
    }

    #[tokio::test]
    async fn a_wikilink_that_resolves_nowhere_gets_no_span() {
        let daemon = Daemon::new();
        daemon.file("todo.md", b"- a\n");
        let session = daemon.session().await;

        let links = daemon
            .linked_by(&session, "[[missing]] [[#Same]] [[a/b]] [[todo]]")
            .await;

        assert_eq!(links.len(), 1);
        assert_eq!(links[0].start, 30);
    }

    #[tokio::test]
    async fn a_name_resolves_anywhere_in_the_vault_holding_the_sessions_directory() {
        let daemon = Daemon::new();
        let vault = vault(&daemon);
        let note = daemon.file("vault/notes/deep/todo.md", b"- a\n");
        std::fs::create_dir_all(vault.join("work")).expect("work");
        daemon.file("elsewhere/todo.md", b"other vault\n");
        let session = daemon.session_in(vault.join("work")).await;

        let links = daemon.linked_by(&session, "[[todo]]").await;

        assert_eq!(links, vec![link(0, 8, &note, None)]);
    }

    #[tokio::test]
    async fn without_an_obsidian_directory_the_whole_root_is_the_vault() {
        let daemon = Daemon::new();
        let note = daemon.file("a/notes/todo.md", b"- a\n");
        std::fs::create_dir_all(daemon.root().join("b/work")).expect("work");
        let session = daemon.session_in(daemon.root().join("b/work")).await;

        let links = daemon.linked_by(&session, "[[todo]]").await;

        assert_eq!(links, vec![link(0, 8, &note, None)]);
    }

    #[tokio::test]
    async fn a_target_with_a_slash_is_a_path_from_the_top_of_the_vault() {
        let daemon = Daemon::new();
        let vault = vault(&daemon);
        let note = daemon.file("vault/notes/todo.md", b"- a\n");
        daemon.file("vault/work/notes/todo.md", b"nearer\n");
        std::fs::create_dir_all(vault.join("work")).expect("work");
        let session = daemon.session_in(vault.join("work")).await;

        let links = daemon.linked_by(&session, "[[notes/todo]] [[../x]]").await;

        assert_eq!(links, vec![link(0, 14, &note, None)]);
    }

    #[tokio::test]
    async fn the_same_folder_wins_over_a_note_elsewhere() {
        let daemon = Daemon::new();
        daemon.file("a/todo.md", b"far\n");
        let near = daemon.file("b/todo.md", b"near\n");
        let session = daemon.session_in(daemon.root().join("b")).await;

        let links = daemon.linked_by(&session, "[[todo]]").await;

        assert_eq!(links, vec![link(0, 8, &near, None)]);
    }

    #[tokio::test]
    async fn a_tie_between_equally_near_notes_goes_to_the_first_path() {
        let daemon = Daemon::new();
        let first = daemon.file("a/todo.md", b"first\n");
        daemon.file("b/todo.md", b"second\n");
        std::fs::create_dir_all(daemon.root().join("c")).expect("c");
        let session = daemon.session_in(daemon.root().join("c")).await;

        let links = daemon.linked_by(&session, "[[todo]]").await;

        assert_eq!(links, vec![link(0, 8, &first, None)]);
    }

    #[tokio::test]
    async fn a_note_added_after_the_index_was_built_is_found() {
        let daemon = Daemon::new();
        let early = daemon.file("early.md", b"- a\n");
        let session = daemon.session().await;
        assert_eq!(
            daemon.linked_by(&session, "[[early]]").await,
            vec![link(0, 9, &early, None)]
        );

        let late = daemon.file("sub/late.md", b"- b\n");

        assert_eq!(
            daemon.linked_by(&session, "[[late]]").await,
            vec![link(0, 8, &late, None)]
        );
    }

    #[tokio::test]
    async fn a_note_outside_every_root_is_not_reached() {
        let daemon = Daemon::new();
        let session = daemon.session().await;
        std::fs::write(daemon.outside().join("secret.md"), b"x").expect("file");

        assert_eq!(daemon.linked_by(&session, "[[secret]]").await, vec![]);
    }

    #[tokio::test]
    async fn a_session_without_a_directory_links_no_wikilink() {
        let daemon = Daemon::new();
        daemon.file("todo.md", b"- a\n");
        let session = daemon.without_a_cwd().await;

        assert_eq!(daemon.linked_by(&session, "[[todo]]").await, vec![]);
    }
}

mod vault_links {
    use super::*;

    const URL: &str = "obsidian://open?vault=notes&file=tasks%2Fmy%20note";

    fn registers(daemon: &Daemon, folders: &[PathBuf]) {
        let vaults: serde_json::Map<_, _> = folders
            .iter()
            .enumerate()
            .map(|(id, path)| (format!("v{id}"), serde_json::json!({ "path": path })))
            .collect();
        let registry = daemon.base.join("obsidian.json");
        let listed = serde_json::json!({ "vaults": vaults }).to_string();
        std::fs::write(&registry, listed).expect("registry");
        daemon.state.vaults.read_registry_at(registry);
    }

    fn daemon_with_a_vault() -> (Daemon, PathBuf) {
        let daemon = Daemon::new();
        let note = daemon.file("notes/tasks/my note.md", b"# Note\n");
        registers(&daemon, &[daemon.root().join("notes")]);
        (daemon, note)
    }

    fn over(text: &str, url: &str, path: &Path) -> FileLink {
        let start = text.find(url).expect("spelled");
        link(start, start + url.len(), path, None)
    }

    #[tokio::test]
    async fn a_vault_url_links_the_note_it_names_over_the_url() {
        let (daemon, note) = daemon_with_a_vault();
        let session = daemon.session().await;
        let text = format!("é see [the note]({URL}).");

        let links = daemon.linked_by(&session, &text).await;

        assert_eq!(links, vec![over(&text, URL, &note)]);
        assert_eq!(marked(&text, &links[0]), URL.as_bytes());
    }

    #[tokio::test]
    async fn a_vault_url_resolves_whatever_the_sessions_directory() {
        let (daemon, note) = daemon_with_a_vault();
        let text = format!("[n]({URL})");
        let elsewhere = daemon.without_a_cwd().await;

        let links = daemon.linked_by(&elsewhere, &text).await;

        assert_eq!(links, vec![over(&text, URL, &note)]);
    }

    #[tokio::test]
    async fn a_file_with_an_extension_keeps_it_and_one_without_gains_md() {
        let (daemon, _) = daemon_with_a_vault();
        let board = daemon.file("notes/board.canvas", b"{}\n");
        let dotted = daemon.file("notes/v1.2 notes.md", b"- a\n");
        let session = daemon.session().await;
        let (one, other) = (
            "obsidian://open?vault=notes&file=board.canvas",
            "obsidian://open?vault=notes&file=/v1.2%20notes",
        );
        let text = format!("[a]({one}) [b]({other})");

        assert_eq!(
            daemon.linked_by(&session, &text).await,
            vec![over(&text, one, &board), over(&text, other, &dotted)]
        );
    }

    #[tokio::test]
    async fn an_absent_file_vault_or_path_leaves_the_url_as_it_is() {
        let (daemon, _) = daemon_with_a_vault();
        let session = daemon.session().await;

        for url in [
            "obsidian://open?vault=notes&file=absent",
            "obsidian://open?vault=other&file=tasks%2Fmy%20note",
            "obsidian://open?vault=notes&file=tasks",
            "obsidian://open?vault=notes",
        ] {
            let links = daemon.linked_by(&session, &format!("[n]({url})")).await;
            assert_eq!(links, vec![], "{url}");
        }
    }

    #[tokio::test]
    async fn a_file_outside_every_root_gets_no_span() {
        let (daemon, _) = daemon_with_a_vault();
        std::fs::write(daemon.outside().join("secret.md"), b"x").expect("file");
        std::os::unix::fs::symlink(
            daemon.outside().join("secret.md"),
            daemon.root().join("notes/linked.md"),
        )
        .expect("symlink");
        registers(&daemon, &[daemon.root().join("notes"), daemon.outside()]);
        let session = daemon.session().await;

        for url in [
            "obsidian://open?vault=outside&file=secret",
            "obsidian://open?vault=notes&file=linked",
            "obsidian://open?vault=notes&file=..%2F..%2Foutside%2Fsecret",
        ] {
            let links = daemon.linked_by(&session, &format!("[n]({url})")).await;
            assert_eq!(links, vec![], "{url}");
        }
    }

    #[tokio::test]
    async fn a_note_linked_into_the_vault_from_another_root_folder_resolves() {
        let (daemon, _) = daemon_with_a_vault();
        let kept = daemon.file("kept/real.md", b"x\n");
        std::os::unix::fs::symlink(&kept, daemon.root().join("notes/linked.md")).expect("symlink");
        let session = daemon.session().await;
        let url = "obsidian://open?vault=notes&file=linked";
        let text = format!("[n]({url})");

        assert_eq!(
            daemon.linked_by(&session, &text).await,
            vec![over(&text, url, &kept)]
        );
    }

    #[tokio::test]
    async fn a_vault_opened_after_the_daemon_started_is_found() {
        let (daemon, _) = daemon_with_a_vault();
        let session = daemon.session().await;
        let late = daemon.file("late/a.md", b"a\n");
        let url = "obsidian://open?vault=late&file=a";
        let text = format!("[n]({url})");
        assert_eq!(daemon.linked_by(&session, &text).await, vec![]);

        registers(&daemon, &[daemon.root().join("late")]);

        assert_eq!(
            daemon.linked_by(&session, &text).await,
            vec![over(&text, url, &late)]
        );
    }

    #[tokio::test]
    async fn spans_of_every_form_come_in_source_order() {
        let (daemon, note) = daemon_with_a_vault();
        let readme = daemon.file("README.md", b"r\n");
        let session = daemon.session().await;
        let text = format!("[n]({URL}) then `README.md` then <{URL}>");

        let links = daemon.linked_by(&session, &text).await;

        let last = text.rfind(URL).expect("spelled");
        assert_eq!(
            links,
            vec![
                over(&text, URL, &note),
                over(&text, "README.md", &readme),
                link(last, last + URL.len(), &note, None),
            ]
        );
    }

    #[tokio::test]
    async fn a_streaming_message_and_a_users_carry_no_vault_link() {
        let (daemon, _) = daemon_with_a_vault();
        let session = daemon.session().await;
        let text = format!("[n]({URL})");
        let streaming = daemon.say(&session, &text).await;
        let prompt = record_entry(&daemon.state, &session.id, &session.transcript, |id| {
            EntryBody::UserMessage(
                v2::UserMessage::new(format!("msg-{id}")).content(vec![text.as_str().into()]),
            )
        })
        .await;
        let sent = daemon.body(&session, prompt).await;

        assert_eq!(daemon.links(&session, streaming).await, vec![]);
        daemon.settle(&session).await;
        assert_eq!(daemon.links(&session, streaming).await.len(), 1);
        assert_eq!(daemon.body(&session, prompt).await, sent);
    }

    #[tokio::test]
    async fn a_span_on_a_url_survives_a_restore() {
        let (daemon, note) = daemon_with_a_vault();
        let session = daemon.session().await;
        let text = format!("[n]({URL})");
        let id = daemon.say(&session, &text).await;
        daemon.settle(&session).await;

        let restored = restore(&daemon.sessions_dir()).await;
        let held = restored.sessions.get(&session.id).expect("restored");

        assert_eq!(
            message_links(&entry_body(&held.transcript, id).await),
            vec![over(&text, URL, &note)]
        );
    }

    #[tokio::test]
    async fn a_fetched_file_marks_its_vault_links() {
        let (daemon, note) = daemon_with_a_vault();
        let text = format!("---\na: b\n---\n[n]({URL}) and `{URL}`\n");
        let guide = daemon.file("guide.md", text.as_bytes());

        let (_, links) = daemon.fetched_links(&guide).await;

        assert_eq!(links, vec![over(&text, URL, &note)]);
    }
}

mod fetched_markdown {
    use super::*;

    #[tokio::test]
    async fn a_fetched_file_marks_its_relative_links_and_wikilinks() {
        let daemon = Daemon::new();
        std::fs::create_dir_all(daemon.root().join(".obsidian")).expect("vault");
        let sibling = daemon.file("docs/sibling.md", b"s\n");
        let up = daemon.file("top.md", b"t\n");
        let named = daemon.file("notes/named.md", b"n\n");
        let text =
            "[a](sibling.md) [b](../top.md:4) [[named#Part]] `sibling.md` [c](https://x.y/z.md)\n";
        let guide = daemon.file("docs/guide.md", text.as_bytes());

        let (fetched, links) = daemon.fetched_links(&guide).await;

        assert_eq!(fetched, text);
        assert_eq!(
            links,
            vec![
                link(1, 2, &sibling, None),
                link(17, 18, &up, Some(4)),
                headed(link(33, 47, &named, None), "Part"),
            ]
        );
        assert_eq!(marked(text, &links[2]), b"[[named#Part]]");
    }

    #[tokio::test]
    async fn a_fetched_file_marks_no_link_to_a_file_that_is_not_text() {
        let daemon = Daemon::new();
        std::fs::create_dir_all(daemon.root().join(".obsidian")).expect("vault");
        daemon.file("docs/pic.png", super::PNG);
        let sibling = daemon.file("docs/sibling.md", b"s\n");
        let text = "[a](pic.png) [[pic.png]] [b](sibling.md)\n";
        let guide = daemon.file("docs/guide.md", text.as_bytes());

        let (_, links) = daemon.fetched_links(&guide).await;

        assert_eq!(links, vec![link(26, 27, &sibling, None)]);
    }

    #[tokio::test]
    async fn a_wikilink_in_a_fetched_file_resolves_against_the_files_own_directory() {
        let daemon = Daemon::new();
        daemon.file("far/todo.md", b"far\n");
        let near = daemon.file("docs/todo.md", b"near\n");
        let guide = daemon.file("docs/guide.md", b"[[todo]]");

        let (_, links) = daemon.fetched_links(&guide).await;

        assert_eq!(links, vec![link(0, 8, &near, None)]);
    }

    #[tokio::test]
    async fn a_file_that_is_not_markdown_carries_no_links() {
        let daemon = Daemon::new();
        daemon.file("todo.md", b"- a\n");
        let notes = daemon.file("notes.txt", b"[[todo]] [x](todo.md)");

        let (_, links) = daemon.fetched_links(&notes).await;

        assert_eq!(links, vec![]);
    }

    #[tokio::test]
    async fn a_file_without_links_carries_none() {
        let daemon = Daemon::new();
        let plain = daemon.file("plain.md", b"# just prose\n");

        let (_, links) = daemon.fetched_links(&plain).await;

        assert_eq!(links, vec![]);
    }
}
