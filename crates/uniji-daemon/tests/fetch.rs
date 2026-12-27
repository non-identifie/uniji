//! `_sh.uniji/file/fetch` over what the daemon links: its own uploads, and the images and
//! file links an agent puts in the transcript (the protocol's files page).

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol::v1::schema::{
    ContentBlock as AcpBlock, ContentChunk, ImageContent, ResourceLink as AcpLink,
    SessionId as AcpSessionId, SessionNotification, SessionUpdate,
};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::media::{Store, link_agent_media};
use uniji_daemon::session_file::record_entry;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{PromptLog, harness_at, harness_rooted, prompt_stub_runner};
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::{
    RpcError,
    directory::{DirectoryListing, ListDirectoryRequest},
    error_code,
    file::{FetchFileRequest, UploadFileRequest},
    prompt::{BlobResourceContents, ContentBlock, file_uri, media_uri, upload_uri},
    request::ClientRequest,
    session::{NewSessionRequest, NewSessionResponse},
};

struct Daemon {
    state: Arc<SharedState>,
    dir: tempfile::TempDir,
}

impl Daemon {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let (state, _events) = harness_at(
            dir.path().join("sessions"),
            vec![(
                "stub".to_string(),
                prompt_stub_runner("stub", None, PromptLog::new()),
            )],
        );
        Self { state, dir }
    }

    /// A daemon whose only browsable root is `<dir>/root`.
    fn rooted() -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let root = dir.path().join("root");
        std::fs::create_dir(&root).expect("root");
        let (state, _events) = harness_rooted(&[root]);
        Self { state, dir }
    }

    fn root(&self) -> std::path::PathBuf {
        self.dir.path().join("root")
    }

    async fn list_root(&self) -> DirectoryListing {
        let listing = handle_request(
            ClientRequest::ListDirectory(ListDirectoryRequest::default()),
            &self.state,
        )
        .await
        .expect("lists");
        serde_json::from_value(listing).expect("a listing")
    }

    fn sessions_dir(&self) -> &Path {
        &self.state.sessions_dir
    }

    async fn fetch(&self, uri: &str) -> Result<BlobResourceContents, RpcError> {
        self.fetch_as(None, uri).await
    }

    async fn fetch_as(
        &self,
        session_id: Option<&str>,
        uri: &str,
    ) -> Result<BlobResourceContents, RpcError> {
        let fetched = handle_request(
            ClientRequest::FetchFile(FetchFileRequest {
                agent: None,
                uri: uri.to_string(),
                session_id: session_id.map(str::to_string),
                preview: None,
            }),
            &self.state,
        )
        .await?;
        Ok(serde_json::from_value(fetched).expect("a blob"))
    }

    /// Fetches upload `id` as a session whose prompt links it.
    async fn fetch_upload(&self, id: &str) -> Result<BlobResourceContents, RpcError> {
        let session_id = self.prompt_with(&upload_uri(id)).await;
        self.fetch_as(Some(&session_id), &upload_uri(id)).await
    }

    async fn prompt_with(&self, uri: &str) -> String {
        self.record_link(uri, |id, link| {
            EntryBody::UserMessage(v2::UserMessage::new(format!("msg-{id}")).content(vec![link]))
        })
        .await
    }

    async fn upload_to(&self, session_id: &str, bytes: &[u8]) -> String {
        let answer = handle_request(
            ClientRequest::UploadFile(UploadFileRequest {
                session_id: session_id.to_string(),
                name: "a.txt".to_string(),
                mime_type: "text/plain".to_string(),
                data: data_encoding::BASE64.encode(bytes),
            }),
            &self.state,
        )
        .await
        .expect("uploaded");
        match serde_json::from_value::<ContentBlock>(answer).expect("a content block") {
            ContentBlock::ResourceLink(link) => link.uri,
            other => panic!("an upload answers a resource link, not {other:?}"),
        }
    }

    async fn agent_says(&self, block: AcpBlock) -> AcpBlock {
        let notification = SessionNotification::new(
            AcpSessionId::new("acp-1"),
            SessionUpdate::AgentMessageChunk(ContentChunk::new(block)),
        );
        match link_agent_media(notification, self.sessions_dir())
            .await
            .update
        {
            SessionUpdate::AgentMessageChunk(chunk) => chunk.content,
            other => panic!("still a message chunk, not {other:?}"),
        }
    }

    /// Records `uri` in a new session's transcript, as the fold does for a
    /// link, and returns that session.
    async fn link_in_a_transcript(&self, uri: &str) -> String {
        self.record_link(uri, |id, link| {
            EntryBody::AgentMessage(v2::AgentMessage::new(format!("msg-{id}")).content(vec![link]))
        })
        .await
    }

    async fn new_session(&self) -> String {
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &self.state,
        )
        .await
        .expect("the adapter starts");
        serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string()
    }

    async fn record_link(
        &self,
        uri: &str,
        body: impl FnOnce(uniji_protocol::entry::EntryId, v2::ContentBlock) -> EntryBody,
    ) -> String {
        let session_id = self.new_session().await;
        let transcript = Arc::clone(
            &self
                .state
                .sessions
                .lock()
                .await
                .get(&session_id)
                .expect("held")
                .transcript,
        );
        let link = v2::ContentBlock::ResourceLink(v2::ResourceLink::new("a.png", uri));
        record_entry(&self.state, &session_id, &transcript, |id| body(id, link)).await;
        session_id
    }
}

fn bytes_of(blob: &BlobResourceContents) -> Vec<u8> {
    data_encoding::BASE64
        .decode(blob.blob.as_bytes())
        .expect("base64")
}

#[tokio::test]
async fn an_upload_is_fetched_whole() {
    let daemon = Daemon::new();
    let id = Store::uploads(daemon.sessions_dir())
        .keep(b"2026-10-30 trace", "text/plain")
        .await
        .expect("kept");

    assert!(upload_uri(&id).starts_with("uniji://upload/"));
    let fetched = daemon.fetch_upload(&id).await.expect("fetched");

    assert_eq!(bytes_of(&fetched), b"2026-10-30 trace");
    assert_eq!(
        fetched.mime_type.as_ref().map(AsRef::as_ref),
        Some("text/plain")
    );
    assert_eq!(fetched.uri, upload_uri(&id));
}

#[tokio::test]
async fn an_upload_is_fetched_only_in_a_session_that_holds_it() {
    let daemon = Daemon::new();
    let owner = daemon.new_session().await;
    let stranger = daemon.new_session().await;
    let uri = daemon.upload_to(&owner, b"2026-10-30 trace").await;

    for (session_id, why) in [
        (Some(stranger.as_str()), "another session"),
        (None, "no session"),
    ] {
        let refused = daemon.fetch_as(session_id, &uri).await.expect_err(why);
        assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND, "{why}");
    }
    let fetched = daemon
        .fetch_as(Some(&owner), &uri)
        .await
        .expect("its owner");
    assert_eq!(bytes_of(&fetched), b"2026-10-30 trace");
    let fork = daemon.prompt_with(&uri).await;
    assert!(
        daemon.fetch_as(Some(&fork), &uri).await.is_ok(),
        "a prompt carried it"
    );
    let sent_to = daemon
        .record_link(&uri, |id, link| {
            EntryBody::SessionMessage(
                v2::SessionMessage::new(format!("msg-{id}")).content(vec![link]),
            )
        })
        .await;
    assert!(
        daemon.fetch_as(Some(&sent_to), &uri).await.is_ok(),
        "a prompt a session sent carried it"
    );
}

#[tokio::test]
async fn an_upload_past_the_quota_is_refused() {
    let daemon = Daemon::new();
    let store = Store::uploads(daemon.sessions_dir()).with_limits(8, Duration::from_secs(3600));
    let first = store.keep(b"fresh!", "text/plain").await.expect("kept");

    let refused = store
        .keep(b"second", "text/plain")
        .await
        .expect_err("over the quota");

    assert_eq!(refused.kind(), std::io::ErrorKind::StorageFull);
    assert_eq!(
        bytes_of(&daemon.fetch_upload(&first).await.expect("kept")),
        b"fresh!",
        "an upload inside its grace period is not swept to make room"
    );
}

#[tokio::test]
async fn simultaneous_uploads_past_the_quota_admit_one() {
    let daemon = Daemon::new();
    let store = Store::uploads(daemon.sessions_dir()).with_limits(8, Duration::from_secs(3600));

    let (first, second) = tokio::join!(
        store.keep(b"first!", "text/plain"),
        store.keep(b"second", "text/plain"),
    );

    assert_eq!(
        [first.is_ok(), second.is_ok()]
            .iter()
            .filter(|kept| **kept)
            .count(),
        1,
        "{first:?} {second:?}"
    );
}

#[tokio::test]
async fn an_upload_sent_again_starts_its_grace_over() {
    let daemon = Daemon::new();
    let grace = Duration::from_secs(3600);
    let store = Store::uploads(daemon.sessions_dir()).with_limits(8, grace);
    let id = store.keep(b"orphan", "text/plain").await.expect("kept");
    std::fs::File::options()
        .write(true)
        .open(daemon.sessions_dir().with_file_name("uploads").join(&id))
        .and_then(|file| file.set_modified(std::time::SystemTime::now() - 2 * grace))
        .expect("aged past its grace");

    assert_eq!(
        store
            .keep(b"orphan", "text/plain")
            .await
            .expect("kept again"),
        id
    );
    let refused = store
        .keep(b"latest", "text/plain")
        .await
        .expect_err("the orphan is young again");

    assert_eq!(refused.kind(), std::io::ErrorKind::StorageFull);
    assert!(daemon.fetch_upload(&id).await.is_ok());
}

#[tokio::test]
async fn an_unreferenced_upload_is_swept_to_make_room() {
    let daemon = Daemon::new();
    std::fs::create_dir_all(daemon.sessions_dir()).expect("transcripts persist");
    let store = Store::uploads(daemon.sessions_dir()).with_limits(12, Duration::ZERO);
    let linked = store.keep(b"linked", "text/plain").await.expect("kept");
    daemon.prompt_with(&upload_uri(&linked)).await;
    let orphan = store.keep(b"orphan", "text/plain").await.expect("kept");

    let kept = store
        .keep(b"latest", "text/plain")
        .await
        .expect("room made");

    assert!(
        daemon.fetch_upload(&orphan).await.is_err(),
        "no transcript links the orphan"
    );
    assert!(
        !daemon
            .sessions_dir()
            .with_file_name("uploads")
            .join(format!("{orphan}.mime"))
            .exists()
    );
    for (id, bytes) in [(&linked, b"linked"), (&kept, b"latest")] {
        let fetched = daemon.fetch_upload(id).await.expect("held");
        assert_eq!(bytes_of(&fetched), bytes);
    }
}

#[tokio::test]
async fn an_agent_image_becomes_a_link_that_fetches_its_bytes() {
    let daemon = Daemon::new();
    let png = b"\x89PNG\r\n\x1a\n";

    let linked = daemon
        .agent_says(AcpBlock::Image(ImageContent::new(
            data_encoding::BASE64.encode(png),
            "image/png",
        )))
        .await;

    let AcpBlock::ResourceLink(link) = linked else {
        panic!("an image becomes a link, not {linked:?}");
    };
    assert!(link.uri.starts_with("uniji://media/"), "{}", link.uri);
    assert_eq!(link.mime_type.as_deref(), Some("image/png"));
    assert_eq!(link.size, Some(8));
    let fetched = daemon.fetch(&link.uri).await.expect("fetched");
    assert_eq!(bytes_of(&fetched), png);
    assert_eq!(
        fetched.mime_type.as_ref().map(AsRef::as_ref),
        Some("image/png")
    );
}

#[tokio::test]
async fn an_agent_file_link_fetches_the_file_it_names() {
    let daemon = Daemon::new();
    let shot = daemon.dir.path().join("shot.png");
    std::fs::write(&shot, b"png bytes").expect("written");

    let linked = daemon
        .agent_says(AcpBlock::ResourceLink(AcpLink::new(
            "shot.png",
            format!("file://{}", shot.display()),
        )))
        .await;
    let AcpBlock::ResourceLink(link) = linked else {
        panic!("still a link, not {linked:?}");
    };
    assert!(link.uri.starts_with("uniji://media/"), "{}", link.uri);
    let session = daemon.link_in_a_transcript(&link.uri).await;

    let fetched = daemon
        .fetch_as(Some(&session), &link.uri)
        .await
        .expect("fetched");
    assert_eq!(bytes_of(&fetched), b"png bytes");

    std::fs::remove_file(&shot).expect("deleted");
    let refused = daemon
        .fetch_as(Some(&session), &link.uri)
        .await
        .expect_err("gone");
    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn a_path_no_transcript_links_is_not_read() {
    let daemon = Daemon::new();
    let secret = daemon.dir.path().join("secret.png");
    std::fs::write(&secret, b"never").expect("written");
    let forged = media_uri(&uniji_daemon::media::path_media_id(&secret));

    let refused = daemon.fetch(&forged).await.expect_err("never issued");

    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn an_unknown_upload_or_media_is_resource_not_found() {
    let daemon = Daemon::new();
    for uri in [
        upload_uri(&"0".repeat(64)),
        media_uri(&"0".repeat(64)),
        upload_uri("u7"),
    ] {
        let refused = daemon.fetch(&uri).await.expect_err("never held");
        assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND, "{uri}");
    }
}

#[tokio::test]
async fn a_uri_outside_the_daemons_schemes_is_refused_before_a_read() {
    let daemon = Daemon::new();
    for uri in [
        "https://example.com/a.png",
        "file:///etc/hosts",
        "other://media/AAAA",
        "other://upload/u1",
    ] {
        let refused = daemon.fetch(uri).await.expect_err("not issued");
        assert_eq!(refused.code, error_code::INVALID_PARAMS, "{uri}");
    }
}

#[tokio::test]
async fn a_path_a_client_put_in_its_own_prompt_is_not_read() {
    let daemon = Daemon::new();
    let secret = daemon.dir.path().join("secret.png");
    std::fs::write(&secret, b"never").expect("written");
    let forged = media_uri(&uniji_daemon::media::path_media_id(&secret));
    let session = daemon
        .record_link(&forged, |id, link| {
            EntryBody::UserMessage(v2::UserMessage::new(format!("msg-{id}")).content(vec![link]))
        })
        .await;

    let refused = daemon
        .fetch_as(Some(&session), &forged)
        .await
        .expect_err("never issued");

    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn a_path_linked_only_by_another_session_is_not_found() {
    let daemon = Daemon::new();
    let shot = daemon.dir.path().join("shot.png");
    std::fs::write(&shot, b"png bytes").expect("written");
    let uri = media_uri(&uniji_daemon::media::path_media_id(&shot));
    daemon.link_in_a_transcript(&uri).await;
    let other = daemon.new_session().await;

    let elsewhere = daemon
        .fetch_as(Some(&other), &uri)
        .await
        .expect_err("linked elsewhere");
    let nowhere = daemon
        .fetch_as(Some("no-such-session"), &uri)
        .await
        .expect_err("no session by that id");
    let unnamed = daemon.fetch(&uri).await.expect_err("no session named");

    for refused in [elsewhere, nowhere, unnamed] {
        assert_eq!(
            refused,
            RpcError::resource_not_found(&uri),
            "it is the file that is not there, whichever session asked"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_linked_fifo_is_not_found_and_does_not_block() {
    let daemon = Daemon::new();
    let fifo = daemon.dir.path().join("pipe.png");
    let made = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .expect("mkfifo runs");
    assert!(made.success(), "mkfifo");
    let uri = media_uri(&uniji_daemon::media::path_media_id(&fifo));
    let session = daemon.link_in_a_transcript(&uri).await;

    let refused = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        daemon.fetch_as(Some(&session), &uri),
    )
    .await
    .expect("answers without blocking")
    .expect_err("not a regular file");

    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn a_whole_file_over_the_limit_is_refused_unread() {
    let daemon = Daemon::new();
    let huge = daemon.dir.path().join("huge.png");
    std::fs::File::create(&huge)
        .and_then(|file| file.set_len(uniji_daemon::media::MAX_FETCH + 1))
        .expect("a sparse file");
    let uri = media_uri(&uniji_daemon::media::path_media_id(&huge));
    let session = daemon.link_in_a_transcript(&uri).await;

    let refused = daemon
        .fetch_as(Some(&session), &uri)
        .await
        .expect_err("over the limit");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
}

#[tokio::test]
async fn identical_images_kept_at_once_are_both_linked() {
    let dir = tempfile::tempdir().expect("temp dir");
    let sessions = dir.path().join("sessions");
    let keeps = (0..8).map(|_| {
        let sessions = sessions.clone();
        tokio::spawn(async move {
            Store::media(&sessions)
                .keep(b"same image", "image/png")
                .await
        })
    });
    let ids: Vec<String> = futures::future::join_all(keeps)
        .await
        .into_iter()
        .map(|joined| joined.expect("joined").expect("kept"))
        .collect();

    assert!(ids.windows(2).all(|pair| pair[0] == pair[1]));
}

fn canonical(path: &Path) -> std::path::PathBuf {
    std::fs::canonicalize(path).expect("canonical")
}

#[tokio::test]
async fn a_markdown_file_in_a_root_is_fetched_whole_as_markdown() {
    let daemon = Daemon::rooted();
    let readme = daemon.root().join("README.md");
    std::fs::write(&readme, b"# hi").expect("written");

    let fetched = daemon
        .fetch(&file_uri(&canonical(&readme)))
        .await
        .expect("fetched");

    assert_eq!(bytes_of(&fetched), b"# hi");
    assert_eq!(
        fetched.mime_type.as_ref().map(AsRef::as_ref),
        Some("text/markdown")
    );
}

#[tokio::test]
async fn another_text_file_in_a_root_is_fetched_as_text() {
    let daemon = Daemon::rooted();
    for name in ["notes.rs", "justfile"] {
        let path = daemon.root().join(name);
        std::fs::write(&path, b"check:\n  cargo test\n").expect("written");

        let fetched = daemon
            .fetch(&file_uri(&canonical(&path)))
            .await
            .expect("fetched");

        assert_eq!(
            fetched.mime_type.as_ref().map(AsRef::as_ref),
            Some("text/plain"),
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_directory_listing_entry_gives_the_uri_to_fetch() {
    let daemon = Daemon::rooted();
    std::fs::write(daemon.root().join("README.md"), b"# hi").expect("written");

    let listing = daemon.list_root().await;
    let entry = listing
        .entries
        .iter()
        .find(|entry| entry.name == "README.md")
        .expect("listed");
    let fetched = daemon.fetch(&file_uri(&entry.path)).await.expect("fetched");

    assert_eq!(bytes_of(&fetched), b"# hi");
}

#[tokio::test]
async fn a_path_outside_every_root_is_not_read() {
    let daemon = Daemon::rooted();
    let outside = daemon.dir.path().join("outside");
    std::fs::create_dir(&outside).expect("outside");
    std::fs::write(outside.join("secret.txt"), b"never").expect("written");
    let climbed = daemon.root().join("..").join("outside").join("secret.txt");

    for path in [canonical(&outside.join("secret.txt")), climbed] {
        let refused = daemon.fetch(&file_uri(&path)).await.expect_err("outside");
        assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND, "{path:?}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_symlink_in_a_root_pointing_out_is_not_read() {
    let daemon = Daemon::rooted();
    let secret = daemon.dir.path().join("secret.txt");
    std::fs::write(&secret, b"never").expect("written");
    let link = daemon.root().join("link.txt");
    std::os::unix::fs::symlink(&secret, &link).expect("symlink");

    let refused = daemon
        .fetch(&file_uri(&canonical(&daemon.root()).join("link.txt")))
        .await
        .expect_err("escapes");

    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn a_directory_or_absent_path_in_a_root_is_resource_not_found() {
    let daemon = Daemon::rooted();
    std::fs::create_dir(daemon.root().join("inside")).expect("inside");
    let root = canonical(&daemon.root());

    for path in [root.join("inside"), root.join("absent.md")] {
        let refused = daemon
            .fetch(&file_uri(&path))
            .await
            .expect_err("not a file");
        assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND, "{path:?}");
    }
}

#[tokio::test]
async fn a_binary_file_in_a_root_answers_as_an_absent_one() {
    let daemon = Daemon::rooted();
    let blob = daemon.root().join("blob");
    std::fs::write(&blob, [0u8, 1, 2]).expect("written");
    let blob_uri = file_uri(&canonical(&blob));
    let absent_uri = file_uri(&canonical(&daemon.root()).join("absent"));

    let refused = daemon.fetch(&blob_uri).await.expect_err("not text");
    let absent = daemon.fetch(&absent_uri).await.expect_err("absent");

    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
    assert_eq!(refused.data, absent.data);
    assert_eq!(
        refused.message.replace(&blob_uri, "<uri>"),
        absent.message.replace(&absent_uri, "<uri>")
    );
}

const PNG_SIGNATURE: &[u8] = b"\x89PNG\r\n\x1a\n";

#[tokio::test]
async fn an_image_in_a_root_is_fetched_whole_with_the_type_its_bytes_name() {
    let daemon = Daemon::rooted();
    for (name, bytes, mime_type) in [
        ("shot.png", PNG_SIGNATURE, "image/png"),
        ("photo.jpg", b"\xff\xd8\xff\xe0\0\x10JFIF", "image/jpeg"),
        ("loop.gif", b"GIF89a\x01\0\x01\0", "image/gif"),
        ("still.webp", b"RIFF\x04\0\0\0WEBPVP8 ", "image/webp"),
        ("unnamed", PNG_SIGNATURE, "image/png"),
    ] {
        let path = daemon.root().join(name);
        std::fs::write(&path, bytes).expect("written");

        let fetched = daemon
            .fetch(&file_uri(&canonical(&path)))
            .await
            .unwrap_or_else(|refused| panic!("{name}: {refused:?}"));

        assert_eq!(bytes_of(&fetched), bytes, "{name}");
        assert_eq!(
            fetched.mime_type.as_ref().map(|mime| &*mime.0),
            Some(mime_type),
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_file_named_as_an_image_is_served_as_what_its_bytes_are() {
    let daemon = Daemon::rooted();
    let text = daemon.root().join("notes.png");
    std::fs::write(&text, b"plain words").expect("written");
    let pdf = daemon.root().join("paper.png");
    std::fs::write(&pdf, b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n").expect("written");

    let fetched = daemon
        .fetch(&file_uri(&canonical(&text)))
        .await
        .expect("fetched");
    let refused = daemon
        .fetch(&file_uri(&canonical(&pdf)))
        .await
        .expect_err("neither text nor an image");

    assert_eq!(
        fetched.mime_type.as_ref().map(|mime| &*mime.0),
        Some("text/plain")
    );
    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn an_image_outside_every_root_or_linked_out_of_one_is_not_read() {
    let daemon = Daemon::rooted();
    let outside = daemon.dir.path().join("outside.png");
    std::fs::write(&outside, PNG_SIGNATURE).expect("written");
    let link = daemon.root().join("inside.png");
    std::os::unix::fs::symlink(&outside, &link).expect("linked");

    for path in [
        canonical(&outside),
        canonical(&daemon.root()).join("inside.png"),
    ] {
        let refused = daemon.fetch(&file_uri(&path)).await.expect_err("outside");
        assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND, "{path:?}");
    }
}

#[tokio::test]
async fn an_image_in_a_root_over_the_limit_is_too_large() {
    let daemon = Daemon::rooted();
    let huge = daemon.root().join("huge.png");
    let limit = usize::try_from(uniji_daemon::media::MAX_FETCH).expect("fits");
    let mut bytes = PNG_SIGNATURE.to_vec();
    bytes.resize(limit + 1, 0);
    std::fs::write(&huge, bytes).expect("written");

    let refused = daemon
        .fetch(&file_uri(&canonical(&huge)))
        .await
        .expect_err("over the limit");

    assert_eq!(refused.reason(), Some("tooLarge"));
}

#[tokio::test]
async fn a_text_file_in_a_root_over_the_limit_is_refused_unread() {
    let daemon = Daemon::rooted();
    let huge = daemon.root().join("huge.txt");
    let limit = usize::try_from(uniji_daemon::media::MAX_FETCH).expect("fits");
    std::fs::write(&huge, vec![b'a'; limit + 1]).expect("written");

    let refused = daemon
        .fetch(&file_uri(&canonical(&huge)))
        .await
        .expect_err("over the limit");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
}

#[tokio::test]
async fn a_file_uri_that_is_not_an_absolute_path_is_refused() {
    let daemon = Daemon::rooted();
    for uri in ["uniji://file", "uniji://file/%FF"] {
        let refused = daemon.fetch(uri).await.expect_err("not a path");
        assert_eq!(refused.code, error_code::INVALID_PARAMS, "{uri}");
    }
    let climbing = daemon
        .fetch("uniji://file/%2e%2e")
        .await
        .expect_err("outside");
    assert_eq!(climbing.code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn a_media_link_to_a_file_in_a_root_still_needs_a_transcript() {
    let daemon = Daemon::rooted();
    let readme = canonical(&daemon.root()).join("README.md");
    std::fs::write(&readme, b"# hi").expect("written");
    let media = media_uri(&uniji_daemon::media::path_media_id(&readme));

    let refused = daemon.fetch(&media).await.expect_err("not linked");

    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn a_path_that_needs_percent_encoding_is_fetched() {
    let daemon = Daemon::rooted();
    let dir = daemon.root().join("My Notes");
    std::fs::create_dir(&dir).expect("dir");
    std::fs::write(dir.join("100% #1 é.md"), b"# hi").expect("written");

    let listing = handle_request(
        ClientRequest::ListDirectory(ListDirectoryRequest {
            agent: None,
            path: Some(canonical(&dir)),
        }),
        &daemon.state,
    )
    .await
    .expect("lists");
    let listing: DirectoryListing = serde_json::from_value(listing).expect("a listing");
    let entry = listing.entries.first().expect("one entry");
    let uri = file_uri(&entry.path);

    assert!(
        uri.ends_with("/My%20Notes/100%25%20%231%20%C3%A9.md"),
        "{uri}"
    );
    let fetched = daemon.fetch(&uri).await.expect("fetched");
    assert_eq!(bytes_of(&fetched), b"# hi");
}
