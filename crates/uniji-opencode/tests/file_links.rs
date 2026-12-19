//! The links a reply carries to files under `OpenCode`'s projects, and fetching them.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use uniji_opencode::Hub;
use uniji_opencode::testing::FakeOpenCode;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::file::FetchFileRequest;
use uniji_protocol::file_link::{FileLink, blob_links, message_links};
use uniji_protocol::prompt::{BlobResourceContents, file_uri, media_uri};
use uniji_protocol::session::{OpenSessionRequest, OpenSessionResponse};
use uniji_server::file_links::host_media_id;
use uniji_server::snapshot::SnapshotHold;

use crate::common::connected;

const SESSION: &str = "ses_01JCAAAAAAAAAAAAAAAAAAAAAA";
const ROOT: &str = "/Users/demo/Code/app";

fn png() -> Vec<u8> {
    b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\0\0\0\x03\0\0\0\x02".to_vec()
}

fn at(relative: &str) -> String {
    format!("{ROOT}/{relative}")
}

async fn opened(hub: &Hub) -> OpenSessionResponse {
    let reply = hub
        .open_session(
            OpenSessionRequest {
                session_id: SESSION.into(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opened");
    serde_json::from_value(reply).expect("an opened session")
}

async fn project_with_files() -> (FakeOpenCode, Arc<Hub>) {
    let (fake, hub) = connected().await;
    fake.set_projects(vec![
        json!({"id": "prj_app", "canonical": ROOT, "vcs": "git"}),
    ]);
    fake.set_messages(SESSION, Vec::new());
    fake.set_file(
        &at("docs/notes.md"),
        b"# Notes\n\n[the shot](../shot.png) and [b](b.md)\n",
    );
    fake.set_file(&at("docs/b.md"), b"# b\n");
    fake.set_file(&at("shot.png"), &png());
    fake.set_file("/etc/hosts", b"127.0.0.1 localhost\n");
    (fake, hub)
}

/// Streams a turn whose reply is `text` and returns the transcript once it ends.
async fn reply(fake: &FakeOpenCode, hub: &Hub, text: &str) -> Vec<EntryBody> {
    opened(hub).await;
    for _ in 0..200 {
        if fake.event_streams() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let part = json!({"sessionID": SESSION, "assistantMessageID": "msg_a", "ordinal": 0});
    let mut ended = part.clone();
    ended["text"] = json!(text);
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    fake.emit("session.text.started", part);
    fake.emit("session.text.ended", ended);
    fake.emit("session.execution.succeeded", json!({"sessionID": SESSION}));
    for _ in 0..200 {
        let held: Vec<EntryBody> = opened(hub)
            .await
            .transcript
            .into_iter()
            .map(|entry| entry.body)
            .collect();
        if held
            .iter()
            .any(|body| matches!(body, EntryBody::TurnEnd(_)))
        {
            return held;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("the turn never ended");
}

fn links(held: &[EntryBody]) -> Vec<FileLink> {
    held.iter().flat_map(message_links).collect()
}

async fn fetch(
    hub: &Hub,
    uri: &str,
    session_id: Option<&str>,
) -> Result<BlobResourceContents, RpcError> {
    let reply = hub
        .fetch(&FetchFileRequest {
            agent: None,
            uri: uri.to_string(),
            session_id: session_id.map(str::to_string),
            preview: None,
        })
        .await?;
    Ok(serde_json::from_value(reply).expect("a blob"))
}

fn bytes_of(blob: &BlobResourceContents) -> Vec<u8> {
    data_encoding::BASE64
        .decode(blob.blob.as_bytes())
        .expect("base64")
}

#[tokio::test]
async fn a_reply_links_a_text_file_to_the_reader_and_an_image_as_media() {
    let (fake, hub) = project_with_files().await;

    let held = reply(
        &fake,
        &hub,
        "See `docs/notes.md:2`, `shot.png`, `gone.rs` and `/etc/hosts`.",
    )
    .await;

    let media = media_uri(&host_media_id(Path::new(&at("shot.png"))));
    let read: Vec<_> = links(&held)
        .into_iter()
        .map(|link| (link.uri, link.mime_type, link.line))
        .collect();
    assert_eq!(
        read,
        [
            (file_uri(Path::new(&at("docs/notes.md"))), None, Some(2)),
            (media.clone(), Some("image/png".to_string()), None),
        ]
    );
    let sniffed = fake
        .targets()
        .into_iter()
        .filter(|target| target.starts_with("/api/fs/read/"))
        .collect::<Vec<_>>();
    assert!(
        sniffed
            .iter()
            .all(|target| target.ends_with("location%5Bdirectory%5D=%2FUsers%2Fdemo%2FCode%2Fapp")),
        "every lookup is located at the project: {sniffed:?}"
    );

    let image = fetch(&hub, &media, Some(SESSION)).await.expect("fetched");
    assert_eq!(
        (
            bytes_of(&image),
            image.mime_type.as_ref().map(AsRef::as_ref)
        ),
        (png(), Some("image/png"))
    );
    let elsewhere = fetch(&hub, &media, None).await.expect_err("no session");
    assert_eq!(elsewhere.code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn a_path_fetch_reads_a_text_file_in_a_project_with_its_links() {
    let (_fake, hub) = project_with_files().await;

    let notes = fetch(&hub, &file_uri(Path::new(&at("docs/notes.md"))), None)
        .await
        .expect("fetched");

    assert_eq!(
        notes.mime_type.as_ref().map(AsRef::as_ref),
        Some("text/markdown")
    );
    assert!(bytes_of(&notes).starts_with(b"# Notes"));
    assert_eq!(
        blob_links(&notes)
            .into_iter()
            .map(|link| link.uri)
            .collect::<Vec<_>>(),
        [file_uri(Path::new(&at("docs/b.md")))]
    );
}

#[tokio::test]
async fn a_path_fetch_refuses_media_a_missing_file_and_one_outside_every_project() {
    let (_fake, hub) = project_with_files().await;

    for path in [at("shot.png"), at("gone.md"), "/etc/hosts".to_string()] {
        let refused = fetch(&hub, &file_uri(Path::new(&path)), None)
            .await
            .expect_err("refused");
        assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND, "{path}");
    }
}

#[tokio::test]
async fn a_path_fetch_over_the_limit_is_too_large_only_when_it_is_text() {
    let (fake, hub) = project_with_files().await;
    let over = usize::try_from(20 * 1024 * 1024 + 1).expect("fits");
    let mut big_png = png();
    big_png.resize(over, 0);
    fake.set_file(&at("big.png"), &big_png);
    fake.set_file(&at("big.log"), &vec![b'a'; over]);

    let media = fetch(&hub, &file_uri(Path::new(&at("big.png"))), None)
        .await
        .expect_err("refused");
    let text = fetch(&hub, &file_uri(Path::new(&at("big.log"))), None)
        .await
        .expect_err("refused");

    assert_eq!(media.code, error_code::RESOURCE_NOT_FOUND);
    assert_eq!(text.code, error_code::INVALID_PARAMS);
    assert_eq!(text.reason(), Some("tooLarge"));
}
