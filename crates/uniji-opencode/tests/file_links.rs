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
use uniji_protocol::session::{RewindMode, RewindRequest};
use uniji_server::file_links::host_media_id;

use crate::common::{connected, opened, streaming};

const SESSION: &str = "ses_01JCAAAAAAAAAAAAAAAAAAAAAA";
const ROOT: &str = "/Users/demo/Code/app";

fn png() -> Vec<u8> {
    b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\0\0\0\x03\0\0\0\x02".to_vec()
}

fn at(relative: &str) -> String {
    format!("{ROOT}/{relative}")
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
    opened(hub, SESSION).await;
    streaming(fake).await;
    let part = json!({"sessionID": SESSION, "assistantMessageID": "msg_a", "ordinal": 0});
    let mut ended = part.clone();
    ended["text"] = json!(text);
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    fake.emit("session.text.started", part);
    fake.emit("session.text.ended", ended);
    fake.emit("session.execution.succeeded", json!({"sessionID": SESSION}));
    for _ in 0..200 {
        let held: Vec<EntryBody> = opened(hub, SESSION)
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
async fn a_path_fetch_refuses_other_media_a_missing_file_and_one_outside_every_project() {
    let (fake, hub) = project_with_files().await;
    fake.set_file(&at("bundle.zip"), b"PK\x03\x04\x14\0\0\0");
    fake.set_file("/etc/shot.png", &png());

    for path in [
        at("bundle.zip"),
        at("gone.md"),
        "/etc/hosts".to_string(),
        "/etc/shot.png".to_string(),
    ] {
        let refused = fetch(&hub, &file_uri(Path::new(&path)), None)
            .await
            .expect_err("refused");
        assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND, "{path}");
    }
}

#[tokio::test]
async fn a_path_fetch_serves_an_image_or_a_pdf_by_its_bytes() {
    const PDF: &[u8] = b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n";
    const JPEG: &[u8] = b"\xff\xd8\xff\xe0\0\x10JFIF";
    let (fake, hub) = project_with_files().await;
    fake.set_file(&at("photo.jpg"), JPEG);
    fake.set_file(&at("paper.pdf"), PDF);
    fake.set_file(&at("notes.png"), b"plain words");

    for (name, bytes, mime_type) in [
        ("shot.png", png(), "image/png"),
        ("photo.jpg", JPEG.to_vec(), "image/jpeg"),
        ("paper.pdf", PDF.to_vec(), "application/pdf"),
        ("notes.png", b"plain words".to_vec(), "text/plain"),
    ] {
        let read = fetch(&hub, &file_uri(Path::new(&at(name))), None)
            .await
            .unwrap_or_else(|refused| panic!("{name}: {refused:?}"));
        assert_eq!(bytes_of(&read), bytes, "{name}");
        assert_eq!(read.mime_type.as_ref().map(AsRef::as_ref), Some(mime_type));
    }
}

#[tokio::test]
async fn a_path_fetch_over_the_limit_is_too_large_only_when_it_is_served() {
    let (fake, hub) = project_with_files().await;
    let over = usize::try_from(20 * 1024 * 1024 + 1).expect("fits");
    let mut big_png = png();
    big_png.resize(over, 0);
    fake.set_file(&at("big.png"), &big_png);
    fake.set_file(&at("big.bin"), &vec![0; over]);
    fake.set_file(&at("big.log"), &vec![b'a'; over]);

    let media = fetch(&hub, &file_uri(Path::new(&at("big.bin"))), None)
        .await
        .expect_err("refused");
    let image = fetch(&hub, &file_uri(Path::new(&at("big.png"))), None)
        .await
        .expect_err("refused");
    let text = fetch(&hub, &file_uri(Path::new(&at("big.log"))), None)
        .await
        .expect_err("refused");

    assert_eq!(media.code, error_code::RESOURCE_NOT_FOUND);
    assert_eq!(image.reason(), Some("tooLarge"));
    assert_eq!(text.code, error_code::INVALID_PARAMS);
    assert_eq!(text.reason(), Some("tooLarge"));
}

#[tokio::test]
async fn a_file_a_turn_names_twice_is_asked_for_once() {
    let (fake, hub) = project_with_files().await;

    let text = format!("`docs/b.md`, `docs/b.md:1` and `{}`", at("docs/b.md"));
    let held = reply(&fake, &hub, &text).await;

    assert_eq!(links(&held).len(), 3);
    let reads: Vec<_> = fake
        .targets()
        .into_iter()
        .filter(|target| target.starts_with("/api/fs/read/"))
        .collect();
    assert_eq!(reads.len(), 1, "{reads:?}");
}

#[tokio::test]
async fn a_rewind_keeps_the_links_of_the_turns_before_its_prompt() {
    const REPLY: &str = "See `docs/b.md`.";
    let (fake, hub) = project_with_files().await;
    hub.set_reconnect_delay(Duration::from_millis(20));
    let user = |id: &str| json!({"id": id, "type": "user", "text": "go", "time": {"created": 1}});
    let idle = |id: &str| json!({"id": id, "type": "idle", "outcome": "succeeded", "time": {"created": 3}});
    fake.set_messages(SESSION, vec![user("msg_1")]);
    let linked = links(&reply(&fake, &hub, REPLY).await);
    assert_eq!(linked.len(), 1);
    fake.set_messages(
        SESSION,
        vec![
            user("msg_1"),
            json!({"id": "msg_a", "type": "assistant", "time": {"created": 2},
                   "content": [{"type": "text", "text": REPLY}]}),
            idle("msg_3"),
            user("msg_4"),
            idle("msg_6"),
        ],
    );
    fake.drop_event_streams();
    let mut second = None;
    for _ in 0..200 {
        let prompts: Vec<String> = opened(&hub, SESSION)
            .await
            .transcript
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::UserMessage(user) => Some(user.message_id.to_string()),
                _ => None,
            })
            .collect();
        second = prompts.get(1).cloned();
        if second.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    hub.rewind(RewindRequest {
        session_id: SESSION.into(),
        message_id: second.expect("a second prompt"),
        mode: RewindMode::Conversation,
    })
    .await
    .expect("rewound");

    let kept: Vec<EntryBody> = opened(&hub, SESSION)
        .await
        .transcript
        .into_iter()
        .map(|entry| entry.body)
        .collect();
    let prompts = kept
        .iter()
        .filter(|body| matches!(body, EntryBody::UserMessage(_)));
    assert_eq!(prompts.count(), 1);
    assert_eq!(links(&kept), linked);
}
