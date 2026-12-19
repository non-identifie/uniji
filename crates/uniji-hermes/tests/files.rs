//! The dashboard's `/api/fs` routes: its default directory browsed, its text files read by
//! path, and a reply's links to them.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Value, json};
use uniji_hermes::Hub;
use uniji_hermes::testing::FakeHermes;
use uniji_protocol::directory::{DirectoryListing, ListDirectoryRequest};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::file::FetchFileRequest;
use uniji_protocol::file_link::{FileLink, blob_links, message_links};
use uniji_protocol::meta::key;
use uniji_protocol::prompt::{BlobResourceContents, file_uri};
use uniji_server::backend::Backend;

use crate::common::{self, event_frame, opened};

const ROOT: &str = "/w";

async fn with_files() -> (FakeHermes, Arc<Hub>) {
    let (fake, hub) = common::connected_with_root(ROOT).await;
    fake.put_directory(ROOT);
    fake.put_repository("/w/app");
    fake.put_file("/w/app/readme.txt", "hello\n");
    fake.put_directory("/w/plain");
    fake.put_file("/w/notes.md", "# Notes\n\nSee [the app](app/readme.txt).\n");
    fake.put_binary("/w/shot.png");
    fake.put_sized("/w/huge.log", "x", 17 * 1024 * 1024);
    fake.put_file("/elsewhere/secret.txt", "no");
    fake.put_directory("/elsewhere/private");
    fake.put_link("/w/out", "/elsewhere");
    fake.put_link("/w/leak.txt", "/elsewhere/secret.txt");
    (fake, hub)
}

fn meta(hub: &Hub) -> Value {
    serde_json::to_value(Backend::capabilities(hub)).expect("serialises")["_meta"].clone()
}

async fn listed(hub: &Hub, path: Option<&str>) -> Result<DirectoryListing, RpcError> {
    let reply = hub
        .list_directory(ListDirectoryRequest {
            agent: None,
            path: path.map(PathBuf::from),
        })
        .await?;
    Ok(serde_json::from_value(reply).expect("a listing"))
}

async fn fetched(hub: &Hub, path: &str) -> Result<BlobResourceContents, RpcError> {
    let reply = hub
        .fetch(FetchFileRequest {
            agent: None,
            uri: file_uri(Path::new(path)),
            session_id: None,
            preview: None,
        })
        .await?;
    Ok(serde_json::from_value(reply).expect("a blob"))
}

fn text_of(blob: &BlobResourceContents) -> String {
    let bytes = data_encoding::BASE64
        .decode(blob.blob.as_bytes())
        .expect("base64");
    String::from_utf8(bytes).expect("utf-8")
}

fn reason(error: &RpcError) -> Option<&str> {
    error.reason()
}

#[tokio::test]
async fn a_dashboard_without_the_fs_routes_advertises_none_of_them() {
    let (_fake, hub) = common::connected().await;

    let meta = meta(&hub);

    assert!(meta.get(key::DIRECTORIES).is_none(), "{meta}");
    assert!(meta[key::FETCH].get("paths").is_none(), "{meta}");
    assert_eq!(Backend::default_cwd(hub.as_ref()), None);
}

#[tokio::test]
async fn the_default_directory_is_the_default_cwd_and_the_one_browsable_root() {
    let (_fake, hub) = with_files().await;

    let meta = meta(&hub);

    assert!(meta.get(key::DIRECTORIES).is_some(), "{meta}");
    assert!(meta[key::FETCH].get("paths").is_some(), "{meta}");
    assert_eq!(Backend::default_cwd(hub.as_ref()).as_deref(), Some(ROOT));
}

#[tokio::test]
async fn a_listing_opens_on_the_root_and_marks_repository_roots() {
    let (_fake, hub) = with_files().await;

    let root = listed(&hub, None).await.expect("listed");

    assert_eq!(root.path.as_deref(), Some(Path::new(ROOT)));
    assert_eq!(root.parent, None);
    assert_eq!(root.is_git, Some(false));
    let rows: Vec<_> = root
        .entries
        .iter()
        .map(|entry| (entry.name.as_str(), entry.browsable, entry.is_repo_root))
        .collect();
    assert_eq!(
        rows,
        [
            ("app", true, Some(true)),
            ("plain", true, Some(false)),
            ("huge.log", false, None),
            ("leak.txt", false, None),
            ("notes.md", false, None),
            ("out", false, None),
            ("shot.png", false, None),
        ]
    );
}

#[tokio::test]
async fn a_directory_below_the_root_leads_up_and_reads_as_inside_its_repository() {
    let (_fake, hub) = with_files().await;

    let app = listed(&hub, Some("/w/app")).await.expect("listed");

    assert_eq!(app.parent.as_deref(), Some(Path::new(ROOT)));
    assert_eq!(app.is_git, Some(true));
    assert_eq!(app.entries.len(), 1);
    assert_eq!(app.entries[0].name, "readme.txt");
}

#[tokio::test]
async fn a_directory_outside_the_root_or_missing_is_not_browsable() {
    let (_fake, hub) = with_files().await;

    for path in [
        "/elsewhere",
        "/w/../elsewhere",
        "/w/gone",
        "/w/out",
        "/w/out/private",
    ] {
        let refused = listed(&hub, Some(path)).await.expect_err(path);
        assert_eq!(refused.code, error_code::PATH_NOT_BROWSABLE, "{path}");
    }
    let relative = listed(&hub, Some("w/app")).await.expect_err("relative");
    assert_eq!(reason(&relative), Some("notAbsolute"));
}

#[tokio::test]
async fn a_text_file_under_the_root_is_read_by_its_path() {
    let (_fake, hub) = with_files().await;

    let blob = fetched(&hub, "/w/app/readme.txt").await.expect("read");

    assert_eq!(text_of(&blob), "hello\n");
    assert_eq!(
        blob.mime_type.as_ref().map(|mime| &*mime.0),
        Some("text/plain")
    );
}

#[tokio::test]
async fn a_markdown_file_carries_its_links_to_text_files_beside_it() {
    let (_fake, hub) = with_files().await;

    let blob = fetched(&hub, "/w/notes.md").await.expect("read");

    let uris: Vec<String> = blob_links(&blob).into_iter().map(|link| link.uri).collect();
    assert_eq!(uris, [file_uri(Path::new("/w/app/readme.txt"))]);
}

#[tokio::test]
async fn a_binary_file_or_one_outside_the_root_is_not_found() {
    let (fake, hub) = with_files().await;

    for path in [
        "/w/shot.png",
        "/elsewhere/secret.txt",
        "/w/gone.txt",
        "/w/leak.txt",
        "/w/out/secret.txt",
    ] {
        let refused = fetched(&hub, path).await.expect_err(path);
        assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND, "{path}");
    }
    assert!(
        !fake
            .file_reads()
            .iter()
            .any(|read| read.starts_with("/elsewhere"))
    );
}

#[tokio::test]
async fn a_file_over_what_hermes_returns_whole_is_refused_as_too_large() {
    let (_fake, hub) = with_files().await;

    let refused = fetched(&hub, "/w/huge.log").await.expect_err("too large");

    assert_eq!(reason(&refused), Some("tooLarge"));
}

#[tokio::test]
async fn a_file_is_served_as_its_bytes_not_as_hermes_decoded_them() {
    let (fake, hub) = with_files().await;
    let text = "caf\u{e9} \u{1f600}\n";
    fake.put_file("/w/utf8.txt", text);
    fake.put_bytes("/w/latin1.txt", b"caf\xe9 \xff\xfe\n");

    let blob = fetched(&hub, "/w/utf8.txt").await.expect("read");
    let refused = fetched(&hub, "/w/latin1.txt").await.expect_err("not text");

    assert_eq!(text_of(&blob), text);
    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn an_unreadable_root_opens_on_an_empty_entry_screen() {
    let (_fake, hub) = common::connected_with_root("/gone").await;

    let screen = listed(&hub, None).await.expect("an entry screen");
    let refused = listed(&hub, Some("/gone")).await.expect_err("refused");

    assert_eq!(screen, DirectoryListing::default());
    assert_eq!(refused.code, error_code::PATH_NOT_BROWSABLE);
}

async fn reply(fake: &FakeHermes, hub: &Hub, text: &str, status: &str) -> Vec<FileLink> {
    opened(hub).await;
    fake.answer_next("prompt.submit", Ok(json!({"status": "streaming"})));
    let mut events = hub.events();
    common::prompt(hub, "where are the notes?").await;
    fake.push(event_frame("message.start", &json!({}), 1));
    fake.push(event_frame("message.delta", &json!({"text": text}), 2));
    fake.push(event_frame(
        "message.complete",
        &json!({"status": status, "text": text, "error": "the model failed"}),
        3,
    ));
    common::until_turn_end(&mut events).await;
    links(hub).await
}

async fn links(hub: &Hub) -> Vec<FileLink> {
    opened(hub)
        .await
        .transcript
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))
        .flat_map(|entry| message_links(&entry.body))
        .collect()
}

fn uris(links: &[FileLink]) -> Vec<&str> {
    links.iter().map(|link| link.uri.as_str()).collect()
}

const REPLY: &str = "See `/w/notes.md`, `/w/shot.png`, `/w/leak.txt` and `/elsewhere/secret.txt`.";

#[tokio::test]
async fn a_reply_links_the_text_files_it_names_under_the_root() {
    let (fake, hub) = with_files().await;

    let links = reply(&fake, &hub, REPLY, "complete").await;

    assert_eq!(uris(&links), [file_uri(Path::new("/w/notes.md"))]);
}

#[tokio::test]
async fn a_reply_cut_short_by_an_error_still_links_what_it_named() {
    let (fake, hub) = with_files().await;

    let links = reply(&fake, &hub, REPLY, "error").await;

    assert_eq!(uris(&links), [file_uri(Path::new("/w/notes.md"))]);
}

/// The tape's resume answer, its rows followed by `rows`.
fn resumed_with(rows: &[Value]) -> Value {
    let lines: Vec<Value> = common::TAPE
        .lines()
        .skip(1)
        .map(|line| serde_json::from_str(line).expect("a tape line"))
        .collect();
    let at = lines
        .iter()
        .position(|line| line["frame"]["method"] == "session.resume")
        .expect("a resume");
    let mut answer = lines[at + 1]["frame"]["result"].clone();
    let messages = answer["messages"].as_array_mut().expect("messages");
    messages.extend(rows.iter().cloned());
    answer["message_count"] = json!(messages.len());
    answer
}

#[tokio::test]
async fn a_linked_reply_keeps_its_links_once_its_session_is_held_again() {
    let (fake, hub) = with_files().await;
    reply(&fake, &hub, REPLY, "complete").await;
    let mut events = hub.events();
    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "session.reclaimed", "session_id": "",
        "payload": {"session_id": common::runtime(), "stored_session_id": common::session(),
                    "reason": "idle_timeout"}
    }}));
    common::until(&mut events, |event| {
        matches!(event, uniji_protocol::event::Event::SessionChanged(_)).then_some(())
    })
    .await;
    fake.remove_file("/w/notes.md");
    fake.answer_next(
        "session.resume",
        Ok(resumed_with(&[
            json!({"role": "user", "text": "where are the notes?", "row_id": 9001}),
            json!({"role": "assistant", "text": REPLY, "row_id": 9002}),
        ])),
    );

    let links = links(&hub).await;

    assert_eq!(uris(&links), [file_uri(Path::new("/w/notes.md"))]);
    let resumes = fake
        .requests()
        .iter()
        .filter(|request| request["method"] == "session.resume")
        .count();
    assert_eq!(resumes, 2, "the session was held again");
}
