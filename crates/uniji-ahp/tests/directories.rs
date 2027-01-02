//! The host's default directory as the one browsable root: its folders listed, and its text files
//! and images read by path.

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::Value;
use uniji_ahp::Hub;
use uniji_ahp::testing::FakeHost;
use uniji_protocol::directory::ListDirectoryRequest;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::file::FetchFileRequest;
use uniji_server::backend::Backend;
use uniji_server::upload::MAX_UPLOAD;

use crate::common::hub;

async fn host() -> (FakeHost, Arc<Hub>) {
    let host = FakeHost::speaking("1.1.0")
        .with_default_directory("file:///home/u")
        .with_file(
            "file:///home/u/work/plan.md",
            "Read [the notes](../notes.txt) first.",
        )
        .with_file("file:///home/u/notes.txt", "hello")
        .with_file("file:///etc/passwd", "root");
    let hub = hub(&host).await;
    (host, hub)
}

async fn list(hub: &Hub, path: Option<&str>) -> Result<Value, RpcError> {
    Backend::list_directory(
        hub,
        ListDirectoryRequest {
            agent: None,
            path: path.map(PathBuf::from),
        },
    )
    .await
}

async fn fetch(hub: &Hub, path: &str) -> Result<Value, RpcError> {
    Backend::fetch(
        hub,
        FetchFileRequest {
            agent: None,
            uri: uniji_protocol::prompt::file_uri(std::path::Path::new(path)),
            preview: None,
            session_id: None,
        },
    )
    .await
}

fn names(listing: &Value) -> Vec<(String, bool)> {
    listing["entries"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|entry| {
            (
                entry["name"].as_str().unwrap_or_default().to_string(),
                entry["browsable"] == true,
            )
        })
        .collect()
}

#[tokio::test]
async fn the_entry_screen_lists_the_hosts_default_directory() {
    let (_host, hub) = host().await;

    let listing = list(&hub, None).await.expect("listed");

    assert_eq!(listing["path"], "/home/u");
    assert_eq!(
        names(&listing),
        [("work".to_string(), true), ("notes.txt".to_string(), false)]
    );
    assert_eq!(listing["entries"][0]["path"], "/home/u/work");
    assert!(listing["parent"].is_null(), "{listing:#}");
}

#[tokio::test]
async fn a_folder_inside_the_root_lists_with_its_parent() {
    let (_host, hub) = host().await;

    let listing = list(&hub, Some("/home/u/work/")).await.expect("listed");

    assert_eq!(listing["path"], "/home/u/work");
    assert_eq!(listing["parent"], "/home/u");
    assert_eq!(names(&listing), [("plan.md".to_string(), false)]);
}

#[tokio::test]
async fn a_folder_outside_the_root_is_not_browsable() {
    let (_host, hub) = host().await;

    for path in ["/etc", "/home/u/../../etc"] {
        let refused = list(&hub, Some(path)).await.expect_err("refused");
        assert_eq!(refused.code, error_code::PATH_NOT_BROWSABLE, "{path}");
    }
}

#[tokio::test]
async fn a_relative_folder_is_refused_as_not_absolute() {
    let (_host, hub) = host().await;

    let refused = list(&hub, Some("work")).await.expect_err("refused");

    assert_eq!(refused.reason(), Some("notAbsolute"));
}

#[tokio::test]
async fn a_text_file_in_the_root_is_read_by_its_path() {
    let (_host, hub) = host().await;

    let fetched = fetch(&hub, "/home/u/notes.txt").await.expect("fetched");

    assert_eq!(fetched["blob"], "aGVsbG8=");
    assert_eq!(fetched["mimeType"], "text/plain");
}

#[tokio::test]
async fn an_image_or_a_pdf_in_the_root_is_read_by_its_path_and_typed_by_its_bytes() {
    const PNG: &[u8] = b"\x89PNG\r\n\x1a\n";
    const JPEG: &[u8] = b"\xff\xd8\xff\xe0\0\x10JFIF";
    const PDF: &[u8] = b"%PDF-1.7\n\xe2\xe3\xcf\xd3";
    let base64 = |bytes: &[u8]| data_encoding::BASE64.encode(bytes);
    let mut huge = PNG.to_vec();
    huge.resize(usize::try_from(MAX_UPLOAD + 1).expect("fits"), 0);
    let host = FakeHost::speaking("1.1.0")
        .with_default_directory("file:///home/u")
        .with_binary_file("file:///home/u/shot.png", &base64(PNG))
        .with_binary_file("file:///home/u/photo.jpg", &base64(JPEG))
        .with_file("file:///home/u/notes.png", "plain words")
        .with_binary_file("file:///home/u/paper.pdf", &base64(PDF))
        .with_binary_file(
            "file:///home/u/bundle.png",
            &base64(b"PK\x03\x04\x14\0\0\0"),
        )
        .with_binary_file("file:///home/u/huge.png", &base64(&huge))
        .with_binary_file("file:///etc/logo.png", &base64(PNG))
        .with_symlink("file:///home/u/out.png", "file:///etc/logo.png");
    let hub = hub(&host).await;

    for (name, bytes, mime_type) in [
        ("shot.png", PNG, "image/png"),
        ("photo.jpg", JPEG, "image/jpeg"),
        ("paper.pdf", PDF, "application/pdf"),
        ("notes.png", b"plain words", "text/plain"),
    ] {
        let read = fetch(&hub, &format!("/home/u/{name}")).await.expect(name);
        assert_eq!(read["blob"], base64(bytes), "{name}");
        assert_eq!(read["mimeType"], mime_type, "{name}");
    }
    for path in ["/home/u/bundle.png", "/home/u/out.png", "/etc/logo.png"] {
        let refused = fetch(&hub, path).await.expect_err(path);
        assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND, "{path}");
    }
    let refused = fetch(&hub, "/home/u/huge.png")
        .await
        .expect_err("too large");
    assert_eq!(refused.reason(), Some("tooLarge"));
}

#[tokio::test]
async fn a_file_outside_the_root_or_absent_is_not_found() {
    let (_host, hub) = host().await;

    for path in ["/etc/passwd", "/home/u/missing.txt", "/home/u/work"] {
        let refused = fetch(&hub, path).await.expect_err("refused");
        assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND, "{path}");
    }
}

#[tokio::test]
async fn a_markdown_file_links_the_text_files_it_names() {
    let (_host, hub) = host().await;

    let fetched = fetch(&hub, "/home/u/work/plan.md").await.expect("fetched");

    assert_eq!(fetched["mimeType"], "text/markdown");
    let links = &fetched["_meta"]["sh.uniji/resource"]["links"];
    assert_eq!(links.as_array().map(Vec::len), Some(1), "{fetched:#}");
    assert_eq!(links[0]["uri"], "uniji://file/home/u/notes.txt");
}

#[tokio::test]
async fn a_host_naming_no_default_directory_offers_no_folders() {
    let host = FakeHost::speaking("1.1.0").with_file("file:///home/u/notes.txt", "hello");
    let hub = hub(&host).await;

    assert!(list(&hub, None).await.is_err());
    let refused = fetch(&hub, "/home/u/notes.txt").await.expect_err("refused");
    assert_ne!(refused.code, error_code::INTERNAL_ERROR);
}

#[tokio::test]
async fn a_symlink_out_of_the_root_is_neither_listed_nor_read() {
    let host = FakeHost::speaking("1.1.0")
        .with_default_directory("file:///home/u")
        .with_file("file:///home/u/notes.txt", "hello")
        .with_file("file:///etc/passwd", "root")
        .with_symlink("file:///home/u/etc", "file:///etc")
        .with_symlink("file:///home/u/pw", "file:///etc/passwd")
        .with_symlink("file:///home/u/same", "file:///home/u/notes.txt");
    let hub = hub(&host).await;

    let refused = list(&hub, Some("/home/u/etc")).await.expect_err("refused");
    assert_eq!(refused.code, error_code::PATH_NOT_BROWSABLE);
    for path in ["/home/u/pw", "/home/u/etc/passwd"] {
        let refused = fetch(&hub, path).await.expect_err("refused");
        assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND, "{path}");
    }
    let inside = fetch(&hub, "/home/u/same").await.expect("fetched");
    assert_eq!(inside["blob"], "aGVsbG8=");
}
