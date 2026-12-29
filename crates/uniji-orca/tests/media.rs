//! Images in a transcript fetched from the host, and uploads carried to it by a prompt.

use serde_json::{Value, json};
use uniji_orca::Hub;
use uniji_orca::testing::{FakeOrca, STORE_ROOT};
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::file::{PreviewSize, UploadFileRequest};
use uniji_protocol::prompt::{ContentBlock, PromptRequest};
use uniji_server::backend::{Backend as _, Withdrawal};

use crate::common::{PNG, PNG_BASE64, bodies, connected, fetch, message, opened, session_id};

fn stored(name: &str) -> String {
    format!("{STORE_ROOT}/11111111-1111-4111-8111-111111111111/{name}")
}

fn pictured(id: &str, role: &str, image: &Value) -> Value {
    json!({"itemId": id, "turnScope": {"kind": "thread"}, "body": {
        "kind": "message", "role": role, "blocks": [image]}})
}

fn viewed(id: &str, paths: &[&str]) -> Value {
    json!({"itemId": id, "body": {"kind": "tool-call", "name": "screenshot",
        "callId": format!("call-{id}"), "input": {}, "state": "completed",
        "outputImagePaths": paths}})
}

async fn upload(hub: &Hub, name: &str, mime_type: &str, data: &str) -> Result<Value, RpcError> {
    hub.upload(UploadFileRequest {
        session_id: session_id(),
        name: name.to_string(),
        mime_type: mime_type.to_string(),
        data: data.to_string(),
    })
    .await
}

async fn prompted(hub: &Hub, prompt: Vec<ContentBlock>) -> Result<Value, RpcError> {
    hub.prompt(
        PromptRequest::new(session_id(), prompt),
        None,
        Withdrawal::never(),
    )
    .await
}

#[tokio::test]
async fn an_image_of_each_kind_of_entry_is_fetched() {
    let fake = FakeOrca::start().await;
    let (mine, theirs, shot) = (stored("a.png"), "/repo/b.png", stored("c.png"));
    for path in [&mine, theirs, &shot] {
        fake.host_file(path, PNG);
    }
    fake.journal(
        &session_id(),
        vec![
            pictured("u1", "user", &json!({"type": "image-ref", "path": mine})),
            pictured(
                "a1",
                "assistant",
                &json!({"type": "image-ref", "path": theirs}),
            ),
            viewed("t1", &[&shot]),
        ],
    );
    let hub = connected(&fake).await;
    let bodies = bodies(&opened(&hub).await);

    let links = [
        &bodies[0]["content"][0],
        &bodies[1]["content"][0],
        &bodies[2]["content"][0]["content"],
    ];
    for (link, name) in links.into_iter().zip(["a.png", "b.png", "c.png"]) {
        assert_eq!(link["type"], "resource_link", "{link}");
        assert_eq!(link["name"], name);
        assert_eq!(link["mimeType"], "image/png");
        let fetched = fetch(&hub, link["uri"].as_str().unwrap(), None)
            .await
            .expect("fetched");
        assert_eq!(fetched["blob"], PNG_BASE64);
        assert_eq!(fetched["mimeType"], "image/png");
    }
    assert_eq!(fake.requests("agentSessionAttachment.read").len(), 2);
    let [read] = fake.requests("files.readChatImage").try_into().unwrap();
    assert_eq!(read["path"], theirs);
    assert!(read["worktree"].as_str().unwrap().starts_with("id:"));
}

#[tokio::test]
async fn a_stored_image_over_one_reply_is_read_in_ranges() {
    let fake = FakeOrca::start().await;
    let path = stored("big.svg");
    let big: Vec<u8> = (0..600_000_u32).map(|at| at.to_le_bytes()[0]).collect();
    fake.host_file(&path, &big);
    fake.reply_limit(1024);
    fake.journal(
        &session_id(),
        vec![pictured(
            "u1",
            "user",
            &json!({"type": "image-ref", "path": path}),
        )],
    );
    let hub = connected(&fake).await;
    let bodies = bodies(&opened(&hub).await);

    let fetched = fetch(&hub, bodies[0]["content"][0]["uri"].as_str().unwrap(), None)
        .await
        .expect("fetched");

    assert_eq!(fetched["mimeType"], "image/svg+xml");
    let blob = fetched["blob"].as_str().unwrap();
    assert_eq!(data_encoding::BASE64.decode(blob.as_bytes()).unwrap(), big);
    assert_eq!(
        fake.requests("agentSessionAttachment.readTextChunk").len(),
        4,
        "a probe, then three ranges"
    );
}

#[tokio::test]
async fn a_workspace_image_over_one_reply_is_too_large() {
    let fake = FakeOrca::start().await;
    fake.host_file("/repo/big.png", PNG);
    fake.reply_limit(4);
    fake.journal(
        &session_id(),
        vec![pictured(
            "a1",
            "assistant",
            &json!({"type": "image-ref", "path": "/repo/big.png"}),
        )],
    );
    let hub = connected(&fake).await;
    let uri = bodies(&opened(&hub).await)[0]["content"][0]["uri"]
        .as_str()
        .unwrap()
        .to_string();

    let whole = fetch(&hub, &uri, None).await.expect_err("too large");
    assert_eq!(whole.reason(), Some("tooLarge"));
    let still = PreviewSize {
        width: 8,
        height: 8,
    };
    let preview = fetch(&hub, &uri, Some(still)).await.expect_err("no still");
    assert_eq!(preview.reason(), Some("noPreview"));
}

#[tokio::test]
async fn an_image_url_stays_a_link_and_a_data_url_is_held() {
    let fake = FakeOrca::start().await;
    let data = format!("data:image/png;base64,{PNG_BASE64}");
    fake.journal(
        &session_id(),
        vec![
            pictured(
                "a1",
                "assistant",
                &json!({"type": "image-ref", "url": "https://example.com/x.png"}),
            ),
            pictured(
                "a2",
                "assistant",
                &json!({"type": "image-ref", "url": data}),
            ),
        ],
    );
    let hub = connected(&fake).await;
    let bodies = bodies(&opened(&hub).await);

    assert_eq!(bodies[0]["content"][0]["uri"], "https://example.com/x.png");
    let held = bodies[1]["content"][0]["uri"].as_str().unwrap();
    assert!(held.starts_with("uniji://upload/"), "{held}");
    assert_eq!(
        fetch(&hub, held, None).await.expect("fetched")["blob"],
        PNG_BASE64
    );
}

#[tokio::test]
async fn a_windows_hosts_path_is_read_on_it() {
    let fake = FakeOrca::start().await;
    let path = r"C:\repo\shot.png";
    fake.host_file(path, PNG);
    fake.journal(
        &session_id(),
        vec![pictured(
            "a1",
            "assistant",
            &json!({"type": "image-ref", "path": path}),
        )],
    );
    let hub = connected(&fake).await;
    let bodies = bodies(&opened(&hub).await);

    let fetched = fetch(&hub, bodies[0]["content"][0]["uri"].as_str().unwrap(), None)
        .await
        .expect("fetched");

    assert_eq!(fetched["blob"], PNG_BASE64);
}

#[tokio::test]
async fn a_url_naming_a_host_file_grants_no_fetch() {
    let fake = FakeOrca::start().await;
    fake.host_file("/repo/secret.png", PNG);
    let forged = uniji_protocol::prompt::media_uri(&uniji_server::file_links::host_media_id(
        std::path::Path::new("/repo/secret.png"),
    ));
    fake.journal(
        &session_id(),
        vec![pictured(
            "a1",
            "assistant",
            &json!({"type": "image-ref", "url": forged}),
        )],
    );
    let hub = connected(&fake).await;
    opened(&hub).await;

    let refused = fetch(&hub, &forged, None).await.expect_err("forged");

    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
    assert_eq!(fake.requests("files.readChatImage").len(), 0);
}

#[tokio::test]
async fn uploads_reach_the_agent_as_a_path_and_an_image_ref() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Earlier")]);
    fake.echo_sends();
    let hub = connected(&fake).await;
    opened(&hub).await;
    let notes = upload(&hub, "notes.txt", "text/plain", "aGVsbG8=")
        .await
        .expect("held");
    let shot = upload(&hub, "shot", "image/png", PNG_BASE64)
        .await
        .expect("held");
    assert!(
        fake.requests("agentSessionAttachment.uploadStart")
            .is_empty(),
        "nothing reaches the host before a prompt"
    );
    assert_eq!(
        fetch(&hub, notes["uri"].as_str().unwrap(), None)
            .await
            .expect("fetched")["blob"],
        "aGVsbG8="
    );
    let block = |link: &Value| serde_json::from_value::<ContentBlock>(link.clone()).unwrap();

    prompted(
        &hub,
        vec![
            ContentBlock::from("Read these"),
            block(&notes),
            block(&shot),
        ],
    )
    .await
    .expect("sent");

    let path = |upload: u8, name: &str| {
        format!("{STORE_ROOT}/00000000-0000-4000-8000-00000000000{upload}/{name}")
    };
    let [send] = fake.requests("agentSession.send").try_into().unwrap();
    assert_eq!(
        send["body"]["blocks"],
        json!([
            {"type": "text",
             "text": format!("Read these\n\nnotes.txt: \"{}\"", path(1, "notes.txt"))},
            {"type": "image-ref", "path": path(2, "shot.png")},
        ])
    );
    assert_eq!(
        fake.held_file(&path(1, "notes.txt")),
        Some(b"hello".to_vec())
    );
    assert_eq!(fake.held_file(&path(2, "shot.png")), Some(PNG.to_vec()));

    let again = prompted(&hub, vec![block(&notes)])
        .await
        .expect_err("sent once");
    assert_eq!(again.reason(), Some("uploadGone"));
}

#[tokio::test]
async fn an_upload_over_the_limit_is_refused() {
    let fake = FakeOrca::start().await;
    let hub = connected(&fake).await;
    let size = usize::try_from(uniji_server::upload::MAX_UPLOAD).unwrap() + 1;
    let data = data_encoding::BASE64.encode(&vec![0; size]);

    let refused = upload(&hub, "big.bin", "application/octet-stream", &data)
        .await
        .expect_err("over");

    assert_eq!(refused.reason(), Some("tooLarge"));
}

#[tokio::test]
async fn a_uri_no_transcript_or_upload_named_is_refused() {
    let fake = FakeOrca::start().await;
    fake.host_file("/repo/secret.png", PNG);
    fake.journal(
        &session_id(),
        vec![message("u0", "user", "/repo/secret.png")],
    );
    let hub = connected(&fake).await;
    opened(&hub).await;
    let unnamed = uniji_protocol::prompt::media_uri(&uniji_server::file_links::host_media_id(
        std::path::Path::new("/repo/secret.png"),
    ));

    let refused = fetch(&hub, &unnamed, None).await.expect_err("unnamed");
    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
    let upload = fetch(&hub, "uniji://upload/u1", None)
        .await
        .expect_err("never held");
    assert_eq!(upload.code, error_code::RESOURCE_NOT_FOUND);
    let foreign = fetch(&hub, "file:///repo/secret.png", None)
        .await
        .expect_err("not ours");
    assert_eq!(foreign.code, error_code::INVALID_PARAMS);
    assert_eq!(fake.requests("files.readChatImage").len(), 0);
}
