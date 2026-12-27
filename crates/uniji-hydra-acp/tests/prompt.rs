//! A Uniji protocol prompt through the translator, against a scripted hydra.

use std::sync::Arc;
use std::time::Duration;

use insta::assert_json_snapshot;
use serde_json::json;
use tokio::sync::broadcast;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_hydra_acp::{Hub, Liveness};
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::file::{FetchFileRequest, PreviewSize, UploadFileRequest};
use uniji_protocol::prompt::{
    BlobResourceContents, PromptRequest, PromptRequestExt, PromptResponse, STOP_ERROR, upload_uri,
};
use uniji_protocol::session::{OpenSessionRequest, OpenSessionResponse};
use uniji_server::backend::Emitted;
use uniji_server::snapshot::SnapshotHold;

use crate::common;

const TOKEN: &str = "secret";
const SESSION: &str = "hydra_session_1";
const HANG_GUARD: Duration = Duration::from_secs(120);

async fn connected() -> (FakeHydra, Arc<Hub>) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

async fn prompt(hub: &Hub, text: &str) -> PromptResponse {
    let accepted = hub
        .prompt(PromptRequest::text(SESSION, text))
        .await
        .expect("accepted");
    serde_json::from_value(accepted).expect("a session/prompt result")
}

async fn open(hub: &Hub) -> OpenSessionResponse {
    let opened = hub
        .open_session(
            OpenSessionRequest {
                session_id: SESSION.to_string(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opens");
    serde_json::from_value(opened).expect("a session/open result")
}

fn kinds(opened: &OpenSessionResponse) -> Vec<&'static str> {
    opened
        .transcript
        .iter()
        .map(|entry| entry.body.session_update())
        .collect()
}

async fn until_turn_end(events: &mut broadcast::Receiver<Emitted>) -> (Vec<Emitted>, String) {
    let mut heard = Vec::new();
    loop {
        let (event, seq) = tokio::time::timeout(HANG_GUARD, events.recv())
            .await
            .expect("an event")
            .expect("received");
        if let Some(ended) = event.turn_end() {
            return (heard, ended.stop_reason.clone().expect("a stop reason"));
        }
        heard.push((event, seq));
    }
}

#[tokio::test]
async fn a_prompt_is_answered_with_the_message_id_hydra_started_it_under() {
    let (_hydra, hub) = connected().await;
    open(&hub).await;
    let mut events = hub.events();

    let accepted = prompt(&hub, "hello").await;
    let (_, stop_reason) = until_turn_end(&mut events).await;

    assert_eq!(accepted.message_id.to_string(), "msg_1");
    assert_eq!(stop_reason, "end_turn");
    let opened = open(&hub).await;
    assert_eq!(
        kinds(&opened),
        ["user_message", "agent_message", "_sh.uniji/turn_end"]
    );
    assert_eq!(opened.transcript[0].body.text().as_deref(), Some("hello"));
    assert_eq!(
        opened.transcript[0].body.acp_id(),
        Some(("messageId", "msg_1".to_string()))
    );
    assert_eq!(opened.transcript[1].body.text().as_deref(), Some("ok"));
    assert_eq!(opened.state, uniji_protocol::session::SessionState::Idle);
}

#[tokio::test]
async fn a_queued_prompt_is_answered_only_once_hydra_starts_it() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    hydra.hold_prompts(SESSION);

    let prompting = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move { prompt(&hub, "later").await })
    };
    let mut prompting = Box::pin(prompting);
    let early = tokio::time::timeout(Duration::from_millis(300), &mut prompting).await;
    assert!(early.is_err(), "answered while hydra still held it queued");

    hydra.release(SESSION);
    let accepted = tokio::time::timeout(Duration::from_secs(5), prompting)
        .await
        .expect("answered once started")
        .expect("joined");
    assert_eq!(accepted.message_id.to_string(), "msg_1");
}

/// Cursor ACP mints a fresh `messageId` on every chunk (measured 2026-10-29,
/// session `hydra_session_ls6IoCDOi2QTDiwS`).
#[tokio::test]
async fn cursor_chunks_with_fresh_message_ids_fold_into_one_message() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.put_row(json!({
        "sessionId": SESSION,
        "agentId": "cursor",
        "cwd": "/",
        "title": "",
        "status": "warm",
        "busy": false,
        "awaitingInput": false,
        "updatedAt": "2026-10-17T09:00:00.000Z",
    }));
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    hydra.reply_with(
        SESSION,
        vec![
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "I'll"}, "messageId": "m_a"}),
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": " check"}, "messageId": "m_b"}),
            json!({"sessionUpdate": "tool_call", "toolCallId": "call-1", "title": "Read", "kind": "read", "status": "pending"}),
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "call-1", "status": "completed"}),
            json!({"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "The"}, "messageId": "m_t1"}),
            json!({"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": " user"}, "messageId": "m_t2"}),
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "I'm"}, "messageId": "m_c"}),
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": " **"}, "messageId": "m_d"}),
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Auto"}, "messageId": "m_e"}),
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "**"}, "messageId": "m_f"}),
        ],
    );
    let mut events = hub.events();

    prompt(&hub, "go").await;
    until_turn_end(&mut events).await;

    let opened = open(&hub).await;
    assert_eq!(
        kinds(&opened),
        [
            "user_message",
            "agent_message",
            "tool_call_update",
            "agent_thought",
            "agent_message",
            "_sh.uniji/turn_end"
        ],
        "one entry per run, not one per Cursor token; got {:?}",
        opened
            .transcript
            .iter()
            .map(|entry| entry.body.session_update())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        opened.transcript[1].body.text().as_deref(),
        Some("I'll check")
    );
    assert_eq!(
        opened.transcript[3].body.text().as_deref(),
        Some("The user")
    );
    assert_eq!(
        opened.transcript[4].body.text().as_deref(),
        Some("I'm **Auto**")
    );
}

#[tokio::test]
async fn the_streamed_reply_folds_into_the_transcript_under_the_next_seqs() {
    let (hydra, hub) = connected().await;
    hydra.reply_with(
        SESSION,
        vec![
            json!({"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "thinking"}, "messageId": "t-1"}),
            json!({"sessionUpdate": "tool_call", "toolCallId": "call-1", "title": "Read", "kind": "read", "status": "pending"}),
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "call-1", "status": "completed"}),
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "done"}, "messageId": "a-1"}),
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": " here"}, "messageId": "a-1"}),
        ],
    );
    let before = open(&hub).await.seq;
    let mut events = hub.events();

    prompt(&hub, "go").await;
    let (heard, stop_reason) = until_turn_end(&mut events).await;

    assert_eq!(stop_reason, "end_turn");
    let seqs: Vec<_> = heard.iter().filter_map(|(_, seq)| *seq).collect();
    let expected: Vec<_> = (before + 1..=before + seqs.len() as u64).collect();
    assert_eq!(seqs, expected);
    let opened = open(&hub).await;
    assert_eq!(
        kinds(&opened),
        [
            "user_message",
            "agent_thought",
            "tool_call_update",
            "agent_message",
            "_sh.uniji/turn_end"
        ]
    );
    assert_eq!(
        opened.transcript[3].body.text().as_deref(),
        Some("done here")
    );
    assert_eq!(Some(&opened.seq), expected.last());
}

#[tokio::test]
async fn a_prompt_hydra_fails_ends_its_turn_with_the_error() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    hydra.fail_next_prompt(SESSION, "the agent crashed");
    let mut events = hub.events();

    prompt(&hub, "boom").await;
    let ended = loop {
        let (event, _) = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("an event")
            .expect("received");
        if let Some(ended) = event.turn_end() {
            break ended.clone();
        }
    };

    assert_eq!(ended.stop_reason.as_deref(), Some(STOP_ERROR));
    assert_eq!(
        ended.error.map(|error| (error.code, error.message)),
        Some((error_code::INTERNAL_ERROR, "the agent crashed".to_string()))
    );
    let opened = open(&hub).await;
    assert_eq!(
        kinds(&opened),
        [
            "user_message",
            "agent_message",
            "_sh.uniji/error",
            "_sh.uniji/turn_end"
        ]
    );
    assert!(
        matches!(&opened.transcript[2].body, EntryBody::Error(recorded)
            if recorded.code.as_deref() == Some("-32603")),
        "the `_sh.uniji/error` keeps the code"
    );
}

#[tokio::test]
async fn a_prompt_hydra_refuses_outright_is_answered_with_an_error() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    hydra.refuse_next_prompt(SESSION, -32011, "read-only attachment");

    let refused = tokio::time::timeout(
        Duration::from_secs(5),
        hub.prompt(PromptRequest::text(SESSION, "no")),
    )
    .await
    .expect("answered rather than left waiting");

    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(
        open(&hub).await.state,
        uniji_protocol::session::SessionState::Idle
    );
}

#[tokio::test]
async fn a_prompt_to_a_session_not_yet_opened_attaches_it_first() {
    let (hydra, hub) = connected().await;

    let accepted = prompt(&hub, "cold start").await;

    assert_eq!(accepted.message_id.to_string(), "msg_1");
    assert_eq!(hydra.attaches().len(), 1);
}

fn prompt_of(prompt: Vec<v2::ContentBlock>) -> PromptRequest {
    PromptRequest::new(SESSION, prompt)
}

fn upload_of(name: &str, mime_type: &str, data: &str) -> UploadFileRequest {
    UploadFileRequest {
        session_id: SESSION.to_string(),
        name: name.to_string(),
        mime_type: mime_type.to_string(),
        data: data.to_string(),
    }
}

fn upload(hub: &Hub, name: &str, mime_type: &str, data: &str) -> v2::ResourceLink {
    let answered = hub
        .upload(upload_of(name, mime_type, data))
        .expect("uploaded");
    let v2::ContentBlock::ResourceLink(link) =
        serde_json::from_value(answered).expect("a content block")
    else {
        panic!("a resource link");
    };
    link
}

#[tokio::test]
async fn an_upload_answers_a_resource_link() {
    let (_hydra, hub) = connected().await;

    let link = upload(&hub, "a.png", "image/png", "cG5n");

    assert!(
        uniji_protocol::prompt::upload_id(&link.uri).is_some(),
        "{}",
        link.uri
    );
    assert_eq!(link.name, "a.png");
    assert_eq!(link.size, Some(3));
    assert_eq!(
        link.mime_type.as_ref().map(AsRef::as_ref),
        Some("image/png")
    );
}

#[tokio::test]
async fn a_non_image_upload_is_refused() {
    let (_hydra, hub) = connected().await;

    let refused = hub
        .upload(upload_of("a.pdf", "application/pdf", "cG5n"))
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
}

#[tokio::test]
async fn bad_base64_is_refused() {
    let (_hydra, hub) = connected().await;

    let refused = hub
        .upload(upload_of("a.png", "image/png", "%%%"))
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
}

fn text(text: &str) -> v2::ContentBlock {
    v2::ContentBlock::Text(v2::TextContent::new(text))
}

fn linked(link: &v2::ResourceLink) -> v2::ContentBlock {
    v2::ContentBlock::ResourceLink(link.clone())
}

async fn send(hub: &Hub, prompt: Vec<v2::ContentBlock>) -> Result<serde_json::Value, RpcError> {
    hub.prompt(prompt_of(prompt)).await
}

fn user_content(opened: &OpenSessionResponse) -> serde_json::Value {
    let entry = opened
        .transcript
        .iter()
        .find(|entry| entry.body.session_update() == "user_message")
        .expect("a user message");
    serde_json::to_value(&entry.body).expect("serialises")["content"].clone()
}

#[tokio::test]
async fn an_uploaded_image_reaches_hydra_as_an_image_block() {
    let (hydra, hub) = connected().await;
    let link = upload(&hub, "a.png", "image/png", "iVBORw==");

    send(&hub, vec![text("look"), linked(&link)])
        .await
        .expect("accepted");

    let _snapshots = common::snapshot_settings().bind_to_scope();
    assert_json_snapshot!(hydra.prompts()[0]);
}

#[tokio::test]
async fn the_transcript_keeps_the_link() {
    let (_hydra, hub) = connected().await;
    let link = upload(&hub, "a.png", "image/png", "iVBORw==");
    let mut events = hub.events();

    send(&hub, vec![text("look"), linked(&link)])
        .await
        .expect("accepted");
    until_turn_end(&mut events).await;

    let content = user_content(&open(&hub).await);
    assert_eq!(content[1]["type"], "resource_link");
    assert_eq!(content[1]["uri"], link.uri);
    assert!(
        content
            .as_array()
            .expect("a list")
            .iter()
            .all(|block| block["type"] != "image")
    );
}

#[tokio::test]
async fn an_upload_is_released_once_sent() {
    let (hydra, hub) = connected().await;
    let link = upload(&hub, "a.png", "image/png", "iVBORw==");
    let mut events = hub.events();
    send(&hub, vec![linked(&link)]).await.expect("accepted");
    until_turn_end(&mut events).await;

    let refused = send(&hub, vec![linked(&link)])
        .await
        .expect_err("no longer held");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert!(refused.message.contains("no longer held"), "{refused:?}");
    assert_eq!(hydra.prompts().len(), 1);
}

#[tokio::test]
async fn an_upload_never_made_is_refused_before_hydra_hears_of_it() {
    let (hydra, hub) = connected().await;
    let never = v2::ResourceLink::new("a.png", upload_uri("u9"));

    let refused = send(&hub, vec![linked(&never)])
        .await
        .expect_err("not held");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(hydra.prompts(), [] as [serde_json::Value; 0]);
}

#[tokio::test]
async fn the_same_link_twice_inlines_both() {
    let (hydra, hub) = connected().await;
    let link = upload(&hub, "a.png", "image/png", "iVBORw==");

    send(&hub, vec![linked(&link), linked(&link)])
        .await
        .expect("accepted");

    let image = json!({"type": "image", "data": "iVBORw==", "mimeType": "image/png"});
    assert_eq!(hydra.prompts()[0], json!([image, image]));
}

#[tokio::test]
async fn an_inline_image_passes_through() {
    let (hydra, hub) = connected().await;
    let image = v2::ContentBlock::Image(v2::ImageContent::new("iVBORw==", "image/png"));

    send(&hub, vec![image.clone()]).await.expect("accepted");

    assert_eq!(
        hydra.prompts()[0],
        json!([serde_json::to_value(&image).expect("serialises")])
    );
}

#[tokio::test]
async fn a_refused_prompt_keeps_its_upload() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    let link = upload(&hub, "a.png", "image/png", "iVBORw==");
    hydra.refuse_next_prompt(SESSION, -32011, "read-only attachment");
    send(&hub, vec![linked(&link)]).await.expect_err("refused");

    send(&hub, vec![linked(&link)])
        .await
        .expect("the upload is still held");

    assert_eq!(hydra.prompts().len(), 2);
}

#[tokio::test]
async fn a_dead_link_attaches_nothing() {
    let (hydra, hub) = connected().await;
    let never = v2::ResourceLink::new("a.png", upload_uri("u9"));

    send(&hub, vec![linked(&never)])
        .await
        .expect_err("not held");

    assert_eq!(hydra.attaches(), Vec::<serde_json::Value>::new());
}

#[tokio::test]
async fn a_link_made_for_another_session_is_refused() {
    let (hydra, hub) = connected().await;
    hydra.add_session("hydra_session_2");
    let mut elsewhere = upload_of("a.png", "image/png", "iVBORw==");
    elsewhere.session_id = "hydra_session_2".into();
    let answered = hub.upload(elsewhere).expect("uploaded");
    let link: v2::ContentBlock = serde_json::from_value(answered).expect("a block");

    let refused = send(&hub, vec![link])
        .await
        .expect_err("not this session's");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
}

/// A 16 MiB frame is tungstenite's default, and hydra echoes a prompt back
/// whole in `prompt_queue/added`.
#[tokio::test]
async fn an_image_past_sixteen_mib_reaches_hydra_and_its_echo_is_read() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    let quiet_while_the_echo_moves = Liveness {
        silent_for: HANG_GUARD * 2,
        ..Liveness::default()
    };
    let hub = Hub::connect_with(&hydra.url, TOKEN, quiet_while_the_echo_moves)
        .await
        .expect("connects");
    let base64 = "A".repeat(18 * 1024 * 1024);
    let link = upload(&hub, "big.png", "image/png", &base64);
    let mut events = hub.events();

    send(&hub, vec![linked(&link)]).await.expect("accepted");
    let (_, stop_reason) = until_turn_end(&mut events).await;

    assert_eq!(stop_reason, "end_turn");
    assert_eq!(
        hydra.prompts()[0][0]["data"].as_str().map(str::len),
        Some(base64.len())
    );
}

#[tokio::test]
async fn an_inline_image_and_an_upload_past_the_message_together_are_refused() {
    let (hydra, hub) = connected().await;
    let inline = v2::ContentBlock::Image(v2::ImageContent::new(
        "A".repeat(28 * 1024 * 1024),
        "image/png",
    ));
    let link = upload(&hub, "a.png", "image/png", &"A".repeat(40 * 1024 * 1024));

    let refused = send(&hub, vec![inline, linked(&link)])
        .await
        .expect_err("its echo would not fit a message");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(hydra.prompts(), [] as [serde_json::Value; 0]);
}

#[tokio::test]
async fn images_over_the_upload_limit_together_are_refused() {
    let (hydra, hub) = connected().await;
    let base64 = "A".repeat(31 * 1024 * 1024);
    let first = upload(&hub, "a.png", "image/png", &base64);
    let second = upload(&hub, "b.png", "image/png", &base64);

    let refused = send(&hub, vec![linked(&first), linked(&second)])
        .await
        .expect_err("too much to inline");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(hydra.prompts(), [] as [serde_json::Value; 0]);
}

fn png(width: u32, height: u32) -> String {
    let mut bytes = Vec::new();
    image::RgbImage::new(width, height)
        .write_to(
            &mut std::io::Cursor::new(&mut bytes),
            image::ImageFormat::Png,
        )
        .expect("encodes a png");
    data_encoding::BASE64.encode(&bytes)
}

fn fetch(
    hub: &Hub,
    uri: &str,
    preview: Option<PreviewSize>,
) -> Result<BlobResourceContents, RpcError> {
    let fetched = hub.fetch(&FetchFileRequest {
        agent: None,
        uri: uri.to_string(),
        session_id: None,
        preview,
    })?;
    Ok(serde_json::from_value(fetched).expect("a blob"))
}

#[tokio::test]
async fn a_sent_upload_is_fetched_whole() {
    let (_hydra, hub) = connected().await;
    let base64 = png(40, 20);
    let link = upload(&hub, "a.png", "image/png", &base64);
    let mut events = hub.events();
    send(&hub, vec![linked(&link)]).await.expect("accepted");
    until_turn_end(&mut events).await;

    let fetched = fetch(&hub, &link.uri, None).expect("still held");

    assert_eq!(fetched.blob, base64);
    assert_eq!(
        fetched.mime_type.map(|mime| mime.0),
        Some("image/png".into())
    );
    assert_eq!(fetched.uri, link.uri);
}

#[tokio::test]
async fn a_sent_upload_is_fetched_as_a_preview_within_its_bounds() {
    let (_hydra, hub) = connected().await;
    let link = upload(&hub, "a.png", "image/png", &png(40, 20));
    send(&hub, vec![linked(&link)]).await.expect("accepted");

    let preview = PreviewSize {
        width: 10,
        height: 10,
    };
    let fetched = fetch(&hub, &link.uri, Some(preview)).expect("previewed");

    let bytes = data_encoding::BASE64
        .decode(fetched.blob.as_bytes())
        .expect("base64");
    let still = image::load_from_memory(&bytes).expect("an image");
    assert_eq!((still.width(), still.height()), (10, 5));
}

#[tokio::test]
async fn an_unsent_upload_is_fetched_too() {
    let (_hydra, hub) = connected().await;
    let base64 = png(4, 4);
    let link = upload(&hub, "a.png", "image/png", &base64);

    let fetched = fetch(&hub, &link.uri, None).expect("held");

    assert_eq!(fetched.blob, base64);
}

#[tokio::test]
async fn an_upload_no_longer_held_is_not_found() {
    let (_hydra, hub) = connected().await;

    let refused = fetch(&hub, &upload_uri("u9"), None).expect_err("never held");

    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn a_uri_the_translator_never_issues_is_refused() {
    let (_hydra, hub) = connected().await;

    let refused = fetch(&hub, "https://example.com/a.png", None).expect_err("not ours");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
}

#[tokio::test]
async fn an_inline_image_is_recorded_as_a_link_its_bytes_answer() {
    let (_hydra, hub) = connected().await;
    let base64 = png(4, 4);
    let image = v2::ContentBlock::Image(v2::ImageContent::new(base64.clone(), "image/png"));
    let mut events = hub.events();
    send(&hub, vec![text("look"), image])
        .await
        .expect("accepted");
    until_turn_end(&mut events).await;

    let content = user_content(&open(&hub).await);

    assert_eq!(content[1]["type"], "resource_link", "{content}");
    assert_eq!(content[1]["mimeType"], "image/png");
    let uri = content[1]["uri"].as_str().expect("a uri");
    let fetched = fetch(&hub, uri, None).expect("held");
    assert_eq!(fetched.blob, base64);
}

fn upload_links(opened: &OpenSessionResponse) -> Vec<serde_json::Value> {
    fn walk(value: &serde_json::Value, found: &mut Vec<serde_json::Value>) {
        match value {
            serde_json::Value::Object(map) => {
                if map.get("type") == Some(&json!("resource_link")) {
                    found.push(value.clone());
                }
                map.values().for_each(|value| walk(value, found));
            }
            serde_json::Value::Array(items) => items.iter().for_each(|item| walk(item, found)),
            _ => {}
        }
    }
    let mut found = Vec::new();
    for entry in &opened.transcript {
        walk(
            &serde_json::to_value(&entry.body).expect("serialises"),
            &mut found,
        );
    }
    found
}

async fn replied_with_image(update: serde_json::Value) -> (Arc<Hub>, Vec<serde_json::Value>) {
    let (hydra, hub) = connected().await;
    hydra.reply_with(SESSION, vec![
        json!({"sessionUpdate": "tool_call", "toolCallId": "call-1", "title": "Read probe.png", "kind": "read", "status": "pending"}),
        update,
    ]);
    open(&hub).await;
    let mut events = hub.events();
    prompt(&hub, "look").await;
    until_turn_end(&mut events).await;
    let links = upload_links(&open(&hub).await);
    (hub, links)
}

/// The shape claude-acp sends through hydra for a Read of a PNG (measured
/// 2026-10-26, hydra-acp 0.1.206).
#[tokio::test]
async fn an_image_a_tool_call_returns_is_linked_and_fetched() {
    let base64 = png(4, 4);
    let (hub, links) = replied_with_image(json!({
        "sessionUpdate": "tool_call_update",
        "toolCallId": "call-1",
        "status": "completed",
        "rawOutput": [{"type": "image", "source": {"type": "base64", "data": base64, "media_type": "image/png"}}],
        "content": [{"type": "content", "content": {"type": "image", "data": base64, "mimeType": "image/png"}}],
    }))
    .await;

    assert_eq!(links.len(), 1, "{links:?}");
    assert_eq!(links[0]["mimeType"], "image/png");
    let fetched = fetch(&hub, links[0]["uri"].as_str().expect("a uri"), None).expect("held");
    assert_eq!(fetched.blob, base64);
}

#[tokio::test]
async fn an_image_the_agent_says_is_linked_and_fetched() {
    let base64 = png(4, 4);
    let (hub, links) = replied_with_image(json!({
        "sessionUpdate": "agent_message_chunk",
        "messageId": "a-1",
        "content": {"type": "image", "data": base64, "mimeType": "image/png"},
    }))
    .await;

    assert_eq!(links.len(), 1, "{links:?}");
    let fetched = fetch(&hub, links[0]["uri"].as_str().expect("a uri"), None).expect("held");
    assert_eq!(fetched.blob, base64);
}

#[tokio::test]
async fn audio_and_a_blob_resource_the_agent_says_are_linked_and_fetched() {
    let (hub, links) = replied_with_image(json!({
        "sessionUpdate": "tool_call_update",
        "toolCallId": "call-1",
        "status": "completed",
        "content": [
            {"type": "content", "content": {"type": "audio", "data": "UklGRg==", "mimeType": "audio/wav"}},
            {"type": "content", "content": {"type": "resource", "resource": {"uri": "file:///t/r.pdf", "blob": "JVBERg==", "mimeType": "application/pdf"}}},
            {"type": "content", "content": {"type": "resource", "resource": {"uri": "file:///t/a.rs", "text": "fn main() {}"}}},
        ],
    }))
    .await;

    assert_eq!(links.len(), 2, "{links:?}");
    assert_eq!(links[0]["name"], "audio.wav");
    assert_eq!(links[1]["name"], "r.pdf");
    assert_eq!(links[1]["mimeType"], "application/pdf");
    for (link, blob) in links.iter().zip(["UklGRg==", "JVBERg=="]) {
        let fetched = fetch(&hub, link["uri"].as_str().expect("a uri"), None).expect("held");
        assert_eq!(fetched.blob, blob);
    }
}

#[tokio::test]
async fn audio_in_a_compaction_summary_is_linked_and_fetched() {
    let audio = json!({"type": "audio", "data": "UklGRg==", "mimeType": "audio/wav"});
    let opened = json!({"sessionUpdate": "compaction_update", "compactionId": "cmp_1", "status": "in_progress"});
    for summary in [
        json!({"sessionUpdate": "compaction_summary_chunk", "compactionId": "cmp_1", "content": audio}),
        json!({"sessionUpdate": "compaction_update", "compactionId": "cmp_1", "status": "completed", "summary": [audio]}),
    ] {
        let (hydra, hub) = connected().await;
        hydra.reply_with(SESSION, vec![opened.clone(), summary.clone()]);
        open(&hub).await;
        let mut events = hub.events();
        prompt(&hub, "compact").await;
        until_turn_end(&mut events).await;

        let links = upload_links(&open(&hub).await);

        assert_eq!(links.len(), 1, "{summary}: {links:?}");
        assert_eq!(links[0]["name"], "audio.wav");
        let fetched = fetch(&hub, links[0]["uri"].as_str().expect("a uri"), None).expect("held");
        assert_eq!(fetched.blob, "UklGRg==");
    }
}

#[tokio::test]
async fn media_whose_bytes_are_not_base64_is_not_linked() {
    let (_hub, links) = replied_with_image(json!({
        "sessionUpdate": "agent_message_chunk",
        "messageId": "a-1",
        "content": {"type": "audio", "data": "not base64!", "mimeType": "audio/wav"},
    }))
    .await;

    assert!(links.is_empty(), "{links:?}");
}

#[tokio::test]
async fn a_replayed_prompt_keeps_its_audio_as_a_link_and_its_text_resource() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "prompt_received", "sentBy": {"clientId": "cli_other"}}),
    );
    let text_resource =
        json!({"type": "resource", "resource": {"uri": "file:///t/a.rs", "text": "fn main() {}"}});
    for content in [
        json!({"type": "audio", "data": "UklGRg==", "mimeType": "audio/wav"}),
        text_resource.clone(),
    ] {
        hydra.record(
            SESSION,
            json!({"sessionUpdate": "user_message_chunk", "content": content, "messageId": "u-1"}),
        );
    }
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "turn_complete", "stopReason": "end_turn"}),
    );
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");

    let content = user_content(&open(&hub).await);

    assert_eq!(content[0]["type"], "resource_link", "{content}");
    assert_eq!(content[0]["name"], "audio.wav");
    let fetched = fetch(&hub, content[0]["uri"].as_str().expect("a uri"), None).expect("held");
    assert_eq!(fetched.blob, "UklGRg==");
    assert_eq!(content[1], text_resource);
}

#[tokio::test]
async fn a_replayed_tool_call_image_is_linked_again() {
    let base64 = png(4, 4);
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.record(SESSION, json!({"sessionUpdate": "tool_call", "toolCallId": "call-1", "title": "Read probe.png", "kind": "read", "status": "pending"}));
    hydra.record(SESSION, json!({
        "sessionUpdate": "tool_call_update",
        "toolCallId": "call-1",
        "status": "completed",
        "content": [{"type": "content", "content": {"type": "image", "data": base64, "mimeType": "image/png"}}],
    }));
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");

    let links = upload_links(&open(&hub).await);

    assert_eq!(links.len(), 1, "{links:?}");
    let fetched = fetch(&hub, links[0]["uri"].as_str().expect("a uri"), None).expect("held");
    assert_eq!(fetched.blob, base64);
}

#[tokio::test]
async fn a_replayed_message_chunk_image_is_linked_again() {
    let base64 = png(4, 4);
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.record(
        SESSION,
        json!({
            "sessionUpdate": "agent_message_chunk",
            "messageId": "a-1",
            "content": {"type": "image", "data": base64, "mimeType": "image/png"},
        }),
    );
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");

    let links = upload_links(&open(&hub).await);

    assert_eq!(links.len(), 1, "{links:?}");
    let fetched = fetch(&hub, links[0]["uri"].as_str().expect("a uri"), None).expect("held");
    assert_eq!(fetched.blob, base64);
}

const SENDER: &str = "hydra_session_2";

async fn beside_a_titled_sender() -> (FakeHydra, Arc<Hub>) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    for (id, title) in [(SESSION, "receiver"), (SENDER, "Fix login")] {
        hydra.put_row(json!({
            "sessionId": id, "agentId": "claude-acp", "title": title,
            "status": "warm", "updatedAt": "2026-11-23T09:00:00.000Z",
        }));
    }
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

fn naming(sender: &str) -> PromptRequest {
    let mut request = PromptRequest::text(SESSION, "from another session");
    uniji_protocol::prompt::name_sender(&mut request.meta, sender.to_string());
    request
}

/// Each prompt's sending session, `None` for a person's.
fn senders(opened: &OpenSessionResponse) -> Vec<Option<String>> {
    opened
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(_) => Some(None),
            EntryBody::SessionMessage(message) => {
                Some(message.sender_session_id.value().map(ToString::to_string))
            }
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_prompt_naming_a_sender_folds_as_its_session_message_live_and_on_a_replay() {
    let (hydra, hub) = beside_a_titled_sender().await;
    open(&hub).await;
    let mut events = hub.events();

    hub.prompt(naming(SENDER)).await.expect("accepted");
    until_turn_end(&mut events).await;

    assert_eq!(senders(&open(&hub).await), [Some(SENDER.to_string())]);
    let replayed = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    assert_eq!(senders(&open(&replayed).await), [Some(SENDER.to_string())]);
}

#[tokio::test]
async fn a_prompt_naming_no_sender_records_none() {
    let (_hydra, hub) = beside_a_titled_sender().await;
    open(&hub).await;
    let mut events = hub.events();

    prompt(&hub, "typed").await;
    until_turn_end(&mut events).await;

    assert_eq!(senders(&open(&hub).await), [None]);
}

#[tokio::test]
async fn a_prompt_naming_an_unlisted_sender_is_refused_unsent() {
    let (hydra, hub) = beside_a_titled_sender().await;
    open(&hub).await;

    let refused = hub.prompt(naming("gone")).await.expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(hydra.prompts(), Vec::<serde_json::Value>::new());
}

#[tokio::test]
async fn a_resume_sends_the_reading_before_it_answers() {
    let (hydra, hub) = connected().await;
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "usage_update", "used": 10, "size": 100}),
    );
    open(&hub).await;
    let mut client = uniji_server::testing::ServedClient::greeted(hub).await;

    client.resume(SESSION).await;

    let before_the_answer = client.take_passed_over();
    assert!(
        before_the_answer
            .iter()
            .any(|frame| frame["params"]["update"]["sessionUpdate"] == "usage_update"),
        "{before_the_answer:?}"
    );
}
