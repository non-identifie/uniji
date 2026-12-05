//! A prompt's content blocks reach the adapter whole, and a session reports
//! which blocks its adapter accepts (the protocol's prompt-turn page).

use std::sync::Arc;
use std::time::Duration;

use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{Gate, PromptLog, harness, harness_at, prompt_stub_runner, said};
use uniji_protocol::entry::lift_v1;
use uniji_protocol::{
    RpcError, error_code,
    file::UploadFileRequest,
    prompt::{
        ContentBlock, ImageContent, PromptRequest, PromptRequestExt, ResourceLink, upload_id,
        upload_uri,
    },
    request::ClientRequest,
    session::{
        CloseSessionRequest, ListSessionsResponse, NewSessionRequest, NewSessionResponse,
        OpenSessionRequest, OpenSessionResponse, SessionId, SessionInfo,
    },
};

const SOON: Duration = Duration::from_secs(5);

fn image() -> ContentBlock {
    ContentBlock::Image(ImageContent::new("UklGRg==", "image/webp"))
}

fn with_image(session_id: &str, text: &str) -> PromptRequest {
    PromptRequest::new(
        session_id.to_string(),
        vec![ContentBlock::from(text), image()],
    )
}

fn state_with(gate: Option<Gate>, prompts: &PromptLog) -> Arc<SharedState> {
    harness(vec![(
        "stub".to_string(),
        prompt_stub_runner("stub", gate, prompts.clone()),
    )])
    .0
}

/// Uploads are kept on disk, so these sessions persist to a real directory.
fn stored_state(prompts: &PromptLog) -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let (state, _events) = harness_at(
        dir.path().join("sessions"),
        vec![(
            "stub".to_string(),
            prompt_stub_runner("stub", None, prompts.clone()),
        )],
    );
    (state, dir)
}

async fn new_session(state: &Arc<SharedState>) -> SessionId {
    let result = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn prompt(state: &Arc<SharedState>, params: PromptRequest) -> Result<(), RpcError> {
    handle_request(ClientRequest::Prompt(params), state)
        .await
        .map(|_| ())
}

async fn summary(state: &Arc<SharedState>, session_id: &str) -> SessionInfo {
    let result = handle_request(
        ClientRequest::ListSessions(uniji_protocol::session::ListSessionsRequest::default()),
        state,
    )
    .await
    .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(result)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|summary| summary.id == session_id)
        .expect("the session is listed")
}

async fn user_messages(state: &Arc<SharedState>, session_id: &str) -> Vec<String> {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("opens");
    serde_json::from_value::<OpenSessionResponse>(result)
        .expect("decodes")
        .transcript
        .into_iter()
        .filter_map(|entry| match said(&entry) {
            Some(("user_message", text)) => Some(text),
            _ => None,
        })
        .collect()
}

fn received(prompts: &PromptLog) -> Vec<Vec<ContentBlock>> {
    prompts
        .prompts()
        .iter()
        .map(|prompt| {
            prompt
                .iter()
                .map(|block| lift_v1(block).expect("a v1 block reads as v2"))
                .collect()
        })
        .collect()
}

async fn until(what: &str, mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(SOON, async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

#[tokio::test]
async fn a_session_reports_its_adapters_prompt_capabilities() {
    let state = state_with(None, &PromptLog::new());
    let session_id = new_session(&state).await;

    let capabilities = summary(&state, &session_id).await.uniji.prompt_capabilities;
    assert!(capabilities.image.is_some());
    assert!(capabilities.embedded_context.is_some());
    assert!(capabilities.audio.is_none());
}

#[tokio::test]
async fn a_session_whose_adapter_declares_no_image_reports_it() {
    let state = state_with(None, &PromptLog::imageless());
    let session_id = new_session(&state).await;

    assert!(
        summary(&state, &session_id)
            .await
            .uniji
            .prompt_capabilities
            .image
            .is_none()
    );
}

#[tokio::test]
async fn an_image_prompt_to_an_imageless_session_is_refused_and_records_nothing() {
    let prompts = PromptLog::imageless();
    let state = state_with(None, &prompts);
    let session_id = new_session(&state).await;

    let error = prompt(&state, with_image(&session_id, "what is this?"))
        .await
        .expect_err("the adapter takes no image");
    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(user_messages(&state, &session_id).await, [] as [String; 0]);
    assert_eq!(received(&prompts), [] as [Vec<ContentBlock>; 0]);
}

#[tokio::test]
async fn an_image_prompt_reaches_the_adapter_whole() {
    let prompts = PromptLog::new();
    let state = state_with(None, &prompts);
    let session_id = new_session(&state).await;

    prompt(&state, with_image(&session_id, "what is this?"))
        .await
        .expect("accepted");
    until("the adapter to receive the prompt", || {
        !prompts.prompts().is_empty()
    })
    .await;

    assert_eq!(
        received(&prompts),
        [vec![ContentBlock::from("what is this?"), image()]]
    );
    assert_eq!(user_messages(&state, &session_id).await, ["what is this?"]);
}

#[tokio::test]
async fn an_upload_link_the_daemon_never_minted_is_refused() {
    let prompts = PromptLog::new();
    let state = state_with(None, &prompts);
    let session_id = new_session(&state).await;
    let link = ResourceLink::new("a.txt", upload_uri("u1"));

    let error = prompt(
        &state,
        PromptRequest::new(
            session_id.clone(),
            vec![
                ContentBlock::from("read this"),
                ContentBlock::ResourceLink(link),
            ],
        ),
    )
    .await
    .expect_err("the daemon never minted u1");
    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(received(&prompts), [] as [Vec<ContentBlock>; 0]);
}

async fn upload(
    state: &Arc<SharedState>,
    session_id: &str,
    name: &str,
    bytes: &[u8],
) -> Result<ResourceLink, RpcError> {
    let answer = handle_request(
        ClientRequest::UploadFile(UploadFileRequest {
            session_id: session_id.to_string(),
            name: name.to_string(),
            mime_type: "text/plain".to_string(),
            data: data_encoding::BASE64.encode(bytes),
        }),
        state,
    )
    .await?;
    match serde_json::from_value::<ContentBlock>(answer).expect("a content block") {
        ContentBlock::ResourceLink(link) => Ok(link),
        other => panic!("an upload answers a resource link, not {other:?}"),
    }
}

#[tokio::test]
async fn an_upload_with_a_malformed_type_is_refused() {
    let prompts = PromptLog::new();
    let (state, _dir) = stored_state(&prompts);
    let session_id = new_session(&state).await;

    let refused = handle_request(
        ClientRequest::UploadFile(UploadFileRequest {
            session_id,
            name: "a.html".to_string(),
            mime_type: "text/html\r\nx-served: yes".to_string(),
            data: data_encoding::BASE64.encode(b"<p>"),
        }),
        &state,
    )
    .await
    .expect_err("not a type/subtype");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert!(
        !state.sessions_dir.with_file_name("uploads").exists(),
        "nothing is stored"
    );
}

#[tokio::test]
async fn a_non_image_upload_reaches_the_adapter_as_a_file_on_its_host() {
    let prompts = PromptLog::new();
    let (state, _dir) = stored_state(&prompts);
    let session_id = new_session(&state).await;
    let link = upload(&state, &session_id, "trace.log", b"line one\n")
        .await
        .expect("uploaded");
    assert!(
        upload_id(&link.uri).is_some(),
        "{} is an upload uri",
        link.uri
    );
    assert_eq!(link.size, Some(9));

    prompt(
        &state,
        PromptRequest::new(
            session_id.clone(),
            vec![
                ContentBlock::from("read this"),
                ContentBlock::ResourceLink(link.clone()),
            ],
        ),
    )
    .await
    .expect("accepted");
    until("the adapter is prompted", || !prompts.prompts().is_empty()).await;

    let received = received(&prompts);
    let [text, ContentBlock::ResourceLink(handed)] = received[0].as_slice() else {
        panic!("a text and a link reach the adapter: {received:?}");
    };
    assert_eq!(text, &ContentBlock::from("read this"));
    assert_eq!(handed.name, "trace.log");
    assert_eq!(handed.mime_type, link.mime_type);
    let path = handed
        .uri
        .strip_prefix("file://")
        .unwrap_or_else(|| panic!("{} is a path on the host", handed.uri));
    let path = percent_encoding::percent_decode_str(path)
        .decode_utf8()
        .expect("utf-8");
    assert_eq!(
        std::fs::read(path.as_ref()).expect("the stored file"),
        b"line one\n"
    );
}

#[tokio::test]
async fn an_upload_the_daemon_no_longer_holds_is_refused() {
    let prompts = PromptLog::new();
    let (state, _dir) = stored_state(&prompts);
    let session_id = new_session(&state).await;
    let link = upload(&state, &session_id, "a.txt", b"gone")
        .await
        .expect("uploaded");
    let id = upload_id(&link.uri).expect("an upload uri");
    std::fs::remove_file(state.sessions_dir.with_file_name("uploads").join(id))
        .expect("the stored file");

    let error = prompt(
        &state,
        PromptRequest::new(session_id, vec![ContentBlock::ResourceLink(link)]),
    )
    .await
    .expect_err("the upload is gone");
    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(received(&prompts), [] as [Vec<ContentBlock>; 0]);
}

#[tokio::test]
async fn an_upload_for_an_unknown_session_is_refused() {
    let state = state_with(None, &PromptLog::new());
    let error = upload(&state, "nope", "a.txt", b"a")
        .await
        .expect_err("no such session");
    assert_eq!(error, RpcError::unknown_session("nope"));
}

#[tokio::test]
async fn another_sessions_upload_is_refused_and_its_own_resolves() {
    let prompts = PromptLog::new();
    let (state, _dir) = stored_state(&prompts);
    let owner = new_session(&state).await;
    let other = new_session(&state).await;
    let link = upload(&state, &owner, "a.txt", b"mine")
        .await
        .expect("uploaded");
    let blocks = vec![ContentBlock::ResourceLink(link)];

    for request in [
        PromptRequest::new(other.clone(), blocks.clone()),
        PromptRequest::new(other, blocks.clone()).steering(),
    ] {
        let error = prompt(&state, request)
            .await
            .expect_err("another session's upload");
        assert_eq!(error.code, error_code::INVALID_PARAMS);
        assert_eq!(error.reason(), Some("uploadGone"));
    }
    assert_eq!(received(&prompts), [] as [Vec<ContentBlock>; 0]);

    prompt(&state, PromptRequest::new(owner, blocks))
        .await
        .expect("its own session's");
}

#[tokio::test]
async fn the_same_bytes_uploaded_to_two_sessions_resolve_in_both() {
    let prompts = PromptLog::new();
    let (state, _dir) = stored_state(&prompts);
    let first = new_session(&state).await;
    let second = new_session(&state).await;
    let one = upload(&state, &first, "a.txt", b"shared")
        .await
        .expect("uploaded");
    let two = upload(&state, &second, "a.txt", b"shared")
        .await
        .expect("uploaded");
    assert_eq!(one.uri, two.uri);

    for (session_id, link) in [(first, one), (second, two)] {
        prompt(
            &state,
            PromptRequest::new(session_id, vec![ContentBlock::ResourceLink(link)]),
        )
        .await
        .expect("accepted");
    }
}

#[tokio::test]
async fn a_queued_prompt_keeps_its_image() {
    let gate = Gate::closed();
    let prompts = PromptLog::new();
    let state = state_with(Some(gate.clone()), &prompts);
    let session_id = new_session(&state).await;

    prompt(&state, PromptRequest::text(session_id.clone(), "first"))
        .await
        .expect("accepted");
    until("the first turn to start", || prompts.prompts().len() == 1).await;
    let queued = {
        let state = state.clone();
        let params = with_image(&session_id, "second");
        tokio::spawn(async move { prompt(&state, params).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.open();
    queued
        .await
        .expect("the request task does not panic")
        .expect("queued");
    until("the queued prompt to reach the adapter", || {
        prompts.prompts().len() == 2
    })
    .await;

    assert_eq!(
        received(&prompts)[1],
        [ContentBlock::from("second"), image()]
    );
}

#[tokio::test]
async fn an_image_prompt_to_an_asleep_session_is_checked_after_the_bind() {
    let prompts = PromptLog::imageless();
    let state = state_with(None, &prompts);
    let session_id = new_session(&state).await;
    handle_request(
        ClientRequest::Close(CloseSessionRequest::new(session_id.clone())),
        &state,
    )
    .await
    .expect("closes");
    assert!(
        summary(&state, &session_id)
            .await
            .uniji
            .prompt_capabilities
            .image
            .is_none()
    );

    let error = prompt(&state, with_image(&session_id, "what is this?"))
        .await
        .expect_err("the agent the prompt bound takes no image");
    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(user_messages(&state, &session_id).await, [] as [String; 0]);
}

#[tokio::test]
async fn an_image_prompt_to_an_asleep_session_whose_adapter_takes_images_is_accepted() {
    let prompts = PromptLog::new();
    let state = state_with(None, &prompts);
    let session_id = new_session(&state).await;
    handle_request(
        ClientRequest::Close(CloseSessionRequest::new(session_id.clone())),
        &state,
    )
    .await
    .expect("closes");

    prompt(&state, with_image(&session_id, "what is this?"))
        .await
        .expect("the bind declares image before the check");
    assert!(
        summary(&state, &session_id)
            .await
            .uniji
            .prompt_capabilities
            .image
            .is_some()
    );
}
