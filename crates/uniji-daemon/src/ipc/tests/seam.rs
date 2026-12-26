//! The extension seam answers a verb as a connection would, through the same table.

use super::*;

use uniji_protocol::auth::AgentLoginRequest;
use uniji_protocol::prompt::IdempotencyKey;
use uniji_protocol::push::PushRegisterRequest;
use uniji_protocol::sequence::{SubscribeRequest, Topic};
use uniji_protocol::session::DeleteSessionRequest;

fn counting_state() -> (Arc<SharedState>, Arc<AtomicUsize>) {
    let spawns = Arc::new(AtomicUsize::new(0));
    let (state, _events) = harness(vec![(
        "stub".to_string(),
        stub_runner("stub-session", None, TraceLog::new(), Arc::clone(&spawns)),
    )]);
    (state, spawns)
}

async fn refused_on_both_sides(params: Value) {
    let (state, spawns) = counting_state();
    let mut promoted = None;
    initialize(&mut promoted, &state).await;

    let through_the_seam = handle_request(
        ClientRequest::NewSession(serde_json::from_value(params.clone()).expect("decodes")),
        &state,
    )
    .await
    .expect_err("the seam refuses it");
    let through_a_connection =
        support::dispatch(method::NEW_SESSION, params, &mut promoted, &state)
            .await
            .expect_err("a connection refuses it");

    assert_eq!(through_the_seam, through_a_connection);
    assert_eq!(
        spawns.load(Ordering::SeqCst),
        0,
        "refused before any agent starts"
    );
}

#[tokio::test]
async fn a_new_session_through_the_seam_is_refused_a_system_prompt_as_a_connections_is() {
    refused_on_both_sides(json!({"systemPrompt": {"mode": "append", "content": []}})).await;
}

#[tokio::test]
async fn a_new_session_through_the_seam_is_refused_setup_the_daemon_does_not_offer() {
    refused_on_both_sides(json!({
        "mcpServers": [{"type": "sse", "name": "elsewhere", "url": "http://127.0.0.1:1/"}],
    }))
    .await;
}

#[tokio::test]
async fn a_delete_through_the_seam_forgets_the_sessions_submissions() {
    let state = test_state();
    let session = mint(&state).await;
    let key = IdempotencyKey::new("0123456789abcdef".to_string()).expect("a key");
    let (first, _attempt) = state.submissions.attempt(&session, &key);
    assert!(first.is_some(), "the first attempt makes the prompt");

    handle_request(
        ClientRequest::Delete(DeleteSessionRequest::new(session.clone())),
        &state,
    )
    .await
    .expect("deleted");
    let (after, _attempt) = state.submissions.attempt(&session, &key);

    assert!(after.is_some(), "the key is free once the session is gone");
    drop(first);
}

#[tokio::test]
async fn the_seam_refuses_what_belongs_to_a_connection_or_a_device() {
    let state = test_state();
    let refused = [
        (
            ClientRequest::Initialize(Box::new(
                serde_json::from_value(initialize_params(Profile::Client)).expect("decodes"),
            )),
            RpcError::already_initialized(),
        ),
        (
            ClientRequest::Subscribe(SubscribeRequest {
                topic: Topic::Sessions,
            }),
            RpcError::internal_error("a topic is named by the connection, not the session list"),
        ),
        (
            ClientRequest::AuthLogin(AgentLoginRequest {
                agent: "stub".to_string(),
                method_id: "browser".to_string(),
            }),
            RpcError::internal_error("a login asks the connection that called it"),
        ),
        (
            ClientRequest::PushRegister(PushRegisterRequest {
                push_url: "https://push.example/".to_string(),
                send_token: "token".to_string(),
                events: Vec::new(),
                key: None,
            }),
            RpcError::internal_error("a push registration comes from a client's connection"),
        ),
    ];

    for (request, refusal) in refused {
        let name = request.method();
        assert_eq!(
            handle_request(request, &state).await,
            Err(refusal),
            "{name} is refused through the seam"
        );
    }
}

#[tokio::test]
async fn an_upload_the_fixture_withholds_is_refused_through_the_seam() {
    let state = test_state();
    state.fixtures.withheld.withhold_upload();
    let session = mint(&state).await;
    let params = json!({"sessionId": session, "name": "a", "mimeType": "text/plain", "data": ""});

    let refused = handle_request(
        ClientRequest::UploadFile(serde_json::from_value(params).expect("decodes")),
        &state,
    )
    .await;

    assert_eq!(
        refused,
        Err(RpcError::method_not_found(method::FILE_UPLOAD))
    );
}
