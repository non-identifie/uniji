//! A client's `systemPrompt`, read where it lands: the agent's own `session/new`,
//! `session/load` and `session/resume`.

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    LoadLog, NewSessionLog, SystemPromptLog, harness, logging_stub_runner,
};
use uniji_protocol::{
    RpcError, error_code,
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        ArchiveSessionRequest, CloseSessionRequest, ListSessionsRequest, ListSessionsResponse,
        NewSessionRequest, NewSessionResponse, ResumeSessionRequest, SessionId,
    },
};

fn daemon(system_prompts: &SystemPromptLog) -> Arc<SharedState> {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        logging_stub_runner(
            "acp",
            Some(LoadLog::new()),
            NewSessionLog::with_system_prompts(system_prompts.clone()),
        ),
    )]);
    state
}

fn instructions(mode: &str, text: &str) -> Value {
    json!({"mode": mode, "content": [{"type": "text", "text": text}]})
}

async fn new_session(
    state: &Arc<SharedState>,
    system_prompt: Value,
) -> Result<SessionId, RpcError> {
    let params =
        serde_json::from_value::<NewSessionRequest>(json!({"systemPrompt": system_prompt}))
            .expect("decodes");
    let result = handle_request(ClientRequest::NewSession(params), state).await?;
    Ok(serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string())
}

async fn resume(
    state: &Arc<SharedState>,
    session_id: &str,
    system_prompt: Value,
) -> Result<Value, RpcError> {
    let params = serde_json::from_value::<ResumeSessionRequest>(
        json!({"sessionId": session_id, "systemPrompt": system_prompt}),
    )
    .expect("decodes");
    handle_request(ClientRequest::Resume(params), state).await
}

async fn prompt(state: &Arc<SharedState>, session_id: &str) {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            "go".to_string(),
        )),
        state,
    )
    .await
    .expect("prompted");
}

async fn close(state: &Arc<SharedState>, session_id: &str) {
    handle_request(
        ClientRequest::Close(CloseSessionRequest::new(session_id.to_string())),
        state,
    )
    .await
    .expect("closes");
}

async fn listed(state: &Arc<SharedState>) -> usize {
    let result = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        state,
    )
    .await
    .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(result)
        .expect("decodes")
        .sessions
        .len()
}

fn refused_as(error: &RpcError, reason: &str) {
    assert_eq!(error.code, error_code::INVALID_PARAMS, "{error:?}");
    assert_eq!(error.reason(), Some(reason), "{error:?}");
}

#[tokio::test]
async fn a_sessions_system_prompt_reaches_its_agent_at_creation_and_at_each_rebind() {
    let log = SystemPromptLog::overriding();
    let state = daemon(&log);
    let held = instructions("override", "be brief");

    let session = new_session(&state, held.clone()).await.expect("created");
    close(&state, &session).await;
    resume(&state, &session, Value::Null)
        .await
        .expect("resumed");
    prompt(&state, &session).await;

    assert_eq!(
        log.sent(),
        [
            ("session/new", Some(held.clone())),
            ("session/load", Some(held))
        ]
    );
}

#[tokio::test]
async fn a_resume_naming_a_system_prompt_replaces_the_sessions_own() {
    let log = SystemPromptLog::appending();
    let state = daemon(&log);
    let first = instructions("append", "be brief");
    let second = instructions("append", "be thorough");

    let session = new_session(&state, first.clone()).await.expect("created");
    close(&state, &session).await;
    resume(&state, &session, second.clone())
        .await
        .expect("resumed");
    prompt(&state, &session).await;
    close(&state, &session).await;
    resume(&state, &session, Value::Null)
        .await
        .expect("resumed");
    prompt(&state, &session).await;

    assert_eq!(
        log.sent(),
        [
            ("session/new", Some(first)),
            ("session/load", Some(second.clone())),
            ("session/load", Some(second))
        ]
    );
}

#[tokio::test]
async fn a_system_prompt_the_agent_does_not_take_makes_no_session() {
    for (log, mode) in [
        (SystemPromptLog::default(), "append"),
        (SystemPromptLog::appending(), "override"),
    ] {
        let state = daemon(&log);

        let refused = new_session(&state, instructions(mode, "be brief"))
            .await
            .expect_err("refused");

        refused_as(&refused, "systemPromptUnsupported");
        assert!(log.sent().is_empty(), "{:?}", log.sent());
        assert_eq!(listed(&state).await, 0);
    }
}

#[tokio::test]
async fn a_resume_whose_system_prompt_the_agent_does_not_take_binds_nothing() {
    for (log, mode) in [
        (SystemPromptLog::default(), "append"),
        (SystemPromptLog::appending(), "override"),
    ] {
        let state = daemon(&log);
        let session = new_session(&state, Value::Null).await.expect("created");
        close(&state, &session).await;

        let refused = resume(&state, &session, instructions(mode, "be brief"))
            .await
            .expect_err("refused");

        refused_as(&refused, "systemPromptUnsupported");
        assert_eq!(log.sent(), [("session/new", None)]);
    }
}

#[tokio::test]
async fn a_null_system_prompt_is_served_as_if_absent() {
    let log = SystemPromptLog::default();
    let state = daemon(&log);

    let session = new_session(&state, Value::Null).await.expect("created");
    close(&state, &session).await;
    resume(&state, &session, Value::Null)
        .await
        .expect("resumed");
    prompt(&state, &session).await;

    assert_eq!(log.sent(), [("session/new", None), ("session/load", None)]);
}

#[tokio::test]
async fn a_bound_session_keeps_the_system_prompt_it_was_bound_with() {
    let log = SystemPromptLog::appending();
    let state = daemon(&log);
    let held = instructions("append", "be brief");
    let session = new_session(&state, held.clone()).await.expect("created");

    let refused = resume(&state, &session, instructions("append", "be thorough"))
        .await
        .expect_err("refused");
    resume(&state, &session, held).await.expect("the same one");

    refused_as(&refused, "systemPromptBound");
    assert_eq!(log.sent().len(), 1, "{:?}", log.sent());
}

#[tokio::test]
async fn a_refused_resume_leaves_an_archived_session_archived() {
    let log = SystemPromptLog::default();
    let state = daemon(&log);
    let session = new_session(&state, Value::Null).await.expect("created");
    handle_request(
        ClientRequest::Archive(ArchiveSessionRequest::new(session.clone())),
        &state,
    )
    .await
    .expect("archives");

    let refused = resume(&state, &session, instructions("append", "be brief"))
        .await
        .expect_err("refused");

    refused_as(&refused, "systemPromptUnsupported");
    let archived = state
        .sessions
        .lock()
        .await
        .get(&session)
        .and_then(|entry| entry.archived_at);
    assert!(archived.is_some(), "the session stays archived");
}

#[tokio::test]
async fn a_bound_session_reads_a_prompt_differing_only_in_meta_as_the_same() {
    let log = SystemPromptLog::appending();
    let state = daemon(&log);
    let held = instructions("append", "be brief");
    let session = new_session(&state, held.clone()).await.expect("created");
    let mut tagged = held;
    tagged["_meta"] = json!({"vendor/tag": 1});

    resume(&state, &session, tagged)
        .await
        .expect("the same instructions");
}
