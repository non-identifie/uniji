//! `[agents.<id>.session-meta]` and `[agents.<id>.unattended.session-meta]` driven
//! end to end: what the agent's own `session/new` carried as `_meta`.

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::restore::restore;
use uniji_daemon::session_meta::SessionMeta;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    NewSessionLog, harness_at, harness_with_session_meta, logging_stub_runner,
};
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::{
    request::ClientRequest,
    session::{NewSessionRequest, NewSessionResponse},
};

fn thinking_display() -> Value {
    json!({"claudeCode": {"options": {"extraArgs": {"thinking-display": "summarized"}}}})
}

fn daemon(news: &NewSessionLog, declared: Vec<(String, Value)>) -> Arc<SharedState> {
    daemon_with(news, declared, Vec::new())
}

fn daemon_with(
    news: &NewSessionLog,
    declared: Vec<(String, Value)>,
    unattended: Vec<(String, Value)>,
) -> Arc<SharedState> {
    let (state, _events) = harness_with_session_meta(
        vec![(
            "claude".to_string(),
            logging_stub_runner("acp", None, news.clone()),
        )],
        SessionMeta::from_declared(declared, unattended),
    );
    state
}

async fn new_session(state: &Arc<SharedState>) {
    new_session_with(state, NewSessionRequest::default()).await;
}

async fn new_session_with(state: &Arc<SharedState>, request: NewSessionRequest) {
    handle_request(ClientRequest::NewSession(request), state)
        .await
        .expect("the session is minted");
}

fn as_values(metas: Vec<Option<serde_json::Map<String, Value>>>) -> Vec<Option<Value>> {
    metas
        .into_iter()
        .map(|meta| meta.map(Value::Object))
        .collect()
}

#[tokio::test]
async fn the_configured_meta_reaches_session_new_unchanged() {
    let news = NewSessionLog::new();
    let state = daemon(&news, vec![("claude".to_string(), thinking_display())]);

    new_session(&state).await;

    assert_eq!(as_values(news.metas()), [Some(thinking_display())]);
}

#[tokio::test]
async fn nothing_configured_sends_no_meta_at_all() {
    let news = NewSessionLog::new();
    let state = daemon(&news, Vec::new());

    new_session(&state).await;

    assert_eq!(as_values(news.metas()), [None]);
}

#[tokio::test]
async fn another_adapters_meta_is_not_sent() {
    let news = NewSessionLog::new();
    let state = daemon(&news, vec![("codex".to_string(), thinking_display())]);

    new_session(&state).await;

    assert_eq!(as_values(news.metas()), [None]);
}

#[tokio::test]
async fn a_meta_that_is_not_a_table_still_mints_without_it() {
    let news = NewSessionLog::new();
    let state = daemon(&news, vec![("claude".to_string(), json!("summarized"))]);

    new_session(&state).await;

    assert_eq!(as_values(news.metas()), [None]);
}

#[tokio::test]
async fn an_agent_refusing_the_meta_still_mints_without_it() {
    let news = NewSessionLog::refusing_meta();
    let state = daemon(&news, vec![("claude".to_string(), thinking_display())]);

    new_session(&state).await;

    assert_eq!(
        as_values(news.metas()),
        [Some(thinking_display()), None],
        "the refused request is retried once, without _meta"
    );
}

fn auto_compact() -> Value {
    json!({"claudeCode": {"options": {"env": {"CLAUDE_CODE_AUTO_COMPACT_WINDOW": "400000"}}}})
}

#[tokio::test]
async fn an_unattended_session_gets_its_meta_merged_over_the_base() {
    let news = NewSessionLog::new();
    let state = daemon_with(
        &news,
        vec![("claude".to_string(), thinking_display())],
        vec![("claude".to_string(), auto_compact())],
    );

    new_session_with(&state, NewSessionRequest::default().with_unattended(true)).await;

    assert_eq!(
        as_values(news.metas()),
        [Some(json!({"claudeCode": {"options": {
            "extraArgs": {"thinking-display": "summarized"},
            "env": {"CLAUDE_CODE_AUTO_COMPACT_WINDOW": "400000"},
        }}}))]
    );
}

#[tokio::test]
async fn an_attended_session_gets_the_base_meta_alone() {
    let news = NewSessionLog::new();
    let state = daemon_with(
        &news,
        vec![("claude".to_string(), thinking_display())],
        vec![("claude".to_string(), auto_compact())],
    );

    new_session(&state).await;

    assert_eq!(as_values(news.metas()), [Some(thinking_display())]);
}

#[tokio::test]
async fn a_restored_unattended_session_gets_the_merged_meta() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (first, _events) = harness_at(
        dir.path().to_path_buf(),
        vec![(
            "claude".to_string(),
            logging_stub_runner("acp", None, NewSessionLog::new()),
        )],
    );
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default().with_unattended(true)),
        &first,
    )
    .await
    .expect("the session is minted");
    let created: NewSessionResponse = serde_json::from_value(created).expect("decodes");

    let news = NewSessionLog::new();
    let restarted = daemon_with(
        &news,
        vec![("claude".to_string(), thinking_display())],
        vec![("claude".to_string(), auto_compact())],
    );
    *restarted.sessions.lock().await = restore(dir.path()).await.sessions;
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            created.session_id.to_string(),
            "again".to_string(),
        )),
        &restarted,
    )
    .await
    .expect("a restored session accepts a prompt");

    assert_eq!(
        as_values(news.metas()),
        [Some(json!({"claudeCode": {"options": {
            "extraArgs": {"thinking-display": "summarized"},
            "env": {"CLAUDE_CODE_AUTO_COMPACT_WINDOW": "400000"},
        }}}))],
        "the agent's fresh session after a restart reads the stored unattended flag"
    );
}
