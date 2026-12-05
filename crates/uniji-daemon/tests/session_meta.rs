//! `[agents.<id>.session-meta]` driven end to end: what the agent's own
//! `session/new` carried as `_meta`.

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::session_meta::SessionMeta;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{NewSessionLog, harness_with_session_meta, logging_stub_runner};
use uniji_protocol::{request::ClientRequest, session::NewSessionRequest};

fn thinking_display() -> Value {
    json!({"claudeCode": {"options": {"extraArgs": {"thinking-display": "summarized"}}}})
}

fn daemon(news: &NewSessionLog, declared: Vec<(String, Value)>) -> Arc<SharedState> {
    let (state, _events) = harness_with_session_meta(
        vec![(
            "claude".to_string(),
            logging_stub_runner("acp", None, news.clone()),
        )],
        SessionMeta::from_declared(declared),
    );
    state
}

async fn new_session(state: &Arc<SharedState>) {
    handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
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
