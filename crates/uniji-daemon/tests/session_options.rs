//! An agent advertising `sessionCapabilities.options` answers a config preview
//! and takes starting values on `session/new`; one that does not keeps the
//! record-backed preview and the follow-up `session/set_config_option` calls.
//!
//! The protocol's session-config-options page § Before a session exists, § Starting values.

use std::sync::Arc;

use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    CONFIG_MODELS, ConfigOptionsStub, SessionOptionsLog, config_options_stub_runner, harness,
    session_options_stub_runner,
};
use uniji_protocol::session_options::{SessionConfigKind, SessionConfigOptionValue};
use uniji_protocol::{
    request::ClientRequest,
    session::{NewSessionRequest, NewSessionResponse},
    session_options::{
        InitialSessionConfigOption, SessionConfigOption, SessionOptionsRequest,
        SessionOptionsResponse,
    },
};

fn advertising_daemon() -> (Arc<SharedState>, SessionOptionsLog) {
    let (stub, log) = ConfigOptionsStub::new().advertising_options();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        session_options_stub_runner("acp", stub),
    )]);
    (state, log)
}

fn silent_daemon() -> Arc<SharedState> {
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        config_options_stub_runner("acp"),
    )]);
    state
}

fn starting(config_id: &str, value: SessionConfigOptionValue) -> InitialSessionConfigOption {
    InitialSessionConfigOption::new(config_id, value)
}

async fn preview(
    state: &Arc<SharedState>,
    config: Vec<InitialSessionConfigOption>,
) -> Vec<SessionConfigOption> {
    let result = handle_request(
        ClientRequest::SessionOptions(
            SessionOptionsRequest {
                ..SessionOptionsRequest::default()
            }
            .with_starting_values(config),
        ),
        state,
    )
    .await
    .expect("the daemon serves session/options");
    serde_json::from_value::<SessionOptionsResponse>(result)
        .expect("decodes")
        .config_options
}

async fn new_session_starting_at(
    state: &Arc<SharedState>,
    config: Vec<InitialSessionConfigOption>,
) -> NewSessionResponse {
    let result = handle_request(
        ClientRequest::NewSession(NewSessionRequest {
            config_options: config,
            ..NewSessionRequest::default()
        }),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value(result).expect("decodes")
}

fn select_value<'a>(options: &'a [SessionConfigOption], config_id: &str) -> &'a str {
    let option = options
        .iter()
        .find(|option| &*option.config_id.0 == config_id)
        .unwrap_or_else(|| panic!("no {config_id} in {options:?}"));
    let SessionConfigKind::Select(select) = &option.kind else {
        panic!("{config_id} is not a select: {:?}", option.kind);
    };
    &select.current_value.0
}

#[tokio::test]
async fn a_preview_with_no_record_is_answered_from_session_options() {
    let (state, log) = advertising_daemon();

    let answered = preview(
        &state,
        vec![starting(
            "model",
            SessionConfigOptionValue::id(CONFIG_MODELS[1].0),
        )],
    )
    .await;

    assert!(!answered.is_empty(), "the agent's set, not an empty answer");
    assert_eq!(select_value(&answered, "model"), CONFIG_MODELS[1].0);
    assert_eq!(log.previews().len(), 1);
}

#[tokio::test]
async fn starting_values_go_out_on_session_new_with_no_follow_up() {
    let (state, log) = advertising_daemon();

    let created = new_session_starting_at(
        &state,
        vec![
            starting("model", SessionConfigOptionValue::id(CONFIG_MODELS[1].0)),
            starting("fast", SessionConfigOptionValue::Boolean { value: true }),
        ],
    )
    .await;

    assert_eq!(
        log.initial(),
        [vec![
            ("model".to_string(), CONFIG_MODELS[1].0.to_string()),
            ("fast".to_string(), "true".to_string()),
        ]]
    );
    assert_eq!(log.sets(), Vec::<String>::new(), "no follow-up call");
    assert_eq!(
        select_value(&created.config_options, "model"),
        CONFIG_MODELS[1].0
    );
}

#[tokio::test]
async fn a_session_without_starting_values_sends_no_session_options_request() {
    let (state, log) = advertising_daemon();

    new_session_starting_at(&state, Vec::new()).await;

    assert_eq!(log.previews(), Vec::<std::path::PathBuf>::new());
    assert_eq!(log.sets(), Vec::<String>::new());
}

#[tokio::test]
async fn without_the_capability_a_preview_before_any_session_is_empty() {
    let state = silent_daemon();

    assert_eq!(preview(&state, Vec::new()).await, []);
}

#[tokio::test]
async fn without_the_capability_starting_values_follow_session_new() {
    let state = silent_daemon();

    let created = new_session_starting_at(
        &state,
        vec![starting(
            "model",
            SessionConfigOptionValue::id(CONFIG_MODELS[1].0),
        )],
    )
    .await;

    assert_eq!(
        select_value(&created.config_options, "model"),
        CONFIG_MODELS[1].0
    );
    assert_eq!(
        select_value(&preview(&state, Vec::new()).await, "model"),
        CONFIG_MODELS[1].0,
        "the record-backed preview answers what the session declared"
    );
}
