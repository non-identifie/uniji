//! A Cursor session asks for the parameterized catalogue and presents that.

use agent_client_protocol::v1::schema::{
    SessionConfigOption as AcpOption, SessionConfigOptionCategory, SessionConfigSelectOption,
};
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    ConfigOptionsStub, boot_restored, harness, harness_at, session_options_stub_runner,
};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse};
use uniji_protocol::session_options::{
    SessionConfigOption, SessionConfigOptionValue, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse,
};
use uniji_server::model_config::{ListedModel, present, present_with};

use std::sync::Arc;

fn acp_select(
    id: &'static str,
    name: &'static str,
    category: SessionConfigOptionCategory,
    current: &'static str,
    choices: &'static [(&'static str, &'static str)],
) -> AcpOption {
    AcpOption::select(
        id,
        name,
        current,
        choices
            .iter()
            .map(|(value, name)| SessionConfigSelectOption::new(*value, *name))
            .collect::<Vec<_>>(),
    )
    .category(category)
}

fn cursor_options() -> Vec<AcpOption> {
    use SessionConfigOptionCategory::{Model, ModelConfig, ThoughtLevel};
    vec![
        acp_select(
            "model",
            "Model",
            Model,
            "claude-opus-5-5",
            &[
                ("default", "Auto"),
                ("claude-opus-5-5", "Claude Opus 5.5"),
                ("grok-4.7", "Grok 4.7"),
                ("composer-2.5", "Composer 2.5"),
            ],
        ),
        acp_select(
            "effort",
            "Effort",
            ThoughtLevel,
            "high",
            &[
                ("low", "Low"),
                ("medium", "Medium"),
                ("high", "High"),
                ("max", "Max"),
            ],
        ),
        acp_select(
            "fast",
            "Fast",
            ModelConfig,
            "false",
            &[("false", "false\u{2060}"), ("true", "true")],
        ),
        acp_select(
            "context",
            "Context",
            ModelConfig,
            "300k",
            &[("300k", "300K"), ("1m", "1M")],
        ),
        acp_select(
            "thinking",
            "Thinking",
            ThoughtLevel,
            "off",
            &[("off", "Off"), ("on", "On")],
        ),
    ]
}

fn listed_parameters() -> Vec<(&'static str, Vec<AcpOption>)> {
    use SessionConfigOptionCategory::{ModelConfig, ThoughtLevel};
    vec![
        (
            "claude-opus-5-5",
            vec![acp_select(
                "effort",
                "Effort",
                ThoughtLevel,
                "medium",
                &[
                    ("low", "Low"),
                    ("medium", "Medium"),
                    ("high", "High"),
                    ("max", "Max"),
                ],
            )],
        ),
        (
            "grok-4.7",
            vec![acp_select(
                "reasoning_effort",
                "Effort",
                ThoughtLevel,
                "high",
                &[("low", "Low"), ("high", "High")],
            )],
        ),
        (
            "composer-2.5",
            vec![acp_select(
                "fast",
                "Fast",
                ModelConfig,
                "false",
                &[("false", "false"), ("true", "true")],
            )],
        ),
    ]
}

fn wire(options: &[AcpOption]) -> Vec<serde_json::Value> {
    serde_json::to_value(options)
        .expect("the options serialize")
        .as_array()
        .expect("a list of options")
        .clone()
}

fn sent(options: &[AcpOption]) -> Vec<SessionConfigOption> {
    wire(options)
        .iter()
        .map(|value| {
            serde_json::from_value(uniji_server::config::v1_to_v2(value)).expect("the option reads")
        })
        .collect()
}

fn catalogue() -> serde_json::Value {
    serde_json::json!({
        "models": listed_parameters()
            .iter()
            .map(|(id, options)| serde_json::json!({ "id": id, "configOptions": options }))
            .collect::<Vec<_>>()
    })
}

/// Cursor's live reply names a model with `value`, not `id`.
fn catalogue_by_value() -> serde_json::Value {
    serde_json::json!({
        "models": listed_parameters()
            .iter()
            .map(|(id, options)| {
                serde_json::json!({ "value": id, "name": id, "configOptions": options })
            })
            .collect::<Vec<_>>()
    })
}

fn listed() -> Vec<ListedModel> {
    listed_parameters()
        .iter()
        .map(|(id, options)| ListedModel {
            id: (*id).to_string(),
            parameters: sent(options),
        })
        .collect()
}

fn cursor_stub() -> ConfigOptionsStub {
    ConfigOptionsStub::declaring_options(cursor_options())
}

fn cursor_under(adapter: &str, stub: ConfigOptionsStub) -> Vec<(String, AdapterRunner)> {
    vec![(
        adapter.to_string(),
        session_options_stub_runner("cursor", stub),
    )]
}

fn daemon(catalogue: serde_json::Value) -> Arc<SharedState> {
    harness(cursor_under(
        "cursor",
        cursor_stub().answering_models(catalogue),
    ))
    .0
}

async fn new_session(state: &Arc<SharedState>) -> NewSessionResponse {
    let result = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("session/new succeeds");
    serde_json::from_value(result).expect("the reply decodes")
}

#[tokio::test]
async fn a_cursor_session_presents_the_listed_models() {
    let created = new_session(&daemon(catalogue())).await;
    assert_eq!(
        created.config_options,
        present_with(&sent(&cursor_options()), &listed())
    );
}

#[tokio::test]
async fn a_catalogue_named_by_value_still_presents() {
    let created = new_session(&daemon(catalogue_by_value())).await;
    assert_eq!(
        created.config_options,
        present_with(&sent(&cursor_options()), &listed())
    );
}

fn composer_reply() -> Vec<AcpOption> {
    use SessionConfigOptionCategory::{Model, ModelConfig};
    vec![
        acp_select(
            "model",
            "Model",
            Model,
            "composer-2.5",
            &[
                ("default", "Auto"),
                ("claude-opus-5-5", "Claude Opus 5.5"),
                ("grok-4.7", "Grok 4.7"),
                ("composer-2.5", "Composer 2.5"),
            ],
        ),
        acp_select(
            "fast",
            "Fast",
            ModelConfig,
            "false",
            &[("false", "false\u{2060}"), ("true", "true")],
        ),
    ]
}

async fn set_model(
    state: &Arc<SharedState>,
    created: &NewSessionResponse,
) -> SetSessionConfigOptionResponse {
    let result = handle_request(
        ClientRequest::SetConfigOption(SetSessionConfigOptionRequest::new(
            created.session_id.clone(),
            "model",
            SessionConfigOptionValue::from("composer-2.5"),
        )),
        state,
    )
    .await
    .expect("the set is accepted");
    serde_json::from_value(result).expect("the reply decodes")
}

#[tokio::test]
async fn setting_the_model_keeps_cursor_order_and_drops_what_the_agent_omits() {
    let state = daemon(catalogue());
    let created = new_session(&state).await;
    let updated = set_model(&state, &created).await;
    assert_eq!(
        updated.config_options,
        present_with(&sent(&composer_reply()), &listed())
    );
}

#[tokio::test]
async fn a_cursor_session_still_opens_when_the_model_list_is_missing() {
    let stub = cursor_stub().refusing_models();
    let created = new_session(&harness(cursor_under("cursor", stub)).0).await;
    assert_ne!(created.session_id.to_string(), "");
    let declared = uniji_server::config::options_from_json(&wire(&cursor_options()));
    assert_eq!(created.config_options, present(&declared));
}

#[tokio::test]
async fn a_cursor_agent_under_another_name_presents_the_listed_models() {
    let state = harness(cursor_under(
        "cursor-work",
        cursor_stub().answering_models(catalogue()),
    ))
    .0;
    let created = new_session(&state).await;
    assert_eq!(
        created.config_options,
        present_with(&sent(&cursor_options()), &listed())
    );
}

#[tokio::test(start_paused = true)]
async fn a_stalled_model_list_does_not_hold_session_new() {
    let stub = cursor_stub().stalling_models();
    let created = new_session(&harness(cursor_under("cursor", stub)).0).await;
    let declared = uniji_server::config::options_from_json(&wire(&cursor_options()));
    assert_eq!(created.config_options, present(&declared));
}

#[tokio::test]
async fn a_restored_cursor_session_presents_the_listed_models_once_bound() {
    let sessions = tempfile::tempdir().expect("tempdir");
    let runners = || cursor_under("cursor", cursor_stub().answering_models(catalogue()));
    let (state, _events) = harness_at(sessions.path().to_path_buf(), runners());
    let created = new_session(&state).await;
    drop(state);

    let (state, _unsettled) = boot_restored(sessions.path(), runners()).await;
    let updated = set_model(&state, &created).await;
    assert_eq!(
        updated.config_options,
        present_with(&sent(&composer_reply()), &listed())
    );
}
