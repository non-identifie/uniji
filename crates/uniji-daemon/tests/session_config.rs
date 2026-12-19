//! Carrying an agent's own settings across the Uniji protocol, end to end.
//!
//! The vocabulary here is the *agent's*, not the daemon's, which is what every
//! assertion below is really about: the daemon declares no models and no modes, so
//! what a test can check is that whatever an adapter said came out the other
//! side unchanged but for a model select's presentation, that a client's choice
//! reached the agent, and that a change the agent made on its own reached the
//! client.
//!
//! The negative cases carry as much weight as the positive ones. An adapter
//! that declares nothing must be an ordinary session rather than an error, and
//! an option the daemon has never heard of must survive rather than be quietly
//! dropped — that second one is the case ACP's own v1 decoder gets wrong, and
//! the reason the daemon decodes `session/new`'s reply itself.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use tokio::sync::broadcast;
use uniji_daemon::config::MODE_CONFIG_ID;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::restore::restore;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    LADDER_MODELS, MODES, ModeLog, config_options_stub_runner_declaring, harness, harness_at,
    modes_stub_runner, stub_runner,
};
use uniji_protocol::session::SettingValue;
use uniji_protocol::session_options::{
    SessionConfigKind, SessionConfigOptionCategory, SessionConfigOptionValue,
    SessionConfigSelectOptions,
};
use uniji_protocol::{
    event::Event,
    prompt::PromptRequestExt,
    request::ClientRequest,
    session::{
        NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse, SessionId,
    },
    session_options::{
        InitialSessionConfigOption, SessionConfigOption, SessionOptionsRequest,
        SessionOptionsResponse, SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
    },
};

/// How long a test waits for something that should happen.
const SOON: Duration = Duration::from_secs(5);

/// A daemon on an adapter that declares [`MODES`], plus the log of what it was
/// asked to switch to.
fn daemon() -> (
    Arc<SharedState>,
    broadcast::Receiver<SequencedEvent>,
    ModeLog,
) {
    let modes = ModeLog::new();
    let (state, events) = harness(vec![(
        "claude".to_string(),
        modes_stub_runner("acp", modes.clone()),
    )]);
    (state, events, modes)
}

/// A daemon on a plain adapter, which declares nothing at all.
fn bare_daemon() -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    harness(vec![(
        "claude".to_string(),
        stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
    )])
}

async fn new_session(state: &Arc<SharedState>) -> NewSessionResponse {
    let result = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value(result).expect("decodes")
}

async fn open(state: &Arc<SharedState>, session_id: &SessionId) -> OpenSessionResponse {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.clone(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("the session exists");
    serde_json::from_value(result).expect("decodes")
}

async fn set(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    config_id: &str,
    value: SessionConfigOptionValue,
) -> Result<SetSessionConfigOptionResponse, uniji_protocol::RpcError> {
    let result = handle_request(
        ClientRequest::SetConfigOption(SetSessionConfigOptionRequest::new(
            session_id.clone(),
            config_id,
            value,
        )),
        state,
    )
    .await?;
    Ok(serde_json::from_value(result).expect("decodes"))
}

async fn prompt(state: &Arc<SharedState>, session_id: &SessionId) {
    handle_request(
        ClientRequest::Prompt(uniji_protocol::prompt::PromptRequest::text(
            session_id.clone(),
            "hello".to_string(),
        )),
        state,
    )
    .await
    .expect("the session takes a prompt");
}

/// The current value of the one select option a session carries.
fn current(options: &[SessionConfigOption]) -> &str {
    let [option] = options else {
        panic!("expected exactly one option, got {options:?}");
    };
    let SessionConfigKind::Select(select) = &option.kind else {
        panic!("expected a select, got {:?}", option.kind);
    };
    &select.current_value.0
}

/// Reads the stream until this session's configuration changes.
async fn config_changes(
    events: &mut broadcast::Receiver<SequencedEvent>,
    session_id: &str,
) -> Vec<SessionConfigOption> {
    tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::SessionConfigChanged(params),
                ..
            }) = events.recv().await
                && params.session_id == session_id
            {
                return params.config_options;
            }
        }
    })
    .await
    .expect("the configuration must change")
}

#[tokio::test]
async fn a_declared_mode_reaches_the_client_that_created_the_session() {
    let (state, _events, _modes) = daemon();

    let created = new_session(&state).await;

    let [option] = created.config_options.as_slice() else {
        panic!("expected one declared option, got {created:?}");
    };
    assert_eq!(&*option.config_id.0, MODE_CONFIG_ID);
    // The category the spec gives this concept, so a client special-casing
    // modes finds them whichever mechanism the adapter spoke.
    assert_eq!(option.category, Some(SessionConfigOptionCategory::Mode));

    let SessionConfigKind::Select(select) = &option.kind else {
        panic!("expected a select, got {:?}", option.kind);
    };
    let SessionConfigSelectOptions::Ungrouped(options) = &select.options else {
        panic!("expected an ungrouped select, got {:?}", select.options);
    };
    assert_eq!(&*select.current_value.0, MODES[0].0);
    assert_eq!(
        options.iter().map(|o| &*o.value.0).collect::<Vec<_>>(),
        MODES.iter().map(|(id, _)| *id).collect::<Vec<_>>()
    );
}

/// A client that arrives after the session was created has no other way to
/// learn what it is configured as.
#[tokio::test]
async fn opening_a_session_carries_its_options_as_they_stand() {
    let (state, _events, _modes) = daemon();
    let created = new_session(&state).await;

    set(
        &state,
        &created.session_id.to_string(),
        MODE_CONFIG_ID,
        SessionConfigOptionValue::id(MODES[1].0),
    )
    .await
    .expect("the mode can be set");

    let opened = open(&state, &created.session_id.to_string()).await;
    assert_eq!(current(&opened.config_options), MODES[1].0);
}

#[tokio::test]
async fn a_preview_naming_a_session_answers_its_current_set() {
    let (state, _events, _modes) = daemon();
    let created = new_session(&state).await;
    set(
        &state,
        &created.session_id.to_string(),
        MODE_CONFIG_ID,
        SessionConfigOptionValue::id(MODES[1].0),
    )
    .await
    .expect("the mode can be set");

    let asked = SessionOptionsRequest {
        session_id: Some(created.session_id.to_string()),
        ..SessionOptionsRequest::default()
    }
    .with_adapter("no-such-adapter".to_string())
    .with_starting_values(vec![InitialSessionConfigOption::new(
        MODE_CONFIG_ID,
        SessionConfigOptionValue::id(MODES[0].0),
    )]);
    let result = handle_request(ClientRequest::SessionOptions(asked), &state)
        .await
        .expect("the session exists");
    let previewed: SessionOptionsResponse = serde_json::from_value(result).expect("decodes");
    assert_eq!(current(&previewed.config_options), MODES[1].0);
}

#[tokio::test]
async fn a_preview_naming_an_unknown_session_is_refused() {
    let (state, _events, _modes) = daemon();
    let asked = SessionOptionsRequest {
        session_id: Some("no-such-session".to_string()),
        ..SessionOptionsRequest::default()
    };
    let refused = handle_request(ClientRequest::SessionOptions(asked), &state)
        .await
        .expect_err("no such session");
    assert_eq!(
        refused,
        uniji_protocol::RpcError::unknown_session("no-such-session")
    );
}

#[tokio::test]
async fn setting_an_option_reaches_the_agent_and_every_other_client() {
    let (state, mut events, modes) = daemon();
    let created = new_session(&state).await;

    let result = set(
        &state,
        &created.session_id.to_string(),
        MODE_CONFIG_ID,
        SessionConfigOptionValue::id(MODES[1].0),
    )
    .await
    .expect("the mode can be set");

    // It reached the agent, and named the mode the client picked.
    assert_eq!(modes.selected(), vec![MODES[1].0.to_string()]);
    // The caller learns the result without waiting for its own notification.
    assert_eq!(current(&result.config_options), MODES[1].0);
    // And so does everyone else watching the session.
    assert_eq!(
        current(&config_changes(&mut events, &created.session_id.to_string()).await),
        MODES[1].0
    );
}

#[tokio::test]
async fn a_config_change_carries_the_seq_its_record_landed_under() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, mut events) = harness_at(
        dir.path().to_path_buf(),
        vec![(
            "claude".to_string(),
            modes_stub_runner("acp", ModeLog::new()),
        )],
    );
    let created = new_session(&state).await;

    set(
        &state,
        &created.session_id.to_string(),
        MODE_CONFIG_ID,
        SessionConfigOptionValue::id(MODES[1].0),
    )
    .await
    .expect("the mode can be set");

    let seq = tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::SessionConfigChanged(params),
                seq,
                ..
            }) = events.recv().await
                && params.session_id == created.session_id.to_string()
                && current(&params.config_options) == MODES[1].0
            {
                return seq;
            }
        }
    })
    .await
    .expect("the configuration must change");
    assert!(seq.is_some(), "a recorded change carries its record's seq");
}

/// ACP is explicit that an option is settable "whether the Agent is idle or
/// actively generating a response". A daemon that deferred the change until the
/// turn ended would silently not apply it to the turn being watched.
#[tokio::test]
async fn an_option_set_while_a_turn_runs_is_accepted() {
    let (state, _events, modes) = daemon();
    let created = new_session(&state).await;

    prompt(&state, &created.session_id.to_string()).await;

    set(
        &state,
        &created.session_id.to_string(),
        MODE_CONFIG_ID,
        SessionConfigOptionValue::id(MODES[1].0),
    )
    .await
    .expect("a running turn does not block a config change");

    assert_eq!(modes.selected(), vec![MODES[1].0.to_string()]);
}

/// The half no client request produces: the agent moves its own mode mid-turn,
/// and every open client has to hear about it without reconnecting.
#[tokio::test]
async fn an_agent_changing_its_own_mode_reaches_clients_as_an_event() {
    let (state, mut events, _modes) = daemon();
    let created = new_session(&state).await;
    assert_eq!(current(&created.config_options), MODES[0].0);

    prompt(&state, &created.session_id.to_string()).await;

    // The stub switches itself to MODES[1] while streaming, unasked.
    assert_eq!(
        current(&config_changes(&mut events, &created.session_id.to_string()).await),
        MODES[1].0
    );
    // And the session list agrees, so a client opening it later sees the same.
    let opened = open(&state, &created.session_id.to_string()).await;
    assert_eq!(current(&opened.config_options), MODES[1].0);
}

/// Most adapters declare nothing. That is a session with no picker, not a
/// session that failed to start.
#[tokio::test]
async fn an_adapter_that_declares_nothing_is_an_ordinary_session() {
    let (state, _events) = bare_daemon();

    let created = new_session(&state).await;
    assert_eq!(
        created.config_options,
        [] as [uniji_protocol::session_options::SessionConfigOption; 0]
    );

    let opened = open(&state, &created.session_id.to_string()).await;
    assert_eq!(
        opened.config_options,
        [] as [uniji_protocol::session_options::SessionConfigOption; 0]
    );

    // And the session still works, which is the claim that matters.
    prompt(&state, &created.session_id.to_string()).await;
}

/// The stub's own words when it refuses a set (`uniji_daemon::testing`).
const STUB_REFUSAL: &str = "this stub declares no configuration options";

/// Setting an option on an agent that declared none is refused, rather than
/// silently doing nothing — and refused as the agent saying no, which a client
/// must be able to tell from there being no agent at all.
#[tokio::test]
async fn setting_an_option_no_agent_declared_is_refused() {
    let (state, _events) = bare_daemon();
    let created = new_session(&state).await;

    let error = set(
        &state,
        &created.session_id.to_string(),
        "model",
        SessionConfigOptionValue::id("opus"),
    )
    .await
    .expect_err("the stub declares no options");

    assert_eq!(error.code, uniji_protocol::error_code::INVALID_PARAMS);
    assert!(
        error.message.contains(STUB_REFUSAL),
        "the agent's message reaches the client; got {:?}",
        error.message
    );
}

/// A value type ACP v1 has no spelling for still reaches the agent, which is
/// the one to take or refuse it.
#[tokio::test]
async fn a_value_type_v1_cannot_spell_reaches_the_agent() {
    let (state, _events) = bare_daemon();
    let created = new_session(&state).await;
    let value: SessionConfigOptionValue =
        serde_json::from_value(serde_json::json!({"type": "_vendor_number", "value": 3}))
            .expect("decodes");

    let error = set(&state, &created.session_id.to_string(), "depth", value)
        .await
        .expect_err("the stub speaks ACP v1, which cannot decode the value");

    assert_eq!(error.code, uniji_protocol::error_code::INVALID_PARAMS);
    assert!(
        error.message.contains("SessionConfigOptionValue")
            && error.message.contains("\"deserialization\""),
        "the refusal is the agent failing to decode the value; got {:?}",
        error.message
    );
}

/// `AGENT_UNAVAILABLE` is kept for a set with no agent to receive it: here a
/// restored session whose adapter this daemon was not started with.
#[tokio::test]
async fn setting_an_option_with_no_agent_to_bind_is_unavailable() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (first, _events) = harness_at(
        dir.path().to_path_buf(),
        vec![(
            "claude".to_string(),
            stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
        )],
    );
    let created = new_session(&first).await;

    let (state, _events) = harness_at(
        dir.path().to_path_buf(),
        vec![(
            "codex".to_string(),
            stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
        )],
    );
    *state.sessions.lock().await = restore(dir.path()).await.sessions;

    let error = set(
        &state,
        &created.session_id.to_string(),
        "model",
        SessionConfigOptionValue::id("opus"),
    )
    .await
    .expect_err("no adapter serves the session");

    assert_eq!(error.code, uniji_protocol::error_code::AGENT_UNAVAILABLE);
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

fn starting(value: SessionConfigOptionValue) -> Vec<InitialSessionConfigOption> {
    vec![InitialSessionConfigOption::new(MODE_CONFIG_ID, value)]
}

#[tokio::test]
async fn a_preview_before_any_session_is_empty() {
    let (state, _events, _modes) = daemon();
    assert_eq!(preview(&state, Vec::new()).await, []);
}

#[tokio::test]
async fn a_preview_answers_what_the_last_matching_session_declared() {
    let (state, _events, _modes) = daemon();
    let created = new_session(&state).await;

    assert_eq!(preview(&state, Vec::new()).await, created.config_options);
    let started = preview(&state, starting(SessionConfigOptionValue::id(MODES[1].0))).await;
    assert_eq!(
        current(&started),
        MODES[1].0,
        "a preview with other starting values answers the adapter's latest record, started at them"
    );
}

#[tokio::test]
async fn a_scripted_session_records_no_preview() {
    let (state, _events, _modes) = daemon();
    handle_request(
        ClientRequest::NewSession(uniji_protocol::daemon::scripted(
            NewSessionRequest::default(),
        )),
        &state,
    )
    .await
    .expect("the adapter starts");

    assert_eq!(preview(&state, Vec::new()).await, []);
}

/// A restart clears the record, so a draft in a directory no session has run
/// in since would otherwise preview nothing and keep a stale cache.
#[tokio::test]
async fn a_preview_in_another_directory_answers_the_adapters_latest_record() {
    let (state, _events) = harness(vec![
        (
            "claude".to_string(),
            modes_stub_runner("acp", ModeLog::new()),
        ),
        (
            "codex".to_string(),
            modes_stub_runner("acp", ModeLog::new()),
        ),
    ]);
    let ran_in = tempfile::tempdir().expect("temp dir");
    let draft_in = tempfile::tempdir().expect("temp dir");
    let at = |adapter: &str, cwd: &std::path::Path| {
        SessionOptionsRequest {
            cwd: Some(cwd.to_path_buf()),
            ..SessionOptionsRequest::default()
        }
        .with_adapter(adapter.to_string())
    };
    let result = handle_request(
        ClientRequest::NewSession(
            NewSessionRequest {
                cwd: Some(ran_in.path().to_path_buf()),
                ..NewSessionRequest::default()
            }
            .with_adapter("claude".to_string()),
        ),
        &state,
    )
    .await
    .expect("the adapter starts");
    let created: NewSessionResponse = serde_json::from_value(result).expect("decodes");
    assert_ne!(created.config_options, [] as [SessionConfigOption; 0]);

    let answer = |params| {
        let state = Arc::clone(&state);
        async move {
            let result = handle_request(ClientRequest::SessionOptions(params), &state)
                .await
                .expect("the daemon serves session/options");
            serde_json::from_value::<SessionOptionsResponse>(result)
                .expect("decodes")
                .config_options
        }
    };
    assert_eq!(
        answer(at("claude", draft_in.path())).await,
        created.config_options
    );
    assert_eq!(
        answer(at("codex", draft_in.path())).await,
        [],
        "an adapter with no record anywhere still answers empty"
    );
}

#[tokio::test]
async fn starting_values_reach_the_agent_before_the_first_turn() {
    let (state, _events, modes) = daemon();

    let created =
        new_session_starting_at(&state, starting(SessionConfigOptionValue::id(MODES[1].0))).await;

    assert_eq!(modes.selected(), vec![MODES[1].0.to_string()]);
    assert_eq!(current(&created.config_options), MODES[1].0);
}

#[tokio::test]
async fn a_refused_starting_value_still_creates_the_session() {
    let (state, _events, modes) = daemon();

    let created =
        new_session_starting_at(&state, starting(SessionConfigOptionValue::boolean(true))).await;

    assert_eq!(modes.selected(), Vec::<String>::new());
    assert_eq!(current(&created.config_options), MODES[0].0);
}

#[tokio::test]
async fn a_starting_value_for_an_option_the_agent_never_declared_is_ignored() {
    let (state, _events, modes) = daemon();

    let created = new_session_starting_at(
        &state,
        vec![
            InitialSessionConfigOption::new("unknown", SessionConfigOptionValue::id("x")),
            InitialSessionConfigOption::new(
                MODE_CONFIG_ID,
                SessionConfigOptionValue::id(MODES[1].0),
            ),
        ],
    )
    .await;

    assert_eq!(modes.selected(), vec![MODES[1].0.to_string()]);
    assert_eq!(current(&created.config_options), MODES[1].0);
}

/// The model select a set of options carries.
fn model_select(
    options: &[SessionConfigOption],
) -> &uniji_protocol::session_options::SessionConfigSelect {
    options
        .iter()
        .find_map(|option| match &option.kind {
            SessionConfigKind::Select(select)
                if option.category == Some(SessionConfigOptionCategory::Model) =>
            {
                Some(select)
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no model select in {options:?}"))
}

/// Each ladder stop as its value and the family its tick shows.
fn ladder(options: &[SessionConfigOption]) -> Vec<(String, String)> {
    let SessionConfigSelectOptions::Ungrouped(choices) = &model_select(options).options else {
        panic!("a ladder of every model is one list: {options:?}");
    };
    choices
        .iter()
        .filter_map(|choice| {
            Some((
                choice.value.0.to_string(),
                uniji_protocol::session_options::ladder_stop(choice)?.to_string(),
            ))
        })
        .collect()
}

/// An agent's `model[effort]` choices reach a client as one model per family,
/// laddered, and a pick of one reaches the agent as a variant it declared.
#[tokio::test]
async fn a_ranked_model_select_reaches_clients_as_a_ladder() {
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        config_options_stub_runner_declaring("acp", &LADDER_MODELS),
    )]);
    let created = new_session(&state).await;
    let stops = [
        ("claude-haiku-4-5", "Haiku"),
        ("claude-sonnet-5-5", "Sonnet"),
        ("claude-opus-5-5", "Opus"),
    ]
    .map(|(value, family)| (value.to_string(), family.to_string()))
    .to_vec();
    assert_eq!(ladder(&created.config_options), stops);
    assert_eq!(
        &*model_select(&created.config_options).current_value.0,
        "claude-haiku-4-5"
    );
    assert_eq!(preview(&state, Vec::new()).await, created.config_options);

    let set = set(
        &state,
        &created.session_id.to_string(),
        "model",
        SessionConfigOptionValue::id("claude-opus-5-5"),
    )
    .await
    .expect("the agent declares claude-opus-5-5[high]");
    assert_eq!(
        &*model_select(&set.config_options).current_value.0,
        "claude-opus-5-5"
    );
    assert_eq!(ladder(&set.config_options), stops);

    let changed = config_changes(&mut events, &created.session_id.to_string()).await;
    assert_eq!(changed, set.config_options);
    assert_eq!(
        open(&state, &created.session_id.to_string())
            .await
            .config_options,
        set.config_options
    );
}

async fn row(
    state: &Arc<SharedState>,
    session_id: &SessionId,
) -> uniji_protocol::session::SessionInfo {
    let result = handle_request(
        ClientRequest::ListSessions(uniji_protocol::session::ListSessionsRequest::default()),
        state,
    )
    .await
    .expect("the list is served");
    serde_json::from_value::<uniji_protocol::session::ListSessionsResponse>(result)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|session| &session.id == session_id)
        .expect("the session is listed")
}

/// The model a row reads, by its category.
fn model_reading(row: &uniji_protocol::session::SessionInfo) -> Option<SettingValue> {
    row.uniji
        .settings
        .as_deref()?
        .iter()
        .find(|reading| reading.category == Some(SessionConfigOptionCategory::Model))
        .map(|reading| reading.value.clone())
}

/// Reads the stream until this session's row is pushed.
async fn row_changes(
    events: &mut broadcast::Receiver<SequencedEvent>,
    session_id: &str,
) -> uniji_protocol::session::SessionInfo {
    tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::SessionChanged(params),
                ..
            }) = events.recv().await
                && params.session.id == session_id
            {
                return params.session;
            }
        }
    })
    .await
    .expect("the row must be pushed")
}

/// A listed row carries the model as `session/options` names it, a change to it
/// is pushed without the session being opened, and it survives a restart.
#[tokio::test]
async fn a_listed_row_reads_the_model_and_follows_its_changes() {
    let dir = tempfile::tempdir().expect("temp dir");
    let runner = || {
        vec![(
            "claude".to_string(),
            config_options_stub_runner_declaring("acp", &LADDER_MODELS),
        )]
    };
    let (state, mut events) = harness_at(dir.path().to_path_buf(), runner());
    let created = new_session(&state).await;
    let haiku = Some(SettingValue::Label(model_select_name(
        &created.config_options,
    )));
    assert_eq!(
        model_reading(&row(&state, &created.session_id.to_string()).await),
        haiku
    );
    assert_eq!(
        row(&state, &created.session_id.to_string())
            .await
            .uniji
            .settings,
        Some(uniji_protocol::session_options::readings(
            &created.config_options
        ))
    );
    while events.try_recv().is_ok() {}

    let set = set(
        &state,
        &created.session_id.to_string(),
        "model",
        SessionConfigOptionValue::id("claude-opus-5-5"),
    )
    .await
    .expect("the agent declares claude-opus-5-5[high]");
    let opus = Some(SettingValue::Label(model_select_name(&set.config_options)));
    assert_ne!(opus, haiku);
    assert_eq!(
        model_reading(&row_changes(&mut events, &created.session_id.to_string()).await),
        opus
    );
    assert_eq!(
        model_reading(&row(&state, &created.session_id.to_string()).await),
        opus
    );

    let (restarted, _events) = harness_at(dir.path().to_path_buf(), runner());
    *restarted.sessions.lock().await = restore(dir.path()).await.sessions;
    assert_eq!(
        model_reading(&row(&restarted, &created.session_id.to_string()).await),
        opus
    );
}

#[tokio::test]
async fn a_row_whose_agent_declares_no_option_reads_none_offered() {
    let (state, _events) = bare_daemon();
    let created = new_session(&state).await;
    assert_eq!(
        row(&state, &created.session_id.to_string())
            .await
            .uniji
            .settings,
        Some(Vec::new())
    );
}

/// The name of the model select's chosen choice.
fn model_select_name(options: &[SessionConfigOption]) -> String {
    let select = model_select(options);
    let SessionConfigSelectOptions::Ungrouped(choices) = &select.options else {
        panic!("a ladder of every model is one list: {options:?}");
    };
    choices
        .iter()
        .find(|choice| choice.value == select.current_value)
        .unwrap_or_else(|| panic!("the current value is a choice: {options:?}"))
        .name
        .clone()
}

/// The agent moving its own mode mid-turn pushes the row too, so a list that
/// never opened the session still reads it.
#[tokio::test]
async fn an_agent_changing_its_own_mode_pushes_the_row() {
    let (state, mut events, _modes) = daemon();
    let created = new_session(&state).await;
    let mode = |row: &uniji_protocol::session::SessionInfo| {
        row.uniji
            .settings
            .as_deref()
            .and_then(|readings| readings.iter().find(|r| &*r.config_id.0 == MODE_CONFIG_ID))
            .map(|reading| reading.value.clone())
    };
    let switched = Some(SettingValue::Label(MODES[1].1.to_string()));
    assert_ne!(
        mode(&row(&state, &created.session_id.to_string()).await),
        switched
    );

    prompt(&state, &created.session_id.to_string()).await;

    let pushed_before_the_turn_ended = tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the stream stays open").event;
            if event.turn_end().is_some() {
                return false;
            }
            if let Event::SessionChanged(params) = event
                && params.session.id == created.session_id.to_string()
                && mode(&params.session) == switched
            {
                return true;
            }
        }
    })
    .await
    .expect("the turn ends");
    assert!(pushed_before_the_turn_ended);
}
