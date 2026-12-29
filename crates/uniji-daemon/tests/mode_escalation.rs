//! A session's tools starting or messaging a session in a mode that asks less than the
//! caller's: held on the caller's permission card until the person allows it.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast;
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::session_home;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    Altered, ConfigOptionsStub, harness, relay_daemons, relay_daemons_altered,
    session_options_stub_runner,
};
use uniji_protocol::daemon::{
    AskModeRequest, ConfigureSelfRequest, DaemonRequest, OptionChanges, SendSelfRequest,
    StartSelfRequest,
};
use uniji_protocol::entry::v2;
use uniji_protocol::event::Event;
use uniji_protocol::mode_risk::current_mode;
use uniji_protocol::permission::{PermissionRequestedNotification, RespondPermissionRequest};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewSessionResponse,
    OpenSessionRequest, OpenSessionResponse, SessionId,
};
use uniji_protocol::session_options::{InitialSessionConfigOption, SessionConfigOptionValue};
use uniji_protocol::{RpcError, error_code};

const SOON: Duration = Duration::from_secs(5);
const MODES: [(&str, &str); 5] = [
    ("default", "Default"),
    ("plan", "Plan"),
    ("house-rules", "House rules"),
    ("autoEdit", "Auto edit"),
    ("bypassPermissions", "Bypass permissions"),
];

fn daemon() -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    daemon_minting("m")
}

fn daemon_minting(ids: &'static str) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    harness(vec![
        (
            "stub".to_string(),
            session_options_stub_runner(ids, ConfigOptionsStub::new().declaring_modes(&MODES)),
        ),
        (
            "modeless".to_string(),
            session_options_stub_runner("n", ConfigOptionsStub::new()),
        ),
    ])
}

fn in_mode(mode: &str) -> Vec<InitialSessionConfigOption> {
    vec![InitialSessionConfigOption::new(
        "mode",
        SessionConfigOptionValue::id(mode),
    )]
}

async fn session_in(state: &Arc<SharedState>, mode: &str) -> SessionId {
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest {
            config_options: in_mode(mode),
            ..NewSessionRequest::default()
        }),
        state,
    )
    .await
    .expect("starts");
    let created = serde_json::from_value::<NewSessionResponse>(created).expect("decodes");
    assert_eq!(current_mode(&created.config_options), Some(mode));
    created.session_id.to_string()
}

fn bound(state: &Arc<SharedState>, session_id: &str) -> String {
    let tokens = state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    tokens.bind(&token, session_id.to_string());
    token
}

async fn listed(state: &Arc<SharedState>) -> usize {
    let listed = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        state,
    )
    .await
    .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions
        .len()
}

fn start_in(token: &str, mode: &str) -> DaemonRequest {
    DaemonRequest::StartSelf(StartSelfRequest {
        token: token.to_string(),
        config_options: in_mode(mode),
        ..StartSelfRequest::default()
    })
}

async fn asked(
    events: &mut broadcast::Receiver<SequencedEvent>,
) -> PermissionRequestedNotification {
    tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::PermissionRequested(params),
                ..
            }) = events.recv().await
            {
                return params;
            }
        }
    })
    .await
    .expect("the person is asked")
}

fn nothing_asked(events: &mut broadcast::Receiver<SequencedEvent>) {
    let raised = std::iter::from_fn(|| events.try_recv().ok())
        .any(|sequenced| matches!(sequenced.event, Event::PermissionRequested(_)));
    assert!(!raised, "nobody is asked");
}

async fn answer(state: &Arc<SharedState>, permission_id: &str, option: &str) {
    handle_request(
        ClientRequest::RespondPermission(RespondPermissionRequest {
            permission_id: permission_id.to_string(),
            outcome: v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new(
                option,
            )),
        }),
        state,
    )
    .await
    .expect("answered");
}

/// Sends `request` and answers the ask it raises on `caller` with `option`.
async fn asked_then(
    state: &Arc<SharedState>,
    events: &mut broadcast::Receiver<SequencedEvent>,
    caller: &str,
    request: DaemonRequest,
    option: &str,
) -> (Result<serde_json::Value, RpcError>, usize) {
    let call = tokio::spawn({
        let state = Arc::clone(state);
        async move { handle_daemon_request(request, &state).await }
    });
    let ask = asked(events).await;
    assert_eq!(ask.session_id, caller, "asked on the caller's card");
    let before = listed(state).await;
    answer(state, &ask.permission_id, option).await;
    let result = tokio::time::timeout(SOON, call)
        .await
        .expect("answers")
        .expect("runs");
    (result, before)
}

/// The card `request` raises, refused once read.
async fn refused_card(
    state: &Arc<SharedState>,
    events: &mut broadcast::Receiver<SequencedEvent>,
    request: DaemonRequest,
) -> PermissionRequestedNotification {
    let call = tokio::spawn({
        let state = Arc::clone(state);
        async move { handle_daemon_request(request, &state).await }
    });
    let ask = asked(events).await;
    answer(state, &ask.permission_id, "reject").await;
    let refused = tokio::time::timeout(SOON, call)
        .await
        .expect("answers")
        .expect("runs")
        .expect_err("refused");
    assert_eq!(refused.code, error_code::INVALID_REQUEST, "{refused:?}");
    ask
}

#[tokio::test]
async fn a_start_in_a_looser_mode_waits_for_the_person_and_starts_once_allowed() {
    let (state, mut events) = daemon();
    let caller = session_in(&state, "default").await;
    let token = bound(&state, &caller);
    let before = listed(&state).await;

    let (started, while_asked) = asked_then(
        &state,
        &mut events,
        &caller,
        start_in(&token, "bypassPermissions"),
        "allow",
    )
    .await;

    assert_eq!(while_asked, before, "nothing started while asked");
    let started =
        serde_json::from_value::<NewSessionResponse>(started.expect("starts")).expect("decodes");
    assert_eq!(
        current_mode(&started.config_options),
        Some("bypassPermissions")
    );
    assert_eq!(listed(&state).await, before + 1);
}

#[tokio::test]
async fn a_start_in_a_looser_mode_the_person_refuses_fails_and_starts_nothing() {
    let (state, mut events) = daemon();
    let caller = session_in(&state, "default").await;
    let token = bound(&state, &caller);
    let before = listed(&state).await;

    let (refused, _) = asked_then(
        &state,
        &mut events,
        &caller,
        start_in(&token, "bypassPermissions"),
        "reject",
    )
    .await;

    let refused = refused.expect_err("refused");
    assert_eq!(refused.code, error_code::INVALID_REQUEST, "{refused:?}");
    assert_eq!(listed(&state).await, before, "nothing started");
}

#[tokio::test]
async fn a_start_in_the_callers_mode_or_a_stricter_one_asks_nothing() {
    let (state, mut events) = daemon();
    let caller = session_in(&state, "default").await;
    let token = bound(&state, &caller);
    while events.try_recv().is_ok() {}

    for mode in ["default", "plan"] {
        handle_daemon_request(start_in(&token, mode), &state)
            .await
            .expect("starts");
    }

    nothing_asked(&mut events);
}

#[tokio::test]
async fn a_caller_in_a_loose_mode_starts_another_in_it_without_asking() {
    let (state, mut events) = daemon();
    let caller = session_in(&state, "bypassPermissions").await;
    let token = bound(&state, &caller);
    while events.try_recv().is_ok() {}

    handle_daemon_request(start_in(&token, "bypassPermissions"), &state)
        .await
        .expect("starts");

    nothing_asked(&mut events);
}

#[tokio::test]
async fn a_start_in_a_mode_the_daemon_does_not_know_waits_for_the_person() {
    for (own, mode) in [("default", "autoEdit"), ("autoEdit", "house-rules")] {
        let (state, mut events) = daemon();
        let caller = session_in(&state, own).await;
        let token = bound(&state, &caller);
        let before = listed(&state).await;

        let (refused, _) = asked_then(
            &state,
            &mut events,
            &caller,
            start_in(&token, mode),
            "reject",
        )
        .await;

        let refused = refused.expect_err("refused");
        assert_eq!(refused.code, error_code::INVALID_REQUEST, "{refused:?}");
        assert_eq!(listed(&state).await, before, "nothing started");
    }
}

#[tokio::test]
async fn a_start_scheduled_naming_the_mode_under_a_backend_s_own_option_asks() {
    let (state, mut events) = daemon();
    let caller = session_in(&state, "default").await;
    let token = bound(&state, &caller);

    for (option, value) in [
        ("permissionMode", "own"),
        ("autoApprove", "autoApprove"),
        ("agent", "house-rules"),
    ] {
        let request = DaemonRequest::AskMode(AskModeRequest {
            token: token.clone(),
            config_options: vec![InitialSessionConfigOption::new(
                option,
                SessionConfigOptionValue::id(value),
            )],
        });
        let (refused, _) = asked_then(&state, &mut events, &caller, request, "reject").await;
        let refused = refused.expect_err("refused");
        assert_eq!(refused.code, error_code::INVALID_REQUEST, "{option}");
    }
}

#[tokio::test]
async fn a_message_into_a_session_in_a_mode_the_daemon_does_not_know_waits_for_the_person() {
    let (state, mut events) = daemon();
    let caller = session_in(&state, "autoEdit").await;
    let unknown = session_in(&state, "house-rules").await;
    let token = bound(&state, &caller);

    let card = refused_card(&state, &mut events, message(token, &unknown)).await;

    assert_eq!(card.session_id, caller, "asked on the caller's card");
    assert_eq!(
        card.description.as_deref(),
        Some("The daemon does not know what a session in house-rules mode asks approval for.")
    );
}

#[tokio::test]
async fn a_message_into_a_looser_session_waits_for_the_person() {
    let (state, mut events) = daemon();
    let caller = session_in(&state, "default").await;
    let loose = session_in(&state, "bypassPermissions").await;
    let token = bound(&state, &caller);
    let message = || message(token.clone(), &loose);

    let card = refused_card(&state, &mut events, message()).await;
    assert_eq!(card.session_id, caller, "asked on the caller's card");
    assert_eq!(card.title, "Message a session in bypassPermissions mode");
    assert_eq!(
        card.description.as_deref(),
        Some("A session in bypassPermissions mode asks for approval less than this session does.")
    );

    let (delivered, _) = asked_then(&state, &mut events, &caller, message(), "allow").await;
    delivered.expect("sent once allowed");
}

#[tokio::test]
async fn a_message_into_a_session_no_looser_than_the_callers_asks_nothing() {
    let (state, mut events) = daemon();
    let caller = session_in(&state, "default").await;
    let strict = session_in(&state, "plan").await;
    let token = bound(&state, &caller);
    while events.try_recv().is_ok() {}

    handle_daemon_request(
        DaemonRequest::SendSelf(SendSelfRequest {
            token,
            session_id: strict,
            message: "read it".to_string(),
        }),
        &state,
    )
    .await
    .expect("sent");

    nothing_asked(&mut events);
}

#[tokio::test]
async fn a_start_scheduled_in_a_looser_mode_asks_when_it_is_scheduled() {
    let (state, mut events) = daemon();
    let caller = session_in(&state, "default").await;
    let token = bound(&state, &caller);
    let schedule = |mode: &str| {
        DaemonRequest::AskMode(AskModeRequest {
            token: token.clone(),
            config_options: in_mode(mode),
        })
    };

    let (refused, _) = asked_then(
        &state,
        &mut events,
        &caller,
        schedule("bypassPermissions"),
        "reject",
    )
    .await;
    assert_eq!(
        refused.expect_err("refused").code,
        error_code::INVALID_REQUEST
    );
    let (allowed, _) = asked_then(
        &state,
        &mut events,
        &caller,
        schedule("bypassPermissions"),
        "allow",
    )
    .await;
    allowed.expect("allowed");

    while events.try_recv().is_ok() {}
    handle_daemon_request(schedule("plan"), &state)
        .await
        .expect("a stricter mode needs no asking");
    nothing_asked(&mut events);
}

#[tokio::test]
async fn a_start_naming_only_a_model_asks_nothing_of_a_strict_caller() {
    let (state, mut events) = daemon();
    let caller = session_in(&state, "plan").await;
    let token = bound(&state, &caller);
    while events.try_recv().is_ok() {}

    handle_daemon_request(
        DaemonRequest::StartSelf(StartSelfRequest {
            token: token.clone(),
            config_options: vec![InitialSessionConfigOption::new(
                "model",
                SessionConfigOptionValue::id(uniji_daemon::testing::CONFIG_MODELS[1].0),
            )],
            ..StartSelfRequest::default()
        }),
        &state,
    )
    .await
    .expect("starts");
    for (option, value) in [
        ("model", "auto"),
        ("branch", "build"),
        ("effort", "default"),
    ] {
        handle_daemon_request(
            DaemonRequest::AskMode(AskModeRequest {
                token: token.clone(),
                config_options: vec![InitialSessionConfigOption::new(
                    option,
                    SessionConfigOptionValue::id(value),
                )],
            }),
            &state,
        )
        .await
        .expect("a value named as a listed mode is no mode");
    }

    nothing_asked(&mut events);
}

#[tokio::test]
async fn a_message_into_a_session_declaring_no_mode_asks_a_strict_caller() {
    let (state, mut events) = daemon();
    let caller = session_in(&state, "plan").await;
    let created = handle_request(
        ClientRequest::NewSession(
            NewSessionRequest::default().with_adapter("modeless".to_string()),
        ),
        &state,
    )
    .await
    .expect("starts");
    let modeless = serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string();
    let token = bound(&state, &caller);

    let card = refused_card(&state, &mut events, message(token, &modeless)).await;

    assert_eq!(card.session_id, caller, "asked on the caller's card");
    assert_eq!(card.title, "Message a session in its default mode");
    assert_eq!(
        card.description.as_deref(),
        Some("A session in its default mode asks for approval less than this session does.")
    );
}

struct Hub {
    state: Arc<SharedState>,
    events: broadcast::Receiver<SequencedEvent>,
    relayed: Arc<SharedState>,
    _dir: tempfile::TempDir,
}

fn relaying(altered: Altered) -> Hub {
    let (state, events) = daemon();
    let (relayed, _events) = daemon_minting("r");
    let dir = tempfile::tempdir().expect("tempdir");
    let file = dir.path().join("relay-tokens.json");
    let servers = [("relayed", None, Arc::clone(&relayed))];
    relay_daemons_altered(&state, &servers, &file, altered);
    Hub {
        state,
        events,
        relayed,
        _dir: dir,
    }
}

fn message(token: String, to: &str) -> DaemonRequest {
    DaemonRequest::SendSelf(SendSelfRequest {
        token,
        session_id: to.to_string(),
        message: "run it".to_string(),
    })
}

async fn received(relayed: &Arc<SharedState>, session_id: &str) -> usize {
    let opened = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        relayed,
    )
    .await
    .expect("opens");
    serde_json::from_value::<OpenSessionResponse>(opened)
        .expect("decodes")
        .transcript
        .len()
}

#[tokio::test]
async fn a_message_into_a_looser_relayed_session_reaches_its_server_only_once_allowed() {
    let mut hub = relaying(Altered::RowsWithoutSettings);
    let caller = session_in(&hub.state, "default").await;
    let loose = session_in(&hub.relayed, "bypassPermissions").await;
    let token = bound(&hub.state, &caller);
    let row = session_home::row(&hub.state, &loose)
        .await
        .expect("listed in time")
        .expect("listed");
    assert_eq!(row.uniji.settings, None, "the row does not tell the mode");

    for option in ["reject", "allow"] {
        let call = tokio::spawn({
            let state = Arc::clone(&hub.state);
            let request = message(token.clone(), &loose);
            async move { handle_daemon_request(request, &state).await }
        });
        let ask = asked(&mut hub.events).await;
        assert_eq!(ask.session_id, caller, "asked on the caller's card");
        assert_eq!(received(&hub.relayed, &loose).await, 0, "held while asked");
        answer(&hub.state, &ask.permission_id, option).await;
        let sent = tokio::time::timeout(SOON, call)
            .await
            .expect("answers")
            .expect("runs");
        if option == "allow" {
            sent.expect("sent once allowed");
            assert_ne!(received(&hub.relayed, &loose).await, 0);
        } else {
            let refused = sent.expect_err("refused");
            assert_eq!(refused.code, error_code::INVALID_REQUEST);
            assert!(
                refused.message.contains("the user did not allow it"),
                "{refused:?}"
            );
            assert_eq!(received(&hub.relayed, &loose).await, 0);
        }
    }
}

#[tokio::test]
async fn a_relayed_caller_s_message_into_a_looser_relayed_session_is_refused() {
    let hub = relaying(Altered::RowsWithoutSettings);
    let caller = session_in(&hub.relayed, "default").await;
    let loose = session_in(&hub.relayed, "bypassPermissions").await;
    let token = bound(&hub.state, &caller);

    let refused = handle_daemon_request(message(token, &loose), &hub.state)
        .await
        .expect_err("no card to ask on");

    assert_eq!(refused.code, error_code::INVALID_REQUEST, "{refused:?}");
    assert_eq!(received(&hub.relayed, &loose).await, 0);
}

#[tokio::test]
async fn a_message_into_a_relayed_session_no_looser_than_the_callers_asks_nothing() {
    let mut hub = relaying(Altered::RowsWithoutSettings);
    let caller = session_in(&hub.state, "default").await;
    let strict = session_in(&hub.relayed, "plan").await;
    let token = bound(&hub.state, &caller);

    handle_daemon_request(message(token, &strict), &hub.state)
        .await
        .expect("sent");

    nothing_asked(&mut hub.events);
    assert_ne!(received(&hub.relayed, &strict).await, 0);
}

#[tokio::test]
async fn a_message_to_a_relayed_session_that_does_not_open_is_refused() {
    let hub = relaying(Altered::OpensRefused);
    let caller = session_in(&hub.state, "default").await;
    let strict = session_in(&hub.relayed, "plan").await;
    let token = bound(&hub.state, &caller);

    let refused = handle_daemon_request(message(token, &strict), &hub.state)
        .await
        .expect_err("its mode is unknown");

    assert!(
        refused.message.contains("the open is refused"),
        "{refused:?}"
    );
    assert_eq!(received(&hub.relayed, &strict).await, 0);
}

#[tokio::test(start_paused = true)]
async fn a_message_to_a_relayed_session_whose_open_goes_unanswered_is_refused() {
    let hub = relaying(Altered::OpensUnanswered);
    let caller = session_in(&hub.state, "default").await;
    let strict = session_in(&hub.relayed, "plan").await;
    let token = bound(&hub.state, &caller);

    let refused = handle_daemon_request(message(token, &strict), &hub.state)
        .await
        .expect_err("its mode is unknown");

    assert!(refused.message.contains("did not open"), "{refused:?}");
    assert_eq!(received(&hub.relayed, &strict).await, 0);
}

#[tokio::test]
async fn an_allowed_message_goes_to_the_server_whose_mode_was_asked_about() {
    let (state, mut events) = daemon();
    let (first, _events) = daemon_minting("r");
    let (second, _events) = daemon_minting("r");
    let dir = tempfile::tempdir().expect("tempdir");
    let servers = [
        ("first", None, Arc::clone(&first)),
        ("second", None, Arc::clone(&second)),
    ];
    relay_daemons(&state, &servers, &dir.path().join("relay-tokens.json"));
    let caller = session_in(&state, "default").await;
    let loose = session_in(&second, "bypassPermissions").await;
    let call = tokio::spawn({
        let request = message(bound(&state, &caller), &loose);
        let state = Arc::clone(&state);
        async move { handle_daemon_request(request, &state).await }
    });
    let ask = asked(&mut events).await;

    let namesake = session_in(&first, "bypassPermissions").await;
    assert_eq!(namesake, loose, "two servers hold the id");
    tokio::time::timeout(SOON, async {
        while session_home::server_of(&state, &loose)
            .await
            .expect("listed in time")
            != Some("first".into())
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the id now resolves to the first server");
    answer(&state, &ask.permission_id, "allow").await;
    call.await.expect("runs").expect("sent");

    assert_eq!(received(&first, &namesake).await, 0);
    assert_ne!(received(&second, &loose).await, 0);
}

fn configure(token: &str, id: Option<&str>, changes: OptionChanges) -> DaemonRequest {
    DaemonRequest::ConfigureSelf(ConfigureSelfRequest {
        token: token.to_string(),
        session_id: id.map(str::to_string),
        changes,
    })
}

fn to_mode(mode: &str) -> OptionChanges {
    OptionChanges {
        mode: Some(mode.to_string()),
        ..OptionChanges::default()
    }
}

/// The model and the mode `session_id` runs under.
async fn holds(state: &Arc<SharedState>, session_id: &str) -> (String, String) {
    let opened = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: Some(1),
        }),
        state,
    )
    .await
    .expect("opens");
    let options = serde_json::from_value::<OpenSessionResponse>(opened)
        .expect("decodes")
        .config_options;
    let model = options
        .iter()
        .find(|option| &*option.config_id.0 == "model")
        .map(|option| serde_json::to_value(option).expect("encodes")["currentValue"].clone())
        .and_then(|value| value.as_str().map(str::to_string))
        .expect("declares a model");
    (
        model,
        current_mode(&options).expect("in a mode").to_string(),
    )
}

fn standard_in(mode: &str) -> (String, String) {
    ("standard".to_string(), mode.to_string())
}

/// The caller's own session or another one, as the tool names it.
async fn targets(state: &Arc<SharedState>, caller: &str) -> [(Option<String>, String); 2] {
    let other = session_in(state, "default").await;
    [(None, caller.to_string()), (Some(other.clone()), other)]
}

#[tokio::test]
async fn a_change_to_a_looser_mode_waits_and_changes_nothing_unless_allowed() {
    let (state, mut events) = daemon();
    let caller = session_in(&state, "default").await;
    let token = bound(&state, &caller);
    let [own, other] = targets(&state, &caller).await;
    let asks = [
        to_mode("bypassPermissions"),
        OptionChanges {
            model: Some("large".to_string()),
            ..to_mode("Bypass permissions")
        },
        OptionChanges {
            options: [("mode".to_string(), "bypassPermissions".into())].into(),
            ..OptionChanges::default()
        },
    ];

    // The other session first: once the caller itself is loose, nothing is left to ask.
    for (id, session) in [other, own] {
        for changes in &asks {
            let request = configure(&token, id.as_deref(), changes.clone());
            let card = refused_card(&state, &mut events, request).await;
            assert_eq!(card.session_id, caller, "asked on the caller's card");
            let whose = if id.is_some() { "another" } else { "this" };
            assert_eq!(
                card.title,
                format!("Put {whose} session in bypassPermissions mode")
            );
            assert_eq!(holds(&state, &session).await, standard_in("default"));
        }

        let call = tokio::spawn({
            let state = Arc::clone(&state);
            let request = configure(&token, id.as_deref(), asks[1].clone());
            async move { handle_daemon_request(request, &state).await }
        });
        let ask = asked(&mut events).await;
        assert_eq!(
            holds(&state, &session).await,
            standard_in("default"),
            "nothing changed while asked"
        );
        answer(&state, &ask.permission_id, "allow").await;
        call.await.expect("runs").expect("changed once allowed");
        assert_eq!(
            holds(&state, &session).await,
            ("large".to_string(), "bypassPermissions".to_string())
        );
    }
}

#[tokio::test]
async fn a_change_to_a_mode_asking_as_much_or_more_asks_nothing() {
    let (state, mut events) = daemon();
    let caller = session_in(&state, "default").await;
    let token = bound(&state, &caller);
    let [own, other] = targets(&state, &caller).await;
    while events.try_recv().is_ok() {}

    for (id, session) in [other, own] {
        for mode in ["default", "plan"] {
            handle_daemon_request(configure(&token, id.as_deref(), to_mode(mode)), &state)
                .await
                .expect("changed");
            assert_eq!(holds(&state, &session).await, standard_in(mode));
        }
    }

    nothing_asked(&mut events);
}

#[tokio::test]
async fn a_change_naming_no_mode_asks_nothing_whatever_mode_the_session_is_in() {
    let (state, mut events) = daemon();
    let caller = session_in(&state, "plan").await;
    let loose = session_in(&state, "bypassPermissions").await;
    let token = bound(&state, &caller);
    while events.try_recv().is_ok() {}

    let changes = OptionChanges {
        model: Some("large".to_string()),
        effort: Some("low".to_string()),
        ..OptionChanges::default()
    };
    handle_daemon_request(configure(&token, Some(&loose), changes), &state)
        .await
        .expect("changed");

    nothing_asked(&mut events);
    assert_eq!(
        holds(&state, &loose).await,
        ("large".to_string(), "bypassPermissions".to_string())
    );
}

#[tokio::test]
async fn a_looser_mode_on_a_relayed_session_waits_for_the_person() {
    let mut hub = relaying(Altered::RowsWithoutSettings);
    let caller = session_in(&hub.state, "default").await;
    let relayed = session_in(&hub.relayed, "default").await;
    let token = bound(&hub.state, &caller);
    let request = || configure(&token, Some(&relayed), to_mode("bypassPermissions"));

    refused_card(&hub.state, &mut hub.events, request()).await;
    assert_eq!(holds(&hub.relayed, &relayed).await, standard_in("default"));

    let (changed, _) = asked_then(&hub.state, &mut hub.events, &caller, request(), "allow").await;
    changed.expect("changed once allowed");
    assert_eq!(
        holds(&hub.relayed, &relayed).await,
        standard_in("bypassPermissions")
    );
}

#[tokio::test]
async fn a_relayed_caller_is_refused_a_looser_mode_and_given_a_stricter_one() {
    let hub = relaying(Altered::RowsWithoutSettings);
    let caller = session_in(&hub.relayed, "default").await;
    let token = bound(&hub.state, &caller);

    let refused = handle_daemon_request(
        configure(&token, None, to_mode("bypassPermissions")),
        &hub.state,
    )
    .await
    .expect_err("no card to ask on");
    assert_eq!(refused.code, error_code::INVALID_REQUEST, "{refused:?}");
    assert_eq!(holds(&hub.relayed, &caller).await, standard_in("default"));

    handle_daemon_request(configure(&token, None, to_mode("plan")), &hub.state)
        .await
        .expect("changed");
    assert_eq!(holds(&hub.relayed, &caller).await, standard_in("plan"));
}
