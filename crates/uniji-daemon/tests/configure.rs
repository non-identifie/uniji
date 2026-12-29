//! `_sh.uniji/self/configure`: a session's tools changing a session's options.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_daemon::config::SessionConfig;
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{
    Altered, ConfigOptionsStub, Gate, harness, relay_daemons_altered, session_options_stub_runner,
};
use uniji_protocol::RpcError;
use uniji_protocol::daemon::{ConfigureSelfRequest, DaemonRequest, OptionChanges};
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt as _};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ArchiveSessionRequest, CloseSessionRequest, ListSessionsRequest, ListSessionsResponse,
    NewSessionRequest, NewSessionResponse, OpenSessionRequest, SessionId,
};

fn daemon(stub: ConfigOptionsStub) -> Arc<SharedState> {
    harness(vec![(
        "stub".to_string(),
        session_options_stub_runner("c", stub),
    )])
    .0
}

async fn session(state: &Arc<SharedState>) -> SessionId {
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("starts");
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

fn bound(state: &Arc<SharedState>, session_id: &str) -> String {
    let tokens = state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    tokens.bind(&token, session_id.to_string());
    token
}

async fn configure(
    state: &Arc<SharedState>,
    token: &str,
    id: Option<&str>,
    changes: Value,
) -> Result<Value, RpcError> {
    let changes: OptionChanges = serde_json::from_value(changes).expect("decodes");
    let request = DaemonRequest::ConfigureSelf(ConfigureSelfRequest {
        token: token.to_string(),
        session_id: id.map(str::to_string),
        changes,
    });
    handle_daemon_request(request, state).await
}

fn value_in(answer: &Value, id: &str) -> Value {
    answer["configOptions"]
        .as_array()
        .expect("the options")
        .iter()
        .find(|option| option["configId"] == id || option["id"] == id)
        .unwrap_or_else(|| panic!("no {id} in {answer}"))["currentValue"]
        .clone()
}

async fn held(state: &Arc<SharedState>, session_id: &str, option: &str) -> Value {
    let opened = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: Some(1),
        }),
        state,
    )
    .await
    .expect("opens");
    value_in(&opened, option)
}

async fn turn_runs(state: &Arc<SharedState>, session_id: &str) -> bool {
    state.sessions.lock().await[session_id]
        .turn
        .as_ref()
        .is_some_and(TurnControl::is_running)
}

#[tokio::test]
async fn a_change_takes_effect_while_the_callers_own_turn_runs() {
    let gate = Gate::closed();
    let state = daemon(ConfigOptionsStub::new().holding_turns(gate.clone()));
    let caller = session(&state).await;
    let token = bound(&state, &caller);
    let turn = tokio::spawn({
        let state = Arc::clone(&state);
        let prompt = PromptRequest::text(caller.clone(), "work");
        async move { handle_request(ClientRequest::Prompt(prompt), &state).await }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !turn_runs(&state, &caller).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a turn runs");

    let answer = configure(
        &state,
        &token,
        None,
        json!({"model": "Large", "effort": "low", "options": {"fast": true}}),
    )
    .await
    .expect("changed mid-turn");

    assert_eq!(value_in(&answer, "model"), "large");
    assert_eq!(value_in(&answer, "effort"), "low");
    assert_eq!(value_in(&answer, "fast"), true);
    assert_eq!(held(&state, &caller, "model").await, "large");
    assert!(turn_runs(&state, &caller).await, "not cut short");
    gate.open();
    turn.await.expect("runs").expect("the turn ends");
}

#[tokio::test]
async fn what_the_agent_does_not_offer_is_refused_and_nothing_is_changed() {
    let state = daemon(ConfigOptionsStub::new());
    let caller = session(&state).await;
    let other = session(&state).await;
    let token = bound(&state, &caller);

    for (changes, said) in [
        (
            json!({"model": "huge"}),
            "model: the agent offers no huge, only standard",
        ),
        (
            json!({"effort": "low", "options": {"ultra": true}}),
            "ultra: the session has no such option, only model, effort, fast, style",
        ),
        (
            json!({"effort": "low", "options": {"style": "florid"}}),
            "style: the agent offers no florid, only concise",
        ),
        (
            json!({"effort": "low", "options": {"fast": "on"}}),
            "fast: it is true or false",
        ),
        (json!({}), "name an option to change"),
    ] {
        let refused = configure(&state, &token, Some(&other), changes)
            .await
            .expect_err("refused");
        assert!(refused.message.contains(said), "{refused:?}");
        assert_eq!(held(&state, &other, "effort").await, "high");
    }
}

#[tokio::test]
async fn a_value_the_new_model_does_not_offer_says_the_model_changed() {
    let state = daemon(ConfigOptionsStub::new());
    let caller = session(&state).await;
    let token = bound(&state, &caller);

    let refused = configure(
        &state,
        &token,
        None,
        json!({"model": "lite", "effort": "max"}),
    )
    .await
    .expect_err("refused");

    assert!(refused.message.contains("only low, medium"), "{refused:?}");
    assert!(
        refused.message.ends_with("(already changed: model)"),
        "{refused:?}"
    );
    assert_eq!(held(&state, &caller, "model").await, "lite");
}

#[tokio::test]
async fn a_session_whose_agent_is_not_running_is_started_and_an_archived_one_brought_back() {
    let state = daemon(ConfigOptionsStub::new());
    let caller = session(&state).await;
    let token = bound(&state, &caller);

    for put_away in [
        (|id| ClientRequest::Close(CloseSessionRequest::new(id))) as fn(SessionId) -> ClientRequest,
        |id| ClientRequest::Archive(ArchiveSessionRequest::new(id)),
    ] {
        let other = session(&state).await;
        handle_request(put_away(other.clone()), &state)
            .await
            .expect("put away");

        configure(&state, &token, Some(&other), json!({"model": "large"}))
            .await
            .expect("changed");

        assert_eq!(held(&state, &other, "model").await, "large");
        let list = handle_request(
            ClientRequest::ListSessions(ListSessionsRequest::default()),
            &state,
        )
        .await
        .expect("lists");
        let listed = serde_json::from_value::<ListSessionsResponse>(list).expect("decodes");
        assert!(
            listed
                .sessions
                .iter()
                .any(|row| row.id == other && row.status().is_bound()),
            "listed, its agent running"
        );
    }
}

#[tokio::test]
async fn a_value_only_the_agent_started_for_it_offers_is_taken() {
    let state = daemon(ConfigOptionsStub::new());
    let caller = session(&state).await;
    let other = session(&state).await;
    let token = bound(&state, &caller);
    handle_request(
        ClientRequest::Close(CloseSessionRequest::new(other.clone())),
        &state,
    )
    .await
    .expect("closed");
    {
        let mut sessions = state.sessions.lock().await;
        sessions.get_mut(&other).expect("held").config = SessionConfig::default();
    }

    configure(&state, &token, Some(&other), json!({"model": "large"}))
        .await
        .expect("changed");

    assert_eq!(held(&state, &other, "model").await, "large");
}

#[tokio::test]
async fn a_value_a_person_has_to_confirm_is_refused_saying_so() {
    let hub = daemon(ConfigOptionsStub::new());
    let relayed = daemon(ConfigOptionsStub::new());
    let dir = tempfile::tempdir().expect("tempdir");
    relay_daemons_altered(
        &hub,
        &[("relayed", None, Arc::clone(&relayed))],
        &dir.path().join("relay-tokens.json"),
        Altered::SetsUnconfirmed,
    );
    let token = bound(&hub, &session(&hub).await);
    // Both daemons mint the same first id, so the relayed one's second is asked for.
    session(&relayed).await;
    let held_there = session(&relayed).await;

    let refused = configure(&hub, &token, Some(&held_there), json!({"model": "large"}))
        .await
        .expect_err("held");

    assert_eq!(refused.message, "model: it costs more");
    let data = refused.data.expect("carries why");
    assert_eq!(data["reason"], "optionRefused");
    assert_eq!(data["confirm"], "yes");
    assert_eq!(held(&relayed, &held_there, "model").await, "standard");
}
