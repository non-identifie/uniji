//! The fixture daemon's fork: the shipped daemon forks only through an adapter
//! that serves `session/fork`, but the client tests need one on any adapter, so
//! the `testing` feature arms one on the state. Driven in-process against the
//! plain stub agent.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::lifecycle::Lifecycle;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{said, stub_runner};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::{
    RpcError, error_code,
    prompt::{ContentBlock, PromptRequest, PromptRequestExt, upload_uri},
    request::ClientRequest,
    session::{
        ForkHistory, ForkSessionRequest, ForkSessionResponse, ListSessionsRequest,
        ListSessionsResponse, NewSessionRequest, NewSessionResponse, OpenSessionRequest,
        OpenSessionResponse, SessionId, SessionInfo,
    },
};

const SOON: Duration = Duration::from_secs(5);

fn daemon() -> (Arc<SharedState>, Receiver<SequencedEvent>) {
    uniji_daemon::testing::harness(vec![(
        "stub".to_string(),
        stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
    )])
}

async fn new_session(state: &Arc<SharedState>) -> SessionId {
    let result = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default().with_adapter("stub".to_string())),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn opened(state: &Arc<SharedState>, session_id: &str) -> OpenSessionResponse {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("the session is in the session list");
    serde_json::from_value(result).expect("decodes")
}

async fn listed(state: &Arc<SharedState>) -> Vec<SessionInfo> {
    let result = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        state,
    )
    .await
    .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(result)
        .expect("decodes")
        .sessions
}

async fn summary(state: &Arc<SharedState>, session_id: &str) -> Option<SessionInfo> {
    listed(state)
        .await
        .into_iter()
        .find(|session| session.id == session_id)
}

async fn settled(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        loop {
            let running = state
                .sessions
                .lock()
                .await
                .get(session_id)
                .and_then(|entry| entry.turn.as_ref())
                .is_some_and(TurnControl::is_running);
            if !running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn ends");
}

async fn prompt_message_ids_after_two_turns(
    state: &Arc<SharedState>,
    session_id: &str,
) -> Vec<String> {
    for text in ["one", "two"] {
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                session_id.to_string(),
                text.to_string(),
            )),
            state,
        )
        .await
        .expect("the prompt is accepted");
        settled(state, session_id).await;
    }
    opened(state, session_id)
        .await
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(m) => Some(m.message_id.to_string()),
            _ => None,
        })
        .collect()
}

async fn prompts(state: &Arc<SharedState>, session_id: &str) -> Vec<String> {
    opened(state, session_id)
        .await
        .transcript
        .iter()
        .filter_map(|entry| match said(entry) {
            Some(("user_message", text)) => Some(text),
            _ => None,
        })
        .collect()
}

async fn fork(
    state: &Arc<SharedState>,
    session_id: &str,
    message_id: Option<&str>,
) -> Result<SessionId, RpcError> {
    fork_with(state, {
        let fork = ForkSessionRequest::new(session_id.to_string());
        match message_id {
            Some(id) => fork.with_message_id(id),
            None => fork,
        }
    })
    .await
}

async fn fork_with(
    state: &Arc<SharedState>,
    params: ForkSessionRequest,
) -> Result<SessionId, RpcError> {
    let result = handle_request(ClientRequest::Fork(params), state).await?;
    Ok(serde_json::from_value::<ForkSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string())
}

fn created(hooks: &mut tokio::sync::broadcast::Receiver<Lifecycle>, session_id: &str) -> bool {
    while let Ok(hook) = hooks.try_recv() {
        if matches!(&hook, Lifecycle::SessionStarted(started) if started.envelope.session_id.as_deref() == Some(session_id))
        {
            return true;
        }
    }
    false
}

#[tokio::test]
async fn a_fixture_fork_is_a_new_session_holding_what_came_before_its_prompt() {
    let (state, _events) = daemon();
    state.fixtures.fork.serve();
    let source = new_session(&state).await;
    let ids = prompt_message_ids_after_two_turns(&state, &source).await;
    let before = summary(&state, &source).await.expect("listed");
    let mut hooks = state.lifecycle_tx.subscribe();

    let forked = fork(&state, &source, Some(&ids[1])).await.expect("forks");

    assert_ne!(forked, source);
    assert!(created(&mut hooks, &forked), "session.start for the fork");
    assert!(
        summary(&state, &forked).await.is_some(),
        "the fork is listed"
    );
    assert_eq!(prompts(&state, &forked).await, ["one"]);
    assert_eq!(prompts(&state, &source).await, ["one", "two"]);
    assert_eq!(summary(&state, &source).await, Some(before));
}

#[tokio::test]
async fn a_fixture_fork_naming_no_prompt_holds_the_whole_session() {
    let (state, _events) = daemon();
    state.fixtures.fork.serve();
    let source = new_session(&state).await;
    prompt_message_ids_after_two_turns(&state, &source).await;

    let forked = fork(&state, &source, None).await.expect("forks");

    assert_eq!(prompts(&state, &forked).await, ["one", "two"]);
}

#[tokio::test]
async fn a_fixture_fork_from_an_unknown_prompt_is_refused() {
    let (state, _events) = daemon();
    state.fixtures.fork.serve();
    let source = new_session(&state).await;
    let count = listed(&state).await.len();

    let error = fork(&state, &source, Some("no-such-prompt"))
        .await
        .expect_err("no such prompt");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(listed(&state).await.len(), count, "no session was made");
}

#[tokio::test]
async fn the_armed_fixture_grants_a_verbatim_fork_to_a_bound_session() {
    let (state, _events) = daemon();
    let source = new_session(&state).await;
    let history = || async {
        summary(&state, &source)
            .await
            .and_then(|session| session.uniji.capabilities.fork)
            .map(|fork| fork.history)
    };

    assert_eq!(history().await, None, "unarmed, the daemon grants none");
    state.fixtures.fork.serve();
    assert_eq!(history().await, Some(vec![ForkHistory::Verbatim]));
}

#[tokio::test]
async fn an_unarmed_daemon_refuses_fork() {
    let (state, _events) = daemon();
    let source = new_session(&state).await;
    let count = listed(&state).await.len();

    let error = fork(&state, &source, None)
        .await
        .expect_err("the plain stub serves no session/fork");

    assert!(error.is_fork_unsupported(), "{error:?}");
    assert_eq!(listed(&state).await.len(), count, "no session was made");
}

#[tokio::test]
async fn a_fixture_fork_whose_prompt_cannot_be_served_makes_no_session() {
    let (state, _events) = daemon();
    state.fixtures.fork.serve();
    let source = new_session(&state).await;
    let count = listed(&state).await.len();
    let mut hooks = state.lifecycle_tx.subscribe();
    let uploaded = serde_json::from_value::<ContentBlock>(serde_json::json!({
        "type": "resource_link",
        "name": "shot.webp",
        "uri": upload_uri("u1"),
    }))
    .expect("a resource link");

    let error = fork_with(
        &state,
        ForkSessionRequest::new(source.clone()).with_prompt(vec![uploaded]),
    )
    .await
    .expect_err("the daemon never minted u1");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(listed(&state).await.len(), count, "no session was made");
    assert!(hooks.try_recv().is_err(), "nothing was announced");
}

#[tokio::test]
async fn a_fixture_fork_armed_to_refuse_refuses_once_and_counts_each_request() {
    let (state, _events) = daemon();
    state
        .fixtures
        .fork
        .grant(vec![ForkHistory::Verbatim, ForkHistory::Summary]);
    let source = new_session(&state).await;
    let count = listed(&state).await.len();
    assert_eq!(
        summary(&state, &source)
            .await
            .and_then(|session| session.uniji.capabilities.fork)
            .map(|fork| fork.history),
        Some(vec![ForkHistory::Verbatim, ForkHistory::Summary])
    );

    state.fixtures.fork.refuse_next();
    let error = fork(&state, &source, None)
        .await
        .expect_err("armed to refuse");
    assert!(error.is_fork_unsupported(), "{error:?}");
    assert_eq!(listed(&state).await.len(), count, "no session was made");

    fork(&state, &source, None)
        .await
        .expect("only the next one");
    assert_eq!(state.fixtures.fork.received(), 2);
}

#[tokio::test]
async fn a_fork_starts_with_the_values_asked_and_answers_its_options() {
    let (state, _events) = uniji_daemon::testing::harness(vec![(
        "stub".to_string(),
        uniji_daemon::testing::config_options_stub_runner("stub"),
    )]);
    state.fixtures.fork.serve();
    let source = new_session(&state).await;
    let model = |options: &[uniji_protocol::session_options::SessionConfigOption]| {
        options.iter().find_map(|option| match &option.kind {
            uniji_protocol::session_options::SessionConfigKind::Select(select)
                if option.config_id.0.as_ref() == "model" =>
            {
                Some(select.current_value.clone())
            }
            _ => None,
        })
    };
    let was = model(&opened(&state, &source).await.config_options).expect("a model");
    let other = uniji_daemon::testing::CONFIG_MODELS
        .iter()
        .map(|(id, _)| *id)
        .find(|id| *id != was.0.as_ref())
        .expect("another model");

    let result = handle_request(
        ClientRequest::Fork(ForkSessionRequest {
            config_options: vec![
                uniji_protocol::session_options::InitialSessionConfigOption::new(
                    "model",
                    uniji_protocol::session_options::SessionConfigOptionValue::id(other),
                ),
                uniji_protocol::session_options::InitialSessionConfigOption::new(
                    "unheard-of",
                    uniji_protocol::session_options::SessionConfigOptionValue::id("x"),
                ),
            ],
            ..ForkSessionRequest::new(source.clone())
        }),
        &state,
    )
    .await
    .expect("a value the agent does not take refuses no fork");
    let forked: ForkSessionResponse = serde_json::from_value(result).expect("decodes");

    assert_eq!(
        model(&forked.config_options).map(|value| value.to_string()),
        Some(other.to_string())
    );
    assert_eq!(
        model(&opened(&state, &source).await.config_options),
        Some(was),
        "the source keeps its own"
    );
}
