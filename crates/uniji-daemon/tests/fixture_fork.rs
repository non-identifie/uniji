//! The fixture daemon's fork: the shipped daemon forks only through an adapter
//! that serves `session/fork`, but the client tests need one on any adapter, so
//! the `testing` feature arms one on the state. Driven in-process against the
//! plain stub agent.

use crate::calls::{listed, new_session_on, open_session, prompted, user_messages};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::lifecycle::Lifecycle;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::stub_runner;
use uniji_protocol::{
    RpcError, error_code,
    prompt::{ContentBlock, upload_uri},
    request::ClientRequest,
    session::{
        ForkHistory, ForkSessionRequest, ForkSessionResponse, SessionId, SessionInfo,
        SideChatRequest,
    },
};

fn daemon() -> (Arc<SharedState>, Receiver<SequencedEvent>) {
    uniji_daemon::testing::harness(vec![(
        "stub".to_string(),
        stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
    )])
}

async fn summary(state: &Arc<SharedState>, session_id: &str) -> Option<SessionInfo> {
    listed(state)
        .await
        .into_iter()
        .find(|session| session.id == session_id)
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
    let source = new_session_on(&state, "stub").await;
    let ids = prompted(&state, &source, &["one", "two"]).await;
    let before = summary(&state, &source).await.expect("listed");
    let mut hooks = state.lifecycle_tx.subscribe();

    let forked = fork(&state, &source, Some(&ids[1])).await.expect("forks");

    assert_ne!(forked, source);
    assert!(created(&mut hooks, &forked), "session.start for the fork");
    assert!(
        summary(&state, &forked).await.is_some(),
        "the fork is listed"
    );
    assert_eq!(user_messages(&state, &forked).await, ["one"]);
    assert_eq!(user_messages(&state, &source).await, ["one", "two"]);
    assert_eq!(summary(&state, &source).await, Some(before));
}

#[tokio::test]
async fn a_fixture_fork_naming_no_prompt_holds_the_whole_session() {
    let (state, _events) = daemon();
    state.fixtures.fork.serve();
    let source = new_session_on(&state, "stub").await;
    prompted(&state, &source, &["one", "two"]).await;

    let forked = fork(&state, &source, None).await.expect("forks");

    assert_eq!(user_messages(&state, &forked).await, ["one", "two"]);
}

#[tokio::test]
async fn a_fixture_fork_from_an_unknown_prompt_is_refused() {
    let (state, _events) = daemon();
    state.fixtures.fork.serve();
    let source = new_session_on(&state, "stub").await;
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
    let source = new_session_on(&state, "stub").await;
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
    let source = new_session_on(&state, "stub").await;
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
    let source = new_session_on(&state, "stub").await;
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
    let source = new_session_on(&state, "stub").await;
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
    let source = new_session_on(&state, "stub").await;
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
    let was = model(&open_session(&state, &source).await.config_options).expect("a model");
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
        model(&open_session(&state, &source).await.config_options),
        Some(was),
        "the source keeps its own"
    );
}

#[tokio::test]
async fn a_fixture_side_chat_opens_empty_and_offers_none_of_its_own() {
    let (state, _events) = daemon();
    state.fixtures.fork.serve();
    let source = new_session_on(&state, "stub").await;
    let ids = prompted(&state, &source, &["one", "two"]).await;
    let offers = |session: &SessionInfo| {
        session
            .uniji
            .capabilities
            .fork
            .as_ref()
            .is_some_and(|fork| fork.side_chat)
    };
    assert!(!offers(&summary(&state, &source).await.expect("listed")));
    state.fixtures.fork.grant_side_chats();
    assert!(offers(&summary(&state, &source).await.expect("listed")));

    let asked = fork_with(
        &state,
        ForkSessionRequest::new(source.clone())
            .with_side_chat(SideChatRequest {
                message_id: Some(ids[0].clone()),
                selection: None,
            })
            .with_prompt(vec![ContentBlock::from("why?".to_string())]),
    )
    .await
    .expect("forks");

    assert_eq!(user_messages(&state, &asked).await, ["why?"]);
    let side_chat = summary(&state, &asked).await.expect("listed");
    assert!(side_chat.uniji.side_chat.is_some());
    assert_eq!(side_chat.uniji.parent.as_deref(), Some(source.as_str()));
    assert!(!offers(&side_chat));
}
