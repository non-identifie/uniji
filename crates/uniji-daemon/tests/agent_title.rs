//! Which of a session's titles its agent is told, and what the agent's own answer changes.

use std::sync::Arc;

use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::state::{LabelOrigin, SharedState};
use uniji_daemon::testing::{
    ForkLog, LoadLog, TitleLog, cut_reader_packages, forking_stub_runner, harness,
    titled_stub_runner,
};
use uniji_protocol::daemon::{DaemonRequest, ForkSelfRequest};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ForkSessionResponse, RewindMode, SessionState, SetSessionTitleRequest, generated_title,
};

use crate::calls::{
    acp_session_id, any_row, bound, close, new_session, prompt, settled, transcript, until,
};
use crate::rewind::rewind;

fn daemon(titles: &TitleLog) -> Arc<SharedState> {
    daemon_loading(titles, LoadLog::new())
}

fn daemon_loading(titles: &TitleLog, loads: LoadLog) -> Arc<SharedState> {
    let runner = titled_stub_runner("acp", loads, titles.clone());
    harness(vec![("stub".to_string(), runner)]).0
}

async fn set(state: &Arc<SharedState>, request: SetSessionTitleRequest) {
    handle_request(ClientRequest::SetTitle(request), state)
        .await
        .expect("the title is taken");
}

async fn rename(state: &Arc<SharedState>, session: &str, title: &str) {
    set(
        state,
        SetSessionTitleRequest::new(session.to_string(), title),
    )
    .await;
}

async fn generate(state: &Arc<SharedState>, session: &str, title: &str) {
    let request = SetSessionTitleRequest::new(session.to_string(), title);
    set(state, generated_title(request)).await;
}

/// Runs a whole turn, which reads every update the agent sent before it.
async fn turn(state: &Arc<SharedState>, session: &str) {
    prompt(state, session, "go on").await;
    settled(state, session).await;
}

async fn told(titles: &TitleLog, expected: &[&str]) {
    until("the titles to arrive", async || {
        titles.sent().len() >= expected.len()
    })
    .await;
    let sent: Vec<String> = titles.sent().into_iter().map(|(_, title)| title).collect();
    assert_eq!(sent, expected);
}

async fn title(state: &Arc<SharedState>, session: &str) -> (String, LabelOrigin) {
    let sessions = state.sessions.lock().await;
    (
        sessions[session].label.clone(),
        sessions[session].label_origin,
    )
}

#[tokio::test]
async fn a_persons_and_a_generated_title_are_sent_in_the_order_they_were_set() {
    let titles = TitleLog::advertised();
    let state = daemon(&titles);
    let session = new_session(&state).await;

    generate(&state, &session, "Guessed").await;
    rename(&state, &session, "Mine").await;
    rename(&state, &session, "Mine again").await;

    told(&titles, &["Guessed", "Mine", "Mine again"]).await;
    let agents = acp_session_id(&state, &session).await;
    assert!(titles.sent().iter().all(|(id, _)| *id == agents));
}

#[tokio::test]
async fn the_agents_echo_changes_neither_the_title_nor_who_chose_it() {
    let titles = TitleLog::advertised();
    let state = daemon(&titles);
    let session = new_session(&state).await;

    generate(&state, &session, "Guessed").await;
    told(&titles, &["Guessed"]).await;
    turn(&state, &session).await;
    assert_eq!(
        title(&state, &session).await,
        ("Guessed".to_string(), LabelOrigin::Generated)
    );

    rename(&state, &session, "Mine").await;
    told(&titles, &["Guessed", "Mine"]).await;
    turn(&state, &session).await;
    assert_eq!(
        title(&state, &session).await,
        ("Mine".to_string(), LabelOrigin::Renamed)
    );
    told(&titles, &["Guessed", "Mine"]).await;
}

#[tokio::test]
async fn a_prompt_line_and_an_agents_title_are_not_sent() {
    let titles = TitleLog::advertised();
    let state = daemon(&titles);
    let session = new_session(&state).await;

    turn(&state, &session).await;
    assert_eq!(title(&state, &session).await.1, LabelOrigin::Prompt);
    close(&state, &session).await;
    turn(&state, &session).await;

    state
        .sessions
        .lock()
        .await
        .get_mut(&session)
        .expect("held")
        .label_origin = LabelOrigin::Titled;
    close(&state, &session).await;
    turn(&state, &session).await;

    told(&titles, &[]).await;
}

#[tokio::test]
async fn an_asleep_session_is_sent_its_title_on_the_next_bind() {
    let titles = TitleLog::advertised();
    let loads = LoadLog::new();
    let state = daemon_loading(&titles, loads.clone());
    let session = new_session(&state).await;
    turn(&state, &session).await;
    let agents = acp_session_id(&state, &session).await;
    close(&state, &session).await;

    rename(&state, &session, "Mine").await;
    assert_eq!(
        any_row(&state, &session).await.uniji.state,
        Some(SessionState::Asleep)
    );
    assert!(loads.ids().is_empty(), "nothing was bound to send it");
    told(&titles, &[]).await;

    turn(&state, &session).await;
    told(&titles, &["Mine"]).await;
    assert_eq!(titles.sent()[0].0, agents);
}

#[tokio::test]
async fn a_fresh_agent_session_after_a_refused_load_is_sent_the_title() {
    let titles = TitleLog::advertised();
    let loads = LoadLog::new();
    let state = daemon_loading(&titles, loads.clone());
    let session = new_session(&state).await;
    let first = acp_session_id(&state, &session).await;
    close(&state, &session).await;
    rename(&state, &session, "Mine").await;
    loads.forget(&first);

    turn(&state, &session).await;

    told(&titles, &["Mine"]).await;
    let fresh = acp_session_id(&state, &session).await;
    assert_ne!(fresh, first);
    assert_eq!(titles.sent()[0].0, fresh);
}

#[tokio::test]
async fn an_adapter_without_the_method_is_sent_nothing() {
    let titles = TitleLog::unadvertised();
    let state = daemon(&titles);
    let session = new_session(&state).await;

    rename(&state, &session, "Mine").await;
    turn(&state, &session).await;
    close(&state, &session).await;
    turn(&state, &session).await;

    told(&titles, &[]).await;
    assert_eq!(any_row(&state, &session).await.uniji.last_error, None);
}

#[tokio::test]
async fn an_agents_refusal_leaves_the_title_and_the_session_as_they_are() {
    let titles = TitleLog::refusing();
    let state = daemon(&titles);
    let session = new_session(&state).await;

    rename(&state, &session, "Mine").await;
    told(&titles, &["Mine"]).await;
    turn(&state, &session).await;

    let row = any_row(&state, &session).await;
    assert_eq!((row.title.as_str(), row.uniji.last_error), ("Mine", None));
}

#[tokio::test]
async fn a_fork_started_with_a_title_and_a_rewound_session_are_sent_theirs() {
    let titles = TitleLog::advertised();
    let runner = forking_stub_runner(
        "acp",
        cut_reader_packages()[0].clone(),
        ForkLog::with_titles(titles.clone()),
    );
    let (state, _events) = harness(vec![("agent".to_string(), runner)]);
    let session = new_session(&state).await;
    turn(&state, &session).await;

    let request = ForkSelfRequest {
        token: bound(&state, &session),
        title: Some("Try the other parser".to_string()),
    };
    let forked = handle_daemon_request(DaemonRequest::ForkSelf(request), &state)
        .await
        .expect("forks");
    let fork = serde_json::from_value::<ForkSessionResponse>(forked)
        .expect("decodes")
        .session_id
        .to_string();
    told(&titles, &["Try the other parser"]).await;
    assert_eq!(titles.sent()[0].0, acp_session_id(&state, &fork).await);

    rename(&state, &session, "Mine").await;
    told(&titles, &["Try the other parser", "Mine"]).await;
    let first = transcript(&state, &session)
        .await
        .iter()
        .find_map(|entry| match &entry.body {
            uniji_protocol::entry::EntryBody::UserMessage(message) => {
                Some(message.message_id.to_string())
            }
            _ => None,
        })
        .expect("a prompt");
    rewind(&state, &session, &first, RewindMode::Conversation)
        .await
        .expect("rewinds");
    told(&titles, &["Try the other parser", "Mine", "Mine"]).await;
    assert_eq!(
        titles.sent()[2].0,
        acp_session_id(&state, &session).await,
        "the session the rewind opened"
    );
}
