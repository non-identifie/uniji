//! A client naming the session a prompt or a steered message is sent from: the
//! message is recorded as a `session_message` naming that sender, live and restored.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use crate::calls::{new_session_on, prompt, turn_running};
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    Gate, PromptLog, SteerAnswer, SteerLog, boot_restored, harness_at, steering_stub_runner,
    stub_runner,
};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::error_code;
use uniji_protocol::prompt::PromptRequestExt as _;
use uniji_protocol::prompt::{PromptRequest, name_sender};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{OpenSessionRequest, OpenSessionResponse, SetSessionTitleRequest};

const SOON: Duration = Duration::from_secs(5);

fn daemon(gate: Option<&Gate>) -> Arc<SharedState> {
    let (state, _events) = uniji_daemon::testing::harness(vec![
        (
            "steering".to_string(),
            steering_stub_runner(
                "acp",
                gate.cloned(),
                SteerLog::answering(SteerAnswer::Injected),
                PromptLog::new(),
            ),
        ),
        ("plain".to_string(), plain()),
    ]);
    state
}

fn plain() -> AdapterRunner {
    stub_runner(
        "plain",
        None,
        TraceLog::new(),
        Arc::new(AtomicUsize::new(0)),
    )
}

async fn titled(state: &Arc<SharedState>, adapter: &str, title: &str) -> String {
    let session_id = new_session_on(state, adapter).await;
    handle_request(
        ClientRequest::SetTitle(SetSessionTitleRequest::new(
            session_id.clone(),
            title.to_string(),
        )),
        state,
    )
    .await
    .expect("titled");
    session_id
}

/// Each prompt's sending session, `None` for a person's.
async fn senders(state: &Arc<SharedState>, session_id: &str) -> Vec<Option<String>> {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("opens");
    serde_json::from_value::<OpenSessionResponse>(result)
        .expect("decodes")
        .transcript
        .into_iter()
        .filter_map(|entry| match entry.body {
            EntryBody::UserMessage(_) => Some(None),
            EntryBody::SessionMessage(message) => {
                Some(message.sender_session_id.value().map(ToString::to_string))
            }
            _ => None,
        })
        .collect()
}

async fn recorded(state: &Arc<SharedState>, session_id: &str) -> Vec<Option<String>> {
    tokio::time::timeout(SOON, async {
        loop {
            let found = senders(state, session_id).await;
            if !found.is_empty() {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the prompt is recorded")
}

fn prompt_from(session_id: &str, sender: &str) -> PromptRequest {
    let mut prompt = PromptRequest::text(session_id.to_string(), "hello".to_string());
    name_sender(&mut prompt.meta, sender.to_string());
    prompt
}

#[tokio::test]
async fn a_session_message_restores_naming_its_sender() {
    let dir = tempfile::tempdir().expect("a temp sessions dir");
    let (state, _events) = harness_at(dir.path().to_path_buf(), vec![("plain".into(), plain())]);
    let parent = titled(&state, "plain", "Coordinator").await;
    let worker = new_session_on(&state, "plain").await;
    handle_request(ClientRequest::Prompt(prompt_from(&worker, &parent)), &state)
        .await
        .expect("the prompt is accepted");
    assert_eq!(recorded(&state, &worker).await, vec![Some(parent.clone())]);

    let (restored, _unsettled) =
        boot_restored(dir.path(), vec![("plain".to_string(), plain())]).await;
    assert_eq!(senders(&restored, &worker).await, vec![Some(parent)]);
}

#[tokio::test]
async fn a_prompt_naming_an_unknown_sender_is_refused() {
    let state = daemon(None);
    let worker = new_session_on(&state, "plain").await;

    let refused = handle_request(
        ClientRequest::Prompt(prompt_from(&worker, "plain:1:nobody")),
        &state,
    )
    .await
    .expect_err("an unknown sender is refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(senders(&state, &worker).await, Vec::new());
}

#[tokio::test]
async fn a_steer_naming_its_sender_is_recorded_as_its_session_message() {
    let state = daemon(Some(&Gate::closed()));
    let parent = titled(&state, "plain", "Coordinator").await;
    let worker = new_session_on(&state, "steering").await;
    prompt(&state, &worker, "work").await;
    turn_running(&state, &worker).await;

    let mut steer = PromptRequest::text(worker.clone(), "and the tests").steering();
    name_sender(&mut steer.meta, parent.clone());
    handle_request(ClientRequest::Prompt(steer), &state)
        .await
        .expect("the steer is accepted");

    assert_eq!(senders(&state, &worker).await, vec![None, Some(parent)]);
}
