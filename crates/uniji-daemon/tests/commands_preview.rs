//! `session/options` lists the commands a session of the adapter last
//! announced, so a client can offer `/` before the first prompt
//! (the protocol's session-config-options page § Before a session exists).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{CancelLog, PromptLog, Wake, waking_stub_runner};
use uniji_protocol::entry::v2::AvailableCommand;
use uniji_protocol::{
    event::Event,
    request::ClientRequest,
    session::{NewSessionRequest, NewSessionResponse},
    session_options::{SessionOptionsRequest, SessionOptionsResponse},
};

const SOON: Duration = Duration::from_secs(5);

fn stub(wake: &Wake) -> Vec<(String, uniji_daemon::adapter::AdapterRunner)> {
    vec![(
        "stub".to_string(),
        waking_stub_runner(
            "stub",
            None,
            CancelLog::new(),
            wake.clone(),
            PromptLog::new(),
            None,
        ),
    )]
}

async fn announce(
    state: &Arc<SharedState>,
    events: &mut Receiver<SequencedEvent>,
    wake: &Wake,
    cwd: Option<&Path>,
    names: &[&str],
) {
    let result = handle_request(
        ClientRequest::NewSession(
            NewSessionRequest {
                cwd: cwd.map(Path::to_path_buf),
                ..NewSessionRequest::default()
            }
            .with_adapter("stub".to_string()),
        ),
        state,
    )
    .await
    .expect("the adapter starts");
    let session_id = serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string();
    let acp = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .and_then(|entry| entry.acp_session_id.clone())
        .expect("a minted session is bound");
    wake.commands(&acp, names).expect("the stub is up");
    tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the daemon is still publishing");
            if matches!(&event.event, Event::SessionCommandsChanged(params) if params.session_id == session_id)
            {
                return;
            }
        }
    })
    .await
    .expect("the commands are pushed");
}

async fn previewed(
    state: &Arc<SharedState>,
    adapter: Option<&str>,
    cwd: Option<&Path>,
) -> Vec<String> {
    let result = handle_request(
        ClientRequest::SessionOptions(
            SessionOptionsRequest {
                cwd: cwd.map(Path::to_path_buf),
                ..SessionOptionsRequest::default()
            }
            .with_adapter(adapter.map(str::to_string)),
        ),
        state,
    )
    .await
    .expect("the daemon serves session/options");
    serde_json::from_value::<SessionOptionsResponse>(result)
        .expect("decodes")
        .available_commands
        .iter()
        .map(|command| AvailableCommand::name(command).to_string())
        .collect()
}

fn dirs() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let root = tempfile::tempdir().expect("temp dir");
    let (a, b) = (root.path().join("a"), root.path().join("b"));
    std::fs::create_dir_all(&a).expect("a");
    std::fs::create_dir_all(&b).expect("b");
    (root, a, b)
}

#[tokio::test]
async fn a_preview_before_any_session_lists_no_commands() {
    let wake = Wake::new();
    let (state, _events) = uniji_daemon::testing::harness(stub(&wake));
    assert_eq!(
        previewed(&state, Some("stub"), None).await,
        Vec::<String>::new()
    );
}

#[tokio::test]
async fn a_preview_lists_the_commands_the_last_session_announced() {
    let wake = Wake::new();
    let (state, mut events) = uniji_daemon::testing::harness(stub(&wake));
    let (_root, a, _b) = dirs();
    announce(&state, &mut events, &wake, Some(&a), &["compact", "review"]).await;
    assert_eq!(
        previewed(&state, Some("stub"), Some(&a)).await,
        ["compact", "review"]
    );
}

#[tokio::test]
async fn a_preview_in_another_directory_lists_the_adapters_latest_commands() {
    let wake = Wake::new();
    let (state, mut events) = uniji_daemon::testing::harness(stub(&wake));
    let (_root, a, b) = dirs();
    announce(&state, &mut events, &wake, Some(&a), &["compact"]).await;
    assert_eq!(previewed(&state, Some("stub"), Some(&b)).await, ["compact"]);
}

#[tokio::test]
async fn a_preview_naming_no_adapter_answers_the_defaults_commands() {
    let wake = Wake::new();
    let (state, mut events) = uniji_daemon::testing::harness(stub(&wake));
    announce(&state, &mut events, &wake, None, &["compact"]).await;
    assert_eq!(previewed(&state, None, None).await, ["compact"]);
}

#[tokio::test]
async fn a_restarted_daemon_still_lists_the_commands() {
    let data = tempfile::tempdir().expect("temp dir");
    let sessions = data.path().join("sessions");
    std::fs::create_dir_all(&sessions).expect("sessions");
    let wake = Wake::new();
    {
        let (state, mut events) = uniji_daemon::testing::harness_at(sessions.clone(), stub(&wake));
        announce(&state, &mut events, &wake, None, &["compact"]).await;
    }
    let (restarted, _events) = uniji_daemon::testing::harness_at(sessions, stub(&Wake::new()));
    assert_eq!(previewed(&restarted, Some("stub"), None).await, ["compact"]);
}
