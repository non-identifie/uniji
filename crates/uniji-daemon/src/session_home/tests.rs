//! A relayed server that stays connected and answers late, or never.

#![allow(clippy::expect_used)]

use tokio::time::Instant;
use uniji_protocol::daemon::{DaemonRequest, SendSelfRequest};
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse};

use super::*;
use crate::ipc::{handle_daemon_request, handle_request};
use crate::log_capture::Captured;
use crate::testing::{
    Altered, ConfigOptionsStub, LATE, harness, relay_daemons_altered, session_options_stub_runner,
};

struct Relayed {
    state: Arc<SharedState>,
    server: Arc<SharedState>,
    caller: SessionId,
    recipient: SessionId,
    _dir: tempfile::TempDir,
}

fn daemon(ids: &'static str) -> Arc<SharedState> {
    let modes = ConfigOptionsStub::new().declaring_modes(&[("plan", "Plan")]);
    let runner = session_options_stub_runner(ids, modes);
    harness(vec![("stub".to_string(), runner)]).0
}

async fn new_session(state: &Arc<SharedState>) -> SessionId {
    let request = ClientRequest::NewSession(NewSessionRequest::default());
    let created = handle_request(request, state).await.expect("starts");
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn relayed(altered: Altered) -> Relayed {
    let (state, server) = (daemon("s"), daemon("r"));
    let dir = tempfile::tempdir().expect("tempdir");
    let servers = [("relayed", None, Arc::clone(&server))];
    let tokens = dir.path().join("relay-tokens.json");
    relay_daemons_altered(&state, &servers, &tokens, altered);
    let (caller, recipient) = (new_session(&state).await, new_session(&server).await);
    let home = server_of(&state, &recipient).await.expect("listed");
    assert_eq!(home, Some("relayed".into()));
    Relayed {
        state,
        server,
        caller,
        recipient,
        _dir: dir,
    }
}

impl Relayed {
    async fn message(&self) -> Result<Value, RpcError> {
        let tokens = self.state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, self.caller.clone());
        let request = DaemonRequest::SendSelf(SendSelfRequest {
            token,
            session_id: self.recipient.clone(),
            message: "and the docs".to_string(),
        });
        handle_daemon_request(request, &self.state).await
    }

    /// Whether the relayed session holds the message once a late answer has had time to come.
    async fn takes_it_late(&self) -> bool {
        tokio::time::sleep(LATE * 2).await;
        let open = ClientRequest::OpenSession(OpenSessionRequest {
            session_id: self.recipient.clone(),
            limit: None,
        });
        let opened = handle_request(open, &self.server).await.expect("opens");
        opened["transcript"].to_string().contains("and the docs")
    }
}

fn alive_tasks() -> usize {
    tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks()
}

#[tokio::test(start_paused = true)]
async fn an_open_never_answered_leaves_no_task_and_nothing_waiting() {
    let hub = relayed(Altered::OpensUnanswered).await;
    let merge = watched(&hub.state).expect("relays");
    assert!(format!("{merge:?}").contains("waiting: 0"), "{merge:?}");
    let before = alive_tasks();

    let refused = config_options(&hub.state, &"relayed".into(), &hub.recipient)
        .await
        .expect_err("the server never answers");
    assert!(refused.message.contains("did not open"), "{refused:?}");
    tokio::time::sleep(Duration::from_millis(1)).await;

    assert!(format!("{merge:?}").contains("waiting: 0"), "{merge:?}");
    assert_eq!(alive_tasks(), before);
}

#[tokio::test(start_paused = true)]
async fn a_message_whose_resume_goes_unanswered_is_answered_queued_within_ten_seconds() {
    let hub = relayed(Altered::ResumesUnanswered).await;
    let asked = Instant::now();

    let answer = tokio::time::timeout(Duration::from_secs(60), hub.message())
        .await
        .expect("answered without the resume")
        .expect("sent");

    assert_eq!(answer, serde_json::json!({"queued": true}));
    assert!(asked.elapsed() <= WITHIN + Duration::from_millis(100));
}

#[tokio::test(start_paused = true)]
async fn a_message_answered_queued_during_its_resume_is_still_sent() {
    let hub = relayed(Altered::ResumesLate).await;

    let answer = hub.message().await.expect("sent");

    assert_eq!(answer, serde_json::json!({"queued": true}));
    assert!(hub.takes_it_late().await);
}

#[tokio::test(start_paused = true)]
async fn a_message_accepted_after_ten_seconds_is_answered_queued_and_taken() {
    let hub = relayed(Altered::PromptsLate).await;

    let answer = hub.message().await.expect("sent");

    assert_eq!(answer, serde_json::json!({"queued": true}));
    assert!(hub.takes_it_late().await);
}

#[tokio::test(start_paused = true)]
async fn a_message_refused_after_ten_seconds_is_answered_queued_and_logged() {
    let (log, _guard) = Captured::start();
    let hub = relayed(Altered::PromptsRefusedLate).await;

    let answer = hub.message().await.expect("sent");

    assert_eq!(answer, serde_json::json!({"queued": true}));
    assert!(!log.text().contains("the prompt is refused"));
    assert!(!hub.takes_it_late().await);
    assert!(
        log.text().contains("the prompt is refused"),
        "{}",
        log.text()
    );
}

#[test]
fn a_row_whose_agent_is_gone_reads_no_turns_end() {
    assert_eq!(Turn::of(&SessionState::Idle), Turn::Over);
    assert_eq!(Turn::of(&SessionState::RequiresAction), Turn::Running);
    for gone in [SessionState::Asleep, SessionState::Lost] {
        assert_eq!(Turn::of(&gone), Turn::Gone, "{gone:?}");
    }
}
