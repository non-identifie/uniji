//! ACP's two cancel forms, read off a real connection: `session/cancel` sent as
//! a notification, and `$/cancel_request` withdrawing a queued prompt.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::broadcast;

use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc::{self, handle_request};
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{
    CancelLog, Gate, PromptLog, SteerAnswer, SteerLog, Wake, cancellable_stub_runner, harness,
    said, steering_stub_runner, waking_stub_runner,
};
use uniji_protocol::daemon::Profile;
use uniji_protocol::{
    Envelope, RequestId, ResponsePayload, RpcError, error_code,
    event::Event,
    initialize::Implementation,
    method,
    prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse, SessionId,
    },
};

const SOON: Duration = Duration::from_secs(5);

struct Daemon {
    state: Arc<SharedState>,
    events: broadcast::Receiver<SequencedEvent>,
    cancels: CancelLog,
    socket: std::path::PathBuf,
    _dir: tempfile::TempDir,
}

/// A daemon whose adapter holds every turn until it is cancelled, served on a socket.
async fn held_daemon() -> Daemon {
    let cancels = CancelLog::new();
    let runner = cancellable_stub_runner("acp", Some(Gate::closed()), cancels.clone());
    served(runner, cancels).await
}

/// [`held_daemon`], its adapter answering each steer as `steers` says.
async fn steering_daemon(steers: SteerLog) -> Daemon {
    let runner = steering_stub_runner("acp", Some(Gate::closed()), steers, PromptLog::new());
    served(runner, CancelLog::new()).await
}

async fn served(runner: AdapterRunner, cancels: CancelLog) -> Daemon {
    let (state, events) = harness(vec![("claude".to_string(), runner)]);
    let dir = tempfile::tempdir().expect("temp dir");
    let socket = dir.path().join("uniji.sock");
    let (serve_state, serve_path) = (state.clone(), socket.clone());
    tokio::spawn(async move {
        let _ = ipc::serve(serve_path, serve_state).await;
    });
    for _ in 0..100 {
        if UnixStream::connect(&socket).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Daemon {
        state,
        events,
        cancels,
        socket,
        _dir: dir,
    }
}

struct Wire {
    lines: Lines<BufReader<OwnedReadHalf>>,
    write: OwnedWriteHalf,
    next_id: i64,
}

impl Wire {
    async fn initialized(daemon: &Daemon, profile: Profile) -> Self {
        let stream = UnixStream::connect(&daemon.socket).await.expect("connects");
        let (read, write) = stream.into_split();
        let mut wire = Self {
            lines: BufReader::new(read).lines(),
            write,
            next_id: 1,
        };
        let params = uniji_protocol::daemon::initialize_as(
            Implementation::new("cancel-test", "0.0.0"),
            profile,
        );
        let id = wire
            .request(
                method::INITIALIZE,
                serde_json::to_value(params).expect("encodes"),
            )
            .await;
        let (answered, _) = wire.next_response().await;
        assert_eq!(answered, Some(id));
        wire
    }

    /// Makes `session_id` active on this connection, as a client must before naming it.
    async fn resume(&mut self, session_id: &str) {
        let id = self
            .request(method::RESUME, json!({ "sessionId": session_id }))
            .await;
        let (answered, payload) = self.next_response().await;
        assert_eq!(answered, Some(id));
        assert!(
            matches!(payload, ResponsePayload::Result(_)),
            "resumed: {payload:?}"
        );
    }

    async fn send(&mut self, envelope: &Envelope) {
        let mut line = serde_json::to_string(envelope).expect("encodes");
        line.push('\n');
        self.write.write_all(line.as_bytes()).await.expect("writes");
    }

    async fn request(&mut self, method: &str, params: Value) -> RequestId {
        let id = RequestId::Number(self.next_id);
        self.next_id += 1;
        self.send(&Envelope::request(id.clone(), method, params))
            .await;
        id
    }

    async fn notify(&mut self, method: &str, params: Value) {
        self.send(&Envelope::notification(method, params)).await;
    }

    async fn next_response(&mut self) -> (Option<RequestId>, ResponsePayload) {
        loop {
            let line = tokio::time::timeout(SOON, self.lines.next_line())
                .await
                .expect("the daemon answers in time")
                .expect("reads")
                .expect("the connection stays open");
            if let Envelope::Response { id, payload } =
                serde_json::from_str(&line).expect("decodes")
            {
                return (id, payload);
            }
        }
    }

    /// Asserts nothing was answered before a fresh request is.
    async fn answered_nothing_else(&mut self) {
        let probe = self.request(method::LIST_SESSIONS, json!({})).await;
        let (answered, _) = self.next_response().await;
        assert_eq!(answered, Some(probe), "an earlier frame was answered");
    }
}

async fn new_session(state: &Arc<SharedState>) -> SessionId {
    let result = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn prompt(state: &Arc<SharedState>, session_id: &str) {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            "take a while".to_string(),
        )),
        state,
    )
    .await
    .expect("the prompt is accepted");
}

async fn turn_running(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        loop {
            {
                let sessions = state.sessions.lock().await;
                if sessions
                    .get(session_id)
                    .and_then(|entry| entry.turn.as_ref())
                    .is_some_and(TurnControl::is_handed)
                {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the prompt starts a turn");
}

async fn turn_ends(events: &mut broadcast::Receiver<SequencedEvent>, session_id: &str) -> String {
    tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::StateUpdate(params),
                ..
            }) = events.recv().await
                && params.session_id == session_id
                && let Some(stop_reason) = params.stop_reason
            {
                return stop_reason;
            }
        }
    })
    .await
    .expect("the turn ends")
}

#[tokio::test]
async fn a_cancel_notification_cancels_the_daemons_turn_unanswered() {
    let mut daemon = held_daemon().await;
    let session_id = new_session(&daemon.state).await;
    prompt(&daemon.state, &session_id).await;
    turn_running(&daemon.state, &session_id).await;
    let mut wire = Wire::initialized(&daemon, Profile::Client).await;
    wire.resume(&session_id).await;

    wire.notify(
        uniji_protocol::notification::CANCEL,
        json!({ "sessionId": session_id }),
    )
    .await;

    assert_eq!(
        turn_ends(&mut daemon.events, &session_id).await,
        "cancelled"
    );
    assert_eq!(daemon.cancels.sessions().len(), 1);
    wire.answered_nothing_else().await;
}

#[tokio::test]
async fn a_cancel_notification_ends_a_turn_the_agent_started_cancelled() {
    let (cancels, wake) = (CancelLog::new(), Wake::new());
    let runner = waking_stub_runner(
        "acp",
        None,
        cancels.clone(),
        wake.clone(),
        PromptLog::new(),
        None,
    );
    let mut daemon = served(runner, cancels).await;
    let session_id = new_session(&daemon.state).await;
    let acp = daemon
        .state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .and_then(|entry| entry.acp_session_id.clone())
        .expect("a minted session is bound");
    wake.start(&acp).expect("the stub is up");
    turn_running(&daemon.state, &session_id).await;
    let mut wire = Wire::initialized(&daemon, Profile::Client).await;
    wire.resume(&session_id).await;

    wire.notify(
        uniji_protocol::notification::CANCEL,
        json!({ "sessionId": session_id }),
    )
    .await;
    assert_eq!(
        daemon.cancels.cancelled(1).await,
        std::slice::from_ref(&acp)
    );
    wake.end(&acp).expect("the stub is up");

    assert_eq!(
        turn_ends(&mut daemon.events, &session_id).await,
        "cancelled"
    );
    wire.answered_nothing_else().await;
}

#[tokio::test]
async fn a_cancel_notification_on_an_idle_session_sends_nothing() {
    let daemon = held_daemon().await;
    let session_id = new_session(&daemon.state).await;
    let mut wire = Wire::initialized(&daemon, Profile::Client).await;
    wire.resume(&session_id).await;

    wire.notify(
        uniji_protocol::notification::CANCEL,
        json!({ "sessionId": session_id }),
    )
    .await;

    wire.answered_nothing_else().await;
    assert_eq!(daemon.cancels.sessions(), Vec::<String>::new());
}

#[tokio::test]
async fn a_trusted_cancel_notification_does_nothing() {
    let daemon = held_daemon().await;
    let session_id = new_session(&daemon.state).await;
    prompt(&daemon.state, &session_id).await;
    turn_running(&daemon.state, &session_id).await;
    let mut wire = Wire::initialized(&daemon, Profile::Trusted).await;

    wire.notify(
        uniji_protocol::notification::CANCEL,
        json!({ "sessionId": session_id }),
    )
    .await;

    wire.answered_nothing_else().await;
    assert_eq!(daemon.cancels.sessions(), Vec::<String>::new());
}

#[tokio::test]
async fn a_cancel_sent_as_a_request_is_an_unknown_method() {
    let daemon = held_daemon().await;
    let session_id = new_session(&daemon.state).await;
    prompt(&daemon.state, &session_id).await;
    turn_running(&daemon.state, &session_id).await;
    let mut wire = Wire::initialized(&daemon, Profile::Client).await;
    wire.resume(&session_id).await;

    let id = wire
        .request(
            uniji_protocol::notification::CANCEL,
            json!({ "sessionId": session_id }),
        )
        .await;

    let (answered, payload) = wire.next_response().await;
    assert_eq!(answered, Some(id));
    let ResponsePayload::Error(error) = payload else {
        panic!("the request form is refused: {payload:?}");
    };
    assert_eq!(error.code, error_code::METHOD_NOT_FOUND);
    assert_eq!(daemon.cancels.sessions(), Vec::<String>::new());
}

async fn user_messages(state: &Arc<SharedState>, session_id: &str) -> Vec<String> {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("the session is in the session list");
    serde_json::from_value::<OpenSessionResponse>(result)
        .expect("decodes")
        .transcript
        .into_iter()
        .filter_map(|entry| match said(&entry) {
            Some(("user_message", text)) => Some(text),
            _ => None,
        })
        .collect()
}

fn prompt_params(session_id: &str, text: &str) -> Value {
    json!({ "sessionId": session_id, "prompt": [{ "type": "text", "text": text }] })
}

async fn cancel(state: &Arc<SharedState>, session_id: &str) -> Result<(), RpcError> {
    uniji_daemon::ipc::cancel_session(
        CancelSessionNotification::new(session_id.to_string()),
        state,
    )
    .await
}

#[tokio::test]
async fn a_cancel_request_withdraws_a_daemon_queued_prompt() {
    let mut daemon = held_daemon().await;
    let session_id = new_session(&daemon.state).await;
    prompt(&daemon.state, &session_id).await;
    turn_running(&daemon.state, &session_id).await;
    let mut wire = Wire::initialized(&daemon, Profile::Client).await;
    wire.resume(&session_id).await;
    let queued = wire
        .request(method::PROMPT, prompt_params(&session_id, "behind it"))
        .await;

    wire.notify("$/cancel_request", json!({ "requestId": queued }))
        .await;

    let (answered, payload) = wire.next_response().await;
    assert_eq!(answered, Some(queued));
    let ResponsePayload::Error(error) = payload else {
        panic!("a withdrawn prompt is answered with an error: {payload:?}");
    };
    assert_eq!(error.code, error_code::REQUEST_CANCELLED);

    cancel(&daemon.state, &session_id)
        .await
        .expect("the first turn still runs");
    assert_eq!(
        turn_ends(&mut daemon.events, &session_id).await,
        "cancelled"
    );
    let refused = cancel(&daemon.state, &session_id)
        .await
        .expect_err("the withdrawn prompt left no turn behind");
    assert_eq!(refused.code, error_code::NO_TURN_RUNNING);
    assert_eq!(
        user_messages(&daemon.state, &session_id).await,
        ["take a while"]
    );
}

fn steer_params(session_id: &str) -> Value {
    serde_json::to_value(PromptRequest::text(session_id.to_string(), "steered").steering())
        .expect("encodes")
}

async fn until_received(steers: &SteerLog) {
    tokio::time::timeout(SOON, async {
        while steers.received().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the agent is asked to steer");
}

async fn assert_withdrawn(
    daemon: &mut Daemon,
    session_id: &SessionId,
    wire: &mut Wire,
    id: RequestId,
) {
    let (answered, payload) = wire.next_response().await;
    assert_eq!(answered, Some(id));
    let ResponsePayload::Error(error) = payload else {
        panic!("a withdrawn steer is answered with an error: {payload:?}");
    };
    assert_eq!(error.code, error_code::REQUEST_CANCELLED);

    cancel(&daemon.state, session_id)
        .await
        .expect("the turn still runs");
    assert_eq!(turn_ends(&mut daemon.events, session_id).await, "cancelled");
    let refused = cancel(&daemon.state, session_id)
        .await
        .expect_err("the withdrawn steer left no turn behind");
    assert_eq!(refused.code, error_code::NO_TURN_RUNNING);
    assert_eq!(
        user_messages(&daemon.state, session_id).await,
        ["take a while"]
    );
}

#[tokio::test]
async fn a_cancel_request_withdraws_a_steer_waiting_for_the_next_turn() {
    let steers = SteerLog::answering(SteerAnswer::PromptRequired);
    let mut daemon = steering_daemon(steers.clone()).await;
    let session_id = new_session(&daemon.state).await;
    prompt(&daemon.state, &session_id).await;
    turn_running(&daemon.state, &session_id).await;
    let mut wire = Wire::initialized(&daemon, Profile::Client).await;
    wire.resume(&session_id).await;
    let steer = wire
        .request(method::PROMPT, steer_params(&session_id))
        .await;
    until_received(&steers).await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    wire.notify("$/cancel_request", json!({ "requestId": steer }))
        .await;

    assert_withdrawn(&mut daemon, &session_id, &mut wire, steer).await;
}

#[tokio::test]
async fn a_cancel_request_holds_for_a_steer_the_agent_then_hands_back() {
    let release = Gate::closed();
    let steers = SteerLog::answering(SteerAnswer::PromptRequired).held_by(release.clone());
    let mut daemon = steering_daemon(steers.clone()).await;
    let session_id = new_session(&daemon.state).await;
    prompt(&daemon.state, &session_id).await;
    turn_running(&daemon.state, &session_id).await;
    let mut wire = Wire::initialized(&daemon, Profile::Client).await;
    wire.resume(&session_id).await;
    let steer = wire
        .request(method::PROMPT, steer_params(&session_id))
        .await;
    until_received(&steers).await;

    wire.notify("$/cancel_request", json!({ "requestId": steer }))
        .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    release.open();

    assert_withdrawn(&mut daemon, &session_id, &mut wire, steer).await;
}

#[tokio::test]
async fn a_cancel_request_for_a_steer_the_agent_took_changes_nothing() {
    let release = Gate::closed();
    let steers = SteerLog::answering(SteerAnswer::Injected).held_by(release.clone());
    let daemon = steering_daemon(steers.clone()).await;
    let session_id = new_session(&daemon.state).await;
    prompt(&daemon.state, &session_id).await;
    turn_running(&daemon.state, &session_id).await;
    let mut wire = Wire::initialized(&daemon, Profile::Client).await;
    wire.resume(&session_id).await;
    let steer = wire
        .request(method::PROMPT, steer_params(&session_id))
        .await;
    until_received(&steers).await;

    wire.notify("$/cancel_request", json!({ "requestId": steer }))
        .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    release.open();

    let (answered, payload) = wire.next_response().await;
    assert_eq!(answered, Some(steer));
    assert!(
        matches!(payload, ResponsePayload::Result(_)),
        "it joined the turn: {payload:?}"
    );
    assert_eq!(
        user_messages(&daemon.state, &session_id).await,
        ["take a while", "steered"]
    );
}

#[tokio::test]
async fn a_cancel_request_for_a_handed_prompt_changes_nothing() {
    let daemon = held_daemon().await;
    let session_id = new_session(&daemon.state).await;
    let mut wire = Wire::initialized(&daemon, Profile::Client).await;
    wire.resume(&session_id).await;
    let running = wire
        .request(method::PROMPT, prompt_params(&session_id, "take a while"))
        .await;
    let (answered, _) = wire.next_response().await;
    assert_eq!(answered, Some(running.clone()));

    wire.notify("$/cancel_request", json!({ "requestId": running }))
        .await;

    wire.answered_nothing_else().await;
    assert!(
        cancel(&daemon.state, &session_id).await.is_ok(),
        "the handed prompt's turn still runs"
    );
}

#[tokio::test]
async fn a_cancel_request_naming_an_unknown_id_changes_nothing() {
    let daemon = held_daemon().await;
    let session_id = new_session(&daemon.state).await;
    prompt(&daemon.state, &session_id).await;
    turn_running(&daemon.state, &session_id).await;
    let mut wire = Wire::initialized(&daemon, Profile::Client).await;
    wire.resume(&session_id).await;
    wire.request(method::PROMPT, prompt_params(&session_id, "behind it"))
        .await;

    wire.notify("$/cancel_request", json!({ "requestId": 999 }))
        .await;

    wire.answered_nothing_else().await;
    assert_eq!(
        user_messages(&daemon.state, &session_id).await,
        ["take a while"]
    );
}
