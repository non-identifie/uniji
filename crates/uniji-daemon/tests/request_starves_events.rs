//! A connection receives pushes while its *own* request is in flight.
//!
//! Without it, a reader sees one client running minutes behind another on the
//! same daemon: a `serve_connection` that awaited `handle_line` **inside** the
//! request arm of one `select!` would never re-enter the loop while a verb was
//! unanswered, and the events arm would never fire. Nothing is dropped — the
//! broadcast receiver buffers and the backlog lands at once with the reply —
//! so it is invisible to the delivery instrumentation in `ipc.rs`, which
//! measures writes that park rather than a loop that never reaches them. These
//! tests are what sees it.
//!
//! The verb used here is `new_session` against an adapter that never comes
//! up, because that is the slow verb in practice: starting an adapter from a
//! cold `npx` can take tens of seconds, and every push to that client would
//! wait behind it.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;
use uniji_protocol::initialize::InitializeRequestExt;

use anyhow::Result;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::OwnedReadHalf;

use uniji_daemon::adapter::{AdapterCtx, AdapterRegistry, AdapterRunner};
use uniji_daemon::extension::stub;
use uniji_daemon::ipc;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{Gate, said, stub_runner};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::{
    Envelope, RequestId, ResponsePayload,
    initialize::{Implementation, InitializeRequest},
    method,
    prompt::{PromptRequest, PromptRequestExt, PromptResponse},
    session::NewSessionResponse,
};

/// An adapter that never finishes coming up until the gate opens — the cold
/// `npx` of the reading, made deterministic.
fn gated_runner(gate: Gate) -> AdapterRunner {
    Arc::new(move |_ctx: AdapterCtx| {
        let gate = gate.clone();
        Box::pin(async move {
            gate.wait().await;
            Ok(())
        }) as BoxFuture<'static, Result<()>>
    })
}

struct TestDaemon {
    socket_path: std::path::PathBuf,
    state: Arc<SharedState>,
    _dir: tempfile::TempDir,
}

async fn start_daemon(runner: AdapterRunner) -> TestDaemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let socket_path = dir.path().join("uniji.sock");
    let sessions_dir = dir.path().join("sessions");
    tokio::fs::create_dir_all(&sessions_dir)
        .await
        .expect("sessions dir");

    let state = SharedState::new(uniji_daemon::state::Parts::new(
        sessions_dir,
        AdapterRegistry::new(vec![("stub".to_string(), runner)]).expect("registry builds"),
        vec![uniji_protocol::initialize::AdvertisedAgent::new(
            "stub",
            "stub-command",
        )],
        uniji_daemon::push::Push::new(
            std::path::PathBuf::from("/nonexistent/push.json"),
            uniji_daemon::push::Timings::default(),
        ),
        semver::Version::new(0, 1, 0),
    ));

    let serve_state = state.clone();
    let serve_path = socket_path.clone();
    tokio::spawn(async move {
        let _ = ipc::serve(serve_path, serve_state).await;
    });

    for _ in 0..100 {
        if UnixStream::connect(&socket_path).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    TestDaemon {
        socket_path,
        state,
        _dir: dir,
    }
}

struct Client {
    lines: Lines<BufReader<OwnedReadHalf>>,
    write_half: tokio::net::unix::OwnedWriteHalf,
    next_id: i64,
}

impl Client {
    async fn connect(daemon: &TestDaemon) -> Self {
        let stream = UnixStream::connect(&daemon.socket_path)
            .await
            .expect("connects");
        let (read_half, write_half) = stream.into_split();
        let mut client = Self {
            lines: BufReader::new(read_half).lines(),
            write_half,
            next_id: 1,
        };
        client
            .request(method::INITIALIZE, initialize_params())
            .await;
        client.next_line().await.expect("the handshake is answered");
        client
    }

    async fn request(&mut self, method: &str, params: Value) -> RequestId {
        let id = RequestId::Number(self.next_id);
        self.next_id += 1;
        let mut line =
            serde_json::to_string(&Envelope::request(id.clone(), method, params)).expect("encodes");
        line.push('\n');
        self.write_half
            .write_all(line.as_bytes())
            .await
            .expect("writes");
        id
    }

    async fn next_line_within(&mut self, window: Duration) -> Option<Envelope> {
        let line = tokio::time::timeout(window, self.lines.next_line())
            .await
            .ok()?;
        let line = line.expect("reads").expect("the daemon did not close");
        Some(serde_json::from_str(&line).expect("the Uniji protocol"))
    }

    async fn next_line(&mut self) -> Option<Envelope> {
        self.next_line_within(Duration::from_secs(5)).await
    }

    async fn next_response_within(
        &mut self,
        window: Duration,
    ) -> Option<(RequestId, ResponsePayload)> {
        let deadline = tokio::time::Instant::now() + window;
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if let Envelope::Response {
                id: Some(id),
                payload,
            } = self.next_line_within(left).await?
            {
                return Some((id, payload));
            }
        }
    }

    async fn next_response(&mut self) -> (RequestId, ResponsePayload) {
        self.next_response_within(Duration::from_secs(5))
            .await
            .expect("a response arrives")
    }

    async fn ask(&mut self, method: &str, params: Value) -> Value {
        let id = self.request(method, params).await;
        let (answered, payload) = self.next_response().await;
        assert_eq!(answered, id);
        match payload {
            ResponsePayload::Result(result) => result,
            ResponsePayload::Error(error) => panic!("{method} refused: {error}"),
            other => panic!("unknown payload: {other:?}"),
        }
    }
}

fn stub(gate: &Gate) -> AdapterRunner {
    stub_runner(
        "stub",
        Some(gate.clone()),
        TraceLog::new(),
        Arc::new(AtomicUsize::new(0)),
    )
}

fn prompt_params(session_id: &str, text: &str) -> Value {
    serde_json::to_value(PromptRequest::text(
        session_id.to_string(),
        text.to_string(),
    ))
    .expect("encodes")
}

async fn new_session(client: &mut Client) -> String {
    let created = client
        .ask(
            method::NEW_SESSION,
            json!({"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}),
        )
        .await;
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

fn initialize_params() -> Value {
    serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
        "uniji-test",
        "0.0.0",
    )))
    .expect("encodes")
}

fn is_notification(envelope: &Envelope, method: &str) -> bool {
    matches!(envelope, Envelope::Notification { method: m, .. } if m == method)
}

/// One push on no topic, so it reaches every promoted connection whatever it
/// subscribed to — the delivery being measured here is the loop's, not the
/// subscription filter's.
fn push(state: &Arc<SharedState>) {
    state.publish(stub::changed());
}

/// Two clients, one daemon. One of them asks a question the daemon cannot
/// answer yet; the other asks nothing. A push is then broadcast to both, and
/// **both** have it — the asking client is not made deaf by its own question.
#[tokio::test]
async fn a_client_awaiting_its_own_reply_still_receives_pushes() {
    let gate = Gate::closed();
    let daemon = start_daemon(gated_runner(gate.clone())).await;

    let mut asking = Client::connect(&daemon).await;
    let mut idle = Client::connect(&daemon).await;

    // Unanswerable until the gate opens: the adapter behind it never comes up.
    asking
        .request(
            method::NEW_SESSION,
            json!({"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}),
        )
        .await;
    // Let the request reach the daemon and park inside its handler.
    tokio::time::sleep(Duration::from_millis(200)).await;

    push(&daemon.state);

    let seen_by_idle = idle.next_line_within(Duration::from_secs(2)).await;
    assert!(
        seen_by_idle
            .as_ref()
            .is_some_and(|envelope| is_notification(envelope, stub::CHANGED)),
        "the idle client has the push: {seen_by_idle:?}"
    );

    let seen_by_asking = asking.next_line_within(Duration::from_secs(2)).await;
    assert!(
        seen_by_asking
            .as_ref()
            .is_some_and(|envelope| is_notification(envelope, stub::CHANGED)),
        "the asking client has the push too, without waiting for its own reply: \
         {seen_by_asking:?}"
    );

    // And the reply it was waiting for still arrives, after the push rather
    // than before it — the request was never cancelled, only overtaken.
    gate.open();
}

/// The whole of a burst emitted during one slow request is delivered during
/// it, rather than queueing behind the reply. The count is what matters: a
/// partial delivery would mean the split leaks back into the old behaviour
/// under load.
#[tokio::test]
async fn a_burst_during_a_slow_request_is_delivered_during_it() {
    let gate = Gate::closed();
    let daemon = start_daemon(gated_runner(gate.clone())).await;

    let mut asking = Client::connect(&daemon).await;

    asking
        .request(
            method::NEW_SESSION,
            json!({"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}),
        )
        .await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let burst = 8;
    for _ in 0..burst {
        push(&daemon.state);
    }

    let mut delivered = 0;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while delivered < burst && std::time::Instant::now() < deadline {
        let Some(envelope) = asking.next_line_within(Duration::from_secs(2)).await else {
            break;
        };
        if is_notification(&envelope, stub::CHANGED) {
            delivered += 1;
        }
    }
    assert_eq!(
        delivered, burst,
        "the whole burst lands while the request is still unanswered"
    );

    gate.open();
}

/// A prompt queued behind a turn holds its answer, and the requests after it
/// on the same connection are served meanwhile.
#[tokio::test]
async fn a_request_after_a_queued_prompt_is_answered_before_it() {
    let gate = Gate::closed();
    let daemon = start_daemon(stub(&gate)).await;
    let mut client = Client::connect(&daemon).await;
    let session_id = new_session(&mut client).await;

    client
        .ask(method::PROMPT, prompt_params(&session_id, "a"))
        .await;
    let queued = client
        .request(method::PROMPT, prompt_params(&session_id, "b"))
        .await;
    let open = client
        .request(method::OPEN_SESSION, json!({ "sessionId": session_id }))
        .await;

    let (answered, _) = client.next_response().await;
    assert_eq!(answered, open, "session/open is answered while b waits");
    assert!(
        client
            .next_response_within(Duration::from_millis(200))
            .await
            .is_none(),
        "b is not answered before its turn hands it over"
    );

    gate.open();
    let (answered, payload) = client.next_response().await;
    assert_eq!(answered, queued);
    let ResponsePayload::Result(result) = payload else {
        panic!("b is accepted: {payload:?}");
    };
    serde_json::from_value::<PromptResponse>(result).expect("b's answer names its message");
}

/// The prompt was accepted before its client went, so it still runs.
#[tokio::test]
async fn a_queued_prompt_still_runs_after_its_client_hangs_up() {
    let gate = Gate::closed();
    let daemon = start_daemon(stub(&gate)).await;
    let mut client = Client::connect(&daemon).await;
    let session_id = new_session(&mut client).await;

    client
        .ask(method::PROMPT, prompt_params(&session_id, "a"))
        .await;
    client
        .request(method::PROMPT, prompt_params(&session_id, "b"))
        .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(client);

    gate.open();
    let transcript = daemon
        .state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .map(|entry| entry.transcript.clone())
        .expect("the session is in the session list");
    let ran = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            {
                let entries = transcript.lock().await;
                let b_recorded = entries
                    .iter()
                    .any(|entry| said(entry) == Some(("user_message", "b".to_string())));
                let turn_ends = entries
                    .iter()
                    .filter(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
                    .count();
                if b_recorded && turn_ends == 2 {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(ran.is_ok(), "b is recorded and its turn ends");
}
