//! Drives the Uniji protocol surface over a real Unix socket, end to end, with no
//! ACP adapter in the picture.
//!
//! That last part is the point: adapters are spawned on first use, so the
//! socket, the handshake and the session-list verbs are all reachable without
//! `npx`, a network, or a live agent — which is what makes this checkable in
//! CI.

use std::sync::Arc;
use std::time::Duration;
use uniji_protocol::initialize::InitializeResponseExt;

use anyhow::Result;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::OwnedReadHalf;

use uniji_daemon::adapter::{AdapterCtx, AdapterRegistry, AdapterRunner};
use uniji_daemon::ipc;
use uniji_daemon::state::SharedState;
use uniji_protocol::daemon::Profile;
use uniji_protocol::{
    Envelope, RequestId, ResponsePayload, RpcError, error_code,
    initialize::{Implementation, InitializeRequest, InitializeResponse},
    method, notification,
    session::ListSessionsResponse,
};

fn initialize_params(profile: Profile) -> InitializeRequest {
    uniji_protocol::daemon::initialize_as(Implementation::new("uniji-test", "0.0.0"), profile)
}

/// A daemon listening on a socket inside a temp dir, with no agent behind it.
struct TestDaemon {
    socket_path: std::path::PathBuf,
    state: Arc<SharedState>,
    _dir: tempfile::TempDir,
}

/// An adapter that is declared but never does anything. The handshake and the
/// session-list verbs never reach an adapter, and a runner that idles rather than
/// failing keeps this fixture from asserting anything about adapter bring-up —
/// which is `adapter.rs`'s subject, not this file's.
fn idle_runner() -> AdapterRunner {
    Arc::new(|_ctx: AdapterCtx| Box::pin(async { Ok(()) }) as BoxFuture<'static, Result<()>>)
}

/// Everything a daemon needs, without anything serving it yet — so a test can
/// choose *where* `serve` runs.
async fn prepare_daemon() -> TestDaemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let socket_path = dir.path().join("uniji.sock");
    let sessions_dir = dir.path().join("sessions");
    tokio::fs::create_dir_all(&sessions_dir)
        .await
        .expect("sessions dir");

    let state = SharedState::new(uniji_daemon::state::Parts::new(
        sessions_dir,
        AdapterRegistry::new(vec![("stub".to_string(), idle_runner())]).expect("registry builds"),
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

    TestDaemon {
        socket_path,
        state,
        _dir: dir,
    }
}

async fn start_daemon() -> TestDaemon {
    let daemon = prepare_daemon().await;

    let serve_state = daemon.state.clone();
    let serve_path = daemon.socket_path.clone();
    tokio::spawn(async move {
        let _ = ipc::serve(serve_path, serve_state).await;
    });

    wait_for_socket(&daemon.socket_path).await;
    daemon
}

async fn wait_for_socket(path: &std::path::Path) {
    for _ in 0..100 {
        if UnixStream::connect(path).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("daemon did not bind {} in time", path.display());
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
        Self {
            lines: BufReader::new(read_half).lines(),
            write_half,
            next_id: 1,
        }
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

    async fn next_envelope(&mut self) -> Envelope {
        let line = tokio::time::timeout(Duration::from_secs(5), self.lines.next_line())
            .await
            .expect("daemon answered in time")
            .expect("reads")
            .expect("daemon did not close the connection");
        serde_json::from_str(&line).expect("daemon speaks the Uniji protocol")
    }

    /// The next response, skipping any notification that overtakes it.
    async fn next_response(&mut self) -> (Option<RequestId>, ResponsePayload) {
        loop {
            if let Envelope::Response { id, payload } = self.next_envelope().await {
                return (id, payload);
            }
        }
    }

    async fn initialize(&mut self, profile: Profile) -> InitializeResponse {
        let id = self
            .request(
                method::INITIALIZE,
                serde_json::to_value(initialize_params(profile)).expect("encodes"),
            )
            .await;
        let (response_id, payload) = self.next_response().await;
        assert_eq!(response_id, Some(id));
        match payload {
            ResponsePayload::Result(result) => serde_json::from_value(result).expect("decodes"),
            ResponsePayload::Error(error) => panic!("handshake refused: {error}"),
            other => panic!("unknown payload: {other:?}"),
        }
    }
}

fn expect_result(payload: ResponsePayload) -> Value {
    match payload {
        ResponsePayload::Result(result) => result,
        ResponsePayload::Error(error) => panic!("expected a result, got {error}"),
        other => panic!("unknown payload: {other:?}"),
    }
}

fn expect_error(payload: ResponsePayload) -> uniji_protocol::RpcError {
    match payload {
        ResponsePayload::Error(error) => error,
        ResponsePayload::Result(result) => panic!("expected an error, got {result}"),
        other => panic!("unknown payload: {other:?}"),
    }
}

#[tokio::test]
async fn initialize_then_list_sessions_over_a_real_socket() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;

    let agreed = client.initialize(Profile::Client).await;
    assert_eq!(
        agreed.uniji().map(|uniji| uniji.version),
        Some(uniji_protocol::initialize::protocol_version())
    );

    let id = client.request(method::LIST_SESSIONS, Value::Null).await;
    let (response_id, payload) = client.next_response().await;
    assert_eq!(response_id, Some(id));

    let result: ListSessionsResponse =
        serde_json::from_value(expect_result(payload)).expect("a sessions result");
    assert!(result.sessions.is_empty(), "a fresh daemon has no sessions");
}

#[tokio::test]
async fn a_list_cursor_is_invalid_params_over_a_real_socket() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;
    client.initialize(Profile::Client).await;

    client
        .request(method::LIST_SESSIONS, json!({"cursor": "c"}))
        .await;
    let (_, payload) = client.next_response().await;
    assert_eq!(expect_error(payload).code, error_code::INVALID_PARAMS);
}

#[tokio::test]
async fn the_response_is_a_well_formed_jsonrpc_envelope() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;
    client.initialize(Profile::Client).await;

    client.request(method::LIST_SESSIONS, Value::Null).await;
    // Raw JSON rather than `Envelope`, so the crate's decoder cannot agree with its own encoder.
    let line = tokio::time::timeout(Duration::from_secs(5), client.lines.next_line())
        .await
        .expect("in time")
        .expect("reads")
        .expect("a line");
    let raw: Value = serde_json::from_str(&line).expect("json");

    assert_eq!(raw["jsonrpc"], json!("2.0"));
    assert_eq!(raw["id"], json!(2));
    assert_eq!(
        raw["result"],
        json!({"sessions": [], "_meta": {"sh.uniji/sessionList": {"seq": 0}}})
    );
    assert!(raw.get("method").is_none(), "a response carries no method");
    assert!(raw.get("error").is_none(), "a result carries no error");
}

#[tokio::test]
async fn a_verb_before_initialize_is_refused_and_the_connection_is_not_promoted() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;

    client.request(method::LIST_SESSIONS, Value::Null).await;
    let (_, payload) = client.next_response().await;
    assert_eq!(
        expect_error(payload),
        RpcError::initialize_required(method::LIST_SESSIONS)
    );

    // Not promoted: an event broadcast now must not reach this connection.
    daemon
        .state
        .publish(uniji_protocol::event::Event::SessionDeleted(
            uniji_protocol::session::SessionDeletedNotification {
                session_id: "s1".to_string(),
            },
        ));
    tokio::time::sleep(Duration::from_millis(50)).await;

    // The *raw* next envelope: a reader that skips notifications would tolerate the very leak
    // this test catches.
    let id = client
        .request(
            method::INITIALIZE,
            serde_json::to_value(initialize_params(Profile::Client)).expect("encodes"),
        )
        .await;
    match client.next_envelope().await {
        Envelope::Response {
            id: Some(response_id),
            payload,
        } => {
            assert_eq!(response_id, id);
            let agreed: InitializeResponse =
                serde_json::from_value(expect_result(payload)).expect("decodes");
            assert_eq!(
                agreed.uniji().map(|uniji| uniji.version),
                Some(uniji_protocol::initialize::protocol_version())
            );
        }
        leaked => panic!("un-promoted connection was streamed {leaked:?}"),
    }
}

#[tokio::test]
async fn a_promoted_connection_receives_notifications() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;
    client.initialize(Profile::Client).await;

    // The daemon subscribes at promotion; give that a moment to land so the
    // broadcast is not sent into a subscriber-less channel.
    tokio::time::sleep(Duration::from_millis(50)).await;
    daemon.state.publish(deleted("s1"));

    let Envelope::Notification { method, params } = client.next_envelope().await else {
        panic!("a promoted client receives the broadcast as a notification");
    };
    assert_eq!(method, notification::SESSION_DELETED);
    let params = params.expect("carries params");
    assert_eq!(params["sessionId"], json!("s1"));
    assert_eq!(params["_meta"]["sh.uniji/seq"]["topic"], json!("sessions"));
}

fn deleted(session_id: &str) -> uniji_protocol::event::Event {
    uniji_protocol::event::Event::SessionDeleted(
        uniji_protocol::session::SessionDeletedNotification {
            session_id: session_id.to_string(),
        },
    )
}

#[tokio::test]
async fn a_repeated_initialize_sets_what_the_stream_carries() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;
    client.initialize(Profile::Client).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let say = async |session_id| {
        daemon.state.publish(deleted(session_id));
        tokio::time::sleep(Duration::from_millis(50)).await;
    };

    let acp = json!({"protocolVersion": 2, "info": {"name": "acp", "version": "0"}});
    client.request(method::INITIALIZE, acp).await;
    let Envelope::Response { payload, .. } = client.next_envelope().await else {
        panic!("the repeat is answered first");
    };
    expect_result(payload);
    say("unheard").await;

    let uniji = serde_json::to_value(initialize_params(Profile::Client)).expect("encodes");
    client.request(method::INITIALIZE, uniji).await;
    let Envelope::Response { payload, .. } = client.next_envelope().await else {
        panic!("an ACP client that set nothing up is streamed nothing");
    };
    expect_result(payload);
    say("heard").await;

    let Envelope::Notification { params, .. } = client.next_envelope().await else {
        panic!("the stream follows the latest initialize");
    };
    assert_eq!(params.expect("carries params")["sessionId"], json!("heard"));
}

#[tokio::test]
async fn a_trusted_initialize_succeeds_and_is_granted_session_list() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;

    let _agreed = client.initialize(Profile::Trusted).await;

    let id = client.request(method::LIST_SESSIONS, Value::Null).await;
    let (response_id, payload) = client.next_response().await;
    assert_eq!(response_id, Some(id));
    expect_result(payload);
}

#[tokio::test]
async fn a_different_version_is_refused_over_the_socket() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;

    let mut params = initialize_params(Profile::Client);
    uniji_protocol::meta::put(
        &mut params.meta,
        uniji_protocol::meta::key::INITIALIZE,
        &uniji_protocol::initialize::InitializeRequestMeta {
            version: Some(uniji_protocol::initialize::protocol_version().next_break()),
        },
    );
    client
        .request(
            method::INITIALIZE,
            serde_json::to_value(params).expect("encodes"),
        )
        .await;

    let (_, payload) = client.next_response().await;
    assert_eq!(
        expect_error(payload).code,
        error_code::UNSUPPORTED_PROTOCOL_VERSION
    );
}

#[tokio::test]
async fn an_acp_version_below_the_one_served_is_refused_and_the_connection_stays_open() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;

    client
        .request(method::INITIALIZE, json!({"protocolVersion": 1}))
        .await;
    let (_, payload) = client.next_response().await;
    let refused = expect_error(payload);
    assert_eq!(refused.code, error_code::UNSUPPORTED_ACP_VERSION);
    assert_eq!(
        refused.data,
        Some(json!({"requested": 1, "supported": [2]}))
    );

    client.request(method::LIST_SESSIONS, Value::Null).await;
    let (_, payload) = client.next_response().await;
    assert_eq!(
        expect_error(payload),
        uniji_protocol::RpcError::initialize_required(method::LIST_SESSIONS),
        "a refused initialize promotes nothing"
    );

    client.initialize(Profile::Client).await;
}

#[tokio::test]
async fn an_acp_version_above_the_one_served_is_answered_with_it() {
    let daemon = start_daemon().await;
    for params in [
        json!({"protocolVersion": 3, "info": {"name": "next", "version": "0"}}),
        json!({"protocolVersion": 65535, "info": 4, "capabilities": [], "_meta": 5}),
    ] {
        let mut client = Client::connect(&daemon).await;
        client.request(method::INITIALIZE, params).await;
        let (_, payload) = client.next_response().await;
        assert_eq!(expect_result(payload)["protocolVersion"], 2);
    }
}

#[tokio::test]
async fn a_malformed_acp_version_is_invalid_params() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;
    let info = json!({"name": "acp", "version": "0"});
    for params in [
        json!({"info": info}),
        json!({"protocolVersion": "2", "info": info}),
        json!({"protocolVersion": 65536, "info": info}),
    ] {
        client.request(method::INITIALIZE, params.clone()).await;
        let (_, payload) = client.next_response().await;
        assert_eq!(
            expect_error(payload).code,
            error_code::INVALID_PARAMS,
            "{params}"
        );
    }
}

/// The reply has to win the race against the process stopping — a client that
/// asked for a shutdown still needs its answer. Driven over a real socket
/// because the ordering only matters once a write has to be flushed.
///
/// `serve` runs on its own runtime, torn down the instant it returns, because
/// that is what the daemon process does: the connection task writing the reply
/// dies with it. On the shared test runtime the task simply lived on, and a
/// reply written a moment too late still arrived — which is exactly the loss
/// this is meant to catch.
#[tokio::test]
async fn shutdown_answers_even_though_serve_returning_kills_the_connection() {
    let daemon = prepare_daemon().await;
    let served = serve_until_shutdown(&daemon);
    wait_for_socket(&daemon.socket_path).await;

    let mut client = Client::connect(&daemon).await;
    client.initialize(Profile::Client).await;

    let id = client
        .request(uniji_protocol::daemon::method::SHUTDOWN, Value::Null)
        .await;
    let (response_id, payload) = client.next_response().await;
    assert_eq!(response_id, Some(id), "the asker gets its answer");
    assert_eq!(expect_result(payload), json!({}));

    served.join().expect("the daemon's runtime stops");

    assert!(
        unanswered_after_shutdown(&daemon.socket_path).await,
        "the daemon serves nothing after answering shutdown"
    );
}

/// Refused, or on Darwin queued and never accepted: a child another test spawns
/// between the listener's `socket()` and its `FD_CLOEXEC` keeps it open.
/// mio-1.2.5 src/sys/unix/uds/listener.rs, the non-Linux arm of `bind_addr`.
async fn unanswered_after_shutdown(socket: &std::path::Path) -> bool {
    let Ok(stream) = UnixStream::connect(socket).await else {
        return true;
    };
    let (read_half, mut write_half) = stream.into_split();
    let mut line = serde_json::to_string(&Envelope::request(
        RequestId::Number(1),
        method::INITIALIZE,
        serde_json::to_value(initialize_params(Profile::Client)).expect("encodes"),
    ))
    .expect("encodes");
    line.push('\n');
    let _ = write_half.write_all(line.as_bytes()).await;
    let mut lines = BufReader::new(read_half).lines();
    match tokio::time::timeout(Duration::from_secs(1), lines.next_line()).await {
        Ok(Ok(Some(_))) => false,
        Ok(_) | Err(_) => true,
    }
}

/// Serves on a dedicated runtime and drops it the moment `serve` returns,
/// aborting every task it still owns — the same fate process exit deals them.
fn serve_until_shutdown(daemon: &TestDaemon) -> std::thread::JoinHandle<()> {
    let (path, state) = (daemon.socket_path.clone(), daemon.state.clone());
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let _ = runtime.block_on(ipc::serve(path, state));
        runtime.shutdown_background();
    })
}

#[tokio::test]
async fn a_malformed_line_is_answered_with_a_parse_error() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;

    client
        .write_half
        .write_all(b"{not json\n")
        .await
        .expect("writes");

    let (id, payload) = client.next_response().await;
    assert_eq!(id, None, "an unparseable line has no recoverable id");
    assert_eq!(expect_error(payload).code, error_code::PARSE_ERROR);
}

#[tokio::test]
async fn well_formed_json_that_is_not_an_envelope_is_an_invalid_request() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;

    // Valid JSON, wrong shape — a different failure from unparseable bytes,
    // and the specification gives it a different code.
    client
        .write_half
        .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1}\n")
        .await
        .expect("writes");

    let (_, payload) = client.next_response().await;
    assert_eq!(expect_error(payload).code, error_code::INVALID_REQUEST);
}

impl Client {
    async fn send_raw(&mut self, bytes: &[u8]) {
        self.write_half.write_all(bytes).await.expect("writes");
    }

    async fn next_raw(&mut self) -> Value {
        let line = tokio::time::timeout(Duration::from_secs(5), self.lines.next_line())
            .await
            .expect("daemon answered in time")
            .expect("reads")
            .expect("daemon did not close the connection");
        serde_json::from_str(&line).expect("json")
    }
}

#[tokio::test]
async fn a_request_with_a_null_id_is_refused_and_the_connection_stays() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;

    client.initialize(Profile::Client).await;
    client
        .send_raw(b"{\"jsonrpc\":\"2.0\",\"id\":null,\"method\":\"session/list\"}\n")
        .await;
    let asked = client.request(method::LIST_SESSIONS, Value::Null).await;

    let refused = client.next_raw().await;
    assert_eq!(refused.get("id"), Some(&Value::Null), "{refused}");
    assert_eq!(refused["error"]["code"], json!(-32600), "{refused}");
    assert_eq!(refused["error"].get("data"), None, "{refused}");

    let served = client.next_raw().await;
    assert_eq!(served["id"], json!(asked), "{served}");
    assert_eq!(served["result"]["sessions"], json!([]));
}

#[tokio::test]
async fn a_connection_is_answered_with_acps_codes_where_acp_names_one() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;

    client
        .send_raw(b"{\"jsonrpc\":\"2.0\",\"method\":\"session/cancel\",\"params\":{\"sessionId\":\"ghost\"}}\n")
        .await;
    let early = client.request(method::LIST_SESSIONS, Value::Null).await;
    let refused = client.next_raw().await;
    assert_eq!(
        refused["id"],
        json!(early),
        "a notification before initialize is ignored: {refused}"
    );
    assert_eq!(refused["error"]["code"], json!(-32600));
    assert_eq!(
        refused["error"]["data"],
        json!({"reason": "initializeRequired"})
    );

    client.initialize(Profile::Client).await;
    let prompt = json!({"sessionId": "ghost", "prompt": [{"type": "text", "text": "hi"}]});
    client.request(method::PROMPT, prompt).await;
    let unknown = client.next_raw().await;
    assert_eq!(unknown["error"]["code"], json!(-32002));
    assert_eq!(unknown["error"]["data"], json!({"sessionId": "ghost"}));

    let again = serde_json::to_value(initialize_params(Profile::Client)).expect("encodes");
    client.request(method::INITIALIZE, again).await;
    let repeated = client.next_raw().await;
    assert_eq!(repeated["error"]["code"], json!(-32600));
    assert_eq!(
        repeated["error"]["data"],
        json!({"reason": "alreadyInitialized"})
    );
}

#[tokio::test]
async fn a_line_that_is_not_utf8_is_a_parse_error_and_the_connection_stays() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;

    client
        .send_raw(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"\xff\xfe\"}\n")
        .await;
    let (id, payload) = client.next_response().await;
    assert_eq!(id, None);
    assert_eq!(expect_error(payload).code, error_code::PARSE_ERROR);

    let _agreed = client.initialize(Profile::Client).await;
}

fn assert_refuses_a_batch(answer: &Value) {
    let members = answer.as_object().expect("one response, not an array");
    assert_eq!(members.get("id"), Some(&Value::Null), "{answer}");
    assert_eq!(
        answer["error"]["code"],
        json!(error_code::INVALID_REQUEST),
        "{answer}"
    );
    assert!(answer["error"].get("data").is_none(), "{answer}");
}

#[tokio::test]
async fn a_batch_is_refused_once_and_the_connection_stays() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;
    client.initialize(Profile::Client).await;

    let list = |id: i64| json!({"jsonrpc": "2.0", "id": id, "method": "session/list"});
    for batch in [
        json!([list(7), list(8)]),
        json!([{"jsonrpc": "2.0", "method": "x/ignored"}]),
        json!([1]),
        json!([]),
    ] {
        client.send_raw(format!("{batch}\n").as_bytes()).await;
        assert_refuses_a_batch(&client.next_raw().await);
    }

    let id = client.request(method::LIST_SESSIONS, Value::Null).await;
    let served = client.next_raw().await;
    assert_eq!(served["id"], serde_json::to_value(id).expect("encodes"));
    assert_eq!(served["result"]["sessions"], json!([]));
}

#[tokio::test]
async fn a_batch_before_initialize_is_refused_and_promotes_nothing() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon).await;

    let initialize = Envelope::request(
        RequestId::Number(1),
        method::INITIALIZE,
        serde_json::to_value(initialize_params(Profile::Client)).expect("encodes"),
    );
    for batch in [json!([initialize]), json!([])] {
        client.send_raw(format!("{batch}\n").as_bytes()).await;
        assert_refuses_a_batch(&client.next_raw().await);
    }

    client.request(method::LIST_SESSIONS, Value::Null).await;
    let (_, payload) = client.next_response().await;
    assert_eq!(
        expect_error(payload),
        RpcError::initialize_required(method::LIST_SESSIONS)
    );
    client.initialize(Profile::Client).await;
}

/// Events are broadcast throughout every handshake, so one that slipped in
/// ahead of the `initialize` result would be the first line read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_notification_precedes_the_initialize_result() {
    let daemon = start_daemon().await;
    let state = Arc::clone(&daemon.state);
    let flood = tokio::spawn(async move {
        loop {
            state.publish(uniji_daemon::extension::stub::changed());
            tokio::task::yield_now().await;
        }
    });

    for _ in 0..200 {
        let mut client = Client::connect(&daemon).await;
        let id = client
            .request(
                method::INITIALIZE,
                serde_json::to_value(initialize_params(Profile::Client)).expect("encodes"),
            )
            .await;
        let first = client.next_envelope().await;
        assert!(
            matches!(&first, Envelope::Response { id: Some(answered), .. } if *answered == id),
            "the first message after initialize was {first:?}"
        );
    }
    flood.abort();
}
