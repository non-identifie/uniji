//! A hub against a fake dashboard playing the recorded tape, served as a real one is.

#![allow(
    dead_code,
    reason = "each test binary compiles this module; not all call it"
)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use uniji_protocol::initialize::InitializeRequestExt;

use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use uniji_hermes::testing::FakeHermes;
use uniji_hermes::{Hub, Login};
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::event::Event;
use uniji_protocol::permission::PermissionRequestedNotification;
use uniji_protocol::prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt};
use uniji_protocol::sequence::Seq;
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, OpenSessionRequest, OpenSessionResponse, SessionInfo,
};
use uniji_server::backend::{Emitted, Withdrawal};
use uniji_server::snapshot::SnapshotHold;

pub(crate) const TAPE: &str = include_str!("../fixtures/recorded.tape.jsonl");
/// The same recording on Hermes 1.0.0, over the socket the dashboard relays to the gateway.
pub(crate) const RELAY_TAPE: &str = include_str!("../fixtures/recorded-relay.tape.jsonl");
pub(crate) const USERNAME: &str = "operator";
pub(crate) const PASSWORD: &str = "secret";
pub(crate) const HANG_GUARD: Duration = Duration::from_secs(120);

pub(crate) type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(crate) fn snapshots() -> insta::Settings {
    let mut settings = insta::Settings::clone_current();
    settings.set_omit_expression(true);
    settings.set_snapshot_path("snapshots");
    settings
}

/// The stored id of the session the tape was recorded in.
pub(crate) fn session() -> String {
    let header: Value = serde_json::from_str(TAPE.lines().next().expect("a header")).expect("json");
    header["session"].as_str().expect("session").to_string()
}

pub(crate) async fn connected() -> (FakeHermes, Arc<Hub>) {
    connected_to(TAPE).await
}

/// Connected to a dashboard that serves its `/api/fs` routes, with `root` as its default
/// directory.
pub(crate) async fn connected_with_root(root: &str) -> (FakeHermes, Arc<Hub>) {
    let fake = FakeHermes::start(USERNAME, PASSWORD).await;
    fake.set_default_cwd(root);
    connected_on(fake, TAPE).await
}

pub(crate) async fn connected_to(tape: &str) -> (FakeHermes, Arc<Hub>) {
    connected_on(FakeHermes::start(USERNAME, PASSWORD).await, tape).await
}

pub(crate) fn login(url: String, password: &str) -> Login {
    Login {
        url,
        username: USERNAME.into(),
        password: password.into(),
    }
}

pub(crate) async fn connected_on(fake: FakeHermes, tape: &str) -> (FakeHermes, Arc<Hub>) {
    fake.play(tape);
    let hub = Hub::connect(login(fake.url(), PASSWORD))
        .await
        .expect("connects");
    (fake, hub)
}

pub(crate) async fn served(hub: Arc<Hub>) -> Client {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let port = listener.local_addr().expect("bound").port();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(uniji_server::serve::connection(
                stream,
                Arc::clone(&hub),
                None,
            ));
        }
    });
    let (client, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}"))
        .await
        .expect("connects");
    client
}

/// A served client past `initialize`, as a client.
pub(crate) async fn handshaken(hub: Arc<Hub>) -> Client {
    let mut client = served(hub).await;
    let initialize =
        serde_json::to_value(uniji_protocol::initialize::InitializeRequest::uniji_client(
            uniji_protocol::initialize::Implementation::new("uniji-test", "0.0.0"),
        ))
        .expect("serialises");
    let initialized = call(&mut client, 0, "initialize", initialize).await;
    assert!(initialized.get("result").is_some(), "{initialized}");
    client
}

/// Makes `session` active on the client's connection, as a client must before prompting it.
pub(crate) async fn resumed(client: &mut Client, id: u64, session: &str) {
    let resumed = call(client, id, "session/resume", json!({"sessionId": session})).await;
    assert!(resumed.get("result").is_some(), "{resumed}");
}

/// The reply to the request, skipping the notifications ahead of it.
pub(crate) async fn call(client: &mut Client, id: u64, method: &str, params: Value) -> Value {
    let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
    client
        .send(Message::text(request.to_string()))
        .await
        .expect("sent");
    loop {
        let frame = tokio::time::timeout(HANG_GUARD, client.next())
            .await
            .expect("an answer")
            .expect("open")
            .expect("read");
        let Message::Text(text) = frame else { continue };
        let reply: Value = serde_json::from_str(&text).expect("json");
        if reply["id"] == id {
            return reply;
        }
    }
}

/// Every event up to and including the turn's end.
pub(crate) async fn until_turn_end(
    events: &mut broadcast::Receiver<Emitted>,
) -> Vec<(Event, Option<Seq>)> {
    let mut heard = Vec::new();
    loop {
        let (event, seq) = tokio::time::timeout(HANG_GUARD, events.recv())
            .await
            .expect("the turn ends")
            .expect("open");
        let ended = event.turn_end().is_some();
        heard.push((event, seq));
        if ended {
            return heard;
        }
    }
}

pub(crate) async fn until_running(hub: &Hub) {
    for _ in 0..200 {
        if opened(hub).await.state == uniji_protocol::session::SessionState::Running {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the turn never started");
}

pub(crate) async fn open(hub: &Hub, session_id: &str) -> Result<Value, RpcError> {
    hub.open_session(
        OpenSessionRequest {
            session_id: session_id.into(),
            limit: None,
        },
        &SnapshotHold::none(),
    )
    .await
}

pub(crate) async fn opened(hub: &Hub) -> OpenSessionResponse {
    let opened = open(hub, &session()).await.expect("opens");
    serde_json::from_value(opened).expect("a session/open result")
}

pub(crate) async fn listed(hub: &Hub) -> Vec<SessionInfo> {
    let listed = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("a session/list result")
        .sessions
}

/// The recorded session's `state` on its listed row, as sent.
pub(crate) async fn status_of(hub: &Hub) -> Option<Value> {
    let listed = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    listed["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .find(|row| row["sessionId"] == json!(session()))
        .map(|row| row["_meta"]["sh.uniji/session"]["state"].clone())
}

pub(crate) async fn prompt(hub: &Hub, text: &str) {
    hub.prompt(PromptRequest::text(session(), text), Withdrawal::never())
        .await
        .expect("accepted");
}

pub(crate) fn spawn_prompt(
    hub: &Arc<Hub>,
    text: &str,
    withdrawal: Withdrawal,
) -> JoinHandle<Result<Value, RpcError>> {
    let hub = Arc::clone(hub);
    let request = PromptRequest::text(session(), text);
    tokio::spawn(async move { hub.prompt(request, withdrawal).await })
}

pub(crate) async fn prompt_and_finish(hub: &Hub, text: &str) {
    let mut events = hub.events();
    prompt(hub, text).await;
    until_turn_end(&mut events).await;
}

/// The content blocks a `user_message` records.
pub(crate) fn content(body: &EntryBody) -> Value {
    let EntryBody::UserMessage(message) = body else {
        panic!("not a user message: {body:?}");
    };
    serde_json::to_value(&message.content).expect("content as JSON")
}

/// `text`, then the link the tests send beside it.
pub(crate) fn text_and_spec(text: &str) -> Value {
    json!([
        {"type": "text", "text": text},
        {"type": "resource_link", "name": "spec", "uri": "https://example.com/spec"},
    ])
}

pub(crate) fn steer_with(text: &str) -> PromptRequest {
    PromptRequest::text(session(), text).steering()
}

pub(crate) fn cancel_params() -> CancelSessionNotification {
    CancelSessionNotification::new(session())
}

/// Every event up to and including the first the picker accepts.
pub(crate) async fn until<T>(
    events: &mut broadcast::Receiver<Emitted>,
    mut pick: impl FnMut(&Event) -> Option<T>,
) -> T {
    loop {
        let (event, _) = tokio::time::timeout(HANG_GUARD, events.recv())
            .await
            .expect("the event arrives")
            .expect("open");
        if let Some(found) = pick(&event) {
            return found;
        }
    }
}

/// The turn is running its shell call: the tape's `tool.start` has been folded.
pub(crate) async fn until_tool_call(events: &mut broadcast::Receiver<Emitted>) {
    until(events, |event| match event {
        Event::TranscriptEntry(entry)
            if matches!(entry.entry.body, EntryBody::ToolCallUpdate(_)) =>
        {
            Some(())
        }
        _ => None,
    })
    .await;
}

pub(crate) fn user_messages(entries: &[TranscriptEntry]) -> Vec<&TranscriptEntry> {
    entries
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::UserMessage(_)))
        .collect()
}

/// The tape without the frames of the given event kind.
pub(crate) fn tape_without(kind: &str) -> String {
    TAPE.lines()
        .filter(|line| {
            let line: Value = serde_json::from_str(line).expect("tape line");
            line["frame"]["params"]["type"] != kind
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The runtime id Hermes gave the recorded session on resume.
pub(crate) fn runtime() -> String {
    let mut asked = HashMap::new();
    TAPE.lines()
        .skip(1)
        .map(|line| serde_json::from_str::<Value>(line).expect("tape line"))
        .find_map(|line| {
            let frame = &line["frame"];
            let id = frame["id"].to_string();
            if line["dir"] == "out" {
                asked.insert(id, frame["method"].clone());
                return None;
            }
            (asked.get(&id).and_then(Value::as_str) == Some("session.resume"))
                .then(|| {
                    frame["result"]["session_id"]
                        .as_str()
                        .map(ToString::to_string)
                })
                .flatten()
        })
        .expect("a resume result")
}

/// A session whose next prompt is the tape's third: a shell call, then the interrupt.
pub(crate) async fn interruptible(tape: &str) -> (FakeHermes, Arc<Hub>) {
    let (fake, hub) = connected_to(tape).await;
    fake.skip("prompt.submit", 2);
    opened(&hub).await;
    (fake, hub)
}

/// An event frame Hermes would push for the recorded session, past every seq on the tape.
pub(crate) fn event_frame(kind: &str, payload: &Value, seq: u64) -> Value {
    json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": kind, "session_id": runtime(), "payload": payload, "seq": 1000 + seq
    }})
}

/// Every frame pushed before this call has been folded once it returns.
pub(crate) async fn until_folded(
    fake: &FakeHermes,
    events: &mut broadcast::Receiver<Emitted>,
    seq: u64,
) {
    fake.push(event_frame(
        "session.usage",
        &json!({"usage": {"context_used": 10, "context_max": 100}}),
        seq,
    ));
    until(events, |event| {
        matches!(event, Event::SessionUsageChanged(_)).then_some(())
    })
    .await;
}

pub(crate) fn push_turn_end(fake: &FakeHermes, seq: u64) {
    fake.push(event_frame(
        "message.complete",
        &json!({"status": "complete"}),
        seq,
    ));
}

pub(crate) fn approval(choices: &[&str]) -> Value {
    json!({
        "session_id": runtime(),
        "request_id": "req-1",
        "command": "rm -rf /tmp/scratch",
        "description": "Delete a directory",
        "choices": choices,
    })
}

pub(crate) fn asked_by(
    fake: &Arc<FakeHermes>,
    id: &'static str,
    method: &'static str,
    params: Value,
) -> JoinHandle<Value> {
    let fake = Arc::clone(fake);
    tokio::spawn(async move { fake.ask(id, method, params).await })
}

pub(crate) async fn requested(
    events: &mut broadcast::Receiver<Emitted>,
) -> PermissionRequestedNotification {
    until(events, |event| match event {
        Event::PermissionRequested(asked) => Some(asked.clone()),
        _ => None,
    })
    .await
}

/// Waits until the translator has answered Hermes' request `id`.
pub(crate) async fn until_reply(fake: &FakeHermes, id: &str) {
    tokio::time::timeout(HANG_GUARD, async {
        while !fake.replies().iter().any(|(_, reply)| reply["id"] == id) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the reply arrives");
}

/// The params of every `method` request the translator sent, in order.
pub(crate) fn sent(fake: &FakeHermes, method: &str) -> Vec<Value> {
    fake.requests()
        .into_iter()
        .filter(|request| request["method"] == method)
        .map(|request| request["params"].clone())
        .collect()
}

/// The method of every request the translator sent, in order.
pub(crate) fn methods(fake: &FakeHermes) -> Vec<String> {
    fake.requests()
        .iter()
        .filter_map(|request| request["method"].as_str().map(ToString::to_string))
        .collect()
}

/// Waits until the fake has seen `count` requests of `method`.
pub(crate) async fn seen(fake: &FakeHermes, method: &str, count: usize) {
    tokio::time::timeout(HANG_GUARD, async {
        while sent(fake, method).len() < count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the request arrives");
}

/// The rows the tape's `session.list` answers.
pub(crate) fn taped_rows() -> Vec<Value> {
    TAPE.lines()
        .skip(1)
        .map(|line| serde_json::from_str::<Value>(line).expect("tape line"))
        .find_map(|line| line["frame"]["result"]["sessions"].as_array().cloned())
        .expect("a session.list result")
}

static SEQ: AtomicU64 = AtomicU64::new(1_000_000);

pub(crate) fn turn_event(kind: &str, payload: &Value) -> Value {
    json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": kind, "session_id": runtime(), "payload": payload,
        "seq": SEQ.fetch_add(1, Ordering::Relaxed)
    }})
}

/// Answers the next submit with `answer`, its turn starting and ending ahead of it.
pub(crate) fn answer_turn(fake: &FakeHermes, answer: Value) {
    fake.answer_next_behind(
        "prompt.submit",
        vec![
            turn_event("message.start", &json!({})),
            turn_event(
                "message.complete",
                &json!({"status": "complete", "text": "ok"}),
            ),
        ],
        Ok(answer),
    );
}

/// The tape as the gateway's own socket answers it: its resume names the runtime's
/// `execution_generation`.
pub(crate) fn relayed(tape: &str, generation: u64) -> String {
    let mut lines = tape.lines();
    let header = lines.next().expect("a header").to_string();
    std::iter::once(header)
        .chain(lines.map(|line| {
            let mut line: Value = serde_json::from_str(line).expect("tape line");
            if line["frame"]["result"].get("messages").is_some() {
                line["frame"]["result"]["execution_generation"] = json!(generation);
            }
            line.to_string()
        }))
        .collect::<Vec<_>>()
        .join("\n")
}
