//! The translator's one connection to Hermes' TUI gateway: JSON-RPC over the
//! dashboard's `/api/ws`, replies matched by id and everything else handed on
//! in arrival order.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, anyhow};
use futures::{Sink, SinkExt, Stream, StreamExt};
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio_tungstenite::Connector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::tungstenite::{self, Message};
use uniji_protocol::envelope::error_code;
use uniji_server::serve::websocket_config;

use crate::login::Origin;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
const READY_TIMEOUT: Duration = Duration::from_secs(10);
const PING_EVERY: Duration = Duration::from_secs(15);
const SILENT_FOR: Duration = Duration::from_secs(45);
/// A socket given up may be one nothing drains, whose close would never flush.
const CLOSE_WITHIN: Duration = Duration::from_secs(1);
/// Hermes' "no window here shows this session": it settles the request only once
/// every attached client has said so, so another client's prompt is not pre-empted.
const NOT_SHOWN: i64 = 4404;

#[derive(Debug, thiserror::Error)]
pub(crate) enum GatewayError {
    #[error("Hermes answered {code}: {message}")]
    Rpc {
        code: i64,
        message: String,
        /// `error.data.reason`, the marker Hermes asks a client to act on rather than the message.
        reason: Option<String>,
        /// `error.data` whole: a refused `session.mutate` names the session's current fences there.
        data: Box<Value>,
    },
    #[error("the Hermes connection closed")]
    Closed,
    #[error("Hermes refused the socket: {0}")]
    Refused(String),
    #[error("{0}")]
    Unreachable(anyhow::Error),
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct GatewayEvent {
    pub kind: String,
    pub session_id: String,
    pub payload: Value,
    pub seq: Option<u64>,
    /// The admitted prompt a gateway's turn frame runs.
    pub admission: Option<String>,
    /// The gateway stamps a turn's frames with its `execution_generation` beside `seq`.
    pub generation: Option<u64>,
}

#[derive(Debug)]
pub(crate) enum Inbound {
    Event(GatewayEvent),
    Request {
        id: String,
        method: String,
        params: Value,
    },
    Closed(Option<String>),
}

/// One page of a stored conversation, read without attaching to it.
pub(crate) const TRANSCRIPT: &str = "session.transcript";
/// What the gateway's socket answers a method only the dashboard's own socket serves.
pub(crate) const UNKNOWN_METHOD: &str = "unknown_method";

type Waiter = oneshot::Sender<Result<Value, GatewayError>>;

pub(crate) struct Gateway {
    outbound: mpsc::UnboundedSender<Message>,
    open: Arc<AtomicBool>,
    pending: Arc<Mutex<HashMap<u64, Waiter>>>,
    next_id: AtomicU64,
    abandoned: Arc<Notify>,
    /// The profile each runtime of a named profile lives in, on a gateway serving several.
    routes: std::sync::Mutex<HashMap<String, String>>,
    pages: tokio::sync::OnceCell<bool>,
}

/// Opens the socket `url` names with `ticket`, waits for `gateway.ready`, and
/// announces that this connection answers server requests: without that the
/// agent is never asked for an approval.
pub(crate) async fn connect(
    url: &str,
    ticket: &str,
) -> Result<(Arc<Gateway>, mpsc::UnboundedReceiver<Inbound>), GatewayError> {
    let origin = Origin::parse(url).map_err(GatewayError::Unreachable)?;
    let socket_url = origin.socket_url(ticket);
    let request = socket_url
        .as_str()
        .into_client_request()
        .context("dashboard socket url")
        .map_err(GatewayError::Unreachable)?;
    let connector = if origin.secure {
        Connector::Rustls(Arc::new(
            uniji_server::tls::client_config().map_err(GatewayError::Unreachable)?,
        ))
    } else {
        Connector::Plain
    };
    let (socket, _) = tokio_tungstenite::connect_async_tls_with_config(
        request,
        Some(websocket_config()),
        false,
        Some(connector),
    )
    .await
    .map_err(|error| match error {
        tungstenite::Error::Http(response) => match response.status() {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                GatewayError::Refused(format!("{}", response.status()))
            }
            status => GatewayError::Unreachable(anyhow!(
                "the dashboard answered {status} at {url}, not a WebSocket"
            )),
        },
        error => {
            GatewayError::Unreachable(anyhow!("connecting to the dashboard at {url}: {error}"))
        }
    })?;
    let (sink, stream) = socket.split();
    let (outbound, outbound_rx) = mpsc::unbounded_channel();
    let (reading, read_ended) = oneshot::channel();
    tokio::spawn(write(sink, outbound_rx, read_ended));
    let abandoned = Arc::new(Notify::new());
    let (inbound_tx, mut inbound) = mpsc::unbounded_channel();
    let open = Arc::new(AtomicBool::new(true));
    let pending = Arc::new(Mutex::new(HashMap::new()));
    tokio::spawn(read(
        stream,
        inbound_tx,
        Arc::clone(&open),
        Arc::clone(&pending),
        reading,
        Arc::clone(&abandoned),
    ));
    let gateway = Arc::new(Gateway {
        outbound,
        open,
        pending,
        next_id: AtomicU64::new(1),
        abandoned,
        routes: std::sync::Mutex::new(HashMap::new()),
        pages: tokio::sync::OnceCell::new(),
    });
    let ready = async {
        loop {
            match inbound.recv().await {
                Some(Inbound::Event(event)) if event.kind == "gateway.ready" => return Ok(()),
                Some(Inbound::Closed(_)) | None => return Err(GatewayError::Closed),
                Some(_) => {}
            }
        }
    };
    tokio::time::timeout(READY_TIMEOUT, ready)
        .await
        .map_err(|_| GatewayError::Unreachable(anyhow!("Hermes sent no gateway.ready")))??;
    gateway
        .call("client.capabilities", json!({"server_requests": true}))
        .await?;
    Ok((gateway, inbound))
}

impl Gateway {
    pub(crate) fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    /// Names `profile` on every later call naming `runtime`: a multiplexed gateway answers a call
    /// naming no profile from the default one.
    pub(crate) fn route(&self, runtime: &str, profile: &str) {
        self.routes()
            .insert(runtime.to_string(), profile.to_string());
    }

    /// Lets go of `runtime`'s profile once the hub no longer holds it.
    pub(crate) fn unroute(&self, runtime: &str) {
        self.routes().remove(runtime);
    }

    fn routes(&self) -> std::sync::MutexGuard<'_, HashMap<String, String>> {
        self.routes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) async fn call(&self, method: &str, params: Value) -> Result<Value, GatewayError> {
        self.call_within(method, params, REQUEST_TIMEOUT).await
    }

    pub(crate) async fn call_within(
        &self,
        method: &str,
        params: Value,
        deadline: Duration,
    ) -> Result<Value, GatewayError> {
        let mut params = params;
        if params.get("profile").is_none()
            && let Some(profile) = params["session_id"]
                .as_str()
                .and_then(|runtime| self.routes().get(runtime).cloned())
        {
            params["profile"] = json!(profile);
        }
        let (reply, answered) = oneshot::channel();
        let id = {
            let mut pending = lock(&self.pending);
            if !self.open.load(Ordering::Acquire) {
                return Err(GatewayError::Closed);
            }
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            pending.insert(id, reply);
            id
        };
        let frame = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        if self
            .outbound
            .send(Message::text(frame.to_string()))
            .is_err()
        {
            lock(&self.pending).remove(&id);
            return Err(GatewayError::Closed);
        }
        match tokio::time::timeout(deadline, answered).await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(_)) => Err(GatewayError::Closed),
            Err(_) => {
                lock(&self.pending).remove(&id);
                Err(GatewayError::Unreachable(anyhow!(
                    "Hermes did not answer {method} within {deadline:?}"
                )))
            }
        }
    }

    /// Whether Hermes serves `session.transcript`, which 1.1.1 does not: asked once, with no
    /// session, which one that serves it refuses for its params.
    pub(crate) async fn pages_transcripts(&self) -> bool {
        let asked =
            self.pages
                .get_or_try_init(async || match self.call(TRANSCRIPT, json!({})).await {
                    Err(GatewayError::Rpc { code, reason, .. }) => Ok(code
                        != error_code::METHOD_NOT_FOUND
                        && reason.as_deref() != Some(UNKNOWN_METHOD)),
                    Ok(_) => Ok(true),
                    Err(error) => Err(error),
                });
        *asked.await.unwrap_or(&false)
    }

    /// Whether Hermes still answers on this socket within `deadline`; one that does not is
    /// given up at once rather than after the silence timeout, which counts only time awake.
    pub(crate) async fn probe(&self, deadline: Duration) -> bool {
        match self.call_within("gateway.ping", json!({}), deadline).await {
            Ok(_) | Err(GatewayError::Rpc { .. }) => true,
            Err(_) => {
                self.abandon();
                false
            }
        }
    }

    /// Closed here and now, so a caller reopens without waiting for the reader to notice.
    pub(crate) fn abandon(&self) {
        let mut waiting = lock(&self.pending);
        self.open.store(false, Ordering::Release);
        waiting.clear();
        drop(waiting);
        self.abandoned.notify_one();
    }

    /// Whether the socket still takes an answer.
    pub(crate) fn answer(&self, id: &str, result: Value) -> bool {
        self.is_open() && self.reply(id, "result", result)
    }

    /// A request this translator does not serve is declined at once, so it is not
    /// left waiting out its deadline when Uniji is the only client.
    pub(crate) fn refuse(&self, id: &str) {
        self.fail(id, NOT_SHOWN, "uniji-hermes does not show this request");
    }

    pub(crate) fn fail(&self, id: &str, code: i64, message: &str) {
        self.reply(id, "error", json!({"code": code, "message": message}));
    }

    fn reply(&self, id: &str, key: &str, value: Value) -> bool {
        let mut frame = json!({"jsonrpc": "2.0", "id": id});
        frame[key] = value;
        self.outbound.send(Message::text(frame.to_string())).is_ok()
    }
}

fn lock(pending: &Mutex<HashMap<u64, Waiter>>) -> std::sync::MutexGuard<'_, HashMap<u64, Waiter>> {
    pending
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Ends with the reader, even mid-send: a socket given up for silence is still open, and a
/// request written to it would wait on a reply nothing reads.
async fn write<S: Sink<Message> + Unpin>(
    mut sink: S,
    mut outbound: mpsc::UnboundedReceiver<Message>,
    mut read_ended: oneshot::Receiver<()>,
) {
    let mut pings = tokio::time::interval(PING_EVERY);
    pings.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    pings.tick().await;
    let mut ping = 0u64;
    loop {
        let message = tokio::select! {
            _ = &mut read_ended => break,
            message = outbound.recv() => match message {
                Some(message) => message,
                None => break,
            },
            _ = pings.tick() => {
                ping += 1;
                Message::text(
                    json!({"jsonrpc": "2.0", "id": format!("ping-{ping}"), "method": "gateway.ping", "params": {}})
                        .to_string(),
                )
            }
        };
        let sent = tokio::select! {
            _ = &mut read_ended => break,
            sent = sink.send(message) => sent,
        };
        if sent.is_err() {
            break;
        }
    }
    let _ = tokio::time::timeout(CLOSE_WITHIN, sink.close()).await;
}

async fn read<R: Stream<Item = Result<Message, tungstenite::Error>> + Unpin>(
    mut stream: R,
    inbound: mpsc::UnboundedSender<Inbound>,
    open: Arc<AtomicBool>,
    pending: Arc<Mutex<HashMap<u64, Waiter>>>,
    _reading: oneshot::Sender<()>,
    abandoned: Arc<Notify>,
) {
    let mut why = None;
    loop {
        let next = tokio::select! {
            () = abandoned.notified() => {
                why = Some("Hermes did not answer a probe".into());
                break;
            }
            next = tokio::time::timeout(SILENT_FOR, stream.next()) => next,
        };
        let message = match next {
            Ok(Some(Ok(message))) => message,
            Ok(Some(Err(error))) => {
                why = Some(error.to_string());
                break;
            }
            Ok(None) => break,
            Err(_) => {
                tracing::warn!("Hermes sent nothing for {SILENT_FOR:?}; giving the connection up");
                why = Some("Hermes went silent".into());
                break;
            }
        };
        let text = match message {
            Message::Text(text) => text,
            Message::Close(frame) => {
                why = frame.map(|frame| frame.reason.to_string());
                break;
            }
            _ => continue,
        };
        match decode(&text) {
            Some(Decoded::Reply(id, outcome)) => {
                if let Some(waiter) = lock(&pending).remove(&id) {
                    let _ = waiter.send(outcome);
                }
            }
            Some(Decoded::Inbound(frame)) => {
                if inbound.send(frame).is_err() {
                    break;
                }
            }
            None => {}
        }
    }
    let mut waiting = lock(&pending);
    open.store(false, Ordering::Release);
    waiting.clear();
    drop(waiting);
    let _ = inbound.send(Inbound::Closed(why));
    tracing::info!("Hermes connection closed");
}

enum Decoded {
    Reply(u64, Result<Value, GatewayError>),
    Inbound(Inbound),
}

fn decode(text: &str) -> Option<Decoded> {
    let mut value = serde_json::from_str::<Value>(text).ok()?;
    let method = value
        .get("method")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let id = value.get("id").cloned();
    match (method, id) {
        (Some(method), None) if method == "event" => {
            let params = value.get_mut("params")?.take();
            Some(Decoded::Inbound(Inbound::Event(GatewayEvent {
                kind: params.get("type")?.as_str()?.to_string(),
                session_id: params
                    .get("session_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                payload: params.get("payload").cloned().unwrap_or_else(|| json!({})),
                seq: params.get("seq").and_then(Value::as_u64),
                admission: params
                    .get("admission_id")
                    .and_then(Value::as_str)
                    .map(ToString::to_string),
                generation: params.get("execution_generation").and_then(Value::as_u64),
            })))
        }
        (Some(method), Some(id)) => Some(Decoded::Inbound(Inbound::Request {
            id: id
                .as_str()
                .map_or_else(|| id.to_string(), ToString::to_string),
            method,
            params: value.get_mut("params").map_or(Value::Null, Value::take),
        })),
        (None, Some(id)) => {
            let id = id.as_u64()?;
            let outcome = match value.get("error") {
                Some(error) => Err(GatewayError::Rpc {
                    code: error.get("code").and_then(Value::as_i64).unwrap_or(0),
                    message: error
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                    reason: error
                        .pointer("/data/reason")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    data: Box::new(error.get("data").cloned().unwrap_or_default()),
                }),
                None => Ok(value.get_mut("result").map_or(Value::Null, Value::take)),
            };
            Some(Decoded::Reply(id, outcome))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use futures::{SinkExt, StreamExt};
    use insta::assert_json_snapshot;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::Message;

    use super::*;
    use crate::snapshot;

    type Frames = Arc<Mutex<Vec<Value>>>;

    fn ready() -> Value {
        json!({"jsonrpc": "2.0", "method": "event", "params": {"type": "gateway.ready", "payload": {}}})
    }

    fn result(id: &Value) -> Value {
        json!({"jsonrpc": "2.0", "id": id, "result": {}})
    }

    async fn hermes(
        mut script: impl FnMut(&Value) -> Vec<Value> + Send + 'static,
    ) -> (String, Frames) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("addr"));
        let frames = Frames::default();
        let recorded = Arc::clone(&frames);
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept");
            let mut socket = tokio_tungstenite::accept_async(stream)
                .await
                .expect("upgrade");
            socket
                .send(Message::text(ready().to_string()))
                .await
                .expect("ready");
            while let Some(Ok(Message::Text(text))) = socket.next().await {
                let frame: Value = serde_json::from_str(&text).expect("json");
                recorded.lock().expect("frames").push(frame.clone());
                for reply in script(&frame) {
                    socket
                        .send(Message::text(reply.to_string()))
                        .await
                        .expect("reply");
                }
            }
        });
        (url, frames)
    }

    fn answer_everything(frame: &Value) -> Vec<Value> {
        vec![result(&frame["id"])]
    }

    #[tokio::test]
    async fn capabilities_are_sent_after_ready_and_before_any_call() {
        let (url, frames) = hermes(answer_everything).await;

        let (gateway, _) = connect(&url, "t1").await.expect("connect");
        gateway.call("session.list", json!({})).await.expect("call");

        let frames = frames.lock().expect("frames");
        let methods: Vec<_> = frames.iter().map(|frame| frame["method"].clone()).collect();
        assert_eq!(
            methods,
            [json!("client.capabilities"), json!("session.list")]
        );
        assert_eq!(frames[0]["params"], json!({"server_requests": true}));
    }

    #[tokio::test]
    async fn a_gateway_that_answers_passes_its_probe() {
        let (url, _) = hermes(answer_everything).await;
        let (gateway, _) = connect(&url, "t1").await.expect("connect");

        assert!(gateway.probe(Duration::from_millis(500)).await);
        assert!(gateway.is_open());
    }

    #[tokio::test]
    async fn a_gateway_gone_silent_fails_its_probe_and_closes_at_once() {
        let (url, _) = hermes(|frame| {
            if frame["method"] == "client.capabilities" {
                answer_everything(frame)
            } else {
                vec![]
            }
        })
        .await;
        let (gateway, mut inbound) = connect(&url, "t1").await.expect("connect");

        assert!(!gateway.probe(Duration::from_millis(100)).await);

        assert!(!gateway.is_open());
        let closed = tokio::time::timeout(Duration::from_secs(1), inbound.recv())
            .await
            .expect("closed well before SILENT_FOR");
        assert!(
            matches!(&closed, Some(Inbound::Closed(Some(why))) if why.contains("probe")),
            "{closed:?}"
        );
    }

    #[tokio::test]
    async fn answers_out_of_order_reach_their_callers() {
        let mut held = None;
        let (url, _) = hermes(move |frame| match frame["method"].as_str() {
            Some("first") => {
                held = Some(frame["id"].clone());
                vec![]
            }
            Some("second") => {
                let mut late = result(held.as_ref().expect("first came first"));
                late["result"] = json!("first answer");
                let mut early = result(&frame["id"]);
                early["result"] = json!("second answer");
                vec![early, late]
            }
            _ => answer_everything(frame),
        })
        .await;
        let (gateway, _) = connect(&url, "t1").await.expect("connect");

        let first = tokio::spawn({
            let gateway = Arc::clone(&gateway);
            async move { gateway.call("first", json!({})).await }
        });
        tokio::task::yield_now().await;
        let second = gateway.call("second", json!({})).await.expect("second");

        assert_eq!(second, json!("second answer"));
        assert_eq!(
            first.await.expect("join").expect("first"),
            json!("first answer")
        );
    }

    #[tokio::test]
    async fn an_event_without_payload_reads_as_empty() {
        let (url, _) = hermes(|frame| {
            if frame["method"] == "go" {
                vec![json!({"jsonrpc": "2.0", "method": "event", "params": {
                    "type": "message.start", "session_id": "a1b2c3d4", "seq": 7
                }})]
            } else {
                answer_everything(frame)
            }
        })
        .await;
        let (gateway, mut inbound) = connect(&url, "t1").await.expect("connect");
        let _ = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            gateway.call("go", json!({})),
        )
        .await;

        let Some(Inbound::Event(event)) = inbound.recv().await else {
            panic!("expected an event");
        };
        assert_eq!(event.kind, "message.start");
        assert_eq!(event.session_id, "a1b2c3d4");
        assert_eq!(event.payload, json!({}));
        assert_eq!(event.seq, Some(7));
    }

    #[tokio::test]
    async fn a_server_request_arrives_as_a_request_and_is_answered_by_id() {
        let (url, frames) = hermes(|frame| {
            if frame["method"] == "go" {
                vec![json!({"jsonrpc": "2.0", "id": "srq-1", "method": "approval", "params": {"session_id": "a1"}})]
            } else {
                answer_everything(frame)
            }
        })
        .await;
        let (gateway, mut inbound) = connect(&url, "t1").await.expect("connect");
        let _ = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            gateway.call("go", json!({})),
        )
        .await;

        let Some(Inbound::Request { id, method, params }) = inbound.recv().await else {
            panic!("expected a request");
        };
        assert_eq!((id.as_str(), method.as_str()), ("srq-1", "approval"));
        assert_eq!(params["session_id"], "a1");
        gateway.answer(&id, json!({"choice": "once", "all": false}));
        gateway.refuse("srq-2");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let frames = frames.lock().expect("frames");
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(frames[frames.len() - 2]);
        assert_eq!(frames[frames.len() - 1]["error"]["code"], 4404);
    }
}
