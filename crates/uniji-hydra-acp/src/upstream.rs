//! The translator's one connection to hydra-acp: JSON-RPC over its `/acp`
//! WebSocket, every inbound frame handed on in arrival order.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use futures::{Sink, SinkExt, Stream, StreamExt};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::Connector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderValue, StatusCode};
use tokio_tungstenite::tungstenite::{self, Message};
use uniji_server::serve::websocket_config;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// How a silently dead hydra is told from a quiet one: a ping every
/// `ping_every`, and the connection given up once nothing at all, pong
/// included, has arrived for `silent_for`. A turn the given-up connection
/// was carrying is taken as lost if no re-attach has found it within
/// `resume_within`.
#[derive(Debug, Clone, Copy)]
pub struct Liveness {
    /// How often a ping is sent.
    pub ping_every: Duration,
    /// How long a connection may hear nothing before it is given up.
    pub silent_for: Duration,
    /// How long a lost turn waits for a re-attach to find it.
    pub resume_within: Duration,
}

impl Default for Liveness {
    fn default() -> Self {
        Self {
            ping_every: Duration::from_secs(5),
            silent_for: Duration::from_secs(15),
            resume_within: Duration::from_secs(60),
        }
    }
}

pub(crate) const SUBPROTOCOL: &str = "acp.v1";
pub(crate) const TOKEN_PREFIX: &str = "hydra-acp-token.";

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error("hydra answered {code}: {message}")]
pub(crate) struct Failure {
    pub code: i64,
    pub message: String,
    pub data: Option<Value>,
}

/// The connection closed with the request unanswered: hydra may or may not
/// have acted on it.
#[derive(Debug, thiserror::Error)]
#[error("the hydra connection closed before answering")]
pub(crate) struct Closed;

/// `Refused` is hydra refusing the WebSocket upgrade, as it does a wrong token.
pub use uniji_server::pipe::{Refused, Unreachable};

#[derive(Debug)]
pub(crate) enum Frame {
    Notification {
        method: String,
        params: Value,
    },
    Request {
        id: Value,
        method: String,
        params: Value,
    },
    Response {
        id: u64,
        outcome: Result<Value, Failure>,
    },
}

/// Replies arrive here too: whoever drains it passes each to
/// [`Upstream::resolve`] only after the notifications ahead of it.
pub(crate) type Frames = mpsc::UnboundedReceiver<Frame>;

/// What hydra's `initialize` said it is.
#[derive(Debug, Clone, Default)]
pub(crate) struct Hello {
    pub name: Option<String>,
    pub version: Option<String>,
    /// `_meta["hydra-acp"].session.rewind`: `hydra-acp/session/rewind` is served.
    pub rewinds: bool,
    /// `_meta["hydra-acp"].session.fork`: `hydra-acp/session/fork` is served.
    pub fork: Option<ForkServed>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ForkServed {
    /// `mode: "synthesis"` is served.
    pub synthesis: bool,
}

type Waiter = oneshot::Sender<Result<Value, Failure>>;

pub(crate) struct Upstream {
    outbound: mpsc::UnboundedSender<Message>,
    /// Cleared by the reader before its frames channel closes, so a request
    /// made after the drainer saw the close fails instead of going unread.
    open: Arc<AtomicBool>,
    pending: Mutex<HashMap<u64, Waiter>>,
    next_id: AtomicU64,
}

impl Upstream {
    pub(crate) async fn connect(
        url: &str,
        token: &str,
        liveness: Liveness,
    ) -> Result<(Arc<Self>, Frames, Hello)> {
        let mut request = url.into_client_request().context("hydra url")?;
        let secure = request.uri().scheme_str() == Some("wss");
        uniji_server::credential::refuse_cleartext(
            secure,
            request.uri().host().unwrap_or_default(),
        )?;
        request.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            HeaderValue::from_str(&format!("{SUBPROTOCOL}, {TOKEN_PREFIX}{token}"))
                .context("hydra token")?,
        );
        let connector = if secure {
            Connector::Rustls(Arc::new(uniji_server::tls::client_config()?))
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
            tungstenite::Error::Http(response) => upgrade_refused(url, response.status()),
            tungstenite::Error::Protocol(_) => {
                anyhow!("hydra websocket handshake at {url}: {error}")
            }
            error => Unreachable(format!("connecting to hydra at {url}: {error}")).into(),
        })?;
        let (sink, stream) = socket.split();
        let (outbound, outbound_rx) = mpsc::unbounded_channel::<Message>();
        let (reading, read_ended) = oneshot::channel();
        tokio::spawn(write(sink, outbound_rx, liveness.ping_every, read_ended));
        let (frames_tx, mut frames) = mpsc::unbounded_channel();
        let open = Arc::new(AtomicBool::new(true));
        tokio::spawn(read(
            stream,
            frames_tx,
            liveness.silent_for,
            Arc::clone(&open),
            reading,
        ));
        let upstream = Arc::new(Self {
            outbound,
            open,
            pending: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
        });
        let id = upstream.send_request("initialize", initialize_params())?;
        let answered = async {
            while let Some(frame) = frames.recv().await {
                if let Frame::Response {
                    id: answered,
                    outcome,
                } = frame
                    && answered == id
                {
                    return Some(outcome);
                }
            }
            None
        };
        let outcome = tokio::time::timeout(REQUEST_TIMEOUT, answered)
            .await
            .map_err(|_| anyhow!("hydra did not answer initialize"))?
            .ok_or_else(|| anyhow!("hydra closed the connection before answering initialize"))?;
        let result = outcome.context("hydra refused initialize")?;
        let named = |key: &str| {
            result
                .pointer(&format!("/agentInfo/{key}"))
                .and_then(Value::as_str)
                .map(ToString::to_string)
        };
        let hello = Hello {
            name: named("name"),
            version: named("version"),
            rewinds: result.pointer("/_meta/hydra-acp/session/rewind").is_some(),
            fork: result
                .pointer("/_meta/hydra-acp/session/fork")
                .map(|fork| ForkServed {
                    synthesis: fork.get("synthesis") == Some(&Value::Bool(true)),
                }),
        };
        crate::version::check(hello.version.as_deref())?;
        Ok((upstream, frames, hello))
    }

    fn send_request(&self, method: &str, params: Value) -> Result<u64> {
        if !self.open.load(Ordering::Acquire) {
            return Err(anyhow!("the hydra connection is closed"));
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut frame = json!({"jsonrpc": "2.0", "id": id, "method": method});
        frame["params"] = params;
        self.outbound
            .send(Message::text(frame.to_string()))
            .map_err(|_| anyhow!("the hydra connection is closed"))?;
        Ok(id)
    }

    /// The id comes back before the reply, so the drainer can be told which
    /// reply ends what.
    pub(crate) fn start(&self, method: &str, params: Value) -> Result<Pending> {
        let (reply, answered) = oneshot::channel();
        let mut pending = self.lock_pending();
        let id = self.send_request(method, params)?;
        pending.insert(id, reply);
        Ok(Pending { id, answered })
    }

    /// Answers a request hydra sent this translator.
    pub(crate) fn answer(&self, id: Value, result: Value) -> Result<()> {
        self.reply(id, "result", result)
    }

    /// hydra reads `-32601` from a client as abstaining (`session.ts`,
    /// `isAbstention`), so a request this translator does not serve is not
    /// left waiting.
    pub(crate) fn refuse(&self, id: Value, code: i64, method: &str) -> Result<()> {
        self.fail(id, code, &format!("uniji-hydra does not serve {method}"))
    }

    /// Answers a request hydra sent this translator with an error.
    pub(crate) fn fail(&self, id: Value, code: i64, message: &str) -> Result<()> {
        self.reply(id, "error", json!({"code": code, "message": message}))
    }

    fn reply(&self, id: Value, key: &str, value: Value) -> Result<()> {
        let mut frame = json!({"jsonrpc": "2.0"});
        frame["id"] = id;
        frame[key] = value;
        self.outbound
            .send(Message::text(frame.to_string()))
            .map_err(|_| anyhow!("the hydra connection is closed"))
    }

    pub(crate) fn resolve(&self, id: u64, outcome: Result<Value, Failure>) {
        if let Some(waiter) = self.lock_pending().remove(&id) {
            let _ = waiter.send(outcome);
        }
    }

    /// Fails every request still waiting.
    pub(crate) fn abandon(&self) {
        self.lock_pending().clear();
    }

    fn lock_pending(&self) -> std::sync::MutexGuard<'_, HashMap<u64, Waiter>> {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

pub(crate) struct Pending {
    pub id: u64,
    answered: oneshot::Receiver<Result<Value, Failure>>,
}

impl Pending {
    pub(crate) async fn answer(self) -> Result<Value> {
        match tokio::time::timeout(REQUEST_TIMEOUT, self.answered).await {
            Ok(Ok(outcome)) => Ok(outcome?),
            Ok(Err(_)) => Err(Closed.into()),
            Err(_) => Err(anyhow!("hydra did not answer within {REQUEST_TIMEOUT:?}")),
        }
    }
}

/// Ends with the reader: a socket given up for silence is still open, and a
/// request written to it would wait on a reply nothing reads.
async fn write<S: Sink<Message> + Unpin>(
    mut sink: S,
    mut outbound: mpsc::UnboundedReceiver<Message>,
    ping_every: Duration,
    mut read_ended: oneshot::Receiver<()>,
) {
    let mut pings = tokio::time::interval(ping_every);
    pings.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    pings.tick().await;
    loop {
        let message = tokio::select! {
            _ = &mut read_ended => break,
            message = outbound.recv() => match message {
                Some(message) => message,
                None => break,
            },
            _ = pings.tick() => Message::Ping(Vec::new().into()),
        };
        if sink.send(message).await.is_err() {
            break;
        }
    }
    let _ = sink.close().await;
}

async fn read<R: Stream<Item = Result<Message, tungstenite::Error>> + Unpin>(
    mut stream: R,
    frames: mpsc::UnboundedSender<Frame>,
    silent_for: Duration,
    open: Arc<AtomicBool>,
    _reading: oneshot::Sender<()>,
) {
    loop {
        let message = match tokio::time::timeout(silent_for, stream.next()).await {
            Ok(Some(Ok(message))) => message,
            Ok(_) => break,
            Err(_) => {
                tracing::warn!("hydra sent nothing for {silent_for:?}; giving the connection up");
                break;
            }
        };
        let text = match message {
            Message::Text(text) => text,
            Message::Close(_) => break,
            _ => continue,
        };
        let Some(frame) = decode(&text) else { continue };
        if frames.send(frame).is_err() {
            break;
        }
    }
    open.store(false, Ordering::Release);
    tracing::info!("hydra connection closed");
}

/// Only 401 and 403 are hydra refusing the token; any other status is something else answering.
fn upgrade_refused(url: &str, status: StatusCode) -> anyhow::Error {
    if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        Refused(format!("hydra refused the connection at {url}: {status}")).into()
    } else {
        anyhow!("hydra answered {status} at {url}, not a WebSocket")
    }
}

fn initialize_params() -> Value {
    json!({
        "protocolVersion": 1,
        "clientCapabilities": {
            "fs": {"readTextFile": false, "writeTextFile": false},
            "terminal": false,
        },
        "clientInfo": {"name": "uniji-hydra", "version": env!("CARGO_PKG_VERSION")},
    })
}

fn decode(text: &str) -> Option<Frame> {
    let mut value = serde_json::from_str::<Value>(text).ok()?;
    let params = value.get_mut("params").map_or(Value::Null, Value::take);
    let method = value.get("method").and_then(Value::as_str);
    match (method, value.get("id")) {
        (Some(method), Some(id)) => Some(Frame::Request {
            id: id.clone(),
            method: method.to_string(),
            params,
        }),
        (Some(method), None) => Some(Frame::Notification {
            method: method.to_string(),
            params,
        }),
        (None, Some(id)) => {
            let id = id.as_u64()?;
            let outcome = match value.get_mut("error") {
                Some(error) => Err(Failure {
                    code: error.get("code").and_then(Value::as_i64).unwrap_or(0),
                    message: error
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                    data: error.get_mut("data").map(Value::take),
                }),
                None => Ok(value.get_mut("result").map_or(Value::Null, Value::take)),
            };
            Some(Frame::Response { id, outcome })
        }
        (None, None) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniji_server::pipe::OpenError;

    #[test]
    fn only_an_unauthorized_upgrade_refuses_the_token() {
        let refusal =
            |status| OpenError::from(upgrade_refused("wss://example-host:55514/acp", status));
        for status in [StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN] {
            assert!(matches!(refusal(status), OpenError::Refused(_)), "{status}");
        }
        for status in [StatusCode::NOT_FOUND, StatusCode::BAD_GATEWAY] {
            assert!(matches!(refusal(status), OpenError::Failed(_)), "{status}");
        }
    }

    #[test]
    fn frames_are_told_apart_by_method_and_id() {
        assert!(matches!(
            decode(r#"{"jsonrpc":"2.0","method":"session/update","params":{"a":1}}"#),
            Some(Frame::Notification { method, .. }) if method == "session/update"
        ));
        assert!(matches!(
            decode(r#"{"jsonrpc":"2.0","id":"p1","method":"session/request_permission","params":{}}"#),
            Some(Frame::Request { method, .. }) if method == "session/request_permission"
        ));
        assert!(matches!(
            decode(r#"{"jsonrpc":"2.0","id":3,"result":{"ok":true}}"#),
            Some(Frame::Response {
                id: 3,
                outcome: Ok(_)
            })
        ));
        let Some(Frame::Response {
            outcome: Err(failure),
            ..
        }) = decode(r#"{"jsonrpc":"2.0","id":4,"error":{"code":-32001,"message":"gone"}}"#)
        else {
            panic!("an error reply decodes as a failure");
        };
        assert_eq!(failure.code, -32001);
    }
}
