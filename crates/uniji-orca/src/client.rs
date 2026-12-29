//! One authenticated socket to an Orca host: the E2EE v2 handshake, then requests and streams in
//! Orca's own envelopes, which are not JSON-RPC. The Orca backend page § Wire

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::{SinkExt as _, StreamExt as _};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::e2ee::{ClientHandshake, Direction, Framer, Ready, ReadyError, random32};
use crate::pairing::Pairing;
use crate::version::{self, Incompatible};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// How long each step of connecting may wait on the host.
pub(crate) const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);

/// How often an open socket is pinged, and how long it may stay silent. `remote-runtime-socket-liveness.ts`
const PING_EVERY: Duration = Duration::from_secs(10);
const SILENCE: Duration = Duration::from_secs(25);

pub(crate) async fn bounded<T>(
    step: &'static str,
    work: impl Future<Output = T>,
) -> Result<T, ConnectError> {
    tokio::time::timeout(HANDSHAKE_TIMEOUT, work)
        .await
        .map_err(|_| ConnectError::TimedOut { step })
}

/// Why a connection to an Orca host did not open.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ConnectError {
    /// Nothing answered at the pairing link's endpoint.
    #[error("Orca did not answer at {endpoint}: {message}")]
    Unreachable {
        /// The address dialled.
        endpoint: String,
        /// The transport's error.
        message: String,
    },
    /// Another host, or one re-keyed since pairing.
    #[error("the Orca host's key {found} is not the paired key {pinned}")]
    HostKeyMismatch {
        /// The key the link pinned.
        pinned: String,
        /// The key the host's `e2ee_ready` named.
        found: String,
    },
    /// Sealed as `e2ee_error` before the host closes with 4001: a revoked or unknown token gets
    /// `unauthorized`.
    #[error("Orca refused this device ({code})")]
    Unauthorized {
        /// The `error.code` the host sealed.
        code: String,
    },
    /// Closed during the handshake with no sealed reason.
    #[error("Orca closed the connection: {code} {reason}")]
    Closed {
        /// The WebSocket close code, 4001 for a handshake Orca refused.
        code: u16,
        /// The close reason the host gave.
        reason: String,
    },
    /// The host stopped answering partway through connecting.
    #[error("Orca sent nothing for {HANDSHAKE_TIMEOUT:?} while connecting: {step}")]
    TimedOut {
        /// What was awaited.
        step: &'static str,
    },
    /// The host is outside the range this crate was read against.
    #[error(transparent)]
    Incompatible(#[from] Incompatible),
    /// The host answered something this crate cannot read.
    #[error("Orca answered something unreadable: {0}")]
    Protocol(String),
}

impl From<ReadyError> for ConnectError {
    fn from(error: ReadyError) -> Self {
        match error {
            ReadyError::HostKeyMismatch { pinned, found } => {
                Self::HostKeyMismatch { pinned, found }
            }
            ReadyError::Malformed(_) => Self::Protocol(error.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{method}: {code} {message}")]
pub(crate) struct RequestError {
    pub(crate) method: String,
    pub(crate) code: String,
    pub(crate) message: String,
}

impl RequestError {
    fn closed(method: &str) -> Self {
        Self {
            method: method.into(),
            code: "closed".into(),
            message: "the Orca connection closed".into(),
        }
    }

    pub(crate) fn from_reply(method: &str, reply: &Value) -> Self {
        Self {
            method: method.into(),
            code: reply["error"]["code"]
                .as_str()
                .unwrap_or("unknown")
                .to_string(),
            message: reply["error"]["message"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
        }
    }
}

#[derive(Default)]
struct Routes {
    replies: HashMap<String, oneshot::Sender<Value>>,
    streams: HashMap<String, mpsc::UnboundedSender<Value>>,
}

impl std::fmt::Debug for Routes {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Routes")
            .field("replies", &self.replies.len())
            .field("streams", &self.streams.len())
            .finish()
    }
}

fn locked(routes: &Mutex<Routes>) -> MutexGuard<'_, Routes> {
    routes.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A request's place among the replies awaited, given up when the request ends or is dropped.
struct Awaited<'a> {
    routes: &'a Mutex<Routes>,
    id: &'a str,
}

impl Drop for Awaited<'_> {
    fn drop(&mut self) {
        locked(self.routes).replies.remove(self.id);
    }
}

/// Dropping it closes the socket.
pub(crate) struct Connection {
    device_token: String,
    outgoing: mpsc::UnboundedSender<String>,
    routes: Arc<Mutex<Routes>>,
    next_id: AtomicU64,
    closed: Arc<AtomicBool>,
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Connection")
            .field("closed", &self.is_closed())
            .finish_non_exhaustive()
    }
}

impl Connection {
    pub(crate) async fn open(
        pairing: &Pairing,
        capabilities: &[&str],
    ) -> Result<Self, ConnectError> {
        let (mut socket, _) = bounded("the WebSocket upgrade", connect_async(&pairing.endpoint))
            .await?
            .map_err(|error| ConnectError::Unreachable {
                endpoint: pairing.endpoint.clone(),
                message: error.to_string(),
            })?;
        let random = |_| ConnectError::Protocol("no system randomness".into());
        let handshake = ClientHandshake::new(
            pairing.host_key,
            random32().map_err(random)?,
            random32().map_err(random)?,
        );
        send(&mut socket, json!(handshake.hello()).to_string()).await?;
        let ready: Ready =
            serde_json::from_str(&bounded("e2ee_ready", next_text(&mut socket)).await??)
                .map_err(|error| ConnectError::Protocol(format!("e2ee_ready: {error}")))?;
        let schedule = handshake.accept(&ready)?;
        let mut sealer = Framer::new(&schedule, Direction::ToHost);
        let mut opener = Framer::new(&schedule, Direction::ToClient);
        let auth = json!({
            "type": "e2ee_auth",
            "v": 2,
            "transcriptHashB64": schedule.transcript_hash_b64(),
            "deviceToken": pairing.device_token,
            "clientCapabilities": capabilities,
        });
        send(&mut socket, sealer.seal_text(&auth.to_string())).await?;
        let reply = opener
            .open_text(&bounded("the auth reply", next_text(&mut socket)).await??)
            .ok_or_else(|| ConnectError::Protocol("an auth reply that does not open".into()))?;
        let reply: Value = serde_json::from_str(&reply)
            .map_err(|error| ConnectError::Protocol(format!("auth reply: {error}")))?;
        if reply["type"] != "e2ee_authenticated"
            || reply["transcriptHashB64"] != schedule.transcript_hash_b64()
        {
            return Err(
                match (reply["type"].as_str(), reply["error"]["code"].as_str()) {
                    (Some("e2ee_error"), Some(code)) => ConnectError::Unauthorized {
                        code: code.to_string(),
                    },
                    _ => ConnectError::Protocol(
                        "an auth reply that neither accepts nor refuses this device".into(),
                    ),
                },
            );
        }
        Ok(Self::run(
            socket,
            sealer,
            opener,
            pairing.device_token.clone(),
        ))
    }

    fn run(socket: Socket, mut sealer: Framer, mut opener: Framer, device_token: String) -> Self {
        let (mut sink, mut stream) = socket.split();
        let (outgoing, mut queued) = mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let mut pings =
                tokio::time::interval_at(tokio::time::Instant::now() + PING_EVERY, PING_EVERY);
            loop {
                let message = tokio::select! {
                    queued = queued.recv() => match queued {
                        Some(text) => Message::text(sealer.seal_text(&text)),
                        None => break,
                    },
                    _ = pings.tick() => Message::Ping(Vec::new().into()),
                };
                if sink.send(message).await.is_err() {
                    break;
                }
            }
            let _ = sink.close().await;
        });
        let routes = Arc::new(Mutex::new(Routes::default()));
        let read_routes = Arc::clone(&routes);
        let closed = Arc::new(AtomicBool::new(false));
        let read_closed = Arc::clone(&closed);
        tokio::spawn(async move {
            while let Ok(Some(Ok(message))) = tokio::time::timeout(SILENCE, stream.next()).await {
                let Message::Text(text) = message else {
                    continue;
                };
                let Some(plaintext) = opener.open_text(&text) else {
                    tracing::warn!("an Orca frame does not open; closing, since no later one can");
                    break;
                };
                match serde_json::from_str::<Value>(&plaintext) {
                    Ok(frame) => route(&read_routes, frame),
                    Err(error) => tracing::warn!("dropped an unreadable Orca frame: {error}"),
                }
            }
            let mut routes = locked(&read_routes);
            read_closed.store(true, Ordering::Release);
            routes.replies.clear();
            routes.streams.clear();
        });
        Self {
            device_token,
            outgoing,
            routes,
            next_id: AtomicU64::new(1),
            closed,
        }
    }

    /// Whether the socket is gone, so every stream it carried has ended.
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire) || self.outgoing.is_closed()
    }

    pub(crate) async fn request(
        &self,
        method: &str,
        params: &Value,
    ) -> Result<Value, RequestError> {
        let id = self.id();
        let (answer, answered) = oneshot::channel();
        {
            let mut routes = locked(&self.routes);
            if self.is_closed() {
                return Err(RequestError::closed(method));
            }
            routes.replies.insert(id.clone(), answer);
        }
        let _awaited = Awaited {
            routes: &self.routes,
            id: &id,
        };
        self.send(&id, method, params)
            .map_err(|()| RequestError::closed(method))?;
        let reply = answered.await.map_err(|_| RequestError::closed(method))?;
        if reply["ok"] == true {
            Ok(reply["result"].clone())
        } else {
            Err(RequestError::from_reply(method, &reply))
        }
    }

    /// The frames of the stream `method` opens, a refusal included, until one of type `end`.
    pub(crate) fn subscribe(
        &self,
        method: &str,
        params: &Value,
    ) -> Result<mpsc::UnboundedReceiver<Value>, RequestError> {
        let id = self.id();
        let (items, received) = mpsc::unbounded_channel();
        {
            let mut routes = locked(&self.routes);
            if self.is_closed() {
                return Err(RequestError::closed(method));
            }
            routes.streams.insert(id.clone(), items);
        }
        self.send(&id, method, params)
            .map_err(|()| RequestError::closed(method))?;
        Ok(received)
    }

    fn id(&self) -> String {
        format!("u{}", self.next_id.fetch_add(1, Ordering::Relaxed))
    }

    fn send(&self, id: &str, method: &str, params: &Value) -> Result<(), ()> {
        let request = json!({
            "id": id,
            "deviceToken": self.device_token,
            "method": method,
            "params": params,
        });
        self.outgoing.send(request.to_string()).map_err(|_| ())
    }
}

fn route(routes: &Mutex<Routes>, frame: Value) {
    if frame["_keepalive"] == true {
        return;
    }
    let Some(id) = frame["id"].as_str().map(ToString::to_string) else {
        tracing::debug!("an Orca frame with no id");
        return;
    };
    let mut routes = locked(routes);
    if let Some(items) = routes.streams.get(&id) {
        let ended = frame["ok"] != true || frame["result"]["type"] == "end";
        let gone = items.send(frame).is_err();
        if ended || gone {
            routes.streams.remove(&id);
        }
        return;
    }
    if let Some(answer) = routes.replies.remove(&id) {
        let _ = answer.send(frame);
    }
}

async fn send(socket: &mut Socket, text: String) -> Result<(), ConnectError> {
    socket
        .send(Message::text(text))
        .await
        .map_err(|error| ConnectError::Protocol(error.to_string()))
}

async fn next_text(socket: &mut Socket) -> Result<String, ConnectError> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => return Ok(text.to_string()),
            Some(Ok(Message::Close(frame))) => {
                let (code, reason) = frame.map_or((CloseCode::Status, String::new()), |frame| {
                    (frame.code, frame.reason.to_string())
                });
                return Err(ConnectError::Closed {
                    code: code.into(),
                    reason,
                });
            }
            Some(Ok(_)) => {}
            Some(Err(error)) => return Err(ConnectError::Protocol(error.to_string())),
            None => {
                return Err(ConnectError::Closed {
                    code: CloseCode::Abnormal.into(),
                    reason: String::new(),
                });
            }
        }
    }
}

/// Refuses a host outside what this crate was read against, before anything else is read.
pub(crate) async fn check_status(connection: &Connection) -> Result<Value, ConnectError> {
    let status = bounded("status.get", connection.request("status.get", &json!({})))
        .await?
        .map_err(|error| ConnectError::Protocol(error.to_string()))?;
    version::check(&status)?;
    Ok(status)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_given_up_leaves_no_reply_awaited() {
        let routes = Mutex::new(Routes::default());
        let (answer, _answered) = oneshot::channel();
        locked(&routes).replies.insert("7".into(), answer);

        drop(Awaited {
            routes: &routes,
            id: "7",
        });

        assert!(locked(&routes).replies.is_empty());
    }
}
