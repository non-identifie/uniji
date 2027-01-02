//! A loopback Paseo daemon: enough of its `/ws` to be connected to, refuse a
//! wrong password, and list one agent — directly, or behind a relay that
//! speaks Paseo's box handshake over plain `ws`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use crypto_box::SecretKey;
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use uniji_server::backend::Backend;
use uniji_server::sync::locked;

use crate::relay::Channel;

pub mod tape;

use tape::Tape;

const DAEMON_SECRET: [u8; 32] = [9; 32];

/// Dropping it closes every connection, as a daemon that died would.
pub struct FakePaseo {
    /// The `ws://` address the fake listens on.
    pub url: String,
    /// The loopback port it listens on.
    pub port: u16,
    /// Connections open right now, past the password check.
    pub connections: Arc<AtomicUsize>,
    /// The pairing link, for one started with [`FakePaseo::start_relay`].
    pub offer_link: Option<String>,
    /// Every hello the daemon heard, decrypted.
    pub hellos: Arc<Mutex<Vec<Value>>>,
    /// The size of the last binary frame the daemon heard, decrypted.
    pub last_binary: Arc<Mutex<Option<usize>>>,
    answers: Arc<Mutex<HashMap<String, Value>>>,
    requests: Arc<Mutex<Vec<Value>>>,
    ignoring_pings: Arc<AtomicBool>,
    ready_after_ms: Arc<AtomicU64>,
    checking_direct_hellos: Arc<AtomicBool>,
    serving: JoinHandle<()>,
}

/// The translator attached to `paseo`, as the [`Backend`] a test reads what it
/// advertises from, with the features a recent Paseo names in `server_info`.
///
/// # Errors
///
/// When `paseo` cannot be reached or refuses the handshake.
pub async fn backend(paseo: &FakePaseo) -> anyhow::Result<Arc<impl Backend>> {
    let hello = crate::upstream::Hello {
        client_id: "advertising".into(),
        client_type: "mobile",
        password: None,
    };
    let (upstream, _pushes, mut info) =
        crate::upstream::Upstream::connect(&paseo.url, &hello, None).await?;
    info.usage_sources = true;
    crate::hub::Hub::start_hosted(
        upstream,
        info,
        crate::hub::Host::local(),
        crate::kept::Kept::default(),
    )
    .await
}

impl std::fmt::Debug for FakePaseo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FakePaseo")
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

impl Drop for FakePaseo {
    fn drop(&mut self) {
        self.serving.abort();
    }
}

#[derive(Clone)]
struct Daemon {
    password: Option<String>,
    connections: Arc<AtomicUsize>,
    hellos: Arc<Mutex<Vec<Value>>>,
    last_binary: Arc<Mutex<Option<usize>>>,
    answers: Arc<Mutex<HashMap<String, Value>>>,
    requests: Arc<Mutex<Vec<Value>>>,
    ignoring_pings: Arc<AtomicBool>,
    ready_after_ms: Arc<AtomicU64>,
    checking_direct_hellos: Arc<AtomicBool>,
    tape: Option<Arc<Mutex<Tape>>>,
}

impl FakePaseo {
    /// # Panics
    /// When no loopback port can be bound.
    pub async fn start(password: Option<&str>) -> Self {
        Self::listen(password, false, None).await
    }

    /// A direct daemon answering every message but a ping from a wire
    /// recording, as [`Tape::answer`] does.
    ///
    /// # Panics
    /// When no loopback port can be bound, or the recording does not parse.
    pub async fn start_playing(recording: &str) -> Self {
        let tape = Arc::new(Mutex::new(Tape::parse(recording)));
        Self::listen(None, false, Some(tape)).await
    }

    /// # Panics
    /// When no loopback port can be bound.
    pub async fn start_relay(password: Option<&str>) -> Self {
        Self::listen(password, true, None).await
    }

    /// Answers every request of type `kind` with `payload` from now on.
    pub fn answer(&self, kind: &str, payload: Value) {
        locked(&self.answers).insert(kind.to_owned(), payload);
    }

    /// Every request of type `kind` heard so far.
    pub fn requests(&self, kind: &str) -> Vec<Value> {
        locked(&self.requests)
            .iter()
            .filter(|request| request["type"] == kind)
            .cloned()
            .collect()
    }

    /// The daemon goes on hearing pings and stops answering them.
    pub fn ignore_pings(&self) {
        self.ignoring_pings.store(true, Ordering::SeqCst);
    }

    /// A direct connection's hello must carry the password too, as once Paseo
    /// drops the header bearer.
    pub fn check_direct_hellos(&self) {
        self.checking_direct_hellos.store(true, Ordering::SeqCst);
    }

    /// A relay holds `e2ee_ready` back until the daemon's side of the channel exists.
    pub fn answer_handshake_after(&self, delay: Duration) {
        let millis = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        self.ready_after_ms.store(millis, Ordering::SeqCst);
    }

    #[expect(
        clippy::expect_used,
        reason = "a fixture with no loopback port has nothing to serve on"
    )]
    async fn listen(password: Option<&str>, relayed: bool, tape: Option<Arc<Mutex<Tape>>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("binds a loopback port");
        let port = listener.local_addr().expect("bound").port();
        let daemon = Daemon {
            password: password.map(str::to_string),
            connections: Arc::new(AtomicUsize::new(0)),
            hellos: Arc::default(),
            last_binary: Arc::default(),
            answers: Arc::default(),
            requests: Arc::default(),
            ignoring_pings: Arc::default(),
            ready_after_ms: Arc::default(),
            checking_direct_hellos: Arc::default(),
            tape,
        };
        let serving = tokio::spawn({
            let daemon = daemon.clone();
            async move {
                let mut open = JoinSet::new();
                while let Ok((stream, _)) = listener.accept().await {
                    if relayed {
                        open.spawn(serve_relayed(stream, daemon.clone()));
                    } else {
                        open.spawn(serve(stream, daemon.clone()));
                    }
                }
            }
        });
        let offer_link = relayed.then(|| {
            let offer = json!({
                "v": 2, "serverId": "srv_fake",
                "daemonPublicKeyB64": STANDARD.encode(SecretKey::from(DAEMON_SECRET).public_key().as_bytes()),
                "relay": {"endpoint": format!("127.0.0.1:{port}"), "useTls": false},
            });
            format!(
                "https://app.paseo.sh/#offer={}",
                URL_SAFE_NO_PAD.encode(offer.to_string())
            )
        });
        Self {
            url: format!("ws://127.0.0.1:{port}/ws"),
            port,
            connections: daemon.connections,
            offer_link,
            hellos: daemon.hellos,
            last_binary: daemon.last_binary,
            answers: daemon.answers,
            requests: daemon.requests,
            ignoring_pings: daemon.ignoring_pings,
            ready_after_ms: daemon.ready_after_ms,
            checking_direct_hellos: daemon.checking_direct_hellos,
            serving,
        }
    }
}

struct Open(Arc<AtomicUsize>);

impl Drop for Open {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn opened(connections: &Arc<AtomicUsize>) -> Open {
    connections.fetch_add(1, Ordering::SeqCst);
    Open(Arc::clone(connections))
}

fn refusal(reason: &'static str) -> Message {
    Message::Close(Some(CloseFrame {
        code: CloseCode::Library(4401),
        reason: reason.into(),
    }))
}

/// What the daemon says to one inner message, or why it hangs up.
enum Answer {
    Say(Value),
    Replay(Vec<Value>),
    Silent,
    Refuse(&'static str),
}

impl Daemon {
    fn answer(&self, value: &Value, checks_hello_password: bool) -> Answer {
        if value["type"] == "hello" {
            locked(&self.hellos).push(value.clone());
        }
        if let Some(tape) = &self.tape
            && value["type"] != "ping"
        {
            return Answer::Replay(locked(tape).answer(value));
        }
        match value["type"].as_str() {
            Some("hello") => {
                let offered = value.pointer("/auth/password").and_then(Value::as_str);
                if checks_hello_password
                    && let Some(password) = &self.password
                    && offered != Some(password.as_str())
                {
                    return Answer::Refuse(if offered.is_some() {
                        "Incorrect password"
                    } else {
                        "Password required"
                    });
                }
                Answer::Say(
                    json!({"type": "session", "message": {"type": "status", "payload": {
                        "status": "server_info", "serverId": "srv_fake",
                    }}}),
                )
            }
            Some("ping") if self.ignoring_pings.load(Ordering::SeqCst) => Answer::Silent,
            Some("ping") => Answer::Say(json!({"type": "pong"})),
            Some("session") => Answer::Say(self.reply(&value["message"])),
            _ => Answer::Silent,
        }
    }

    fn reply(&self, request: &Value) -> Value {
        locked(&self.requests).push(request.clone());
        let kind = request["type"].as_str().unwrap_or_default();
        let answers = locked(&self.answers);
        let mut payload = answers.get(kind).cloned().unwrap_or_else(|| match kind {
            "fetch_agents_request" => json!({
                "entries": [{"agent": {
                    "id": "a1", "provider": "claude", "cwd": "/tmp", "status": "idle",
                    "createdAt": "2026-10-07T08:00:00Z", "updatedAt": "2026-10-07T08:00:00Z",
                    "capabilities": {"supportsRewindConversation": true},
                }}],
                "pageInfo": {"hasMore": false},
            }),
            _ => json!({"entries": []}),
        });
        payload["requestId"] = request["requestId"].clone();
        json!({"type": "session", "message": {"type": "reply", "payload": payload}})
    }
}

#[allow(
    clippy::result_large_err,
    reason = "tungstenite's handshake callback fixes the error type"
)]
async fn serve(stream: TcpStream, daemon: Daemon) {
    let mut offered = None;
    let echo_protocol = |request: &Request, mut response: Response| {
        if request.uri().path() != "/ws" {
            let mut refused = ErrorResponse::new(None);
            *refused.status_mut() = StatusCode::NOT_FOUND;
            return Err(refused);
        }
        if let Some(protocol) = request.headers().get("Sec-WebSocket-Protocol") {
            offered = protocol.to_str().ok().map(str::to_string);
            response
                .headers_mut()
                .insert("Sec-WebSocket-Protocol", protocol.clone());
        }
        Ok(response)
    };
    let Ok(mut socket) = tokio_tungstenite::accept_hdr_async(stream, echo_protocol).await else {
        return;
    };
    if let Some(password) = &daemon.password {
        let refused = match offered {
            None => Some("Password required"),
            Some(offered) if offered != format!("paseo.bearer.{password}") => {
                Some("Incorrect password")
            }
            Some(_) => None,
        };
        if let Some(reason) = refused {
            let _ = socket.send(refusal(reason)).await;
            return;
        }
    }
    let _open = opened(&daemon.connections);
    while let Some(Ok(Message::Text(text))) = socket.next().await {
        let Ok(value) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        let checks_hello = daemon.checking_direct_hellos.load(Ordering::SeqCst);
        match daemon.answer(&value, checks_hello) {
            Answer::Say(answer) => {
                if socket
                    .send(Message::text(answer.to_string()))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Answer::Replay(frames) => {
                for frame in frames {
                    if socket.send(Message::text(frame.to_string())).await.is_err() {
                        return;
                    }
                }
            }
            Answer::Silent => {}
            Answer::Refuse(reason) => {
                let _ = socket.send(refusal(reason)).await;
                return;
            }
        }
    }
}

/// The relay and the daemon behind it as one: Paseo's relay only forwards.
async fn serve_relayed(stream: TcpStream, daemon: Daemon) {
    let config = WebSocketConfig::default()
        .max_message_size(Some(64 << 20))
        .max_frame_size(Some(64 << 20));
    let Ok(mut socket) = tokio_tungstenite::accept_async_with_config(stream, Some(config)).await
    else {
        return;
    };
    let ready_after = Duration::from_millis(daemon.ready_after_ms.load(Ordering::SeqCst));
    let Some(channel) = handshake(&mut socket, ready_after).await else {
        return;
    };
    let _open = opened(&daemon.connections);
    while let Some(Ok(frame)) = socket.next().await {
        let plain = match frame {
            Message::Text(text) if text.contains("e2ee_hello") => {
                let _ = socket.send(ready()).await;
                continue;
            }
            Message::Text(text) => STANDARD
                .decode(text.as_str())
                .ok()
                .and_then(|bundle| channel.open(&bundle).ok()),
            Message::Binary(bytes) => match channel.open(&bytes) {
                Ok(plain) => {
                    *locked(&daemon.last_binary) = Some(plain.len());
                    continue;
                }
                Err(_) => None,
            },
            _ => continue,
        };
        let Some(value) = plain.and_then(|plain| serde_json::from_slice::<Value>(&plain).ok())
        else {
            // The daemon drops its side with 1011; the relay closes the client with 1012.
            // `packages/relay/src/cloudflare-adapter.ts`, the server socket's close handler.
            let _ = socket
                .send(Message::Close(Some(CloseFrame {
                    code: CloseCode::Restart,
                    reason: "Server disconnected".into(),
                })))
                .await;
            return;
        };
        let sealed = |value: &Value| {
            Message::text(STANDARD.encode(channel.seal(value.to_string().as_bytes())))
        };
        match daemon.answer(&value, true) {
            Answer::Say(answer) => {
                if socket.send(sealed(&answer)).await.is_err() {
                    return;
                }
            }
            Answer::Replay(frames) => {
                for frame in frames {
                    if socket.send(sealed(&frame)).await.is_err() {
                        return;
                    }
                }
            }
            Answer::Silent => {}
            Answer::Refuse(reason) => {
                let rejected = json!({"type": "hello.rejected", "reason": "incorrect_password", "accepts": ["password"]});
                let _ = socket.send(sealed(&rejected)).await;
                let _ = socket.send(refusal(reason)).await;
                return;
            }
        }
    }
}

fn ready() -> Message {
    Message::text(
        json!({"type": "e2ee_ready", "capabilities": {"binaryCiphertext": true}}).to_string(),
    )
}

async fn handshake(
    socket: &mut WebSocketStream<TcpStream>,
    ready_after: Duration,
) -> Option<Channel> {
    let Some(Ok(Message::Text(hello))) = socket.next().await else {
        return None;
    };
    tokio::time::sleep(ready_after).await;
    let hello: Value = serde_json::from_str(&hello).ok()?;
    let client: [u8; 32] = STANDARD
        .decode(hello["key"].as_str()?)
        .ok()?
        .try_into()
        .ok()?;
    socket.send(ready()).await.ok()?;
    Channel::new(&client, &DAEMON_SECRET).ok()
}
