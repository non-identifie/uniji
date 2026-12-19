//! The translator's one connection to the Paseo daemon: requests correlated by
//! `requestId`, everything else handed on as a push.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, Weak};
use std::time::Duration;
use uniji_protocol::backend::BackendLink;
use uniji_server::upstream_link::UpstreamLinkGauge;

use anyhow::{Context, Result, anyhow};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::Connector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::{self, Message};
use uniji_protocol::initialize::UpstreamCapability;

use crate::relay::{FrameTooLarge, Timing};
pub(crate) use crate::wire::Hello;
use crate::wire::{self, AgentCommand, FileFrame, Request};

pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// Listing an unloaded agent's commands makes Paseo load it; a session call
/// does not wait that long, and the next turn end lists again.
const COMMANDS_TIMEOUT: Duration = Duration::from_secs(3);

/// why: `agent_permission_response` carries the *permission's* id as its
/// `requestId`, so only ids the translator minted are claimed as replies.
const REQUEST_PREFIX: &str = "uniji-";

/// Paseo answered and said no, as against not answering at all.
#[derive(Debug, thiserror::Error)]
#[error("{kind}: {message}")]
pub(crate) struct Refused {
    pub kind: &'static str,
    pub message: String,
}

pub(crate) struct Upstream {
    outbound: mpsc::UnboundedSender<Outbound>,
    /// `None` once the reader has ended: nothing would answer a waiter registered then.
    pending: std::sync::Mutex<Option<HashMap<String, Waiter>>>,
    next_id: AtomicU64,
    reply_timeout: Duration,
    admit: Option<Admit>,
    /// Why the connection ended, when something said.
    ended: std::sync::Mutex<Option<String>>,
    /// Down once the connection ends, which nothing here brings back.
    pub(crate) link: UpstreamLinkGauge,
}

/// A transport's own refusal of a message too large for it, before it is sent.
pub(crate) type Admit = fn(&Message) -> Result<(), FrameTooLarge>;

struct Asked<'a> {
    pending: &'a std::sync::Mutex<Option<HashMap<String, Waiter>>>,
    id: String,
}

impl Drop for Asked<'_> {
    fn drop(&mut self) {
        if let Some(pending) = self
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
        {
            pending.remove(&self.id);
        }
    }
}

enum Waiter {
    Reply(oneshot::Sender<Value>),
    Frames {
        frames: mpsc::UnboundedSender<Value>,
        end: &'static str,
    },
    File(mpsc::UnboundedSender<FileReply>),
}

/// Paseo answers a binary file read with frames alone, and a refused one with text.
enum FileReply {
    Text(Value),
    Frame(FileFrame),
}

/// Paseo's refusal of a read over `maxBytes`, reused when the cap is enforced here.
/// `packages/server/src/server/session/files/workspace-files-session.ts`
pub(crate) const TOO_LARGE: &str = "File is too large to display";

enum Outbound {
    Send(Message),
    /// Answered once every message queued before it has reached the socket.
    Flushed(oneshot::Sender<()>),
}

async fn write_outbound(
    mut outbound_rx: mpsc::UnboundedReceiver<Outbound>,
    mut sink: impl futures::Sink<Message> + Unpin,
) {
    while let Some(outbound) = outbound_rx.recv().await {
        match outbound {
            Outbound::Send(message) => {
                if sink.send(message).await.is_err() {
                    break;
                }
            }
            Outbound::Flushed(done) => {
                let _ = done.send(());
            }
        }
    }
    let _ = sink.close().await;
}

/// Paseo answers an unwrapped `{"type":"ping"}` with a `pong`;
/// `packages/server/src/server/websocket-server.ts`.
async fn ping(upstream: Weak<Upstream>, every: Duration) {
    let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
    loop {
        ticks.tick().await;
        let Some(upstream) = upstream.upgrade() else {
            return;
        };
        if upstream.send_raw(&json!({"type": "ping"})).is_err() {
            return;
        }
    }
}

pub(crate) type Pushes = mpsc::UnboundedReceiver<Value>;

/// What Paseo's `server_info` says it serves, beyond the verbs every version has.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Features {
    pub usage_sources: bool,
    pub fork_context: bool,
    pub fork_context_cursor: bool,
}

/// What Paseo's `server_info` says it is and serves.
#[derive(Debug, Clone, Default)]
pub(crate) struct ServerInfo {
    pub features: Features,
    pub version: Option<String>,
    pub hostname: Option<String>,
}

impl ServerInfo {
    pub(crate) fn upstream(&self) -> Option<UpstreamCapability> {
        (self.version.is_some() || self.hostname.is_some()).then(|| UpstreamCapability {
            name: "paseo".into(),
            version: self.version.clone(),
            hostname: self.hostname.clone(),
        })
    }
}

const SERVER_INFO_TIMEOUT: Duration = Duration::from_secs(10);

fn server_info(message: &Value) -> Option<ServerInfo> {
    let payload = message.get("payload")?;
    let named = |key: &str| {
        payload
            .get(key)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string)
    };
    let advertised = |feature: &str| {
        payload
            .get("features")
            .and_then(|features| features.get(feature))
            == Some(&Value::Bool(true))
    };
    (message.get("type")?.as_str()? == "status"
        && payload.get("status")?.as_str()? == "server_info")
        .then(|| ServerInfo {
            features: Features {
                usage_sources: advertised("usageSources"),
                fork_context: advertised("agentForkContext"),
                fork_context_cursor: advertised("agentForkContextCursor"),
            },
            version: named("version"),
            hostname: named("hostname"),
        })
}

/// `Rejected` is Paseo refusing the hello, with its reason.
pub(crate) use uniji_server::pipe::{Refused as Rejected, Unreachable};

/// The close code Paseo refuses a password with, in a header or a hello.
/// `packages/server/src/server/websocket-server.ts`, `WS_CLOSE_DAEMON_AUTH_FAILED`
const AUTH_FAILED: u16 = 4401;

/// The refusal reason for Paseo answering the socket upgrade with 403, which it does for a Host
/// header outside `daemon.hostnames`. The app's `BackendFailure` matches this exact string.
const FORBIDDEN_UPGRADE: &str = "HTTP 403";

fn closing_reason(frame: Option<&CloseFrame>) -> String {
    match frame {
        Some(frame) if !frame.reason.is_empty() => frame.reason.to_string(),
        Some(frame) => format!("paseo closed the connection ({})", frame.code),
        None => "paseo closed the connection before answering".into(),
    }
}

/// Why a connection that ended before `server_info` never opened.
fn unopened(refusal: Option<String>, ending: Option<String>) -> anyhow::Error {
    match refusal {
        Some(refused) => Rejected(refused).into(),
        None => anyhow!(ending.unwrap_or_else(|| closing_reason(None))),
    }
}

/// The relay's own reason, when that is what ended the stream; a bare socket
/// error stays unnamed, as a dropped connection.
fn relay_reason(error: &(dyn std::error::Error + 'static)) -> Option<String> {
    let tungstenite::Error::Io(io) = error.downcast_ref::<tungstenite::Error>()? else {
        return None;
    };
    io.get_ref()?
        .downcast_ref::<crate::relay::LinkEnded>()
        .map(|ended| ended.0.clone())
}

/// Paseo's refusal of a hello: `packages/server/src/server/websocket-server.ts`, `rejectHello`.
fn rejection(value: &Value) -> Option<String> {
    (value.get("type")?.as_str()? == "hello.rejected").then(|| {
        match value.get("reason").and_then(Value::as_str) {
            Some("incorrect_password") => "Incorrect password".into(),
            Some("password_required") => "Password required".into(),
            Some(other) => other.replace('_', " "),
            None => "paseo refused the hello".into(),
        }
    })
}

/// One file read's frames, refused as soon as they stop matching what `Begin` announced.
struct FileAssembly<'a> {
    path: &'a str,
    max_bytes: u64,
    announced: Option<u64>,
    bytes: Vec<u8>,
}

impl<'a> FileAssembly<'a> {
    fn new(path: &'a str, max_bytes: u64) -> Self {
        Self {
            path,
            max_bytes,
            announced: None,
            bytes: Vec::new(),
        }
    }

    /// The whole file once `End` arrives.
    fn take(&mut self, frame: FileFrame) -> Result<Option<Vec<u8>>> {
        let path = self.path;
        match frame {
            // Paseo before v0.5.0 streams past `maxBytes`;
            // `packages/client/src/daemon-client.ts` COMPAT(fileReadByteBudget).
            FileFrame::Begin { size } if size > self.max_bytes => Err(Refused {
                kind: "file_explorer_request",
                message: TOO_LARGE.into(),
            }
            .into()),
            FileFrame::Begin { .. } if self.announced.is_some() => {
                Err(anyhow!("paseo began {path} twice"))
            }
            FileFrame::Begin { size } => {
                self.announced = Some(size);
                Ok(None)
            }
            FileFrame::Chunk(chunk) => {
                let size = self
                    .announced
                    .ok_or_else(|| anyhow!("paseo sent a chunk of {path} before beginning it"))?;
                let held = u64::try_from(self.bytes.len() + chunk.len()).unwrap_or(u64::MAX);
                if held > size {
                    return Err(anyhow!("paseo sent more of {path} than its {size} bytes"));
                }
                self.bytes.extend_from_slice(&chunk);
                Ok(None)
            }
            FileFrame::End => {
                let size = self
                    .announced
                    .ok_or_else(|| anyhow!("paseo ended {path} unbegun"))?;
                if u64::try_from(self.bytes.len()).ok() != Some(size) {
                    return Err(anyhow!(
                        "paseo sent {} of {path}'s {size} bytes",
                        self.bytes.len()
                    ));
                }
                Ok(Some(std::mem::take(&mut self.bytes)))
            }
        }
    }
}

impl Upstream {
    /// The hello's password also travels as the `Sec-WebSocket-Protocol`
    /// bearer, which Paseo marks `COMPAT(headerAuth)` until 2027-03-24
    /// (`packages/server/src/server/websocket-server.ts`); `keepalive` pings
    /// Paseo and ends the connection when it falls silent.
    pub(crate) async fn connect(
        url: &str,
        hello: &Hello,
        keepalive: Option<Timing>,
    ) -> Result<(Arc<Self>, Pushes, ServerInfo)> {
        let mut request = url.into_client_request().context("paseo url")?;
        let secure = request.uri().scheme_str() == Some("wss");
        if let Some(password) = &hello.password {
            uniji_server::credential::refuse_cleartext(
                secure,
                request.uri().host().unwrap_or_default(),
            )?;
            request.headers_mut().insert(
                "Sec-WebSocket-Protocol",
                HeaderValue::from_str(&format!("paseo.bearer.{password}"))?,
            );
        }
        let connector = if secure {
            Connector::Rustls(Arc::new(uniji_server::tls::client_config()?))
        } else {
            Connector::Plain
        };
        let (socket, _) =
            tokio_tungstenite::connect_async_tls_with_config(request, None, false, Some(connector))
                .await
                .map_err(|error| match error {
                    tungstenite::Error::Http(response)
                        if response.status() == tungstenite::http::StatusCode::FORBIDDEN =>
                    {
                        Rejected(FORBIDDEN_UPGRADE.into()).into()
                    }
                    tungstenite::Error::Http(_) | tungstenite::Error::Protocol(_) => {
                        anyhow!("paseo websocket handshake at {url}: {error}")
                    }
                    error => Unreachable(format!("connecting to paseo at {url}: {error}")).into(),
                })?;
        let (sink, stream) = socket.split();
        Self::connect_over(sink, stream, hello, keepalive, None).await
    }

    pub(crate) async fn connect_over<E: std::error::Error + Send + 'static>(
        sink: impl futures::Sink<Message> + Send + Unpin + 'static,
        mut stream: impl futures::Stream<Item = Result<Message, E>> + Send + Unpin + 'static,
        hello: &Hello,
        keepalive: Option<Timing>,
        admit: Option<Admit>,
    ) -> Result<(Arc<Self>, Pushes, ServerInfo)> {
        let (outbound, outbound_rx) = mpsc::unbounded_channel();
        let (push_tx, pushes) = mpsc::unbounded_channel();
        let upstream = Arc::new(Self {
            admit,
            ..Self::new(outbound, REQUEST_TIMEOUT)
        });
        tokio::spawn(write_outbound(outbound_rx, sink));

        // Weak, so dropping the last handle closes the socket: the writer ends
        // with the outbound channel and closes the sink.
        let reader = Arc::downgrade(&upstream);
        if let Some(timing) = keepalive {
            tokio::spawn(ping(Arc::downgrade(&upstream), timing.ping_every));
        }
        let silence = keepalive.map(|timing| timing.ping_every + timing.pong_within);
        let (info_tx, info_rx) = oneshot::channel();
        let mut info_tx = Some(info_tx);
        tokio::spawn(async move {
            let mut refusal = None;
            let mut ending = None;
            loop {
                let next = if let Some(silence) = silence {
                    let Ok(next) = tokio::time::timeout(silence, stream.next()).await else {
                        ending = Some("paseo stopped answering".to_string());
                        break;
                    };
                    next
                } else {
                    stream.next().await
                };
                let frame = match next {
                    Some(Ok(frame)) => frame,
                    Some(Err(error)) => {
                        ending = relay_reason(&error);
                        break;
                    }
                    None => break,
                };
                let text = match frame {
                    Message::Text(text) => text,
                    Message::Binary(bytes) => {
                        if let Some(upstream) = reader.upgrade() {
                            upstream.claim_file_frame(&bytes);
                        }
                        continue;
                    }
                    Message::Close(frame) => {
                        let reason = closing_reason(frame.as_ref());
                        if frame.is_some_and(|frame| u16::from(frame.code) == AUTH_FAILED) {
                            refusal.get_or_insert_with(|| reason.clone());
                        }
                        ending = Some(reason);
                        break;
                    }
                    _ => continue,
                };
                let Ok(value) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                if let Some(rejected) = rejection(&value) {
                    refusal = Some(rejected);
                    continue;
                }
                if value.get("type").and_then(Value::as_str) != Some("session") {
                    continue;
                }
                let message = value.get("message").cloned().unwrap_or(Value::Null);
                if let Some(info) = server_info(&message)
                    && let Some(info_tx) = info_tx.take()
                {
                    let _ = info_tx.send(Ok(info));
                }
                let Some(upstream) = reader.upgrade() else {
                    break;
                };
                if let Some(message) = upstream.claim_reply(message)
                    && push_tx.send(message).is_err()
                {
                    break;
                }
            }
            tracing::warn!(reason = ending.as_deref(), "paseo connection closed");
            if let Some(info_tx) = info_tx.take() {
                let _ = info_tx.send(Err(unopened(refusal, ending.clone())));
            }
            if let Some(upstream) = reader.upgrade() {
                upstream.end(ending);
            }
        });

        upstream.send_raw(&wire::hello(hello))?;
        match tokio::time::timeout(SERVER_INFO_TIMEOUT, info_rx).await {
            Ok(Ok(Ok(info))) => Ok(crate::version::check(info.version.as_deref())
                .map(|()| (upstream, pushes, info))?),
            Ok(Ok(Err(ended))) => Err(ended),
            Ok(Err(_)) | Err(_) => {
                tracing::warn!("no server_info from paseo; assuming no optional features");
                Ok((upstream, pushes, ServerInfo::default()))
            }
        }
    }

    fn end(&self, ending: Option<String>) {
        let reason = ending.as_deref().unwrap_or("paseo connection closed");
        self.link.lost(BackendLink::Down, reason);
        *self.pending.lock().unwrap_or_else(PoisonError::into_inner) = None;
        *self.ended.lock().unwrap_or_else(PoisonError::into_inner) = ending;
    }

    fn claim_reply(&self, message: Value) -> Option<Value> {
        let request_id = message
            .pointer("/payload/requestId")
            .and_then(Value::as_str)
            .filter(|id| id.starts_with(REQUEST_PREFIX));
        let Some(id) = request_id else {
            return Some(message);
        };
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(pending) = pending.as_mut() else {
            return Some(message);
        };
        match pending.remove(id) {
            None => return Some(message),
            Some(Waiter::Reply(reply)) => {
                let _ = reply.send(message);
            }
            Some(Waiter::Frames { frames, end }) => {
                if !ends(&message, end) {
                    pending.insert(
                        id.to_string(),
                        Waiter::Frames {
                            frames: frames.clone(),
                            end,
                        },
                    );
                }
                let _ = frames.send(message);
            }
            Some(Waiter::File(file)) => {
                let _ = file.send(FileReply::Text(message));
            }
        }
        None
    }

    fn claim_file_frame(&self, bytes: &[u8]) {
        let Some((id, frame)) = wire::decode_file_frame(bytes) else {
            return;
        };
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(pending) = pending.as_mut() else {
            return;
        };
        let Some(Waiter::File(file)) = pending.get(&id) else {
            return;
        };
        let ended = frame == FileFrame::End;
        let _ = file.send(FileReply::Frame(frame));
        if ended {
            pending.remove(&id);
        }
    }

    fn send_raw(&self, value: &Value) -> Result<()> {
        self.send_message(Message::text(value.to_string()))
    }

    fn new(outbound: mpsc::UnboundedSender<Outbound>, reply_timeout: Duration) -> Self {
        Self {
            outbound,
            pending: std::sync::Mutex::new(Some(HashMap::new())),
            next_id: AtomicU64::new(1),
            reply_timeout,
            admit: None,
            ended: std::sync::Mutex::new(None),
            link: UpstreamLinkGauge::default(),
        }
    }

    async fn flushed(&self) -> Result<()> {
        let (done, sent) = oneshot::channel();
        self.outbound
            .send(Outbound::Flushed(done))
            .map_err(|_| anyhow!("paseo connection closed"))?;
        sent.await.map_err(|_| anyhow!("paseo connection closed"))
    }

    fn send_message(&self, message: Message) -> Result<()> {
        self.admitted(&message)?;
        self.outbound
            .send(Outbound::Send(message))
            .map_err(|_| anyhow!("paseo connection closed"))
    }

    /// Why the connection ended, once it has and something said why.
    pub(crate) fn ended(&self) -> Option<String> {
        self.ended
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn admitted(&self, message: &Message) -> Result<(), FrameTooLarge> {
        self.admit.map_or(Ok(()), |admit| admit(message))
    }

    pub(crate) fn send(&self, request: &Request) -> Result<()> {
        self.send_raw(&json!({ "type": "session", "message": request }))
    }

    pub(crate) async fn request(&self, kind: &'static str, fields: Value) -> Result<Value> {
        self.request_with_frames(kind, fields, |_| Ok(Vec::new()))
            .await
    }

    /// An agent's slash commands; any failure reads as none, so listing them
    /// never fails the call that wanted them.
    pub(crate) async fn list_commands(&self, agent_id: &str) -> Vec<AgentCommand> {
        let listing = self.request("list_commands_request", json!({ "agentId": agent_id }));
        let listed = match tokio::time::timeout(COMMANDS_TIMEOUT, listing).await {
            Ok(listed) => listed,
            Err(_) => Err(anyhow!(
                "paseo did not list commands within {COMMANDS_TIMEOUT:?}"
            )),
        };
        let decoded = listed.and_then(|payload| {
            let commands = payload.get("commands").cloned().unwrap_or_default();
            serde_json::from_value(commands).context("undecodable commands")
        });
        decoded.unwrap_or_else(|error| {
            tracing::debug!(agent = agent_id, %error, "commands not listed");
            Vec::new()
        })
    }

    /// `frames` gets the request's id and returns the binary frames that
    /// follow the request on the socket, before its reply is awaited.
    pub(crate) async fn request_with_frames(
        &self,
        kind: &'static str,
        fields: Value,
        frames: impl FnOnce(&str) -> Result<Vec<Vec<u8>>>,
    ) -> Result<Value> {
        let id = self.mint_id();
        let frames: Vec<Message> = frames(&id)?.into_iter().map(Message::binary).collect();
        for frame in &frames {
            self.admitted(frame)
                .with_context(|| format!("sending {kind}"))?;
        }
        let (tx, rx) = oneshot::channel();
        let _asked = self.ask(kind, fields, &id, Waiter::Reply(tx))?;
        if !frames.is_empty() {
            for frame in frames {
                self.send_message(frame)?;
            }
            self.flushed()
                .await
                .with_context(|| format!("sending {kind}"))?;
        }
        let reply = tokio::time::timeout(self.reply_timeout, rx)
            .await
            .map_err(|_| anyhow!("paseo did not answer {kind}"))?
            .map_err(|_| anyhow!("paseo connection closed during {kind}"))?;
        settled(kind, &reply)
    }

    /// For a request Paseo answers in several frames: the payload of each one
    /// before the frame of type `end`, which settles it as a reply does.
    pub(crate) async fn request_collecting(
        &self,
        kind: &'static str,
        fields: Value,
        end: &'static str,
    ) -> Result<Vec<Value>> {
        let id = self.mint_id();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let _asked = self.ask(kind, fields, &id, Waiter::Frames { frames: tx, end })?;
        let collected = tokio::time::timeout(self.reply_timeout, async {
            let mut payloads = Vec::new();
            while let Some(frame) = rx.recv().await {
                if ends(&frame, end) {
                    return settled(kind, &frame).map(|_| payloads);
                }
                payloads.push(frame.get("payload").cloned().unwrap_or(Value::Null));
            }
            Err(anyhow!("paseo connection closed during {kind}"))
        })
        .await;
        collected.unwrap_or_else(|_| Err(anyhow!("paseo did not finish {kind}")))
    }

    /// Reads an absolute `path` on Paseo's host. Paseo refuses a path outside
    /// the request's `cwd`, so the root is sent, as Paseo's app does
    /// (`packages/app/src/file-explorer/preview-target.ts`).
    pub(crate) async fn read_file(&self, path: &str, max_bytes: u64) -> Result<Vec<u8>> {
        self.read_file_within("/", path, max_bytes).await
    }

    /// Reads an absolute `path` only when its target is a regular file inside `cwd`, which
    /// Paseo checks after resolving symlinks.
    pub(crate) async fn read_file_within(
        &self,
        cwd: &str,
        path: &str,
        max_bytes: u64,
    ) -> Result<Vec<u8>> {
        const KIND: &str = "file_explorer_request";
        let id = self.mint_id();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let _asked = self.ask(
            KIND,
            json!({
                "cwd": cwd,
                "path": path,
                "mode": "file",
                "acceptBinary": true,
                "maxBytes": max_bytes,
            }),
            &id,
            Waiter::File(tx),
        )?;
        let read = tokio::time::timeout(self.reply_timeout, async {
            let mut file = FileAssembly::new(path, max_bytes);
            while let Some(reply) = rx.recv().await {
                match reply {
                    FileReply::Text(reply) => {
                        settled(KIND, &reply)?;
                        return Err(anyhow!("paseo sent no bytes for {path}"));
                    }
                    FileReply::Frame(frame) => {
                        if let Some(bytes) = file.take(frame)? {
                            return Ok(bytes);
                        }
                    }
                }
            }
            Err(anyhow!("paseo connection closed during {KIND}"))
        })
        .await;
        read.unwrap_or_else(|_| Err(anyhow!("paseo did not finish reading {path}")))
    }

    /// Registers `waiter` and sends the request. The waiter is forgotten when the
    /// returned guard drops, so a caller cancelled mid-wait leaves none behind.
    fn ask(
        &self,
        kind: &'static str,
        fields: Value,
        id: &str,
        waiter: Waiter,
    ) -> Result<Asked<'_>> {
        self.pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
            .ok_or_else(|| anyhow!("paseo connection closed"))?
            .insert(id.to_string(), waiter);
        let asked = Asked {
            pending: &self.pending,
            id: id.to_string(),
        };
        self.send_request(kind, fields, id.to_string())?;
        Ok(asked)
    }

    fn mint_id(&self) -> String {
        format!(
            "{REQUEST_PREFIX}{}",
            self.next_id.fetch_add(1, Ordering::Relaxed)
        )
    }

    fn send_request(&self, kind: &'static str, fields: Value, id: String) -> Result<()> {
        let mut request = Request::new(kind, fields);
        request.fields.insert("requestId".into(), Value::from(id));
        self.send(&request)
    }
}

fn ends(frame: &Value, end: &str) -> bool {
    matches!(
        frame.get("type").and_then(Value::as_str),
        Some(kind) if kind == end || kind == "rpc_error"
    )
}

fn settled(kind: &'static str, reply: &Value) -> Result<Value> {
    let payload = reply.get("payload").cloned().unwrap_or(Value::Null);
    let error = payload.get("error").and_then(Value::as_str);
    let refused = |message: &str| {
        Err(Refused {
            kind,
            message: message.to_string(),
        }
        .into())
    };
    if reply.get("type").and_then(Value::as_str) == Some("rpc_error") {
        return refused(error.unwrap_or("rpc error"));
    }
    if let Some(error) = error {
        return refused(error);
    }
    if payload.get("accepted") == Some(&Value::Bool(false)) {
        return refused("not accepted");
    }
    Ok(payload)
}

/// An upstream with no socket: `answer` gets each request and returns the
/// messages Paseo would send back, each stamped with the request's id.
#[cfg(test)]
pub(crate) fn fake(
    answer: impl Fn(&Value) -> Vec<Value> + Send + 'static,
) -> (Arc<Upstream>, Arc<std::sync::Mutex<Vec<String>>>) {
    fake_delaying(None, answer)
}

#[cfg(test)]
const FAKE_FRAME: &str = "fakeBinaryFrame";

/// The binary frames Paseo answers a file read of `bytes` with, as replies a
/// [`fake`] sends as they are.
#[cfg(test)]
pub(crate) fn fake_file_read(request: &Value, mime: &str, bytes: &[u8]) -> Vec<Value> {
    let id = request["requestId"].as_str().expect("a request id");
    wire::file_frames(id, "read", mime, bytes, "t")
        .expect("encodes")
        .iter()
        .map(|frame| json!({ FAKE_FRAME: data_encoding::BASE64.encode(frame) }))
        .collect()
}

/// [`fake`], with the replies to one request type held back for a while.
#[cfg(test)]
pub(crate) fn fake_delaying(
    delayed: Option<(&'static str, Duration)>,
    answer: impl Fn(&Value) -> Vec<Value> + Send + 'static,
) -> (Arc<Upstream>, Arc<std::sync::Mutex<Vec<String>>>) {
    fake_waiting(Duration::from_secs(5), delayed, answer)
}

/// [`fake_delaying`], whose requests wait the real [`REQUEST_TIMEOUT`] for a
/// reply, so a caller's own shorter bound is what a stall meets.
#[cfg(test)]
pub(crate) fn fake_patient(
    answer: impl Fn(&Value) -> Vec<Value> + Send + 'static,
) -> (Arc<Upstream>, Arc<std::sync::Mutex<Vec<String>>>) {
    fake_waiting(REQUEST_TIMEOUT, None, answer)
}

#[cfg(test)]
fn fake_waiting(
    reply_timeout: Duration,
    delayed: Option<(&'static str, Duration)>,
    answer: impl Fn(&Value) -> Vec<Value> + Send + 'static,
) -> (Arc<Upstream>, Arc<std::sync::Mutex<Vec<String>>>) {
    let (outbound, mut outbound_rx) = mpsc::unbounded_channel();
    let upstream = Arc::new(Upstream::new(outbound, reply_timeout));
    let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (replier, log) = (Arc::clone(&upstream), Arc::clone(&requested));
    tokio::spawn(async move {
        while let Some(outbound) = outbound_rx.recv().await {
            let Outbound::Send(Message::Text(text)) = outbound else {
                continue;
            };
            let request: Value = serde_json::from_str(&text).expect("JSON");
            let request = request.get("message").cloned().unwrap_or_default();
            let kind = request
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or_default();
            log.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(kind.to_string());
            let delay = delayed
                .filter(|(delayed, _)| *delayed == kind)
                .map(|(_, delay)| delay);
            let mut answers = answer(&request);
            for reply in answers
                .iter_mut()
                .filter(|reply| reply.get(FAKE_FRAME).is_none())
            {
                reply["payload"]["requestId"] = request["requestId"].clone();
            }
            let replier = Arc::clone(&replier);
            let replying = async move {
                for reply in answers {
                    match reply.get(FAKE_FRAME).and_then(Value::as_str) {
                        Some(frame) => {
                            let frame = data_encoding::BASE64.decode(frame.as_bytes());
                            replier.claim_file_frame(&frame.expect("base64"));
                        }
                        None => {
                            replier.claim_reply(reply);
                        }
                    }
                }
            };
            match delay {
                Some(delay) => {
                    tokio::spawn(async move {
                        tokio::time::sleep(delay).await;
                        replying.await;
                    });
                }
                None => replying.await,
            }
        }
    });
    (upstream, requested)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_password_is_never_sent_in_cleartext_to_a_public_host() {
        let hello = Hello {
            client_id: "client-test".into(),
            client_type: "mobile",
            password: Some("pw".into()),
        };
        let refused = Upstream::connect("ws://paseo.example.com:6767/ws", &hello, None)
            .await
            .err()
            .expect("refused");
        assert!(
            refused
                .downcast_ref::<uniji_server::credential::CleartextCredential>()
                .is_some(),
            "{refused:#}"
        );
    }

    #[test]
    fn a_chunk_before_begin_is_refused() {
        let mut file = FileAssembly::new("/f", 10);
        assert!(file.take(FileFrame::Chunk(vec![1])).is_err());
    }

    #[test]
    fn a_chunk_past_the_announced_size_is_refused() {
        let mut file = FileAssembly::new("/f", 10);
        assert!(matches!(file.take(FileFrame::Begin { size: 2 }), Ok(None)));
        assert!(matches!(file.take(FileFrame::Chunk(vec![1, 2])), Ok(None)));
        assert!(file.take(FileFrame::Chunk(vec![3])).is_err());
    }

    #[test]
    fn a_begin_past_the_maximum_is_refused_as_too_large() {
        let mut file = FileAssembly::new("/f", 10);
        let refused = file
            .take(FileFrame::Begin { size: 11 })
            .expect_err("refused");
        assert_eq!(
            refused
                .downcast_ref::<Refused>()
                .map(|r| r.message.as_str()),
            Some(TOO_LARGE)
        );
    }

    #[test]
    fn a_file_read_whole_is_returned_at_its_end() {
        let mut file = FileAssembly::new("/f", 10);
        for frame in [FileFrame::Begin { size: 3 }, FileFrame::Chunk(vec![1, 2])] {
            assert!(matches!(file.take(frame), Ok(None)));
        }
        assert!(matches!(file.take(FileFrame::Chunk(vec![3])), Ok(None)));
        assert_eq!(
            file.take(FileFrame::End).expect("read"),
            Some(vec![1, 2, 3])
        );
    }

    #[test]
    fn usage_sources_are_read_off_server_info_and_absent_until_paseo_names_them() {
        let info = |features: Value| {
            server_info(&json!({"type": "status", "payload": {
                "status": "server_info", "version": "0.11.0-beta.5", "features": features,
            }}))
            .map(|info| info.features.usage_sources)
        };
        assert_eq!(info(json!({"usageSources": true})), Some(true));
        assert_eq!(info(json!({"hubAgentRpc": true})), Some(false));
        assert_eq!(
            server_info(&json!({"type": "status", "payload": {"status": "restarting"}}))
                .map(|info| info.features.usage_sources),
            None
        );
    }

    #[test]
    fn fork_context_and_its_cursor_are_read_off_server_info() {
        let info = |features: Value| {
            server_info(&json!({"type": "status", "payload": {
                "status": "server_info", "features": features,
            }}))
            .map(|info| {
                (
                    info.features.fork_context,
                    info.features.fork_context_cursor,
                )
            })
        };
        assert_eq!(
            info(json!({"agentForkContext": true, "agentForkContextCursor": true})),
            Some((true, true))
        );
        assert_eq!(info(json!({"agentForkContext": true})), Some((true, false)));
        assert_eq!(info(json!({})), Some((false, false)));
    }

    #[test]
    fn server_info_reads_paseos_version_and_hostname() {
        let info = server_info(&json!({"type": "status", "payload": {
            "status": "server_info", "version": "0.11.2", "hostname": "host", "features": {},
        }}))
        .expect("server_info");
        assert_eq!(info.version.as_deref(), Some("0.11.2"));
        assert_eq!(info.hostname.as_deref(), Some("host"));
        assert_eq!(
            info.upstream(),
            Some(UpstreamCapability {
                name: "paseo".into(),
                version: Some("0.11.2".into()),
                hostname: Some("host".into()),
            })
        );
    }

    #[test]
    fn an_empty_or_non_string_hostname_reads_as_absent() {
        let hostname = |hostname: Value| {
            server_info(&json!({"type": "status", "payload": {
                "status": "server_info", "hostname": hostname,
            }}))
            .expect("server_info")
        };
        assert_eq!(hostname(json!("")).hostname, None);
        assert_eq!(hostname(json!(7)).hostname, None);
        assert_eq!(hostname(json!("")).upstream(), None);
    }

    #[tokio::test]
    async fn a_collecting_request_gathers_every_frame_until_its_end() {
        let (upstream, _) = fake(|_| {
            vec![
                json!({"type": "usage.list_reports.update", "payload": {"report": 1}}),
                json!({"type": "usage.list_reports.update", "payload": {"report": 2}}),
                json!({"type": "usage.list_reports.response", "payload": {"error": null}}),
            ]
        });
        let frames = upstream
            .request_collecting(
                "usage.list_reports.request",
                json!({}),
                "usage.list_reports.response",
            )
            .await
            .expect("collected");
        let reports: Vec<&Value> = frames.iter().map(|frame| &frame["report"]).collect();
        assert_eq!(reports, [&json!(1), &json!(2)]);
        assert!(
            upstream
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
                .is_some_and(HashMap::is_empty)
        );

        let (upstream, _) = fake(|_| {
            vec![json!({"type": "usage.list_reports.response", "payload": {"error": "no runtime"}})]
        });
        let error = upstream
            .request_collecting(
                "usage.list_reports.request",
                json!({}),
                "usage.list_reports.response",
            )
            .await
            .expect_err("refused");
        assert!(error.downcast_ref::<Refused>().is_some());
    }

    async fn slow_socket_that_replies_once_drained(
        upstream: Arc<Upstream>,
        mut outbound_rx: mpsc::UnboundedReceiver<Outbound>,
        per_message: Duration,
    ) {
        let mut request_id = None;
        while let Some(outbound) = outbound_rx.recv().await {
            match outbound {
                Outbound::Send(Message::Text(text)) => {
                    tokio::time::sleep(per_message).await;
                    let value: Value = serde_json::from_str(&text).expect("JSON");
                    request_id = value
                        .pointer("/message/requestId")
                        .and_then(Value::as_str)
                        .map(String::from);
                }
                Outbound::Send(_) => tokio::time::sleep(per_message).await,
                Outbound::Flushed(done) => {
                    let _ = done.send(());
                }
            }
            if outbound_rx.is_empty()
                && let Some(id) = request_id.take()
            {
                let reply = json!({"type": "file.upload.response", "payload": {"requestId": id, "file": {}}});
                upstream.claim_reply(reply);
            }
        }
    }

    async fn answer_each_request_with(
        upstream: Arc<Upstream>,
        mut outbound_rx: mpsc::UnboundedReceiver<Outbound>,
        payload: Value,
    ) {
        while let Some(outbound) = outbound_rx.recv().await {
            if let Outbound::Send(Message::Text(text)) = outbound {
                let value: Value = serde_json::from_str(&text).expect("JSON");
                let id = value.pointer("/message/requestId").cloned();
                let mut payload = payload.clone();
                payload["requestId"] = id.unwrap_or_default();
                upstream.claim_reply(json!({"type": "reply", "payload": payload}));
            }
        }
    }

    #[tokio::test]
    async fn a_paseo_error_is_a_refusal_and_a_timeout_is_not() {
        let (outbound, outbound_rx) = mpsc::unbounded_channel();
        let upstream = Arc::new(Upstream::new(outbound, Duration::from_secs(5)));
        tokio::spawn(answer_each_request_with(
            Arc::clone(&upstream),
            outbound_rx,
            json!({"error": "no such feature"}),
        ));
        let error = upstream
            .request("set_agent_feature_request", json!({}))
            .await
            .expect_err("refused");
        assert!(error.downcast_ref::<Refused>().is_some());
        assert_eq!(
            error.to_string(),
            "set_agent_feature_request: no such feature",
            "a caller printing the error plainly still gets Paseo's reason"
        );

        let (outbound, _silent) = mpsc::unbounded_channel();
        let upstream = Upstream::new(outbound, Duration::from_millis(10));
        let error = upstream
            .request("set_agent_feature_request", json!({}))
            .await
            .expect_err("times out");
        assert!(error.downcast_ref::<Refused>().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_after_paseo_hung_up_fails_as_closed_at_once() {
        let (heard, stream) =
            futures::channel::mpsc::unbounded::<Result<Message, std::convert::Infallible>>();
        let server_info = json!({"type": "session", "message": {"type": "status", "payload": {
            "status": "server_info",
        }}});
        heard
            .unbounded_send(Ok(Message::text(server_info.to_string())))
            .expect("open");
        let hello = Hello {
            client_id: "client-test".into(),
            client_type: "mobile",
            password: None,
        };
        let (upstream, _pushes, _) =
            Upstream::connect_over(futures::sink::drain(), stream, &hello, None, None)
                .await
                .expect("connects");
        drop(heard);
        tokio::time::sleep(Duration::from_secs(1)).await;

        let started = tokio::time::Instant::now();
        let error = upstream
            .request("fetch_agents_request", json!({}))
            .await
            .expect_err("closed");
        assert!(error.to_string().contains("closed"), "{error}");
        assert!(
            started.elapsed() < REQUEST_TIMEOUT,
            "waited out the reply timeout"
        );
    }

    async fn opened_after(frames: Vec<Message>) -> Result<Arc<Upstream>> {
        let (heard, stream) =
            futures::channel::mpsc::unbounded::<Result<Message, std::convert::Infallible>>();
        for frame in frames {
            heard.unbounded_send(Ok(frame)).expect("open");
        }
        let hello = Hello {
            client_id: "client-test".into(),
            client_type: "mobile",
            password: None,
        };
        Upstream::connect_over(futures::sink::drain(), stream, &hello, None, None)
            .await
            .map(|(upstream, _, _)| upstream)
    }

    fn server_info_at(version: &str) -> Message {
        Message::text(
            json!({"type": "session", "message": {"type": "status", "payload": {
                "status": "server_info", "version": version, "features": {},
            }}})
            .to_string(),
        )
    }

    #[tokio::test]
    async fn a_paseo_below_the_floor_is_refused_as_too_old() {
        let Err(error) = opened_after(vec![server_info_at("0.0.1")]).await else {
            panic!("opened");
        };
        assert_eq!(
            error.downcast_ref::<uniji_server::pipe::TooOld>(),
            Some(&uniji_server::pipe::TooOld {
                backend: "Paseo".into(),
                found: "0.0.1".into(),
                minimum: crate::version::MINIMUM_VERSION.into(),
            })
        );
    }

    #[tokio::test]
    async fn a_paseo_at_the_floor_opens() {
        opened_after(vec![server_info_at(crate::version::MINIMUM_VERSION)])
            .await
            .expect("opens");
    }

    fn close(code: u16, reason: &str) -> Message {
        Message::Close(Some(CloseFrame {
            code: code.into(),
            reason: reason.into(),
        }))
    }

    #[tokio::test]
    async fn a_close_before_server_info_without_a_rejection_reads_as_closed() {
        let Err(error) = opened_after(vec![close(1012, "Server disconnected")]).await else {
            panic!("opened");
        };
        assert!(error.downcast_ref::<Rejected>().is_none(), "{error:#}");
        assert_eq!(error.to_string(), "Server disconnected");
    }

    #[tokio::test]
    async fn a_hello_rejection_or_an_auth_close_reads_as_refused() {
        let rejected = json!({"type": "hello.rejected", "reason": "incorrect_password"});
        for frames in [
            vec![
                Message::text(rejected.to_string()),
                close(AUTH_FAILED, "Incorrect password"),
            ],
            vec![close(AUTH_FAILED, "Incorrect password")],
        ] {
            let Err(error) = opened_after(frames).await else {
                panic!("opened");
            };
            let refused = error.downcast_ref::<Rejected>().expect("refused");
            assert_eq!(refused.0, "Incorrect password");
        }
    }

    #[tokio::test]
    async fn a_request_refused_before_sending_leaves_no_waiter() {
        let (outbound, _outbound_rx) = mpsc::unbounded_channel();
        let upstream = Upstream {
            admit: Some(crate::relay::admit),
            ..Upstream::new(outbound, Duration::from_secs(5))
        };
        let text = "a".repeat(crate::relay::RELAY_CAP);

        let refused = upstream
            .request("send_agent_message_request", json!({ "text": text }))
            .await
            .expect_err("refused");
        assert!(
            refused.downcast_ref::<FrameTooLarge>().is_some(),
            "{refused:#}"
        );
        let pending = upstream
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        assert_eq!(pending.as_ref().map(HashMap::len), Some(0));
    }

    #[tokio::test]
    async fn a_read_cancelled_while_waiting_leaves_no_waiter() {
        let (outbound, _outbound_rx) = mpsc::unbounded_channel();
        let upstream = Upstream::new(outbound, Duration::from_secs(5));

        let cancelled = tokio::time::timeout(
            Duration::from_millis(20),
            upstream.read_file_within("/", "/never-answered", 1),
        )
        .await;

        assert!(cancelled.is_err(), "answered");
        let pending = upstream
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        assert_eq!(pending.as_ref().map(HashMap::len), Some(0));
    }

    #[tokio::test]
    async fn the_reply_timer_starts_once_the_frames_are_sent() {
        let (outbound, outbound_rx) = mpsc::unbounded_channel();
        let upstream = Arc::new(Upstream::new(outbound, Duration::from_millis(150)));
        tokio::spawn(slow_socket_that_replies_once_drained(
            Arc::clone(&upstream),
            outbound_rx,
            Duration::from_millis(100),
        ));

        let reply = upstream
            .request_with_frames("file.upload.request", json!({}), |_| {
                Ok(vec![vec![0x10], vec![0x11], vec![0x12]])
            })
            .await;
        assert!(reply.is_ok(), "{reply:?}");
    }

    #[tokio::test]
    async fn a_file_read_asks_from_the_root_and_gathers_the_frames() {
        let bytes = vec![9u8; 300 * 1024];
        let sent = bytes.clone();
        let asked = Arc::new(std::sync::Mutex::new(Value::Null));
        let seen = Arc::clone(&asked);
        let (upstream, _) = fake(move |request| {
            *seen.lock().unwrap_or_else(PoisonError::into_inner) = request.clone();
            fake_file_read(request, "image/jpeg", &sent)
        });

        let read = upstream
            .read_file("/tmp/paseo-attachments-1/a.jpg", 1 << 20)
            .await
            .expect("read");
        assert_eq!(read, bytes);
        let asked = asked.lock().unwrap_or_else(PoisonError::into_inner).clone();
        assert_eq!(asked["type"], "file_explorer_request");
        assert_eq!(asked["cwd"], "/");
        assert_eq!(asked["path"], "/tmp/paseo-attachments-1/a.jpg");
        assert_eq!(asked["mode"], "file");
        assert_eq!(asked["acceptBinary"], true);
        assert_eq!(asked["maxBytes"], 1 << 20);
    }

    #[tokio::test]
    async fn a_refused_file_read_is_paseos_refusal() {
        let (upstream, _) = fake(|_| {
            vec![json!({"type": "file_explorer_response", "payload": {
                "error": "ENOENT: no such file or directory, open '/t/a.png'",
            }})]
        });
        let error = upstream
            .read_file("/t/a.png", 10)
            .await
            .expect_err("refused");
        let refused = error.downcast_ref::<Refused>().expect("a refusal");
        assert!(refused.message.starts_with("ENOENT"), "{refused}");
    }

    #[tokio::test]
    async fn a_file_over_the_cap_is_refused_as_paseo_would() {
        let (upstream, _) = fake(|request| fake_file_read(request, "image/png", &[0; 64]));
        let error = upstream
            .read_file("/t/a.png", 10)
            .await
            .expect_err("refused");
        let refused = error.downcast_ref::<Refused>().expect("a refusal");
        assert_eq!(refused.message, TOO_LARGE);
    }
}
