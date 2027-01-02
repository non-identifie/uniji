//! An in-memory AHP host for the crate's tests.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use ahp::{Transport, TransportError, TransportMessage};
use ahp_types::JsonRpcMessage;
use ahp_types::messages::{
    JsonRpcErrorResponse, JsonRpcNotification, JsonRpcSuccessResponse, JsonRpcVersion,
};
use futures::{SinkExt as _, StreamExt as _};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{Notify, mpsc};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::StatusCode;
use uniji_server::pipe::OpenError;

use crate::connect;
use crate::hub::Hub;
use crate::hub::signin::Signing;

/// One half of an in-memory transport pair.
#[derive(Debug)]
pub struct MemTransport {
    tx: mpsc::Sender<TransportMessage>,
    rx: mpsc::Receiver<TransportMessage>,
}

impl Transport for MemTransport {
    async fn send(&mut self, msg: TransportMessage) -> Result<(), TransportError> {
        self.tx.send(msg).await.map_err(|_| TransportError::Closed)
    }

    async fn recv(&mut self) -> Result<Option<TransportMessage>, TransportError> {
        Ok(self.rx.recv().await)
    }
}

#[derive(Debug, Clone)]
enum Initialize {
    Speaking(String),
    Refusing(i32, String),
}

/// How a host answers `authenticate`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Authentication {
    Answering,
    Silent,
    /// A refusal repeats the token it was sent.
    Echoing,
}

/// When a session `createSession` makes is announced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Creation {
    Answered,
    /// `root/sessionAdded` goes out ahead of the answer.
    AnnouncedFirst,
}

/// How the host moves a chat, and when it announces the removal and the new session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Move {
    Answered,
    /// They go out ahead of the answer.
    AnnouncedFirst,
    /// Announced after the answer, the chats made from the one moved staying where they are.
    Alone,
}

/// The session `moveChat` moves a chat to.
pub const MOVED_SESSION: &str = "ahp-session:/moved";

fn notification(method: &str, params: Value) -> TransportMessage {
    TransportMessage::Parsed(JsonRpcMessage::Notification(JsonRpcNotification {
        jsonrpc: JsonRpcVersion::V2,
        method: method.to_string(),
        params: Some(params),
    }))
}

/// The `root/sessionAdded` naming `channel`.
fn added(channel: Option<&str>) -> TransportMessage {
    notification(
        "root/sessionAdded",
        json!({ "channel": "ahp-root://", "summary": {
            "resource": channel, "provider": "copilot", "title": "New", "status": 1,
            "createdAt": "2026-12-11T12:00:00Z", "modifiedAt": "2026-12-11T12:00:00Z",
        } }),
    )
}

/// A host answering `initialize` as scripted, keeping every message it is sent.
#[derive(Debug, Clone)]
pub struct FakeHost {
    initialize: Initialize,
    session_pages: Arc<Mutex<Vec<Vec<Value>>>>,
    snapshots: Arc<Mutex<Vec<(String, Value)>>>,
    reconnect: Option<Result<Value, (i32, String)>>,
    after_subscribe: Vec<(String, Value)>,
    /// Notifications sent ahead of each `listSessions` answer, by method.
    before_list: Vec<(String, Value)>,
    received: Arc<Mutex<Vec<Value>>>,
    to_client: Arc<Mutex<Option<mpsc::Sender<TransportMessage>>>>,
    hang_up: Arc<Mutex<Option<Arc<Notify>>>>,
    refusing_upgrades: Arc<AtomicBool>,
    refusing_logins: Arc<AtomicBool>,
    agents: Value,
    root_config: Value,
    /// The one token `authenticate` accepts; any is accepted when unset.
    accepted_token: Option<String>,
    authentication: Authentication,
    default_directory: Value,
    resolved_config: Value,
    /// Files on the host, by `file://` URI: their content, and whether it is base64.
    files: Vec<(String, String, bool)>,
    /// The `resourceRead`s still to fail: each URI and the code it fails with.
    failing_reads: Arc<Mutex<Vec<(String, i32)>>>,
    /// Whether each dispatched action is echoed back with its origin, as a host does.
    confirming: bool,
    /// Action kinds echoed back rejected, with the reason.
    rejecting: Vec<(String, String)>,
    /// The client id `initialize` named.
    client_id: Arc<Mutex<String>>,
    /// The next `serverSeq` an echo carries.
    echo_seq: Arc<std::sync::atomic::AtomicU64>,
    /// Symbolic links on the host: each `file://` prefix, and the one it resolves to.
    links: Vec<(String, String)>,
    /// What `fetchTurns` loads: by chat and cursor, the turns and the cursor after them.
    older: Vec<(String, String, Value)>,
    /// The `fromSeq` every `subscribe` snapshot carries.
    snapshot_seq: u64,
    /// The code and message `createSession` is refused with.
    session_refusal: Option<(i32, String)>,
    /// The code and message `createChat` is refused with.
    chat_refusal: Option<(i32, String)>,
    /// Whether a chat `createChat` makes is left with no snapshot, so subscribing to it fails.
    unservable_chats: bool,
    /// Whether `disposeSession` and `disposeChat` answer that the host has no such session or chat.
    forgetting_sessions: bool,
    creation: Creation,
    /// The code and message `moveChat` is refused with.
    move_refusal: Option<(i32, String)>,
    moving: Move,
}

impl FakeHost {
    /// A host that answers `initialize` with `version`.
    pub fn speaking(version: &str) -> Self {
        Self::new(Initialize::Speaking(version.to_string()))
    }

    /// A host that refuses `initialize` with `code` and `message`.
    pub fn refusing(code: i32, message: &str) -> Self {
        Self::new(Initialize::Refusing(code, message.to_string()))
    }

    fn new(initialize: Initialize) -> Self {
        Self {
            initialize,
            session_pages: Arc::default(),
            snapshots: Arc::default(),
            reconnect: None,
            after_subscribe: Vec::new(),
            before_list: Vec::new(),
            received: Arc::default(),
            to_client: Arc::default(),
            hang_up: Arc::default(),
            refusing_upgrades: Arc::default(),
            refusing_logins: Arc::default(),
            agents: Value::Null,
            root_config: json!({}),
            accepted_token: None,
            authentication: Authentication::Answering,
            default_directory: Value::Null,
            resolved_config: json!({ "schema": { "type": "object", "properties": {} }, "values": {} }),
            files: Vec::new(),
            failing_reads: Arc::default(),
            older: Vec::new(),
            snapshot_seq: 0,
            session_refusal: None,
            chat_refusal: None,
            unservable_chats: false,
            forgetting_sessions: false,
            creation: Creation::Answered,
            move_refusal: None,
            moving: Move::Answered,
            links: Vec::new(),
            confirming: false,
            rejecting: Vec::new(),
            client_id: Arc::default(),
            echo_seq: Arc::new(std::sync::atomic::AtomicU64::new(500)),
        }
    }

    /// `createSession` is refused with `code` and `message`.
    #[must_use]
    pub fn refusing_sessions(mut self, code: i32, message: &str) -> Self {
        self.session_refusal = Some((code, message.to_string()));
        self
    }

    /// `createChat` is refused with `code` and `message`.
    #[must_use]
    pub fn refusing_chats(mut self, code: i32, message: &str) -> Self {
        self.chat_refusal = Some((code, message.to_string()));
        self
    }

    /// `moveChat` is refused with `code` and `message`.
    #[must_use]
    pub fn refusing_moves(mut self, code: i32, message: &str) -> Self {
        self.move_refusal = Some((code, message.to_string()));
        self
    }

    /// `moveChat` leaves the chats made from the one it moves where they are.
    #[must_use]
    pub fn moving_chats_alone(mut self) -> Self {
        self.moving = Move::Alone;
        self
    }

    /// What a `moveChat` changed reaches the client before its answer.
    #[must_use]
    pub fn announcing_moves_first(mut self) -> Self {
        self.moving = Move::AnnouncedFirst;
        self
    }

    /// `disposeSession` and `disposeChat` are refused as naming what the host does not have.
    #[must_use]
    pub fn forgetting_sessions(mut self) -> Self {
        self.forgetting_sessions = true;
        self
    }

    /// `root/sessionAdded` for a session reaches the client before `createSession` answers.
    #[must_use]
    pub fn announcing_sessions_first(mut self) -> Self {
        self.creation = Creation::AnnouncedFirst;
        self
    }

    /// A chat `createChat` makes cannot be subscribed to.
    #[must_use]
    pub fn leaving_chats_unservable(mut self) -> Self {
        self.unservable_chats = true;
        self
    }

    /// `listSessions` answers these pages in turn, each pointing at the next.
    #[must_use]
    pub fn with_session_pages(self, pages: Vec<Vec<Value>>) -> Self {
        self.set_session_pages(pages);
        self
    }

    /// From now on, `listSessions` answers these pages.
    pub fn set_session_pages(&self, pages: Vec<Vec<Value>>) {
        if let Ok(mut held) = self.session_pages.lock() {
            *held = pages;
        }
    }

    /// `subscribe` to `channel` answers `state` as its snapshot.
    #[must_use]
    pub fn with_snapshot(self, channel: &str, state: Value) -> Self {
        self.set_snapshot(channel, state);
        self
    }

    /// Every `subscribe` snapshot reflects the host's actions through `seq`.
    #[must_use]
    pub fn with_snapshot_seq(mut self, seq: u64) -> Self {
        self.snapshot_seq = seq;
        self
    }

    /// From now on, `subscribe` to `channel` answers `state`.
    pub fn set_snapshot(&self, channel: &str, state: Value) {
        if let Ok(mut snapshots) = self.snapshots.lock() {
            snapshots.retain(|(held, _)| held != channel);
            snapshots.push((channel.to_string(), state));
        }
    }

    /// From now on, `subscribe` to `channel` is refused, as for a chat the host no longer has.
    pub fn drop_snapshot(&self, channel: &str) {
        if let Ok(mut snapshots) = self.snapshots.lock() {
            snapshots.retain(|(held, _)| held != channel);
        }
    }

    /// `method` with `params` reaches the client while a `listSessions` waits on its answer.
    #[must_use]
    pub fn notifying_before_list(mut self, method: &str, params: Value) -> Self {
        self.before_list.push((method.to_string(), params));
        self
    }

    /// Right after answering `subscribe` to `channel`, the host sends `params` as an `action`.
    #[must_use]
    pub fn acting_after_subscribe(mut self, channel: &str, params: Value) -> Self {
        self.after_subscribe.push((channel.to_string(), params));
        self
    }

    /// `initialize` answers a root snapshot offering `agents`.
    #[must_use]
    pub fn with_agents(mut self, agents: Value) -> Self {
        self.agents = agents;
        self
    }

    /// The root snapshot [`Self::with_agents`] offers holds these config values.
    #[must_use]
    pub fn with_root_config(mut self, values: Value) -> Self {
        self.root_config = values;
        self
    }

    /// `authenticate` accepts `token` and refuses any other as `AuthRequired`.
    #[must_use]
    pub fn accepting_token(mut self, token: &str) -> Self {
        self.accepted_token = Some(token.to_string());
        self
    }

    /// `authenticate` is never answered.
    #[must_use]
    pub fn ignoring_authentication(mut self) -> Self {
        self.authentication = Authentication::Silent;
        self
    }

    /// A refused `authenticate` repeats the token it was sent in its message, as a careless host
    /// might.
    #[must_use]
    pub fn echoing_refused_tokens(mut self) -> Self {
        self.authentication = Authentication::Echoing;
        self
    }

    /// `initialize` suggests `uri` as the directory to start in.
    #[must_use]
    pub fn with_default_directory(mut self, uri: &str) -> Self {
        self.default_directory = json!(uri);
        self
    }

    /// `resolveSessionConfig` answers `config`, a schema and its values; a session `createSession`
    /// makes carries it too.
    #[must_use]
    pub fn with_resolved_config(mut self, config: Value) -> Self {
        self.resolved_config = config;
        self
    }

    /// A text file at `uri`, which `resourceRead` serves and `resourceList` shows with its
    /// parent directories.
    #[must_use]
    pub fn with_file(mut self, uri: &str, text: &str) -> Self {
        self.files.push((uri.to_string(), text.to_string(), false));
        self
    }

    /// The next `resourceRead` of `uri` not already set to fail does, with `code`.
    #[must_use]
    pub fn failing_read(self, uri: &str, code: i32) -> Self {
        if let Ok(mut failing) = self.failing_reads.lock() {
            failing.push((uri.to_string(), code));
        }
        self
    }

    /// Every dispatched action is echoed back on its channel with its origin.
    #[must_use]
    pub fn confirming(mut self) -> Self {
        self.confirming = true;
        self
    }

    /// A dispatched action of `kind` is echoed back rejected for `reason`.
    #[must_use]
    pub fn rejecting(mut self, kind: &str, reason: &str) -> Self {
        self.rejecting.push((kind.to_string(), reason.to_string()));
        self
    }

    /// A symbolic link at `uri` to `target`, which `resourceResolve` follows.
    #[must_use]
    pub fn with_symlink(mut self, uri: &str, target: &str) -> Self {
        self.links.push((uri.to_string(), target.to_string()));
        self
    }

    /// A binary file at `uri`, its bytes given as base64.
    #[must_use]
    pub fn with_binary_file(mut self, uri: &str, base64: &str) -> Self {
        self.files.push((uri.to_string(), base64.to_string(), true));
        self
    }

    /// `fetchTurns` on `chat` with `cursor` dispatches `chat/turnsLoaded` with `turns` and
    /// `next`, as the host must before it answers.
    #[must_use]
    pub fn with_older_turns(
        mut self,
        chat: &str,
        cursor: &str,
        turns: &Value,
        next: Option<&str>,
    ) -> Self {
        let mut loaded = json!({ "type": "chat/turnsLoaded", "turns": turns });
        if let Some(next) = next {
            loaded["turnsNextCursor"] = json!(next);
        }
        self.older
            .push((chat.to_string(), cursor.to_string(), loaded));
        self
    }

    /// `reconnect` answers `result`.
    #[must_use]
    pub fn with_reconnect(mut self, result: Value) -> Self {
        self.reconnect = Some(Ok(result));
        self
    }

    /// `reconnect` is refused with `code` and `message`, as by a host started since.
    #[must_use]
    pub fn with_reconnect_refused(mut self, code: i32, message: &str) -> Self {
        self.reconnect = Some(Err((code, message.to_string())));
        self
    }

    /// From now on, refuses a new connection's upgrade, as a host whose token was revoked does.
    pub fn refuse_upgrades(&self) {
        self.refusing_upgrades.store(true, Ordering::Release);
    }

    /// From now on, takes a new connection's upgrade but refuses its token at `initialize` and
    /// `reconnect`, as a host checking credentials in the protocol does.
    pub fn refuse_logins(&self) {
        self.refusing_logins.store(true, Ordering::Release);
    }

    /// Closes the open connection, as a dropped socket would.
    pub fn drop_connection(&self) {
        if let Ok(mut held) = self.to_client.lock() {
            held.take();
        }
        if let Some(hang_up) = self.hang_up.lock().ok().and_then(|mut held| held.take()) {
            hang_up.notify_one();
        }
    }

    /// Sends the connected client a notification, as the host would of its own accord.
    pub async fn push(&self, method: &str, params: Value) {
        let to_client = self.to_client.lock().ok().and_then(|held| held.clone());
        if let Some(to_client) = to_client {
            let _ = to_client.send(notification(method, params)).await;
        }
    }

    /// The method of every request and notification, in the order they arrived.
    pub fn methods(&self) -> Vec<String> {
        self.received
            .lock()
            .map(|received| {
                received
                    .iter()
                    .filter_map(|message| message["method"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The params of every request or notification named `method`, in order.
    pub fn requests(&self, method: &str) -> Vec<Value> {
        self.received
            .lock()
            .map(|received| {
                received
                    .iter()
                    .filter(|message| message["method"] == method)
                    .map(|message| message["params"].clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The params of the first `dispatchAction` whose action is of type `kind`, waited for.
    pub async fn dispatched(&self, kind: &str) -> Option<Value> {
        for _ in 0..200 {
            let found = self
                .requests("dispatchAction")
                .into_iter()
                .find(|params| params["action"]["type"] == kind);
            if found.is_some() {
                return found;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        None
    }

    /// Serves the host on a loopback WebSocket, one connection per client, refusing a
    /// connection whose `tkn=` is not `token` with a 401. Answers the URL to dial.
    ///
    /// # Errors
    ///
    /// When no loopback port can be bound.
    pub async fn listen(&self, token: &str) -> std::io::Result<String> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let host = self.clone();
        let token = token.to_string();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(host.clone().upgraded(stream, token.clone()));
            }
        });
        Ok(url)
    }

    async fn upgraded<S: AsyncRead + AsyncWrite + Unpin>(self, stream: S, token: String) {
        let wanted = format!("tkn={token}");
        let admit = |request: &Request, response: Response| {
            let query = request.uri().query().unwrap_or_default();
            if query.split('&').any(|pair| pair == wanted) {
                Ok(response)
            } else {
                let mut refused = ErrorResponse::new(None);
                *refused.status_mut() = StatusCode::UNAUTHORIZED;
                Err(refused)
            }
        };
        if let Ok(socket) = tokio_tungstenite::accept_hdr_async(stream, admit).await {
            bridge(socket, self.transport()).await;
        }
    }

    /// Runs the host as a VS Code window opened on `user_data` does: on a socket of its own,
    /// published in the registry there with `token`.
    ///
    /// # Errors
    ///
    /// When the socket cannot be bound or the entry written.
    pub fn open_vscode(&self, user_data: &Path, token: &str) -> std::io::Result<VsCodeWindow> {
        static OPENED: AtomicU64 = AtomicU64::new(0);
        let instance = format!("window-{}", OPENED.fetch_add(1, Ordering::Relaxed));
        let socket = user_data.join(format!("{instance}.sock"));
        let listener = tokio::net::UnixListener::bind(&socket)?;
        let entries = user_data.join("agent-host/local-endpoint/entries");
        std::fs::create_dir_all(&entries)?;
        let entry = entries.join(format!("{instance}.json"));
        let published = json!({
            "schemaVersion": 2, "type": "editor", "pid": std::process::id(),
            "instanceId": instance, "protocolVersion": "1.1.0", "connectionToken": token,
            "endpoint": { "type": "socket", "path": socket }, "quality": "stable",
        });
        std::fs::write(&entry, published.to_string())?;
        let host = self.clone();
        let token = token.to_string();
        let serving = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(host.clone().upgraded(stream, token.clone()));
            }
        });
        Ok(VsCodeWindow {
            host: self.clone(),
            serving: serving.abort_handle(),
            left: [socket, entry],
        })
    }

    /// The client's half of a new connection, served until the client drops it.
    pub fn transport(&self) -> MemTransport {
        let (to_host, mut from_client) = mpsc::channel(256);
        let (to_client, from_host) = mpsc::channel(256);
        if let Ok(mut held) = self.to_client.lock() {
            *held = Some(to_client.clone());
        }
        let hang_up = Arc::new(Notify::new());
        if let Ok(mut held) = self.hang_up.lock() {
            *held = Some(Arc::clone(&hang_up));
        }
        let client = MemTransport {
            tx: to_host,
            rx: from_host,
        };
        let this = self.clone();
        tokio::spawn(async move {
            loop {
                let message = tokio::select! {
                    message = from_client.recv() => message,
                    () = hang_up.notified() => None,
                };
                let Some(message) = message else { break };
                let Ok(message) = message.into_parsed() else {
                    continue;
                };
                let value = serde_json::to_value(&message).unwrap_or_default();
                if let Ok(mut received) = this.received.lock() {
                    received.push(value);
                }
                if let JsonRpcMessage::Notification(sent) = &message
                    && let Some(echo) = this.echo(sent)
                {
                    let _ = to_client.send(notification("action", echo)).await;
                }
                if let JsonRpcMessage::Request(request) = message {
                    let channel = request
                        .params
                        .as_ref()
                        .and_then(|params| params["channel"].as_str())
                        .map(String::from);
                    let subscribing = request.method == "subscribe";
                    if request.method == "listSessions" && !this.before_list.is_empty() {
                        for (method, params) in &this.before_list {
                            let _ = to_client.send(notification(method, params.clone())).await;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                    if request.method == "createSession"
                        && this.creation == Creation::AnnouncedFirst
                    {
                        let _ = to_client.send(added(channel.as_deref())).await;
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                    if request.method == "fetchTurns"
                        && let Some(loaded) = this.loaded(request.params.as_ref())
                    {
                        let _ = to_client.send(notification("action", loaded)).await;
                    }
                    let mut moved = if request.method == "moveChat" {
                        this.moved(channel.as_deref().unwrap_or_default())
                    } else {
                        Vec::new()
                    };
                    if this.moving == Move::AnnouncedFirst && !moved.is_empty() {
                        for change in moved.drain(..) {
                            let _ = to_client.send(change).await;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                    if let Some(reply) = this.answer(request.id, &request.method, request.params)
                        && to_client
                            .send(TransportMessage::Parsed(reply))
                            .await
                            .is_err()
                    {
                        break;
                    }
                    for change in moved {
                        let _ = to_client.send(change).await;
                    }
                    let acting = this
                        .after_subscribe
                        .iter()
                        .filter(|(held, _)| subscribing && Some(held) == channel.as_ref());
                    for (_, params) in acting {
                        let _ = to_client.send(notification("action", params.clone())).await;
                    }
                }
            }
        });
        client
    }

    fn answer(&self, id: u64, method: &str, params: Option<Value>) -> Option<JsonRpcMessage> {
        let params = params.unwrap_or_default();
        if self.refusing_logins.load(Ordering::Acquire)
            && ["initialize", "reconnect"].contains(&method)
        {
            return Some(failure(id, -32007, "invalid token"));
        }
        match method {
            "initialize" => {
                if let (Ok(mut held), Some(client_id)) =
                    (self.client_id.lock(), params["clientId"].as_str())
                {
                    *held = client_id.to_string();
                }
                Some(self.initialized(id))
            }
            "listSessions" => Some(success(id, self.session_page(&params))),
            "subscribe" => Some(self.subscribed(id, &params)),
            "authenticate" if self.authentication == Authentication::Silent => None,
            "authenticate" => Some(match &self.accepted_token {
                Some(accepted) if params["token"] != accepted.as_str() => {
                    let sent = params["token"].as_str().unwrap_or_default();
                    let message = if self.authentication == Authentication::Echoing {
                        format!("invalid token {sent}")
                    } else {
                        "invalid token".to_string()
                    };
                    failure(id, -32007, &message)
                }
                _ => success(id, json!({})),
            }),
            "createSession" => Some(match &self.session_refusal {
                Some((code, message)) => failure(id, *code, message),
                None => self.created(id, &params),
            }),
            "createChat" => Some(self.chat_created(id, &params)),
            "moveChat" => Some(match &self.move_refusal {
                Some((code, message)) => failure(id, *code, message),
                None => success(id, json!({ "session": MOVED_SESSION })),
            }),
            "resolveSessionConfig" => Some(success(id, self.resolved_config.clone())),
            "disposeSession" if self.forgetting_sessions => {
                Some(failure(id, -32001, "Session not found"))
            }
            "disposeChat" if self.forgetting_sessions => Some(failure(id, -32008, "no such chat")),
            "disposeSession" | "disposeChat" => Some(success(id, Value::Null)),
            "fetchTurns" => Some(success(id, json!({}))),
            "resourceResolve" => {
                Some(self.resolved(id, params["uri"].as_str().unwrap_or_default()))
            }
            "resourceList" => Some(self.listed(id, params["uri"].as_str().unwrap_or_default())),
            "resourceRead" => Some(self.read(id, params["uri"].as_str().unwrap_or_default())),
            "reconnect" => self.reconnect.as_ref().map(|answer| match answer {
                Ok(result) => success(id, result.clone()),
                Err((code, message)) => failure(id, *code, message),
            }),
            _ => None,
        }
    }

    /// The `action` notification a `fetchTurns` with these params dispatches first.
    fn loaded(&self, params: Option<&Value>) -> Option<Value> {
        let params = params?;
        let (at, (chat, _, action)) =
            self.older
                .iter()
                .enumerate()
                .find(|(_, (chat, cursor, _))| {
                    params["channel"] == chat.as_str() && params["cursor"] == cursor.as_str()
                })?;
        Some(json!({ "channel": chat, "serverSeq": 1_000 + at, "action": action }))
    }

    /// `uri` with each link it passes through followed, then typed as a file or a directory.
    fn resolved(&self, id: u64, uri: &str) -> JsonRpcMessage {
        let mut canonical = uri.trim_end_matches('/').to_string();
        for (link, target) in &self.links {
            if canonical == *link || canonical.starts_with(&format!("{link}/")) {
                canonical = format!("{target}{}", &canonical[link.len()..]);
            }
        }
        let prefix = format!("{canonical}/");
        if let Some((_, data, binary)) = self.files.iter().find(|(file, _, _)| *file == canonical) {
            let size = if *binary {
                data.len() / 4 * 3
            } else {
                data.len()
            };
            return success(
                id,
                json!({ "uri": canonical, "type": "file", "size": size }),
            );
        }
        if self
            .files
            .iter()
            .any(|(file, _, _)| file.starts_with(&prefix))
            || self.default_directory.as_str() == Some(canonical.as_str())
        {
            return success(id, json!({ "uri": canonical, "type": "directory" }));
        }
        failure(id, -32008, "no such file or directory")
    }

    fn listed(&self, id: u64, uri: &str) -> JsonRpcMessage {
        if self.files.iter().any(|(file, _, _)| file == uri) {
            return failure(id, -32602, "not a directory");
        }
        let prefix = format!("{}/", uri.trim_end_matches('/'));
        let mut entries: Vec<Value> = Vec::new();
        for (file, _, _) in &self.files {
            let Some(rest) = file.strip_prefix(&prefix) else {
                continue;
            };
            let (name, kind) = match rest.split_once('/') {
                Some((name, _)) => (name, "directory"),
                None => (rest, "file"),
            };
            if !entries.iter().any(|entry| entry["name"] == name) {
                entries.push(json!({ "name": name, "type": kind }));
            }
        }
        if entries.is_empty() {
            return failure(id, -32008, "no such file or directory");
        }
        success(id, json!({ "entries": entries }))
    }

    fn read(&self, id: u64, uri: &str) -> JsonRpcMessage {
        let fails = self.failing_reads.lock().ok().and_then(|mut failing| {
            let at = failing.iter().position(|(held, _)| held == uri)?;
            Some(failing.remove(at).1)
        });
        if let Some(code) = fails {
            return failure(id, code, "could not read it just now");
        }
        match self.files.iter().find(|(file, _, _)| file == uri) {
            Some((_, data, binary)) => {
                let encoding = if *binary { "base64" } else { "utf-8" };
                success(id, json!({ "data": data, "encoding": encoding }))
            }
            None => failure(id, -32008, "no such file or directory"),
        }
    }

    fn session_page(&self, params: &Value) -> Value {
        let index = params["cursor"]
            .as_str()
            .and_then(|cursor| cursor.parse::<usize>().ok())
            .unwrap_or(0);
        let (items, pages) = self
            .session_pages
            .lock()
            .map(|pages| (pages.get(index).cloned().unwrap_or_default(), pages.len()))
            .unwrap_or_default();
        let mut page = json!({ "items": items });
        if index + 1 < pages {
            page["nextCursor"] = json!((index + 1).to_string());
        }
        page
    }

    fn subscribed(&self, id: u64, params: &Value) -> JsonRpcMessage {
        let channel = params["channel"].as_str().unwrap_or_default();
        match self.snapshot(channel) {
            Some(state) => success(
                id,
                json!({ "snapshot": { "resource": channel, "state": state, "fromSeq": self.snapshot_seq } }),
            ),
            None => failure(id, -32008, &format!("no channel {channel}")),
        }
    }

    /// A chat at the asked URI, holding the origin its `source` names: a fork copies the source's
    /// turns through the one it names, and an `initialMessage` starts the chat's active turn.
    fn chat_created(&self, id: u64, params: &Value) -> JsonRpcMessage {
        if let Some((code, message)) = &self.chat_refusal {
            return failure(id, *code, message);
        }
        let chat = params["chat"].as_str().unwrap_or_default();
        let source = &params["source"];
        let origin = match source.as_object() {
            Some(source) => Value::Object(source.clone()),
            None => json!({ "kind": "user" }),
        };
        let mut turns = Vec::new();
        if source["kind"] == "fork"
            && let Some(from) = source["chat"].as_str().and_then(|from| self.snapshot(from))
        {
            for turn in from["turns"].as_array().into_iter().flatten() {
                turns.push(turn.clone());
                if turn["id"] == source["turnId"] {
                    break;
                }
            }
        }
        let active = match params.get("initialMessage") {
            Some(message) => json!({
                "id": "first", "startedAt": "2026-12-11T10:00:00Z", "message": message,
                "responseParts": [],
            }),
            None => Value::Null,
        };
        if !self.unservable_chats {
            self.set_snapshot(
                chat,
                json!({
                    "resource": chat, "title": params["title"], "status": 1,
                    "modifiedAt": "2026-12-11T10:00:00Z", "turns": turns, "activeTurn": active,
                    "origin": origin,
                }),
            );
        }
        success(id, json!({}))
    }

    /// Moves `chat`, with the chats made from it unless it moves alone, to [`MOVED_SESSION`], and answers what the host
    /// says of it.
    fn moved(&self, chat: &str) -> Vec<TransportMessage> {
        if self.move_refusal.is_some() {
            return Vec::new();
        }
        let holds = |state: &Value| {
            let chats = state["chats"].as_array();
            chats.is_some_and(|chats| chats.iter().any(|held| held["resource"] == chat))
        };
        let from = self.snapshots.lock().ok().and_then(|snapshots| {
            let mut sessions = snapshots.iter();
            sessions.find(|(_, state)| holds(state)).cloned()
        });
        let Some((from, mut left)) = from else {
            return Vec::new();
        };
        let chats = left["chats"].as_array().cloned().unwrap_or_default();
        let (moving, staying): (Vec<Value>, Vec<Value>) = chats.into_iter().partition(|held| {
            held["resource"] == chat || self.moving != Move::Alone && held["origin"]["chat"] == chat
        });
        let mut session = left.clone();
        session["title"] = json!("Moved");
        session["defaultChat"] = json!(chat);
        session["chats"] = json!(moving);
        left["chats"] = json!(staying);
        self.set_snapshot(&from, left);
        self.set_snapshot(MOVED_SESSION, session);
        let created = added(Some(MOVED_SESSION));
        if let (TransportMessage::Parsed(message), Ok(mut pages)) =
            (&created, self.session_pages.lock())
            && let Ok(message) = serde_json::to_value(message)
        {
            pages.push(vec![message["params"]["summary"].clone()]);
        }
        let removed = moving.iter().map(|gone| {
            let seq = self.echo_seq.fetch_add(1, Ordering::Relaxed);
            let action = json!({ "type": "session/chatRemoved", "chat": gone["resource"] });
            let params = json!({ "channel": from, "serverSeq": seq, "action": action });
            notification("action", params)
        });
        removed.chain([created]).collect()
    }

    fn snapshot(&self, channel: &str) -> Option<Value> {
        self.snapshots.lock().ok().and_then(|snapshots| {
            snapshots
                .iter()
                .find(|(held, _)| held == channel)
                .map(|(_, state)| state.clone())
        })
    }

    /// A draft session at the asked channel, with one empty chat at `ahp-chat:/<provider>/<id>/main`.
    fn created(&self, id: u64, params: &Value) -> JsonRpcMessage {
        let channel = params["channel"].as_str().unwrap_or_default();
        let chat = format!("ahp-chat:/{}/main", channel.replace(":/", "/"));
        let taken = self
            .snapshots
            .lock()
            .is_ok_and(|snapshots| snapshots.iter().any(|(held, _)| held == channel));
        if taken {
            return failure(id, -32003, "Session already exists");
        }
        let mut config = self.resolved_config.clone();
        if let (Some(values), Some(chosen)) = (
            config["values"].as_object_mut(),
            params["config"].as_object(),
        ) {
            values.extend(chosen.clone());
        }
        self.set_snapshot(
            channel,
            json!({
                "provider": params["provider"], "title": "", "status": 1, "lifecycle": "creating",
                "activeClients": [], "config": config,
                "chats": [{ "resource": chat, "title": "", "status": 1, "modifiedAt": "2026-12-11T10:00:00Z" }],
                "defaultChat": chat,
            }),
        );
        self.set_snapshot(
            &chat,
            json!({
                "resource": chat, "title": "", "status": 1, "modifiedAt": "2026-12-11T10:00:00Z",
                "turns": [], "activeTurn": null,
            }),
        );
        success(id, Value::Null)
    }

    /// The echo of a `dispatchAction`, when this host echoes it.
    fn echo(&self, notification: &JsonRpcNotification) -> Option<Value> {
        let params = notification.params.as_ref()?;
        if notification.method != "dispatchAction" {
            return None;
        }
        let kind = params["action"]["type"].as_str()?;
        let rejection = self
            .rejecting
            .iter()
            .find(|(rejected, _)| rejected == kind)
            .map(|(_, reason)| reason.clone());
        if !self.confirming && rejection.is_none() {
            return None;
        }
        let client_id = self.client_id.lock().ok()?.clone();
        let mut echo = json!({
            "channel": params["channel"],
            "serverSeq": self.echo_seq.fetch_add(1, Ordering::Relaxed),
            "action": params["action"],
            "origin": { "clientId": client_id, "clientSeq": params["clientSeq"] },
        });
        if let Some(reason) = rejection {
            echo["rejectionReason"] = json!(reason);
        }
        Some(echo)
    }

    fn initialized(&self, id: u64) -> JsonRpcMessage {
        let snapshots = if self.agents.is_null() {
            json!([])
        } else {
            json!([{ "resource": "ahp-root://", "fromSeq": 0, "state": {
                "agents": self.agents,
                "config": { "schema": { "type": "object", "properties": {} }, "values": self.root_config },
            } }])
        };
        match &self.initialize {
            Initialize::Speaking(version) => success(
                id,
                json!({
                    "protocolVersion": version, "serverSeq": 0, "snapshots": snapshots,
                    "defaultDirectory": self.default_directory,
                }),
            ),
            Initialize::Refusing(code, message) => failure(id, *code, message),
        }
    }
}

fn failure(id: u64, code: i32, message: &str) -> JsonRpcMessage {
    JsonRpcMessage::ErrorResponse(JsonRpcErrorResponse {
        jsonrpc: JsonRpcVersion::V2,
        id,
        error: ahp_types::JsonRpcError {
            code,
            message: message.to_string(),
            data: None,
        },
    })
}

fn success(id: u64, result: Value) -> JsonRpcMessage {
    JsonRpcMessage::SuccessResponse(JsonRpcSuccessResponse {
        jsonrpc: JsonRpcVersion::V2,
        id,
        result,
    })
}

/// The version a handshake with `host` settles on, or why it fails to open.
///
/// # Errors
///
/// The open error the handshake's failure maps to.
pub async fn negotiate(host: &FakeHost) -> Result<String, OpenError> {
    connect::handshake(host.transport())
        .await
        .map(|initialized| initialized.protocol_version)
        .map_err(OpenError::from)
}

/// A hub over `host` that dials it again when its connection drops.
///
/// # Errors
///
/// As [`Hub::connect`].
pub async fn redialing(host: &FakeHost) -> Result<Arc<Hub>, connect::Error> {
    redialing_with(host, None).await
}

/// As [`redialing`], signing the host's agents in with `resource_token`.
///
/// # Errors
///
/// As [`Hub::connect`].
pub async fn redialing_signing_in(
    host: &FakeHost,
    resource_token: &str,
) -> Result<Arc<Hub>, connect::Error> {
    redialing_with(host, Some(resource_token.to_string())).await
}

async fn redialing_with(
    host: &FakeHost,
    resource_token: Option<String>,
) -> Result<Arc<Hub>, connect::Error> {
    let host = host.clone();
    Hub::dialled(
        Arc::new(move || {
            if host.refusing_upgrades.load(Ordering::Acquire) {
                return Box::pin(std::future::ready(Err(connect::Error::Refused(
                    "HTTP error: 401 Unauthorized".to_string(),
                ))));
            }
            let transport = host.transport();
            Box::pin(connect::open(transport))
        }),
        Signing::new(resource_token, "wss://host.test/"),
    )
    .await
}

/// A stand-in for an open VS Code window, whose host goes when it closes. The registry stays.
#[derive(Debug)]
pub struct VsCodeWindow {
    host: FakeHost,
    serving: tokio::task::AbortHandle,
    left: [PathBuf; 2],
}

impl VsCodeWindow {
    /// Closes the window, dropping the connection its host has open.
    pub fn close(self) {
        self.serving.abort();
        for path in &self.left {
            let _ = std::fs::remove_file(path);
        }
        self.host.drop_connection();
    }
}

/// Carries `client` over `socket` until either end closes.
async fn bridge<S: AsyncRead + AsyncWrite + Unpin>(
    socket: WebSocketStream<S>,
    client: MemTransport,
) {
    let (mut to_socket, mut from_socket) = socket.split();
    let MemTransport { tx, mut rx } = client;
    let inbound = async move {
        while let Some(Ok(message)) = from_socket.next().await {
            let message = match message {
                Message::Text(text) => TransportMessage::Text(text.to_string()),
                Message::Binary(bytes) => TransportMessage::Binary(bytes.into()),
                Message::Close(_) => break,
                _ => continue,
            };
            if tx.send(message).await.is_err() {
                break;
            }
        }
    };
    let outbound = async move {
        while let Some(message) = rx.recv().await {
            let text = match message {
                TransportMessage::Parsed(message) => {
                    serde_json::to_string(&message).unwrap_or_default()
                }
                TransportMessage::Text(text) => text,
                TransportMessage::Binary(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
            };
            if to_socket.send(Message::Text(text.into())).await.is_err() {
                break;
            }
        }
        let _ = to_socket.close().await;
    };
    tokio::select! {
        () = inbound => {}
        () = outbound => {}
    }
}
