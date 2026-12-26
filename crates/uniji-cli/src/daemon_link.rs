//! The connection an MCP server the daemon hands a session holds back to it.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use rmcp::model::{CallToolResult, ContentBlock};
use tokio::net::UnixStream;
use tokio::sync::{Mutex, oneshot};
use uniji_client::{DaemonWriter, UnixLink};
use uniji_protocol::daemon::{Profile, initialize_as};
use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload, RpcError, error_code};
use uniji_protocol::request::ClientRequest;

/// The variable that carries the daemon socket's path to the server.
pub const SOCKET_ENV: &str = "UNIJI_SOCKET";

const CLOSED: &str = "the Uniji daemon closed the connection";

type Pending = Arc<Mutex<HashMap<RequestId, oneshot::Sender<ResponsePayload>>>>;

/// How long a call waits for a restarting daemon before giving up on it.
const RECONNECT_WINDOW: Duration = Duration::from_secs(10);
const FIRST_RETRY: Duration = Duration::from_millis(100);
const LAST_RETRY: Duration = Duration::from_secs(1);

/// The daemon connection every tool call shares, dialled again when the
/// daemon restarts: the agent running this server outlives the daemon.
pub struct Link {
    socket: PathBuf,
    window: Duration,
    connection: Mutex<Arc<Connection>>,
}

/// One daemon connection. Its reader answers each call by id and drops the
/// events the daemon broadcasts to every connection.
struct Connection {
    writer: Mutex<DaemonWriter>,
    pending: Pending,
    closed: Arc<AtomicBool>,
}

impl Connection {
    async fn open(socket: &Path) -> Result<Self> {
        let stream = UnixStream::connect(socket)
            .await
            .with_context(|| format!("connecting to the Uniji daemon at {}", socket.display()))?;
        let uniji_client::daemon::Connection {
            writer, mut lines, ..
        } = uniji_client::handshake_with(
            UnixLink::new(stream),
            initialize_as(crate::client_implementation(), Profile::Trusted),
        )
        .await?;
        let pending: Pending = Arc::default();
        let answering = pending.clone();
        let closed = Arc::new(AtomicBool::new(false));
        let reader_closed = closed.clone();
        tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                if let Some((id, payload)) = answer_in(&line)
                    && let Some(waiting) = answering.lock().await.remove(&id)
                {
                    let _ = waiting.send(payload);
                }
            }
            reader_closed.store(true, Ordering::SeqCst);
            answering.lock().await.clear();
        });
        Ok(Self {
            writer: Mutex::new(writer),
            pending,
            closed,
        })
    }
}

/// The call `line` answers and its payload. A response that does not decode still answers
/// its call, with the decode error, so the call does not wait for an answer already given.
fn answer_in(line: &str) -> Option<(RequestId, ResponsePayload)> {
    match serde_json::from_str(line) {
        Ok(Envelope::Response {
            id: Some(id),
            payload,
        }) => Some((id, payload)),
        Ok(_) => None,
        Err(error) => {
            let raw: serde_json::Value = serde_json::from_str(line).ok()?;
            if raw.get("method").is_some() {
                return None;
            }
            let id = serde_json::from_value(raw.get("id")?.clone()).ok()?;
            let unread = RpcError::new(
                error_code::PARSE_ERROR,
                format!("the Uniji daemon's answer could not be read: {error}"),
            );
            Some((id, ResponsePayload::Error(unread)))
        }
    }
}

impl std::fmt::Debug for Link {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Link")
            .field("socket", &self.socket)
            .finish_non_exhaustive()
    }
}

impl Link {
    /// Dials the daemon on `socket` under the trusted profile.
    ///
    /// # Errors
    ///
    /// When the daemon cannot be reached or refuses the handshake.
    pub async fn connect(socket: &Path) -> Result<Self> {
        Self::connect_with(socket, RECONNECT_WINDOW).await
    }

    pub(crate) async fn connect_with(socket: &Path, window: Duration) -> Result<Self> {
        Ok(Self {
            socket: socket.to_path_buf(),
            window,
            connection: Mutex::new(Arc::new(Connection::open(socket).await?)),
        })
    }

    #[cfg(test)]
    async fn is_closed(&self) -> bool {
        self.connection.lock().await.closed.load(Ordering::SeqCst)
    }

    /// The open connection, dialling the daemon again while it restarts.
    async fn open_connection(&self) -> Result<Arc<Connection>, String> {
        let mut current = self.connection.lock().await;
        if !current.closed.load(Ordering::SeqCst) {
            return Ok(current.clone());
        }
        let deadline = tokio::time::Instant::now() + self.window;
        let mut delay = FIRST_RETRY;
        loop {
            match Connection::open(&self.socket).await {
                Ok(fresh) => {
                    *current = Arc::new(fresh);
                    return Ok(current.clone());
                }
                Err(error) if tokio::time::Instant::now() + delay > deadline => {
                    return Err(format!("the Uniji daemon could not be reached: {error:#}"));
                }
                Err(_) => {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(LAST_RETRY);
                }
            }
        }
    }

    /// Sends `request` and waits for its answer, as the daemon's result or its error message.
    ///
    /// # Errors
    ///
    /// The daemon's error message, or why it could not be reached.
    pub async fn call(&self, request: ClientRequest) -> Result<serde_json::Value, String> {
        self.call_outgoing(Outgoing::Request(Box::new(request)))
            .await
            .map_err(|refusal| refusal.message)
    }

    /// A linked extension's method, which no [`ClientRequest`] names.
    ///
    /// # Errors
    ///
    /// The daemon's error message, or why it could not be reached.
    pub async fn call_method(
        &self,
        method: &'static str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.call_refusable(method, params)
            .await
            .map_err(|refusal| refusal.message)
    }

    /// As [`Self::call_method`], keeping the error's `data`.
    ///
    /// # Errors
    ///
    /// The daemon's error, or why it could not be reached, with no `data`.
    pub async fn call_refusable(
        &self,
        method: &'static str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, Refusal> {
        self.call_outgoing(Outgoing::Method(method, params)).await
    }

    /// A call already sent when the connection closes is not sent again: the
    /// daemon may have acted on it, and a `post` must not land twice.
    async fn call_outgoing(&self, outgoing: Outgoing) -> Result<serde_json::Value, Refusal> {
        let connection = self.open_connection().await.map_err(Refusal::from)?;
        let (answered, answer) = oneshot::channel();
        {
            let mut pending = connection.pending.lock().await;
            if connection.closed.load(Ordering::SeqCst) {
                return Err(Refusal::from(CLOSED.to_string()));
            }
            let mut writer = connection.writer.lock().await;
            let sent = match outgoing {
                Outgoing::Request(request) => writer.send(*request).await,
                Outgoing::Method(method, params) => writer.send_method(method, params).await,
            };
            let (id, _) = sent.map_err(|error| {
                Refusal::from(format!("the Uniji daemon could not be reached: {error}"))
            })?;
            pending.insert(id, answered);
        }
        match answer.await {
            Ok(ResponsePayload::Result(value)) => Ok(value),
            Ok(ResponsePayload::Error(RpcError { message, data, .. })) => {
                Err(Refusal { message, data })
            }
            Err(_) => Err(Refusal::from(CLOSED.to_string())),
            Ok(_) => Err(Refusal::from(
                "the daemon answered with an unknown payload".to_string(),
            )),
        }
    }
}

/// A call's error: the daemon's message and `data`, or why it could not be reached.
#[derive(Debug)]
pub struct Refusal {
    /// The message, as a tool shows it.
    pub message: String,
    /// The daemon error's `data`, when it sent one.
    pub data: Option<serde_json::Value>,
}

impl From<String> for Refusal {
    fn from(message: String) -> Self {
        Self {
            message,
            data: None,
        }
    }
}

enum Outgoing {
    Request(Box<ClientRequest>),
    Method(&'static str, serde_json::Value),
}

/// A tool's result from what a call returned: its text, or its error as a tool error.
pub fn answered(outcome: Result<String, String>) -> CallToolResult {
    match outcome {
        Ok(text) => CallToolResult::success(vec![ContentBlock::text(text)]),
        Err(message) => CallToolResult::error(vec![ContentBlock::text(message)]),
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixListener;

    use super::*;

    const SOON: Duration = Duration::from_secs(5);

    /// A daemon that completes the handshake, then answers `answers` requests
    /// with `{"ok": true}` before hanging up.
    fn fake_daemon(socket: &Path, answers: usize) -> tokio::task::JoinHandle<()> {
        fake_daemon_answering(
            socket,
            answers,
            |id| serde_json::json!({"jsonrpc": "2.0", "id": id, "result": {"ok": true}}),
        )
    }

    /// Like [`fake_daemon`], answering each request after the handshake with `answer(id)`.
    fn fake_daemon_answering(
        socket: &Path,
        answers: usize,
        answer: fn(&serde_json::Value) -> serde_json::Value,
    ) -> tokio::task::JoinHandle<()> {
        let _ = std::fs::remove_file(socket);
        let listener = UnixListener::bind(socket).expect("binds");
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accepts");
            let (read, mut write) = stream.into_split();
            let mut lines = BufReader::new(read).lines();
            for answered in 0..=answers {
                let Ok(Some(line)) = lines.next_line().await else {
                    return;
                };
                let request: serde_json::Value = serde_json::from_str(&line).expect("json");
                let answer = if answered == 0 {
                    let result = serde_json::json!({
                        "protocolVersion": 2,
                        "info": {"name": "fake", "version": "0"},
                        "capabilities": {},
                        "_meta": {"sh.uniji/initialize": {
                            "version": uniji_protocol::initialize::protocol_version(),
                        }},
                    });
                    serde_json::json!({"jsonrpc": "2.0", "id": request["id"], "result": result})
                } else {
                    answer(&request["id"])
                };
                write
                    .write_all(format!("{answer}\n").as_bytes())
                    .await
                    .expect("answers");
            }
        })
    }

    async fn wait_closed(link: &Link) {
        tokio::time::timeout(SOON, async {
            while !link.is_closed().await {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the link sees the daemon go");
    }

    #[tokio::test]
    async fn a_call_after_the_daemon_restarts_reaches_the_new_one() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("uniji.sock");
        fake_daemon(&socket, 0);
        let link = Link::connect(&socket).await.expect("connects");
        wait_closed(&link).await;

        fake_daemon(&socket, 1);
        let answer =
            tokio::time::timeout(SOON, link.call_method("_test/ping", serde_json::json!({})))
                .await
                .expect("answered in time");
        assert_eq!(answer, Ok(serde_json::json!({"ok": true})));
    }

    #[tokio::test]
    async fn an_answer_that_does_not_decode_ends_the_call_with_why() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("uniji.sock");
        let daemon = fake_daemon_answering(
            &socket,
            1,
            |id| serde_json::json!({"jsonrpc": "2.0", "id": id, "error": "not an object"}),
        );
        let link = Link::connect(&socket).await.expect("connects");

        let answer =
            tokio::time::timeout(SOON, link.call_method("_test/ping", serde_json::json!({})))
                .await
                .expect("answered in time");
        let error = answer.expect_err("the answer is unreadable");
        assert!(error.contains("could not be read"), "{error}");
        daemon.abort();
    }

    #[tokio::test]
    async fn a_daemon_that_never_returns_is_unreachable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("uniji.sock");
        fake_daemon(&socket, 0);
        let link = Link::connect_with(&socket, Duration::from_millis(300))
            .await
            .expect("connects");
        wait_closed(&link).await;

        let answer =
            tokio::time::timeout(SOON, link.call_method("_test/ping", serde_json::json!({})))
                .await
                .expect("answered in time");
        let error = answer.expect_err("nobody answers");
        assert!(error.contains("could not be reached"), "{error}");
    }
}
