//! Reach a Uniji daemon and speak the Uniji protocol to it.
//!
//! A client finds or starts a daemon, checks that a daemon already listening
//! runs what the client asked for, completes the `initialize` handshake and
//! writes requests onto the connection. The crate has no interface of its own:
//! what a client does with the connection is its business, and every client
//! shares this part. [`daemon::connect_or_spawn`] is the entry point, and
//! [`backends::Connectors`] reaches the backends the configuration declares.
//!
//! [`merge::Merge`] holds several backends' connections and merges their session
//! lists, and the one session a client has open; [`transcript::Transcript`] reads a
//! transcript one entry at a time, so an entry that does not decode costs that
//! entry only. The crate knows no translator: a binary hands in one connector per
//! backend kind. Drawing is the client's own, as in `uniji-tui`, and answering is a
//! server's, as in `uniji-daemon`.
//!
//! # Example
//!
//! A [`DaemonWriter`] mints request ids and writes one JSON line per request
//! onto a [`Link`]. Here the other end of a socket pair stands in for the daemon:
//!
//! ```
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> anyhow::Result<()> {
//! use tokio::io::{AsyncBufReadExt as _, BufReader};
//! use tokio::net::UnixStream;
//! use uniji_client::{DaemonWriter, Link as _, UnixLink};
//!
//! let (client, daemon) = UnixStream::pair()?;
//! let (sink, _source) = Box::new(UnixLink::new(client)).split();
//! let mut writer = DaemonWriter::new(sink);
//!
//! let (id, method) = writer
//!     .send_method("_sh.uniji/session/list", serde_json::json!({}))
//!     .await?;
//!
//! let mut lines = BufReader::new(daemon).lines();
//! let line = lines.next_line().await?.expect("one request line");
//! assert!(line.contains("_sh.uniji/session/list"));
//! assert_eq!((id, method), (uniji_protocol::envelope::RequestId::Number(1), "_sh.uniji/session/list"));
//! # Ok(())
//! # }
//! ```
//!
//! # Stability
//!
//! The Rust API carries no stability promise: a release may change a type, a
//! function or a module. The protocol it speaks is versioned on its own.

pub mod asks;
pub mod backends;
pub mod daemon;
pub mod link;
pub mod merge;
pub mod questions;
pub mod transcript;
pub mod websocket;

use std::time::Duration;

use anyhow::{Result, bail};

pub use link::{ChildLink, Incoming, LineReader, LineSink, LineSource, Link, UnixLink};
pub use websocket::WebSocketLink;

use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload};
use uniji_protocol::initialize::{
    Implementation, InitializeRequest, InitializeRequestExt as _, InitializeResponse,
    InitializeResponseExt as _, protocol_version,
};
use uniji_protocol::prompt::CancelSessionNotification;
use uniji_protocol::push::ClientPresenceNotification;
use uniji_protocol::request::ClientRequest;

/// A backend turned this client away for a reason dialling again only repeats:
/// a refused device token, a kind this build leaves out, or a local daemon
/// running other adapters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused(pub String);

impl Refused {
    /// Whether `error`, or anything that caused it, is a refusal.
    pub fn within(error: &anyhow::Error) -> bool {
        error.chain().any(|cause| {
            cause.is::<Self>()
                || cause
                    .downcast_ref::<std::io::Error>()
                    .and_then(std::io::Error::get_ref)
                    .is_some_and(<dyn std::error::Error + Send + Sync>::is::<Self>)
        })
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Refused {}

/// Writes Uniji protocol requests onto a daemon connection, minting their ids.
#[derive(Debug)]
pub struct DaemonWriter {
    sink: Box<dyn LineSink>,
    next_id: i64,
}

impl DaemonWriter {
    /// A writer over the sending end of a link; its ids start at 1.
    pub fn new(sink: Box<dyn LineSink>) -> Self {
        Self { sink, next_id: 1 }
    }

    /// The id the next request is sent under.
    pub fn next_id(&self) -> RequestId {
        RequestId::Number(self.next_id)
    }

    /// Sends a request and returns its id alongside the method it called —
    /// the caller records the pair so the reply, which carries only the id,
    /// can be decoded into the right result type.
    ///
    /// # Errors
    ///
    /// When the request does not encode, or the connection refuses the write.
    pub async fn send(&mut self, request: ClientRequest) -> Result<(RequestId, &'static str)> {
        let method = request.method();
        let id = RequestId::Number(self.next_id);
        self.next_id += 1;
        let line = serde_json::to_string(&request.into_envelope(id.clone())?)?;
        self.sink.send_line(&line).await?;
        Ok((id, method))
    }

    /// [`Self::send`] for a method no [`ClientRequest`] names, such as a linked
    /// extension's.
    ///
    /// # Errors
    ///
    /// When `params` does not encode, or the connection refuses the write.
    pub async fn send_method(
        &mut self,
        method: &'static str,
        params: serde_json::Value,
    ) -> Result<(RequestId, &'static str)> {
        let id = RequestId::Number(self.next_id);
        self.next_id += 1;
        let line = serde_json::to_string(&Envelope::request(id.clone(), method, params))?;
        self.sink.send_line(&line).await?;
        Ok((id, method))
    }

    /// Sends ACP's `session/cancel` notification. Nothing answers it: the turn's end says
    /// whether it stopped.
    ///
    /// # Errors
    ///
    /// When the notification does not encode, or the connection refuses the write.
    pub async fn send_cancel(&mut self, cancel: CancelSessionNotification) -> Result<()> {
        let envelope = Envelope::notification(
            uniji_protocol::notification::CANCEL,
            serde_json::to_value(cancel)?,
        );
        let line = serde_json::to_string(&envelope)?;
        self.sink.send_line(&line).await?;
        Ok(())
    }

    /// Sends a reply this client owes the server, such as the answer to a request it withdrew.
    ///
    /// # Errors
    ///
    /// When the reply does not encode, or the connection refuses the write.
    pub async fn reply(&mut self, reply: &Envelope) -> Result<()> {
        let line = serde_json::to_string(reply)?;
        self.sink.send_line(&line).await?;
        Ok(())
    }

    /// Tells the daemon whether this client is being looked at.
    ///
    /// # Errors
    ///
    /// When the notification does not encode, or the connection refuses the write.
    pub async fn send_presence(&mut self, presence: ClientPresenceNotification) -> Result<()> {
        let envelope = Envelope::notification(
            uniji_protocol::notification::CLIENT_PRESENCE,
            serde_json::to_value(presence)?,
        );
        let line = serde_json::to_string(&envelope)?;
        self.sink.send_line(&line).await?;
        Ok(())
    }
}

/// How long to wait for the daemon to answer `initialize` before assuming it
/// never will. Bounded rather than open-ended because the daemon deliberately
/// outlives its clients: after an upgrade, a daemon predating the handshake
/// can still be listening on the socket, and it answers an `initialize` with
/// silence. Waiting forever there hangs the client before it does anything.
///
/// The message names no log: a daemon found already listening may be one a
/// service manager started, which logs elsewhere. The spawn path adds the log
/// it opened.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Completes the `initialize` handshake, which must be the first message on
/// `link`, and hands the link over as a [`daemon::Connection`].
/// `client` is what the request announces as the sender: the binary names its own release.
///
/// Deliberately finishes before a client commits to anything a failure would
/// have to be reported through — taking over the terminal, or starting to
/// stream — so a refusal like a version mismatch surfaces as a plain error.
///
/// # Errors
///
/// When the daemon refuses the handshake, names no Uniji protocol version or
/// one of another major, closes the connection first, or does not answer
/// within ten seconds.
pub async fn handshake(
    link: impl Link + 'static,
    client: &Implementation,
) -> Result<daemon::Connection> {
    handshake_with(link, InitializeRequest::uniji_client(client.clone())).await
}

/// [`handshake`] with an `initialize` of the caller's own, such as one declaring a server's
/// own members beside the protocol's.
///
/// # Errors
///
/// As [`handshake`].
pub async fn handshake_with(
    link: impl Link + 'static,
    initialize: InitializeRequest,
) -> Result<daemon::Connection> {
    let (sink, source) = Box::new(link).split();
    let mut writer = DaemonWriter::new(sink);
    let mut lines = LineReader::new(source);
    match tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        await_initialize(&mut writer, &mut lines, initialize),
    )
    .await
    {
        Ok(initialized) => Ok(daemon::Connection {
            writer,
            lines,
            initialized: initialized?,
        }),
        Err(_) => bail!(
            "the daemon did not answer `initialize` within {}s",
            HANDSHAKE_TIMEOUT.as_secs(),
        ),
    }
}

/// A reply naming no Uniji version, or another one, comes from a
/// server that would not stream the transcript this client reads.
fn agreed(result: InitializeResponse) -> Result<InitializeResponse> {
    let ours = protocol_version();
    match result.uniji() {
        Some(uniji) if ours.common(uniji.version).is_some() => Ok(result),
        Some(uniji) => bail!(
            "the daemon speaks Uniji protocol {}, this client {ours}",
            uniji.version
        ),
        None => bail!("the daemon names no Uniji protocol version; it predates this client"),
    }
}

async fn await_initialize(
    writer: &mut DaemonWriter,
    lines: &mut LineReader,
    initialize: InitializeRequest,
) -> Result<InitializeResponse> {
    let (id, _) = writer
        .send(ClientRequest::Initialize(Box::new(initialize)))
        .await?;

    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        match serde_json::from_str::<Envelope>(&line)? {
            Envelope::Response {
                id: Some(response_id),
                payload,
            } if response_id == id => {
                return match payload {
                    ResponsePayload::Result(result) => agreed(serde_json::from_value(result)?),
                    ResponsePayload::Error(error) => bail!("daemon refused the handshake: {error}"),
                    _ => bail!("daemon answered `initialize` with an unknown payload"),
                };
            }
            // A daemon that streams before answering is not an error; keep
            // reading rather than mistaking the first line for the reply.
            _ => {}
        }
    }

    bail!("daemon closed the connection before answering `initialize`")
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc;

    use super::*;
    use crate::link::{Incoming, LineSource};

    #[derive(Debug)]
    struct ChannelLink {
        outgoing: mpsc::UnboundedSender<String>,
        incoming: mpsc::UnboundedReceiver<String>,
    }

    #[derive(Debug)]
    struct ChannelSink(mpsc::UnboundedSender<String>);

    #[derive(Debug)]
    struct ChannelSource(mpsc::UnboundedReceiver<String>);

    impl Link for ChannelLink {
        fn split(self: Box<Self>) -> (Box<dyn LineSink>, Box<dyn LineSource>) {
            (
                Box::new(ChannelSink(self.outgoing)),
                Box::new(ChannelSource(self.incoming)),
            )
        }
    }

    impl LineSink for ChannelSink {
        fn send_line<'a>(
            &'a mut self,
            line: &'a str,
        ) -> std::pin::Pin<Box<dyn Future<Output = std::io::Result<()>> + Send + 'a>> {
            let sent = self
                .0
                .send(line.to_string())
                .map_err(|_| std::io::Error::other("the daemon side hung up"));
            Box::pin(async move { sent })
        }
    }

    impl LineSource for ChannelSource {
        fn next_incoming(
            &mut self,
        ) -> std::pin::Pin<Box<dyn Future<Output = Incoming> + Send + '_>> {
            Box::pin(async move {
                match self.0.recv().await {
                    Some(line) => Incoming::Line(line),
                    None => Incoming::Closed { reason: None },
                }
            })
        }
    }

    #[tokio::test]
    async fn handshake_over_an_in_memory_link() {
        let (to_daemon, mut daemon_reads) = mpsc::unbounded_channel::<String>();
        let (daemon_writes, from_daemon) = mpsc::unbounded_channel::<String>();
        let daemon = tokio::spawn(async move {
            let line = daemon_reads.recv().await.expect("the client sends first");
            let Ok(Envelope::Request { id, method, .. }) = serde_json::from_str(&line) else {
                panic!("the first line is a request; got {line}");
            };
            assert_eq!(method, uniji_protocol::method::INITIALIZE);
            let result = serde_json::json!({
                "protocolVersion": 2,
                "info": {"name": "in-memory", "version": "0"},
                "capabilities": {},
                "_meta": {"sh.uniji/initialize": {
                    "profile": "client",
                    "version": protocol_version(),
                }},
            });
            daemon_writes
                .send(serde_json::to_string(&Envelope::result(id, result)).expect("encodes"))
                .expect("the client is listening");
            daemon_writes
        });

        let link = ChannelLink {
            outgoing: to_daemon,
            incoming: from_daemon,
        };
        let connection = handshake(link, &Implementation::new("test", "0"))
            .await
            .unwrap_or_else(|error| panic!("the handshake completes; got {error:#}"));

        assert_eq!(connection.initialized.info.name, "in-memory");
        drop(daemon.await.expect("the daemon side finishes"));
        let mut lines = connection.lines;
        assert_eq!(lines.next_line().await.expect("an orderly close"), None);
    }
}
