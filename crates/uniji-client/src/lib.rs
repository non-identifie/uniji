//! Reach a Uniji daemon and speak the Uniji protocol to it.
//!
//! A client finds or starts a daemon, checks that a daemon already listening
//! runs what the client asked for, completes the `initialize` handshake and
//! writes requests onto the connection. The crate has no interface of its own:
//! what a client does with the connection is its business, and every client
//! shares this part. [`daemon::connect_or_spawn`] is the entry point, and
//! [`backends::Connectors`] reaches the backends the configuration declares.
//!
//! [`hub::serve`] serves one client connection from a daemon core and the servers it relays.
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
//!     .send_method("session/list", serde_json::json!({}))
//!     .await?;
//!
//! let mut lines = BufReader::new(daemon).lines();
//! let line = lines.next_line().await?.expect("one request line");
//! assert!(line.contains("session/list"));
//! assert_eq!((id, method), (uniji_protocol::envelope::RequestId::Number(1), "session/list"));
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
#[cfg(test)]
mod captured;
pub mod daemon;
pub mod hub;
pub mod link;
pub mod merge;
pub mod questions;
mod stamp;
pub mod transcript;
pub mod websocket;

use std::time::Duration;

use anyhow::{Result, bail};

pub use link::{
    ChannelLink, ChildLink, Incoming, LineReader, LineSink, LineSource, Link, UnixLink,
};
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
/// a refused device token, one `ws://` would carry in cleartext, a kind this build
/// leaves out, or a local daemon that advertises no agents.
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

/// A backend found by looking it up on this machine is not there. Its link is down, as after a
/// [`Refused`] dial, and a later dial looks again.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::exhaustive_structs)]
pub struct Away {
    /// Why, for a person.
    pub reason: String,
    /// Nothing is wrong: the program it runs in is closed.
    pub closed: bool,
}

impl Away {
    /// The one `error` is, or was caused by.
    pub fn within(error: &anyhow::Error) -> Option<&Self> {
        error.chain().find_map(|cause| cause.downcast_ref())
    }
}

impl std::fmt::Display for Away {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}

impl std::error::Error for Away {}

/// The server answered `initialize` with an error. Unlike [`Refused`], a later
/// dial may be taken.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::exhaustive_structs)]
pub struct InitializeRefused(pub String);

impl std::fmt::Display for InitializeRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "daemon refused the handshake: {}", self.0)
    }
}

impl std::error::Error for InitializeRefused {}

/// A link that stayed open for [`HANDSHAKE_TIMEOUT`] with no answer.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::exhaustive_structs)]
pub struct Unanswered {
    /// The last line the program carrying the link printed, if any.
    pub last_said: Option<String>,
}

impl std::fmt::Display for Unanswered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the daemon did not answer `initialize` within {}s",
            HANDSHAKE_TIMEOUT.as_secs()
        )
    }
}

impl std::error::Error for Unanswered {}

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

/// How long a link that takes no more writes has to say why it closed.
const CLOSE_REASON_WAIT: Duration = Duration::from_secs(1);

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
        Err(_) => Err(Unanswered {
            last_said: lines.last_said(),
        }
        .into()),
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
    let sent = writer
        .send(ClientRequest::Initialize(Box::new(initialize)))
        .await;
    let (id, _) = match sent {
        Ok(sent) => sent,
        Err(unsent) => {
            let closing = async {
                while lines.next_line().await?.is_some() {}
                Ok::<_, std::io::Error>(())
            };
            if let Ok(closed) = tokio::time::timeout(CLOSE_REASON_WAIT, closing).await {
                closed?;
            }
            return Err(unsent);
        }
    };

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
                    ResponsePayload::Error(error) => {
                        Err(InitializeRefused(error.to_string()).into())
                    }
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

        let link = ChannelLink::new(to_daemon, from_daemon);
        let connection = handshake(link, &Implementation::new("test", "0"))
            .await
            .unwrap_or_else(|error| panic!("the handshake completes; got {error:#}"));

        assert_eq!(connection.initialized.info.name, "in-memory");
        drop(daemon.await.expect("the daemon side finishes"));
        let mut lines = connection.lines;
        assert_eq!(lines.next_line().await.expect("an orderly close"), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_child_that_talks_and_hangs_is_quoted() {
        let mut command = tokio::process::Command::new("sh");
        command.args(["-c", "echo 'still trying' >&2; exec sleep 60"]);
        let link = ChildLink::spawn(command).expect("spawns");
        while link.last_said().is_none() {
            tokio::task::yield_now().await;
        }
        let error = handshake(link, &Implementation::new("test", "0"))
            .await
            .expect_err("nothing answers");
        let unanswered = error.downcast_ref::<Unanswered>().expect("a timeout");
        assert_eq!(unanswered.last_said.as_deref(), Some("still trying"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_that_fails_is_reported_while_the_other_end_stays_open() {
        let error = handshake(Deaf, &Implementation::new("test", "0"))
            .await
            .expect_err("nothing was sent");
        assert!(!error.is::<Unanswered>(), "{error:#}");
        assert!(format!("{error:#}").contains("broken pipe"), "{error:#}");
    }

    #[tokio::test]
    async fn an_initialize_the_server_refuses_is_told_from_a_link_that_fails() {
        let (to_server, mut server_reads) = mpsc::unbounded_channel::<String>();
        let (server_writes, from_server) = mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let line = server_reads.recv().await.expect("the client sends first");
            let Ok(Envelope::Request { id, .. }) = serde_json::from_str(&line) else {
                panic!("the first line is a request; got {line}");
            };
            let refusal = serde_json::json!({
                "jsonrpc": "2.0", "id": id, "error": {"code": -32000, "message": "not you"},
            });
            let _ = server_writes.send(refusal.to_string());
        });
        let link = ChannelLink::new(to_server, from_server);
        let error = handshake(link, &Implementation::new("test", "0"))
            .await
            .expect_err("refused");
        assert!(error.is::<InitializeRefused>(), "{error:#}");
        assert!(error.to_string().contains("not you"), "{error:#}");
        assert!(!Refused::within(&error), "a later dial may be taken");
    }

    /// A peer that closed its input and keeps its output open.
    #[derive(Debug)]
    struct Deaf;

    impl Link for Deaf {
        fn split(self: Box<Self>) -> (Box<dyn LineSink>, Box<dyn LineSource>) {
            (Box::new(Dead), Box::new(Self))
        }
    }

    impl LineSource for Deaf {
        fn next_incoming(&mut self) -> link::Receiving<'_> {
            Box::pin(std::future::pending())
        }
    }

    /// A child that exits before its first line is written, as `ssh` does on a host it cannot find.
    #[derive(Debug)]
    struct Dead;

    impl Link for Dead {
        fn split(self: Box<Self>) -> (Box<dyn LineSink>, Box<dyn LineSource>) {
            (Box::new(Self), Box::new(Self))
        }
    }

    impl LineSink for Dead {
        fn send_line<'a>(&'a mut self, _: &'a str) -> link::Sending<'a> {
            Box::pin(async { Err(std::io::ErrorKind::BrokenPipe.into()) })
        }
    }

    impl LineSource for Dead {
        fn next_incoming(&mut self) -> link::Receiving<'_> {
            Box::pin(async {
                Incoming::Closed {
                    reason: Some("ssh: Could not resolve hostname nowhere".to_string()),
                }
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_link_is_told_from_one_that_says_why() {
        let (link, _silent) = ChannelLink::pair();
        let error = handshake(link, &Implementation::new("test", "0"))
            .await
            .expect_err("nothing answers");
        assert_eq!(
            error.downcast_ref::<Unanswered>(),
            Some(&Unanswered { last_said: None })
        );
        assert_eq!(
            error.to_string(),
            "the daemon did not answer `initialize` within 10s"
        );
    }

    #[tokio::test]
    async fn a_link_dead_before_the_handshake_says_why() {
        let error = handshake(Dead, &Implementation::new("test", "0"))
            .await
            .expect_err("nothing answers");
        assert!(
            format!("{error:#}").contains("Could not resolve hostname"),
            "{error:#}"
        );
    }
}
