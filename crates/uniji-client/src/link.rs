//! What carries protocol lines between a client and a backend.
//!
//! A [`Link`] sends a line and yields what arrives, whatever carries it. The
//! handshake and the connection are written against a link and never against
//! a kind; the Unix socket to a local daemon is [`UnixLink`], the WebSocket
//! to a `uniji` backend is [`crate::WebSocketLink`], and a translator started
//! as a child process is [`ChildLink`].

use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;

use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::io::{
    AsyncBufReadExt as _, AsyncRead, AsyncWrite, AsyncWriteExt as _, BufReader, Lines,
};
use tokio::net::UnixStream;
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::task::AbortOnDropHandle;

pub(crate) type Sending<'a> = Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>>;
pub(crate) type Receiving<'a> = Pin<Box<dyn Future<Output = Incoming> + Send + 'a>>;

/// What a link yields next.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::exhaustive_enums)]
pub enum Incoming {
    /// One protocol line, without its terminator.
    Line(String),
    /// The link closed. Once closed, it yields nothing else.
    Closed {
        /// Why, when the close was not an orderly end.
        reason: Option<String>,
    },
    /// The backend refused this client, so dialling again changes nothing until
    /// the person acts. Once refused, the link yields nothing else.
    Refused {
        /// What the backend said.
        reason: String,
    },
}

/// A connection to a backend that carries one protocol message per line.
///
/// Split into its two ends so that reading and writing can be driven from
/// different tasks.
pub trait Link: Send {
    /// The end that sends lines, and the end that yields them.
    fn split(self: Box<Self>) -> (Box<dyn LineSink>, Box<dyn LineSource>);
}

impl Link for Box<dyn Link> {
    fn split(self: Box<Self>) -> (Box<dyn LineSink>, Box<dyn LineSource>) {
        (*self).split()
    }
}

/// The sending end of a [`Link`].
pub trait LineSink: Send + fmt::Debug {
    /// Sends `line`, which carries no terminator; the link adds its own.
    fn send_line<'a>(&'a mut self, line: &'a str) -> Sending<'a>;
}

/// The receiving end of a [`Link`].
pub trait LineSource: Send + fmt::Debug {
    /// The next line, or the close.
    fn next_incoming(&mut self) -> Receiving<'_>;

    /// What the program carrying the link last said beside the protocol, while
    /// the link is still open.
    fn last_said(&self) -> Option<String> {
        None
    }
}

/// The receiving end of a link, read line by line.
#[derive(Debug)]
pub struct LineReader {
    source: Box<dyn LineSource>,
}

impl LineReader {
    /// Takes the receiving end [`Link::split`] returned.
    pub fn new(source: Box<dyn LineSource>) -> Self {
        Self { source }
    }

    /// The next line, or the close with its reason.
    pub async fn next_incoming(&mut self) -> Incoming {
        self.source.next_incoming().await
    }

    pub(crate) fn last_said(&self) -> Option<String> {
        self.source.last_said()
    }

    /// The next line; `None` when the link ended in order.
    ///
    /// # Errors
    ///
    /// When the link closed for a reason, which the error carries.
    pub async fn next_line(&mut self) -> io::Result<Option<String>> {
        match self.next_incoming().await {
            Incoming::Line(line) => Ok(Some(line)),
            Incoming::Closed { reason: None } => Ok(None),
            Incoming::Closed {
                reason: Some(reason),
            } => Err(io::Error::other(reason)),
            Incoming::Refused { reason } => Err(io::Error::other(crate::Refused(reason))),
        }
    }
}

/// An in-memory link: what is sent goes out on one channel, and what the other
/// end sends arrives on another. Its close is the other end dropping its sender.
#[derive(Debug)]
pub struct ChannelLink {
    outgoing: mpsc::UnboundedSender<String>,
    incoming: mpsc::UnboundedReceiver<String>,
}

impl ChannelLink {
    /// A link sending on `outgoing` and yielding what `incoming` receives.
    pub fn new(
        outgoing: mpsc::UnboundedSender<String>,
        incoming: mpsc::UnboundedReceiver<String>,
    ) -> Self {
        Self { outgoing, incoming }
    }

    /// Two links joined to each other: what one sends, the other yields.
    pub fn pair() -> (Self, Self) {
        let (to_second, from_first) = mpsc::unbounded_channel();
        let (to_first, from_second) = mpsc::unbounded_channel();
        (
            Self::new(to_second, from_second),
            Self::new(to_first, from_first),
        )
    }
}

impl Link for ChannelLink {
    fn split(self: Box<Self>) -> (Box<dyn LineSink>, Box<dyn LineSource>) {
        (
            Box::new(ChannelSink(self.outgoing)),
            Box::new(ChannelSource(self.incoming)),
        )
    }
}

#[derive(Debug)]
struct ChannelSink(mpsc::UnboundedSender<String>);

impl LineSink for ChannelSink {
    fn send_line<'a>(&'a mut self, line: &'a str) -> Sending<'a> {
        let sent = self
            .0
            .send(line.to_string())
            .map_err(|_| io::Error::other("the other end hung up"));
        Box::pin(async move { sent })
    }
}

#[derive(Debug)]
struct ChannelSource(mpsc::UnboundedReceiver<String>);

impl LineSource for ChannelSource {
    fn next_incoming(&mut self) -> Receiving<'_> {
        Box::pin(async move {
            match self.0.recv().await {
                Some(line) => Incoming::Line(line),
                None => Incoming::Closed { reason: None },
            }
        })
    }
}

/// A Unix socket to a local daemon.
#[derive(Debug)]
pub struct UnixLink {
    stream: UnixStream,
}

impl UnixLink {
    /// A link over a connected socket.
    pub fn new(stream: UnixStream) -> Self {
        Self { stream }
    }
}

impl Link for UnixLink {
    fn split(self: Box<Self>) -> (Box<dyn LineSink>, Box<dyn LineSource>) {
        let (read_half, write_half) = self.stream.into_split();
        (
            Box::new(StreamSink::new(write_half)),
            Box::new(StreamSource(BufReader::new(read_half).lines())),
        )
    }
}

/// A child process that speaks the protocol on its stdin and stdout, one
/// message per line. Dropping the receiving end kills it.
#[derive(Debug)]
pub struct ChildLink {
    child: Child,
    stdin: ChildStdin,
    stdout: ChildStdout,
    last_error: Arc<Mutex<Option<String>>>,
    stderr: JoinHandle<()>,
    refusal_exit: Option<i32>,
}

impl ChildLink {
    /// Starts `command` with its three streams piped; its stderr is kept back
    /// from the terminal, and its last line becomes the link's close reason.
    ///
    /// # Errors
    ///
    /// When the program cannot be started.
    pub fn spawn(mut command: Command) -> io::Result<Self> {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let missing = || io::Error::other("the child's pipes were not opened");
        let stdin = child.stdin.take().ok_or_else(missing)?;
        let stdout = child.stdout.take().ok_or_else(missing)?;
        let stderr = child.stderr.take().ok_or_else(missing)?;
        let last_error = Arc::new(Mutex::new(None));
        let kept = Arc::clone(&last_error);
        let stderr = tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let line = line.trim();
                if !line.is_empty() {
                    *kept.lock().unwrap_or_else(PoisonError::into_inner) = Some(line.to_owned());
                }
            }
        });
        Ok(Self {
            child,
            stdin,
            stdout,
            last_error,
            stderr,
            refusal_exit: None,
        })
    }

    #[cfg(test)]
    pub(crate) fn last_said(&self) -> Option<String> {
        held(&self.last_error)
    }

    /// Reads the child exiting with `code` as the backend refusing this client,
    /// its last stderr line the refusal.
    #[must_use]
    pub fn refusing_with(self, code: i32) -> Self {
        Self {
            refusal_exit: Some(code),
            ..self
        }
    }
}

fn held(last_error: &Mutex<Option<String>>) -> Option<String> {
    last_error
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

impl Link for ChildLink {
    fn split(self: Box<Self>) -> (Box<dyn LineSink>, Box<dyn LineSource>) {
        (
            Box::new(StreamSink::new(self.stdin)),
            Box::new(ChildSource {
                lines: StreamSource(BufReader::new(self.stdout).lines()),
                child: self.child,
                last_error: self.last_error,
                stderr: Some(AbortOnDropHandle::new(self.stderr)),
                refusal_exit: self.refusal_exit,
            }),
        )
    }
}

#[derive(Debug)]
struct ChildSource {
    stderr: Option<AbortOnDropHandle<()>>,
    lines: StreamSource<ChildStdout>,
    child: Child,
    last_error: Arc<Mutex<Option<String>>>,
    refusal_exit: Option<i32>,
}

impl ChildSource {
    async fn closed(&mut self) -> Incoming {
        let status = self.child.wait().await;
        if let Some(stderr) = self.stderr.take() {
            // Detached, so a cancelled wait leaves the reader running.
            let _ = stderr.detach().await;
        }
        let last_error = self
            .last_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let reason = match status {
            Ok(status) if status.success() => None,
            Ok(status) if status.code().is_some() && status.code() == self.refusal_exit => {
                return Incoming::Refused {
                    reason: last_error.unwrap_or_else(|| format!("it exited with {status}")),
                };
            }
            Ok(status) => last_error.or_else(|| Some(format!("it exited with {status}"))),
            Err(error) => Some(error.to_string()),
        };
        Incoming::Closed { reason }
    }
}

impl LineSource for ChildSource {
    fn next_incoming(&mut self) -> Receiving<'_> {
        Box::pin(async move {
            match self.lines.next_incoming().await {
                Incoming::Closed { reason: None } => self.closed().await,
                other => other,
            }
        })
    }

    fn last_said(&self) -> Option<String> {
        held(&self.last_error)
    }
}

#[derive(Debug)]
struct StreamSink<W> {
    writer: W,
    /// What is left to write of the lines sent, so one dropped half-written is finished first.
    unwritten: VecDeque<u8>,
}

impl<W> StreamSink<W> {
    fn new(writer: W) -> Self {
        Self {
            writer,
            unwritten: VecDeque::new(),
        }
    }
}

impl<W: AsyncWrite + Unpin + Send + fmt::Debug> LineSink for StreamSink<W> {
    fn send_line<'a>(&'a mut self, line: &'a str) -> Sending<'a> {
        Box::pin(async move {
            self.unwritten.extend(line.as_bytes());
            self.unwritten.push_back(b'\n');
            self.writer.write_all_buf(&mut self.unwritten).await?;
            self.writer.flush().await
        })
    }
}

#[derive(Debug)]
struct StreamSource<R>(Lines<BufReader<R>>);

impl<R: AsyncRead + Unpin + Send + fmt::Debug> LineSource for StreamSource<R> {
    fn next_incoming(&mut self) -> Receiving<'_> {
        Box::pin(async move {
            match self.0.next_line().await {
                Ok(Some(line)) => Incoming::Line(line),
                Ok(None) => Incoming::Closed { reason: None },
                Err(error) => Incoming::Closed {
                    reason: Some(error.to_string()),
                },
            }
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::time::{Duration, Instant};

    use super::*;

    #[tokio::test]
    async fn a_line_dropped_half_written_does_not_cut_into_the_next() {
        let (ours, theirs) = tokio::io::duplex(4);
        let mut sink = StreamSink::new(ours);
        let write = tokio::time::timeout(Duration::from_millis(20), sink.send_line("dropped"));
        write.await.expect_err("the pipe is full");

        let reading = tokio::spawn(async move {
            let mut lines = BufReader::new(theirs).lines();
            [lines.next_line().await, lines.next_line().await].map(|line| line.unwrap())
        });
        sink.send_line("next").await.expect("written");
        drop(sink);

        let read = reading.await.unwrap();
        assert_eq!(
            read,
            [Some("dropped".to_string()), Some("next".to_string())]
        );
    }

    fn sh(script: &str) -> tokio::process::Command {
        let mut command = tokio::process::Command::new("sh");
        command.args(["-c", script]);
        command
    }

    #[tokio::test]
    async fn a_child_link_carries_lines_both_ways() {
        let link = ChildLink::spawn(sh("read line; echo \"got $line\"")).unwrap();
        let (mut sink, mut source) = Box::new(link).split();
        sink.send_line("hello").await.unwrap();
        assert_eq!(
            source.next_incoming().await,
            Incoming::Line("got hello".into())
        );
        assert_eq!(
            source.next_incoming().await,
            Incoming::Closed { reason: None }
        );
    }

    #[tokio::test]
    async fn a_child_that_fails_closes_with_its_last_stderr_line() {
        let link = ChildLink::spawn(sh(
            "echo noise >&2; echo 'the server refused the password' >&2; exit 3",
        ))
        .unwrap();
        let (_sink, mut source) = Box::new(link).split();
        assert_eq!(
            source.next_incoming().await,
            Incoming::Closed {
                reason: Some("the server refused the password".into())
            }
        );
    }

    #[tokio::test]
    async fn a_silent_child_that_fails_closes_with_its_status() {
        let link = ChildLink::spawn(sh("exit 3")).unwrap();
        let (_sink, mut source) = Box::new(link).split();
        let Incoming::Closed {
            reason: Some(reason),
        } = source.next_incoming().await
        else {
            panic!("a failed child closes with a reason");
        };
        assert!(reason.contains("exit status: 3"), "{reason}");
    }

    #[tokio::test]
    async fn a_child_exiting_with_its_refusal_code_is_refused() {
        let link = ChildLink::spawn(sh("echo 'uniji: Incorrect password' >&2; exit 9"))
            .unwrap()
            .refusing_with(9);
        let (_sink, source) = Box::new(link).split();
        let mut lines = LineReader::new(source);
        let error = lines.next_line().await.expect_err("the child refused");
        assert_eq!(error.to_string(), "uniji: Incorrect password");
        assert!(crate::Refused::within(&anyhow::Error::from(error)));
    }

    #[tokio::test]
    async fn another_failure_is_not_a_refusal() {
        let link = ChildLink::spawn(sh("echo 'uniji: gone' >&2; exit 1"))
            .unwrap()
            .refusing_with(9);
        let (_sink, source) = Box::new(link).split();
        let error = LineReader::new(source)
            .next_line()
            .await
            .expect_err("the child failed");
        assert_eq!(error.to_string(), "uniji: gone");
        assert!(!crate::Refused::within(&anyhow::Error::from(error)));
    }

    #[tokio::test]
    async fn dropping_the_link_ends_the_child() {
        let link = ChildLink::spawn(sh("echo $$; exec sleep 60")).unwrap();
        let (sink, mut source) = Box::new(link).split();
        let Incoming::Line(pid) = source.next_incoming().await else {
            panic!("the child prints its pid");
        };
        drop((sink, source));
        let deadline = Instant::now() + Duration::from_secs(5);
        while std::process::Command::new("kill")
            .args(["-0", &pid])
            .status()
            .unwrap()
            .success()
        {
            assert!(
                Instant::now() < deadline,
                "the child {pid} outlived its link"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}
