//! The Uniji protocol over a pair of channels, for a client in the same process.

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{Result, bail};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::{mpsc, watch};
use tokio::task::AbortHandle;
use tokio_util::task::AbortOnDrop;

use crate::backend::Backend;
use crate::credential::CleartextCredential;
use crate::serve::{self, EVENT_BACKLOG};
use crate::transport::{ByteLines, LineSink, LineStream};

/// What a [`Pipe`] hands its client next.
// A client maps every delivery to its own reading, so a new kind must fail its build.
#[allow(clippy::exhaustive_enums)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Delivery {
    /// One message from the server, a JSON text.
    Frame(String),
    /// The connection ended; the reason is the backend's, when the backend is what went.
    Closed(Option<String>),
}

/// The translator behind a [`Pipe`] has stopped reading.
#[derive(Debug, thiserror::Error)]
#[error("the pipe to the translator is closed")]
pub struct PipeClosed;

/// Why a translator could not open, classed by what a person can do about it.
// A client maps each class to what it shows, so a new class must fail its build.
#[allow(clippy::exhaustive_enums)]
#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    /// Nothing answered at the backend's address.
    #[error("the server cannot be reached: {0}")]
    Unreachable(String),
    /// The backend answered and refused, such as a credential it no longer accepts.
    #[error("the server refused the connection: {0}")]
    Refused(String),
    /// The backend runs a version newer than any this build was read against.
    #[error(
        "the server runs {found}, a version this build does not know; it was read against {known}"
    )]
    UnknownVersion {
        /// The version the backend reports.
        found: String,
        /// The newest version this build was read against.
        known: String,
    },
    /// The backend runs a version older than this build serves.
    #[error(transparent)]
    TooOld(TooOld),
    /// This side would not send its credential in cleartext, so only another address opens it.
    #[error(transparent)]
    Cleartext(CleartextCredential),
    /// The backend is looked up and is not there, or cannot be used as it is: a later look may
    /// find one that can.
    #[error("{reason}")]
    Away {
        /// Why, for a person.
        reason: String,
        /// Nothing is wrong: the program it runs in is closed.
        closed: bool,
    },
    /// Anything else, with its message.
    #[error("{0}")]
    Failed(String),
}

/// The backend runs a version older than the oldest this build serves; an open
/// failing with it is [`OpenError::TooOld`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "{backend} {found} is older than this build serves; update {backend} to {minimum} or later"
)]
pub struct TooOld {
    /// The backend's name, as a person knows it.
    pub backend: String,
    /// The version it runs.
    pub found: String,
    /// The oldest version this build serves.
    pub minimum: String,
}

/// The backend answered and refused; an open failing with it is [`OpenError::Refused`].
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct Refused(pub String);

/// Nothing answered at the backend's address; an open failing with it is [`OpenError::Unreachable`].
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct Unreachable(pub String);

impl From<anyhow::Error> for OpenError {
    fn from(error: anyhow::Error) -> Self {
        if let Some(Refused(reason)) = error.downcast_ref() {
            return Self::Refused(reason.clone());
        }
        if let Some(Unreachable(reason)) = error.downcast_ref() {
            return Self::Unreachable(reason.clone());
        }
        if let Some(too_old) = error.downcast_ref::<TooOld>() {
            return Self::TooOld(too_old.clone());
        }
        if let Some(cleartext) = error.downcast_ref::<CleartextCredential>() {
            return Self::Cleartext(cleartext.clone());
        }
        Self::Failed(format!("{error:#}"))
    }
}

/// A connected client's end. Dropping it ends the connection and stops the
/// translator behind it.
#[derive(Debug)]
pub struct Pipe {
    // First, so the tasks are aborted before the channels close.
    tasks: Vec<AbortOnDrop>,
    to_hub: mpsc::UnboundedSender<String>,
    from_hub: mpsc::Receiver<Delivery>,
}

/// The translator's end of a [`Pipe`].
#[derive(Debug)]
pub struct Ends {
    /// What the client sends, one message per line.
    pub lines: ChannelLines,
    /// Where the translator writes what the client hears.
    pub sink: ChannelSink,
    /// For the pipe's last word, sent once the session has ended.
    pub closing: mpsc::Sender<Delivery>,
    /// Ends `lines` at the next line boundary.
    pub stop: watch::Sender<bool>,
}

impl Pipe {
    /// A pipe with nothing behind it yet, and the ends a translator serves it from.
    #[must_use]
    pub fn new() -> (Self, Ends) {
        let (to_hub, inbound) = mpsc::unbounded_channel();
        let (deliver, from_hub) = mpsc::channel(EVENT_BACKLOG);
        let (stop, stopped) = watch::channel(false);
        let pipe = Self {
            to_hub,
            from_hub,
            tasks: Vec::new(),
        };
        let ends = Ends {
            lines: ChannelLines { inbound, stopped },
            sink: ChannelSink(deliver.clone()),
            closing: deliver,
            stop,
        };
        (pipe, ends)
    }

    /// Ties `task` to the pipe, so dropping the pipe aborts it.
    pub fn abort_on_drop(&mut self, task: AbortHandle) {
        self.tasks.push(AbortOnDrop::new(task));
    }

    /// Sends one message to the translator.
    ///
    /// # Errors
    ///
    /// [`PipeClosed`] once the translator has stopped reading.
    pub fn send(&self, text: String) -> Result<(), PipeClosed> {
        self.to_hub.send(text).map_err(|_| PipeClosed)
    }

    /// A sender of its own, for a client that sends and reads from different tasks.
    #[must_use]
    pub fn sender(&self) -> mpsc::UnboundedSender<String> {
        self.to_hub.clone()
    }

    /// The next delivery, [`Delivery::Closed`] once the translator has gone.
    pub async fn next(&mut self) -> Delivery {
        self.from_hub.recv().await.unwrap_or(Delivery::Closed(None))
    }
}

/// Serves `backend` to one client until the client drops the pipe, on the
/// caller's tokio runtime.
pub fn serve<B: Backend>(backend: Arc<B>) -> Pipe {
    serve_until(backend, std::future::pending())
}

/// [`serve()`], closing the pipe once `ended` resolves, with nothing said to the client.
pub fn serve_until<B: Backend>(
    backend: Arc<B>,
    ended: impl Future<Output = ()> + Send + 'static,
) -> Pipe {
    let (mut pipe, ends) = Pipe::new();
    let Ends {
        lines,
        sink,
        closing,
        stop,
    } = ends;
    let session = tokio::spawn(async move {
        // A dropped `stop` reads as stopped, ending `lines` at once.
        let _stop = stop;
        let lifetime = serve::Lifetime {
            ended,
            initialize_within: None,
        };
        serve::session_until(lines, sink, backend, serve::Origin::default(), lifetime).await;
        let _ = closing.send(Delivery::Closed(None)).await;
    });
    pipe.abort_on_drop(session.abort_handle());
    pipe
}

/// Carries `pipe` over a byte stream, one message per line each way, as a
/// translator started as a child process serves its client on stdin and stdout.
///
/// # Errors
///
/// When the translator closes the pipe for a reason, which the error carries, or
/// either stream fails. The client closing `reader` ends it in order, once the requests it
/// sent are answered or ten seconds have passed.
pub async fn relay_lines(
    mut pipe: Pipe,
    reader: impl AsyncRead + Unpin + Send,
    mut writer: impl AsyncWrite + Unpin + Send,
) -> Result<()> {
    let mut lines = ByteLines::new(reader);
    let mut unanswered = HashSet::new();
    let mut reading = true;
    let gone = tokio::time::sleep(ANSWERED_WITHIN);
    tokio::pin!(gone);
    loop {
        if !reading && unanswered.is_empty() {
            return Ok(());
        }
        tokio::select! {
            line = lines.next_line(), if reading => {
                let Some(line) = line? else {
                    reading = false;
                    gone.as_mut().reset(tokio::time::Instant::now() + ANSWERED_WITHIN);
                    continue;
                };
                let line = String::from_utf8_lossy(&line).into_owned();
                if let Some((id, true)) = id_of(&line) {
                    unanswered.insert(id);
                }
                pipe.send(line)?;
            }
            () = &mut gone, if !reading => return Ok(()),
            delivery = pipe.next() => match delivery {
                Delivery::Frame(mut frame) => {
                    if !unanswered.is_empty()
                        && let Some((id, false)) = id_of(&frame)
                    {
                        unanswered.remove(&id);
                    }
                    frame.push('\n');
                    writer.write_all(frame.as_bytes()).await?;
                    writer.flush().await?;
                }
                Delivery::Closed(None) => return Ok(()),
                Delivery::Closed(Some(reason)) => bail!(reason),
            },
        }
    }
}

/// How long a client that closed its end is still answered: a prompt it sent last has to
/// reach the backend.
const ANSWERED_WITHIN: std::time::Duration = std::time::Duration::from_secs(10);

/// The id `frame` carries, as JSON, and whether it is a request's rather than an answer's.
fn id_of(frame: &str) -> Option<(String, bool)> {
    #[derive(serde::Deserialize)]
    struct Framed {
        id: Option<serde_json::Value>,
        method: Option<serde::de::IgnoredAny>,
    }
    let framed: Framed = serde_json::from_str(frame).ok()?;
    Some((framed.id?.to_string(), framed.method.is_some()))
}

/// The lines a [`Pipe`]'s client sends, as the translator reads them.
#[derive(Debug)]
pub struct ChannelLines {
    inbound: mpsc::UnboundedReceiver<String>,
    stopped: watch::Receiver<bool>,
}

impl LineStream for ChannelLines {
    async fn next_line(&mut self) -> Result<Option<Vec<u8>>> {
        tokio::select! {
            line = self.inbound.recv() => Ok(line.map(String::into_bytes)),
            _ = self.stopped.wait_for(|stopped| *stopped) => Ok(None),
        }
    }
}

/// Where a translator writes what a [`Pipe`]'s client hears.
#[derive(Debug)]
pub struct ChannelSink(mpsc::Sender<Delivery>);

impl LineSink for ChannelSink {
    async fn write_line(&mut self, line: String) -> Result<()> {
        self.0.send(Delivery::Frame(line)).await?;
        Ok(())
    }

    fn close(&mut self) -> impl Future<Output = Result<()>> + Send {
        std::future::ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use tokio::io::{AsyncBufReadExt as _, BufReader};

    use super::*;

    /// A pipe whose translator echoes each line back, and closes with `last_word`
    /// once its client stops sending.
    fn echoing(last_word: Option<&'static str>) -> Pipe {
        let (pipe, ends) = Pipe::new();
        let Ends {
            mut lines,
            mut sink,
            closing,
            stop,
        } = ends;
        tokio::spawn(async move {
            let _stop = stop;
            while let Ok(Some(line)) = lines.next_line().await {
                let line = String::from_utf8(line).unwrap();
                if line == "bye" {
                    break;
                }
                sink.write_line(line).await.unwrap();
            }
            let reason = last_word.map(str::to_owned);
            closing.send(Delivery::Closed(reason)).await.unwrap();
        });
        pipe
    }

    #[tokio::test]
    async fn relay_lines_moves_a_pipe_over_a_byte_stream() {
        let (mut client_in, translator_in) = tokio::io::duplex(1024);
        let (translator_out, client_out) = tokio::io::duplex(1024);
        let relay = tokio::spawn(relay_lines(echoing(None), translator_in, translator_out));
        let mut heard = BufReader::new(client_out).lines();

        client_in.write_all(b"a\nb\n").await.unwrap();
        assert_eq!(heard.next_line().await.unwrap().as_deref(), Some("a"));
        assert_eq!(heard.next_line().await.unwrap().as_deref(), Some("b"));
        drop(client_in);
        relay.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_closes_after_its_last_request_is_still_answered() {
        let (mut client_in, translator_in) = tokio::io::duplex(1024);
        let (translator_out, client_out) = tokio::io::duplex(1024);
        let (pipe, mut ends) = Pipe::new();
        let relay = tokio::spawn(relay_lines(pipe, translator_in, translator_out));
        client_in
            .write_all(b"{\"id\":1,\"method\":\"session/prompt\"}\n")
            .await
            .unwrap();
        drop(client_in);
        let prompt = ends.lines.next_line().await.unwrap();
        assert!(prompt.is_some(), "the prompt arrives");
        tokio::time::sleep(ANSWERED_WITHIN / 2).await;
        assert!(!relay.is_finished());
        let answer = r#"{"id":1,"result":{}}"#;
        ends.sink.write_line(answer.into()).await.unwrap();
        relay.await.unwrap().unwrap();
        let mut heard = BufReader::new(client_out).lines();
        assert_eq!(heard.next_line().await.unwrap().as_deref(), Some(answer));
    }

    #[tokio::test]
    async fn a_pipe_closed_for_a_reason_fails_the_relay_with_it() {
        let (mut client_in, translator_in) = tokio::io::duplex(1024);
        let (translator_out, _client_out) = tokio::io::duplex(1024);
        let relay = tokio::spawn(relay_lines(
            echoing(Some("gone")),
            translator_in,
            translator_out,
        ));
        client_in.write_all(b"bye\n").await.unwrap();
        let failed = relay
            .await
            .unwrap()
            .expect_err("the pipe closed for a reason");
        assert_eq!(failed.to_string(), "gone");
    }
}
