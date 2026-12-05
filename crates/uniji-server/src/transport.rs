//! The two halves of a Uniji protocol connection, named so the protocol loop does
//! not know which wire it is on.
//!
//! Framing is the *only* thing a transport decides. Everything else — the
//! handshake, promotion, verb dispatch, event fan-out, the
//! deferred shutdown — lives once in the server's connection loop and runs unchanged
//! whichever wire carries it: not implementations kept in step, but one
//! implementation with a framing per transport.
//!
//! Read and write are separate traits because the connection loop uses them
//! concurrently: a `select!` waits on the next inbound line in one arm while
//! the others write a broadcast event. A single trait taking
//! `&mut self` for both would make that borrow twice.
//!
//! **Cancel-safety is part of the contract.** The loop selects on
//! [`LineStream::next_line`], so an implementation must lose nothing when the
//! future is dropped before it resolves. The implementations here delegate to
//! an already cancel-safe primitive, or keep the partial line in `self` and
//! consume from the reader only after the await.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use anyhow::{Result, bail};
use futures::{SinkExt, StreamExt};
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, ReadBuf,
};
use tokio::sync::{Mutex, Notify};
use tokio::task::JoinHandle;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use uniji_protocol::envelope::{Envelope, ResponsePayload, RpcError};

/// The largest message either side may send, on either transport.
pub(crate) const MAX_MESSAGE: usize = 64 * 1024 * 1024;

/// The inbound half: one protocol line at a time, `None` at end of stream.
///
/// A "line" is the transport's unit of framing, and not necessarily a
/// newline-terminated one — a message-framed transport has no delimiter to
/// look for. It is bytes so that a line which is not UTF-8 reaches the
/// protocol loop to be answered, rather than failing the read.
pub trait LineStream: Send {
    /// The next line, `None` once the peer has gone.
    fn next_line(&mut self) -> impl Future<Output = Result<Option<Vec<u8>>>> + Send;
}

/// Encodes one outbound message, held to the 64 MiB message limit.
///
/// A response over the limit becomes an error for the same request, so its
/// sender is still answered; any other message over it is refused, which ends
/// the connection.
///
/// # Errors
///
/// When the envelope does not serialise, or a message other than a response is
/// over the limit.
pub fn encode_message(envelope: &Envelope) -> Result<String> {
    let line = serde_json::to_string(envelope)?;
    if line.len() <= MAX_MESSAGE {
        return Ok(line);
    }
    let Envelope::Response { id, .. } = envelope else {
        bail!("refusing to send a {}-byte message", line.len());
    };
    let error = RpcError::internal_error(format!(
        "the response is {} bytes, over the {MAX_MESSAGE}-byte message limit",
        line.len()
    ));
    Ok(serde_json::to_string(&Envelope::Response {
        id: id.clone(),
        payload: ResponsePayload::Error(error),
    })?)
}

/// The outbound half: one already-encoded protocol line.
pub trait LineSink: Send {
    /// Writes one line, framed as the transport frames it.
    fn write_line(&mut self, line: String) -> impl Future<Output = Result<()>> + Send;

    /// Ends the connection cleanly, once the loop has nothing left to write.
    ///
    /// Not merely a courtesy on WebSocket: reading a `Close` frame only
    /// *queues* the reply that finishes the closing handshake, so dropping the
    /// halves there turns a client's clean goodbye into an abnormal
    /// disconnect. Driving the sink to completion is what actually sends it.
    fn close(&mut self) -> impl Future<Output = Result<()>> + Send;
}

/// Newline-delimited JSON over any byte stream — the Unix socket's framing.
///
/// A line over the 64 MiB message limit fails the read, ending the connection, rather
/// than being buffered without bound.
#[derive(Debug)]
pub struct ByteLines<R> {
    reader: BufReader<R>,
    line: Vec<u8>,
}

impl<R> ByteLines<R>
where
    R: tokio::io::AsyncRead + Unpin,
{
    /// Reads lines from `read_half`.
    pub fn new(read_half: R) -> Self {
        Self {
            reader: BufReader::new(read_half),
            line: Vec::new(),
        }
    }
}

impl<R> LineStream for ByteLines<R>
where
    R: tokio::io::AsyncRead + Unpin + Send,
{
    async fn next_line(&mut self) -> Result<Option<Vec<u8>>> {
        loop {
            let available = self.reader.fill_buf().await?;
            if available.is_empty() {
                return Ok((!self.line.is_empty()).then(|| std::mem::take(&mut self.line)));
            }
            let newline = available.iter().position(|&byte| byte == b'\n');
            let content = newline.unwrap_or(available.len());
            self.line.extend_from_slice(&available[..content]);
            Pin::new(&mut self.reader).consume(newline.map_or(content, |at| at + 1));
            if self.line.len() > MAX_MESSAGE {
                bail!("an inbound line exceeds the {MAX_MESSAGE}-byte message limit");
            }
            if newline.is_some() {
                let mut line = std::mem::take(&mut self.line);
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                return Ok(Some(line));
            }
        }
    }
}

/// The write half of a byte stream, terminating every envelope with `\n`.
#[derive(Debug)]
pub struct ByteSink<W>(pub W);

impl<W> LineSink for ByteSink<W>
where
    W: AsyncWrite + Unpin + Send,
{
    async fn write_line(&mut self, mut line: String) -> Result<()> {
        line.push('\n');
        self.0.write_all(line.as_bytes()).await?;
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        self.0.shutdown().await?;
        Ok(())
    }
}

/// The read half of a WebSocket connection.
///
/// WebSocket is already message-framed, so no delimiter is added or looked
/// for: one text message is one protocol line. Non-text frames are not
/// protocol content and are skipped rather than answered — a ping is answered
/// by tungstenite itself on the next write, and the protocol is JSON text, with
/// no binary encoding.
#[derive(Debug)]
pub struct WsStream<S>(
    pub(crate) futures::stream::SplitStream<tokio_tungstenite::WebSocketStream<S>>,
);

impl<S> LineStream for WsStream<S>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
{
    async fn next_line(&mut self) -> Result<Option<Vec<u8>>> {
        loop {
            let Some(message) = self.0.next().await else {
                return Ok(None);
            };
            match message? {
                Message::Text(text) => return Ok(Some(text.as_bytes().to_vec())),
                // A client that closes cleanly ends the stream here rather
                // than at the `None` above; both are an ordinary disconnect.
                Message::Close(_) => return Ok(None),
                // Anything else is not protocol content — keep reading.
                _ => {}
            }
        }
    }
}

/// How many inbound bytes a server reads between two unsolicited pongs.
pub(crate) const ACK_EVERY: u64 = 64 * 1024;

/// A server's byte stream, counting what its reader takes off the socket.
///
/// Wraps the stream before the upgrade, so it counts the bytes of every frame
/// rather than whole messages: a 12 MiB upload is acknowledged as it lands, not
/// once it is complete.
#[derive(Debug)]
pub struct Landed<S> {
    inner: S,
    read: u64,
    next_ack: u64,
    landings: Arc<Notify>,
}

/// Raised once per 64 KiB a [`Landed`] stream reads.
#[derive(Debug, Clone)]
pub struct Landings(Arc<Notify>);

impl<S> Landed<S> {
    /// Counts what is read from `inner`, raising the returned [`Landings`].
    pub fn new(inner: S) -> (Self, Landings) {
        let landings = Arc::new(Notify::new());
        let landed = Self {
            inner,
            read: 0,
            next_ack: ACK_EVERY,
            landings: Arc::clone(&landings),
        };
        (landed, Landings(landings))
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Landed<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.inner).poll_read(cx, buf);
        self.read += (buf.filled().len() - before) as u64;
        if self.read >= self.next_ack {
            self.next_ack = (self.read / ACK_EVERY + 1) * ACK_EVERY;
            // A stored permit coalesces landings the acking task has not yet
            // answered: a pong says the server is reading, not how much.
            self.landings.notify_one();
        }
        polled
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Landed<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

type SharedSink<S> = Arc<Mutex<futures::stream::SplitSink<WebSocketStream<S>, Message>>>;

/// The write half of a server's WebSocket connection, which also sends an
/// unsolicited pong (RFC 6455 §5.5.3) each time its [`Landings`] are raised.
///
/// While a client uploads, the server has nothing else to send, and the
/// client's own ping waits behind every byte its queues hold; the pongs are
/// what keeps a slow upload's link from reading as silent.
#[derive(Debug)]
pub struct AckedWsSink<S> {
    sink: SharedSink<S>,
    acking: JoinHandle<()>,
}

impl<S> Drop for AckedWsSink<S> {
    fn drop(&mut self) {
        self.acking.abort();
    }
}

impl<S> LineSink for AckedWsSink<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    async fn write_line(&mut self, line: String) -> Result<()> {
        self.sink.lock().await.send(Message::text(line)).await?;
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        self.acking.abort();
        self.sink.lock().await.close().await?;
        Ok(())
    }
}

/// Splits a server's socket into its halves, acknowledging what `landings` counts.
pub fn acked_halves<S>(
    socket: WebSocketStream<S>,
    landings: Landings,
) -> (WsStream<S>, AckedWsSink<S>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (sink, source) = socket.split();
    let sink: SharedSink<S> = Arc::new(Mutex::new(sink));
    let acks = Arc::clone(&sink);
    let acking = tokio::spawn(async move {
        loop {
            landings.0.notified().await;
            if acks
                .lock()
                .await
                .send(Message::Pong(tokio_tungstenite::tungstenite::Bytes::new()))
                .await
                .is_err()
            {
                return;
            }
        }
    });
    (WsStream(source), AckedWsSink { sink, acking })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use uniji_protocol::envelope::RequestId;

    use super::*;

    async fn acked_pair() -> (
        WebSocketStream<tokio::io::DuplexStream>,
        WsStream<Landed<tokio::io::DuplexStream>>,
        AckedWsSink<Landed<tokio::io::DuplexStream>>,
    ) {
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let (server_io, landings) = Landed::new(server_io);
        let (client, server) = tokio::join!(
            tokio_tungstenite::client_async("ws://localhost/", client_io),
            tokio_tungstenite::accept_async(server_io),
        );
        let (client, _) = client.unwrap();
        let (source, sink) = acked_halves(server.unwrap(), landings);
        (client, source, sink)
    }

    /// A masked text frame's header with an all-zero mask, so the payload goes
    /// on the wire as is (RFC 6455 §5.2).
    fn text_frame_header(len: u64) -> Vec<u8> {
        let mut header = vec![0x81, 0x80 | 127];
        header.extend_from_slice(&len.to_be_bytes());
        header.extend_from_slice(&[0; 4]);
        header
    }

    #[tokio::test]
    async fn a_server_reading_an_upload_sends_pongs_before_it_completes() {
        let (mut client, mut source, _sink) = acked_pair().await;
        let reading = tokio::spawn(async move { source.next_line().await.unwrap() });
        let total = 4 * ACK_EVERY;
        let sent = 2 * ACK_EVERY;
        let raw = client.get_mut();
        raw.write_all(&text_frame_header(total)).await.unwrap();
        raw.write_all(&vec![b'a'; usize::try_from(sent).unwrap()])
            .await
            .unwrap();
        let first = tokio::time::timeout(std::time::Duration::from_secs(5), client.next())
            .await
            .expect("a pong while the upload is still arriving")
            .unwrap()
            .unwrap();
        assert!(matches!(first, Message::Pong(_)), "got {first:?}");
        assert!(!reading.is_finished(), "the upload is not complete yet");
        client
            .get_mut()
            .write_all(&vec![b'a'; usize::try_from(total - sent).unwrap()])
            .await
            .unwrap();
        let line = reading.await.unwrap().expect("the upload arrives whole");
        assert_eq!(line.len(), usize::try_from(total).unwrap());
    }

    #[tokio::test]
    async fn a_message_under_one_chunk_is_not_acknowledged() {
        let (client, mut source, mut sink) = acked_pair().await;
        let (mut to_server, mut from_server) = client.split();
        to_server.send(Message::text("small")).await.unwrap();
        assert_eq!(source.next_line().await.unwrap(), Some(b"small".to_vec()));
        sink.write_line("answer".into()).await.unwrap();
        let first = from_server.next().await.unwrap().unwrap();
        assert_eq!(first, Message::text("answer"));
    }

    #[tokio::test]
    async fn lines_are_split_on_newlines_and_keep_bytes_that_are_not_utf8() {
        let mut lines = ByteLines::new(&b"one\r\n\xff\xfe\nlast"[..]);
        assert_eq!(lines.next_line().await.unwrap(), Some(b"one".to_vec()));
        assert_eq!(lines.next_line().await.unwrap(), Some(b"\xff\xfe".to_vec()));
        assert_eq!(lines.next_line().await.unwrap(), Some(b"last".to_vec()));
        assert_eq!(lines.next_line().await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_line_over_the_limit_fails_the_read() {
        let oversized = tokio::io::repeat(b'a').take(MAX_MESSAGE as u64 + 1);
        let mut lines = ByteLines::new(oversized);
        assert!(lines.next_line().await.is_err());
    }

    #[tokio::test]
    async fn a_line_at_the_limit_is_read() {
        let at_limit = tokio::io::repeat(b'a').take(MAX_MESSAGE as u64);
        let mut lines = ByteLines::new(at_limit.chain(&b"\n"[..]));
        let line = lines.next_line().await.unwrap().expect("a line");
        assert_eq!(line.len(), MAX_MESSAGE);
    }

    #[test]
    fn a_response_over_the_limit_becomes_an_error_for_the_same_request() {
        let oversized = Envelope::result(RequestId::Number(4), json!("a".repeat(MAX_MESSAGE)));
        let sent: Value = serde_json::from_str(&encode_message(&oversized).unwrap()).unwrap();
        assert_eq!(sent["id"], json!(4));
        assert_eq!(
            sent["error"]["code"],
            json!(uniji_protocol::envelope::error_code::INTERNAL_ERROR)
        );
    }

    #[test]
    fn a_notification_over_the_limit_is_refused() {
        let oversized = Envelope::notification("x", json!("a".repeat(MAX_MESSAGE)));
        assert!(encode_message(&oversized).is_err());
    }
}
