//! Just enough HTTP to read a request head before a WebSocket handshake.
//!
//! Reading it is the whole problem. The handshake is `tokio-tungstenite`'s and
//! it parses the request itself, off the socket, so bytes read here are bytes
//! it will not see. [`Replay`] is the answer: the WebSocket path gets a stream
//! that hands back what was read before delegating to the socket, and the
//! handshake is left exactly as it was rather than reimplemented.
//!
//! This is not an HTTP server and is not trying to become one — no keep-alive,
//! no chunked bodies, no negotiation. A request head, a status line, and two
//! headers. Anything more belongs to a real HTTP dependency, and would be a
//! larger change than the feature that needed it.

use std::fmt;
use std::io;
use std::net::IpAddr;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};

use anyhow::{Context, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};

/// The most request head that will be read before giving up on the connection.
///
/// A head this size is already far past anything a browser or a WebSocket
/// client sends; the cap is here so a peer that opens a connection and streams
/// headers forever costs a bounded amount of memory rather than an unbounded
/// one.
const MAX_HEAD_BYTES: usize = 8 * 1024;

/// The most of one backend response body a translator reads before refusing it.
pub const MAX_RESPONSE_BODY: usize = 16 * 1024 * 1024;

/// A request head, plus whatever arrived behind it in the same read.
///
/// The trailing bytes matter: a client that sends its handshake and first
/// frame together puts both in one segment, and dropping the remainder would
/// lose the frame. Everything read is kept so [`Replay`] can hand all of it
/// back.
pub struct RequestHead {
    read: Vec<u8>,
    head_end: usize,
}

/// Prints sizes only: the bytes carry the request's bearer token.
impl fmt::Debug for RequestHead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestHead")
            .field("read_len", &self.read.len())
            .field("head_end", &self.head_end)
            .finish()
    }
}

impl RequestHead {
    /// The request line and headers, without the terminating blank line.
    fn head(&self) -> &[u8] {
        &self.read[..self.head_end]
    }

    /// Whether this request is asking to become a WebSocket connection.
    ///
    /// Keyed on the `Upgrade` header rather than on the method or the target,
    /// because a WebSocket handshake and an asset request are both a `GET` and
    /// may both be for `/` — the header is the only thing that separates them.
    pub fn is_websocket_upgrade(&self) -> bool {
        let Ok(text) = std::str::from_utf8(self.head()) else {
            return false;
        };
        text.lines().skip(1).any(|line| {
            line.split_once(':').is_some_and(|(name, value)| {
                name.trim().eq_ignore_ascii_case("upgrade")
                    && value
                        .split(',')
                        .any(|token| token.trim().eq_ignore_ascii_case("websocket"))
            })
        })
    }

    /// The first header named `name`, compared without case, its value trimmed.
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        let text = std::str::from_utf8(self.head()).ok()?;
        text.lines().skip(1).find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.trim().eq_ignore_ascii_case(name).then(|| value.trim())
        })
    }

    /// The address the proxy in front of this listener appended to `X-Forwarded-For`:
    /// the last entry of the last such header. Earlier entries are the client's to forge.
    pub fn forwarded_for(&self) -> Option<IpAddr> {
        let text = std::str::from_utf8(self.head()).ok()?;
        let last = text
            .lines()
            .skip(1)
            .filter_map(|line| {
                let (key, value) = line.split_once(':')?;
                key.trim()
                    .eq_ignore_ascii_case("x-forwarded-for")
                    .then_some(value)
            })
            .last()?;
        last.rsplit(',').next()?.trim().parse().ok()
    }

    /// The method and request target, if the request line has both.
    pub fn method_and_target(&self) -> Option<(&str, &str)> {
        let text = std::str::from_utf8(self.head()).ok()?;
        let mut parts = text.lines().next()?.split_whitespace();
        Some((parts.next()?, parts.next()?))
    }

    /// The bytes read past the blank line that ends the head.
    pub(crate) fn body_prefix(&self) -> &[u8] {
        &self.read[self.head_end + 4..]
    }

    /// Everything read off the socket, for [`Replay`] to hand back.
    pub fn into_read_bytes(self) -> Vec<u8> {
        self.read
    }
}

/// Reads until the request head is complete.
///
/// `Ok(None)` is a connection that ended or overran the cap before a head
/// arrived — nothing to serve and nothing to hand on, which the caller answers
/// by dropping it. That is not an error: a port scan and a browser tab closing
/// mid-connection both look like this.
///
/// # Errors
///
/// When reading the stream fails.
pub async fn read_head<S: AsyncRead + Unpin>(stream: &mut S) -> Result<Option<RequestHead>> {
    let mut read = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    // Where the terminator search resumes, backed up three bytes so a
    // terminator straddling two reads is still found.
    let mut searched = 0;

    loop {
        let count = stream
            .read(&mut chunk)
            .await
            .context("reading the http request head")?;
        if count == 0 {
            return Ok(None);
        }
        read.extend_from_slice(&chunk[..count]);

        if let Some(offset) = read[searched..]
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
        {
            let head_end = searched + offset;
            return Ok(Some(RequestHead { read, head_end }));
        }
        searched = read.len().saturating_sub(3);

        if read.len() > MAX_HEAD_BYTES {
            return Ok(None);
        }
    }
}

/// Renders a response head for a body written separately.
///
/// Split from [`response`] so a file can go from disk to socket without being
/// held in memory, let alone copied into a second buffer behind a slow reader.
///
/// `Connection: close` on every response: this serves an asset per connection,
/// which is the simplest thing that is correct. Keep-alive is a state machine,
/// and the daemon does not need one to hand a phone a bundle.
pub fn response_head(
    status: u16,
    reason: &str,
    content_type: &str,
    length: u64,
    caching: &str,
) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status} {reason}\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: {length}\r\n\
         Cache-Control: {caching}\r\n\
         Connection: close\r\n\r\n"
    )
    .into_bytes()
}

/// Renders a complete response, for a body already in hand and small enough
/// to want to be — a status line's own reason phrase, not an asset.
pub fn response(status: u16, reason: &str, content_type: &str, body: &[u8]) -> Vec<u8> {
    // Never cached: the next request for the same target may resolve, and a cached 404
    // keeps a newly added file missing.
    let mut out = response_head(status, reason, content_type, body.len() as u64, "no-store");
    out.extend_from_slice(body);
    out
}

/// A response whose body is its own reason phrase.
pub fn status_response(status: u16, reason: &str) -> Vec<u8> {
    response(
        status,
        reason,
        "text/plain; charset=utf-8",
        format!("{reason}\n").as_bytes(),
    )
}

/// A stream that yields already-read bytes before reading any more.
///
/// Deciding what a connection is means reading part of it, and the WebSocket
/// handshake needs those same bytes. Rather than reimplement the handshake to
/// accept a pre-read head, hand it a stream that begins with what was read.
/// Writes pass straight through — nothing was written before the decision.
pub struct Replay<S> {
    prefix: Vec<u8>,
    consumed: usize,
    inner: S,
}

/// Prints the prefix's size only: it is a request head, bearer token included.
impl<S: fmt::Debug> fmt::Debug for Replay<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Replay")
            .field("prefix_len", &self.prefix.len())
            .field("consumed", &self.consumed)
            .field("inner", &self.inner)
            .finish()
    }
}

impl<S> Replay<S> {
    /// A stream that yields `prefix`, then reads `inner`.
    pub fn new(prefix: Vec<u8>, inner: S) -> Self {
        Self {
            prefix,
            consumed: 0,
            inner,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Replay<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.consumed < this.prefix.len() {
            let remaining = &this.prefix[this.consumed..];
            let take = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..take]);
            this.consumed += take;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut this.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Replay<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn head_of(raw: &str) -> RequestHead {
        read_head(&mut raw.as_bytes())
            .await
            .expect("reads")
            .expect("a complete head")
    }

    #[tokio::test]
    async fn the_forwarded_address_is_the_last_one_the_proxy_appended() {
        let head = head_of(
            "GET / HTTP/1.1\r\nX-Forwarded-For: 192.0.2.1\r\n\
             x-forwarded-for: 192.0.2.2, 2001:db8::7\r\n\r\n",
        )
        .await;
        assert_eq!(
            head.forwarded_for(),
            Some("2001:db8::7".parse().expect("an ip"))
        );
        let none = head_of("GET / HTTP/1.1\r\nHost: h\r\n\r\n").await;
        assert_eq!(none.forwarded_for(), None);
        let garbled = head_of("GET / HTTP/1.1\r\nX-Forwarded-For: unknown\r\n\r\n").await;
        assert_eq!(garbled.forwarded_for(), None);
    }

    #[tokio::test]
    async fn a_websocket_handshake_is_recognised() {
        let head = head_of(
            "GET / HTTP/1.1\r\nHost: h\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n",
        )
        .await;
        assert!(head.is_websocket_upgrade());
    }

    /// Case and a multi-token `Upgrade` are both legal on the wire, so neither
    /// may be the thing that decides a phone gets an asset instead of a
    /// session.
    #[tokio::test]
    async fn the_upgrade_header_is_matched_case_insensitively_and_per_token() {
        let head =
            head_of("GET / HTTP/1.1\r\nupgrade: h2c, WebSocket\r\nConnection: Upgrade\r\n\r\n")
                .await;
        assert!(head.is_websocket_upgrade());
    }

    /// The case this whole module exists for: same method, same target, no
    /// upgrade.
    #[tokio::test]
    async fn a_plain_get_is_not_an_upgrade() {
        let head = head_of("GET / HTTP/1.1\r\nHost: h\r\n\r\n").await;
        assert!(!head.is_websocket_upgrade());
        assert_eq!(head.method_and_target(), Some(("GET", "/")));
    }

    /// A header line mentioning websocket is not an `Upgrade` header.
    #[tokio::test]
    async fn a_websocket_mention_in_another_header_is_not_an_upgrade() {
        let head =
            head_of("GET /websocket.js HTTP/1.1\r\nReferer: http://h/websocket\r\n\r\n").await;
        assert!(!head.is_websocket_upgrade());
    }

    #[tokio::test]
    async fn a_connection_that_ends_before_its_head_reads_as_nothing() {
        assert!(
            read_head(&mut "GET / HTTP/1.1\r\nHost: h\r\n".as_bytes())
                .await
                .expect("reads")
                .is_none()
        );
    }

    #[tokio::test]
    async fn an_oversized_head_is_refused_rather_than_buffered_forever() {
        let flood = format!("GET / HTTP/1.1\r\n{}\r\n", "X-Pad: pad\r\n".repeat(2000));
        assert!(
            read_head(&mut flood.as_bytes())
                .await
                .expect("reads")
                .is_none()
        );
    }

    /// Bytes that arrived behind the head are kept, and replayed ahead of the
    /// socket — the frame a client pipelines with its handshake.
    #[tokio::test]
    async fn everything_read_is_replayed_before_the_stream_resumes() {
        let head = head_of("GET / HTTP/1.1\r\nHost: h\r\n\r\ntrailing").await;
        let prefix = head.into_read_bytes();
        assert!(prefix.ends_with(b"trailing"));

        let mut replay = Replay::new(prefix, &b"and then more"[..]);
        let mut all = String::new();
        replay.read_to_string(&mut all).await.expect("reads");
        assert_eq!(
            all,
            "GET / HTTP/1.1\r\nHost: h\r\n\r\ntrailingand then more"
        );
    }

    #[test]
    fn a_response_carries_its_length_and_closes() {
        let rendered = String::from_utf8(response(200, "OK", "text/plain", b"hi")).expect("utf8");
        assert!(rendered.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(rendered.contains("Content-Type: text/plain\r\n"));
        assert!(rendered.contains("Content-Length: 2\r\n"));
        assert!(rendered.contains("Connection: close\r\n"));
        assert!(rendered.ends_with("\r\n\r\nhi"));
    }
}
