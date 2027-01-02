//! One authenticated read of `opencode serve`: the token as basic-auth password.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::ServerName;
use uniji_server::credential::{CleartextCredential, refuse_cleartext};

/// The release of `opencode serve` this crate was read against: the `OpenCode` backend page § Version pin
pub const KNOWN_VERSION: &str = "2.6.3";
/// Where [`KNOWN_VERSION`] names the session making an MCP tool call, in the call's `_meta`
/// (`packages/core/src/mcp/client.ts`).
pub const SESSION_ID_META: &str = "ai.opencode/sessionID";
/// The major of [`KNOWN_VERSION`]: any release of it is served, with a warning unless it is the one read against.
pub const KNOWN_MAJOR: &str = "2";
/// The oldest release served.
pub const MINIMUM_VERSION: &str = "2.2.6";

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const USERNAME: &str = "opencode";

/// What a [`Client::read`] of a file answered.
#[derive(Debug)]
#[non_exhaustive]
pub enum Read {
    /// The file's bytes.
    Bytes(Bytes),
    /// Over what the read takes, with the file's size when the answer named it.
    TooLarge(Option<u64>),
}

/// How to reach and authenticate to one `opencode serve`.
#[derive(Clone)]
pub struct Login {
    /// The server's origin, `http://127.0.0.1:4096` for a local one.
    pub url: String,
    /// What `GET /auth/connect/{code}` redeemed, sent as the password.
    pub token: String,
}

impl std::fmt::Debug for Login {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Login")
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

/// Why a server could not be read.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The server answered 401 or 403 to the token.
    #[error("the OpenCode server refused the token; pair again")]
    TokenRefused,
    /// The server is of a line this build does not read.
    #[error(
        "OpenCode {found} is not on the {KNOWN_MAJOR}.x line this build reads; upgrade or downgrade OpenCode to a {KNOWN_MAJOR}.x release (read against {KNOWN_VERSION})"
    )]
    UnknownVersion {
        /// The version the server reported, or `(none)`.
        found: String,
    },
    /// The server is of the right major but older than [`MINIMUM_VERSION`].
    #[error(transparent)]
    TooOld(#[from] uniji_server::pipe::TooOld),
    /// The token would cross to the server in cleartext, so nothing was sent.
    #[error(transparent)]
    Cleartext(#[from] CleartextCredential),
    /// The server answered a status the translator does not read.
    #[error("the OpenCode server answered {status} to {path}")]
    Unexpected {
        /// The request path.
        path: String,
        /// The HTTP status.
        status: u16,
        /// The message of the error body, where it carries one.
        said: Option<String>,
    },
    /// The server could not be reached, or its answer could not be read.
    #[error("{0}")]
    Unreachable(anyhow::Error),
}

fn message_of(body: &[u8]) -> Option<String> {
    let body: Value = serde_json::from_slice(body).ok()?;
    let said = body
        .pointer("/data/message")
        .or_else(|| body.get("message"))?;
    said.as_str().map(ToString::to_string)
}

/// What `GET /api/info` says the server is.
#[derive(Debug)]
pub struct Info {
    /// The release, when the server reported one.
    pub version: Option<String>,
    /// The machine it runs on, when the server reported one.
    pub hostname: Option<String>,
}

impl Info {
    /// Refuses a version outside [`KNOWN_MAJOR`] unless it is the `accepted` one, or below [`MINIMUM_VERSION`],
    /// and warns on one other than [`KNOWN_VERSION`].
    ///
    /// # Errors
    /// Fails on a version of another major, or below [`MINIMUM_VERSION`].
    pub fn pinned(&self, accepted: Option<&str>) -> Result<(), Error> {
        match self.version.as_deref() {
            Some(KNOWN_VERSION) => Ok(()),
            Some(found) if in_known_major(found) || accepted == Some(found) => {
                uniji_server::version::at_least("OpenCode", Some(found), MINIMUM_VERSION)?;
                tracing::warn!(
                    found,
                    known = KNOWN_VERSION,
                    "OpenCode release not read against; serving it as {KNOWN_MAJOR}.x"
                );
                Ok(())
            }
            found => Err(Error::UnknownVersion {
                found: found.unwrap_or("(none)").to_string(),
            }),
        }
    }
}

/// Whether a server of `version` sends `experimental.job.updated` when a job moves to the
/// background or ends: the `OpenCode` backend page § Background jobs.
pub(crate) fn sends_job_events(version: Option<&str>) -> bool {
    uniji_server::version::reaches(version, "2.4.0")
}

/// Whether a server of `version` serves `POST /api/experimental/job/{id}/cancel`.
pub(crate) fn cancels_jobs(version: Option<&str>) -> bool {
    uniji_server::version::reaches(version, "2.4.0")
}

/// Whether `version` is a release of [`KNOWN_MAJOR`].
#[must_use]
pub fn in_known_major(version: &str) -> bool {
    version
        .strip_prefix(KNOWN_MAJOR)
        .and_then(|rest| rest.strip_prefix('.'))
        .is_some_and(|minor| minor.starts_with(|c: char| c.is_ascii_digit()))
}

/// One `opencode serve`, reached with its token as the basic-auth password.
pub struct Client {
    login: Login,
    host: String,
    port: u16,
    secure: bool,
    authorization: String,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("secure", &self.secure)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// # Errors
    /// Fails when the login's url is not an `http` or `https` origin.
    pub fn new(login: Login) -> Result<Self, Error> {
        let uri: Uri = login
            .url
            .parse()
            .context("OpenCode server url")
            .map_err(Error::Unreachable)?;
        let secure = match uri.scheme_str() {
            Some("https") => true,
            Some("http") => false,
            other => {
                return Err(Error::Unreachable(anyhow!(
                    "OpenCode server url scheme {other:?} is neither http nor https"
                )));
            }
        };
        let host = uri
            .host()
            .ok_or_else(|| Error::Unreachable(anyhow!("OpenCode server url has no host")))?
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string();
        refuse_cleartext(secure, &host)?;
        let port = uri.port_u16().unwrap_or(if secure { 443 } else { 80 });
        let authorization = format!(
            "Basic {}",
            STANDARD.encode(format!("{USERNAME}:{}", login.token))
        );
        Ok(Self {
            login,
            host,
            port,
            secure,
            authorization,
        })
    }

    /// The server's origin.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.login.url
    }

    /// `path` is the request target, query included.
    ///
    /// # Errors
    /// Fails when the server cannot be reached, refuses the token or answers an error.
    pub async fn get(&self, path: &str) -> Result<Value, Error> {
        self.call(Method::GET, path, None).await
    }

    /// An empty answer reads as `null`.
    ///
    /// # Errors
    /// Fails when the server cannot be reached, refuses the token or answers an error.
    pub async fn post(&self, path: &str, body: &Value) -> Result<Value, Error> {
        self.call(Method::POST, path, Some(body)).await
    }

    /// An empty answer reads as `null`.
    ///
    /// # Errors
    /// Fails when the server cannot be reached, refuses the token or answers an error.
    pub async fn patch(&self, path: &str, body: &Value) -> Result<Value, Error> {
        self.call(Method::PATCH, path, Some(body)).await
    }

    /// An empty answer reads as `null`.
    ///
    /// # Errors
    /// Fails when the server cannot be reached, refuses the token or answers an error.
    pub async fn delete(&self, path: &str) -> Result<Value, Error> {
        self.call(Method::DELETE, path, None).await
    }

    /// An empty answer reads as `null`.
    ///
    /// # Errors
    /// Fails when the server cannot be reached, refuses the token or answers an error.
    pub async fn delete_with(&self, path: &str, body: &Value) -> Result<Value, Error> {
        self.call(Method::DELETE, path, Some(body)).await
    }

    /// Follows `GET /api/event`, whose first frame is `server.connected`. The stream fails once
    /// `silence` passes with no frame, heartbeats included.
    ///
    /// # Errors
    /// Fails when the server cannot be reached or refuses the token.
    pub async fn events(&self, silence: Duration) -> Result<EventStream, Error> {
        let path = "/api/event";
        let response = tokio::time::timeout(
            REQUEST_TIMEOUT,
            self.open(Method::GET, path, None, "text/event-stream", None),
        )
        .await
        .map_err(|_| {
            Error::Unreachable(anyhow!(
                "the OpenCode server did not answer {path} within {REQUEST_TIMEOUT:?}"
            ))
        })?
        .map_err(Error::Unreachable)?;
        match response.status() {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Err(Error::TokenRefused),
            status if status.is_success() => Ok(EventStream {
                body: response.into_body(),
                events: EventBuffer::default(),
                silence,
            }),
            status => Err(Error::Unexpected {
                path: path.to_string(),
                status: status.as_u16(),
                said: None,
            }),
        }
    }

    async fn call(&self, method: Method, path: &str, body: Option<&Value>) -> Result<Value, Error> {
        let (status, bytes) = tokio::time::timeout(REQUEST_TIMEOUT, self.fetch(method, path, body))
            .await
            .map_err(|_| {
                Error::Unreachable(anyhow!(
                    "the OpenCode server did not answer {path} within {REQUEST_TIMEOUT:?}"
                ))
            })?
            .map_err(Error::Unreachable)?;
        match status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Err(Error::TokenRefused),
            status if status.is_success() && bytes.is_empty() => Ok(Value::Null),
            status if status.is_success() => serde_json::from_slice(&bytes)
                .with_context(|| format!("OpenCode answered {path} with something other than JSON"))
                .map_err(Error::Unreachable),
            status => Err(Error::Unexpected {
                path: path.to_string(),
                status: status.as_u16(),
                said: message_of(&bytes),
            }),
        }
    }

    /// Reads a file's bytes: its first `first` only when given, else the whole file, refused
    /// unread when it is over `max`.
    ///
    /// # Errors
    /// Fails when the server cannot be reached, refuses the token, or answers any other error,
    /// a missing file's 404 included.
    pub async fn read(&self, path: &str, first: Option<u64>, max: u64) -> Result<Read, Error> {
        tokio::time::timeout(REQUEST_TIMEOUT, self.read_once(path, first, max))
            .await
            .map_err(|_| {
                Error::Unreachable(anyhow!(
                    "the OpenCode server did not answer {path} within {REQUEST_TIMEOUT:?}"
                ))
            })?
    }

    async fn read_once(&self, path: &str, first: Option<u64>, max: u64) -> Result<Read, Error> {
        let response = self
            .open(Method::GET, path, None, "*/*", first)
            .await
            .map_err(Error::Unreachable)?;
        let status = response.status();
        let unexpected = |said| Error::Unexpected {
            path: path.to_string(),
            status: status.as_u16(),
            said,
        };
        match status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => return Err(Error::TokenRefused),
            StatusCode::RANGE_NOT_SATISFIABLE if first.is_some() => {
                return Ok(Read::Bytes(Bytes::new()));
            }
            status if !status.is_success() => return Err(unexpected(None)),
            _ => {}
        }
        let size = response
            .headers()
            .get(hyper::header::CONTENT_LENGTH)
            .and_then(|length| length.to_str().ok()?.parse::<u64>().ok());
        if size.is_some_and(|size| size > max) {
            return Ok(Read::TooLarge(size));
        }
        let limit = usize::try_from(max).unwrap_or(usize::MAX);
        match Limited::new(response.into_body(), limit).collect().await {
            Ok(collected) => Ok(Read::Bytes(collected.to_bytes())),
            Err(error) if error.is::<http_body_util::LengthLimitError>() => {
                Ok(Read::TooLarge(None))
            }
            Err(error) => Err(Error::Unreachable(anyhow!(
                "OpenCode's answer to {path}: {error}"
            ))),
        }
    }

    /// # Errors
    /// Fails when the server cannot be reached, refuses the token or answers something unreadable.
    pub async fn info(&self) -> Result<Info, Error> {
        let info = self.get("/api/info").await?;
        let field = |name: &str| info[name].as_str().map(str::to_string);
        Ok(Info {
            version: field("version"),
            hostname: field("hostname"),
        })
    }

    /// An IPv6 literal is bracketed in a `Host` header, and bare for resolution and TLS.
    fn authority(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    async fn fetch(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> anyhow::Result<(StatusCode, Bytes)> {
        let response = self
            .open(method, path, body, "application/json", None)
            .await?;
        let status = response.status();
        let body = Limited::new(response.into_body(), uniji_server::http::MAX_RESPONSE_BODY)
            .collect()
            .await
            .map_err(|error| anyhow!("OpenCode's answer to {path}: {error}"))?
            .to_bytes();
        Ok((status, body))
    }

    async fn open(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        accept: &str,
        first: Option<u64>,
    ) -> anyhow::Result<Response<Incoming>> {
        let tcp = TcpStream::connect((self.host.as_str(), self.port))
            .await
            .with_context(|| {
                format!(
                    "connecting to the OpenCode server at {}:{}",
                    self.host, self.port
                )
            })?;
        let request = self.request(method, path, body, accept, first)?;
        if self.secure {
            let name = ServerName::try_from(self.host.clone()).context("OpenCode host name")?;
            let tls = TlsConnector::from(Arc::new(uniji_server::tls::client_config()?))
                .connect(name, tcp)
                .await
                .context("OpenCode tls")?;
            Self::send(tls, request).await
        } else {
            Self::send(tcp, request).await
        }
    }

    /// `first` asks for only the first bytes of the answer, by HTTP `Range`.
    fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        accept: &str,
        first: Option<u64>,
    ) -> anyhow::Result<Request<Full<Bytes>>> {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header(hyper::header::HOST, self.authority())
            .header(hyper::header::ACCEPT, accept)
            .header(hyper::header::AUTHORIZATION, &self.authorization);
        if let Some(first) = first.filter(|first| *first > 0) {
            request = request.header(hyper::header::RANGE, format!("bytes=0-{}", first - 1));
        }
        let payload = match body {
            Some(body) => {
                request = request.header(hyper::header::CONTENT_TYPE, "application/json");
                Bytes::from(serde_json::to_vec(body)?)
            }
            None => Bytes::new(),
        };
        Ok(request.body(Full::new(payload))?)
    }

    async fn send(
        stream: impl AsyncRead + AsyncWrite + Send + Unpin + 'static,
        request: Request<Full<Bytes>>,
    ) -> anyhow::Result<Response<Incoming>> {
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
        tokio::spawn(connection);
        Ok(sender.send_request(request).await?)
    }
}

/// The `data:` payloads of one `GET /api/event` response, comments and heartbeats skipped.
pub struct EventStream {
    body: Incoming,
    events: EventBuffer,
    silence: Duration,
}

impl std::fmt::Debug for EventStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventStream")
            .field("silence", &self.silence)
            .finish_non_exhaustive()
    }
}

impl EventStream {
    /// `None` when the server closed the stream. A connection that went half-open, as one through
    /// a proxy does when the network under it changes, never closes, so silence fails it instead.
    ///
    /// # Errors
    /// Fails when the stream breaks, or stays silent past the bound.
    pub async fn next(&mut self) -> Result<Option<Value>, Error> {
        loop {
            if let Some(event) = self.events.take()? {
                return Ok(Some(event));
            }
            let frame = tokio::time::timeout(self.silence, self.body.frame())
                .await
                .map_err(|_| {
                    Error::Unreachable(anyhow!(
                        "the OpenCode event stream sent nothing, not even a heartbeat, for {:?}",
                        self.silence
                    ))
                })?;
            let Some(frame) = frame else {
                return Ok(None);
            };
            let frame = frame
                .context("OpenCode event stream")
                .map_err(Error::Unreachable)?;
            if let Some(data) = frame.data_ref() {
                self.events.pending.extend_from_slice(data);
            }
        }
    }
}

/// Bytes read off the event stream, not yet a whole event.
#[derive(Default)]
struct EventBuffer {
    pending: Vec<u8>,
    /// How much of `pending` was searched for a blank line without finding one.
    scanned: usize,
}

/// A `\n` this close to the end of what was searched may still lack the `\n` or `\r\n`
/// that makes it a blank line, so the next search starts this far back.
const BLANK_LINE_TAIL: usize = 2;

impl EventBuffer {
    /// Refuses an event past [`uniji_server::http::MAX_RESPONSE_BODY`], ended or not, since
    /// only a blank line ends one.
    fn take(&mut self) -> Result<Option<Value>, Error> {
        while let Some(BlankLine { start, end }) = self.next_blank_line() {
            if start > uniji_server::http::MAX_RESPONSE_BODY {
                return Err(too_large_event());
            }
            let block: Vec<u8> = self.pending.drain(..end).collect();
            self.scanned = 0;
            let text = String::from_utf8_lossy(&block);
            let data: Vec<&str> = text
                .lines()
                .filter_map(|line| line.strip_prefix("data:"))
                .map(str::trim_start)
                .collect();
            if let Ok(event) = serde_json::from_str(&data.join("\n")) {
                return Ok(Some(event));
            }
        }
        self.scanned = self.pending.len();
        if self.pending.len() > uniji_server::http::MAX_RESPONSE_BODY {
            return Err(too_large_event());
        }
        Ok(None)
    }

    /// SSE ends a line on `\n` or `\r\n`, so a blank line is a `\n` followed by either.
    fn next_blank_line(&self) -> Option<BlankLine> {
        let pending = &self.pending;
        let resume = self.scanned.saturating_sub(BLANK_LINE_TAIL);
        (resume..pending.len())
            .filter(|&start| pending[start] == b'\n')
            .find_map(|start| match &pending[start + 1..] {
                [b'\n', ..] => Some(BlankLine {
                    start,
                    end: start + 2,
                }),
                [b'\r', b'\n', ..] => Some(BlankLine {
                    start,
                    end: start + 3,
                }),
                _ => None,
            })
    }
}

struct BlankLine {
    start: usize,
    end: usize,
}

fn too_large_event() -> Error {
    Error::Unreachable(anyhow!(
        "the OpenCode event stream sent an event past {} bytes",
        uniji_server::http::MAX_RESPONSE_BODY
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_output_omits_the_token() {
        let shown = format!(
            "{:?}",
            Login {
                url: "http://127.0.0.1:4096".into(),
                token: "a-pairing-token".into(),
            }
        );

        assert!(shown.contains("127.0.0.1"), "{shown}");
        assert!(!shown.contains("pairing-token"), "{shown}");
    }

    #[test]
    fn an_ipv6_origin_resolves_bare_and_is_bracketed_in_the_host_header() {
        let client = Client::new(Login {
            url: "http://[::1]:4096".into(),
            token: "t".into(),
        })
        .expect("a client");

        assert_eq!(client.host, "::1");
        assert_eq!(client.authority(), "[::1]:4096");
    }

    #[test]
    fn a_url_that_is_not_http_is_refused() {
        let login = Login {
            url: "ftp://127.0.0.1".into(),
            token: "t".into(),
        };

        assert!(matches!(Client::new(login), Err(Error::Unreachable(_))));
    }

    #[test]
    fn a_token_is_never_sent_in_cleartext_to_a_public_host() {
        let login = |url: &str| Login {
            url: url.into(),
            token: "t".into(),
        };

        assert!(matches!(
            Client::new(login("http://opencode.example.com")),
            Err(Error::Cleartext(_))
        ));
        assert!(Client::new(login("http://100.100.1.2:4096")).is_ok());
        assert!(Client::new(login("https://opencode.example.com")).is_ok());
    }

    #[tokio::test]
    async fn a_body_past_the_limit_is_refused() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let url = format!("http://{}", listener.local_addr().expect("addr"));
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut head = [0; 1024];
            let _ = stream.read(&mut head).await;
            let size = uniji_server::http::MAX_RESPONSE_BODY + 1;
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {size}\r\n\r\n"
            );
            let _ = stream.write_all(head.as_bytes()).await;
            let _ = stream.write_all(&vec![b' '; size]).await;
        });
        let client = Client::new(Login {
            url,
            token: "t".into(),
        })
        .expect("a client");

        let Err(Error::Unreachable(refused)) = client.get("/session").await else {
            panic!("an oversized body was read");
        };
        assert!(
            format!("{refused:#}").contains("length limit"),
            "{refused:#}"
        );
    }

    #[test]
    fn an_event_never_ended_by_a_blank_line_is_refused_past_the_limit() {
        let mut events = EventBuffer {
            pending: b"data: {\"type\":\"a\"}\n\n".to_vec(),
            ..EventBuffer::default()
        };
        assert!(matches!(events.take(), Ok(Some(_))));

        events
            .pending
            .resize(uniji_server::http::MAX_RESPONSE_BODY + 1, b'x');
        assert!(matches!(events.take(), Err(Error::Unreachable(_))));
    }

    #[test]
    fn an_event_past_the_limit_is_refused_even_when_it_ends() {
        let mut pending = b"data: ".to_vec();
        pending.resize(uniji_server::http::MAX_RESPONSE_BODY + 1, b'x');
        pending.extend_from_slice(b"\n\n");
        let mut events = EventBuffer {
            pending,
            ..EventBuffer::default()
        };

        assert!(matches!(events.take(), Err(Error::Unreachable(_))));
    }

    #[test]
    fn a_crlf_blank_line_ends_an_event() {
        let mut events = EventBuffer {
            pending: b"data: {\"type\":\"a\"}\r\n\r\ndata: {\"type\":\"b\"}\r\n\r\n".to_vec(),
            ..EventBuffer::default()
        };

        let first = events.take().expect("a read").expect("an event");
        let second = events.take().expect("a read").expect("an event");
        assert_eq!(first["type"], "a");
        assert_eq!(second["type"], "b");
        assert_eq!(events.pending, b"");
    }

    #[test]
    fn a_blank_line_split_across_frames_still_ends_the_event() {
        for (head, tail) in [
            (&b"data: {\"type\":\"a\"}\n"[..], &b"\n"[..]),
            (b"data: {\"type\":\"a\"}\r\n\r", b"\n"),
            (b"data: {\"type\":\"a\"}\r\n", b"\r\n"),
        ] {
            let mut events = EventBuffer {
                pending: head.to_vec(),
                ..EventBuffer::default()
            };
            assert!(matches!(events.take(), Ok(None)));

            events.pending.extend_from_slice(tail);
            let event = events.take().expect("a read").expect("an event");
            assert_eq!(event["type"], "a");
        }
    }

    /// Serves `/api/event` as one event of about `size` bytes, one HTTP chunk per `chunk`
    /// bytes, and answers how long reading that event took.
    async fn time_one_large_event(size: usize, chunk: usize) -> Duration {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut payload = b"data: {\"type\":\"large\",\"pad\":\"".to_vec();
        payload.resize(size, b'x');
        payload.extend_from_slice(b"\"}\n\n");

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let url = format!("http://{}", listener.local_addr().expect("addr"));
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut head = [0; 1024];
            let _ = stream.read(&mut head).await;
            let _ = stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n",
                )
                .await;
            for piece in payload.chunks(chunk) {
                let _ = stream
                    .write_all(format!("{:x}\r\n", piece.len()).as_bytes())
                    .await;
                let _ = stream.write_all(piece).await;
                let _ = stream.write_all(b"\r\n").await;
            }
            let _ = stream.write_all(b"0\r\n\r\n").await;
        });
        let client = Client::new(Login {
            url,
            token: "t".into(),
        })
        .expect("a client");

        let started = std::time::Instant::now();
        let mut stream = client
            .events(Duration::from_secs(30))
            .await
            .expect("a stream");
        let event = stream.next().await.expect("a read").expect("an event");
        let took = started.elapsed();
        assert_eq!(event["type"], "large");
        took
    }

    #[tokio::test]
    async fn a_large_event_in_small_chunks_reads_in_linear_time() {
        const SIZE: usize = 4 << 20;

        let whole = time_one_large_event(SIZE, SIZE).await;
        let chunked = time_one_large_event(SIZE, 1024).await;

        let bound = whole * 20 + Duration::from_secs(3);
        assert!(
            chunked < bound,
            "4 MiB in 1 KiB chunks took {chunked:?}, in one chunk {whole:?}"
        );
    }

    #[test]
    fn the_known_version_is_in_its_own_major() {
        assert!(in_known_major(KNOWN_VERSION));
    }

    #[test]
    fn only_a_release_of_the_known_major_is_in_it() {
        assert!(in_known_major("2.2.7"));
        assert!(in_known_major("2.4.0"));
        assert!(in_known_major("2.10.1"));
        assert!(!in_known_major("3.0.0"));
        assert!(!in_known_major("1.19.5"));
        assert!(!in_known_major("20.0.0"));
        assert!(!in_known_major("2"));
    }

    #[test]
    fn the_refusal_says_what_to_do() {
        let message = Error::UnknownVersion {
            found: "3.0.0".into(),
        }
        .to_string();

        assert_eq!(
            message,
            "OpenCode 3.0.0 is not on the 2.x line this build reads; upgrade or downgrade OpenCode to a 2.x release (read against 2.6.3)"
        );
    }
}
