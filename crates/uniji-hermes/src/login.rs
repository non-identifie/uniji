//! Logging in to the dashboard: a password for a cookie, a cookie for a
//! single-use socket ticket.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Bytes;
use hyper::{Request, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::ServerName;
use uniji_server::credential::CleartextCredential;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const ACCESS_COOKIE: &str = "hermes_session_at";

/// The dashboard origin a declared Hermes address names, as the app's backend form reads
/// one: a bare host or one on 443 is `https://host`, a host with another port is
/// `http://host:port`, and a schemed address drops its `hermes+` prefix and its user.
pub fn dashboard_url(address: &str) -> String {
    let address = address.trim();
    let address = address.strip_prefix("hermes+").unwrap_or(address);
    let Some((scheme, rest)) = address.split_once("://") else {
        return match address.rsplit_once(':') {
            Some((host, port)) if port != "443" => format!("http://{host}:{port}"),
            Some((host, _)) => format!("https://{host}"),
            None => format!("https://{address}"),
        };
    };
    let rest = rest.split_once('@').map_or(rest, |(_, host)| host);
    let rest = match rest.split_once(':') {
        Some((host, "443")) if scheme == "https" => host,
        _ => rest,
    };
    format!("{scheme}://{rest}")
}

/// The address and credentials of a Hermes dashboard.
#[derive(Clone)]
pub struct Login {
    /// The dashboard's origin, `http://127.0.0.1:9119` for a local one.
    pub url: String,
    /// The dashboard's basic-auth username.
    pub username: String,
    /// The dashboard's basic-auth password; `Debug` never prints it.
    pub password: String,
}

impl std::fmt::Debug for Login {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Login")
            .field("url", &self.url)
            .field("username", &self.username)
            .finish_non_exhaustive()
    }
}

/// Why a login or a request to the dashboard failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LoginError {
    /// The dashboard answered `401` or `403` to the password.
    #[error("the dashboard refused the username or password")]
    Refused,
    /// The dashboard answered `429`.
    #[error("the dashboard is throttling logins")]
    Throttled,
    /// The login succeeded but set no access cookie.
    #[error("the dashboard logged in without setting a session cookie")]
    NoSession,
    /// Any other status, which is its number.
    #[error("the dashboard answered {0}")]
    Unexpected(u16),
    /// The password would cross to the dashboard in cleartext, so nothing was sent.
    #[error(transparent)]
    Cleartext(CleartextCredential),
    /// The dashboard could not be reached or its answer could not be read.
    #[error("{0}")]
    Unreachable(anyhow::Error),
}

impl LoginError {
    fn of_origin(error: anyhow::Error) -> Self {
        match error.downcast() {
            Ok(cleartext) => Self::Cleartext(cleartext),
            Err(error) => Self::Unreachable(error),
        }
    }
}

/// A fenced write's refusals that a fresh read of the row clears and read state
const MOVED: &[&str] = &["revision_conflict", "stale_generation"];

/// What the dashboard answered a write.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum PatchAnswer {
    Done(Value),
    /// The revision or generation the write named has moved: read the row again.
    Conflict,
    Refused(u16),
}

impl Login {
    /// What the dashboard's public `/api/status` says Hermes is, without logging in.
    ///
    /// # Errors
    ///
    /// [`LoginError::Unreachable`] when the dashboard does not answer.
    pub async fn version(&self) -> Result<Option<String>, LoginError> {
        let origin = Origin::parse(&self.url).map_err(LoginError::of_origin)?;
        let status = origin
            .request(hyper::Method::GET, "/api/status", None, None)
            .await
            .map_err(LoginError::Unreachable)?;
        Ok(status
            .status
            .is_success()
            .then(|| status.body()["version"].as_str().map(ToString::to_string))
            .flatten())
    }

    /// A single-use ticket for the gateway socket, logging in first.
    ///
    /// # Errors
    ///
    /// [`LoginError::Refused`] or [`LoginError::Throttled`] when the login does not pass, and
    /// [`LoginError::Unreachable`] when the dashboard issues no ticket.
    pub async fn ticket(&self) -> Result<String, LoginError> {
        self.ticket_with(&self.cookie().await?).await
    }

    /// A single-use ticket for the gateway socket, for the session `cookie` names.
    pub(crate) async fn ticket_with(&self, cookie: &str) -> Result<String, LoginError> {
        let origin = Origin::parse(&self.url).map_err(LoginError::of_origin)?;
        let ticket = origin
            .post("/api/auth/ws-ticket", Some(cookie), &json!({}))
            .await
            .map_err(LoginError::Unreachable)?;
        if !ticket.status.is_success() {
            return Err(LoginError::Unexpected(ticket.status.as_u16()));
        }
        ticket
            .body()
            .get("ticket")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .ok_or_else(|| LoginError::Unreachable(anyhow!("the dashboard issued no ticket")))
    }

    /// Logs in for the dashboard's access cookie, as `name=value`.
    ///
    /// # Errors
    ///
    /// [`LoginError::Refused`], [`LoginError::Throttled`] or [`LoginError::NoSession`] when the login
    /// does not pass, and [`LoginError::Unreachable`] when the dashboard does not answer.
    pub async fn cookie(&self) -> Result<String, LoginError> {
        let origin = Origin::parse(&self.url).map_err(LoginError::of_origin)?;
        let login = origin
            .post(
                "/auth/password-login",
                None,
                &json!({
                    "provider": "basic",
                    "username": self.username,
                    "password": self.password,
                    "next": "",
                }),
            )
            .await
            .map_err(LoginError::Unreachable)?;
        match login.status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => return Err(LoginError::Refused),
            StatusCode::TOO_MANY_REQUESTS => return Err(LoginError::Throttled),
            status if !status.is_success() => return Err(LoginError::Unexpected(status.as_u16())),
            _ => {}
        }
        let cookie = login
            .set_cookies
            .iter()
            .filter_map(|cookie| cookie.split(';').next())
            .find(|pair| {
                pair.split_once('=')
                    .is_some_and(|(name, _)| name.trim_start_matches("__").ends_with(ACCESS_COOKIE))
            })
            .ok_or(LoginError::NoSession)?
            .trim()
            .to_string();
        Ok(cookie)
    }

    /// A dashboard REST write with `cookie` and read state
    pub(crate) async fn patch(
        &self,
        path: &str,
        cookie: &str,
        body: &Value,
    ) -> anyhow::Result<PatchAnswer> {
        let origin = Origin::parse(&self.url)?;
        let response = origin
            .request(hyper::Method::PATCH, path, Some(cookie), Some(body))
            .await?;
        Ok(match response.status {
            status if status.is_success() => PatchAnswer::Done(response.json(path)?),
            StatusCode::CONFLICT
                if MOVED.contains(&response.body()["detail"].as_str().unwrap_or("")) =>
            {
                PatchAnswer::Conflict
            }
            status => PatchAnswer::Refused(status.as_u16()),
        })
    }

    /// A dashboard REST read with `cookie`; `None` when the dashboard no longer honours it.
    ///
    /// # Errors
    ///
    /// When the dashboard cannot be reached or answers any other failing status.
    pub async fn get(&self, path: &str, cookie: &str) -> anyhow::Result<Option<Value>> {
        let origin = Origin::parse(&self.url)?;
        let response = origin
            .request(hyper::Method::GET, path, Some(cookie), None)
            .await?;
        match response.status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Ok(None),
            status if status.is_success() => Ok(Some(response.json(path)?)),
            status => bail!("the dashboard answered {status} to {path}"),
        }
    }
}

/// What a signed-in dashboard route answered.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum RouteAnswer {
    Done(Value),
    Unauthorized,
    /// Any other status, with the body it came with.
    Failed(StatusCode, Value),
}

/// What a push plugin route answered companion
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum PluginAnswer {
    Done(Value),
    /// Any `404`: the plugin is disabled, or not installed.
    Absent,
    /// A `400`, with the reason the plugin refused for.
    Refused(String),
    Unauthorized,
}

impl PluginAnswer {
    pub(crate) fn read(answer: RouteAnswer, path: &str) -> anyhow::Result<Self> {
        Ok(match answer {
            RouteAnswer::Done(body) => Self::Done(body),
            RouteAnswer::Unauthorized => Self::Unauthorized,
            RouteAnswer::Failed(StatusCode::NOT_FOUND, _) => Self::Absent,
            RouteAnswer::Failed(StatusCode::BAD_REQUEST, body) => Self::Refused(
                body["detail"]
                    .as_str()
                    .unwrap_or("the plugin refused")
                    .to_string(),
            ),
            RouteAnswer::Failed(status, _) => bail!("the dashboard answered {status} to {path}"),
        })
    }
}

impl Login {
    /// A call to the dashboard route `path` with `cookie`.
    pub(crate) async fn route(
        &self,
        method: hyper::Method,
        path: &str,
        cookie: &str,
        body: Option<&Value>,
    ) -> anyhow::Result<RouteAnswer> {
        let origin = Origin::parse(&self.url)?;
        let response = origin.request(method, path, Some(cookie), body).await?;
        Ok(match response.status {
            status if status.is_success() => RouteAnswer::Done(response.json(path)?),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => RouteAnswer::Unauthorized,
            status => RouteAnswer::Failed(status, response.body()),
        })
    }
}

/// Where a dashboard listens, read off a `http`, `https`, `ws` or `wss` URL.
pub(crate) struct Origin {
    pub secure: bool,
    pub host: String,
    pub port: u16,
}

struct Response {
    status: StatusCode,
    set_cookies: Vec<String>,
    bytes: Bytes,
}

impl Response {
    /// The body as JSON, `Null` when it is not.
    fn body(&self) -> Value {
        serde_json::from_slice(&self.bytes).unwrap_or(Value::Null)
    }

    /// The body as JSON, refused when it is not: an empty answer is `Null`.
    fn json(&self, path: &str) -> anyhow::Result<Value> {
        if self.bytes.is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_slice(&self.bytes)
            .with_context(|| format!("the dashboard's answer to {path} is not JSON"))
    }
}

impl Origin {
    pub(crate) fn parse(url: &str) -> anyhow::Result<Self> {
        let uri: Uri = url.parse().context("dashboard url")?;
        let secure = match uri.scheme_str() {
            Some("https" | "wss") => true,
            Some("http" | "ws") => false,
            other => bail!("dashboard url scheme {other:?} is neither http nor https"),
        };
        let host = uri.host().context("dashboard url has no host")?.to_string();
        uniji_server::credential::refuse_cleartext(secure, &host)?;
        let port = uri.port_u16().unwrap_or(if secure { 443 } else { 80 });
        Ok(Self { secure, host, port })
    }

    /// The socket's address with its ticket, `ws` mapped from `http`.
    pub(crate) fn socket_url(&self, ticket: &str) -> String {
        format!(
            "{}://{}:{}/api/ws?ticket={ticket}",
            if self.secure { "wss" } else { "ws" },
            self.host,
            self.port
        )
    }

    async fn post(
        &self,
        path: &str,
        cookie: Option<&str>,
        body: &Value,
    ) -> anyhow::Result<Response> {
        self.request(hyper::Method::POST, path, cookie, Some(body))
            .await
    }

    async fn request(
        &self,
        method: hyper::Method,
        path: &str,
        cookie: Option<&str>,
        body: Option<&Value>,
    ) -> anyhow::Result<Response> {
        tokio::time::timeout(
            REQUEST_TIMEOUT,
            self.request_untimed(method, path, cookie, body),
        )
        .await
        .map_err(|_| anyhow!("the dashboard did not answer {path} within {REQUEST_TIMEOUT:?}"))?
    }

    async fn request_untimed(
        &self,
        method: hyper::Method,
        path: &str,
        cookie: Option<&str>,
        body: Option<&Value>,
    ) -> anyhow::Result<Response> {
        let tcp = TcpStream::connect((self.host.as_str(), self.port))
            .await
            .with_context(|| {
                format!("connecting to the dashboard at {}:{}", self.host, self.port)
            })?;
        if self.secure {
            let name = ServerName::try_from(self.host.clone()).context("dashboard host name")?;
            let tls = TlsConnector::from(Arc::new(uniji_server::tls::client_config()?))
                .connect(name, tcp)
                .await
                .context("dashboard tls")?;
            self.send(tls, method, path, cookie, body).await
        } else {
            self.send(tcp, method, path, cookie, body).await
        }
    }

    async fn send(
        &self,
        stream: impl AsyncRead + AsyncWrite + Send + Unpin + 'static,
        method: hyper::Method,
        path: &str,
        cookie: Option<&str>,
        body: Option<&Value>,
    ) -> anyhow::Result<Response> {
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
        tokio::spawn(connection);
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header(hyper::header::HOST, format!("{}:{}", self.host, self.port))
            .header(hyper::header::ACCEPT, "application/json");
        if body.is_some() {
            request = request.header(hyper::header::CONTENT_TYPE, "application/json");
        }
        if let Some(cookie) = cookie {
            request = request.header(hyper::header::COOKIE, cookie);
        }
        let response = sender
            .send_request(request.body(Full::new(match body {
                Some(body) => Bytes::from(serde_json::to_vec(body)?),
                None => Bytes::new(),
            }))?)
            .await?;
        let status = response.status();
        let set_cookies = response
            .headers()
            .get_all(hyper::header::SET_COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok().map(ToString::to_string))
            .collect();
        let bytes = Limited::new(response.into_body(), uniji_server::http::MAX_RESPONSE_BODY)
            .collect()
            .await
            .map_err(|error| anyhow!("the dashboard's answer to {path}: {error}"))?
            .to_bytes();
        Ok(Response {
            status,
            set_cookies,
            bytes,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;
    use std::sync::{Arc, Mutex};

    #[test]
    fn a_declared_hermes_address_reads_as_the_apps_candidate() {
        for (typed, url) in [
            ("dash.example.ts.net", "https://dash.example.ts.net"),
            ("dash:443", "https://dash"),
            ("dash:9119", "http://dash:9119"),
            (" dash:9119 ", "http://dash:9119"),
            ("hermes+https://operator@dash", "https://dash"),
            ("hermes+http://operator@dash:9119", "http://dash:9119"),
            ("http://127.0.0.1:9119", "http://127.0.0.1:9119"),
        ] {
            assert_eq!(dashboard_url(typed), url, "{typed}");
        }
    }

    use insta::assert_json_snapshot;
    use serde_json::{Value, json};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use uniji_server::http;
    use uniji_server::testing::read_body;

    use super::*;
    use crate::snapshot;

    type Seen = Arc<Mutex<Vec<(String, Option<String>, Value)>>>;

    async fn dashboard(login: impl Fn() -> Vec<u8> + Send + 'static) -> (String, Seen) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("http://{}", listener.local_addr().expect("addr"));
        let seen = Seen::default();
        let recorded = Arc::clone(&seen);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let Ok(Some(head)) = http::read_head(&mut stream).await else {
                    continue;
                };
                let body = read_body(&head, &mut stream).await;
                let (_, target) = head.method_and_target().unwrap_or_default();
                recorded.lock().expect("seen").push((
                    target.to_string(),
                    head.header("cookie").map(ToString::to_string),
                    serde_json::from_slice(&body).unwrap_or(Value::Null),
                ));
                let answer = if target == "/auth/password-login" {
                    login()
                } else {
                    http::response(
                        200,
                        "OK",
                        "application/json",
                        json!({"ticket": "t1", "ttl_seconds": 30})
                            .to_string()
                            .as_bytes(),
                    )
                };
                let _ = stream.write_all(&answer).await;
            }
        });
        (url, seen)
    }

    fn login_to(url: String) -> Login {
        Login {
            url,
            username: "operator".into(),
            password: "secret".into(),
        }
    }

    fn with_cookies(status: u16, cookies: &[&str]) -> Vec<u8> {
        let mut head = format!("HTTP/1.1 {status} X\r\nContent-Length: 2\r\nConnection: close\r\n");
        for cookie in cookies {
            writeln!(head, "Set-Cookie: {cookie}\r").expect("string write");
        }
        head.push_str("\r\n{}");
        head.into_bytes()
    }

    #[tokio::test]
    async fn a_prefixed_access_cookie_is_found_and_sent_back() {
        let (url, seen) = dashboard(|| {
            with_cookies(
                200,
                &[
                    "__Host-hermes_session_rt=refresh; Path=/; HttpOnly",
                    "__Host-hermes_session_at=access; Path=/; HttpOnly",
                ],
            )
        })
        .await;

        let ticket = login_to(url).ticket().await.expect("ticket");

        assert_eq!(ticket, "t1");
        let seen = seen.lock().expect("seen");
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(seen[0].2);
        assert_eq!(seen[1].0, "/api/auth/ws-ticket");
        assert_eq!(
            seen[1].1.as_deref(),
            Some("__Host-hermes_session_at=access")
        );
    }

    #[test]
    fn a_password_is_never_sent_in_cleartext_to_a_public_host() {
        let refused = Origin::parse("http://hermes.example.com:9119")
            .err()
            .expect("refused");
        assert!(
            refused
                .downcast_ref::<uniji_server::credential::CleartextCredential>()
                .is_some(),
            "{refused:#}"
        );
        assert!(Origin::parse("http://192.168.1.4:9119").is_ok());
        assert!(Origin::parse("https://hermes.example.com").is_ok());
    }

    #[tokio::test]
    async fn a_body_past_the_limit_is_refused() {
        let (url, _) = dashboard(|| {
            let size = uniji_server::http::MAX_RESPONSE_BODY + 1;
            let mut answer =
                format!("HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n")
                    .into_bytes();
            answer.resize(answer.len() + size, b' ');
            answer
        })
        .await;

        let Err(LoginError::Unreachable(refused)) = login_to(url).cookie().await else {
            panic!("an oversized body was read");
        };
        assert!(
            format!("{refused:#}").contains("length limit"),
            "{refused:#}"
        );
    }

    #[test]
    fn debug_output_omits_the_password() {
        let shown = format!("{:?}", login_to("http://127.0.0.1:9119".into()));

        assert!(shown.contains("operator"), "{shown}");
        assert!(!shown.contains("secret"), "{shown}");
    }

    #[tokio::test]
    async fn a_401_is_refused() {
        let (url, _) = dashboard(|| with_cookies(401, &[])).await;

        assert!(matches!(
            login_to(url).ticket().await,
            Err(LoginError::Refused)
        ));
    }

    #[tokio::test]
    async fn a_429_is_throttled() {
        let (url, _) = dashboard(|| with_cookies(429, &[])).await;

        assert!(matches!(
            login_to(url).ticket().await,
            Err(LoginError::Throttled)
        ));
    }

    #[tokio::test]
    async fn a_rest_answer_that_is_not_json_is_refused_not_read_as_null() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("http://{}", listener.local_addr().expect("addr"));
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                if let Ok(Some(head)) = http::read_head(&mut stream).await {
                    read_body(&head, &mut stream).await;
                }
                let answer = http::response(200, "OK", "text/html", b"<html>proxy</html>");
                let _ = stream.write_all(&answer).await;
            }
        });
        let login = login_to(url);

        let read = login.get("/api/sessions", "c=1").await;
        let routed = login
            .route(hyper::Method::GET, "/api/sessions", "c=1", None)
            .await;
        let patched = login.patch("/api/sessions/s", "c=1", &json!({})).await;

        for refused in [read.map(|_| ()), routed.map(|_| ()), patched.map(|_| ())] {
            let error = refused.expect_err("an HTML body read as an answer");
            assert!(format!("{error:#}").contains("not JSON"), "{error:#}");
        }
    }

    #[tokio::test]
    async fn a_login_that_sets_no_access_cookie_is_unexpected() {
        let (url, _) = dashboard(|| with_cookies(200, &["other=1"])).await;

        assert!(matches!(
            login_to(url).ticket().await,
            Err(LoginError::NoSession)
        ));
    }
}
