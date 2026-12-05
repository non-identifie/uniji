//! The MCP servers the daemon hands an agent that takes HTTP, served on the
//! WebSocket listener's port and bound to a session by a bearer token.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use http::{Request, Response, StatusCode, header};
use http_body_util::{BodyExt as _, Full, combinators::BoxBody};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::session_token::SessionTokens;

/// A request head whose target starts with it is served here rather than
/// upgraded to the Uniji protocol.
pub const PATH_PREFIX: &str = "/mcp/";

/// The body type rmcp's `StreamableHttpService` answers with.
pub type Body = BoxBody<Bytes, Infallible>;

/// A request as the listener hands it on.
pub type HttpRequest = Request<Incoming>;

/// The server one token reaches; every request it is handed already carried
/// that token.
pub type HttpService = Arc<dyn Fn(HttpRequest) -> BoxFuture<'static, Response<Body>> + Send + Sync>;

/// Called once per token, the first time a request presents it.
pub type Open =
    Arc<dyn Fn(String) -> BoxFuture<'static, anyhow::Result<HttpService>> + Send + Sync>;

/// An MCP server served at `path`, under [`PATH_PREFIX`], to whoever presents
/// a token `tokens` holds.
pub struct HttpMount {
    /// The name `[tools.<server>]` turns the endpoint off by.
    pub server: &'static str,
    /// Matched exactly, so one endpoint answers `GET`, `POST` and `DELETE`.
    pub path: &'static str,
    /// Read on every request, so a token dropped with its session stops working.
    pub tokens: Arc<SessionTokens>,
    /// Called at most once per held token.
    pub open: Open,
}

impl std::fmt::Debug for HttpMount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpMount")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// One server per token, so an MCP session opened under one token is unknown
/// to the server another token reaches.
pub(crate) struct Mount {
    pub(crate) path: &'static str,
    tokens: Arc<SessionTokens>,
    open: Open,
    opened: tokio::sync::Mutex<HashMap<String, HttpService>>,
}

impl std::fmt::Debug for Mount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Mount")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl From<HttpMount> for Mount {
    fn from(mount: HttpMount) -> Self {
        Self {
            path: mount.path,
            tokens: mount.tokens,
            open: mount.open,
            opened: tokio::sync::Mutex::default(),
        }
    }
}

impl Mount {
    async fn service(&self, token: &str) -> anyhow::Result<HttpService> {
        let mut opened = self.opened.lock().await;
        opened.retain(|held, _| self.tokens.holds(held));
        if let Some(service) = opened.get(token) {
            return Ok(service.clone());
        }
        let service = (self.open)(token.to_string()).await?;
        opened.insert(token.to_string(), service.clone());
        Ok(service)
    }
}

/// Serves HTTP/1 on `stream` until the peer closes it.
///
/// # Errors
///
/// When the connection fails mid-request.
pub(crate) async fn serve_connection<S>(stream: S, mounts: Arc<[Mount]>) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let service = hyper::service::service_fn(move |request| {
        let mounts = mounts.clone();
        async move { Ok::<_, Infallible>(route(&mounts, request).await) }
    });
    hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .await?;
    Ok(())
}

async fn route(mounts: &[Mount], request: Request<Incoming>) -> Response<Body> {
    let Some(mount) = mounts
        .iter()
        .find(|mount| request.uri().path() == mount.path)
    else {
        return refusal(StatusCode::NOT_FOUND);
    };
    let Some(token) = bearer(&request).map(str::to_string) else {
        return refusal(StatusCode::UNAUTHORIZED);
    };
    if !mount.tokens.holds(&token) {
        return refusal(StatusCode::UNAUTHORIZED);
    }
    match mount.service(&token).await {
        Ok(service) => service(request).await,
        Err(error) => {
            tracing::warn!(path = mount.path, %error, "an MCP endpoint could not open");
            refusal(StatusCode::SERVICE_UNAVAILABLE)
        }
    }
}

fn bearer(request: &Request<Incoming>) -> Option<&str> {
    let value = request
        .headers()
        .get(header::AUTHORIZATION)?
        .to_str()
        .ok()?;
    let (scheme, token) = value.split_once(' ')?;
    let token = token.trim();
    (scheme.eq_ignore_ascii_case("bearer") && !token.is_empty()).then_some(token)
}

/// Closes the connection after answering, so a refused peer holds no slot.
fn refusal(status: StatusCode) -> Response<Body> {
    let mut response = Response::new(Full::new(Bytes::new()).boxed());
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONNECTION,
        header::HeaderValue::from_static("close"),
    );
    response
}

/// The header an HTTP server entry carries `token` in.
#[must_use]
pub fn authorization(token: &str) -> agent_client_protocol::v1::schema::HttpHeader {
    agent_client_protocol::v1::schema::HttpHeader::new("Authorization", format!("Bearer {token}"))
}
