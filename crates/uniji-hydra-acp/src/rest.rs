//! hydra's REST surface on the `/acp` origin: one request per call, over the
//! rustls stack the WebSocket already uses.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Bytes;
use hyper::{Method, Request, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::ServerName;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) struct Rest {
    secure: bool,
    host: String,
    port: u16,
    token: String,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Refusal {
    #[error("hydra knows no such session")]
    NotFound,
    #[error("hydra has no route for {0}")]
    NoRoute(String),
    #[error("hydra refused the request: {0}")]
    Refused(String),
}

impl Rest {
    /// The origin `acp_url` names, with its scheme mapped from `ws` to `http`.
    pub(crate) fn new(acp_url: &str, token: &str) -> Result<Self> {
        let uri: Uri = acp_url.parse().context("hydra url")?;
        let secure = match uri.scheme_str() {
            Some("wss" | "https") => true,
            Some("ws" | "http") => false,
            other => bail!("hydra url scheme {other:?} is neither ws nor wss"),
        };
        let host = uri.host().context("hydra url has no host")?.to_string();
        uniji_server::credential::refuse_cleartext(secure, &host)?;
        let port = uri.port_u16().unwrap_or(if secure { 443 } else { 80 });
        Ok(Self {
            secure,
            host,
            port,
            token: token.to_string(),
        })
    }

    pub(crate) async fn get(&self, path_and_query: &str) -> Result<Value> {
        self.request(Method::GET, path_and_query, None).await
    }

    pub(crate) async fn patch_session(&self, session_id: &str, body: &Value) -> Result<()> {
        let path = format!("/v1/sessions/{}", path_segment(session_id));
        self.request(Method::PATCH, &path, Some(body))
            .await
            .map(|_| ())
    }

    async fn request(&self, method: Method, path: &str, body: Option<&Value>) -> Result<Value> {
        tokio::time::timeout(REQUEST_TIMEOUT, self.request_untimed(method, path, body))
            .await
            .map_err(|_| anyhow!("hydra did not answer {path} within {REQUEST_TIMEOUT:?}"))?
    }

    async fn request_untimed(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value> {
        let tcp = TcpStream::connect((self.host.as_str(), self.port))
            .await
            .with_context(|| format!("connecting to hydra at {}:{}", self.host, self.port))?;
        if self.secure {
            let name = ServerName::try_from(self.host.clone()).context("hydra host name")?;
            let tls = TlsConnector::from(Arc::new(uniji_server::tls::client_config()?))
                .connect(name, tcp)
                .await
                .context("hydra tls")?;
            self.send(tls, method, path, body).await
        } else {
            self.send(tcp, method, path, body).await
        }
    }

    async fn send(
        &self,
        stream: impl AsyncRead + AsyncWrite + Send + Unpin + 'static,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value> {
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
        tokio::spawn(connection);
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header(hyper::header::HOST, format!("{}:{}", self.host, self.port))
            .header(
                hyper::header::AUTHORIZATION,
                format!("Bearer {}", self.token),
            )
            .header(hyper::header::ACCEPT, "application/json");
        let payload = match body {
            Some(body) => {
                request = request.header(hyper::header::CONTENT_TYPE, "application/json");
                Bytes::from(serde_json::to_vec(body)?)
            }
            None => Bytes::new(),
        };
        let response = sender
            .send_request(request.body(Full::new(payload))?)
            .await?;
        let status = response.status();
        let body = Limited::new(response.into_body(), uniji_server::http::MAX_RESPONSE_BODY)
            .collect()
            .await
            .map_err(|error| anyhow!("hydra's answer to {path}: {error}"))?
            .to_bytes();
        let parsed = serde_json::from_slice::<Value>(&body);
        if status == StatusCode::NOT_FOUND && path.starts_with("/v1/sessions/") {
            return Err(Refusal::NotFound.into());
        }
        if status == StatusCode::NOT_FOUND {
            return Err(Refusal::NoRoute(path.to_string()).into());
        }
        if !status.is_success() {
            let value = parsed.unwrap_or(Value::Null);
            let reason = value
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or_else(|| status.canonical_reason().unwrap_or("error"));
            return Err(Refusal::Refused(format!("{path} answered {status}: {reason}")).into());
        }
        if body.is_empty() {
            return Ok(Value::Null);
        }
        parsed.with_context(|| format!("hydra's answer to {path} is not JSON"))
    }
}

pub(crate) fn path_segment(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn a_token_is_never_sent_in_cleartext_to_a_public_host() {
        let refused = Rest::new("ws://hydra.example.com/acp", "token")
            .err()
            .expect("refused");
        assert!(
            refused
                .downcast_ref::<uniji_server::credential::CleartextCredential>()
                .is_some(),
            "{refused:#}"
        );
        assert!(Rest::new("ws://127.0.0.1:7000/acp", "token").is_ok());
        assert!(Rest::new("wss://hydra.example.com/acp", "token").is_ok());
    }

    async fn answering(status: &'static str, body: &'static [u8]) -> Rest {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut head = [0; 1024];
            let _ = stream.read(&mut head).await;
            let head = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(head.as_bytes()).await;
            let _ = stream.write_all(body).await;
        });
        Rest::new(&format!("ws://127.0.0.1:{port}/acp"), "token").expect("rest")
    }

    #[tokio::test]
    async fn a_success_whose_body_is_not_json_is_an_error() {
        let rest = answering("200 OK", b"<html>proxy</html>").await;

        let refused = rest.get("/v1/sessions/s/history/page").await;

        assert!(refused.is_err(), "{refused:?}");
    }

    #[tokio::test]
    async fn a_success_with_no_body_reads_as_null() {
        let rest = answering("204 No Content", b"").await;

        let answered = rest.get("/v1/sessions").await.expect("answered");

        assert_eq!(answered, Value::Null);
    }

    #[tokio::test]
    async fn a_body_past_the_limit_is_refused() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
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
        let rest = Rest::new(&format!("ws://127.0.0.1:{port}/acp"), "token").expect("rest");

        let refused = rest.get("/v1/sessions").await.expect_err("refused");

        assert!(
            format!("{refused:#}").contains("length limit"),
            "{refused:#}"
        );
    }
}
