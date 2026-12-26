//! A hydra-acp extension handing hydra's agents a Uniji daemon's session tools.
//!
//! hydra spawns it from `~/.hydra-acp/config.json`'s `extensions`, and it connects back
//! to hydra's `/acp` as that extension. It registers the tools the daemon's session
//! endpoint lists, and answers each `hydra-acp/mcp_tools/invoke` by calling the endpoint
//! with the session hydra names, under [`SESSION_ID_META`].

use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Bytes;
use hyper::{Method, Request, Uri};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::TcpStream;

use crate::upstream::{Frame, Liveness, Upstream};

/// Where each forwarded `tools/call` names the hydra session that made it.
pub const SESSION_ID_META: &str = "sh.uniji/sessionId";

/// The hydra release whose `hydra-acp/mcp_tools/register` and `invoke` this module was read
/// against (`src/daemon/acp-ws.ts`, `src/daemon/mcp/build-extension-server.ts`).
pub const READ_ON: &str = "0.1.235";

const REGISTER: &str = "hydra-acp/mcp_tools/register";
const INVOKE: &str = "hydra-acp/mcp_tools/invoke";

/// Where the extension connects: hydra, as the extension it spawned, and the daemon's
/// session tools.
#[derive(Debug, Clone)]
pub struct Extension {
    /// hydra's `/acp` socket, `HYDRA_ACP_WS_URL`.
    pub hydra: String,
    /// The token hydra spawned the extension with, `HYDRA_ACP_TOKEN`.
    pub hydra_token: String,
    /// The daemon's session tools endpoint, `http://127.0.0.1:PORT/mcp/session`.
    pub tools: String,
    /// The token the daemon minted for this hydra server, which `uniji server token` prints.
    pub tools_token: String,
}

/// Registers the daemon's session tools with hydra and forwards each call until hydra closes
/// the connection.
///
/// # Errors
///
/// When the daemon's endpoint or hydra cannot be reached, hydra refuses the registration, or
/// hydra closes the connection.
pub async fn run(extension: Extension) -> Result<()> {
    let tools = Arc::new(SessionTools::new(&extension.tools, &extension.tools_token)?);
    let instructions = tools.instructions().await?;
    let listed = tools.list().await?;
    let (upstream, frames, _) = Upstream::connect(
        &extension.hydra,
        &extension.hydra_token,
        Liveness::default(),
    )
    .await?;
    let mut registration = json!({"tools": listed});
    if let Some(instructions) = instructions {
        registration["instructions"] = Value::String(instructions);
    }
    let registering = upstream.start(REGISTER, registration)?;
    let serving = tokio::spawn(serve(Arc::clone(&upstream), frames, tools));
    if let Err(error) = registering.answer().await {
        serving.abort();
        return Err(error.context("hydra refused the session tools"));
    }
    tracing::info!("the daemon's session tools are registered with hydra");
    serving.await.context("the extension's reader")?;
    bail!("hydra closed the extension's connection")
}

async fn serve(
    upstream: Arc<Upstream>,
    mut frames: crate::upstream::Frames,
    tools: Arc<SessionTools>,
) {
    while let Some(frame) = frames.recv().await {
        match frame {
            Frame::Response { id, outcome } => upstream.resolve(id, outcome),
            Frame::Request { id, method, params } if method == INVOKE => {
                let upstream = Arc::clone(&upstream);
                let tools = Arc::clone(&tools);
                tokio::spawn(async move {
                    let result = tools.call(&params).await;
                    if let Err(error) = upstream.answer(id, result) {
                        tracing::warn!(%error, "a tool call's answer did not reach hydra");
                    }
                });
            }
            Frame::Request { id, method, .. } => {
                let _ = upstream.refuse(id, -32601, &method);
            }
            Frame::Notification { .. } => {}
        }
    }
    upstream.abandon();
}

/// The daemon's session tools endpoint, reached over loopback HTTP with the server's token.
struct SessionTools {
    uri: Uri,
    authority: String,
    token: String,
}

impl SessionTools {
    fn new(url: &str, token: &str) -> Result<Self> {
        let uri: Uri = url.parse().context("the session tools url")?;
        if uri.scheme_str() != Some("http") {
            bail!("the session tools url {url} is not http: the daemon serves them on loopback");
        }
        let authority = uri
            .authority()
            .context("the session tools url has no host")?
            .to_string();
        Ok(Self {
            uri,
            authority,
            token: token.to_string(),
        })
    }

    async fn instructions(&self) -> Result<Option<String>> {
        let answer = self
            .request(
                "initialize",
                json!({
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": {"name": "uniji-hydra-extension", "version": env!("CARGO_PKG_VERSION")},
                }),
            )
            .await?;
        Ok(result(&answer)?
            .get("instructions")
            .and_then(Value::as_str)
            .map(str::to_string))
    }

    async fn list(&self) -> Result<Value> {
        let answer = self.request("tools/list", json!({})).await?;
        result(&answer)?
            .get("tools")
            .filter(|tools| tools.as_array().is_some_and(|tools| !tools.is_empty()))
            .cloned()
            .context("the daemon listed no session tools")
    }

    /// An invoke's answer: the daemon's `CallToolResult`, or its refusal as an error result
    /// the agent reads.
    async fn call(&self, invoke: &Value) -> Value {
        let params = json!({
            "name": invoke["tool"],
            "arguments": match &invoke["args"] {
                Value::Null => json!({}),
                args => args.clone(),
            },
            "_meta": {SESSION_ID_META: invoke["sessionId"]},
        });
        match self
            .request("tools/call", params)
            .await
            .and_then(|answer| result(&answer))
        {
            Ok(answered) => answered,
            Err(error) => json!({
                "content": [{"type": "text", "text": format!("{error:#}")}],
                "isError": true,
            }),
        }
    }

    async fn request(&self, method: &str, params: Value) -> Result<Value> {
        let host = self.uri.host().unwrap_or_default();
        let port = self.uri.port_u16().unwrap_or(80);
        let tcp = TcpStream::connect((host, port))
            .await
            .with_context(|| format!("connecting to the daemon's session tools at {}", self.uri))?;
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(TokioIo::new(tcp)).await?;
        tokio::spawn(connection);
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        let request = Request::builder()
            .method(Method::POST)
            .uri(self.uri.path())
            .header(hyper::header::HOST, &self.authority)
            .header(
                hyper::header::AUTHORIZATION,
                format!("Bearer {}", self.token),
            )
            .header(hyper::header::CONTENT_TYPE, "application/json")
            .header(hyper::header::ACCEPT, "application/json, text/event-stream")
            .body(Full::new(Bytes::from(serde_json::to_vec(&body)?)))?;
        let response = sender.send_request(request).await?;
        let status = response.status();
        let body = Limited::new(response.into_body(), uniji_server::http::MAX_RESPONSE_BODY)
            .collect()
            .await
            .map_err(|error| anyhow!("the daemon's answer to {method}: {error}"))?
            .to_bytes();
        if !status.is_success() {
            bail!("the daemon answered {method} with {status}");
        }
        answer_in(&body).with_context(|| format!("the daemon's answer to {method}"))
    }
}

/// The JSON-RPC response in a body sent as JSON or as server-sent events.
fn answer_in(body: &[u8]) -> Result<Value> {
    if let Ok(answer) = serde_json::from_slice::<Value>(body) {
        return Ok(answer);
    }
    String::from_utf8_lossy(body)
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .filter_map(|data| serde_json::from_str::<Value>(data.trim()).ok())
        .find(|frame| frame.get("result").is_some() || frame.get("error").is_some())
        .context("no JSON-RPC response")
}

fn result(answer: &Value) -> Result<Value> {
    if let Some(error) = answer.get("error") {
        let message = error["message"].as_str().unwrap_or("refused");
        bail!("{message}");
    }
    answer.get("result").cloned().context("no result")
}

#[cfg(test)]
mod tests {
    use super::answer_in;

    #[test]
    fn an_answer_is_read_from_json_or_from_server_sent_events() {
        let json = br#"{"jsonrpc":"2.0","id":1,"result":{"tools":[]}}"#;
        assert_eq!(
            answer_in(json).ok().map(|a| a["id"].clone()),
            Some(1.into())
        );
        let events = b"id: 0\ndata: \n\nevent: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":-32602,\"message\":\"no\"}}\n\n";
        assert_eq!(
            answer_in(events)
                .ok()
                .map(|a| a["error"]["message"].clone()),
            Some("no".into())
        );
        assert!(answer_in(b"data: {\"method\":\"notifications/progress\"}\n").is_err());
    }
}
