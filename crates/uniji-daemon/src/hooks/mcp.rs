//! One `mcp-tool` hook as a call on a declared MCP server, over a connection the daemon opens
//! for itself at the first call and keeps for the next. The result is read as what a command
//! printed.

use std::collections::{BTreeMap, HashMap};
use std::error::Error;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use agent_client_protocol::v1::schema::{McpServer, McpServerHttp, McpServerStdio};
use http::{HeaderName, HeaderValue};
use rmcp::model::{CallToolRequestParams, CallToolResult, ClientConfig, Implementation};
use rmcp::service::{ClientInitializeError, RunningService, ServiceError};
use rmcp::transport::DynamicTransportError;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClientTransport, StreamableHttpClientTransportConfig, StreamableHttpError,
};
use rmcp::{RoleClient, ServiceExt};
use serde_json::Value;
use tokio::time::timeout_at;
use uniji_config::{Hook, McpTool};

use super::command::deadline_in;
use super::command::{Ended, Failure, Group, OUTPUT_LIMIT};
use crate::declared_setup::{DeclaredSetup, Reachable};

/// How much of a server's own words a failure quotes.
const QUOTED: usize = 1000;

/// The declared servers a hook may call, by name.
#[derive(Debug, Default)]
pub(super) struct Servers(BTreeMap<String, Server>);

/// Whether an event may be logged. rmcp logs what a server sends before its secrets are cut, so
/// whoever sets a subscriber up in a process that runs hooks filters by this.
#[must_use]
pub fn may_log(event: &tracing::Metadata<'_>) -> bool {
    !event.target().starts_with("rmcp")
}

#[derive(Debug)]
struct Server {
    /// How it is reached, or why it is not.
    reachable: Result<Reachable, String>,
    kept: tokio::sync::Mutex<Option<Arc<Connection>>>,
}

#[derive(Debug)]
struct Connection {
    service: RunningService<RoleClient, ClientConfig>,
    process: Option<Mutex<Process>>,
    /// Set once a call showed it unfit for another.
    spent: AtomicBool,
}

#[derive(Debug)]
struct Process {
    // Dropped first: once the child is reaped, the group's id may be another process's.
    group: Group,
    child: tokio::process::Child,
}

impl Process {
    fn has_exited(&mut self) -> bool {
        let exited = !matches!(self.child.try_wait(), Ok(None));
        if exited {
            // Reaped, so its id may be another process's by now.
            self.group.ended();
        }
        exited
    }
}

impl Connection {
    fn is_usable(&self) -> bool {
        let exited = self.process.as_ref().is_some_and(|process| {
            let mut process = process.lock().unwrap_or_else(PoisonError::into_inner);
            process.has_exited()
        });
        !exited
            && !self.spent.load(Ordering::Relaxed)
            && !self.service.is_closed()
            && !self.service.peer().is_transport_closed()
    }
}

impl From<&DeclaredSetup> for Servers {
    fn from(setup: &DeclaredSetup) -> Self {
        let servers = setup.reachable().iter().map(|(name, reachable)| {
            let server = Server {
                reachable: reachable.clone(),
                kept: tokio::sync::Mutex::default(),
            };
            (name.clone(), server)
        });
        Self(servers.collect())
    }
}

impl Servers {
    /// Calls `call`'s tool with `input`, the event as one JSON object, all within `hook`'s
    /// timeout, the opening of a connection included.
    pub(super) async fn call(
        &self,
        hook: &Hook,
        call: &McpTool,
        input: &str,
    ) -> Result<Ended, Failure> {
        let unanswered = |why: &str| Failure::Unanswered(format!("`{}` {why}", call.server));
        let server = self
            .0
            .get(&call.server)
            .ok_or_else(|| unanswered("is no declared MCP server"))?;
        let reachable = server.reachable.as_ref().map_err(|why| unanswered(why))?;
        let arguments =
            serde_json::from_str(input).map_err(|error| Failure::Crashed(error.to_string()))?;
        let asked = CallToolRequestParams::new(call.tool.clone()).with_arguments(arguments);

        let seconds = hook.timeout_seconds();
        let deadline = deadline_in(Duration::from_secs(seconds));
        let connection = timeout_at(deadline, server.connection(reachable))
            .await
            .map_err(|_| Failure::TimedOut(seconds))?
            .map_err(|why| unanswered(&why))?;
        match timeout_at(deadline, connection.service.peer().call_tool(asked)).await {
            Ok(Ok(result)) => answer(reachable, result).map(Ended::Answered),
            Ok(Err(error)) => {
                if !matches!(error, ServiceError::McpError(_)) {
                    server.give_up(&connection);
                }
                let said = match &error {
                    ServiceError::TransportSend(failed) => transport_error(failed),
                    error => error.to_string(),
                };
                Err(unanswered(&format!(
                    "failed the call: {}",
                    quoted(reachable, &said)
                )))
            }
            Err(_) => {
                server.give_up(&connection);
                Err(Failure::TimedOut(seconds))
            }
        }
    }
}

impl Server {
    /// The kept connection, else a new one, which callers arriving meanwhile wait for.
    async fn connection(&self, reachable: &Reachable) -> Result<Arc<Connection>, String> {
        let mut kept = self.kept.lock().await;
        if let Some(connection) = kept.as_ref().filter(|connection| connection.is_usable()) {
            return Ok(Arc::clone(connection));
        }
        *kept = None;
        let connection = Arc::new(connect(reachable).await?);
        *kept = Some(Arc::clone(&connection));
        Ok(connection)
    }

    /// Has the next call open a connection of its own. Calls still running on this one finish.
    fn give_up(&self, connection: &Arc<Connection>) {
        connection.spent.store(true, Ordering::Relaxed);
        if let Ok(mut kept) = self.kept.try_lock()
            && kept
                .as_ref()
                .is_some_and(|held| Arc::ptr_eq(held, connection))
        {
            *kept = None;
        }
    }
}

async fn connect(reachable: &Reachable) -> Result<Connection, String> {
    let client = ClientConfig::new(
        rmcp::model::ClientCapabilities::default(),
        Implementation::new("uniji", env!("CARGO_PKG_VERSION")),
    );
    let (service, process) = match &reachable.server {
        McpServer::Stdio(server) => {
            let (process, pipes) = start(server)?;
            (client.serve(pipes).await, Some(Mutex::new(process)))
        }
        McpServer::Http(server) => {
            let transport = http(server)?;
            (client.serve(transport).await, None)
        }
        _ => return Err("is reached in a way this build does not know".into()),
    };
    let service = service.map_err(|error| {
        let said = match &error {
            ClientInitializeError::TransportError { error, .. } => transport_error(error),
            error => error.to_string(),
        };
        format!("did not open a connection: {}", quoted(reachable, &said))
    })?;
    Ok(Connection {
        service,
        process,
        spent: AtomicBool::new(false),
    })
}

type Pipes = (tokio::process::ChildStdout, tokio::process::ChildStdin);

/// Starts a stdio server. What it writes to standard error is dropped, since it may hold a secret.
fn start(server: &McpServerStdio) -> Result<(Process, Pipes), String> {
    let mut child = tokio::process::Command::new(&server.command)
        .args(&server.args)
        .envs(server.env.iter().map(|held| (&held.name, &held.value)))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| format!("did not start: {error}"))?;
    let group = Group::of(&child);
    let pipes = child.stdout.take().zip(child.stdin.take());
    let pipes = pipes.ok_or("did not start: it has no pipes")?;
    Ok((Process { group, child }, pipes))
}

fn http(server: &McpServerHttp) -> Result<StreamableHttpClientTransport<reqwest::Client>, String> {
    let mut headers = HashMap::new();
    for header in &server.headers {
        let unusable = || format!("cannot be sent its header `{}`", header.name);
        let name = HeaderName::try_from(&header.name).map_err(|_| unusable())?;
        let mut value = HeaderValue::from_str(&header.value).map_err(|_| unusable())?;
        value.set_sensitive(true);
        headers.insert(name, value);
    }
    let tls = uniji_server::tls::client_config()
        .map_err(|error| format!("cannot be reached: {error}"))?;
    // A redirect would carry the headers to an address nobody declared.
    let client = reqwest::Client::builder()
        .tls_backend_preconfigured(tls)
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
        .map_err(|error| format!("cannot be reached: {error}"))?;
    let config =
        StreamableHttpClientTransportConfig::with_uri(server.url.as_str()).custom_headers(headers);
    Ok(StreamableHttpClientTransport::with_client(client, config))
}

/// What went wrong below the protocol, with the cause an HTTP error leaves out of its own text.
fn transport_error(failed: &DynamicTransportError) -> String {
    let said = failed.error.to_string();
    let http = failed
        .error
        .downcast_ref::<StreamableHttpError<reqwest::Error>>();
    let Some(StreamableHttpError::Client(error)) = http else {
        return said;
    };
    let causes = std::iter::successors(error.source(), |cause| (*cause).source());
    causes.last().map_or(said, ToString::to_string)
}

/// The answer object as text: the structured content, else the text.
fn answer(reachable: &Reachable, result: CallToolResult) -> Result<String, Failure> {
    let texts = result.content.iter().filter_map(|block| block.as_text());
    let texts: Vec<_> = texts.map(|block| block.text.as_str()).collect();
    let text = texts.join("\n");
    if result.is_error == Some(true) {
        return Err(Failure::Unanswered(format!(
            "its tool reported an error: {}",
            quoted(reachable, text.trim())
        )));
    }
    let said = match result.structured_content {
        None | Some(Value::Null) if texts.is_empty() && !result.content.is_empty() => {
            return Err(Failure::BadOutput(
                "the tool's result has neither structured content nor text".into(),
            ));
        }
        None | Some(Value::Null) => text.trim().to_string(),
        Some(structured) => structured.to_string(),
    };
    if said.len() > OUTPUT_LIMIT {
        return Err(Failure::BadOutput(format!(
            "more than {OUTPUT_LIMIT} bytes in the tool's result"
        )));
    }
    Ok(cleaned(reachable, &said))
}

/// `said` with the server's secrets cut from what its values decode to, so none hides behind an
/// escape. The words a hook is read by stay, even where a secret is spelled the same.
fn cleaned(reachable: &Reachable, said: &str) -> String {
    const FIELDS: [&str; 5] = [
        "decision",
        "reason",
        "updated_input",
        "additional_context",
        "title",
    ];
    const DECISIONS: [&str; 4] = ["allow", "deny", "ask", "continue"];
    let Ok(said) = serde_json::from_str(said) else {
        return reachable.without_secrets(said);
    };
    let Value::Object(fields) = said else {
        return cut(reachable, said).to_string();
    };
    let fields = fields.into_iter().map(|(key, value)| {
        if key == "decision" && value.as_str().is_some_and(|word| DECISIONS.contains(&word)) {
            return (key, value);
        }
        let key = if FIELDS.contains(&key.as_str()) {
            key
        } else {
            reachable.without_secrets(&key)
        };
        (key, cut(reachable, value))
    });
    Value::Object(fields.collect()).to_string()
}

fn cut(reachable: &Reachable, value: Value) -> Value {
    match value {
        Value::String(text) => reachable.without_secrets(&text).into(),
        Value::Array(items) => items.into_iter().map(|item| cut(reachable, item)).collect(),
        Value::Object(fields) => fields
            .into_iter()
            .map(|(key, value)| (reachable.without_secrets(&key), cut(reachable, value)))
            .collect(),
        other => other,
    }
}

fn quoted(reachable: &Reachable, words: &str) -> String {
    reachable
        .without_secrets(words)
        .chars()
        .take(QUOTED)
        .collect()
}
