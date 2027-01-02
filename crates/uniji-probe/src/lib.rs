//! A live scenario a translator must pass against a real upstream release.
//!
//! A run stops at the first case that fails, and one that never ran has no reading:
//!
//! ```
//! use uniji_probe::{Expect, Wire, run};
//!
//! struct Closed;
//!
//! impl Wire for Closed {
//!     async fn send(&mut self, _frame: String) -> anyhow::Result<()> {
//!         Ok(())
//!     }
//!     async fn next(&mut self) -> Option<String> {
//!         None
//!     }
//! }
//!
//! let expect = Expect {
//!     version: "1.0.0".into(),
//!     adapter: None,
//!     cwd: None,
//!     unreplayed: Vec::new(),
//!     session: None,
//! };
//! let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
//! let readings = runtime.block_on(run(async || Ok(Closed), &expect));
//! assert_eq!(readings.len(), 1);
//! assert!(!readings[0].ok);
//! # Ok::<(), std::io::Error>(())
//! ```

use uniji_protocol::initialize::InitializeRequestExt;
pub mod config;
pub mod daemon;
pub mod scenarios;
#[allow(
    clippy::missing_panics_doc,
    clippy::expect_used,
    reason = "a probe reports what it lacks by failing its test"
)]
pub mod staged;

use std::future::Future;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Serialize;
use serde_json::{Value, json};
use uniji_protocol::initialize::{
    AgentCapabilities, AgentCapabilitiesExt, Implementation, InitializeRequest,
};
use uniji_server::pipe::{Delivery, Pipe};

/// The cases every run must read, in the order they run.
pub const CASES: [&str; 6] = [
    "initialize",
    "list",
    "create",
    "prompt",
    "permission",
    "reopen",
];

/// The cases a backend whose agents cannot run a turn unattended must read.
pub const REACH_CASES: [&str; 2] = ["initialize", "list"];

const DEADLINE: Duration = Duration::from_secs(10);

/// One connection to a translator, carrying Uniji protocol JSON-RPC as text frames.
pub trait Wire {
    /// Sends one frame.
    fn send(&mut self, frame: String) -> impl Future<Output = anyhow::Result<()>>;
    /// The next frame, or `None` once the connection has closed.
    fn next(&mut self) -> impl Future<Output = Option<String>>;
}

impl Wire for Pipe {
    fn send(&mut self, frame: String) -> impl Future<Output = anyhow::Result<()>> {
        std::future::ready(Self::send(self, frame).map_err(|_| anyhow::anyhow!("the pipe closed")))
    }

    async fn next(&mut self) -> Option<String> {
        match Self::next(self).await {
            Delivery::Frame(frame) => Some(frame),
            Delivery::Closed(_) => None,
        }
    }
}

/// What a run is held to.
#[derive(Debug)]
pub struct Expect {
    /// The staged release, as `initialize` reports the upstream's version.
    pub version: String,
    /// The agent `initialize` must advertise, if it must advertise one.
    pub adapter: Option<String>,
    /// Required by a translator that does not share its upstream's host.
    pub cwd: Option<PathBuf>,
    /// Entry kinds the backend streams but does not keep in a session's history.
    pub unreplayed: Vec<String>,
    /// A session the backend already holds, for a translator that cannot create one.
    pub session: Option<String>,
}

/// What one case read.
#[derive(Debug, Clone, Serialize)]
pub struct Reading {
    /// The case's name, one of [`CASES`] or a backend's own.
    pub case: &'static str,
    /// Whether it passed.
    pub ok: bool,
    /// What it saw, or why it failed.
    pub detail: String,
}

/// Runs the cases in order and stops at the first that fails, so a case that
/// never ran has no reading. `open` is called once per connection the
/// scenario needs.
pub async fn run<W: Wire>(
    mut open: impl AsyncFnMut() -> anyhow::Result<W>,
    expect: &Expect,
) -> Vec<Reading> {
    let mut readings = Vec::new();
    let _ = scenario(&mut open, expect, &mut readings).await;
    readings
}

/// Runs [`REACH_CASES`] alone, stopping at the first that fails.
pub async fn reach<W: Wire>(
    mut open: impl AsyncFnMut() -> anyhow::Result<W>,
    expect: &Expect,
) -> Vec<Reading> {
    let mut readings = Vec::new();
    let _ = reached(&mut open, expect, &mut readings).await;
    readings
}

/// Reads the `cancel` case: on a session of its own, a `session/cancel` sent while a permission
/// waits withdraws it and ends the turn as cancelled.
pub async fn cancel<W: Wire>(
    mut open: impl AsyncFnMut() -> anyhow::Result<W>,
    expect: &Expect,
) -> Reading {
    let outcome = async {
        let mut client = Client::new(open().await.map_err(|error| format!("{error:#}"))?);
        client.initialize(expect).await?;
        let session_id = client.create(expect).await?;
        client.cancel(&session_id).await
    };
    let outcome = outcome.await;
    Reading {
        case: "cancel",
        ok: outcome.is_ok(),
        detail: outcome.unwrap_or_else(|error| error),
    }
}

/// Bounds a step outside the scenario, such as reaching the daemon.
///
/// # Errors
///
/// The step failed, or did not finish within `limit`.
pub async fn within<T, E: std::fmt::Display>(
    limit: Duration,
    what: &str,
    step: impl Future<Output = Result<T, E>>,
) -> Result<T, String> {
    match tokio::time::timeout(limit, Box::pin(step)).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(format!("{what}: {error:#}")),
        Err(_) => Err(format!("{what} did not finish in {}s", limit.as_secs())),
    }
}

/// Writes one JSON object per reading, a line each.
///
/// # Errors
///
/// The file cannot be written.
pub fn write_jsonl(path: &Path, readings: &[Reading]) -> std::io::Result<()> {
    let mut file = std::fs::File::create(path)?;
    for reading in readings {
        let line = serde_json::to_string(reading).map_err(std::io::Error::other)?;
        writeln!(file, "{line}")?;
    }
    Ok(())
}

struct Failed;

fn record(
    readings: &mut Vec<Reading>,
    case: &'static str,
    outcome: Result<String, String>,
) -> Result<(), Failed> {
    let ok = outcome.is_ok();
    let detail = outcome.unwrap_or_else(|error| error);
    readings.push(Reading { case, ok, detail });
    if ok { Ok(()) } else { Err(Failed) }
}

async fn reached<W: Wire>(
    open: &mut impl AsyncFnMut() -> anyhow::Result<W>,
    expect: &Expect,
    readings: &mut Vec<Reading>,
) -> Result<Client<W>, Failed> {
    let mut client = match open().await {
        Ok(wire) => Client::new(wire),
        Err(error) => {
            record(readings, "initialize", Err(format!("{error:#}")))?;
            return Err(Failed);
        }
    };
    record(readings, "initialize", client.initialize(expect).await)?;
    record(
        readings,
        "list",
        client
            .list()
            .await
            .map(|ids| format!("{} sessions", ids.len())),
    )?;
    Ok(client)
}

async fn scenario<W: Wire>(
    open: &mut impl AsyncFnMut() -> anyhow::Result<W>,
    expect: &Expect,
    readings: &mut Vec<Reading>,
) -> Result<(), Failed> {
    let mut client = reached(open, expect, readings).await?;
    let session_id = client.create(expect).await;
    let session_id = match session_id {
        Ok(id) => {
            record(readings, "create", Ok(id.clone()))?;
            id
        }
        Err(error) => return record(readings, "create", Err(error)),
    };
    let turn = match client.prompt(&session_id).await {
        Ok(turn) => turn,
        Err(error) => return record(readings, "prompt", Err(error)),
    };
    record(readings, "prompt", turn.check())?;
    record(readings, "permission", turn.permission.clone())?;
    let reopened = match open().await {
        Ok(wire) => {
            Client::new(wire)
                .reopen(expect, &session_id, &turn.kinds)
                .await
        }
        Err(error) => Err(format!("{error:#}")),
    };
    record(readings, "reopen", reopened)
}

struct Turn {
    /// Each streamed entry's kind, in arrival order.
    kinds: Vec<String>,
    agent_text: usize,
    tool_calls: usize,
    permission: Result<String, String>,
}

impl Turn {
    fn check(&self) -> Result<String, String> {
        let summary = format!(
            "{} entries, {} agent messages, {} tool calls",
            self.kinds.len(),
            self.agent_text,
            self.tool_calls
        );
        if self.agent_text > 0 && self.tool_calls > 0 {
            Ok(summary)
        } else {
            Err(format!(
                "expected agent text and a tool call; got {summary}"
            ))
        }
    }
}

struct Client<W> {
    wire: W,
    next_id: i64,
}

impl<W: Wire> Client<W> {
    fn new(wire: W) -> Self {
        Self { wire, next_id: 0 }
    }

    async fn send(&mut self, method: &str, params: Value) -> Result<i64, String> {
        self.next_id += 1;
        let id = self.next_id;
        let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        self.wire
            .send(request.to_string())
            .await
            .map_err(|error| format!("sending {method}: {error:#}"))?;
        Ok(id)
    }

    async fn notify(&mut self, method: &str, params: Value) -> Result<(), String> {
        let notification = json!({"jsonrpc": "2.0", "method": method, "params": params});
        self.wire
            .send(notification.to_string())
            .await
            .map_err(|error| format!("sending {method}: {error:#}"))
    }

    async fn frame(
        &mut self,
        method: &str,
        deadline: tokio::time::Instant,
    ) -> Result<Value, String> {
        let frame = tokio::time::timeout_at(deadline, self.wire.next())
            .await
            .map_err(|_| format!("no answer to {method} in {}s", DEADLINE.as_secs()))?
            .ok_or_else(|| format!("the connection closed before {method} was answered"))?;
        serde_json::from_str(&frame).map_err(|error| format!("unreadable frame: {error}"))
    }

    async fn call(&mut self, method: &str, params: Value) -> Result<Value, String> {
        let id = self.send(method, params).await?;
        let deadline = tokio::time::Instant::now() + DEADLINE;
        loop {
            let frame = self.frame(method, deadline).await?;
            if frame["id"] == json!(id) {
                return answer(method, frame);
            }
        }
    }

    async fn initialize(&mut self, expect: &Expect) -> Result<String, String> {
        let params = InitializeRequest::uniji_client(Implementation::new(
            "uniji-probe",
            env!("CARGO_PKG_VERSION"),
        ));
        let params = serde_json::to_value(params).map_err(|error| error.to_string())?;
        let result = self.call("initialize", params).await?;
        let capabilities: AgentCapabilities =
            serde_json::from_value(result["capabilities"].clone()).unwrap_or_default();
        let reported = capabilities
            .upstream()
            .and_then(|upstream| upstream.version);
        if reported.as_deref() != Some(expect.version.as_str()) {
            return Err(format!(
                "upstream reports version {}, expected {}",
                reported.as_deref().unwrap_or("none"),
                expect.version
            ));
        }
        let Some(expected) = &expect.adapter else {
            return Ok(format!("upstream {}", expect.version));
        };
        let adapters = capabilities.adapters();
        match adapters.iter().find(|adapter| &adapter.name == expected) {
            Some(adapter) if adapter.available => Ok(format!("upstream {}", expect.version)),
            Some(adapter) => Err(format!(
                "adapter {expected} is unavailable: {}",
                adapter.remedy.as_deref().unwrap_or("no remedy given")
            )),
            None => Err(format!(
                "adapter {expected} not advertised; got [{}]",
                adapters
                    .iter()
                    .map(|adapter| adapter.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )),
        }
    }

    async fn list(&mut self) -> Result<Vec<String>, String> {
        let result = self.call("session/list", json!({})).await?;
        let sessions = result["sessions"]
            .as_array()
            .ok_or("session/list answered no sessions array")?;
        Ok(sessions
            .iter()
            .filter_map(|row| row["sessionId"].as_str().map(str::to_owned))
            .collect())
    }

    async fn create(&mut self, expect: &Expect) -> Result<String, String> {
        let id = match &expect.session {
            Some(held) => held.clone(),
            None => self.new_session(expect).await?,
        };
        let listed = self.list().await?;
        if !listed.contains(&id) {
            return Err(format!("session/list does not hold session {id}"));
        }
        // A session takes a prompt only on the connection that created or resumed it.
        if expect.session.is_some() {
            self.call("session/resume", json!({"sessionId": id}))
                .await?;
        }
        // A session's transcript streams only to a client that has opened it.
        self.call("_sh.uniji/session/open", json!({"sessionId": id}))
            .await?;
        Ok(id)
    }

    async fn new_session(&mut self, expect: &Expect) -> Result<String, String> {
        let mut params = json!({});
        if let Some(adapter) = &expect.adapter {
            params["_meta"] = json!({"sh.uniji/sessionNew": {"agent": adapter}});
        }
        if let Some(cwd) = &expect.cwd {
            params["cwd"] = json!(cwd);
        }
        let result = self.call("session/new", params).await?;
        result["sessionId"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| "session/new answered no sessionId".into())
    }

    async fn prompt(&mut self, session_id: &str) -> Result<Turn, String> {
        let params =
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "hello"}]});
        let prompt_id = self.send("session/prompt", params).await?;
        let deadline = tokio::time::Instant::now() + DEADLINE;
        let mut turn = Turn {
            kinds: Vec::new(),
            agent_text: 0,
            tool_calls: 0,
            permission: Err("no _sh.uniji/permission/requested arrived during the turn".into()),
        };
        let mut respond_id = None;
        let mut prompt_answered = false;
        let mut turn_ended = false;
        // The prompt's reply acknowledges it; the turn ends at its `_sh.uniji/turn_end` entry.
        while !(prompt_answered && turn_ended) || respond_id.is_some() {
            let frame = self.frame("session/prompt", deadline).await?;
            if frame["id"] == json!(prompt_id) {
                answer("session/prompt", frame)?;
                prompt_answered = true;
            } else if respond_id.is_some_and(|id| frame["id"] == json!(id)) {
                respond_id = None;
                turn.permission =
                    answer("_sh.uniji/permission/respond", frame).map(|_| "answered".into());
            } else if frame["method"] == "_sh.uniji/permission/requested" {
                let params = &frame["params"];
                let option = allowing_option(&params["options"])
                    .ok_or("_sh.uniji/permission/requested offered no option")?;
                let response = json!({
                    "permissionId": params["permissionId"],
                    "outcome": {"outcome": "selected", "optionId": option},
                });
                respond_id = Some(self.send("_sh.uniji/permission/respond", response).await?);
                turn.permission = Err("_sh.uniji/permission/respond was never answered".into());
            } else if let Some(entry) = whole_entry(&frame) {
                let entry = &entry;
                turn.kinds.push(kind(entry));
                match entry["body"]["sessionUpdate"].as_str() {
                    Some("agent_message") => turn.agent_text += 1,
                    Some("tool_call_update") => turn.tool_calls += 1,
                    Some("_sh.uniji/turn_end") => turn_ended = true,
                    _ => {}
                }
            }
        }
        Ok(turn)
    }

    async fn cancel(&mut self, session_id: &str) -> Result<String, String> {
        let params =
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": "hello"}]});
        let prompt_id = self.send("session/prompt", params).await?;
        let mut deadline = tokio::time::Instant::now() + DEADLINE;
        let mut asked: Option<Value> = None;
        let mut withdrawn = false;
        let mut stop_reason: Option<Value> = None;
        while !withdrawn || stop_reason.is_none() {
            let awaited = if asked.is_some() {
                "session/cancel"
            } else {
                "session/prompt"
            };
            let frame = self.frame(awaited, deadline).await.map_err(|error| {
                format!(
                    "{error}; permission asked: {}, withdrawn: {withdrawn}, turn ended: {}",
                    asked.is_some(),
                    stop_reason.is_some()
                )
            })?;
            let params = &frame["params"];
            if frame["id"] == json!(prompt_id) {
                answer("session/prompt", frame)?;
            } else if frame["method"] == "_sh.uniji/permission/requested" && asked.is_none() {
                asked = Some(params["permissionId"].clone());
                self.notify("session/cancel", json!({"sessionId": session_id}))
                    .await?;
                deadline = tokio::time::Instant::now() + DEADLINE;
            } else if frame["method"] == "_sh.uniji/permission/resolved"
                && asked.as_ref() == Some(&params["permissionId"])
            {
                if params["outcome"]["outcome"] != "cancelled" {
                    return Err(format!("the permission resolved as {}", params["outcome"]));
                }
                withdrawn = true;
            } else if let Some(entry) = whole_entry(&frame)
                && entry["body"]["sessionUpdate"] == "_sh.uniji/turn_end"
            {
                if asked.is_none() {
                    return Err("the turn ended before a permission was asked".into());
                }
                stop_reason = Some(entry["body"]["stopReason"].clone());
            }
        }
        match stop_reason {
            Some(reason) if reason == "cancelled" => {
                Ok("the permission was withdrawn and the turn ended cancelled".into())
            }
            reason => Err(format!(
                "the turn ended with {}, not cancelled",
                reason.unwrap_or_default()
            )),
        }
    }

    async fn reopen(
        mut self,
        expect: &Expect,
        session_id: &str,
        streamed: &[String],
    ) -> Result<String, String> {
        self.initialize(expect).await?;
        let result = self
            .call("_sh.uniji/session/open", json!({"sessionId": session_id}))
            .await?;
        let history: Vec<String> = result["transcript"]
            .as_array()
            .ok_or("session/open answered no transcript")?
            .iter()
            .map(kind)
            .collect();
        let replayed: Vec<&String> = streamed
            .iter()
            .filter(|kind| !expect.unreplayed.contains(kind))
            .collect();
        let tail = history.len().saturating_sub(replayed.len());
        if history[tail..].iter().eq(replayed.iter().copied()) {
            Ok(format!("{} entries in history", history.len()))
        } else {
            Err(format!(
                "history ends {:?}, but the turn streamed {replayed:?}",
                &history[tail..]
            ))
        }
    }
}

/// Entry ids are not compared: a fresh connection numbers a replayed history anew.
/// A `session/update` carrying a whole entry, as `{id, body}`.
fn whole_entry(frame: &Value) -> Option<Value> {
    let params = &frame["params"];
    let entry = &params["_meta"]["sh.uniji/entry"];
    (frame["method"] == "session/update" && entry["op"] == "add")
        .then(|| json!({"id": entry["id"], "body": params["update"]}))
}

fn kind(entry: &Value) -> String {
    entry["body"]["sessionUpdate"]
        .as_str()
        .unwrap_or("none")
        .to_owned()
}

fn answer(method: &str, mut frame: Value) -> Result<Value, String> {
    if let Some(error) = frame.get("error") {
        return Err(format!("{method} answered an error: {error}"));
    }
    Ok(frame.get_mut("result").map(Value::take).unwrap_or_default())
}

fn allowing_option(options: &Value) -> Option<Value> {
    let options = options.as_array()?;
    options
        .iter()
        .find(|option| matches!(option["kind"].as_str(), Some("allow_once" | "allow_always")))
        .or_else(|| options.first())
        .map(|option| option["optionId"].clone())
}
