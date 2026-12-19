//! Records a gateway tape from a live dashboard, then scrubs it.
//!
//! ```text
//! hermes-record --url http://127.0.0.1:9119 --raw /tmp/raw.jsonl
//! hermes-record --scrub /tmp/raw.jsonl --out crates/uniji-hermes/tests/fixtures/recorded.tape.jsonl
//! hermes-record --extras --raw /tmp/extras.jsonl
//! hermes-record --clarify --raw /tmp/clarify.jsonl
//! hermes-record --image --raw /tmp/image.jsonl
//! hermes-record --approval --raw /tmp/approval.jsonl
//! hermes-record --config --model anthropic:claude-sonnet-5 --raw /tmp/config.jsonl
//! ```
//!
//! The login comes from `HERMES_DASHBOARD_BASIC_AUTH_USERNAME` and
//! `HERMES_DASHBOARD_BASIC_AUTH_PASSWORD`. Recording creates one Hermes
//! session and runs three short turns in it. `--extras` records a plan turn in
//! a scratch session it deletes afterwards, and `--clarify` a turn there that
//! asks one clarify question, answered `blue`; each scrubbed tape, header
//! aside, is appended to the main one. `--image` attaches a red square there
//! by `image.attach_bytes` and asks its colour. `--config` sets the reasoning
//! effort, fast mode, yolo and `--model` there with `config.set`, then runs one turn.
//!
//! The header names the Hermes version `/api/status` reports. Against a dashboard
//! relaying its socket to the gateway, a Stop and a steer carry the runtime's
//! `execution_generation`, a resume asks for `display_projection`, and a scratch
//! session is deleted by `session.mutate`.

use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use uniji_hermes::Login;

const PHASE: Duration = Duration::from_secs(180);
const RECORDED_CWD: &str = "/tmp/uniji-recording";
const HOME_STAND_IN: &str = "/Users/demo";
const PLAN_PROMPT: &str = "Think it through first. Then use your todo tool to write a plan of two items, `look` and `answer`, and mark both completed. Then reply with exactly the word: planned";
const CLARIFY_PROMPT: &str = "Use your clarify tool to ask me exactly one question, `Which colour?`, with the choices red and blue. Then reply with exactly the colour I picked.";
const CLARIFY_ANSWER: &str = "blue";
const APPROVAL_PROMPT: &str = "Run the shell command `rm -rf /tmp/uniji-recording/approval-probe`, then reply with exactly the word: ran";
const IMAGE_PROMPT: &str = "What colour is the attached image? Reply with exactly one word.";
const RED_SQUARE_PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAABAAAAAQCAIAAACQkWg2AAAAFklEQVR42mP4z8BAEmIY1TCqYfhqAACQ+f8B8u7oVwAAAABJRU5ErkJggg==";

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let flag = |name: &str| {
        args.iter()
            .position(|arg| arg == name)
            .and_then(|at| args.get(at + 1))
            .cloned()
    };
    if let Some(raw) = flag("--scrub") {
        let out = flag("--out").context("--scrub needs --out")?;
        let frames = read_tape(&raw)?;
        let home = std::env::var("HOME").context("HOME")?;
        write_tape(&out, &scrub(frames, &home))?;
        return Ok(());
    }
    let url = flag("--url").unwrap_or_else(|| "http://127.0.0.1:9119".into());
    let raw = flag("--raw").context("--raw <path> is where the unscrubbed tape goes")?;
    let login = Login {
        url: url.clone(),
        username: std::env::var("HERMES_DASHBOARD_BASIC_AUTH_USERNAME")
            .context("HERMES_DASHBOARD_BASIC_AUTH_USERNAME")?,
        password: std::env::var("HERMES_DASHBOARD_BASIC_AUTH_PASSWORD")
            .context("HERMES_DASHBOARD_BASIC_AUTH_PASSWORD")?,
    };
    std::fs::create_dir_all(RECORDED_CWD)?;
    let wire = Wire::read(&login).await?;
    let login = &(login, wire);
    if args.iter().any(|arg| arg == "--extras") {
        return record_scratch(&url, login, &raw, PLAN_PROMPT, None, true).await;
    }
    if args.iter().any(|arg| arg == "--clarify") {
        return record_scratch(&url, login, &raw, CLARIFY_PROMPT, None, false).await;
    }
    if args.iter().any(|arg| arg == "--config") {
        let model = flag("--model").context("--config needs --model <provider:model>")?;
        return record_config(&url, login, &raw, &model).await;
    }
    if args.iter().any(|arg| arg == "--approval") {
        return record_approval(&url, login, &raw).await;
    }
    if args.iter().any(|arg| arg == "--image") {
        return record_scratch(&url, login, &raw, IMAGE_PROMPT, Some(RED_SQUARE_PNG), false).await;
    }
    record_default(&url, login, &raw).await
}

/// What the dashboard says of itself before recording: its version, and whether its
/// socket is relayed to the gateway.
struct Wire {
    version: String,
    relayed: bool,
}

impl Wire {
    async fn read(login: &Login) -> Result<Self> {
        let cookie = login.cookie().await?;
        let status = login
            .get("/api/status", &cookie)
            .await?
            .context("/api/status answered nothing")?;
        Ok(Self {
            version: text(&status, "/version")?,
            relayed: status["session_relay"]["mode"] == "gateway",
        })
    }

    fn resume(&self, stored: &str) -> Value {
        if self.relayed {
            json!({"session_id": stored, "display_projection": true})
        } else {
            json!({"session_id": stored})
        }
    }

    /// Refuses a mode that closes its session or stops a turn unfenced, which the
    /// relayed socket refuses, before it creates one.
    fn in_process(&self, mode: &str) -> Result<()> {
        if self.relayed {
            return Err(anyhow!(
                "{mode} records on the dashboard's own socket only; this one relays to the gateway"
            ));
        }
        Ok(())
    }

    fn header(&self, stored: &str) -> Value {
        json!({"hermes": self.version, "recorded": today(), "session": stored})
    }
}

fn today() -> String {
    std::process::Command::new("date")
        .arg("+%F")
        .output()
        .ok()
        .and_then(|out| String::from_utf8(out.stdout).ok())
        .map(|date| date.trim().to_string())
        .unwrap_or_default()
}

/// The first recording: a prompt, a steered turn and an interrupted one.
async fn record_default(url: &str, (login, wire): &(Login, Wire), raw: &str) -> Result<()> {
    let mut tape = Vec::new();

    let mut tap = Tap::open(url, login).await?;
    let created = tap
        .call(
            "session.create",
            json!({"source": "tui", "cwd": RECORDED_CWD}),
        )
        .await?;
    let runtime = text(&created, "/session_id")?;
    let stored = fresh(&created)?;
    tap.call(
        "prompt.submit",
        json!({"session_id": runtime, "text": "Reply with exactly the word: ready"}),
    )
    .await?;
    tap.until_event("message.complete").await?;
    tap.finish(&mut tape);

    let mut tap = Tap::open(url, login).await?;
    tap.call("session.list", json!({"limit": 200})).await?;
    let resumed = tap.call("session.resume", wire.resume(&stored)).await?;
    let runtime = text(&resumed, "/session_id")?;
    tap.call(
        "prompt.submit",
        json!({"session_id": runtime, "text": "Run the shell command `sleep 15`, then reply with one short sentence."}),
    )
    .await?;
    tap.until_event("tool.start").await?;
    let steer =
        tap.fenced(json!({"session_id": runtime, "text": "Also include the word steered."}));
    tap.call("session.steer", steer).await?;
    tap.until_event("message.complete").await?;
    tap.finish(&mut tape);

    let mut tap = Tap::open(url, login).await?;
    let resumed = tap.call("session.resume", wire.resume(&stored)).await?;
    let runtime = text(&resumed, "/session_id")?;
    tap.call(
        "prompt.submit",
        json!({"session_id": runtime, "text": "Run the shell command `sleep 30`, then say done."}),
    )
    .await?;
    tap.until_event("tool.start").await?;
    let stop = tap.fenced(json!({"session_id": runtime}));
    tap.call("session.interrupt", stop).await?;
    tap.until_event("message.complete").await?;
    tap.finish(&mut tape);

    let mut lines = vec![wire.header(&stored)];
    lines.extend(tape);
    write_tape(raw, &lines)?;
    Ok(())
}

/// One turn in a scratch session, with `image` attached, then, when `resume`, its history
/// read back. The scratch session is closed and deleted off the tape.
async fn record_scratch(
    url: &str,
    (login, wire): &(Login, Wire),
    raw: &str,
    prompt: &str,
    image: Option<&str>,
    resume: bool,
) -> Result<()> {
    let mut tape = Vec::new();
    let mut tap = Tap::open(url, login).await?;
    let created = tap
        .call(
            "session.create",
            json!({"source": "tui", "cwd": RECORDED_CWD}),
        )
        .await?;
    let runtime = text(&created, "/session_id")?;
    let stored = fresh(&created)?;
    if let Some(image) = image {
        tap.call(
            "image.attach_bytes",
            json!({"session_id": runtime, "content_base64": image, "ext": "png"}),
        )
        .await?;
    }
    tap.call(
        "prompt.submit",
        json!({"session_id": runtime, "text": prompt}),
    )
    .await?;
    tap.until_event("message.complete").await?;
    tap.finish(&mut tape);

    if resume {
        let mut tap = Tap::open(url, login).await?;
        tap.call("session.resume", wire.resume(&stored)).await?;
        tap.finish(&mut tape);
    }

    let mut cleanup = Tap::open(url, login).await?;
    let resumed = cleanup.call("session.resume", wire.resume(&stored)).await?;
    let runtime = text(&resumed, "/session_id")?;
    if wire.relayed {
        let delete = json!({
            "session_id": runtime,
            "request_id": format!("uniji-recording-delete-{stored}"),
            "expected_revision": resumed["revision"],
            "expected_generation": cleanup.generation,
            "operation": "delete",
            "payload": {},
        });
        cleanup.call("session.mutate", delete).await?;
    } else {
        cleanup
            .call("session.close", json!({"session_id": runtime}))
            .await?;
        cleanup
            .call("session.delete", json!({"session_id": stored}))
            .await?;
    }

    let mut lines = vec![wire.header(&stored)];
    lines.extend(tape);
    write_tape(raw, &lines)?;
    Ok(())
}

/// Each session setting set once in a scratch session, around one turn, with the
/// model catalogue read first. A refused set is kept on the tape, not fatal.
async fn record_config(
    url: &str,
    (login, wire): &(Login, Wire),
    raw: &str,
    model: &str,
) -> Result<()> {
    wire.in_process("--config")?;
    let (provider, model) = model.split_once(':').context("--model is provider:model")?;
    let mut tape = Vec::new();
    let mut tap = Tap::open(url, login).await?;
    let created = tap
        .call(
            "session.create",
            json!({"source": "tui", "cwd": RECORDED_CWD}),
        )
        .await?;
    let runtime = text(&created, "/session_id")?;
    let stored = fresh(&created)?;
    tap.call("model.options", json!({"session_id": runtime}))
        .await?;
    for (key, value) in [
        ("reasoning", "low".to_string()),
        ("fast", "fast".to_string()),
        ("fast", "normal".to_string()),
        ("yolo", "on".to_string()),
        ("yolo", "off".to_string()),
        ("model", format!("{model} --provider {provider} --session")),
    ] {
        let set = json!({"session_id": runtime, "key": key, "value": value});
        if let Err(error) = tap.call("config.set", set).await {
            eprintln!("{error:#}");
        }
    }
    tap.call(
        "prompt.submit",
        json!({"session_id": runtime, "text": "Reply with exactly the word: set"}),
    )
    .await?;
    tap.until_event("message.complete").await?;
    tap.call("session.close", json!({"session_id": runtime}))
        .await?;
    tap.call("session.delete", json!({"session_id": stored}))
        .await?;
    tap.finish(&mut tape);

    let mut lines = vec![wire.header(&stored)];
    lines.extend(tape);
    write_tape(raw, &lines)?;
    Ok(())
}

/// Two turns in a scratch session with `approvals.mode` set to `manual`: one approval
/// answered `once`, one left waiting until `session.interrupt` withdraws it, and one
/// left waiting until `session.close` drops it. The mode is
/// restored to what `config.get` read first, and the scratch session is deleted.
async fn record_approval(url: &str, (login, wire): &(Login, Wire), raw: &str) -> Result<()> {
    wire.in_process("--approval")?;
    let mut tape = Vec::new();
    let mut tap = Tap::open(url, login).await?;
    let before = tap
        .call("config.get", json!({"key": "approvals.mode"}))
        .await?;
    let before = text(&before, "/value")?;
    let created = tap
        .call(
            "session.create",
            json!({"source": "tui", "cwd": RECORDED_CWD}),
        )
        .await?;
    let runtime = text(&created, "/session_id")?;
    let stored = fresh(&created)?;
    tap.call(
        "config.set",
        json!({"session_id": runtime, "key": "approvals.mode", "value": "manual"}),
    )
    .await?;
    let outcome = async {
        tap.call(
            "prompt.submit",
            json!({"session_id": runtime, "text": APPROVAL_PROMPT}),
        )
        .await?;
        tap.until_event("message.complete").await?;
        tap.hold_approvals = true;
        tap.call(
            "prompt.submit",
            json!({"session_id": runtime, "text": APPROVAL_PROMPT}),
        )
        .await?;
        tap.until_request("approval").await?;
        tap.call("session.interrupt", json!({"session_id": runtime}))
            .await?;
        tap.until_event("message.complete").await?;
        tap.call(
            "prompt.submit",
            json!({"session_id": runtime, "text": APPROVAL_PROMPT}),
        )
        .await?;
        tap.until_request("approval").await?;
        tap.call("session.close", json!({"session_id": runtime}))
            .await?;
        let _ = tokio::time::timeout(
            Duration::from_secs(10),
            tap.until_event("approval.cancelled"),
        )
        .await;
        anyhow::Ok(())
    }
    .await;
    tap.hold_approvals = false;
    tap.call(
        "config.set",
        json!({"session_id": runtime, "key": "approvals.mode", "value": before}),
    )
    .await?;
    tap.call("session.delete", json!({"session_id": stored}))
        .await?;
    outcome?;
    tap.finish(&mut tape);

    let mut lines = vec![wire.header(&stored)];
    lines.extend(tape);
    write_tape(raw, &lines)?;
    Ok(())
}

/// The stored id of a session `session.create` made, refusing one that already holds
/// messages: the gateway answers a titled create with the session of that title.
fn fresh(created: &Value) -> Result<String> {
    let stored = text(created, "/stored_session_id")?;
    match created["messages"].as_array() {
        Some(messages) if !messages.is_empty() => Err(anyhow!(
            "session.create answered {stored}, which holds {} messages: not recording into it",
            messages.len()
        )),
        _ => Ok(stored),
    }
}

fn text(value: &Value, pointer: &str) -> Result<String> {
    value
        .pointer(pointer)
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .with_context(|| format!("{pointer} missing from {value}"))
}

struct Tap {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
    tape: Vec<Value>,
    next: u64,
    hold_approvals: bool,
    /// The newest `execution_generation` any frame named.
    generation: Option<u64>,
}

impl Tap {
    async fn open(url: &str, login: &Login) -> Result<Self> {
        let ticket = login.ticket().await?;
        let socket_url = format!(
            "{}/api/ws?ticket={ticket}",
            url.replacen("http", "ws", 1).trim_end_matches('/')
        );
        let (socket, _) = tokio_tungstenite::connect_async(socket_url).await?;
        let mut tap = Self {
            socket,
            tape: Vec::new(),
            next: 1,
            hold_approvals: false,
            generation: None,
        };
        tap.until_event("gateway.ready").await?;
        tap.call("client.capabilities", json!({"server_requests": true}))
            .await?;
        Ok(tap)
    }

    /// `params` with the newest generation heard, which the gateway requires of a Stop
    /// and a steer; the dashboard's own socket names none.
    fn fenced(&self, mut params: Value) -> Value {
        if let Some(generation) = self.generation {
            params["execution_generation"] = json!(generation);
        }
        params
    }

    fn finish(self, tape: &mut Vec<Value>) {
        tape.extend(self.tape);
    }

    async fn send(&mut self, frame: Value) -> Result<()> {
        self.tape.push(json!({"dir": "out", "frame": frame}));
        self.socket.send(Message::text(frame.to_string())).await?;
        Ok(())
    }

    async fn frame(&mut self) -> Result<Value> {
        loop {
            let message = self.socket.next().await.context("the socket closed")??;
            if let Message::Text(text) = message {
                let frame: Value = serde_json::from_str(&text)?;
                for named in [
                    &frame["result"]["execution_generation"],
                    &frame["params"]["execution_generation"],
                    &frame["params"]["payload"]["execution_generation"],
                ] {
                    if let Some(generation) = named.as_u64() {
                        self.generation = self.generation.max(Some(generation));
                    }
                }
                self.tape.push(json!({"dir": "in", "frame": frame}));
                return Ok(frame);
            }
        }
    }

    /// A server request is answered where it arrives: an approval once, a clarify
    /// with [`CLARIFY_ANSWER`] to its first question, anything else refused.
    async fn answer_requests(&mut self, frame: &Value) -> Result<()> {
        let (Some(method), Some(id)) = (frame["method"].as_str(), frame.get("id")) else {
            return Ok(());
        };
        if method == "approval" && self.hold_approvals {
            return Ok(());
        }
        let reply = if method == "approval" {
            json!({"jsonrpc": "2.0", "id": id, "result": {"choice": "once", "all": false}})
        } else if method == "clarify" {
            let qid = frame["params"]["questions"][0]["qid"]
                .as_str()
                .unwrap_or("q0");
            json!({"jsonrpc": "2.0", "id": id, "result": {
                "answers": {qid: CLARIFY_ANSWER}, "outcome": "submitted"
            }})
        } else {
            json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32601, "message": "not served"}})
        };
        self.send(reply).await
    }

    async fn call(&mut self, method: &str, params: Value) -> Result<Value> {
        let id = self.next;
        self.next += 1;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await?;
        tokio::time::timeout(PHASE, async {
            loop {
                let frame = self.frame().await?;
                self.answer_requests(&frame).await?;
                if frame["id"] == json!(id) && frame.get("method").is_none() {
                    return match frame.get("error") {
                        Some(error) => Err(anyhow!("{method} failed: {error}")),
                        None => Ok(frame["result"].clone()),
                    };
                }
            }
        })
        .await
        .map_err(|_| anyhow!("no answer to {method}"))?
    }

    async fn until_request(&mut self, method: &str) -> Result<()> {
        tokio::time::timeout(PHASE, async {
            loop {
                let frame = self.frame().await?;
                self.answer_requests(&frame).await?;
                if frame["method"] == method && frame.get("id").is_some() {
                    return Ok(());
                }
            }
        })
        .await
        .map_err(|_| anyhow!("no {method} request"))?
    }

    async fn until_event(&mut self, kind: &str) -> Result<()> {
        tokio::time::timeout(PHASE, async {
            loop {
                let frame = self.frame().await?;
                self.answer_requests(&frame).await?;
                if frame["method"] == "event" && frame["params"]["type"] == kind {
                    return Ok(());
                }
            }
        })
        .await
        .map_err(|_| anyhow!("no {kind} event"))?
    }
}

fn read_tape(path: &str) -> Result<Vec<Value>> {
    std::fs::read_to_string(path)?
        .lines()
        .map(|line| Ok(serde_json::from_str(line)?))
        .collect()
}

fn write_tape(path: &str, lines: &[Value]) -> Result<()> {
    let mut out = String::new();
    for line in lines {
        out.push_str(&line.to_string());
        out.push('\n');
    }
    std::fs::write(path, out)?;
    Ok(())
}

/// Replaces the home directory, drops what describes this machine's Hermes install, and
/// replaces every session but the recorded one.
fn scrub(mut lines: Vec<Value>, home: &str) -> Vec<Value> {
    let recorded = lines
        .first()
        .and_then(|header| header["session"].as_str())
        .unwrap_or_default()
        .to_string();
    let mut aliases = HashMap::new();
    for line in &mut lines {
        walk(line, home, &recorded, &mut aliases);
    }
    lines
}

fn walk(value: &mut Value, home: &str, recorded: &str, aliases: &mut HashMap<String, String>) {
    match value {
        Value::String(text) => {
            if text.contains(home) {
                *text = text.replace(home, HOME_STAND_IN);
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| walk(item, home, recorded, aliases)),
        Value::Object(map) => {
            for key in [
                "skin",
                "system_prompt",
                "mcp_servers",
                "update_command",
                "update_behind",
                "credential_hint",
            ] {
                map.remove(key);
            }
            if map.contains_key("desktop_contract") || map.contains_key("desktop_protocol") {
                map.remove("skills");
                map.insert("tools".into(), json!({}));
            }
            if let Some(Value::String(id)) = map.get("id").cloned()
                && map.contains_key("message_count")
                && id != recorded
            {
                let count = aliases.len() + 1;
                let alias = aliases
                    .entry(id)
                    .or_insert_with(|| format!("session-{count}"))
                    .clone();
                map.insert("id".into(), json!(alias));
                map.insert("title".into(), json!(format!("Session {count}")));
                map.insert("preview".into(), json!(""));
                map.remove("resolved_id");
                map.remove("_lineage_root_id");
            }
            map.values_mut()
                .for_each(|item| walk(item, home, recorded, aliases));
        }
        _ => {}
    }
}
