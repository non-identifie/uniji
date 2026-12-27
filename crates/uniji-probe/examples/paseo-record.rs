//! Records Paseo's own wire as the translator drives it, then scrubs it.
//!
//! ```text
//! cargo run -p uniji-probe --example paseo-record -- --bin target/backend-check/paseo/0.17.6/node_modules/.bin/paseo \
//!   --version 0.17.6 --out crates/uniji-probe/tests/fixtures/paseo-0.17.6.wire.jsonl
//! ```
//!
//! Starts the staged daemon on a temporary home with `acp-cassette` playing
//! `tests/fixtures/upgrade-probe.tape.jsonl` as its only agent, so no model or
//! credential is involved, then runs the uniji-probe scenario through the
//! translator and a proxy that keeps every frame either way, pings aside.

#![allow(clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;
use uniji_paseo::{Delivery, Endpoint, Pipe, open_pipe};
use uniji_probe::daemon::{Daemon, free_port};
use uniji_probe::staged::{TAPE, player};
use uniji_probe::{CASES, Expect, Wire, run, within};

const READY_WITHIN: Duration = Duration::from_secs(30);
const ATTEMPT_WITHIN: Duration = Duration::from_secs(5);
const HOME_STAND_IN: &str = "/Users/demo";
const PASEO_HOME_STAND_IN: &str = "/tmp/paseo-home";
const PROJECT_STAND_IN: &str = "prj_0000000000000001";
const RECORDED_PROVIDER: &str = "cassette";
const HOST_STAND_IN: &str = "recording-host";
const RESET_STAND_IN: &str = "2026-01-01T00:00:00.000Z";
const EMAIL_STAND_IN: &str = "demo@example.com";

type Recording = Arc<Mutex<Vec<Value>>>;

struct PipeWire(Pipe);

impl Wire for PipeWire {
    fn send(&mut self, frame: String) -> impl Future<Output = anyhow::Result<()>> {
        std::future::ready(
            self.0
                .send(frame)
                .map_err(|_| anyhow::anyhow!("the pipe closed")),
        )
    }

    async fn next(&mut self) -> Option<String> {
        match self.0.next().await {
            Delivery::Frame(frame) => Some(frame),
            Delivery::Closed(_) => None,
        }
    }
}

fn endpoint(port: u16, client_id: String) -> Endpoint {
    Endpoint::Direct {
        url: format!("ws://127.0.0.1:{port}/ws"),
        password: None,
        client_id,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let flag = |name: &str| {
        args.iter()
            .position(|arg| arg == name)
            .and_then(|at| args.get(at + 1))
            .cloned()
    };
    let bin = flag("--bin").context("--bin <staged paseo>")?;
    let player = player();
    let version = flag("--version").context("--version <the staged release>")?;
    let out = flag("--out").context("--out <path> is where the scrubbed recording goes")?;

    let home = tempfile::tempdir()?;
    let port = free_port()?;
    let cassette = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(TAPE);
    let config = json!({
        "daemon": {"relay": {"enabled": false}},
        "features": {"dictation": {"enabled": false}, "voiceMode": {"enabled": false}},
        "agents": {"providers": {RECORDED_PROVIDER: {
            "extends": "acp",
            "label": "Cassette",
            // Paced as in `tests/paseo_upgrade_probe.rs`, which names why.
            "command": [player, "play", cassette, "--pace", "recorded", "--scale", "0.2", "--cap-ms", "1000"],
        }}},
    });
    std::fs::write(home.path().join("config.json"), config.to_string())?;
    let mut command = Command::new(&bin);
    command
        .args(["daemon", "run", "--home"])
        .arg(home.path())
        .env("PASEO_LISTEN", format!("127.0.0.1:{port}"));
    let daemon = Daemon::spawn(command, &home.path().join("daemon.log"))?;
    ready(&daemon, port).await?;

    let recording = Recording::default();
    let proxy = proxy(port, Arc::clone(&recording)).await?;
    let expect = Expect {
        version: version.clone(),
        adapter: Some(RECORDED_PROVIDER.into()),
        cwd: Some(home.path().to_path_buf()),
        unreplayed: vec!["_sh.uniji/permission".into()],
        session: None,
    };
    let mut opened = 0;
    let readings = run(
        async || {
            opened += 1;
            open_pipe(endpoint(proxy, format!("paseo-record-{opened}")))
                .await
                .map(PipeWire)
                .map_err(|error| anyhow::anyhow!("{error:?}"))
        },
        &expect,
    )
    .await;
    // Let pushes still in flight after the last reply land on the recording.
    tokio::time::sleep(Duration::from_secs(1)).await;
    drop(daemon);
    let failed: Vec<_> = CASES
        .iter()
        .filter(|case| {
            !readings
                .iter()
                .any(|reading| reading.case == **case && reading.ok)
        })
        .collect();
    if !failed.is_empty() {
        bail!("failed or absent: {failed:?}\n{readings:#?}");
    }

    let stand_ins = [
        (home.path().canonicalize()?, PASEO_HOME_STAND_IN),
        (home.path().to_path_buf(), PASEO_HOME_STAND_IN),
        (
            PathBuf::from(std::env::var("HOME").context("HOME")?),
            HOME_STAND_IN,
        ),
    ];
    let header = json!({
        "paseo": version,
        "recorded": jiff::ZonedDateTime::now().date().to_string(),
        "agent": player,
        "cassette": TAPE,
        "home": PASEO_HOME_STAND_IN,
    });
    let frames = std::mem::take(&mut *recording.lock().expect("unpoisoned"));
    write(Path::new(&out), &header, &scrub(frames, &stand_ins))
}

/// Paseo listens before it serves (`tests/paseo_upgrade_probe.rs`), so readiness is
/// a translator that opens, straight to the daemon and off the recording.
async fn ready(daemon: &Daemon, port: u16) -> Result<()> {
    daemon
        .wait_for_port(port, READY_WITHIN)
        .map_err(anyhow::Error::msg)?;
    let deadline = tokio::time::Instant::now() + READY_WITHIN;
    loop {
        let opened = within(
            ATTEMPT_WITHIN,
            "opening the translator",
            open_pipe(endpoint(port, "paseo-record-ready".into())),
        );
        match opened.await {
            Ok(_) => return Ok(()),
            Err(error) if tokio::time::Instant::now() >= deadline => {
                bail!("{error}; log tail:\n{}", daemon.log_tail())
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(250)).await,
        }
    }
}

/// A loopback port forwarding each connection to the daemon, recording its
/// text frames numbered by connection.
async fn proxy(daemon: u16, recording: Recording) -> Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let connections = Arc::new(AtomicU64::new(0));
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let conn = connections.fetch_add(1, Ordering::SeqCst) + 1;
            let recording = Arc::clone(&recording);
            tokio::spawn(async move {
                let Ok(client) = tokio_tungstenite::accept_async(stream).await else {
                    return;
                };
                let Ok((upstream, _)) =
                    tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{daemon}/ws")).await
                else {
                    return;
                };
                let (mut client_tx, mut client_rx) = client.split();
                let (mut upstream_tx, mut upstream_rx) = upstream.split();
                let out = {
                    let recording = Arc::clone(&recording);
                    async move {
                        while let Some(Ok(message)) = client_rx.next().await {
                            keep(&recording, conn, "out", &message);
                            if upstream_tx.send(message).await.is_err() {
                                break;
                            }
                        }
                    }
                };
                let inbound = async move {
                    while let Some(Ok(message)) = upstream_rx.next().await {
                        keep(&recording, conn, "in", &message);
                        if client_tx.send(message).await.is_err() {
                            break;
                        }
                    }
                };
                tokio::select! { () = out => {}, () = inbound => {} }
            });
        }
    });
    Ok(port)
}

fn keep(recording: &Recording, conn: u64, dir: &str, message: &Message) {
    let Message::Text(text) = message else {
        return;
    };
    let Ok(frame) = serde_json::from_str::<Value>(text) else {
        return;
    };
    if matches!(frame["type"].as_str(), Some("ping" | "pong")) {
        return;
    }
    recording
        .lock()
        .expect("unpoisoned")
        .push(json!({"conn": conn, "dir": dir, "frame": frame}));
}

/// Replaces each home directory, the project key and every email address,
/// drops every provider entry but the cassette's, and empties each usage
/// report's account and readings: the rest describe this machine and its owner.
fn scrub(mut lines: Vec<Value>, homes: &[(PathBuf, &str)]) -> Vec<Value> {
    let homes: Vec<(String, &str)> = homes
        .iter()
        .map(|(path, stand_in)| (path.to_string_lossy().into_owned(), *stand_in))
        .collect();
    for line in &mut lines {
        walk(line, &homes);
    }
    lines
}

fn walk(value: &mut Value, homes: &[(String, &str)]) {
    match value {
        Value::String(text) => {
            for (home, stand_in) in homes {
                if text.contains(home.as_str()) {
                    *text = text.replace(home.as_str(), stand_in);
                }
            }
            if text.contains('@') {
                *text = without_emails(text);
            }
        }
        Value::Array(items) => items.iter_mut().for_each(|item| walk(item, homes)),
        Value::Object(map) => {
            if let Some(Value::Array(entries)) = map.get_mut("entries") {
                entries.retain(|entry| {
                    entry
                        .get("provider")
                        .and_then(Value::as_str)
                        .is_none_or(|provider| provider == RECORDED_PROVIDER)
                });
            }
            if map.contains_key("hostname") {
                map.insert("hostname".into(), json!(HOST_STAND_IN));
            }
            if map.contains_key("projectKey") {
                map.insert("projectKey".into(), json!(PROJECT_STAND_IN));
            }
            if let Some(source) = map
                .get("sourceId")
                .and_then(Value::as_str)
                .map(str::to_string)
                && map.contains_key("account")
            {
                map.insert("id".into(), json!(format!("{source}:demo")));
                map.insert("account".into(), json!({}));
                if let Some(report) = map.get_mut("report") {
                    synthetic_usage(report);
                }
            }
            map.values_mut().for_each(|item| walk(item, homes));
        }
        _ => {}
    }
}

/// Keeps a usage report's shape and swaps the plan and every reading for a
/// stand-in.
fn synthetic_usage(report: &mut Value) {
    replace_present(report, &[("planLabel", json!("demo"))]);
    let reading = [
        ("usedPct", json!(0)),
        ("remainingPct", json!(100)),
        ("used", json!(0)),
        ("remaining", json!(0)),
        ("limit", json!(0)),
        ("resetsAt", json!(RESET_STAND_IN)),
        ("runsOutAt", json!(RESET_STAND_IN)),
        ("tone", json!("ok")),
        ("value", json!("demo")),
    ];
    for list in ["windows", "balances", "details"] {
        if let Some(Value::Array(items)) = report.get_mut(list) {
            for item in items {
                replace_present(item, &reading);
            }
        }
    }
}

fn replace_present(item: &mut Value, stand_ins: &[(&str, Value)]) {
    for (key, stand_in) in stand_ins {
        if item.get(key).is_some() {
            item[*key] = stand_in.clone();
        }
    }
}

fn without_emails(text: &str) -> String {
    let local = |c: char| c.is_alphanumeric() || "._%+-".contains(c);
    let domain = |c: char| c.is_ascii_alphanumeric() || ".-".contains(c);
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('@') {
        let start = rest[..at]
            .char_indices()
            .rev()
            .find(|(_, c)| !local(*c))
            .map_or(0, |(i, c)| i + c.len_utf8());
        let end = rest[at + 1..]
            .find(|c| !domain(c))
            .map_or(rest.len(), |i| at + 1 + i);
        let is_email = start < at && rest[at + 1..end].contains('.');
        out.push_str(&rest[..if is_email { start } else { at + 1 }]);
        if is_email {
            out.push_str(EMAIL_STAND_IN);
            rest = &rest[end..];
        } else {
            rest = &rest[at + 1..];
        }
    }
    out.push_str(rest);
    out
}

fn write(path: &Path, header: &Value, lines: &[Value]) -> Result<()> {
    let mut out = format!("{header}\n");
    for line in lines {
        out.push_str(&line.to_string());
        out.push('\n');
    }
    std::fs::write(path, out)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_email_is_replaced_whatever_precedes_it() {
        for (text, scrubbed) in [
            ("mail alice@example.com now", "mail demo@example.com now"),
            ("📧alice@example.com", "📧demo@example.com"),
            ("andré@example.com", "demo@example.com"),
            ("@scope/pkg and a@b", "@scope/pkg and a@b"),
        ] {
            assert_eq!(without_emails(text), scrubbed);
        }
    }
}
