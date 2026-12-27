//! The translator against a real, staged `opencode serve`, its one model a
//! stub chat-completions server in this process.

use std::fmt::Write as _;
use std::net::SocketAddr;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpListener;
use uniji_opencode::Client;
use uniji_opencode::testing::read_body;
use uniji_opencode::{Hub, KNOWN_MAJOR, KNOWN_VERSION, Login, in_known_major};
use uniji_probe::daemon::{Daemon, free_port};
use uniji_probe::staged::{PipeWire, announce, required, settle};
use uniji_probe::{CASES, Expect, Reading, run, within};
use uniji_server::http;

const READY_WITHIN: Duration = Duration::from_secs(30);
const ATTEMPT_WITHIN: Duration = Duration::from_secs(5);
const PASSWORD: &str = "uniji-probe";
const MODEL: &str = "echo";

/// Answers `OpenCode`'s chat completions: a title request (sent without tools)
/// gets a title, a turn's first step writes a file, and the step after the
/// tool's result ends the turn.
async fn stub_provider() -> std::io::Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let Ok(Some(head)) = http::read_head(&mut stream).await else {
                    return;
                };
                let read = String::from_utf8_lossy(&head.into_read_bytes()).into_owned();
                let body = read_body(&mut stream, &read).await;
                let request: Value = serde_json::from_str(&body).unwrap_or_default();
                let _ = stream.write_all(&completion(&request)).await;
            });
        }
    });
    Ok(address)
}

fn completion(request: &Value) -> Vec<u8> {
    let messages = request["messages"].as_array().cloned().unwrap_or_default();
    let has_tools = request["tools"]
        .as_array()
        .is_some_and(|tools| !tools.is_empty());
    let answered = messages.iter().any(|message| message["role"] == "tool");
    let deltas = if !has_tools {
        vec![text("Probe"), finish("stop")]
    } else if answered {
        vec![text("Done."), finish("stop")]
    } else {
        let arguments = json!({"path": "probe.txt", "content": "probe\n"}).to_string();
        vec![
            text("Writing a file."),
            json!({"tool_calls": [{"index": 0, "id": "call_probe", "type": "function",
                "function": {"name": "write", "arguments": arguments}}]}),
            finish("tool_calls"),
        ]
    };
    let mut events = String::new();
    for delta in deltas {
        let (delta, reason) = match delta.get("finish_reason") {
            Some(reason) => (json!({}), reason.clone()),
            None => (delta, Value::Null),
        };
        let chunk = json!({
            "id": "probe", "object": "chat.completion.chunk", "created": 0, "model": MODEL,
            "choices": [{"index": 0, "delta": delta, "finish_reason": reason}],
        });
        let _ = write!(events, "data: {chunk}\n\n");
    }
    events.push_str("data: [DONE]\n\n");
    http::response(200, "OK", "text/event-stream", events.as_bytes())
}

fn text(content: &str) -> Value {
    json!({"role": "assistant", "content": content})
}

fn finish(reason: &str) -> Value {
    json!({"finish_reason": reason})
}

fn config(provider: SocketAddr) -> Value {
    json!({
        "providers": {"stub": {
            "name": "Stub",
            "package": "@opencode/ai/providers/openai-compatible",
            "settings": {"baseURL": format!("http://{provider}/v1"), "apiKey": "stub"},
            "models": {MODEL: {"name": "Echo"}},
        }},
        "model": format!("stub/{MODEL}"),
    })
}

fn login(port: u16) -> Login {
    Login {
        url: format!("http://127.0.0.1:{port}"),
        token: PASSWORD.into(),
    }
}

/// The server may listen before its routes answer.
async fn ready(daemon: &Daemon, client: &Client, port: u16) -> Result<(), String> {
    daemon.wait_for_port(port, READY_WITHIN)?;
    let deadline = tokio::time::Instant::now() + READY_WITHIN;
    loop {
        match within(ATTEMPT_WITHIN, "reading /api/info", client.info()).await {
            Ok(_) => return Ok(()),
            Err(error) if tokio::time::Instant::now() >= deadline => {
                return Err(format!("{error}; log tail:\n{}", daemon.log_tail()));
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(250)).await,
        }
    }
}

/// `session/new` sends no ruleset, so the session is made upstream.
/// Its ruleset asks before every edit, so the turn's write raises a permission.
async fn session(client: &Client, directory: &Path) -> Result<String, String> {
    let body = json!({
        "location": {"directory": directory},
        "permissions": [{"action": "edit", "resource": "*", "effect": "ask"}],
    });
    let created = within(
        ATTEMPT_WITHIN,
        "POST /api/session",
        client.post("/api/session", &body),
    )
    .await?;
    created["data"]["id"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| format!("POST /api/session answered no id: {created}"))
}

fn pin(version: &str) -> Reading {
    let ok = in_known_major(version);
    let detail = if version == KNOWN_VERSION {
        format!("{version} is the release read against")
    } else if ok {
        format!(
            "{version} is served as {KNOWN_MAJOR}.x with a warning; read against {KNOWN_VERSION}"
        )
    } else {
        format!("{version} is outside {KNOWN_MAJOR}.x; refused until the pin moves to its major")
    };
    Reading {
        case: "pin",
        ok,
        detail,
    }
}

#[tokio::test]
#[ignore = "needs a staged backend; run through just backend-check"]
async fn opencode_upgrade_probe() {
    let bin = required("UNIJI_PROBE_BIN");
    let version = required("UNIJI_PROBE_VERSION");
    let results = required("UNIJI_PROBE_RESULTS");

    let home = tempfile::tempdir().expect("a temp home");
    let xdg = |name: &str| home.path().join(name);
    let work = xdg("work");
    std::fs::create_dir_all(xdg("config/opencode")).expect("config dir");
    std::fs::create_dir_all(&work).expect("work dir");
    let provider = stub_provider().await.expect("the stub provider listens");
    std::fs::write(
        xdg("config/opencode/opencode.jsonc"),
        config(provider).to_string(),
    )
    .expect("config written");

    let port = free_port().expect("a free port");
    let mut command = Command::new(&bin);
    command
        .args(["serve", "--hostname", "127.0.0.1", "--port"])
        .arg(port.to_string())
        .current_dir(&work)
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", xdg("config"))
        .env("XDG_DATA_HOME", xdg("data"))
        .env("XDG_CACHE_HOME", xdg("cache"))
        .env("XDG_STATE_HOME", xdg("state"))
        .env("OPENCODE_PASSWORD", PASSWORD)
        .env("OPENCODE_DISABLE_MODELS_FETCH", "1");
    let daemon = Daemon::spawn(command, &xdg("serve.log")).expect("the server starts");
    announce(&daemon);

    let client = Client::new(login(port)).expect("a client");
    let staged = match ready(&daemon, &client, port).await {
        Ok(()) => session(&client, &work).await,
        Err(detail) => Err(detail),
    };
    let mut readings = match staged {
        Ok(session) => {
            let expect = Expect {
                version: version.clone(),
                adapter: Some("opencode".into()),
                cwd: None,
                // OpenCode keeps no settled permission in a session's messages.
                unreplayed: vec!["_sh.uniji/permission".into()],
                session: Some(session),
            };
            run(
                async || {
                    Hub::connect_unpinned(login(port))
                        .await
                        .map(|hub| PipeWire(uniji_server::pipe::serve(hub)))
                        .map_err(anyhow::Error::from)
                },
                &expect,
            )
            .await
        }
        Err(detail) => vec![Reading {
            case: "initialize",
            ok: false,
            detail,
        }],
    };
    readings.push(pin(&version));
    drop(daemon);
    let cases: Vec<&str> = CASES.iter().copied().chain(["pin"]).collect();
    settle(&results, &readings, &cases);
}
