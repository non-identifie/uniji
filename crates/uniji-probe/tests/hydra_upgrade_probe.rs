//! The translator against a real, staged hydra-acp release, with
//! a tape player as its only agent.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use uniji_protocol::initialize::InitializeRequestExt;

use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use uniji_hydra_acp::Hub;
use uniji_probe::daemon::{Daemon, free_port};
use uniji_probe::staged::{player, tape};
use uniji_probe::{CASES, Expect, Reading, Wire, run, within, write_jsonl};

const READY_WITHIN: Duration = Duration::from_secs(30);

struct SocketWire(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl Wire for SocketWire {
    async fn send(&mut self, frame: String) -> anyhow::Result<()> {
        Ok(self.0.send(Message::text(frame)).await?)
    }

    async fn next(&mut self) -> Option<String> {
        loop {
            match self.0.next().await? {
                Ok(Message::Text(text)) => return Some(text.to_string()),
                Ok(_) => {}
                Err(_) => return None,
            }
        }
    }
}

fn required(var: &str) -> String {
    std::env::var(var)
        .unwrap_or_else(|_| panic!("{var} is unset; run through `just backend-check`"))
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// A session made on hydra directly: the translator serves no `session/new` yet.
/// The socket that made it is
/// returned to be held open for the run.
async fn hydra_session(port: u16, token: &str, cwd: &Path) -> anyhow::Result<(String, Socket)> {
    let mut request = format!("ws://127.0.0.1:{port}/acp").into_client_request()?;
    request.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        format!("acp.v1, hydra-acp-token.{token}").parse()?,
    );
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await?;
    let mut call = async |id: u64, method: &str, params: Value| -> anyhow::Result<Value> {
        let frame = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        socket.send(Message::text(frame.to_string())).await?;
        loop {
            let Some(Ok(Message::Text(text))) = socket.next().await else {
                anyhow::bail!("hydra closed before answering {method}");
            };
            let reply: Value = serde_json::from_str(&text)?;
            if reply["id"] == id {
                return Ok(reply);
            }
        }
    };
    call(
        0,
        "initialize",
        json!({"protocolVersion": 1, "clientCapabilities": {}}),
    )
    .await?;
    // Unlisted until interactive, which a first prompt would make it:
    // https://github.com/smagnuso/hydra-acp/blob/main/PROTOCOL.md (`session/new` `_meta`)
    let params =
        json!({"cwd": cwd, "mcpServers": [], "_meta": {"hydra-acp": {"interactive": true}}});
    let created = call(1, "session/new", params).await?;
    let id = created["result"]["sessionId"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| anyhow::anyhow!("hydra's session/new answered {created}"))?;
    Ok((id, socket))
}

/// The translator served on loopback as its own command serves it.
async fn serve(hub: Arc<Hub>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let port = listener.local_addr().expect("bound").port();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(uniji_server::serve::connection(
                stream,
                Arc::clone(&hub),
                None,
            ));
        }
    });
    port
}

/// The shared scenario, then hydra's own case once every shared one passed.
async fn probe(served: u16, expect: &Expect) -> Vec<Reading> {
    let mut readings = run(
        async || {
            let (socket, _) =
                tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{served}")).await?;
            Ok(SocketWire(socket))
        },
        expect,
    )
    .await;
    if readings.iter().all(|reading| reading.ok) {
        readings.push(missing_cwd(served).await);
    }
    readings
}

const MISSING: &str = "/uniji-no-such-directory/probe";

/// The picker's check on hydra is the preview, so a directory that does not
/// exist must be refused there.
async fn missing_cwd(served: u16) -> Reading {
    let preview = async {
        let (mut socket, _) =
            tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{served}")).await?;
        let initialize =
            serde_json::to_value(uniji_protocol::initialize::InitializeRequest::uniji_client(
                uniji_protocol::initialize::Implementation::new("uniji-probe", "0.0.0"),
            ))?;
        for (id, method, params) in [
            (1, "initialize", initialize),
            (2, "session/options", json!({"cwd": MISSING})),
        ] {
            let frame = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
            socket.send(Message::text(frame.to_string())).await?;
        }
        loop {
            let Some(Ok(Message::Text(text))) = socket.next().await else {
                anyhow::bail!("the translator closed before answering session/options");
            };
            let reply: Value = serde_json::from_str(&text)?;
            if reply["id"] == 2 {
                return Ok(reply);
            }
        }
    };
    match within(
        Duration::from_secs(60),
        "a preview in a missing directory",
        preview,
    )
    .await
    {
        Ok(reply) => {
            let message = reply["error"]["message"].as_str().unwrap_or_default();
            Reading {
                case: "missing-cwd",
                ok: message.contains("does not exist"),
                detail: if message.is_empty() {
                    format!("not refused: {reply}")
                } else {
                    message.to_string()
                },
            }
        }
        Err(detail) => Reading {
            case: "missing-cwd",
            ok: false,
            detail,
        },
    }
}

#[tokio::test]
#[ignore = "needs a staged backend; run through just backend-check"]
async fn hydra_upgrade_probe() {
    let bin = required("UNIJI_PROBE_BIN");
    let version = required("UNIJI_PROBE_VERSION");
    let results = PathBuf::from(required("UNIJI_PROBE_RESULTS"));
    let player = player();

    let home = tempfile::tempdir().expect("a temp home");
    let port = free_port().expect("a free port");
    let config = json!({
        "daemon": {"host": "127.0.0.1", "port": port},
        "defaultAgent": "cassette",
        "agents": {"cassette": {
            "command": player,
            "args": ["play", tape(), "--pace", "recorded", "--scale", "0.2", "--cap-ms", "1000"],
        }},
    });
    std::fs::write(home.path().join("config.json"), config.to_string()).expect("config written");

    let mut command = Command::new(&bin);
    command
        .args(["daemon", "start", "--foreground"])
        .env("HYDRA_ACP_HOME", home.path());
    let daemon = Daemon::spawn(command, &home.path().join("probe.log")).expect("the daemon starts");
    if let Some(path) = std::env::var_os("UNIJI_PROBE_PGID") {
        daemon
            .announce(Path::new(&path))
            .expect("the group id is written");
    }

    let readings = match daemon.wait_for_port(port, READY_WITHIN) {
        Ok(()) => {
            let token = std::fs::read_to_string(home.path().join("auth-token"))
                .expect("hydra wrote its token");
            let held = within(
                READY_WITHIN,
                "hydra's own session/new",
                hydra_session(port, token.trim(), home.path()),
            )
            .await;
            let url = format!("ws://127.0.0.1:{port}/acp");
            let hub = within(
                READY_WITHIN,
                "connecting the translator",
                Hub::connect(&url, token.trim()),
            )
            .await;
            match held.and_then(|held| hub.map(|hub| (held, hub))) {
                Ok(((held, _creator), hub)) => {
                    let served = serve(hub).await;
                    let expect = Expect {
                        version,
                        adapter: None,
                        cwd: Some(home.path().to_path_buf()),
                        unreplayed: Vec::new(),
                        session: Some(held),
                    };
                    probe(served, &expect).await
                }
                Err(error) => vec![Reading {
                    case: "initialize",
                    ok: false,
                    detail: error,
                }],
            }
        }
        Err(detail) => vec![Reading {
            case: "initialize",
            ok: false,
            detail,
        }],
    };
    write_jsonl(&results, &readings).expect("results written");
    drop(daemon);

    let failed: Vec<&str> = CASES
        .iter()
        .copied()
        .chain(["missing-cwd"])
        .filter(|case| {
            !readings
                .iter()
                .any(|reading| reading.case == *case && reading.ok)
        })
        .collect();
    assert!(
        failed.is_empty(),
        "failed or absent: {failed:?}\n{readings:#?}"
    );
}
