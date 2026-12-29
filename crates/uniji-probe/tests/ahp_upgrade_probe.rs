//! The translator against a real, staged AHP host: hydra-ahp over a staged hydra,
//! with a tape player as its only agent, and the VS Code agent host.

use std::path::Path;
use std::process::Command;
use std::time::Duration;

use serde_json::json;
use uniji_ahp::vscode::{HostKind, Registry};
use uniji_ahp::{Login, open_pipe};
use uniji_probe::daemon::{Daemon, free_port};
use uniji_probe::staged::{PipeWire, announce, player, required, settle, tape};
use uniji_probe::{CASES, Expect, REACH_CASES, Reading, reach, run, within};

const READY_WITHIN: Duration = Duration::from_secs(60);
const ATTEMPT_WITHIN: Duration = Duration::from_secs(5);
const TOKEN: &str = "uniji-probe";

fn unreached(detail: String) -> Vec<Reading> {
    vec![Reading {
        case: "initialize",
        ok: false,
        detail,
    }]
}

async fn open(login: &Login) -> anyhow::Result<PipeWire> {
    Ok(PipeWire(open_pipe(login.clone()).await?))
}

/// A host listens before its agents and token registry are read.
async fn ready(daemon: &Daemon, port: u16, login: &Login) -> Result<(), String> {
    daemon.wait_for_port(port, READY_WITHIN)?;
    let deadline = tokio::time::Instant::now() + READY_WITHIN;
    loop {
        match within(ATTEMPT_WITHIN, "opening the translator", open(login)).await {
            Ok(_) => return Ok(()),
            Err(error) if tokio::time::Instant::now() >= deadline => {
                return Err(format!("{error}; log tail:\n{}", daemon.log_tail()));
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(250)).await,
        }
    }
}

/// The URL hydra-ahp prints first, over the token it mints into `home`.
fn minted(bin: &str, home: &Path, port: u16) -> Result<String, String> {
    let printed = Command::new(bin)
        .args(["url", "probe"])
        .env("HYDRA_ACP_HOME", home)
        .env("HYDRA_AHP_PORT", port.to_string())
        .output()
        .map_err(|error| format!("hydra-ahp url: {error}"))?;
    String::from_utf8_lossy(&printed.stdout)
        .lines()
        .find(|line| line.starts_with("ws://"))
        .map(str::to_owned)
        .ok_or_else(|| {
            format!(
                "hydra-ahp url printed no URL: {}",
                String::from_utf8_lossy(&printed.stderr)
            )
        })
}

#[tokio::test]
#[ignore = "needs a staged backend; run through just backend-check"]
async fn hydra_ahp_upgrade_probe() {
    let bin = required("UNIJI_PROBE_BIN");
    let hydra = required("UNIJI_PROBE_BESIDE_BIN");
    let version = required("UNIJI_PROBE_VERSION");
    let results = required("UNIJI_PROBE_RESULTS");
    let player = player();

    let home = tempfile::tempdir().expect("a temp home");
    let (hydra_port, port) = (
        free_port().expect("a free port"),
        free_port().expect("a free port"),
    );
    let config = json!({
        "daemon": {"host": "127.0.0.1", "port": hydra_port},
        "defaultAgent": "cassette",
        "agents": {"cassette": {
            "command": player,
            "args": ["play", tape(), "--pace", "recorded", "--scale", "0.2", "--cap-ms", "1000"],
        }},
        "extensions": {"hydra-ahp": {
            "command": [bin],
            "env": {"HYDRA_AHP_PORT": port.to_string(), "HYDRA_AHP_HOST": "127.0.0.1"},
        }},
    });
    std::fs::write(home.path().join("config.json"), config.to_string()).expect("config written");

    let mut command = Command::new(&hydra);
    command
        .args(["daemon", "start", "--foreground"])
        .env("HYDRA_ACP_HOME", home.path());
    let daemon = Daemon::spawn(command, &home.path().join("probe.log")).expect("the daemon starts");
    announce(&daemon);

    let reached = match daemon.wait_for_port(port, READY_WITHIN) {
        Ok(()) => match minted(&bin, home.path(), port) {
            Ok(url) => {
                let login = Login::new(&url, "");
                ready(&daemon, port, &login).await.map(|()| login)
            }
            Err(detail) => Err(detail),
        },
        Err(detail) => Err(detail),
    };
    let readings = match reached {
        Ok(login) => {
            let expect = Expect {
                version,
                adapter: Some("cassette".into()),
                cwd: Some(home.path().to_path_buf()),
                // AHP keeps a settled call's verdict, not what was asked.
                unreplayed: vec!["_sh.uniji/permission".into()],
                session: None,
            };
            run(async || open(&login).await, &expect).await
        }
        Err(detail) => unreached(detail),
    };
    drop(daemon);
    settle(&results, &readings, &CASES);
}

/// Whether the server's host, a standalone one, is published in the registry under `user_data`
/// in the shape the hub looks VS Code's own host up in.
async fn published(user_data: &Path) -> Reading {
    let registry = Registry::at(user_data);
    let deadline = tokio::time::Instant::now() + READY_WITHIN;
    loop {
        let read = registry.hosts();
        let ok = matches!(read.as_deref(), Ok([HostKind::Standalone]));
        if ok || tokio::time::Instant::now() >= deadline {
            let detail = match read {
                Ok(hosts) => format!("hosts published: {hosts:?}"),
                Err(missing) => missing.to_string(),
            };
            return Reading {
                case: "registry",
                ok,
                detail,
            };
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Its agents each need a sign-in or a download, so no turn runs.
#[tokio::test]
#[ignore = "needs a staged backend; run through just backend-check"]
async fn vscode_ahp_upgrade_probe() {
    let bin = required("UNIJI_PROBE_BIN");
    let version = required("UNIJI_PROBE_VERSION");
    let results = required("UNIJI_PROBE_RESULTS");

    // The host lists the sessions its agents keep under HOME.
    let home = tempfile::tempdir().expect("a temp home");
    let (server_port, port) = (
        free_port().expect("a free port"),
        free_port().expect("a free port"),
    );
    let mut command = Command::new(&bin);
    command
        .args(["--host", "127.0.0.1", "--accept-server-license-terms"])
        .args(["--telemetry-level", "off"])
        .args(["--port", &server_port.to_string()])
        .args(["--agent-host-port", &port.to_string()])
        .args(["--connection-token", TOKEN])
        .arg("--server-data-dir")
        .arg(home.path().join("server"))
        .env("HOME", home.path())
        .env("VSCODE_AGENT_HOST_REGISTRY_USER_DATA_PATH", home.path());
    let daemon = Daemon::spawn(command, &home.path().join("probe.log")).expect("the server starts");
    announce(&daemon);

    let login = Login::new(&format!("ws://127.0.0.1:{port}/"), TOKEN);
    let readings = match ready(&daemon, port, &login).await {
        Ok(()) => {
            let expect = Expect {
                version,
                adapter: None,
                cwd: None,
                unreplayed: Vec::new(),
                session: None,
            };
            let mut readings = reach(async || open(&login).await, &expect).await;
            readings.push(published(home.path()).await);
            readings
        }
        Err(detail) => unreached(detail),
    };
    drop(daemon);
    let cases: Vec<_> = REACH_CASES.into_iter().chain(["registry"]).collect();
    settle(&results, &readings, &cases);
}
