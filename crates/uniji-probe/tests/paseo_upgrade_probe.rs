//! The translator against a real, staged Paseo release, with a tape player
//! as its only agent.

use std::process::Command;
use std::time::Duration;

use serde_json::json;
use uniji_paseo::{Endpoint, open_pipe};
use uniji_probe::daemon::{Daemon, free_port};
use uniji_probe::staged::{PipeWire, announce, player, required, settle, tape};
use uniji_probe::{CASES, Expect, Reading, run, within};

/// Paseo loads its plugins one by one before it serves, past 30 s on a busy machine (0.21.4, macOS).
const READY_WITHIN: Duration = Duration::from_secs(120);
const ATTEMPT_WITHIN: Duration = Duration::from_secs(5);

fn endpoint(port: u16, client_id: String) -> Endpoint {
    Endpoint::Direct {
        url: format!("ws://127.0.0.1:{port}/ws"),
        password: None,
        client_id,
    }
}

/// Paseo listens before it serves: its socket answers 503 "Server not ready"
/// until bootstrap ends (`packages/server/src/server/websocket-server.ts`).
async fn ready(daemon: &Daemon, port: u16) -> Result<(), String> {
    daemon.wait_for_port(port, READY_WITHIN)?;
    let deadline = tokio::time::Instant::now() + READY_WITHIN;
    loop {
        let opened = within(
            ATTEMPT_WITHIN,
            "opening the translator",
            open_pipe(endpoint(port, "uniji-probe-ready".into())),
        );
        match opened.await {
            Ok(_) => return Ok(()),
            Err(error) if tokio::time::Instant::now() >= deadline => {
                return Err(format!("{error}; log tail:\n{}", daemon.log_tail()));
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(250)).await,
        }
    }
}

#[tokio::test]
#[ignore = "needs a staged backend; run through just backend-check"]
async fn paseo_upgrade_probe() {
    let bin = required("UNIJI_PROBE_BIN");
    let version = required("UNIJI_PROBE_VERSION");
    let results = required("UNIJI_PROBE_RESULTS");
    let player = player();

    let home = tempfile::tempdir().expect("a temp home");
    let port = free_port().expect("a free port");
    let config = json!({
        "daemon": {"relay": {"enabled": false}},
        "features": {"dictation": {"enabled": false}, "voiceMode": {"enabled": false}},
        "agents": {"providers": {"cassette": {
            "extends": "acp",
            "label": "Cassette",
            // Paseo 0.11.4 cancels a permission requested before it has
            // acknowledged the prompt, so an unpaced tape never reaches its answer.
            "command": [player, "play", tape(), "--pace", "recorded", "--scale", "0.2", "--cap-ms", "1000"],
        }}},
    });
    std::fs::write(home.path().join("config.json"), config.to_string()).expect("config written");

    let mut command = Command::new(&bin);
    command
        .args(["daemon", "run", "--home"])
        .arg(home.path())
        .env("PASEO_LISTEN", format!("127.0.0.1:{port}"));
    let daemon =
        Daemon::spawn(command, &home.path().join("daemon.log")).expect("the daemon starts");
    announce(&daemon);

    let readings = match ready(&daemon, port).await {
        Ok(()) => {
            let expect = Expect {
                version,
                adapter: Some("cassette".into()),
                cwd: Some(home.path().to_path_buf()),
                // Paseo keeps no permission in an agent's timeline.
                unreplayed: vec!["_sh.uniji/permission".into()],
                session: None,
            };
            let mut opened = 0;
            run(
                async || {
                    opened += 1;
                    open_pipe(endpoint(port, format!("uniji-probe-{opened}")))
                        .await
                        .map(PipeWire)
                        .map_err(|error| anyhow::anyhow!("{error:?}"))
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
    drop(daemon);
    settle(&results, &readings, &CASES);
}
