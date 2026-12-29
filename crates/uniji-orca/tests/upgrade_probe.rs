//! The translator against a real, staged `orca serve` on the orcad runtime, with
//! a tape player standing in for Kilo, one of Orca's ACP agents.

use std::future::Future;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use serde_json::{Value, json};
use uniji_orca::open_pipe;
use uniji_probe::daemon::{Daemon, free_port};
use uniji_probe::staged::{PipeWire, announce, player, required, settle, tape};
use uniji_probe::{CASES, Expect, Reading, Wire, run};

/// orcad unpacks its Node runtime into the profile on a first start.
const READY_WITHIN: Duration = Duration::from_secs(120);
/// Orca has no agent of its own; Kilo's launch spec runs `kilo acp` and sets no minimum version.
const AGENT: &str = "kilo";

/// `kilo acp` plays the tape; anything else Orca asks Kilo, such as its model listing, gets
/// nothing.
fn shim(dir: &Path, player: &str) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    let script = format!(
        "#!/bin/sh\n[ \"$1\" = acp ] && exec '{player}' play '{}' --pace recorded --scale 0.2 --cap-ms 1000\nexit 0\n",
        tape().display()
    );
    let path = dir.join(AGENT);
    std::fs::write(&path, script)?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
}

/// Orca puts the login shell's PATH ahead of its own, which would let an installed `kilo` win
/// over the shim; this shell reads no profile, so the inherited PATH stands.
fn probe_shell(dir: &Path) -> std::io::Result<PathBuf> {
    let path = dir.join("probe-shell");
    std::fs::write(&path, "#!/bin/sh\nexec /bin/sh -c \"$2\"\n")?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))?;
    Ok(path)
}

/// Orca starts a chat in full access, where it answers the agent's permission requests itself, so
/// each new session asks for `ask` through `session/new`'s starting values.
struct AskingWire(PipeWire);

impl Wire for AskingWire {
    fn send(&mut self, frame: String) -> impl Future<Output = anyhow::Result<()>> {
        self.0.send(asking(frame))
    }

    fn next(&mut self) -> impl Future<Output = Option<String>> {
        self.0.next()
    }
}

fn asking(frame: String) -> String {
    let Ok(mut request) = serde_json::from_str::<Value>(&frame) else {
        return frame;
    };
    if request["method"] != "session/new" {
        return frame;
    }
    request["params"]["configOptions"] =
        json!([{"configId": "permissionMode", "type": "id", "value": "ask"}]);
    request.to_string()
}

struct Profile {
    home: PathBuf,
    data: PathBuf,
    path: String,
    shell: PathBuf,
}

impl Profile {
    fn apply<'a>(&self, command: &'a mut Command) -> &'a mut Command {
        command
            .env("HOME", &self.home)
            .env("ORCA_USER_DATA_PATH", &self.data)
            .env("ORCA_SERVE_RUNTIME", "orcad")
            .env("PATH", &self.path)
            .env("SHELL", &self.shell)
    }

    /// orcad starts its terminal hosts in process groups of their own, so they would outlive
    /// the server's group; each records its pid under `daemon/`.
    fn host_records(&self) -> [PathBuf; 2] {
        [
            self.data.join("daemon"),
            self.data.join("browser-sidecar-profile/daemon"),
        ]
    }

    /// Names the record directories beside the group id, for `just backend-check` to stop the
    /// hosts of a probe interrupted before `stop_terminal_hosts`.
    fn announce_hosts(&self) {
        if let Some(pgid) = std::env::var_os("UNIJI_PROBE_PGID") {
            let mut file = PathBuf::from(pgid).into_os_string();
            file.push(".hosts");
            let dirs: Vec<String> = self
                .host_records()
                .iter()
                .map(|dir| dir.display().to_string())
                .collect();
            std::fs::write(file, dirs.join("\n") + "\n").expect("the host records are announced");
        }
    }

    fn stop_terminal_hosts(&self) {
        for dir in self.host_records() {
            let Ok(entries) = std::fs::read_dir(dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().is_none_or(|extension| extension != "pid") {
                    continue;
                }
                let record: Value = std::fs::read_to_string(&path)
                    .ok()
                    .and_then(|text| serde_json::from_str(&text).ok())
                    .unwrap_or_default();
                if let Some(pid) = record["pid"].as_u64() {
                    let _ = Command::new("kill")
                        .args(["-TERM", &pid.to_string()])
                        .stderr(Stdio::null())
                        .status();
                }
            }
        }
    }
}

/// One `orca … --json` call against the profile's server, answering its `result`.
fn orca(bin: &str, profile: &Profile, args: &[&str]) -> Result<Value, String> {
    let output = profile
        .apply(Command::new(bin).args(args).arg("--json"))
        .output()
        .map_err(|error| format!("running orca {}: {error}", args.join(" ")))?;
    let answer: Value = serde_json::from_slice(&output.stdout).map_err(|error| {
        format!(
            "orca {} printed no JSON ({error}): {}{}",
            args.join(" "),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    })?;
    if answer["ok"] == json!(true) {
        Ok(answer["result"].clone())
    } else {
        Err(format!(
            "orca {} refused: {}",
            args.join(" "),
            answer["error"]
        ))
    }
}

/// `orca pair` refuses to advertise a loopback-only server unless it is given the address.
fn pair(bin: &str, profile: &Profile) -> Result<String, String> {
    let paired = orca(bin, profile, &["pair", "--address", "127.0.0.1"])?;
    paired["pairingUrl"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| format!("orca pair answered no pairingUrl: {paired}"))
}

/// Orca makes a chat only in a workspace it knows. No chat is started here, so the translator
/// connects to a host that has never held one.
fn seed(bin: &str, profile: &Profile, work: &Path) -> Result<(), String> {
    let work = work.to_string_lossy();
    orca(
        bin,
        profile,
        &["repo", "add", "--kind", "folder", "--path", &work],
    )
    .map(|_| ())
}

async fn ready(
    daemon: &Daemon,
    bin: &str,
    profile: &Profile,
    port: u16,
    work: &Path,
) -> Result<String, String> {
    daemon.wait_for_port(port, READY_WITHIN)?;
    let deadline = tokio::time::Instant::now() + READY_WITHIN;
    let link = loop {
        match pair(bin, profile) {
            Ok(link) => break link,
            Err(error) if tokio::time::Instant::now() >= deadline => {
                return Err(format!("{error}; log tail:\n{}", daemon.log_tail()));
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    };
    seed(bin, profile, work)
        .map(|()| link)
        .map_err(|error| format!("{error}; log tail:\n{}", daemon.log_tail()))
}

#[tokio::test]
#[ignore = "needs a staged backend; run through just backend-check"]
async fn upgrade_probe() {
    let bin = required("UNIJI_PROBE_BIN");
    let version = required("UNIJI_PROBE_VERSION");
    let results = required("UNIJI_PROBE_RESULTS");
    let player = player();

    let root = tempfile::tempdir().expect("a temp root");
    let shims = root.path().join("bin");
    shim(&shims, player).expect("the agent shim is written");
    let shell = probe_shell(root.path()).expect("the probe shell is written");
    let profile = Profile {
        home: root.path().join("home"),
        data: root.path().join("profile"),
        path: format!(
            "{}:{}",
            shims.display(),
            std::env::var("PATH").unwrap_or_default()
        ),
        shell,
    };
    let work = root.path().join("work");
    for dir in [&profile.home, &profile.data, &work] {
        std::fs::create_dir_all(dir).expect("a profile directory");
    }
    // Orca matches a `path:` worktree selector against the resolved path, and macOS's temp
    // directory sits behind a symlink.
    let work = std::fs::canonicalize(&work).expect("the work directory resolves");

    let port = free_port().expect("a free port");
    let mut command = Command::new(&bin);
    profile.apply(command.args(["serve", "--bind", "127.0.0.1", "--no-pairing", "--port"]));
    command.arg(port.to_string());
    let daemon = Daemon::spawn(command, &root.path().join("serve.log")).expect("the server starts");
    announce(&daemon);
    profile.announce_hosts();

    let readings = match ready(&daemon, &bin, &profile, port, &work).await {
        Ok(link) => {
            let expect = Expect {
                version,
                adapter: Some(AGENT.into()),
                cwd: Some(work.clone()),
                unreplayed: Vec::new(),
                session: None,
            };
            Box::pin(run(
                async || {
                    open_pipe(&link)
                        .await
                        .map(|pipe| AskingWire(PipeWire(pipe)))
                        .map_err(|error| anyhow::anyhow!("{error:?}"))
                },
                &expect,
            ))
            .await
        }
        Err(detail) => vec![Reading {
            case: "initialize",
            ok: false,
            detail,
        }],
    };
    drop(daemon);
    profile.stop_terminal_hosts();
    settle(&results, &readings, &CASES);
}
