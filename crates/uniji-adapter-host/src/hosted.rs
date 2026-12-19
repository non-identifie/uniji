//! The daemon's side of an adapter host: starting one and connecting to it.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::process::Command;

use crate::attach::{ATTACH_ID, Attached, HostStatus, attach_request};

/// How long a host has to answer `_sh.uniji/attach` before it counts as gone.
pub const ATTACH_TIMEOUT: Duration = Duration::from_secs(2);
/// A reply this long is no attach reply.
const ATTACH_REPLY_CAP: usize = 64 * 1024;

/// How an adapter is started.
#[derive(Clone, Debug)]
// The daemon starts each kind its own way, so a third must fail to compile there.
#[allow(clippy::exhaustive_enums)]
pub enum AdapterSpawn {
    /// The adapter is the daemon's own child, as the SDK's `AcpAgent` spawns it.
    Direct,
    /// The adapter runs under an adapter host that outlives the daemon.
    Hosted {
        /// The binary that runs the host stages.
        program: PathBuf,
        /// The directory holding every host's socket and log.
        hosts_dir: PathBuf,
        /// How long an orphaned host waits for a daemon.
        idle_timeout: Duration,
    },
}

/// Why a host's socket gave no attach reply.
#[derive(Debug)]
// Callers tell a gone host from a silent one, so a third reason must fail to compile there.
#[allow(clippy::exhaustive_enums)]
pub enum Unreachable {
    /// Nothing listens on the socket.
    NoListener,
    /// Something listens and gave no usable reply.
    NoAnswer(String),
}

/// Where one host's socket and log live.
#[derive(Clone, Debug)]
pub struct HostPaths {
    /// The host's Unix socket.
    pub socket: PathBuf,
    /// The host's log file.
    pub log: PathBuf,
}

/// The socket and log paths of the host for `adapter` at `generation` under `hosts_dir`.
pub fn host_paths(hosts_dir: &Path, adapter: &str, generation: u64) -> HostPaths {
    let mut name = String::with_capacity(adapter.len());
    for byte in adapter.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'-' {
            name.push(char::from(byte));
        } else {
            let _ = write!(name, "_{byte:02x}");
        }
    }
    let stem = format!("{name}.{generation}");
    HostPaths {
        socket: hosts_dir.join(format!("{stem}.sock")),
        log: hosts_dir.join(format!("{stem}.log")),
    }
}

/// Runs `uniji agent-host launch` and connects to the host it leaves
/// listening. `env` reaches the adapter through both host stages, and a failed
/// launch's stderr is passed through `redact` before it is reported.
///
/// # Errors
///
/// When the hosts directory cannot be made, the launcher fails, or nothing
/// listens on the host's socket once it returns.
pub async fn launch_host(
    program: &Path,
    paths: &HostPaths,
    parts: &[String],
    env: &[(&str, String)],
    idle_timeout: Duration,
    redact: impl FnOnce(&str) -> String,
) -> Result<UnixStream> {
    if let Some(dir) = paths.socket.parent() {
        uniji_config::create_private_dir(dir)
            .with_context(|| format!("creating hosts dir {}", dir.display()))?;
    }
    let _ = std::fs::remove_file(crate::host_ack::ack_path(&paths.socket));
    let launched = Command::new(program)
        .args(["agent-host", "launch", "--socket"])
        .arg(&paths.socket)
        .arg("--log")
        .arg(&paths.log)
        .arg("--idle-timeout")
        .arg(idle_timeout.as_secs().to_string())
        .arg("--")
        .args(parts)
        .envs(env.iter().map(|(key, value)| (*key, value.as_str())))
        .stdin(Stdio::null())
        .output()
        .await
        .context("running the agent host launcher")?;
    if !launched.status.success() {
        crate::remove_log(&paths.log);
        let stderr = String::from_utf8_lossy(&launched.stderr);
        return Err(anyhow!("{}", redact(stderr.trim_end())));
    }
    UnixStream::connect(&paths.socket)
        .await
        .with_context(|| format!("connecting to agent host {}", paths.socket.display()))
}

/// Connects to the host at `socket` and opens the connection with
/// `_sh.uniji/attach`, returning the stream ready for ACP and what the host
/// reported.
///
/// # Errors
///
/// [`Unreachable::NoListener`] when nothing listens on `socket`, and
/// [`Unreachable::NoAnswer`] when the host does not reply to the attach within
/// [`ATTACH_TIMEOUT`] or replies with something else.
pub async fn attach(socket: &Path) -> Result<(UnixStream, Attached), Unreachable> {
    let mut stream = UnixStream::connect(socket)
        .await
        .map_err(|_| Unreachable::NoListener)?;
    let reply = tokio::time::timeout(ATTACH_TIMEOUT, async {
        stream
            .write_all(&attach_request())
            .await
            .map_err(|err| format!("writing the attach request: {err}"))?;
        loop {
            let line = read_reply_line(&mut stream).await?;
            if let Ok(frame) = serde_json::from_slice::<serde_json::Value>(&line)
                && frame.get("id").and_then(serde_json::Value::as_str) == Some(ATTACH_ID)
            {
                return Ok(frame);
            }
        }
    })
    .await
    .map_err(|_| Unreachable::NoAnswer(format!("no reply within {ATTACH_TIMEOUT:?}")))?
    .map_err(Unreachable::NoAnswer)?;
    let attached = serde_json::from_value(reply["result"].clone())
        .map_err(|err| Unreachable::NoAnswer(format!("the reply is no attach reply: {err}")))?;
    Ok((stream, attached))
}

/// Reads what the host at `socket` says about itself on its status socket,
/// which leaves whichever daemon is attached in place.
///
/// # Errors
///
/// [`Unreachable::NoListener`] when the status socket has no listener, and
/// [`Unreachable::NoAnswer`] when it gives no status within [`ATTACH_TIMEOUT`].
pub async fn status(socket: &Path) -> Result<HostStatus, Unreachable> {
    let mut stream = UnixStream::connect(crate::status_path(socket))
        .await
        .map_err(|_| Unreachable::NoListener)?;
    let line = tokio::time::timeout(ATTACH_TIMEOUT, read_reply_line(&mut stream))
        .await
        .map_err(|_| Unreachable::NoAnswer(format!("no status within {ATTACH_TIMEOUT:?}")))?
        .map_err(Unreachable::NoAnswer)?;
    serde_json::from_slice(&line)
        .map_err(|err| Unreachable::NoAnswer(format!("the reply is no status: {err}")))
}

/// Every host socket under `hosts_dir`, in name order; none when the directory does
/// not exist. An entry that cannot be read is skipped.
///
/// # Errors
///
/// When the directory exists but cannot be opened.
pub fn host_sockets(hosts_dir: &Path) -> std::io::Result<Vec<PathBuf>> {
    let entries = match std::fs::read_dir(hosts_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut sockets: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "sock"))
        .collect();
    sockets.sort();
    Ok(sockets)
}

/// One byte at a time, so nothing the adapter sends after the reply is read
/// into a buffer the ACP connection never sees.
async fn read_reply_line(stream: &mut UnixStream) -> Result<Vec<u8>, String> {
    let mut line = Vec::new();
    loop {
        let byte = stream
            .read_u8()
            .await
            .map_err(|err| format!("reading the attach reply: {err}"))?;
        if byte == b'\n' {
            return Ok(line);
        }
        if line.len() == ATTACH_REPLY_CAP {
            return Err("the attach reply has no end".to_string());
        }
        line.push(byte);
    }
}

/// How long a stopped host has to exit before it is killed.
pub const STOP_GRACE: Duration = Duration::from_secs(5);

/// Ends the host at `socket` and removes its files, answering whether no host
/// process is left behind it. The pid file is trusted only for a socket
/// something answered on: a host on another wire version answers `attach`
/// alone.
pub async fn stop_and_wait(socket: &Path, grace: Duration) -> bool {
    let answered = status(socket).await.is_ok() || attach(socket).await.is_ok();
    let pid = match live_pid(socket) {
        Some(pid) if answered || serves(pid, socket).await => Some(pid),
        _ => None,
    };
    if let Some(pid) = pid {
        signal(pid, rustix::process::Signal::TERM);
        let deadline = tokio::time::Instant::now() + grace;
        while is_alive(pid) && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if is_alive(pid) {
            for adapter in children(pid).await {
                kill_group(adapter);
            }
            signal(pid, rustix::process::Signal::KILL);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    remove_host_files(socket);
    !pid.is_some_and(is_alive)
}

/// Whether `pid` is the `uniji agent-host serve` bound to `socket`, for a
/// host too wedged to answer, so a recycled pid is never signalled.
async fn serves(pid: u32, socket: &Path) -> bool {
    let Ok(output) = Command::new("ps")
        .args(["-o", "command=", "-p", &pid.to_string()])
        .output()
        .await
    else {
        return false;
    };
    let command = String::from_utf8_lossy(&output.stdout);
    command.contains("agent-host serve") && command.contains(&*socket.to_string_lossy())
}

async fn children(parent: u32) -> Vec<u32> {
    let Ok(output) = Command::new("ps")
        .args(["-A", "-o", "pid=,ppid="])
        .output()
        .await
    else {
        return Vec::new();
    };
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace().map(str::parse::<u32>);
            match (fields.next(), fields.next()) {
                (Some(Ok(pid)), Some(Ok(owner))) if owner == parent => Some(pid),
                _ => None,
            }
        })
        .collect()
}

/// The host spawns its adapter as a process group leader, so the group is
/// everything the adapter started that a killed host can no longer end.
fn kill_group(leader: u32) {
    if let Some(group) = i32::try_from(leader)
        .ok()
        .and_then(rustix::process::Pid::from_raw)
    {
        let _ = rustix::process::kill_process_group(group, rustix::process::Signal::KILL);
    }
}

fn signal(pid: u32, signal: rustix::process::Signal) {
    if let Some(pid) = i32::try_from(pid)
        .ok()
        .and_then(rustix::process::Pid::from_raw)
    {
        let _ = rustix::process::kill_process(pid, signal);
    }
}

fn is_alive(pid: u32) -> bool {
    i32::try_from(pid)
        .ok()
        .and_then(rustix::process::Pid::from_raw)
        .is_some_and(|pid| rustix::process::test_kill_process(pid).is_ok())
}

/// The pid in the host's pid file, when that process is alive.
pub fn live_pid(socket: &Path) -> Option<u32> {
    let text = std::fs::read_to_string(crate::pid_path(socket)).ok()?;
    let raw = text.trim().parse::<i32>().ok()?;
    let pid = rustix::process::Pid::from_raw(raw)?;
    rustix::process::test_kill_process(pid).ok()?;
    u32::try_from(raw).ok()
}

/// Asks the host at `socket` to end, which ends its adapter's process group.
/// Only for a socket something answered on, so the pid file is the host's own.
pub fn stop_host(socket: &Path) {
    let Ok(text) = std::fs::read_to_string(crate::pid_path(socket)) else {
        return;
    };
    let Some(pid) = text
        .trim()
        .parse::<i32>()
        .ok()
        .and_then(rustix::process::Pid::from_raw)
    else {
        return;
    };
    let _ = rustix::process::kill_process(pid, rustix::process::Signal::TERM);
}

/// Stops the host at `socket` and removes its log, returning the log's last lines.
pub fn stop_host_taking_log(socket: &Path) -> String {
    stop_host(socket);
    let log = socket.with_extension("log");
    let tail = crate::log_tail(&log);
    crate::remove_log(&log);
    tail
}

/// Removes every file of the host at `socket`: the socket, its status socket, pid,
/// acknowledgement, lock and log.
pub fn remove_host_files(socket: &Path) {
    let _ = std::fs::remove_file(socket);
    let _ = std::fs::remove_file(crate::status_path(socket));
    let _ = std::fs::remove_file(crate::pid_path(socket));
    let _ = std::fs::remove_file(crate::host_ack::ack_path(socket));
    crate::lock::remove_stale(socket);
    crate::remove_log(&socket.with_extension("log"));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_adapter_line_ahead_of_the_attach_reply_is_skipped() {
        use tokio::io::{AsyncBufReadExt, BufReader};

        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("stub.4.sock");
        let listener = tokio::net::UnixListener::bind(&socket).expect("binds");
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accepts");
            let (read, mut write) = stream.into_split();
            let mut request = String::new();
            BufReader::new(read)
                .read_line(&mut request)
                .await
                .expect("the attach request");
            let reply = serde_json::json!({
                "jsonrpc": "2.0",
                "id": "uniji-attach",
                "result": {
                    "wireVersion": 2, "adapter": "stub", "generation": 4,
                    "command": [], "sessions": [], "turns": [], "asking": [], "overflowed": false,
                },
            });
            let early = r#"{"jsonrpc":"2.0","method":"session/update","params":{}}"#;
            write
                .write_all(format!("{early}\n{reply}\n").as_bytes())
                .await
                .expect("answers");
            std::future::pending::<()>().await;
        });

        let (_stream, attached) = attach(&socket).await.expect("the host answers");
        assert_eq!(attached.generation, 4);
    }

    #[test]
    fn adapter_names_that_differ_only_in_punctuation_get_their_own_paths() {
        let dir = Path::new("/h");
        let dotted = host_paths(dir, "claude.dev", 1);
        let underscored = host_paths(dir, "claude_dev", 1);
        assert_ne!(dotted.socket, underscored.socket);
        assert_eq!(
            host_paths(dir, "claude-acp", 2).socket,
            dir.join("claude-acp.2.sock")
        );
    }
}
