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
    /// The connect failed for a reason that says nothing of the host, such as fd
    /// exhaustion or a permission, so whether one listens is unknown.
    CannotConnect(String),
}

fn connect_error(error: &std::io::Error) -> Unreachable {
    let not_a_socket = error.raw_os_error() == Some(rustix::io::Errno::NOTSOCK.raw_os_error());
    match error.kind() {
        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused => {
            Unreachable::NoListener
        }
        _ if not_a_socket => Unreachable::NoListener,
        _ => Unreachable::CannotConnect(error.to_string()),
    }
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
    let ack = crate::host_ack::ack_path(&paths.socket);
    match std::fs::remove_file(&ack) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            return Err(error).with_context(|| {
                format!(
                    "removing a previous host's acknowledgement {}",
                    ack.display()
                )
            });
        }
        _ => {}
    }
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
/// [`Unreachable::NoListener`] when nothing listens on `socket`,
/// [`Unreachable::NoAnswer`] when the host does not reply to the attach within
/// [`ATTACH_TIMEOUT`] or replies with something else, and
/// [`Unreachable::CannotConnect`] when the connect fails for any other reason.
pub async fn attach(socket: &Path) -> Result<(UnixStream, Attached), Unreachable> {
    let mut stream = UnixStream::connect(socket)
        .await
        .map_err(|error| connect_error(&error))?;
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
/// [`Unreachable::NoListener`] when the status socket has no listener,
/// [`Unreachable::NoAnswer`] when it gives no status within [`ATTACH_TIMEOUT`], and
/// [`Unreachable::CannotConnect`] when the connect fails for any other reason.
pub async fn status(socket: &Path) -> Result<HostStatus, Unreachable> {
    let mut stream = UnixStream::connect(crate::status_path(socket))
        .await
        .map_err(|error| connect_error(&error))?;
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

/// Ends the host at `socket` and removes its files, answering whether neither the
/// host nor its adapter is left running. The pid file is trusted only for a socket
/// something answered on: a host on another wire version answers `attach` alone.
/// A host `ps` cannot tell from a recycled pid is left alone, files and all.
pub async fn stop_and_wait(socket: &Path, grace: Duration) -> bool {
    stop_and_wait_reading(socket, grace, "ps").await
}

async fn stop_and_wait_reading(socket: &Path, grace: Duration, ps: &str) -> bool {
    let answered = status(socket).await.is_ok() || attach(socket).await.is_ok();
    let pid = match live_pid(socket) {
        Some(pid) if answered => Some(pid),
        Some(pid) => match serves(ps, pid, socket).await {
            Some(true) => Some(pid),
            Some(false) => None,
            None => return false,
        },
        None => None,
    };
    let mut adapters_unknown = false;
    if let Some(pid) = pid {
        signal(pid, rustix::process::Signal::TERM);
        let deadline = tokio::time::Instant::now() + grace;
        while is_alive(pid) && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if is_alive(pid) {
            match children(ps, pid).await {
                Some(adapters) => adapters.into_iter().for_each(kill_group),
                None => adapters_unknown = true,
            }
            signal(pid, rustix::process::Signal::KILL);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    remove_host_files(socket);
    !adapters_unknown && !pid.is_some_and(is_alive)
}

/// Whether `pid` is the `uniji agent-host serve` bound to `socket`, for a
/// host too wedged to answer, so a recycled pid is never signalled; `None` when
/// `ps` cannot run.
async fn serves(ps: &str, pid: u32, socket: &Path) -> Option<bool> {
    let output = Command::new(ps)
        .args(["-o", "command=", "-p", &pid.to_string()])
        .output()
        .await
        .ok()?;
    let command = String::from_utf8_lossy(&output.stdout);
    Some(command.contains("agent-host serve") && command.contains(&*socket.to_string_lossy()))
}

/// `None` when `ps` gives no process table.
async fn children(ps: &str, parent: u32) -> Option<Vec<u32>> {
    let output = Command::new(ps)
        .args(["-A", "-o", "pid=,ppid="])
        .output()
        .await
        .ok()
        .filter(|output| output.status.success())?;
    let children = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace().map(str::parse::<u32>);
            match (fields.next(), fields.next()) {
                (Some(Ok(pid)), Some(Ok(owner))) if owner == parent => Some(pid),
                _ => None,
            }
        })
        .collect();
    Some(children)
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

    const NO_PS: &str = "/nonexistent/ps";

    /// A process that outlives a TERM, reparented away so its end is reaped at once.
    fn stubborn_process() -> u32 {
        let output = std::process::Command::new("sh")
            .args([
                "-c",
                r#"(trap "" TERM; exec sleep 30) >/dev/null 2>&1 & echo $!"#,
            ])
            .output()
            .expect("sh runs");
        String::from_utf8_lossy(&output.stdout)
            .trim()
            .parse()
            .expect("a pid")
    }

    fn host_at(dir: &Path, pid: u32) -> PathBuf {
        let socket = dir.join("stub.1.sock");
        std::fs::write(crate::pid_path(&socket), pid.to_string()).expect("a pid file");
        socket
    }

    fn answer_status(socket: &Path, pid: u32) {
        let listener = tokio::net::UnixListener::bind(crate::status_path(socket)).expect("binds");
        let status = serde_json::json!({
            "wireVersion": 3, "adapter": "stub", "generation": 1, "command": [], "pid": pid,
            "attached": false, "idleExitInSecs": null, "sessions": [], "turns": [], "asking": [],
        });
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let _ = stream.write_all(format!("{status}\n").as_bytes()).await;
            }
        });
    }

    #[tokio::test]
    async fn a_silent_host_ps_cannot_vouch_for_is_left_running_and_reported() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pid = stubborn_process();
        let socket = host_at(dir.path(), pid);

        let stopped = stop_and_wait_reading(&socket, Duration::ZERO, NO_PS).await;

        let alive = is_alive(pid);
        signal(pid, rustix::process::Signal::KILL);
        assert!(!stopped, "reported stopped");
        assert!(alive, "an unverified pid was signalled");
        assert!(
            crate::pid_path(&socket).exists(),
            "the host's files were removed"
        );
    }

    #[tokio::test]
    async fn a_forced_stop_without_the_process_table_does_not_report_the_adapter_ended() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pid = stubborn_process();
        let socket = host_at(dir.path(), pid);
        answer_status(&socket, pid);

        let stopped = stop_and_wait_reading(&socket, Duration::from_millis(200), NO_PS).await;

        signal(pid, rustix::process::Signal::KILL);
        assert!(
            !stopped,
            "reported stopped with its adapter's group unknown"
        );
    }

    #[tokio::test]
    async fn a_socket_refused_to_this_process_is_not_read_as_a_host_gone() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("stub.1.sock");
        let _listener = tokio::net::UnixListener::bind(&socket).expect("binds");
        std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o000))
            .expect("the socket is closed to this process");
        let attached = attach(&socket).await.map(|(_, attached)| attached);
        assert!(
            matches!(attached, Err(Unreachable::CannotConnect(_))),
            "{attached:?}"
        );
    }

    #[tokio::test]
    async fn a_launch_refuses_a_previous_acknowledgement_it_cannot_remove() {
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = host_paths(dir.path(), "stub", 1);
        let ack = crate::host_ack::ack_path(&paths.socket);
        std::fs::create_dir_all(ack.join("held")).expect("an ack that is no file");
        let error = launch_host(
            Path::new("/nonexistent/uniji"),
            &paths,
            &[],
            &[],
            Duration::from_secs(1),
            str::to_owned,
        )
        .await
        .expect_err("the launch is refused");
        assert!(
            format!("{error:#}").contains("acknowledgement"),
            "{error:#}"
        );
    }

    #[tokio::test]
    async fn a_launch_leaves_the_hosts_dir_to_its_user_alone() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().expect("tempdir");
        let hosts = dir.path().join("hosts");
        std::fs::create_dir(&hosts).expect("a hosts dir");
        std::fs::set_permissions(&hosts, std::fs::Permissions::from_mode(0o755)).expect("opened");
        let _ = launch_host(
            Path::new("/nonexistent/uniji"),
            &host_paths(&hosts, "stub", 1),
            &[],
            &[],
            Duration::from_secs(1),
            str::to_owned,
        )
        .await;
        let mode = std::fs::metadata(&hosts)
            .expect("kept")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o700);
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
