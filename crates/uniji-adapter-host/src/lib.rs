//! The adapter host: the process that holds one adapter outside the daemon's
//! process tree and relays its stdio over a Unix socket.
//!
//! [`run`] is the host's two stages, which `uniji agent-host` starts. [`attach`] is
//! the handshake a daemon opens the host's connection with, [`hosted`] the daemon's
//! side of starting and reaching a host, and [`host_ack`] what the daemon tells the
//! host it has kept, so a daemon that restarts mid-turn is replayed only what it missed.
//!
//! Each host has a socket and a log under the daemon's hosts directory, one per
//! adapter and launch:
//!
//! ```
//! use std::path::Path;
//!
//! let paths = uniji_adapter_host::hosted::host_paths(Path::new("/tmp/hosts"), "claude", 3);
//! assert_eq!(paths.socket, Path::new("/tmp/hosts/claude.3.sock"));
//! assert_eq!(paths.log, Path::new("/tmp/hosts/claude.3.log"));
//! ```

pub mod attach;
pub mod host_ack;
pub mod hosted;
pub(crate) mod ledger;
pub(crate) mod lock;
pub(crate) mod relay;
pub(crate) mod replay;
#[cfg(feature = "testing")]
pub mod testing;

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::oneshot;

use crate::attach::{ADAPTER_ENV, GENERATION_ENV, HostIdentity};
use crate::lock::PathLock;
use crate::relay::{DRAIN_TIMEOUT, HostEnd, HostListeners, RelayTiming, SOCKET_CHECK, relay};

const SOCKET_MODE: u32 = 0o600;
pub(crate) const READY_LINE: &str = "ready";
pub(crate) const READY_TIMEOUT: Duration = Duration::from_secs(10);
const LOG_TAIL_LINES: usize = 20;
/// What a host's log and its rolled-over copy may hold together.
const LOG_CAP: u64 = 256 * 1024;
/// How long an orphaned host waits for a daemon before ending its adapter.
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(600);
/// How long a host waits for its path's previous host to finish exiting.
/// Under [`READY_TIMEOUT`], so `launch` reports the refusal rather than a timeout.
const PATH_LOCK_WAIT: Duration = Duration::from_secs(8);

/// Which half of an adapter host's two-step start a process runs.
#[derive(Debug)]
#[non_exhaustive]
pub enum HostStage {
    /// Starts the serving half detached and returns once it listens.
    Launch(StageArgs),
    /// Holds the adapter and relays its stdio.
    Serve(StageArgs),
}

/// What a host stage needs to start or serve one adapter.
#[derive(Clone, Debug)]
pub struct StageArgs {
    /// The Unix socket the host listens on.
    pub socket: PathBuf,
    /// The file the host's log is written to.
    pub log: PathBuf,
    /// The adapter's program and arguments.
    pub command: Vec<String>,
    /// How long the host waits for a daemon once orphaned.
    pub idle_timeout: Duration,
}

/// Runs one stage of an adapter host.
///
/// # Errors
///
/// When the host's log or socket cannot be created, the adapter cannot be spawned, or the
/// serving half does not report ready in time.
pub async fn run(stage: HostStage) -> Result<()> {
    match stage {
        HostStage::Launch(args) => launch(args).await,
        HostStage::Serve(args) => serve(args).await,
    }
}

/// Where a host records the process id of its serving half.
pub fn pid_path(socket: &Path) -> PathBuf {
    suffixed(socket, ".pid")
}

/// Where a host answers `uniji agent-host list` without displacing its daemon.
pub fn status_path(socket: &Path) -> PathBuf {
    suffixed(socket, ".status")
}

fn suffixed(socket: &Path, suffix: &str) -> PathBuf {
    let mut path = OsString::from(socket.as_os_str());
    path.push(suffix);
    PathBuf::from(path)
}

/// Starts `serve` and returns once it listens, so `serve` outlives this
/// process and is reparented to init.
async fn launch(args: StageArgs) -> Result<()> {
    let log = open_append(&args.log)
        .with_context(|| format!("creating host log {}", args.log.display()))?;
    let uniji = std::env::current_exe().context("locating the uniji binary")?;
    let (program, words) = serve_argv(&uniji, &args, systemd_scope_tag());
    let mut serve = Command::new(program)
        .args(words)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(log)
        .spawn()
        .context("spawning the agent host")?;
    let stdout = serve
        .stdout
        .take()
        .ok_or_else(|| anyhow!("the agent host has no stdout"))?;
    let mut line = String::new();
    let mut reader = BufReader::new(stdout);
    let read = tokio::time::timeout(READY_TIMEOUT, reader.read_line(&mut line));
    match read.await {
        Ok(Ok(_)) if line.trim_end() == READY_LINE => Ok(()),
        _ => Err(anyhow!(
            "the agent host at {} did not start:\n{}",
            args.socket.display(),
            log_tail(&args.log)
        )),
    }
}

/// Stopping a systemd user unit kills its whole control group, so under one
/// `serve` runs in a scope of its own; `setsid` alone does not leave the group.
/// Returns the daemon's pid, which keeps two daemons' scope names apart.
fn systemd_scope_tag() -> Option<u32> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let cgroup = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    in_user_unit(&cgroup).then(std::os::unix::process::parent_id)
}

/// `INVOCATION_ID` alone also marks system units and everything they start,
/// where `systemd-run --user` has no manager to reach.
fn in_user_unit(cgroup: &str) -> bool {
    cgroup.contains("/user@")
}

fn serve_argv(uniji: &Path, stage: &StageArgs, scope_tag: Option<u32>) -> (PathBuf, Vec<OsString>) {
    let mut words: Vec<OsString> = vec![
        "agent-host".into(),
        "serve".into(),
        "--socket".into(),
        stage.socket.clone().into(),
        "--log".into(),
        stage.log.clone().into(),
        "--idle-timeout".into(),
        stage.idle_timeout.as_secs().to_string().into(),
        "--".into(),
    ];
    words.extend(stage.command.iter().map(OsString::from));
    let Some(tag) = scope_tag else {
        return (uniji.to_path_buf(), words);
    };
    let stem = stage
        .socket
        .file_stem()
        .map(|stem| stem.to_string_lossy().into_owned())
        .unwrap_or_default();
    let mut scoped: Vec<OsString> = ["--user", "--scope", "--quiet", "--collect"]
        .into_iter()
        .map(OsString::from)
        .collect();
    scoped.push(format!("--unit=uniji-host-{tag}-{stem}").into());
    scoped.push(uniji.into());
    scoped.extend(words);
    (PathBuf::from("systemd-run"), scoped)
}

/// Removes the host's socket and pid file however `serve` ends, unless a
/// replacement host has taken the path since: its pid is in the file then.
/// Holds the path's lock until they are gone.
struct HostFiles<'a> {
    socket: &'a Path,
    keep: bool,
    _lock: PathLock,
}

impl HostFiles<'_> {
    /// For a host whose socket was replaced: what its paths hold may be a
    /// successor's, mid-start, before its pid file names it.
    fn leave(mut self) {
        self.keep = true;
    }
}

impl Drop for HostFiles<'_> {
    fn drop(&mut self) {
        let pid = pid_path(self.socket);
        let ours = std::fs::read_to_string(&pid)
            .is_ok_and(|text| text.trim() == std::process::id().to_string());
        if ours && !self.keep {
            let _ = std::fs::remove_file(self.socket);
            let _ = std::fs::remove_file(status_path(self.socket));
            let _ = std::fs::remove_file(pid);
        }
    }
}

async fn serve(args: StageArgs) -> Result<()> {
    rustix::process::setsid().context("leaving the launcher's session")?;
    // Before the pid file: a SIGTERM sent off it must find the handler, or
    // the default action ends the host with its files and adapter left behind.
    let terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .context("listening for SIGTERM")?;
    let socket = &args.socket;
    let lock = PathLock::acquire(socket, PATH_LOCK_WAIT).await?;
    let listeners =
        HostListeners::bind(socket).with_context(|| format!("binding {}", socket.display()))?;
    let files = HostFiles {
        socket,
        keep: false,
        _lock: lock,
    };
    std::fs::write(pid_path(socket), std::process::id().to_string())
        .context("writing the host's pid file")?;

    let (program, rest) = args
        .command
        .split_first()
        .ok_or_else(|| anyhow!("the agent command is empty"))?;
    let (stderr_reader, stderr_writer) =
        std::io::pipe().context("opening the agent's stderr pipe")?;
    let mut stderr = Some(keep_log(stderr_reader, args.log.clone())?);
    let mut adapter = Command::new(program)
        .args(rest)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(stderr_writer)
        .process_group(0)
        .spawn()
        .with_context(|| format!("spawning agent {program}"))?;
    let group = adapter
        .id()
        .and_then(|pid| rustix::process::Pid::from_raw(pid.cast_signed()));
    let identity = identity_from_env(&args.command);
    let relayed = relay_adapter(
        &listeners,
        &mut adapter,
        &mut stderr,
        terminate,
        identity,
        &args,
    )
    .await;
    // The adapter's own children share its group, so this reaches what the
    // adapter started as well as the adapter.
    if let Some(group) = group {
        let _ = rustix::process::kill_process_group(group, rustix::process::Signal::KILL);
    }
    if let Some(stderr) = stderr {
        let _ = tokio::time::timeout(DRAIN_TIMEOUT, stderr).await;
    }
    let replaced = std::fs::symlink_metadata(socket).is_ok();
    if replaced && matches!(relayed, Ok(HostEnd::Unreachable)) {
        files.leave();
    }
    relayed.map(|_| ())
}

/// Appends the adapter's stderr to `log` on a thread of its own, rolling it
/// over to `<log>.1` past half of [`LOG_CAP`], so the two files together stay
/// under it. The receiver resolves once the adapter's stderr closes.
fn keep_log(stderr: std::io::PipeReader, log: PathBuf) -> Result<oneshot::Receiver<()>> {
    let (done, kept) = oneshot::channel();
    std::thread::Builder::new()
        .name("host-log".into())
        .spawn(move || {
            append_log(stderr, &log);
            drop(done);
        })
        .context("starting the host's log writer")?;
    Ok(kept)
}

/// Reads `stderr` to its end whatever becomes of the log: a reader that stopped
/// would close the adapter's stderr, and its next write would end it.
fn append_log(stderr: impl std::io::Read, log: &Path) {
    use std::io::{BufRead as _, Write as _};
    let rolled = rolled_path(log);
    let mut reader = std::io::BufReader::new(stderr);
    let mut line = Vec::new();
    let mut written = std::fs::metadata(log).map_or(0, |meta| meta.len());
    let mut file = open_append(log).ok();
    while reader
        .read_until(b'\n', &mut line)
        .is_ok_and(|read| read > 0)
    {
        if written + line.len() as u64 > LOG_CAP / 2 {
            file = roll_log(log, &rolled).ok();
            written = 0;
        }
        if let Some(open) = &mut file
            && open.write_all(&line).is_err()
        {
            file = None;
        }
        written += line.len() as u64;
        line.clear();
    }
}

/// Moves `log` to `rolled`, or empties it when it cannot be moved, so it stays bounded.
fn roll_log(log: &Path, rolled: &Path) -> std::io::Result<std::fs::File> {
    let moved = std::fs::rename(log, rolled);
    let file = open_append(log)?;
    if moved.is_err() {
        file.set_len(0)?;
    }
    Ok(file)
}

fn open_append(log: &Path) -> std::io::Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log)
}

fn rolled_path(log: &Path) -> PathBuf {
    let mut path = OsString::from(log.as_os_str());
    path.push(".1");
    PathBuf::from(path)
}

pub(crate) fn remove_log(log: &Path) {
    let _ = std::fs::remove_file(log);
    let _ = std::fs::remove_file(rolled_path(log));
}

async fn relay_adapter(
    listeners: &HostListeners,
    adapter: &mut tokio::process::Child,
    stderr: &mut Option<oneshot::Receiver<()>>,
    mut terminate: tokio::signal::unix::Signal,
    identity: HostIdentity,
    args: &StageArgs,
) -> Result<HostEnd> {
    let to_adapter = adapter
        .stdin
        .take()
        .ok_or_else(|| anyhow!("the agent has no stdin"))?;
    let from_adapter = adapter
        .stdout
        .take()
        .ok_or_else(|| anyhow!("the agent has no stdout"))?;
    {
        use std::io::Write as _;
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "{READY_LINE}")?;
        stdout.flush()?;
    }
    let timing = RelayTiming {
        replay_cap: crate::replay::REPLAY_CAP_BYTES,
        first_attach: READY_TIMEOUT,
        idle: args.idle_timeout,
        socket_check: SOCKET_CHECK,
    };
    let exited = async {
        let status = adapter.wait().await.ok();
        if let Some(kept) = stderr.as_mut()
            && tokio::time::timeout(DRAIN_TIMEOUT, kept).await.is_ok()
        {
            *stderr = None;
        }
        status
    };
    tokio::select! {
        ended = relay(listeners, from_adapter, to_adapter, exited, identity, timing) => ended,
        _ = terminate.recv() => Ok(HostEnd::Stopped),
    }
}

fn identity_from_env(command: &[String]) -> HostIdentity {
    HostIdentity {
        adapter: std::env::var(ADAPTER_ENV).unwrap_or_default(),
        generation: std::env::var(GENERATION_ENV)
            .ok()
            .and_then(|generation| generation.parse().ok())
            .unwrap_or_default(),
        command: command.to_vec(),
    }
}

pub(crate) fn log_tail(log: &Path) -> String {
    let read = |path: &Path| {
        std::fs::read(path)
            .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
            .unwrap_or_default()
    };
    let text = read(&rolled_path(log)) + &read(log);
    let lines: Vec<&str> = text.lines().collect();
    lines[lines.len().saturating_sub(LOG_TAIL_LINES)..].join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Counted<R> {
        read: R,
        bytes: std::rc::Rc<std::cell::Cell<usize>>,
    }

    impl<R: std::io::Read> std::io::Read for Counted<R> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let read = self.read.read(buf)?;
            self.bytes.set(self.bytes.get() + read);
            Ok(read)
        }
    }

    fn stderr_lines(bytes: u64) -> Vec<u8> {
        let line = b"an adapter's error line, long enough to fill the log soon\n";
        line.iter()
            .copied()
            .cycle()
            .take(usize::try_from(bytes).unwrap_or(usize::MAX))
            .collect()
    }

    #[test]
    fn a_log_that_cannot_be_written_still_drains_the_adapters_stderr() {
        let dir = tempfile::tempdir().expect("tempdir");
        let stderr = stderr_lines(4096);
        let bytes = std::rc::Rc::default();
        let counted = Counted {
            read: stderr.as_slice(),
            bytes: std::rc::Rc::clone(&bytes),
        };
        append_log(counted, &dir.path().join("missing").join("stub.1.log"));
        assert_eq!(bytes.get(), stderr.len());
    }

    #[test]
    fn a_log_that_cannot_be_rolled_over_stays_bounded() {
        let dir = tempfile::tempdir().expect("tempdir");
        let log = dir.path().join("stub.1.log");
        std::fs::create_dir_all(rolled_path(&log).join("held")).expect("a roll that fails");
        append_log(stderr_lines(LOG_CAP * 2).as_slice(), &log);
        let kept = std::fs::metadata(&log).expect("the log").len();
        assert!(kept <= LOG_CAP / 2, "{kept} bytes kept");
    }

    fn stage() -> StageArgs {
        StageArgs {
            socket: PathBuf::from("/h/claude.3.sock"),
            log: PathBuf::from("/h/claude.3.log"),
            command: vec!["npx".into(), "claude-acp".into()],
            idle_timeout: Duration::from_secs(600),
        }
    }

    fn words(argv: &[OsString]) -> Vec<&str> {
        argv.iter()
            .map(|word| word.to_str().unwrap_or("?"))
            .collect()
    }

    #[test]
    fn only_a_user_manager_unit_counts_as_under_systemd() {
        let user = "0::/user.slice/user-1000.slice/user@1000.service/app.slice/uniji.service\n";
        let system = "0::/system.slice/actions.runner.service\n";
        assert!(in_user_unit(user));
        assert!(!in_user_unit(system));
        assert!(!in_user_unit(""));
    }

    #[test]
    fn serve_argv_is_bare_outside_systemd() {
        let (program, argv) = serve_argv(Path::new("/bin/uniji"), &stage(), None);
        assert_eq!(program, PathBuf::from("/bin/uniji"));
        assert_eq!(
            words(&argv),
            [
                "agent-host",
                "serve",
                "--socket",
                "/h/claude.3.sock",
                "--log",
                "/h/claude.3.log",
                "--idle-timeout",
                "600",
                "--",
                "npx",
                "claude-acp",
            ]
        );
    }

    #[test]
    fn serve_argv_scopes_serve_under_systemd() {
        let (program, argv) = serve_argv(Path::new("/bin/uniji"), &stage(), Some(4242));
        assert_eq!(program, PathBuf::from("systemd-run"));
        assert_eq!(
            words(&argv),
            [
                "--user",
                "--scope",
                "--quiet",
                "--collect",
                "--unit=uniji-host-4242-claude.3",
                "/bin/uniji",
                "agent-host",
                "serve",
                "--socket",
                "/h/claude.3.sock",
                "--log",
                "/h/claude.3.log",
                "--idle-timeout",
                "600",
                "--",
                "npx",
                "claude-acp",
            ]
        );
    }
}
