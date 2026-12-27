//! A staged daemon as a process, stopped with everything it started.

use std::fs::File;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const STOP_GRACE: Duration = Duration::from_secs(5);
const POLL: Duration = Duration::from_millis(100);
const LOG_TAIL_LINES: usize = 20;

/// A backend daemon run in a process group of its own, so the supervisor and
/// workers it forks end with it. Dropping it stops the whole group.
#[derive(Debug)]
pub struct Daemon {
    child: Child,
    log: PathBuf,
}

impl Daemon {
    /// Starts `command` as the leader of its own group, its output going to `log`.
    ///
    /// # Errors
    ///
    /// The log cannot be created, or the command does not start.
    pub fn spawn(mut command: Command, log: &Path) -> std::io::Result<Self> {
        let out = File::create(log)?;
        let err = out.try_clone()?;
        let child = command
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(out)
            .stderr(err)
            .spawn()?;
        Ok(Self {
            child,
            log: log.to_path_buf(),
        })
    }

    /// The daemon's process group id.
    #[must_use]
    pub fn pgid(&self) -> u32 {
        self.child.id()
    }

    /// Writes the group id where the runner can stop it if this process is
    /// killed before its drop runs.
    ///
    /// # Errors
    ///
    /// The file cannot be written.
    pub fn announce(&self, path: &Path) -> std::io::Result<()> {
        std::fs::write(path, self.pgid().to_string())
    }

    /// Waits for a listener on loopback `port`; on timeout the error carries
    /// the end of the daemon's log.
    ///
    /// # Errors
    ///
    /// Nothing listened within `timeout`.
    pub fn wait_for_port(&self, port: u16, timeout: Duration) -> Result<(), String> {
        let address = SocketAddr::from(([127, 0, 0, 1], port));
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if TcpStream::connect_timeout(&address, POLL).is_ok() {
                return Ok(());
            }
            std::thread::sleep(POLL);
        }
        Err(format!(
            "nothing listened on {address} within {}s; log tail:\n{}",
            timeout.as_secs(),
            self.log_tail()
        ))
    }

    /// The last lines of the daemon's log.
    #[must_use]
    pub fn log_tail(&self) -> String {
        let log = std::fs::read_to_string(&self.log).unwrap_or_default();
        let lines: Vec<&str> = log.lines().collect();
        lines[lines.len().saturating_sub(LOG_TAIL_LINES)..].join("\n")
    }

    fn signal_group(&self, signal: &str) {
        let _ = Command::new("kill")
            .args([signal, "--", &format!("-{}", self.pgid())])
            .stderr(Stdio::null())
            .status();
    }

    fn group_alive(&self) -> bool {
        group_size(self.pgid()) > 0
    }
}

/// Counted from every process's group id: procps reads `ps -g` as a session or
/// group name, not a process group, unlike BSD `ps`.
#[must_use]
pub fn group_size(pgid: u32) -> usize {
    let wanted = pgid.to_string();
    Command::new("ps")
        .args(["-A", "-o", "pgid="])
        .output()
        .map_or(0, |listed| {
            String::from_utf8_lossy(&listed.stdout)
                .lines()
                .filter(|line| line.trim() == wanted)
                .count()
        })
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.signal_group("-TERM");
        let deadline = Instant::now() + STOP_GRACE;
        while self.group_alive() && Instant::now() < deadline {
            let _ = self.child.try_wait();
            std::thread::sleep(POLL);
        }
        if self.group_alive() {
            self.signal_group("-KILL");
        }
        let _ = self.child.wait();
    }
}

/// A loopback port nothing listened on a moment ago.
///
/// # Errors
///
/// No loopback port can be bound.
pub fn free_port() -> std::io::Result<u16> {
    Ok(TcpListener::bind(("127.0.0.1", 0))?.local_addr()?.port())
}
