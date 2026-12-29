//! One `command` hook as a process: fed the event, held to its timeout, and read by how it
//! ended. It knows nothing of the daemon, so a program with none runs a hook the same way.

use std::path::Path;
use std::process::{Output, Stdio};
use std::time::Duration;

use rustix::process::{Pid, Signal};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::time::Instant;
use uniji_config::{Handler, Hook, HookEvent};

use super::mcp::Servers;

const SOCKET_ENV: &str = "UNIJI_SOCKET";
const HOOK_ENV: &str = "UNIJI_HOOK";

/// How much of a hook's answer is read, in bytes.
pub(super) const OUTPUT_LIMIT: usize = 64 * 1024;

/// How a hook reaches the daemon, and what the daemon reaches for it.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Door<'a> {
    pub(super) socket: Option<&'a Path>,
    /// What marks a request as a hook's, so its title is not read as a person's.
    pub(super) token: Option<&'a str>,
    /// The MCP servers a hook may call, which only a daemon connects to.
    pub(super) servers: Option<&'a Servers>,
}

impl Door<'_> {
    /// The token a hook of `event` is run with.
    pub(super) fn token_of(self, event: HookEvent) -> Option<String> {
        Some(format!("{}.{event}", self.token?))
    }
}

/// How a command that did not fail ended.
pub(super) enum Ended {
    /// Exit 0, with what it printed.
    Answered(String),
    /// Exit 2, with its standard error as the reason.
    Denied(String),
}

pub(super) enum Failure {
    Crashed(String),
    /// An MCP server or a plugin that did not answer, or answered an error.
    Unanswered(String),
    /// Only a daemon runs the handler, and there is none to ask.
    NoDaemon,
    TimedOut(u64),
    BadOutput(String),
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Crashed(detail) => write!(f, "crashed: {detail}"),
            Self::Unanswered(detail) => write!(f, "got no answer: {detail}"),
            Self::NoDaemon => f.write_str("needs a running Uniji daemon, and none answered"),
            Self::TimedOut(seconds) => write!(f, "did not finish in {seconds}s"),
            Self::BadOutput(detail) => write!(f, "gave output Uniji cannot read: {detail}"),
        }
    }
}

/// The deadline `after` from now. A `timeout` the clock cannot hold waits for decades.
pub(crate) fn deadline_in(after: Duration) -> Instant {
    const DECADES: Duration = Duration::from_secs(30 * 365 * 24 * 60 * 60);
    let now = Instant::now();
    now.checked_add(after).unwrap_or_else(|| now + DECADES)
}

/// Where a hook of a session in `cwd` runs. A directory that is gone is logged and the hook runs
/// in the daemon's, since refusing would hold the archive of a session whose directory was deleted.
pub(super) fn still_there(cwd: Option<&Path>, event: HookEvent) -> Option<&Path> {
    cwd.filter(|cwd| {
        let there = cwd.is_dir();
        if !there {
            tracing::warn!(
                %event,
                directory = %cwd.display(),
                "the session's directory is gone, so a hook runs in the daemon's"
            );
        }
        there
    })
}

/// Runs the handler of `hook` that is fed the event, its command or its MCP tool, on `input`.
pub(super) async fn feed(
    hook: &Hook,
    input: &str,
    cwd: Option<&Path>,
    door: Door<'_>,
) -> Result<Ended, Failure> {
    match (hook.handler(), door.servers) {
        (Some(Handler::Command(command)), _) => run(hook, command, input, cwd, door).await,
        (Some(Handler::McpTool(call)), Some(servers)) => {
            Box::pin(servers.call(hook, call, input)).await
        }
        _ => Err(Failure::Crashed("nothing here runs its handler".into())),
    }
}

/// Runs `hook`'s `command` on `input`, in `cwd` when there is one. `door` is how it
/// reaches the daemon.
async fn run(
    hook: &Hook,
    command: &str,
    input: &str,
    cwd: Option<&Path>,
    door: Door<'_>,
) -> Result<Ended, Failure> {
    fed(hook, split(command, cwd)?, input, door).await
}

/// Runs `command` for `hook` on `input`, and reads how it ended.
pub(super) async fn fed(
    hook: &Hook,
    command: tokio::process::Command,
    input: &str,
    door: Door<'_>,
) -> Result<Ended, Failure> {
    let seconds = hook.timeout_seconds();
    let deadline = deadline_in(Duration::from_secs(seconds));
    let ran = output_by(deadline, hook.event, command, input, door).await;
    ended(&ran?.ok_or(Failure::TimedOut(seconds))?)
}

/// What `command` printed and how it ended, fed `input`; `None` when it did not end by
/// `deadline`, and was killed with every process of its group.
pub(super) async fn output_by(
    deadline: Instant,
    event: HookEvent,
    command: tokio::process::Command,
    input: &str,
    door: Door<'_>,
) -> Result<Option<Output>, Failure> {
    let mut child = spawn(event, command, door)?;
    let mut group = Group::of(&child);
    let Ok(ran) = tokio::time::timeout_at(deadline, finish(&mut child, input.as_bytes())).await
    else {
        return Ok(None);
    };
    group.ended();
    ran.map(Some)
}

/// Kills a command's process group unless the command ended first. Dropping the child kills
/// only it, and a shell's own children would go on past a timeout or a withdrawn request.
#[derive(Debug)]
pub(super) struct Group(Option<Pid>);

impl Group {
    pub(super) fn of(child: &tokio::process::Child) -> Self {
        let pid = child.id().and_then(|pid| i32::try_from(pid).ok());
        Self(pid.and_then(Pid::from_raw))
    }

    pub(super) fn ended(&mut self) {
        self.0 = None;
    }
}

impl Drop for Group {
    fn drop(&mut self) {
        if let Some(group) = self.0 {
            let _ = rustix::process::kill_process_group(group, Signal::KILL);
        }
    }
}

fn ended(ran: &Output) -> Result<Ended, Failure> {
    let stderr = String::from_utf8_lossy(&ran.stderr);
    let stderr = stderr.trim();
    match ran.status.code() {
        Some(0) => Ok(Ended::Answered(
            String::from_utf8_lossy(&ran.stdout).trim().to_string(),
        )),
        Some(2) if stderr.is_empty() => Ok(Ended::Denied(
            "the hook exited with 2 and gave no reason".into(),
        )),
        Some(2) => Ok(Ended::Denied(stderr.to_string())),
        Some(code) => Err(Failure::Crashed(format!("exited with {code}: {stderr}"))),
        None => Err(Failure::Crashed("ended by a signal".into())),
    }
}

fn split(command: &str, cwd: Option<&Path>) -> Result<tokio::process::Command, Failure> {
    let words = shell_words::split(command).map_err(|err| Failure::Crashed(err.to_string()))?;
    let Some((program, args)) = words.split_first() else {
        return Err(Failure::Crashed("an empty command".into()));
    };
    let mut command = tokio::process::Command::new(home_expanded(program));
    command.args(args.iter().map(|word| home_expanded(word)));
    if let Some(cwd) = cwd {
        command.current_dir(cwd);
    }
    Ok(command)
}

fn spawn(
    event: HookEvent,
    mut command: tokio::process::Command,
    door: Door<'_>,
) -> Result<tokio::process::Child, Failure> {
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true);
    if let Some(socket) = door.socket {
        command.env(SOCKET_ENV, socket);
    }
    if let Some(token) = door.token_of(event) {
        command.env(HOOK_ENV, token);
    }
    command
        .spawn()
        .map_err(|err| Failure::Crashed(err.to_string()))
}

/// Feeds `input`, reads both outputs and waits, all at once: a command that answers before it
/// has read what it was sent must not wait on a pipe nobody empties.
async fn finish(child: &mut tokio::process::Child, input: &[u8]) -> Result<Output, Failure> {
    let stdin = child.stdin.take();
    let write = async {
        if let Some(mut stdin) = stdin {
            // A command that never reads its input closes the pipe first.
            let _ = stdin.write_all(input).await;
        }
    };
    let ((), (stdout, stdout_over), (stderr, _)) = tokio::join!(
        write,
        read_capped(child.stdout.take()),
        read_capped(child.stderr.take())
    );
    let status = child
        .wait()
        .await
        .map_err(|err| Failure::Crashed(err.to_string()))?;
    // A denial by exit code is read off no output, so a flood of it takes nothing away.
    if stdout_over && status.code() != Some(2) {
        return Err(Failure::BadOutput(format!(
            "more than {OUTPUT_LIMIT} bytes on standard output"
        )));
    }
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

/// Keeps the first [`OUTPUT_LIMIT`] bytes and drains the rest unread, so the command never
/// blocks on a full pipe; says whether anything was left over.
async fn read_capped(reader: Option<impl AsyncRead + Unpin>) -> (Vec<u8>, bool) {
    let Some(mut reader) = reader else {
        return (Vec::new(), false);
    };
    let mut kept = Vec::new();
    let _ = (&mut reader)
        .take(OUTPUT_LIMIT as u64)
        .read_to_end(&mut kept)
        .await;
    let rest = tokio::io::copy(&mut reader, &mut tokio::io::sink())
        .await
        .unwrap_or(0);
    (kept, rest > 0)
}

fn home_expanded(word: &str) -> String {
    let rest = if word == "~" {
        Some("")
    } else {
        word.strip_prefix("~/")
    };
    match (rest, dirs::home_dir()) {
        (Some(rest), Some(home)) => home.join(rest).to_string_lossy().into_owned(),
        _ => word.to_string(),
    }
}
