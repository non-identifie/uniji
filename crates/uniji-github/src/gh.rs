//! GitHub, through the `gh` command line. The plugin keeps no token.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::Deserialize;
use tokio::io::{AsyncBufReadExt as _, AsyncRead, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::digest::log_end;
use crate::ignored::Ignored;
use crate::pull_request::PullRequest;
use crate::reading::{self, Glance, Reading};

/// The variables `gh` takes a token from before its own login.
/// <https://cli.github.com/manual/gh_help_environment>
const TOKENS: [&str; 4] = [
    "GH_TOKEN",
    "GITHUB_TOKEN",
    "GH_ENTERPRISE_TOKEN",
    "GITHUB_ENTERPRISE_TOKEN",
];
const IN_A_PATH: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.');
const LONGEST_CALL: Duration = Duration::from_secs(60);
const EVENTS: &str = "com.github.pull_request.review.submitted.v1,\
com.github.pull_request.comment.created.v1,\
com.github.pull_request.state.changed.v1,\
com.github.pull_request.head.changed.v1,\
com.github.pull_request.merge_conflict.v1,\
com.github.pull_request.check_suite.status.changed.v1";
/// Runs its arguments until they end or this process does, whose end closes the pipe `cat` reads:
/// `gh event listen` would outlive a plugin that was killed.
const UNTIL_WE_END: &str = "exec 3<&0; \"$@\" 3<&- & child=$!; \
{ cat <&3; kill $child; } >/dev/null 2>&1 & exec 3<&-; wait $child";

/// Whose login `gh` acts under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Login {
    /// The one `gh auth login` made, which GitHub sends events to.
    Own,
    /// The token in the environment, which can only read.
    Environment,
}

#[derive(Clone)]
pub(crate) struct Gh {
    program: PathBuf,
    /// The tokens the environment holds.
    tokens: Vec<(String, String)>,
}

impl std::fmt::Debug for Gh {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Gh")
            .field("program", &self.program)
            .finish_non_exhaustive()
    }
}

impl Gh {
    pub(crate) fn new(program: &Path, tokens: Vec<(String, String)>) -> Self {
        Self {
            program: program.to_path_buf(),
            tokens,
        }
    }

    /// The `gh` on the path, with this process's environment.
    pub(crate) fn installed() -> Self {
        let held = |name: &str| Some((name.to_string(), std::env::var(name).ok()?));
        let tokens = TOKENS.into_iter().filter_map(held).collect();
        Self::new(Path::new("gh"), tokens)
    }

    /// The login to use: the environment's only where `gh`'s own cannot be read, such as with
    /// the keychain locked.
    pub(crate) async fn login(&self, host: &str) -> Login {
        if self.tokens.is_empty() {
            return Login::Own;
        }
        let args = ["auth", "token", "--hostname", host];
        match self.run(Login::Own, &args).await {
            Ok(_) => Login::Own,
            Err(_) => Login::Environment,
        }
    }

    pub(crate) async fn read(
        &self,
        login: Login,
        of: &PullRequest,
        ignored: &Ignored,
    ) -> Result<(Reading, Glance)> {
        let answer = self
            .run(
                login,
                &[
                    "api",
                    "graphql",
                    "--hostname",
                    of.host(),
                    "-f",
                    &format!("query={}", reading::QUERY),
                    "-f",
                    &format!("owner={}", of.owner()),
                    "-f",
                    &format!("repo={}", of.repo()),
                    "-F",
                    &format!("number={}", of.number()),
                ],
            )
            .await?;
        reading::read(&answer, ignored).with_context(|| format!("reading {of}"))
    }

    /// Whether `person` may write to the pull request's repository, and is one.
    pub(crate) async fn may_write(
        &self,
        login: Login,
        of: &PullRequest,
        person: &str,
    ) -> Result<bool> {
        let path = format!("collaborators/{}/permission", encoded(person));
        let access: Access = serde_json::from_slice(&self.rest(login, of, &path, &[]).await?)?;
        Ok(matches!(access.permission.as_str(), "admin" | "write") && access.user.kind != "Bot")
    }

    /// The files changed both by the pull request at `head` and by its base since they parted.
    pub(crate) async fn both_changed(
        &self,
        login: Login,
        of: &PullRequest,
        base: &str,
        head: &str,
    ) -> Result<Vec<String>> {
        let base = encoded(base);
        let changed = async |from: &str, to: &str| -> Result<Vec<String>> {
            let path = format!("compare/{from}...{to}");
            let names = ["--jq", ".files[].filename"];
            let listed = self.rest(login, of, &path, &names).await?;
            let listed = String::from_utf8(listed)?;
            Ok(listed.lines().map(str::to_string).collect())
        };
        let (ours, theirs) = tokio::try_join!(changed(&base, head), changed(head, &base))?;
        Ok(ours
            .into_iter()
            .filter(|file| theirs.contains(file))
            .collect())
    }

    /// The end of a failed job's log.
    pub(crate) async fn log(
        &self,
        login: Login,
        of: &PullRequest,
        job: u64,
    ) -> Result<Option<String>> {
        let repo = format!("{}/{}/{}", of.host(), of.owner(), of.repo());
        let job = job.to_string();
        let args = ["run", "view", "--job", &job, "--log-failed", "-R", &repo];
        let log = self.run(login, &args).await?;
        Ok(log_end(&String::from_utf8_lossy(&log)))
    }

    /// Starts listening to the pull request's events.
    pub(crate) fn listen(&self, to: &PullRequest) -> Result<Listener> {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", UNTIL_WE_END, "sh"]).arg(&self.program);
        command.args(["event", "listen", "--follow", "--event", EVENTS]);
        command.args(["--resource", &to.to_string()]);
        self.log_in(&mut command, Login::Own);
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("starting `gh event listen`")?;
        let (events, received) = mpsc::unbounded_channel();
        if let Some(stdout) = child.stdout.take() {
            pass_on(stdout, events.clone(), |_| Heard::Event);
        }
        if let Some(stderr) = child.stderr.take() {
            pass_on(stderr, events, Heard::Status);
        }
        Ok(Listener {
            _held_open: child.stdin.take(),
            child,
            received,
            said: String::new(),
            since: Instant::now(),
        })
    }

    async fn rest(
        &self,
        login: Login,
        of: &PullRequest,
        path: &str,
        more: &[&str],
    ) -> Result<Vec<u8>> {
        let path = format!("repos/{}/{}/{path}", of.owner(), of.repo());
        let mut args = vec!["api", "--hostname", of.host(), &path];
        args.extend(more);
        self.run(login, &args).await
    }

    async fn run(&self, login: Login, args: &[&str]) -> Result<Vec<u8>> {
        let mut command = Command::new(&self.program);
        command.args(args).stdin(Stdio::null()).kill_on_drop(true);
        self.log_in(&mut command, login);
        let what = args.iter().take(2).copied().collect::<Vec<_>>().join(" ");
        let ran = tokio::time::timeout(LONGEST_CALL, command.output())
            .await
            .with_context(|| format!("`gh {what}` took over {}s", LONGEST_CALL.as_secs()))?
            .with_context(|| format!("running `gh {what}`"))?;
        if !ran.status.success() {
            let said = String::from_utf8_lossy(&ran.stderr);
            bail!("`gh {what}` failed: {}", said.trim());
        }
        Ok(ran.stdout)
    }

    fn log_in(&self, command: &mut Command, login: Login) {
        for name in TOKENS {
            command.env_remove(name);
        }
        if login == Login::Environment {
            command.envs(self.tokens.iter().map(|(name, token)| (name, token)));
        }
    }
}

#[derive(Deserialize)]
struct Access {
    permission: String,
    user: AccessUser,
}

#[derive(Deserialize)]
struct AccessUser {
    #[serde(rename = "type")]
    kind: String,
}

fn encoded(text: &str) -> String {
    utf8_percent_encode(text, IN_A_PATH).to_string()
}

#[derive(Debug)]
enum Heard {
    Event,
    /// A line for the person, such as the one saying that the events start now.
    Status(String),
}

fn pass_on(
    from: impl AsyncRead + Unpin + Send + 'static,
    to: mpsc::UnboundedSender<Heard>,
    heard: impl Fn(String) -> Heard + Send + 'static,
) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(from).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if to.send(heard(line)).is_err() {
                return;
            }
        }
    });
}

/// A running `gh event listen`, which ends when this is dropped.
#[derive(Debug)]
pub(crate) struct Listener {
    _held_open: Option<ChildStdin>,
    child: Child,
    received: mpsc::UnboundedReceiver<Heard>,
    said: String,
    since: Instant,
}

impl Listener {
    /// Waits for a reason to read the pull request again. Once the listener has ended, what it
    /// said last.
    pub(crate) async fn heard(&mut self) -> Result<(), String> {
        let Some(mut heard) = self.received.recv().await else {
            let _ = self.child.wait().await;
            return Err(std::mem::take(&mut self.said));
        };
        loop {
            if let Heard::Status(said) = heard {
                self.said = said;
            }
            match self.received.try_recv() {
                Ok(next) => heard = next,
                Err(_) => return Ok(()),
            }
        }
    }

    pub(crate) fn lived(&self) -> Duration {
        self.since.elapsed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn printing_it_shows_no_token() {
        let tokens = vec![("GH_TOKEN".to_string(), "ghp_secret".to_string())];
        let printed = format!("{:?}", Gh::new(Path::new("gh"), tokens));
        assert_eq!(printed, "Gh { program: \"gh\", .. }");
    }
}
