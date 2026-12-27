//! `uniji session start --at`: a one-off croniji job that runs `uniji session start` then.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
use std::time::Duration;

use anyhow::{Context, Result};
use serde::Deserialize;
use tokio::io::AsyncWrite;
use uniji_config::Instance;
use uniji_config::layers::Setting;

use super::{Env, StartRequest, write};
use crate::document::{self, Scheduled, StartedLater};
use crate::exit::{ExitKind, Failure};

const CRONIJI: &str = "croniji";
const ANSWER_WAIT: Duration = Duration::from_secs(30);

/// Has croniji start what `request` asks for at `at`, a time only croniji reads.
///
/// # Errors
///
/// When the request has no prompt, croniji is missing, or it refuses the job.
pub(crate) async fn schedule(
    at: &str,
    request: &StartRequest,
    instance: &Instance,
    env: Env<'_>,
) -> Result<StartedLater> {
    if request
        .prompt
        .as_deref()
        .is_none_or(|prompt| prompt.trim().is_empty())
    {
        return Err(Failure::error(
            ExitKind::Usage,
            "a session started later needs a prompt",
        ));
    }
    let path = env("PATH").unwrap_or_default();
    let croniji =
        uniji_daemon::preflight::resolve_program_on(CRONIJI, path.as_ref()).ok_or_else(|| {
            Failure::error(
                ExitKind::Failed,
                "croniji, which starts a session later, is not on PATH: install it, then run \
                 `croniji service install`",
            )
        })?;
    let job = Job {
        at,
        request,
        data_dir: instance.unresolved_data_dir(),
        settings: uniji_config::layers::command_line(),
        config_home: env("XDG_CONFIG_HOME"),
        program: stable_program(
            &path,
            &uniji_daemon::restart::running_binary().context("locating the uniji binary")?,
        )?,
    };
    let adding = tokio::process::Command::new(croniji)
        .args(job.arguments())
        .env("PATH", &path)
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    let added = tokio::time::timeout(ANSWER_WAIT, adding)
        .await
        .map_err(|_| {
            Failure::error(
                ExitKind::TimedOut,
                "croniji did not answer: `croniji list` says whether it took the job",
            )
        })?
        .context("running croniji")?;
    read_answer(&added)
}

/// Prints the job's reference and time, or with `json` the document.
pub(crate) async fn print(
    later: StartedLater,
    json: bool,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    let text = if json {
        document::render(&later)?
    } else {
        let Scheduled { reference, run_at } = later.scheduled;
        format!("{reference}  {run_at}\n")
    };
    write(out, &text).await
}

struct Job<'a> {
    at: &'a str,
    request: &'a StartRequest,
    data_dir: &'a Path,
    settings: &'a [Setting],
    config_home: Option<String>,
    program: PathBuf,
}

impl Job<'_> {
    /// The job's run inherits only `PATH`, so whatever else names this Uniji is spelled out.
    fn arguments(&self) -> Vec<OsString> {
        let request = self.request;
        let mut arguments: Vec<OsString> = vec!["add".into(), "--json".into(), "--by=uniji".into()];
        arguments.push(flag("at", self.at));
        arguments.push(flag("cwd", &request.cwd));
        if let Some(home) = &self.config_home {
            arguments.push(flag("env", format!("XDG_CONFIG_HOME={home}")));
        }
        arguments.push("--".into());

        arguments.push(self.program.clone().into());
        arguments.extend(["session".into(), "start".into()]);
        arguments.push(flag("data-dir", self.data_dir));
        arguments.extend(
            uniji_client::daemon::daemon_settings_args(self.settings)
                .into_iter()
                .map(OsString::from),
        );
        // `start` reaches this instance's own daemon, whatever `sessions.server` says by then.
        arguments.extend(["--config".into(), "sessions.server=".into()]);
        arguments.push(flag("cwd", &request.cwd));
        for (name, value) in [
            ("agent", &request.agent),
            ("title", &request.title),
            ("model", &request.model),
            ("effort", &request.effort),
            ("mode", &request.mode),
            ("prompt", &request.prompt),
        ] {
            arguments.extend(value.as_ref().map(|value| flag(name, value)));
        }
        for (name, on) in [
            ("--worktree", request.worktree),
            ("--unattended", request.unattended),
        ] {
            arguments.extend(on.then(|| name.into()));
        }
        arguments
    }
}

/// `--name=value` in one argument, so a value that starts with `-` is still a value.
fn flag(name: &str, value: impl AsRef<std::ffi::OsStr>) -> OsString {
    let mut argument = OsString::from(format!("--{name}="));
    argument.push(value);
    argument
}

/// This build as `path` names it, which a package upgrade keeps, unlike the file's own path.
/// Any other build, a development one too, yields to the first `uniji` on `path`.
fn stable_program(path: &str, running: &Path) -> Result<PathBuf> {
    named_on(path, running)
        .or_else(|| first_on(path))
        .or_else(|| running.is_file().then(|| running.to_path_buf()))
        .ok_or_else(|| {
            Failure::error(
                ExitKind::Failed,
                format!(
                    "{} is gone, as an upgrade leaves it, and no uniji is on PATH: start this \
                     session again",
                    running.display()
                ),
            )
        })
}

fn first_on(path: &str) -> Option<PathBuf> {
    std::env::split_paths(path)
        .filter(|dir| dir.is_absolute())
        .find_map(|dir| uniji_daemon::preflight::resolve_program_on("uniji", dir.as_os_str()))
}

fn named_on(path: &str, build: &Path) -> Option<PathBuf> {
    let build = std::fs::canonicalize(build).ok()?;
    std::env::split_paths(path)
        .filter(|dir| dir.is_absolute())
        .map(|dir| dir.join("uniji"))
        .find(|named| std::fs::canonicalize(named).is_ok_and(|named| named == build))
}

#[derive(Deserialize)]
struct Added {
    job: AddedJob,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AddedJob {
    #[serde(rename = "ref")]
    reference: String,
    next_run_at: String,
}

#[derive(Deserialize)]
struct Refused {
    error: Refusal,
}

#[derive(Deserialize)]
struct Refusal {
    message: String,
}

fn read_answer(added: &Output) -> Result<StartedLater> {
    if added.status.success() {
        let Added { job } = serde_json::from_slice(&added.stdout)
            .context("reading croniji's answer; `croniji list` says whether it took the job")?;
        return Ok(StartedLater {
            scheduled: Scheduled {
                reference: job.reference,
                run_at: job.next_run_at,
            },
        });
    }
    // `croniji docs` has the codes; its 1 can follow a job it took and did not answer for.
    let (kind, unsure) = match added.status.code() {
        Some(2) => (ExitKind::Usage, ""),
        Some(3) => (ExitKind::NoDaemon, ""),
        _ => (
            ExitKind::Failed,
            "; `croniji list` says whether it took the job",
        ),
    };
    let message = serde_json::from_slice::<Refused>(&added.stdout).map_or_else(
        |_| String::from_utf8_lossy(&added.stderr).trim().to_string(),
        |refused| refused.error.message,
    );
    Err(Failure::error(kind, format!("croniji: {message}{unsure}")))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;
    use crate::exit::exit_kind;

    /// A `croniji` that answers `stdout` and exits `code`, recording its arguments beside itself.
    pub(crate) struct StubCroniji {
        dir: tempfile::TempDir,
    }

    impl StubCroniji {
        pub(crate) fn taking_the_job() -> Self {
            Self::answering(
                r#"{"version":1,"job":{"ref":"croniji:j-7k2m9","nextRunAt":"2027-02-15T09:00:00+01:00","state":"active"}}"#,
                0,
            )
        }

        pub(crate) fn answering(stdout: &str, code: i32) -> Self {
            let dir = tempfile::tempdir().expect("temp dir");
            let here = dir.path().display();
            std::fs::write(dir.path().join("answer"), stdout).expect("writes");
            let program = dir.path().join(CRONIJI);
            std::fs::write(
                &program,
                format!(
                    "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{here}/arguments'\n/bin/cat '{here}/answer'\nexit {code}\n"
                ),
            )
            .expect("writes");
            std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755))
                .expect("executable");
            Self { dir }
        }

        pub(crate) fn env(&self) -> impl Fn(&str) -> Option<String> + Send + Sync + 'static {
            let path = self.dir.path().display().to_string();
            move |name| (name == "PATH").then(|| path.clone())
        }

        pub(crate) fn arguments(&self) -> Vec<String> {
            std::fs::read_to_string(self.dir.path().join("arguments"))
                .expect("croniji ran")
                .lines()
                .map(str::to_string)
                .collect()
        }
    }

    fn asking() -> StartRequest {
        StartRequest {
            cwd: "/src/my repo".into(),
            prompt: Some("- fix it".to_string()),
            ..StartRequest::default()
        }
    }

    async fn refusal(request: &StartRequest, env: Env<'_>) -> anyhow::Error {
        schedule("+2h", request, &Instance::at("/data"), env)
            .await
            .err()
            .expect("refused")
    }

    #[test]
    fn the_job_carries_every_option_and_names_this_uniji() {
        let request = StartRequest {
            agent: Some("claude".to_string()),
            title: Some("Fix the parser".to_string()),
            worktree: true,
            unattended: true,
            model: Some("opus".to_string()),
            effort: Some("high".to_string()),
            mode: Some("read-only".to_string()),
            ..asking()
        };
        let arguments = Job {
            at: "tomorrow 07:00",
            request: &request,
            data_dir: Path::new("/Users/demo/.uniji-lab"),
            settings: &[Setting::parse("sessions.agent=claude").expect("a key")],
            config_home: Some("/Users/demo/cfg".to_string()),
            program: "/opt/bin/uniji".into(),
        }
        .arguments();
        assert_eq!(
            arguments,
            [
                "add",
                "--json",
                "--by=uniji",
                "--at=tomorrow 07:00",
                "--cwd=/src/my repo",
                "--env=XDG_CONFIG_HOME=/Users/demo/cfg",
                "--",
                "/opt/bin/uniji",
                "session",
                "start",
                "--data-dir=/Users/demo/.uniji-lab",
                "--config",
                "sessions.agent=\"claude\"",
                "--config",
                "sessions.server=",
                "--cwd=/src/my repo",
                "--agent=claude",
                "--title=Fix the parser",
                "--model=opus",
                "--effort=high",
                "--mode=read-only",
                "--prompt=- fix it",
                "--worktree",
                "--unattended",
            ]
        );
    }

    #[test]
    fn the_command_line_reads_back_as_the_start_it_was_given() {
        let request = asking();
        let arguments = Job {
            at: "+2h",
            request: &request,
            data_dir: Path::new("/data"),
            settings: &[],
            config_home: None,
            program: "/opt/bin/uniji".into(),
        }
        .arguments();
        let command = arguments
            .iter()
            .position(|argument| argument == "--")
            .expect("a command");
        let cli = crate::Cli::try_parse_argv(&arguments[command + 1..]).expect("parses");
        assert_eq!(cli.instance.data_dir.as_deref(), Some(Path::new("/data")));
        let Some(crate::Command::Session(crate::SessionAction::Start(start))) = cli.command else {
            panic!("a session start");
        };
        assert_eq!(start.prompt, request.prompt);
        assert_eq!(start.cwd, Some(request.cwd));
        assert_eq!(start.at, None);
    }

    #[test]
    fn the_program_is_the_link_on_path_rather_than_the_versioned_file() {
        let dir = tempfile::tempdir().expect("temp dir");
        let (cellar, bin, other) = (
            dir.path().join("Cellar/1.2"),
            dir.path().join("bin"),
            dir.path().join("other"),
        );
        for made in [&cellar, &bin, &other] {
            std::fs::create_dir_all(made).expect("made");
        }
        let build = cellar.join("uniji");
        std::fs::write(&build, "this build").expect("writes");
        std::fs::write(other.join("uniji"), "another build").expect("writes");
        std::os::unix::fs::symlink(&build, bin.join("uniji")).expect("links");
        let path = format!("{}:{}", other.display(), bin.display());
        assert_eq!(named_on(&path, &build), Some(bin.join("uniji")));
        assert_eq!(named_on(&other.display().to_string(), &build), None);
    }

    /// An executable file at `name` under `dir`.
    fn installed(dir: &Path, name: &str) -> PathBuf {
        let program = dir.join(name);
        std::fs::create_dir_all(program.parent().expect("a parent")).expect("made");
        std::fs::write(&program, "a build").expect("writes");
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755))
            .expect("executable");
        program
    }

    #[test]
    fn a_program_an_upgrade_replaced_is_named_by_the_link_on_path() {
        let dir = tempfile::tempdir().expect("temp dir");
        let removed = dir.path().join("Cellar/1.2/uniji");
        let new = installed(dir.path(), "Cellar/1.3/uniji");
        let bin = dir.path().join("bin");
        std::fs::create_dir(&bin).expect("made");
        std::os::unix::fs::symlink(new, bin.join("uniji")).expect("links");
        let program = stable_program(&bin.display().to_string(), &removed).expect("named");
        assert_eq!(program, bin.join("uniji"));
    }

    #[test]
    fn a_program_an_upgrade_removed_with_no_uniji_on_path_is_refused_with_the_reason() {
        let dir = tempfile::tempdir().expect("temp dir");
        let removed = dir.path().join("Cellar/1.2/uniji");
        let error =
            stable_program(&dir.path().display().to_string(), &removed).expect_err("refused");
        assert_eq!(exit_kind(&error), ExitKind::Failed);
        let reason = format!("{error:#}");
        assert!(reason.contains(&removed.display().to_string()), "{reason}");
        assert!(reason.contains("start this session again"), "{reason}");
    }

    #[test]
    fn a_development_build_with_no_uniji_on_path_is_named_by_its_own_path() {
        let dir = tempfile::tempdir().expect("temp dir");
        let build = installed(dir.path(), "target/debug/uniji");
        let program = stable_program(&dir.path().display().to_string(), &build).expect("named");
        assert_eq!(program, build);
    }

    #[tokio::test]
    async fn croniji_refusing_keeps_its_message_and_the_kind_of_its_exit() {
        for (code, kind) in [
            (2, ExitKind::Usage),
            (3, ExitKind::NoDaemon),
            (1, ExitKind::Failed),
        ] {
            let croniji = StubCroniji::answering(
                r#"{"version":1,"error":{"kind":"k","message":"start it with `croniji service install`"}}"#,
                code,
            );
            let error = refusal(&asking(), &croniji.env()).await;
            assert_eq!(exit_kind(&error), kind);
            assert_eq!(
                format!("{error:#}").contains("`croniji list`"),
                kind == ExitKind::Failed
            );
            assert!(
                format!("{error:#}").contains("`croniji service install`"),
                "{error:#}"
            );
        }
    }

    #[tokio::test]
    async fn a_missing_croniji_names_the_command_to_run() {
        let error = refusal(&asking(), &|_| None).await;
        assert!(
            format!("{error:#}").contains("`croniji service install`"),
            "{error:#}"
        );
    }

    #[tokio::test]
    async fn an_answer_that_is_not_croniji_s_says_where_to_look() {
        let croniji = StubCroniji::answering("done", 0);
        let error = refusal(&asking(), &croniji.env()).await;
        assert!(format!("{error:#}").contains("`croniji list`"), "{error:#}");
    }

    #[tokio::test]
    async fn a_blank_prompt_is_refused_before_croniji_runs() {
        let request = StartRequest {
            prompt: Some(" ".to_string()),
            ..asking()
        };
        let error = refusal(&request, &|_| None).await;
        assert_eq!(exit_kind(&error), ExitKind::Usage);
        assert!(format!("{error:#}").contains("prompt"), "{error:#}");
    }

    #[tokio::test]
    async fn start_with_a_time_prints_the_job_and_reaches_no_daemon() {
        let croniji = StubCroniji::taking_the_job();
        let dir = tempfile::tempdir().expect("temp dir");
        let instance = Instance::at(dir.path());
        let env = croniji.env();
        let context = crate::SessionContext {
            instance: &instance,
            wanted: None,
            env: &env,
            cwd: dir.path(),
        };
        let start = [
            "uniji", "session", "start", "--at", "+2h", "--prompt", "go", "--json",
        ];

        let mut out = Vec::new();
        crate::run_session_argv(start, &context, &mut out)
            .await
            .expect("scheduled");
        let printed: serde_json::Value = serde_json::from_slice(&out).expect("json");
        assert_eq!(
            printed,
            serde_json::json!({"scheduled": {"ref": "croniji:j-7k2m9", "runAt": "2027-02-15T09:00:00+01:00"}})
        );

        let mut out = Vec::new();
        crate::run_session_argv(&start[..7], &context, &mut out)
            .await
            .expect("scheduled");
        assert_eq!(
            String::from_utf8(out).expect("UTF-8"),
            "croniji:j-7k2m9  2027-02-15T09:00:00+01:00\n"
        );
        assert!(
            croniji
                .arguments()
                .contains(&format!("--cwd={}", dir.path().display()))
        );
        assert!(!instance.socket().exists());
    }

    #[test]
    fn a_time_without_a_prompt_is_a_usage_error() {
        let error = crate::Cli::try_parse_argv(["uniji", "session", "start", "--at", "+2h"])
            .err()
            .expect("refused");
        assert_eq!(error.exit_code(), 2);
        assert!(error.to_string().contains("--prompt"), "{error}");
    }
}
