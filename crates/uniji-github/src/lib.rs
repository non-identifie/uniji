//! The GitHub plugin: which session owns which pull request, the verbs that change it, the
//! process and the hook that keep it, the watch that wakes a pull request's session, and the state
//! of each that the clients show. The daemon starts it from the folder `uniji-github install`
//! writes, once the person approves it.
//!
//! **Experimental.** Neither the program's commands nor this crate's Rust API is promised between
//! versions.
//!
//! ```
//! use uniji_github::PullRequest;
//!
//! let pasted: PullRequest = "https://github.com/O/R/pull/7/files".parse()?;
//! assert_eq!(pasted.to_string(), "https://github.com/o/r/pull/7");
//! # Ok::<(), uniji_github::NotAPullRequest>(())
//! ```

mod created;
mod digest;
mod files;
mod follow;
mod gh;
mod guard;
mod ignored;
mod item;
mod log;
mod manifest;
mod owners;
mod posted;
mod pull_request;
mod reading;
mod sent;
mod shell;
mod states;
mod switches;
mod watch;

use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::{Read as _, Write as _};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use uniji_cli::InstanceArgs;
use uniji_cli::session::{self, Env, Which, is_archived};
use uniji_cli::terminal::neutralize;
use uniji_client::InitializeRefused;
use uniji_config::{
    HookInput, Instance, SERVER_NAME_SEPARATOR, ToolHookInput, ToolProfile, UserConfig,
};
use uniji_daemon::agent_plugins::TOKEN_ENV;
use uniji_daemon::preflight::resolve_program;
use uniji_protocol::session::SessionInfo;
use uniji_protocol::time::now_ms;

use posted::Posted;
use sent::Ledger;
use states::{Readings, Standing};
use switches::{Settings, Switches};

pub use follow::follow;
pub use ignored::Ignored;
pub use owners::Owners;
pub use pull_request::{NotAPullRequest, PullRequest};
pub use switches::Kind;
pub use watch::{Pace, Watch};

const RECONNECT: Duration = Duration::from_secs(1);
/// How many connections in a row may fail before the daemon counts as gone.
const ATTEMPTS: u32 = 30;
/// A connection that lasted this long had not failed to start.
const SETTLED: Duration = Duration::from_secs(60);

#[derive(Debug, Subcommand)]
enum Verb {
    /// Give a pull request to a session: the one this runs inside, or the one named. Says which
    /// session had it.
    Claim {
        /// The pull request's URL.
        #[arg(value_name = "URL")]
        pull_request: PullRequest,
        /// The session's id, from `uniji session list`.
        #[arg(long, value_name = "ID")]
        session: Option<String>,
    },
    /// Print each owned pull request with its session's id and title, and what it is watched for, or
    /// that it is merged or closed.
    List,
    /// End the ownership of a pull request.
    Release {
        /// The pull request's URL.
        #[arg(value_name = "URL")]
        pull_request: PullRequest,
    },
    /// Wake a pull request's session when a check fails, someone comments or it conflicts. Each
    /// wake is a turn of the session's agent. On for every owned pull request unless turned off;
    /// `--only` turns the other kind off. `--merge` adds one wake, once it is merged.
    Watch(Switched),
    /// Stop waking a pull request's session, or every one's with `--all`.
    Unwatch(Switched),
    /// Put the plugin in your folder of plugins, then ask you to approve it with
    /// `uniji plugin approve github`. It runs once you have, and watches every owned pull request.
    Install {
        /// Approve without being asked, for a script.
        #[arg(long)]
        yes: bool,
    },
    /// The plugin's process, which the daemon starts.
    #[command(hide = true)]
    Run,
    /// The plugin's `PostToolUse` hook; reads the call on standard input.
    #[command(hide = true)]
    Hook,
}

#[derive(Debug, clap::Args)]
struct Switched {
    /// The pull request's URL.
    #[arg(value_name = "URL", required_unless_present = "all")]
    pull_request: Option<PullRequest>,
    /// Every pull request a session owns, and those to come.
    #[arg(long, conflicts_with = "pull_request")]
    all: bool,
    /// What to turn on or off; both when left out. `checks` is failing checks and conflicts.
    #[arg(long, value_name = "KIND", value_enum)]
    only: Option<Kind>,
    /// The wake once the pull request is merged, for a session with work left until then. Off
    /// unless turned on here, and leaves the other kinds as they are.
    #[arg(long, conflicts_with_all = ["all", "only"])]
    merge: bool,
}

/// (experimental) The pull requests each Uniji session owns, and what wakes the session.
#[derive(Debug, Parser)]
#[command(name = "uniji-github", version)]
struct Arguments {
    #[command(flatten)]
    instance: InstanceArgs,
    #[command(subcommand)]
    verb: Verb,
}

/// Runs what the command line asks for.
///
/// # Errors
///
/// When what was asked for fails, with a sentence for the person.
pub async fn run() -> Result<()> {
    let Arguments { instance, verb } = Arguments::parse();
    let instance = instance.hosting()?;
    let env = |name: &str| std::env::var(name).ok();
    let said = match verb {
        Verb::Claim {
            pull_request,
            session,
        } => claim(&instance, pull_request, &session.into(), &env).await?,
        Verb::List => list(&instance).await?,
        Verb::Release { pull_request } => release(&instance, &pull_request)?,
        Verb::Watch(switched) => turn(&instance, &switched, true)?,
        Verb::Unwatch(switched) => turn(&instance, &switched, false)?,
        Verb::Install { yes } => {
            install(&instance, yes)?;
            String::new()
        }
        Verb::Run => {
            let token = std::env::var(TOKEN_ENV).ok();
            let watching = Watch::new(&instance, &files(&instance), Ignored::given()?).run();
            tokio::select! {
                ended = keep_following(&instance, token.as_deref()) => ended?,
                () = watching => {}
            }
            String::new()
        }
        Verb::Hook => {
            let mut input = String::new();
            std::io::stdin().read_to_string(&mut input)?;
            record(&instance, &input).await?;
            String::new()
        }
    };
    let mut out = std::io::stdout().lock();
    out.write_all(said.as_bytes())?;
    Ok(out.flush()?)
}

/// Writes the plugin's folder, says what it costs, then has `uniji` ask for the approval.
fn install(instance: &Instance, yes: bool) -> Result<()> {
    let uniji = resolve_program("uniji").context(
        "no `uniji` is on your PATH, and the plugin runs under it: install Uniji from \
         https://uniji.sh/install, then run `uniji-github install` again",
    )?;
    let read = uniji_cli::config::agent_plugins(&UserConfig::load()?, instance);
    let folder = read
        .folder()
        .context("no plugin is read: `plugins.folder` is false")?;
    let root = manifest::install(folder)?;
    // On the stream the question is on, so a redirected output cannot part the two.
    eprint!("{}", notice(&root));
    let mut approve = std::process::Command::new(uniji);
    approve.arg("--data-dir").arg(instance.data_dir());
    approve.args(["plugin", "approve", manifest::NAME]);
    if yes {
        approve.arg("--yes");
    }
    let approved = approve
        .status()
        .context("running `uniji plugin approve github`, which the plugin waits for")?;
    if !approved.success() {
        bail!("nothing of the plugin runs until `uniji plugin approve github` has your yes");
    }
    Ok(())
}

/// Follows the daemon across lost connections, until it refuses the plugin or stays away.
async fn keep_following(instance: &Instance, token: Option<&str>) -> Result<()> {
    let mut failed = 0;
    loop {
        let started = Instant::now();
        match follow(instance, token, Pace::default().look).await {
            Ok(()) => failed = 0,
            Err(error) if error.is::<InitializeRefused>() => return Err(error),
            Err(error) => {
                failed = if started.elapsed() > SETTLED {
                    1
                } else {
                    failed + 1
                };
                if failed == ATTEMPTS {
                    return Err(error);
                }
                eprintln!("uniji-github: {error:#}; connecting again");
            }
        }
        tokio::time::sleep(RECONNECT).await;
    }
}

/// Releases what ended sessions own, and returns every session. Run after a write too, since a
/// session can end between the reading of its row and the write.
async fn settled(instance: &Instance) -> Result<Vec<SessionInfo>> {
    let owners = owners(instance);
    let held = owners.all()?;
    let every = session::every(&instance.socket()).await?;
    follow::settle(&owners, &held, &every)?;
    Ok(every)
}

fn notice(root: &std::path::Path) -> String {
    format!(
        "Wrote {}.\n\n\
         Once you approve it, it watches every pull request a session opens or claims, and wakes \
         the session when a check fails, someone comments or it conflicts.\n\
         Each wake is a turn of the session's agent, which you pay for: $0.06 to $0.25 when \
         measured with Claude, more in a long session.\n\
         `uniji-github unwatch --all` turns the wakes off, now or later.\n\n",
        root.display()
    )
}

/// The directory `instance`'s plugin keeps its files in, which is its `PLUGIN_DATA`.
fn files(instance: &Instance) -> std::path::PathBuf {
    instance.data_dir().join("plugins").join(manifest::NAME)
}

/// The record `instance`'s plugin keeps.
#[must_use]
pub fn owners(instance: &Instance) -> Owners {
    Owners::at(&files(instance))
}

fn turn(instance: &Instance, switched: &Switched, on: bool) -> Result<String> {
    let kinds = switched
        .only
        .map_or_else(|| Kind::ALL.to_vec(), |kind| vec![kind]);
    let which = switched.pull_request.as_ref();
    match which.filter(|_| switched.merge) {
        Some(pull_request) => switch_merge(instance, pull_request, on),
        None => switch(instance, which, &kinds, on),
    }
}

/// Turns `kinds` on, and the others off, for one pull request or for every one; or turns `kinds`
/// off. Says what is on then.
///
/// # Errors
///
/// When the settings or the record of owners cannot be read or written.
pub fn switch(
    instance: &Instance,
    which: Option<&PullRequest>,
    kinds: &[Kind],
    on: bool,
) -> Result<String> {
    let switches = Switches::at(&files(instance));
    switches.turn(which, kinds, on, now_ms())?;
    let settings = switches.settings()?;
    let Some(pull_request) = which else {
        let watched = settings.by_default().kinds();
        let watched = if watched.is_empty() {
            "not watched".to_string()
        } else {
            format!("watched for {}", watched.join(" and "))
        };
        return Ok(format!(
            "a pull request with no setting of its own is {watched}\n"
        ));
    };
    said_of(instance, &settings, pull_request)
}

/// Turns the wake for the merge of `pull_request` on or off, and says what is on then.
///
/// # Errors
///
/// When the settings or the record of owners cannot be read or written.
pub fn switch_merge(instance: &Instance, pull_request: &PullRequest, on: bool) -> Result<String> {
    let switches = Switches::at(&files(instance));
    switches.set_merge(pull_request, on, now_ms())?;
    said_of(instance, &switches.settings()?, pull_request)
}

fn said_of(instance: &Instance, settings: &Settings, pull_request: &PullRequest) -> Result<String> {
    let watched = settings.on(pull_request).kinds();
    if watched.is_empty() {
        return Ok(format!("{pull_request} is not watched\n"));
    }
    let owned = owners(instance).all()?.contains_key(pull_request);
    let once_owned = if owned {
        ""
    } else {
        ", once a session owns it"
    };
    Ok(format!(
        "{pull_request} is watched for {}{once_owned}\n",
        watched.join(" and ")
    ))
}

/// Records what the call in `input`, the object a `PostToolUse` hook reads, opened and posted. One
/// made outside a Uniji session records nothing.
///
/// # Errors
///
/// When `input` is not that object, or the record cannot be written.
pub async fn record(instance: &Instance, input: &str) -> Result<()> {
    let input = serde_json::from_str(input).context("reading the hook's input")?;
    let HookInput::Tool(call) = HookInput::read(input)? else {
        return Ok(());
    };
    let ToolHookInput::PostToolUse(ended) = *call else {
        return Ok(());
    };
    let (Some(session), Some(ToolProfile::Shell { input, result })) =
        (ended.call.envelope.session_id, ended.call.tool_profile)
    else {
        return Ok(());
    };
    let failed = result.as_ref().is_some_and(|result| result.exit_code != 0);
    let output = result.map_or_else(
        || ended.tool_result.as_str().unwrap_or_default().to_string(),
        |result| result.output,
    );
    let posted = Posted::by(&input.command, &output, failed, now_ms());
    if !posted.is_empty() {
        let owned = owners(instance).all()?;
        Ledger::at(&files(instance)).posted(&owned, &session, &posted)?;
    }
    let opened = created::opened(&input.command, &output);
    if !opened.is_empty() {
        let owners = owners(instance);
        let held = owners.all()?;
        let mut new = opened.clone();
        new.retain(|pull_request| !held.contains_key(pull_request));
        Ledger::at(&files(instance)).begin(&new, &session, now_ms())?;
        owners.found(&session, opened)?;
        // With the daemon away, the plugin settles the record when it next starts.
        let _ = settled(instance).await;
    }
    Ok(())
}

/// Gives `pull_request` to the session `which` names, and says who had it.
///
/// # Errors
///
/// When no daemon runs, the session is not listed, is archived or runs on a relayed server, or the record cannot be written.
pub async fn claim(
    instance: &Instance,
    pull_request: PullRequest,
    which: &Which,
    env: Env<'_>,
) -> Result<String> {
    let session = session::named(&instance.socket(), which, env).await?;
    if is_archived(&session) {
        bail!(
            "session {} is archived, and an archived session owns nothing",
            session.id
        );
    }
    if session.uniji.adapter.contains(SERVER_NAME_SEPARATOR) {
        bail!(
            "session {} runs on another server: claim from that server's machine",
            session.id
        );
    }
    let url = pull_request.to_string();
    let owners = owners(instance);
    if owners.all()?.get(&pull_request) != Some(&session.id) {
        let claimed = std::slice::from_ref(&pull_request);
        Ledger::at(&files(instance)).begin(claimed, &session.id, now_ms())?;
    }
    let had = owners.claim(&session.id, pull_request.clone())?;
    settled(instance).await?;
    if owners.all()?.get(&pull_request) != Some(&session.id) {
        bail!("session {} no longer owns {url}: it ended", session.id);
    }
    Ok(match had {
        Some(had) if had == session.id => format!("{had} already owns {url}\n"),
        Some(had) => format!("{} owns {url}, which {had} had\n", session.id),
        None => format!("{} owns {url}\n", session.id),
    })
}

/// Each owned pull request with its session, whose title only a running daemon knows, and what it
/// is watched for, or that it is merged or closed.
///
/// # Errors
///
/// When the record cannot be read or written.
pub async fn list(instance: &Instance) -> Result<String> {
    let sessions = settled(instance).await.unwrap_or_default();
    let titles: HashMap<&str, &str> = sessions
        .iter()
        .map(|session| (session.id.as_str(), session.title.as_str()))
        .collect();
    let held = owners(instance).all()?;
    if held.is_empty() {
        return Ok("no owned pull requests\n".to_string());
    }
    let settings = Switches::at(&files(instance)).settings()?;
    let states = Readings::at(&files(instance)).all()?;
    let mut text = String::new();
    for (pull_request, session) in &held {
        let title = titles.get(session.as_str()).copied().unwrap_or_default();
        let title = title.split_whitespace().collect::<Vec<_>>().join(" ");
        let line = format!("{pull_request}  {session}  {}", neutralize(&title));
        text.push_str(line.trim_end());
        let watched = settings.on(pull_request).kinds();
        let standing = states.get(pull_request).map(|kept| kept.standing);
        if standing == Some(Standing::Merged) {
            text.push_str("  [merged]");
        } else if standing == Some(Standing::Closed) {
            text.push_str("  [closed]");
        } else if !watched.is_empty() {
            write!(text, "  [watched: {}]", watched.join(", "))?;
        }
        text.push('\n');
    }
    Ok(text)
}

fn release(instance: &Instance, pull_request: &PullRequest) -> Result<String> {
    match owners(instance).release(pull_request)? {
        Some(had) => Ok(format!("{had} no longer owns {pull_request}\n")),
        None => bail!("no session owns {pull_request}"),
    }
}
