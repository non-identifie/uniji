//! Whether the agent of a session a daemon hosts would run the hook, read from the configuration
//! its adapter loads: the command, the session's `_meta` and its directory may each point away
//! from the one an install writes.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde_json::{Map, Value};
use uniji_protocol::RpcError;

use super::{Agent, Machine, OnCalls, ShimError, claude, codex, hermes, opencode};
use crate::state::SharedState;

/// The variables that move an agent's configuration, which an install has to be given too.
const MOVING: [&str; 6] = [
    "HOME",
    "CLAUDE_CONFIG_DIR",
    "CODEX_HOME",
    "HERMES_HOME",
    "XDG_CONFIG_HOME",
    "OPENCODE_CONFIG_DIR",
];

/// Why no hook can be installed in an agent, and what brings one.
const UNKNOWN: &str = "Uniji knows no hook for this agent. If it is Claude Code, Codex, OpenCode \
    or Hermes under another name, declare it as `claude-acp`, `codex-acp`, `opencode` or `hermes`";

/// What a `uniji` has to say its version.
const VERSION_WITHIN: Duration = Duration::from_secs(5);

type Var = Box<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// What the adapters a daemon starts inherit from it.
pub struct Shims {
    home: PathBuf,
    var: Var,
    /// The files under which Codex said it trusts the hook, since asking starts its app server.
    trusted: Mutex<HashSet<Vec<String>>>,
}

impl std::fmt::Debug for Shims {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shims")
            .field("home", &self.home)
            .finish_non_exhaustive()
    }
}

/// A session about to start, or an adapter alone when it has no directory.
struct Starting<'a> {
    adapter: &'a str,
    command: &'a str,
    cwd: Option<&'a Path>,
    meta: Option<&'a Map<String, Value>>,
}

#[derive(Debug, PartialEq, Eq)]
enum Standing {
    /// Its agent runs the hook, which calls this program.
    Runs(PathBuf),
    /// Its agent runs the hook, which an install would write otherwise now.
    Outdated,
    /// Its agent runs no hook of Uniji's, for this reason.
    Skipped(String),
    /// Uniji has no hook to install in its agent.
    Unknown,
}

/// What a command line sets before the program it runs.
#[derive(Default)]
struct Environment {
    is_cleared: bool,
    set: HashMap<String, Option<String>>,
}

impl Environment {
    /// Reads a leading `env`, and gives the words of the program behind it.
    fn before(words: &[String]) -> (Self, &[String]) {
        let mut found = Self::default();
        if words.first().is_none_or(|word| file_name(word) != "env") {
            return (found, words);
        }
        let mut rest = &words[1..];
        while let Some((word, after)) = rest.split_first() {
            rest = after;
            match word.as_str() {
                "-" | "-i" | "--ignore-environment" => found.is_cleared = true,
                "--" => {}
                "-u" | "--unset" => {
                    if let Some((name, after)) = rest.split_first() {
                        found.set.insert(name.clone(), None);
                        rest = after;
                    }
                }
                word => {
                    let unset = word
                        .strip_prefix("--unset=")
                        .or_else(|| word.strip_prefix("-u"));
                    if let Some(name) = unset {
                        found.set.insert(name.to_string(), None);
                    } else if let Some((name, value)) = word.split_once('=') {
                        found.set.insert(name.to_string(), Some(value.to_string()));
                    } else {
                        return (found, &words[words.len() - after.len() - 1..]);
                    }
                }
            }
        }
        (found, rest)
    }

    fn var(&self, name: &str, inherited: &Var) -> Option<String> {
        match self.set.get(name) {
            Some(set) => set.clone(),
            None if self.is_cleared => None,
            None => inherited(name),
        }
    }
}

fn file_name(word: &str) -> &str {
    word.rsplit('/').next().unwrap_or(word)
}

/// The agent whose own program `command` runs, as `opencode acp` does, itself or through a
/// package runner.
pub(super) fn run_by(command: &str) -> Option<Agent> {
    let words = shell_words::split(command).ok()?;
    let (_, words) = Environment::before(&words);
    let mut words = words.iter().map(|word| file_name(word));
    let program = words.next()?;
    let verbs: &[&str] = match program {
        "npx" | "bunx" | "pnpx" | "uvx" => &[],
        "npm" | "bun" | "pnpm" | "yarn" => &["exec", "x", "dlx"],
        "uv" | "pipx" => &["tool", "run"],
        program => return named_as_package(program),
    };
    let mut words = words.skip_while(|word| verbs.contains(word));
    named_as_package(words.find(|word| !word.starts_with('-'))?)
}

/// Whether a hook's program is there. One only the agent's shell can tell passes: a name it
/// expands, one relative to its directory, or one on a `PATH` not known here.
fn is_there(program: &str, path: Option<&str>) -> bool {
    if program.starts_with('/') {
        return crate::preflight::resolve_program(program).is_some();
    }
    let is_bare = !program.contains(['/', '$', '~', '`']);
    path.filter(|_| is_bare)
        .is_none_or(|path| crate::preflight::resolve_program_on(program, path.as_ref()).is_some())
}

/// The agent a package is, versioned or not.
fn named_as_package(package: &str) -> Option<Agent> {
    match package.split(['@', '=', '[']).next()? {
        "opencode-ai" => Some(Agent::OpenCode),
        name => Agent::named(name),
    }
}

impl Shims {
    /// Those of adapters started with this home and these variables.
    #[must_use]
    pub fn new(home: PathBuf, var: Var) -> Self {
        Self {
            home,
            var,
            trusted: Mutex::default(),
        }
    }

    /// Those of adapters started by this process.
    #[must_use]
    pub fn of_this_process() -> Self {
        Self::new(
            std::env::home_dir().unwrap_or_default(),
            Box::new(|name| std::env::var(name).ok()),
        )
    }

    /// Whether the agent would run the hook, and how to have it when not. Codex is asked whether
    /// it trusts the hook only with `asks_codex`.
    fn standing(&self, starting: &Starting<'_>, asks_codex: bool) -> Standing {
        let Some(agent) = Agent::of_adapter(starting.adapter, Some(starting.command)) else {
            return Standing::Unknown;
        };
        let words = shell_words::split(starting.command).unwrap_or_default();
        let (mut environment, words) = Environment::before(&words);
        let null = Value::Null;
        let options = starting
            .meta
            .and_then(|meta| meta.get("claudeCode")?.get("options"))
            .unwrap_or(&null);
        if agent == Agent::Claude
            && let Some(set) = options["env"].as_object()
        {
            let set = set.iter().filter_map(|(name, value)| {
                Some((name.clone(), Some(value.as_str()?.to_string())))
            });
            environment.set.extend(set);
        }
        let home = environment
            .var("HOME", &self.var)
            .filter(|home| !home.is_empty())
            .map_or_else(|| self.home.clone(), PathBuf::from);
        if agent == Agent::Hermes {
            let profile =
                hermes::profile_home(&home, &|name| environment.var(name, &self.var), words);
            let profile = profile.map(|home| home.to_string_lossy().into_owned());
            if profile.is_some() {
                environment.set.insert("HERMES_HOME".to_string(), profile);
            }
        }
        let var = |name: &str| environment.var(name, &self.var);
        let declared = |asked: Agent| (asked == agent).then(|| starting.command.to_string());
        let machine = Machine {
            home: &home,
            var: &var,
            uniji: Path::new(""),
            declared: &declared,
        };
        let switched_off = match agent {
            Agent::Claude => claude::switched_off(&machine, options, starting.cwd),
            Agent::Codex => codex::switched_off(&machine, starting.cwd),
            Agent::Hermes => hermes::switched_off(&machine, words),
            Agent::OpenCode => opencode::switched_off(&machine, starting.cwd),
        };
        let install = self.install(agent, &environment);
        if let Some(switch) = switched_off {
            return Standing::Skipped(format!(
                "{switch}, so no hook runs. Undo that, and `{install}` puts the hook in place if \
                 it is missing"
            ));
        }
        match self.installed(agent, &machine, words, asks_codex) {
            Ok(Standing::Skipped(why)) => Standing::Skipped(format!("{why}. Run `{install}`")),
            Ok(standing) => standing,
            Err(error) => Standing::Skipped(format!("{error}. Run `{install}`")),
        }
    }

    /// The command that installs the hook where the agent reads it.
    fn install(&self, agent: Agent, environment: &Environment) -> String {
        let moved = MOVING.into_iter().filter_map(|name| {
            let value = environment.var(name, &self.var)?;
            let is_moved = (self.var)(name).as_ref() != Some(&value);
            is_moved.then(|| format!("{name}={} ", shell_words::quote(&value)))
        });
        let moved: String = moved.collect();
        format!("{moved}uniji hooks install {}", agent.name())
    }

    fn installed(
        &self,
        agent: Agent,
        machine: &Machine<'_>,
        words: &[String],
        asks_codex: bool,
    ) -> Result<Standing, ShimError> {
        let mut held = None;
        for file in agent.files(machine) {
            let text = file.read()?;
            if file.is_approval {
                continue;
            }
            held = file.edited(&text, &file.on_calls)?;
            if held.is_none() {
                return Ok(Standing::Skipped(format!(
                    "{} has no hook of Uniji's on every tool call",
                    file.path.display()
                )));
            }
        }
        let OnCalls { programs, commands } = held.unwrap_or_default();
        let path = (machine.var)("PATH");
        if let Some(gone) = programs
            .iter()
            .find(|program| !is_there(program, path.as_deref()))
        {
            return Ok(Standing::Skipped(format!(
                "the hook runs {gone}, which is not there"
            )));
        }
        let program = PathBuf::from(programs.into_iter().next().unwrap_or_default());
        let machine = Machine {
            uniji: &program,
            ..*machine
        };
        let mut is_current = true;
        for file in agent.files(&machine) {
            let text = file.read()?;
            is_current &= file.edited(&text, &file.with)? == text;
        }
        if agent == Agent::Hermes && !hermes::approves(&machine, words, &commands)? {
            return Ok(Standing::Skipped(
                "Hermes' shell-hooks-allowlist.json does not approve the hook".to_string(),
            ));
        }
        if agent == Agent::Codex && asks_codex && !self.is_trusted(&machine, &commands)? {
            return Ok(Standing::Skipped(
                "Codex does not trust the hook".to_string(),
            ));
        }
        Ok(if is_current {
            Standing::Runs(program)
        } else {
            Standing::Outdated
        })
    }

    fn is_trusted(&self, machine: &Machine<'_>, commands: &[String]) -> Result<bool, ShimError> {
        let rests_on = codex::trust_rests_on(machine);
        let lock = || self.trusted.lock().unwrap_or_else(PoisonError::into_inner);
        if lock().contains(&rests_on) {
            return Ok(true);
        }
        let trusted = codex::trusts(machine, commands)?;
        if trusted {
            lock().insert(rests_on);
        }
        Ok(trusted)
    }
}

/// Runs `check` on a thread of its own: the runtime waits for a blocking task as it shuts down,
/// and Codex may take two minutes to answer.
async fn apart<T: Send + 'static>(check: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    let (sender, checked) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = sender.send(check());
    });
    checked.await.ok()
}

/// Refuses a session of `adapter` in `cwd` when hooks are declared on tool calls and its agent
/// would run none. `meta` is what the session's `session/new` carries, if it is opened with one.
pub(crate) async fn refuse_unhooked(
    state: &SharedState,
    adapter: &str,
    cwd: Option<&Path>,
    meta: Option<Map<String, Value>>,
) -> Result<(), RpcError> {
    let Some(shims) = state.shims.clone() else {
        return Ok(());
    };
    // An adapter declared no more is refused as such by whoever starts it.
    let Some(command) = state.adapter_command(adapter) else {
        return Ok(());
    };
    if !state.hooks.are_on_tool_calls() {
        return Ok(());
    }
    // Where a session given no directory runs.
    let cwd = cwd
        .map(Path::to_path_buf)
        .or_else(|| std::env::current_dir().ok());
    let name = adapter.to_string();
    let standing = apart(move || {
        let starting = Starting {
            adapter: &name,
            command: &command,
            cwd: cwd.as_deref(),
            meta: meta.as_ref(),
        };
        shims.standing(&starting, true)
    })
    .await
    .ok_or_else(|| RpcError::internal_error("the check of the agent's hooks did not finish"))?;
    let why = match standing {
        Standing::Skipped(why) => why,
        Standing::Unknown if state.hooks.guard_tool_calls() => refused_unknown(),
        Standing::Unknown | Standing::Runs(_) | Standing::Outdated => return Ok(()),
    };
    Err(not_loaded(adapter, &why))
}

fn not_loaded(agent: &str, why: &str) -> RpcError {
    RpcError::hooks_not_loaded(
        agent,
        format!("{agent} would run none of the hooks declared on tool calls: {why}"),
        Some(why),
    )
}

/// Why `agent`, on the relayed server `server`, starts no session: a guard is declared on tool
/// calls here, and the server runs its own hooks.
pub(crate) fn relayed_refusal(state: &SharedState, agent: &str, server: &str) -> Option<RpcError> {
    let guard = state.hooks.tool_call_guard()?;
    let why = format!(
        "it runs on the relayed server {server}, which the `PreToolUse` guard `{guard}` declared \
         here does not cover; use an agent of this daemon's own, or take the hooks on \
         `PreToolUse` out of config.toml"
    );
    Some(not_loaded(agent, &why))
}

fn refused_unknown() -> String {
    format!(
        "{UNKNOWN}; else use another agent, or take the hooks on `PreToolUse` out of config.toml"
    )
}

/// Warns of each declared adapter whose agent has no hook, or one older than this daemon.
pub(crate) async fn warn_of_unhooked(state: Arc<SharedState>) {
    for spec in state.adapter_specs() {
        if let Some(warning) = warning(&state, spec.name.clone(), spec.command).await {
            tracing::warn!(agent = %spec.name, "{warning}");
        }
    }
}

async fn warning(state: &SharedState, adapter: String, command: String) -> Option<String> {
    let shims = state.shims.clone()?;
    let is_gated = state.hooks.are_on_tool_calls();
    let meta = state.session_meta.for_adapter(&adapter, false);
    let standing = apart(move || {
        let starting = Starting {
            adapter: &adapter,
            command: &command,
            cwd: None,
            meta: meta.as_ref(),
        };
        shims.standing(&starting, is_gated)
    });
    let outdated = "its hook is older than this daemon. Run `uniji hooks install` again";
    match standing.await? {
        Standing::Skipped(why) if is_gated => Some(format!("its sessions are refused: {why}")),
        Standing::Skipped(why) => Some(format!("it runs no hook of Uniji's: {why}")),
        Standing::Unknown if state.hooks.guard_tool_calls() => {
            Some(format!("its sessions are refused: {}", refused_unknown()))
        }
        Standing::Unknown => {
            is_gated.then(|| format!("its calls run none of the hooks declared on them: {UNKNOWN}"))
        }
        Standing::Outdated => Some(outdated.to_string()),
        Standing::Runs(program) => (version_of(&program).await? < state.product_version)
            .then(|| format!("{outdated}: it runs {}", program.display())),
    }
}

async fn version_of(program: &Path) -> Option<semver::Version> {
    let asked = tokio::process::Command::new(program)
        .arg("--version")
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output();
    let said = tokio::time::timeout(VERSION_WITHIN, asked)
        .await
        .ok()?
        .ok()?;
    String::from_utf8_lossy(&said.stdout)
        .split_whitespace()
        .find_map(|word| semver::Version::parse(word).ok())
}

#[cfg(test)]
mod tests;
