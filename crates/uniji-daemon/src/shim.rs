//! The shim: the hook Uniji installs in an agent's own configuration, which hands the agent's
//! events to `uniji hook` and its answer back.
//!
//! An [`Agent`] brings three things, in a module of its own: the files its hook lives in, each
//! as two edits of the file's text; how its payload reads as a [`HookInput`]; and how a
//! [`HookAnswer`] is said in its own format. Reading, writing, and telling whether the hook is
//! there and current are the same for all of them, and live here. An agent that runs no hook
//! until it is trusted is asked for that once the files are written.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::Value;
use uniji_config::HookInput;
use uniji_protocol::daemon::HookAnswer;

mod app_server;
mod claude;
mod codex;
mod format;
mod hermes;
mod hosted;
mod opencode;
#[cfg(test)]
mod testing;
mod yaml;

pub use hosted::Shims;
pub(crate) use hosted::{refuse_unhooked, relayed_refusal, warn_of_unhooked};

/// How often an edit starts over on a file that changed under it.
const EDITS: usize = 5;

/// An agent the shim can be installed in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Agent {
    /// Claude Code, under claude-agent-acp or on its own.
    Claude,
    /// Codex, under codex-acp or on its own.
    Codex,
    /// `OpenCode`, under `opencode acp` or on its own.
    OpenCode,
    /// Hermes, under its own ACP adapter or on its own.
    Hermes,
}

/// Where an agent's configuration is looked for, and what its hook calls.
pub struct Machine<'a> {
    /// The home directory.
    pub home: &'a Path,
    /// Reads an environment variable the agent would see.
    pub var: &'a dyn Fn(&str) -> Option<String>,
    /// The `uniji` the hook runs, as an absolute path.
    pub uniji: &'a Path,
    /// The command line `config.toml` starts an agent's adapter with.
    pub declared: &'a dyn Fn(Agent) -> Option<String>,
}

impl Machine<'_> {
    /// The directory `var` names, else `default` in the home.
    fn directory(&self, var: &str, default: &str) -> PathBuf {
        (self.var)(var)
            .filter(|dir| !dir.is_empty())
            .map_or_else(|| self.home.join(default), PathBuf::from)
    }
}

impl std::fmt::Debug for Machine<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Machine")
            .field("home", &self.home)
            .field("uniji", &self.uniji)
            .finish_non_exhaustive()
    }
}

/// A file's text as it should read, or why it cannot be edited.
type Edited = Result<String, String>;

/// The hook a file holds on every tool call.
#[derive(Default)]
struct OnCalls {
    /// The program each of its commands runs.
    programs: Vec<String>,
    /// Its commands before and after a call, as the file has them.
    commands: Vec<String>,
}

impl OnCalls {
    /// From the program and the command on each event of a call, all of which have to be there.
    fn of(events: impl IntoIterator<Item = Option<(String, String)>>) -> Option<Self> {
        let (programs, commands) = events
            .into_iter()
            .collect::<Option<Vec<_>>>()?
            .into_iter()
            .unzip();
        Some(Self { programs, commands })
    }
}

/// The hook a file holds on every tool call, or why the file cannot be read.
type Held = Result<Option<OnCalls>, String>;

/// One file of an agent's configuration the hook lives in.
struct ShimFile {
    path: PathBuf,
    /// What is added to it, as a person is told.
    entry: String,
    /// Whether it only has the agent run the hook another file holds.
    is_approval: bool,
    /// The file's text with the hook in it, current; the same text when it already is.
    with: Box<dyn Fn(&str) -> Edited>,
    /// The file's text without the hook; the same text when it has none, and no text at all to
    /// have the file deleted.
    without: Box<dyn Fn(&str) -> Edited>,
    /// The hook in the file's text; none when a call may reach no hook.
    on_calls: Box<dyn Fn(&str) -> Held>,
}

/// What an install or an uninstall did to one file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Written {
    /// The file.
    pub path: PathBuf,
    /// What the hook's entry in it is.
    pub entry: String,
    /// False when the file was already as asked, or could not be made so, and was left alone.
    pub changed: bool,
    /// Why the entry an uninstall was to take out may still be there.
    pub left: Option<String>,
}

/// Why an install or an uninstall did not finish. An untrusted hook is already in its file.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ShimError {
    /// A file could not be read or written.
    #[error("{}: {source}", path.display())]
    Io {
        /// The file.
        path: PathBuf,
        /// What went wrong.
        #[source]
        source: std::io::Error,
    },
    /// A file is not one the hook can be added to or taken from.
    #[error("{} was left as it is: {detail}", path.display())]
    Unreadable {
        /// The file.
        path: PathBuf,
        /// Why.
        detail: String,
    },
    /// The hook is in the file, and the agent was not brought to run it.
    #[error(
        "the hook is in {}, and Codex skips it until it is trusted: {detail}. Install it again, \
         or trust it with `/hooks` in Codex",
        path.display()
    )]
    Untrusted {
        /// The file.
        path: PathBuf,
        /// Why.
        detail: String,
    },
}

/// A payload that is not an event of the agent the shim carries.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("not a {agent} hook payload Uniji reads: {detail}")]
pub struct UnreadPayload {
    agent: &'static str,
    detail: String,
}

impl Agent {
    /// Every agent the shim can be installed in.
    pub const ALL: [Self; 4] = [Self::Claude, Self::Codex, Self::OpenCode, Self::Hermes];

    /// The name the shim passes itself, and a hook reads as `agent` outside Uniji.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::OpenCode => "opencode",
            Self::Hermes => "hermes",
        }
    }

    /// The agent of this name, of this id in the ACP registry, or of this adapter.
    #[must_use]
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "claude" | "claude-acp" | "claude-agent-acp" => Some(Self::Claude),
            "codex" | "codex-acp" => Some(Self::Codex),
            "opencode" => Some(Self::OpenCode),
            "hermes" | "hermes-agent" => Some(Self::Hermes),
            _ => None,
        }
    }

    /// The agent an adapter declared as `id` runs, by that name or by what `command` starts.
    #[must_use]
    pub fn of_adapter(id: &str, command: Option<&str>) -> Option<Self> {
        Self::named(id)
            .or_else(|| Self::named(uniji_server::air::adapter_named(command?)?))
            .or_else(|| hosted::run_by(command?))
    }

    /// Reads the payload the agent gave its `event` hook.
    ///
    /// # Errors
    ///
    /// When the event is not one the shim carries, or the payload lacks a member it needs.
    pub fn read(self, event: &str, payload: &Value) -> Result<HookInput, UnreadPayload> {
        match self {
            Self::Claude => claude::read(event, payload),
            Self::Codex => codex::read(event, payload),
            Self::OpenCode => opencode::read(event, payload),
            Self::Hermes => hermes::read(event, payload),
        }
        .map_err(|detail| UnreadPayload {
            agent: self.name(),
            detail,
        })
    }

    /// Whether the event is one no hook runs for: of a thread the agent or its adapter keeps to
    /// itself, which no person started and no session lists, or a second telling of another.
    /// `adapter` is whose adapter the agent runs under, in an agent a daemon started, and `var`
    /// reads the hook's own environment.
    #[must_use]
    pub fn is_agents_own(
        self,
        event: &str,
        payload: &Value,
        adapter: Option<Self>,
        var: &dyn Fn(&str) -> Option<String>,
    ) -> bool {
        match self {
            Self::Claude | Self::OpenCode => false,
            Self::Codex => codex::is_adapters_own(event, payload, adapter, var),
            Self::Hermes => hermes::is_agents_own(event, payload),
        }
    }

    /// Whether the event may be of a session a daemon hosts, where the hook's own environment
    /// says a daemon started its agent.
    #[must_use]
    pub fn may_be_hosted(self, payload: &Value) -> bool {
        self != Self::Hermes || hermes::may_be_hosted(payload)
    }

    /// Whether the agent hands its model text a hook gives on a call it lets through.
    #[must_use]
    pub fn takes_context_on_a_call(self) -> bool {
        self != Self::Hermes
    }

    /// How long the shim may take to answer, under what the agent's entry gives it.
    #[must_use]
    pub fn answers_within(self, home: &Path, var: &dyn Fn(&str) -> Option<String>) -> Duration {
        match self {
            Self::Claude | Self::Codex | Self::OpenCode => Duration::from_secs(3500),
            Self::Hermes => hermes::answers_within(home, var),
        }
    }

    /// Whether the agent's side refuses a call the hooks let through or ask about, their rewrite
    /// being one the agent cannot make. `called_with` is the input the call had.
    #[must_use]
    pub(crate) fn refuses(self, called_with: &Value, answer: &HookAnswer) -> bool {
        self == Self::Hermes && hermes::refuses(called_with, answer)
    }

    /// What the shim prints for the agent to read, if anything. `notes` are what went wrong
    /// along the way, told to the agent's model beside the answer where its format can.
    #[must_use]
    pub fn answer(
        self,
        event: &str,
        payload: &Value,
        answer: HookAnswer,
        notes: &[String],
    ) -> Option<String> {
        match self {
            Self::Claude => format::answer(event, answer, notes),
            Self::Codex => codex::answer(event, answer, notes),
            Self::OpenCode => opencode::answer(event, answer, notes),
            Self::Hermes => hermes::answer(event, payload, answer, notes),
        }
    }

    fn files(self, machine: &Machine<'_>) -> Vec<ShimFile> {
        match self {
            Self::Claude => vec![claude::settings(machine)],
            Self::Codex => vec![codex::hooks(machine)],
            Self::OpenCode => vec![opencode::plugin(machine)],
            Self::Hermes => hermes::files(machine),
        }
    }

    /// Whether the machine has a configuration of this agent's to add the hook to.
    #[must_use]
    pub fn is_configured(self, machine: &Machine<'_>) -> bool {
        if self == Self::OpenCode {
            return opencode::directory(machine).is_dir();
        }
        self.files(machine)
            .iter()
            .any(|file| file.path.parent().is_some_and(Path::is_dir))
    }

    /// Writes the hook into the agent's configuration, keeping everything else there, then has
    /// the agent trust it where it asks for that. A second install changes nothing.
    ///
    /// # Errors
    ///
    /// When a file cannot be read or written, or is not one the hook can be added to; or, the
    /// files written, when the agent does not trust the hook.
    pub fn install(self, machine: &Machine<'_>) -> Result<Vec<Written>, ShimError> {
        let mut written = self
            .files(machine)
            .into_iter()
            .map(|file| file.rewritten(&file.with))
            .collect::<Result<Vec<_>, _>>()?;
        if self == Self::Codex {
            written.push(codex::trust(machine)?);
        }
        if self == Self::Hermes {
            let stale = hermes::drop_stale_approvals(machine)?;
            if let Some(allowlist) = written.first_mut() {
                allowlist.changed |= stale.changed;
            }
        }
        Ok(written)
    }

    /// Takes the hook out of the agent's configuration, whichever `uniji` wrote it, with the
    /// agent's trust in it and each file that leaves with nothing in it. Codex's trust goes
    /// through Codex; where it cannot, the hook still goes, and [`Written::left`] says why.
    ///
    /// # Errors
    ///
    /// As [`Self::install`].
    pub fn uninstall(self, machine: &Machine<'_>) -> Result<Vec<Written>, ShimError> {
        // Codex lists a hook's trust only while the hook is in its file.
        let trust = (self == Self::Codex).then(|| codex::held_trust(machine));
        let mut written = self
            .files(machine)
            .into_iter()
            .map(|file| file.rewritten(&file.without))
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(trust) = trust {
            written.extend(codex::drop_trust(machine, trust)?);
        }
        if self == Self::OpenCode && written.iter().any(|file| file.changed) {
            opencode::drop_empty_folder(machine);
        }
        Ok(written)
    }
}

impl ShimFile {
    fn failed(&self, source: std::io::Error) -> ShimError {
        ShimError::Io {
            path: self.path.clone(),
            source,
        }
    }

    /// The file's text, empty when there is no file.
    fn read(&self) -> Result<String, ShimError> {
        match std::fs::read_to_string(&self.path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
            read => read.map_err(|error| self.failed(error)),
        }
    }

    fn edited<T>(
        &self,
        text: &str,
        edit: &dyn Fn(&str) -> Result<T, String>,
    ) -> Result<T, ShimError> {
        edit(text).map_err(|detail| ShimError::Unreadable {
            path: self.path.clone(),
            detail,
        })
    }

    /// Edits the file, again from what it holds when the agent or a person saved it meanwhile.
    fn rewritten(&self, edit: &dyn Fn(&str) -> Edited) -> Result<Written, ShimError> {
        for _ in 0..EDITS {
            let held = self.read()?;
            let wanted = self.edited(&held, edit)?;
            let changed = held != wanted;
            if !changed || self.replaced(&held, &wanted)? {
                return Ok(Written {
                    path: self.path.clone(),
                    entry: self.entry.clone(),
                    changed,
                    left: None,
                });
            }
        }
        Err(ShimError::Unreadable {
            path: self.path.clone(),
            detail: "something else keeps writing it; try again".to_string(),
        })
    }

    /// False, with the file left alone, when it no longer holds `held`.
    fn replaced(&self, held: &str, wanted: &str) -> Result<bool, ShimError> {
        if wanted.is_empty() {
            if self.read()? != held {
                return Ok(false);
            }
            delete(&self.path).map_err(|error| self.failed(error))?;
            return Ok(true);
        }
        let staged = stage(&self.path, wanted).map_err(|error| self.failed(error))?;
        if self.read()? != held {
            return Ok(false);
        }
        staged.persist().map_err(|error| self.failed(error))?;
        Ok(true)
    }
}

struct Staged {
    file: tempfile::NamedTempFile,
    target: PathBuf,
}

impl Staged {
    fn persist(self) -> std::io::Result<()> {
        self.file
            .persist(&self.target)
            .map_err(|error| error.error)?;
        Ok(())
    }
}

/// The file `path` names, itself or through links, since a person may keep it elsewhere. A link
/// into a directory that is not there is an error, its volume perhaps not mounted.
fn linked(path: &Path) -> std::io::Result<PathBuf> {
    let error = match std::fs::canonicalize(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => error,
        resolved => return resolved,
    };
    let mut target = path.to_path_buf();
    while let Ok(next) = std::fs::read_link(&target) {
        target = target.parent().unwrap_or(Path::new("/")).join(next);
    }
    if target == path || target.parent().is_some_and(Path::is_dir) {
        Ok(target)
    } else {
        Err(error)
    }
}

/// Deletes the file `path` names, through links.
fn delete(path: &Path) -> std::io::Result<()> {
    linked(path).and_then(std::fs::remove_file)
}

/// Writes `text` beside the file, to be swapped in whole with the file's permissions. A link is
/// written through.
fn stage(path: &Path, text: &str) -> std::io::Result<Staged> {
    let target = linked(path)?;
    let dir = target.parent().unwrap_or(Path::new("/"));
    std::fs::create_dir_all(dir)?;
    let mut staged = tempfile::NamedTempFile::new_in(dir)?;
    staged.write_all(text.as_bytes())?;
    if let Ok(held) = std::fs::metadata(&target) {
        staged.as_file().set_permissions(held.permissions())?;
    }
    staged.as_file().sync_all()?;
    Ok(Staged {
        file: staged,
        target,
    })
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use super::testing::State;
    use super::*;

    const NO_VARIABLES: &dyn Fn(&str) -> Option<String> = &|_| None;

    const FAKE_CODEX: &dyn Fn(Agent) -> Option<String> = &|agent| {
        let fake = concat!(env!("CARGO_MANIFEST_DIR"), "/src/shim/fake-codex.sh");
        (agent == Agent::Codex).then(|| format!("sh {}", shell_words::quote(fake)))
    };

    fn machine<'a>(home: &'a Path, uniji: &'a Path) -> Machine<'a> {
        Machine {
            home,
            var: NO_VARIABLES,
            uniji,
            declared: FAKE_CODEX,
        }
    }

    #[test]
    fn an_install_is_current_until_another_uniji_or_an_uninstall() {
        let home = tempfile::tempdir().expect("a home");
        let here = machine(home.path(), Path::new("/opt/uniji"));
        let moved = machine(home.path(), Path::new("/usr/bin/uniji"));
        for agent in Agent::ALL {
            let state = |machine| agent.state(machine).expect("reads");
            assert_eq!(state(&here), State::Missing);
            assert!(!agent.is_configured(&here));
            assert!(agent.install(&here).expect("installs")[0].changed);
            assert_eq!(state(&here), State::Current);
            assert!(agent.is_configured(&here));
            assert!(!agent.install(&here).expect("installs again")[0].changed);

            assert_eq!(state(&moved), State::Outdated);
            assert!(agent.install(&moved).expect("updates")[0].changed);
            assert_eq!(state(&moved), State::Current);

            assert!(agent.uninstall(&here).expect("uninstalls")[0].changed);
            assert_eq!(state(&here), State::Missing);
            assert!(agent.is_configured(&here));
            assert!(!agent.uninstall(&here).expect("again")[0].changed);
        }
    }

    #[test]
    fn a_codex_hook_nobody_trusted_is_said_rather_than_skipped() {
        let home = tempfile::tempdir().expect("a home");
        let here = machine(home.path(), Path::new("/opt/uniji"));
        let codex = home.path().join(".codex");
        std::fs::create_dir(&codex).expect("creates");
        std::fs::write(codex.join("stubborn"), "").expect("writes");

        let error = Agent::Codex.install(&here).expect_err("not trusted");
        assert!(matches!(error, ShimError::Untrusted { .. }), "{error}");
        assert!(codex.join("hooks.json").exists());
        let state = || Agent::Codex.state(&here).expect("reads");
        assert_eq!(state(), State::Untrusted);

        std::fs::remove_file(codex.join("stubborn")).expect("removes");
        let written = Agent::Codex.install(&here).expect("trusts");
        let changed: Vec<_> = written.iter().map(|file| file.changed).collect();
        assert_eq!(changed, [false, true]);
        assert_eq!(state(), State::Current);

        let nothing_to_ask = Machine {
            declared: &|_| None,
            ..here
        };
        let error = Agent::Codex.install(&nothing_to_ask);
        let error = error.expect_err("no Codex").to_string();
        assert!(error.contains("no `codex` on PATH"), "{error}");
    }

    #[test]
    fn a_plugin_file_is_deleted_with_the_hook_and_a_persons_own_is_left_alone() {
        let home = tempfile::tempdir().expect("a home");
        let here = machine(home.path(), Path::new("/opt/uniji \"beta\""));
        let plugin = home.path().join(".config/opencode/plugins/uniji.js");
        Agent::OpenCode.install(&here).expect("installs");
        let text = std::fs::read_to_string(&plugin).expect("reads");
        assert!(
            text.contains(r#"const uniji = "/opt/uniji \"beta\"""#),
            "{text}"
        );
        Agent::OpenCode.uninstall(&here).expect("uninstalls");
        assert!(!plugin.exists());

        std::fs::create_dir(plugin.parent().expect("a folder")).expect("creates");
        std::fs::write(&plugin, "export default {}").expect("writes");
        let saved_meanwhile = &Agent::OpenCode.files(&here)[0];
        assert!(!saved_meanwhile.replaced(&text, "").expect("reads"));
        assert!(plugin.exists());
        let error = Agent::OpenCode.install(&here).expect_err("not ours");
        assert!(matches!(error, ShimError::Unreadable { .. }), "{error}");
        assert!(!Agent::OpenCode.uninstall(&here).expect("leaves it")[0].changed);
        assert!(plugin.exists());
    }

    fn left_in(dir: &Path) -> Vec<PathBuf> {
        let entries = std::fs::read_dir(dir).expect("lists");
        entries
            .map(|entry| entry.expect("an entry").path())
            .flat_map(|path| {
                let below = if path.is_dir() {
                    left_in(&path)
                } else {
                    vec![]
                };
                let is_kept = path.is_file() || path.ends_with("plugins");
                below.into_iter().chain(is_kept.then_some(path))
            })
            .collect()
    }

    fn nothing_is_left_of(agent: Agent) {
        let home = tempfile::tempdir().expect("a home");
        let here = machine(home.path(), Path::new("/opt/uniji"));
        let written = agent.install(&here).expect("installs");
        assert!(written.iter().all(|file| file.path.is_file()));

        let done = agent.uninstall(&here).expect("uninstalls");

        assert!(done.iter().all(|file| file.changed && file.left.is_none()));
        assert_eq!(left_in(home.path()), Vec::<PathBuf>::new());
    }

    #[test]
    fn nothing_is_left_of_claudes_hook() {
        nothing_is_left_of(Agent::Claude);
    }

    #[test]
    fn nothing_is_left_of_codexs_hook_nor_of_its_trust() {
        nothing_is_left_of(Agent::Codex);
    }

    #[test]
    fn nothing_is_left_of_opencodes_hook_nor_of_its_folder() {
        nothing_is_left_of(Agent::OpenCode);
    }

    #[test]
    fn nothing_is_left_of_hermes_hook_nor_of_its_approvals() {
        nothing_is_left_of(Agent::Hermes);
    }

    #[test]
    fn a_plugins_folder_with_a_persons_own_plugin_stays() {
        let home = tempfile::tempdir().expect("a home");
        let here = machine(home.path(), Path::new("/opt/uniji"));
        Agent::OpenCode.install(&here).expect("installs");
        let plugins = home.path().join(".config/opencode/plugins");
        std::fs::write(plugins.join("mine.js"), "").expect("writes");
        Agent::OpenCode.uninstall(&here).expect("uninstalls");
        assert_eq!(left_in(&plugins), [plugins.join("mine.js")]);
    }

    #[test]
    fn an_uninstall_takes_codexs_trust_in_our_hook_alone_whichever_uniji_wrote_it() {
        let home = tempfile::tempdir().expect("a home");
        let codex = home.path().join(".codex");
        std::fs::create_dir(&codex).expect("creates");
        let config = codex.join("config.toml");
        let hooks = codex.join("hooks.json");
        let mine = "{\"hooks\": {\"Stop\": [{\"hooks\": [{\n\"command\": \"mine\"\n}]}]}}";
        std::fs::write(&hooks, mine).expect("writes");
        // The fake Codex's key and hash of the command `mine`.
        let hash = "sha256:18586810464";
        let hooks = std::fs::canonicalize(hooks).expect("resolves");
        let key = format!("{}:{hash}", hooks.display());
        let theirs =
            format!("model = \"x\"\n\n[hooks.state.\"{key}\"]\ntrusted_hash = \"{hash}\"\n");
        std::fs::write(&config, &theirs).expect("writes");
        let read = || std::fs::read_to_string(&config).expect("reads");
        let here = machine(home.path(), Path::new("/opt/uniji"));
        Agent::Codex.install(&here).expect("installs");
        assert_ne!(read(), theirs);

        let moved = machine(home.path(), Path::new("/usr/bin/uniji"));
        let done = Agent::Codex.uninstall(&moved).expect("uninstalls");

        assert_eq!(read(), theirs);
        assert_eq!(done[1].path, config);
        assert!(done[1].changed);
    }

    #[test]
    fn a_refused_uninstall_leaves_codex_trusting_the_hook() {
        let home = tempfile::tempdir().expect("a home");
        let here = machine(home.path(), Path::new("/opt/uniji"));
        let hooks = home.path().join(".codex/hooks.json");
        Agent::Codex.install(&here).expect("installs");
        let mut file: Value =
            serde_json::from_str(&std::fs::read_to_string(&hooks).expect("reads")).expect("JSON");
        let group = file["hooks"]["PreToolUse"][0]["hooks"].as_array_mut();
        group
            .expect("a list")
            .push(serde_json::json!({"type": "command", "command": "mine"}));
        std::fs::write(&hooks, format!("{file:#}")).expect("writes");

        Agent::Codex.uninstall(&here).expect_err("mine would move");

        let commands = codex::commands(here.uniji);
        assert!(codex::trusts(&here, &commands).expect("asks"));
    }

    #[test]
    fn a_trust_codex_cannot_be_asked_to_drop_is_said_and_the_hook_still_goes() {
        let home = tempfile::tempdir().expect("a home");
        let here = machine(home.path(), Path::new("/opt/uniji"));
        let codex = home.path().join(".codex");
        let uninstalled = |machine: &Machine<'_>| {
            Agent::Codex.install(&here).expect("installs");
            let done = Agent::Codex.uninstall(machine).expect("uninstalls");
            assert!(done[0].changed);
            assert!(!codex.join("hooks.json").exists());
            assert!(!done[1].changed);
            assert!(codex.join("config.toml").exists());
            done[1].left.clone().expect("says why")
        };
        let why = uninstalled(&Machine {
            declared: &|_| None,
            ..machine(home.path(), Path::new("/opt/uniji"))
        });
        assert!(why.contains("no `codex` on PATH"), "{why}");

        Agent::Codex.install(&here).expect("installs");
        std::fs::write(codex.join("stubborn"), "").expect("writes");
        let why = uninstalled(&here);
        assert!(why.contains("still holds"), "{why}");
    }

    #[test]
    fn hermes_configuration_goes_with_the_hook_only_when_it_holds_nothing_else() {
        let home = tempfile::tempdir().expect("a home");
        let here = machine(home.path(), Path::new("/opt/uniji"));
        let config = home.path().join(".hermes/config.yaml");
        Agent::Hermes.install(&here).expect("installs");
        Agent::Hermes.uninstall(&here).expect("uninstalls");
        assert!(!config.exists());

        std::fs::write(&config, "# mine\n").expect("writes");
        Agent::Hermes.install(&here).expect("installs");
        Agent::Hermes.uninstall(&here).expect("uninstalls");
        let left = std::fs::read_to_string(&config).expect("reads");
        assert_eq!(left, "# mine\n");
    }

    #[test]
    fn opencode_is_configured_where_its_variables_say() {
        let home = tempfile::tempdir().expect("a home");
        for (name, value, holds) in [
            ("XDG_CONFIG_HOME", "xdg", "xdg/opencode"),
            ("OPENCODE_CONFIG_DIR", "own", "own"),
        ] {
            let set = home.path().join(value);
            let var = |asked: &str| (asked == name).then(|| set.to_string_lossy().into_owned());
            let here = Machine {
                var: &var,
                ..machine(home.path(), Path::new("/opt/uniji"))
            };
            let written = Agent::OpenCode.install(&here).expect("installs");
            let path = home.path().join(holds).join("plugins/uniji.js");
            assert_eq!(written[0].path, path);
        }
    }

    #[test]
    fn an_uninstall_where_nothing_is_creates_no_file() {
        let home = tempfile::tempdir().expect("a home");
        for agent in Agent::ALL {
            let done = agent
                .uninstall(&machine(home.path(), Path::new("/opt/uniji")))
                .expect("uninstalls");
            assert!(done.iter().all(|file| !file.changed && !file.path.exists()));
        }
    }

    #[test]
    fn an_edit_starts_over_on_a_file_saved_meanwhile() {
        let home = tempfile::tempdir().expect("a home");
        let path = home.path().join("settings");
        std::fs::write(&path, "one").expect("writes");
        let file = ShimFile {
            path: path.clone(),
            entry: String::new(),
            is_approval: false,
            with: Box::new(|text| Ok(text.to_string())),
            without: Box::new(|text| Ok(text.to_string())),
            on_calls: Box::new(|_| Ok(None)),
        };
        let saved = std::cell::Cell::new(false);
        let edit = |text: &str| {
            if !saved.replace(true) {
                std::fs::write(&path, "two").expect("saves meanwhile");
            }
            Ok(format!("{text} and ours"))
        };
        assert!(file.rewritten(&edit).expect("edits").changed);
        assert_eq!(
            std::fs::read_to_string(&path).expect("reads"),
            "two and ours"
        );

        let never = |text: &str| {
            std::fs::write(&path, format!("{text}.")).expect("saves again");
            Ok("ours".to_string())
        };
        file.rewritten(&never).expect_err("it never settles");
        assert_eq!(
            std::fs::read_to_string(&path).expect("reads"),
            format!("two and ours{}", ".".repeat(EDITS))
        );
    }

    #[test]
    fn a_linked_file_stays_a_link_and_keeps_its_permissions() {
        let home = tempfile::tempdir().expect("a home");
        let kept = home.path().join("dotfiles.json");
        std::fs::write(&kept, "{}").expect("writes");
        std::fs::set_permissions(&kept, std::fs::Permissions::from_mode(0o640)).expect("chmod");
        let link = home.path().join("settings.json");
        std::os::unix::fs::symlink(&kept, &link).expect("links");

        let staged = stage(&link, "{\"a\": 1}").expect("stages");
        staged.persist().expect("replaces");

        assert!(link.is_symlink());
        assert_eq!(std::fs::read_to_string(&kept).expect("reads"), "{\"a\": 1}");
        let mode = std::fs::metadata(&kept).expect("exists").permissions();
        assert_eq!(mode.mode() & 0o777, 0o640);
    }

    #[test]
    fn an_uninstall_through_a_link_removes_the_file_and_leaves_the_link() {
        let home = tempfile::tempdir().expect("a home");
        let here = machine(home.path(), Path::new("/opt/uniji"));
        let plugins = home.path().join(".config/opencode/plugins");
        std::fs::create_dir_all(&plugins).expect("creates");
        let kept = home.path().join("dotfiles.js");
        std::fs::write(&kept, "").expect("writes");
        let link = plugins.join("uniji.js");
        std::os::unix::fs::symlink(&kept, &link).expect("links");
        Agent::OpenCode.install(&here).expect("installs");

        Agent::OpenCode.uninstall(&here).expect("uninstalls");

        assert!(link.is_symlink());
        assert!(!kept.exists());
        let state = Agent::OpenCode.state(&here).expect("reads");
        assert_eq!(state, State::Missing);
        Agent::OpenCode.install(&here).expect("installs again");
        assert!(link.is_symlink());
        assert!(kept.is_file());
    }

    #[test]
    fn a_link_into_a_directory_that_is_not_there_is_not_written() {
        let home = tempfile::tempdir().expect("a home");
        let link = home.path().join("settings.json");
        std::os::unix::fs::symlink(home.path().join("unmounted/settings.json"), &link)
            .expect("links");

        stage(&link, "{}")
            .map(drop)
            .expect_err("nothing to write into");
        assert!(!home.path().join("unmounted").exists());
    }
}
