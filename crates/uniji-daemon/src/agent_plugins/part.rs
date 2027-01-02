//! The `app.uniji` part of a `plugin.json`: a process the daemon keeps running, hooks on its own
//! events, rules that mark links, and settings. A part that does not read whole is left out whole,
//! since half of one could be missing the hook that refuses something.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

use semver::{BuildMetadata, Prerelease, Version, VersionReq};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uniji_config::{Hook, HookEvent, OnFailure, StartSource, ToolFilter};
use uniji_server::linkifiers::Linkifier;
use uniji_server::sync::locked;

use super::program;
use super::settings::Setting;

/// The member of `extensions` that is Uniji's.
pub(super) const NAMESPACE: &str = "app.uniji";

/// The most linkifier rules one plugin brings, since each is tried on every message.
const LINKIFIERS_LIMIT: usize = 64;

type Compiled = Result<Vec<Linkifier>, String>;
type ByRoot = HashMap<PathBuf, (Vec<Value>, Compiled)>;

/// The rules each plugin's root last spelled, compiled: the folder is read again for every hook.
static COMPILED: LazyLock<Mutex<ByRoot>> = LazyLock::new(Mutex::default);

fn linkifiers(root: &Path, written: Vec<Value>) -> Compiled {
    if written.len() > LINKIFIERS_LIMIT {
        let count = written.len();
        return Err(format!(
            "`linkifiers` has {count} rules, and at most {LINKIFIERS_LIMIT} are read"
        ));
    }
    if written.is_empty() {
        locked(&COMPILED).remove(root);
        return Ok(Vec::new());
    }
    if let Some((spelled, compiled)) = locked(&COMPILED).get(root)
        && *spelled == written
    {
        return compiled.clone();
    }
    let compiled: Compiled = written
        .iter()
        .enumerate()
        .map(|(index, rule)| {
            Linkifier::deserialize(rule).map_err(|why| format!("`linkifiers[{index}]`: {why}"))
        })
        .collect();
    locked(&COMPILED).insert(root.to_path_buf(), (written, compiled.clone()));
    compiled
}

/// What a plugin asks of the daemon.
#[derive(Debug, Clone, PartialEq)]
pub struct Part {
    requires: Option<VersionReq>,
    /// The process it keeps running.
    pub(super) process: Option<Program>,
    /// The hooks only the daemon runs, in the file's order.
    pub(super) hooks: Vec<PartHook>,
    /// The rules that mark its links, in the file's order.
    pub(super) linkifiers: Vec<Linkifier>,
    pub(super) settings: BTreeMap<String, Setting>,
}

/// A program and its arguments, as `plugin.json` has them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Program {
    /// A bare name to look up, or a `./` path inside the plugin.
    pub command: String,
    /// Its arguments, before the placeholders are replaced.
    #[serde(default)]
    pub args: Vec<String>,
}

impl std::fmt::Display for Program {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let words = std::iter::once(&self.command).chain(&self.args);
        f.write_str(&shell_words::join(words))
    }
}

/// One entry of `hooks`.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct PartHook {
    pub(super) entry: Hook,
    pub(super) program: Program,
    /// The entry as written, which is what an approval is compared with.
    pub(super) written: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Written {
    requires: Option<String>,
    process: Option<Value>,
    #[serde(default)]
    hooks: Vec<Value>,
    #[serde(default)]
    linkifiers: Vec<Value>,
    #[serde(default)]
    settings: BTreeMap<String, Setting>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WrittenHook {
    event: HookEvent,
    tool: Option<ToolFilter>,
    source: Option<StartSource>,
    timeout: Option<u64>,
    on_failure: Option<OnFailure>,
    command: String,
    #[serde(default)]
    args: Vec<String>,
}

impl PartHook {
    fn read(root: &Path, written: Value) -> Result<Self, String> {
        let read = WrittenHook::deserialize(&written).map_err(|error| error.to_string())?;
        let program = Program {
            command: read.command,
            args: read.args,
        };
        self::program(root, &program.command)?;
        let entry = Hook {
            event: read.event,
            tool: read.tool,
            source: read.source,
            command: None,
            followup: None,
            skill: None,
            side_chat: None,
            mcp_tool: None,
            timeout: read.timeout,
            on_failure: read.on_failure,
        };
        entry.check_moment()?;
        Ok(Self {
            entry,
            program,
            written,
        })
    }
}

impl Part {
    /// Reads what `extensions["app.uniji"]` of the plugin at `root` holds.
    pub(super) fn read(root: &Path, written: &Value) -> Result<Self, String> {
        if let Some((name, _)) = written
            .as_object()
            .into_iter()
            .flatten()
            .find(|(_, value)| value.is_null())
        {
            return Err(format!("`{name}` is null"));
        }
        let read = Written::deserialize(written).map_err(|error| error.to_string())?;
        let process = read.process.as_ref().map(|process| {
            let process = Program::deserialize(process).map_err(|error| error.to_string())?;
            program(root, &process.command).map(|_| process)
        });
        let process = process
            .transpose()
            .map_err(|why| format!("`process`: {why}"))?;
        let hooks = read
            .hooks
            .into_iter()
            .enumerate()
            .map(|(index, hook)| {
                PartHook::read(root, hook).map_err(|why| format!("`hooks[{index}]`: {why}"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let linkifiers = linkifiers(root, read.linkifiers)?;
        for (name, setting) in &read.settings {
            setting
                .check(name)
                .map_err(|why| format!("the setting `{name}` {why}"))?;
        }
        let requires = read
            .requires
            .map(|range| {
                VersionReq::parse(&range)
                    .map_err(|error| format!("`requires` is no range: {error}"))
            })
            .transpose()?;
        let is_versioned = process.is_some() || !hooks.is_empty() || !linkifiers.is_empty();
        if requires.is_none() && is_versioned {
            let why = "it has no `requires`, which `process`, `hooks` and `linkifiers` need";
            return Err(why.into());
        }
        Ok(Self {
            requires,
            process,
            hooks,
            linkifiers,
            settings: read.settings,
        })
    }

    /// The range it works with, when `version` is outside it. A pre-release or a build counts as
    /// the version it is of.
    pub(super) fn wants_other_than(&self, version: &Version) -> Option<String> {
        let version = Version {
            pre: Prerelease::EMPTY,
            build: BuildMetadata::EMPTY,
            ..version.clone()
        };
        let requires = self.requires.as_ref()?;
        (!requires.matches(&version)).then(|| requires.to_string())
    }
}
