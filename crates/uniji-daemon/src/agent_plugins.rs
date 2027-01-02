//! The plugins of the folder `plugins.folder` names, read for the hooks of their `hooks.json`
//! and for the `app.uniji` part of their `plugin.json`, as [Agent Plugins 1.1.0](https://github.com/agentplugins/agent-plugins-spec/blob/3d00b03/spec/1.1.0.md)
//! §4.1, §5, §7.3.1, §7.3.2 and §8.1 have it. Another tool puts them there, so a plugin that
//! does not read costs itself and nothing else.

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::io::Read as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};

use rustix::fs::OFlags;
use semver::Version;
use serde_json::{Map, Value};
use uniji_config::HookEvent;
use uniji_server::linkifiers::Linkifiers;

mod approvals;
mod launch;
mod listing;
mod part;
mod settings;

pub use approvals::{Approval, Approvals, Component, Standing};
pub use launch::{Launch, SETTINGS_ENV, TOKEN_ENV};
pub use listing::{LIST_PLUGINS, ListPluginsResponse, PluginListing, PluginProblem, PluginState};
pub use part::{Part, Program};

const MANIFEST: &str = "plugin.json";
const HOOKS: &str = "hooks.json";
const MANIFEST_SCHEMA: &str = "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json";
const HOOKS_SCHEMA: &str = "https://agent-plugins.org/schemas/1.1.0/hooks.schema.json";

/// A key of `[plugins]`, so no plugin's folder can be set under that name.
const RESERVED: &str = "folder";

/// The most of a manifest or a `hooks.json` that is read, in bytes.
const FILE_LIMIT: u64 = 256 * 1024;

/// The most handlers one plugin runs on one event.
const HANDLERS_LIMIT: usize = 32;

/// The events of the standard, by its names, which are Uniji's own.
const EVENTS: [HookEvent; 5] = [
    HookEvent::SessionStart,
    HookEvent::UserPromptSubmit,
    HookEvent::PreToolUse,
    HookEvent::PostToolUse,
    HookEvent::Stop,
];

/// Where plugins are looked for, where they keep their data and what a person set for them.
/// Empty, it finds none.
#[derive(Debug, Clone)]
pub struct AgentPlugins {
    folder: Option<PathBuf>,
    /// Where the hooks of `hooks.json` keep theirs, the same for every daemon.
    data: Option<PathBuf>,
    /// The data directory of the daemon that runs the `app.uniji` parts.
    daemon_dir: PathBuf,
    version: Version,
    given: settings::Given,
    /// Whether a person named the folder, so one that is not there is worth saying.
    is_named: bool,
}

impl Default for AgentPlugins {
    fn default() -> Self {
        Self {
            folder: None,
            data: None,
            daemon_dir: PathBuf::new(),
            version: Version::new(0, 0, 0),
            given: settings::Given::default(),
            is_named: false,
        }
    }
}

/// What a folder holds.
#[derive(Debug, Default)]
pub struct Found {
    /// Every plugin, by directory name.
    pub installed: Vec<Installed>,
    /// The plugins whose `hooks.json` runs, by directory name.
    pub plugins: Vec<AgentPlugin>,
    /// What was left out, and why.
    pub problems: Vec<Problem>,
}

/// One plugin of the folder, as its manifest was read.
#[derive(Debug, Clone, PartialEq)]
pub struct Installed {
    /// The name of its directory in the folder, which it is known by.
    pub directory: String,
    /// Its resolved root.
    pub root: PathBuf,
    /// The directory its `app.uniji` part keeps its data in, which belongs to one daemon.
    pub data: PathBuf,
    /// What its manifest calls it, or its directory where the manifest does not say.
    pub name: String,
    /// Its own version.
    pub version: Option<String>,
    /// The bytes of its manifest, so any change to it is seen.
    pub manifest: Vec<u8>,
    /// What it asks of the daemon, if it asks anything and that reads.
    pub part: Option<Part>,
    /// What keeps its `app.uniji` part from running.
    pub hold: Option<Hold>,
    settings: settings::Values,
}

/// Why a plugin's `app.uniji` part does not run, before anyone is asked to approve it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Hold {
    /// The part, or the whole manifest, does not read.
    LeftOut(String),
    /// It works with this range of versions, and this one is outside it.
    OtherVersion(String),
    /// A setting is wrong, which stops its `hooks.json` too.
    Disabled(String),
    /// This setting has no value, which stops its `hooks.json` too.
    Setting(String),
}

impl Hold {
    fn stops_everything(&self) -> bool {
        matches!(self, Self::Disabled(_) | Self::Setting(_))
    }

    fn problem(&self, version: &Version) -> String {
        match self {
            Self::LeftOut(why) => format!("its `app.uniji` part is left out: {why}"),
            Self::OtherVersion(range) => {
                format!("its `app.uniji` part works with {range}, and this is {version}")
            }
            Self::Disabled(why) => format!("it is disabled: {why}"),
            Self::Setting(name) => format!("it waits for its setting `{name}`"),
        }
    }
}

/// One plugin whose `hooks.json` runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentPlugin {
    /// The name of its directory in the folder, which no other plugin there shares.
    pub directory: String,
    /// Its resolved root.
    pub root: PathBuf,
    /// The directory it keeps its data in, created before a handler runs.
    pub data: PathBuf,
    /// Its handlers, in the file's order within an event.
    pub handlers: Vec<PluginHandler>,
}

/// One handler of a plugin's `hooks.json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginHandler {
    /// The event it runs on.
    pub event: HookEvent,
    /// The command as written.
    pub command: String,
    pub(crate) args: Vec<String>,
}

/// Something of the folder that does not run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    /// The plugin's directory, or the folder itself.
    pub of: String,
    /// What is wrong with it.
    pub detail: String,
    /// Whether the plugin's own [`Hold`] says it too.
    pub is_its_hold: bool,
}

impl PluginHandler {
    /// What to launch now, since the package may have changed since it was read: a bare name, or
    /// a path resolved inside `root`.
    pub(crate) fn program(&self, root: &Path) -> Result<PathBuf, String> {
        let program = program(root, &self.command)?;
        if !self.command.contains('/') {
            return Ok(program);
        }
        launched(root, &program, &self.command)
    }
}

/// The file at `path` as it resolves now, which is what runs: only one inside `root`.
fn launched(root: &Path, path: &Path, command: &str) -> Result<PathBuf, String> {
    match inside(root, path) {
        Ok(Some(resolved)) => Ok(resolved),
        Ok(None) => Err(outside(command)),
        Err(_) => Err(format!("`{command}` is not there")),
    }
}

fn outside(command: &str) -> String {
    format!("`{command}` is not a `./` path inside the plugin")
}

impl AgentPlugins {
    /// The folder `table` names, or the default one, for the daemon of `instance`. `version` is
    /// what a plugin's `requires` is compared with.
    #[must_use]
    pub fn configured(
        table: &uniji_config::AgentPlugins,
        instance: &uniji_config::Instance,
        version: Version,
    ) -> Self {
        let folder = match &table.folder {
            None => uniji_config::AgentPlugins::default_folder(),
            Some(uniji_config::PluginFolder::Folder(folder)) => Some(folder.clone()),
            Some(_) => None,
        };
        Self {
            folder,
            data: uniji_config::AgentPlugins::data_dir(),
            daemon_dir: instance.data_dir().to_path_buf(),
            version,
            given: settings::Given::read(table.settings(), &instance.secrets()),
            is_named: table.folder.is_some(),
        }
    }

    /// The plugins of `folder`, each keeping its data in a directory of `data`.
    #[must_use]
    pub fn at(folder: PathBuf, data: PathBuf) -> Self {
        Self {
            folder: Some(folder),
            data: Some(data),
            is_named: true,
            ..Self::default()
        }
    }

    /// The same plugins, run by a daemon of `version` that keeps its files in `data_dir`.
    #[must_use]
    pub fn of_daemon(self, data_dir: PathBuf, version: Version) -> Self {
        Self {
            daemon_dir: data_dir,
            version,
            ..self
        }
    }

    /// The same plugins, with the settings `table` gives them.
    #[must_use]
    pub fn with_settings(
        self,
        table: &uniji_config::AgentPlugins,
        secrets: &uniji_config::SecretStore,
    ) -> Self {
        Self {
            given: settings::Given::read(table.settings(), secrets),
            ..self
        }
    }

    /// What the person approved for the daemon.
    #[must_use]
    pub fn approvals(&self) -> Approvals {
        Approvals::in_dir(&self.daemon_dir)
    }

    /// The folder read, if one is.
    #[must_use]
    pub fn folder(&self) -> Option<&Path> {
        self.folder.as_deref()
    }

    /// Reads the folder as it is now, so a plugin another tool installs or removes needs no
    /// restart.
    #[must_use]
    pub fn read(&self) -> Found {
        let mut found = self.read_folder();
        if self.folder.is_some() {
            for folder in self.given.folders() {
                let is_there = |one: &Installed| one.directory == folder;
                if !found.installed.iter().any(is_there) {
                    let why = "no plugin that loads is in a folder of that name, so its settings are not read";
                    found.problem(&format!("plugins.{folder}"), why);
                }
            }
        }
        found
    }

    fn read_folder(&self) -> Found {
        let mut found = Found::default();
        let (Some(folder), Some(data)) = (&self.folder, &self.data) else {
            return found;
        };
        let children = match std::fs::read_dir(folder) {
            Ok(children) => children,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && !self.is_named => {
                return found;
            }
            Err(error) => {
                found.problem(&folder.display().to_string(), error.to_string());
                return found;
            }
        };
        let mut names: Vec<_> = children.flatten().map(|child| child.file_name()).collect();
        names.sort();
        for name in names {
            found.add(self, &folder.join(&name), &name, data);
        }
        found
    }
}

impl Found {
    /// Whether any plugin has a handler on `event`.
    #[must_use]
    pub fn reaches(&self, event: HookEvent) -> bool {
        let mut plugins = self.plugins.iter();
        plugins.any(|plugin| plugin.handlers.iter().any(|one| one.event == event))
    }

    /// The built-in linkifier rules, then those of the plugins that load, in folder order.
    #[must_use]
    pub fn linkifiers(&self) -> Linkifiers {
        let loaded = self.installed.iter().filter(|plugin| plugin.hold.is_none());
        let parts = loaded.filter_map(|plugin| plugin.part.as_ref());
        Linkifiers::built_in().followed_by(parts.flat_map(|part| part.linkifiers.clone()))
    }

    fn problem(&mut self, of: &str, detail: impl Into<String>) {
        self.problems.push(Problem {
            of: of.to_string(),
            detail: detail.into(),
            is_its_hold: false,
        });
    }

    fn add(&mut self, of: &AgentPlugins, child: &Path, name: &OsStr, data: &Path) {
        let has = |file: &str| child.join(file).symlink_metadata().is_ok();
        if !has(MANIFEST) {
            return;
        }
        let directory = name.to_string_lossy().into_owned();
        if directory == RESERVED {
            let why = format!("`plugins.{RESERVED}` is a key of its own: give it another name");
            return self.problem(&directory, why);
        }
        let Ok(root) = std::fs::canonicalize(child) else {
            return self.problem(&directory, "its directory does not resolve");
        };
        if let Some(other) = self.installed.iter().find(|plugin| plugin.root == root) {
            let same = format!("it is the plugin `{}` again", other.directory);
            return self.problem(&directory, same);
        }
        let mut notes = Vec::new();
        let (installed, reads) = self.installed(of, &directory, root.clone(), &mut notes);
        let is_stopped = installed.hold.as_ref().is_some_and(Hold::stops_everything);
        let held = installed.hold.as_ref().map(|hold| match &reads {
            Ok(()) => hold.problem(&of.version),
            Err(why) => why.clone(),
        });
        self.problems.extend(held.map(|detail| Problem {
            of: directory.clone(),
            detail,
            is_its_hold: true,
        }));
        self.installed.push(installed);
        if reads.is_err() {
            return;
        }
        let read = if is_stopped || !has(HOOKS) {
            Ok(Vec::new())
        } else {
            package_json(&root, HOOKS).and_then(|hooks| handlers(&root, &hooks, &mut notes))
        };
        for note in notes {
            self.problem(&directory, note);
        }
        match read {
            Err(why) => self.problem(&directory, why),
            Ok(handlers) if handlers.is_empty() => {}
            Ok(handlers) => self.plugins.push(AgentPlugin {
                directory,
                root,
                data: data.join(name),
                handlers,
            }),
        }
    }

    /// The plugin at `root`, and whether its manifest reads.
    fn installed(
        &self,
        of: &AgentPlugins,
        directory: &str,
        root: PathBuf,
        notes: &mut Vec<String>,
    ) -> (Installed, Result<(), String>) {
        let mut plugin = Installed {
            directory: directory.to_string(),
            data: of.daemon_dir.join("plugins").join(directory),
            name: directory.to_string(),
            version: None,
            manifest: Vec::new(),
            part: None,
            hold: None,
            settings: settings::Values::default(),
            root,
        };
        let mut read = || {
            plugin.manifest = package_bytes(&plugin.root, MANIFEST)?;
            let manifest = json(MANIFEST, &plugin.manifest)?;
            check_manifest(&manifest, notes)?;
            Ok(manifest)
        };
        let manifest = match read() {
            Ok(manifest) => manifest,
            Err(why) => {
                plugin.hold = Some(Hold::LeftOut(String::clone(&why)));
                return (plugin, Err(why));
            }
        };
        let text = |key: &str| manifest.get(key).and_then(Value::as_str).map(String::from);
        plugin.name = text("name").unwrap_or(plugin.name);
        plugin.version = text("version");
        let written = manifest
            .get("extensions")
            .and_then(|spaces| spaces.get(part::NAMESPACE));
        match self.part(&plugin, written) {
            Ok(part) => plugin.part = part,
            Err(why) => plugin.hold = Some(Hold::LeftOut(why)),
        }
        if plugin.hold.is_none() {
            let settled = plugin.settled(of);
            match settled {
                Ok(values) => plugin.settings = values,
                Err(hold) => plugin.hold = Some(hold),
            }
        }
        (plugin, Ok(()))
    }

    /// What `plugin` asks of the daemon, unless an earlier folder has its name and asks too: a
    /// name is one plugin's on the wire.
    fn part(&self, plugin: &Installed, written: Option<&Value>) -> Result<Option<Part>, String> {
        let Some(written) = written else {
            return Ok(None);
        };
        let mut earlier = self.installed.iter();
        let same = earlier.find(|other| other.part.is_some() && other.name == plugin.name);
        if let Some(same) = same {
            let (name, other) = (&plugin.name, &same.directory);
            return Err(format!("the plugin in `{other}` is named `{name}` too"));
        }
        Part::read(&plugin.root, written).map(Some)
    }
}

impl Installed {
    fn settled(&self, of: &AgentPlugins) -> Result<settings::Values, Hold> {
        let range = self
            .part
            .as_ref()
            .map(|part| part.wants_other_than(&of.version));
        if let Some(range) = range.flatten() {
            return Err(Hold::OtherVersion(range));
        }
        let none = BTreeMap::new();
        let offered = self.part.as_ref().map_or(&none, |part| &part.settings);
        of.given.settle(&self.directory, offered)
    }
}

/// `path`, resolved, when it is inside `root`, which is resolved already.
fn inside(root: &Path, path: &Path) -> std::io::Result<Option<PathBuf>> {
    let resolved = std::fs::canonicalize(path)?;
    Ok(resolved.starts_with(root).then_some(resolved))
}

fn package_json(root: &Path, name: &str) -> Result<Value, String> {
    json(name, &package_bytes(root, name)?)
}

fn json(name: &str, bytes: &[u8]) -> Result<Value, String> {
    serde_json::from_slice(bytes).map_err(|error| format!("`{name}` is not JSON: {error}"))
}

fn package_bytes(root: &Path, name: &str) -> Result<Vec<u8>, String> {
    let read = || -> std::io::Result<Result<Vec<u8>, &str>> {
        let Some(path) = inside(root, &root.join(name))? else {
            return Ok(Err("resolves outside the plugin"));
        };
        // Without `NONBLOCK`, opening a named pipe waits for a writer.
        let flags = OFlags::NONBLOCK | OFlags::NOFOLLOW;
        let file = std::fs::File::options()
            .read(true)
            .custom_flags(flags.bits().cast_signed())
            .open(path)?;
        if !file.metadata()?.is_file() {
            return Ok(Err("is not a file"));
        }
        let mut bytes = Vec::new();
        file.take(FILE_LIMIT + 1).read_to_end(&mut bytes)?;
        Ok(if bytes.len() as u64 > FILE_LIMIT {
            Err("is over 256 KiB")
        } else {
            Ok(bytes)
        })
    };
    read()
        .map_err(|error| format!("`{name}` does not read: {error}"))?
        .map_err(|why| format!("`{name}` {why}"))
}

fn object<'a>(value: &'a Value, what: &str) -> Result<&'a Map<String, Value>, String> {
    value
        .as_object()
        .ok_or_else(|| format!("{what} is not an object"))
}

fn targets(file: &Map<String, Value>, name: &str, schema: &str) -> Result<(), String> {
    match file.get("$schema").and_then(Value::as_str) {
        Some(targeted) if targeted == schema => Ok(()),
        Some(other) => Err(format!(
            "`{name}` targets `{other}`, and Uniji reads `{schema}`"
        )),
        None => Err(format!("`{name}` has no `$schema`")),
    }
}

fn check_manifest(manifest: &Value, notes: &mut Vec<String>) -> Result<(), String> {
    let manifest = object(manifest, "`plugin.json`")?;
    targets(manifest, MANIFEST, MANIFEST_SCHEMA)?;
    for (key, value) in manifest {
        let is_valid = match key.as_str() {
            "$schema" => true,
            "name" => value.as_str().is_some_and(is_plugin_name),
            "version" | "displayName" | "description" | "homepage" | "repository" | "license"
            | "privacyPolicyUrl" | "termsOfServiceUrl" => value.is_string(),
            "author" => value.as_object().is_some_and(|author| {
                author.iter().all(|(key, value)| {
                    matches!(key.as_str(), "name" | "email" | "url") && value.is_string()
                })
            }),
            "keywords" => value
                .as_array()
                .is_some_and(|words| words.iter().all(Value::is_string)),
            "extensions" => is_extensions(value),
            _ => {
                notes.push(format!("`plugin.json` has an unknown `{key}`, ignored"));
                true
            }
        };
        if !is_valid {
            return Err(format!("`plugin.json` has an invalid `{key}`"));
        }
    }
    match manifest.get("name") {
        Some(_) => Ok(()),
        None => Err("`plugin.json` has no `name`".into()),
    }
}

fn is_extensions(value: &Value) -> bool {
    value
        .as_object()
        .is_some_and(|spaces| spaces.values().all(Value::is_object))
}

fn is_plugin_name(name: &str) -> bool {
    let is_alphanumeric = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    (1..=64).contains(&name.len())
        && name
            .chars()
            .all(|c| is_alphanumeric(c) || matches!(c, '-' | '.'))
        && name.starts_with(is_alphanumeric)
        && name.ends_with(is_alphanumeric)
        && !name.contains("--")
        && !name.contains("..")
}

fn handlers(
    root: &Path,
    file: &Value,
    notes: &mut Vec<String>,
) -> Result<Vec<PluginHandler>, String> {
    let file = object(file, "`hooks.json`")?;
    targets(file, HOOKS, HOOKS_SCHEMA)?;
    if let Some(key) = file
        .keys()
        .find(|key| !matches!(&***key, "$schema" | "hooks"))
    {
        return Err(format!("`hooks.json` has an unknown `{key}`"));
    }
    let members = object(
        file.get("hooks").unwrap_or(&Value::Null),
        "`hooks` of `hooks.json`",
    )?;
    let mut read = Vec::new();
    for (name, listed) in members {
        let Some(event) = EVENTS.into_iter().find(|event| event.as_str() == name) else {
            notes.push(format!("`{name}` is no event of the standard, skipped"));
            continue;
        };
        let Some(listed) = listed.as_array().filter(|listed| !listed.is_empty()) else {
            notes.push(format!("`{name}` is not a list of handlers, skipped"));
            continue;
        };
        if listed.len() > HANDLERS_LIMIT {
            notes.push(format!(
                "`{name}` has {} handlers, and the first {HANDLERS_LIMIT} run",
                listed.len()
            ));
        }
        for (index, one) in listed.iter().take(HANDLERS_LIMIT).enumerate() {
            match handler(root, event, one) {
                Ok(handler) => read.push(handler),
                Err(why) => notes.push(format!("`{name}` handler {}: {why}, skipped", index + 1)),
            }
        }
    }
    Ok(read)
}

fn handler(root: &Path, event: HookEvent, value: &Value) -> Result<PluginHandler, String> {
    let fields = object(value, "it")?;
    let mut args = Vec::new();
    for (key, value) in fields {
        match key.as_str() {
            "command" => {}
            "args" => {
                let words = value.as_array().into_iter().flatten();
                args = words
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect();
                if value.as_array().map(Vec::len) != Some(args.len()) {
                    return Err("`args` is not a list of strings".into());
                }
            }
            "extensions" if is_extensions(value) => {}
            "extensions" => return Err("`extensions` is not an object of objects".into()),
            other => return Err(format!("it has an unknown `{other}`")),
        }
    }
    let command = fields
        .get("command")
        .and_then(Value::as_str)
        .ok_or("it has no `command` text")?;
    program(root, command)?;
    Ok(PluginHandler {
        event,
        command: command.to_string(),
        args,
    })
}

/// What `command` launches. A file that is not there stays, so running it fails and says so.
fn program(root: &Path, command: &str) -> Result<PathBuf, String> {
    if !command.contains(['/', '\\']) {
        let is_name = !matches!(command, "" | "." | "..") && !command.contains(char::is_whitespace);
        return is_name
            .then(|| command.into())
            .ok_or_else(|| format!("`{command}` is not one executable"));
    }
    let outside = || outside(command);
    let relative = command.strip_prefix("./").ok_or_else(outside)?;
    let path = root.join(relative);
    match inside(root, &path) {
        Ok(resolved) => resolved.ok_or_else(outside),
        Err(_) => Path::new(relative)
            .components()
            .all(|part| matches!(part, std::path::Component::Normal(_)))
            .then_some(path)
            .ok_or_else(outside),
    }
}

/// `text` with the two placeholders of §9.2 replaced, once: what a replacement brings in is not
/// read again.
pub(crate) fn expanded(text: &str, root: &str, data: &str) -> String {
    let places = [("${PLUGIN_ROOT}", root), ("${PLUGIN_DATA}", data)];
    let mut out = String::new();
    let mut rest = text;
    while let Some((at, name, value)) = places
        .iter()
        .filter_map(|(name, value)| Some((rest.find(name)?, name, value)))
        .min_by_key(|(at, ..)| *at)
    {
        out.push_str(&rest[..at]);
        out.push_str(value);
        rest = &rest[at + name.len()..];
    }
    out + rest
}

#[cfg(test)]
mod tests;
