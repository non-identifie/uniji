//! The plugins of the folder `plugins.folder` names, read for the hooks of their
//! `hooks.json`, as [Agent Plugins 1.1.0](https://github.com/agentplugins/agent-plugins-spec/blob/3d00b03/spec/1.1.0.md)
//! §4.1, §5, §7.3.1 and §7.3.2 have it. Another tool puts them there, so a plugin that does not
//! read costs its own hooks and nothing else.

use std::ffi::OsStr;
use std::io::Read as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};

use rustix::fs::OFlags;
use serde_json::{Map, Value};
use uniji_config::HookEvent;

const MANIFEST: &str = "plugin.json";
const HOOKS: &str = "hooks.json";
const MANIFEST_SCHEMA: &str = "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json";
const HOOKS_SCHEMA: &str = "https://agent-plugins.org/schemas/1.1.0/hooks.schema.json";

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

/// Where plugins are looked for, and where they keep their data. Empty, it finds none.
#[derive(Debug, Clone, Default)]
pub struct AgentPlugins {
    folder: Option<PathBuf>,
    data: Option<PathBuf>,
    /// Whether a person named the folder, so one that is not there is worth saying.
    is_named: bool,
}

/// What a folder holds.
#[derive(Debug, Default)]
pub struct Found {
    /// The plugins whose hooks run, by directory name.
    pub plugins: Vec<AgentPlugin>,
    /// What was left out, and why.
    pub problems: Vec<Problem>,
}

/// One plugin whose hooks run.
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
    /// The folder `table` names, or the default one.
    #[must_use]
    pub fn configured(table: &uniji_config::AgentPlugins) -> Self {
        let folder = match &table.folder {
            None => uniji_config::AgentPlugins::default_folder(),
            Some(uniji_config::PluginFolder::Folder(folder)) => Some(folder.clone()),
            Some(_) => None,
        };
        Self {
            folder,
            data: uniji_config::AgentPlugins::data_dir(),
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
        }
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
            found.add(&folder.join(&name), &name, data);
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

    fn problem(&mut self, of: &str, detail: impl Into<String>) {
        self.problems.push(Problem {
            of: of.to_string(),
            detail: detail.into(),
        });
    }

    fn add(&mut self, child: &Path, name: &OsStr, data: &Path) {
        let has = |file: &str| child.join(file).symlink_metadata().is_ok();
        if !has(MANIFEST) || !has(HOOKS) {
            return;
        }
        let directory = name.to_string_lossy().into_owned();
        let Ok(root) = std::fs::canonicalize(child) else {
            return self.problem(&directory, "its directory does not resolve");
        };
        if let Some(other) = self.plugins.iter().find(|plugin| plugin.root == root) {
            let same = format!("it is the plugin `{}` again", other.directory);
            return self.problem(&directory, same);
        }
        let mut notes = Vec::new();
        let read = package_json(&root, MANIFEST)
            .and_then(|manifest| check_manifest(&manifest, &mut notes))
            .and_then(|()| package_json(&root, HOOKS))
            .and_then(|hooks| handlers(&root, &hooks, &mut notes));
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
}

/// `path`, resolved, when it is inside `root`, which is resolved already.
fn inside(root: &Path, path: &Path) -> std::io::Result<Option<PathBuf>> {
    let resolved = std::fs::canonicalize(path)?;
    Ok(resolved.starts_with(root).then_some(resolved))
}

fn package_json(root: &Path, name: &str) -> Result<Value, String> {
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
    let bytes = read()
        .map_err(|error| format!("`{name}` does not read: {error}"))?
        .map_err(|why| format!("`{name}` {why}"))?;
    serde_json::from_slice(&bytes).map_err(|error| format!("`{name}` is not JSON: {error}"))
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
