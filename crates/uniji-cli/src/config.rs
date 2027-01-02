//! `uniji config`: the keys set, where the configuration file is, what it may say, and what
//! Uniji makes of the one on disk.

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Result, bail};
use uniji_config::config_keys::{ConfigKey, config_keys};
use uniji_config::layers::Layered;
use uniji_config::{BackendKind, Instance, UserConfig};
use uniji_daemon::agent_plugins::{AgentPlugins, Found};
use uniji_daemon::browse::Roots;

use crate::document;
use crate::server_kind::ServerKind;

pub(crate) fn config_file() -> Result<PathBuf> {
    match uniji_config::config_path() {
        Some(path) => Ok(path),
        None => bail!("this platform has no home directory, so Uniji has no configuration file"),
    }
}

/// `uniji config path`: where the configuration file is.
///
/// # Errors
///
/// When this platform has no home directory or `out` cannot be written.
pub fn path(out: &mut impl Write) -> Result<()> {
    writeln!(out, "{}", config_file()?.display())?;
    Ok(())
}

/// Every key off its default, as `key = value  # origin`.
///
/// # Errors
///
/// When `out` cannot be written.
pub fn show(layered: &Layered, json: bool, out: &mut impl Write) -> Result<()> {
    let changed = layered.changed();
    if json {
        return document::emit(
            &document::ConfigList {
                keys: changed
                    .into_iter()
                    .map(|key| document::ConfigKey {
                        key: key.key.to_string(),
                        value: key.value.to_string(),
                        origin: key.origin.to_string(),
                    })
                    .collect(),
            },
            out,
        );
    }
    if changed.is_empty() {
        writeln!(out, "every key has its default value")?;
    }
    for key in changed {
        writeln!(out, "{} = {}  # {}", key.key, key.value, key.origin)?;
    }
    Ok(())
}

/// `uniji config docs`: every key the file accepts, with its default.
///
/// # Errors
///
/// When `out` cannot be written.
pub fn docs(kinds: &[ServerKind], out: &mut impl Write) -> Result<()> {
    let mut keys = config_keys();
    for key in &mut keys {
        if key.name == "servers.<id>.kind" {
            key.kind = crate::kinds::spelled(&crate::server_kind::names(kinds), ", ");
        }
    }
    let after_servers = keys
        .iter()
        .rposition(|key| key.name.starts_with("servers.<id>"))
        .map_or(keys.len(), |last| last + 1);
    keys.splice(
        after_servers..after_servers,
        kinds.iter().flat_map(sub_table),
    );
    let (experimental, supported): (Vec<_>, Vec<_>) = keys.iter().partition(|key| key.experimental);
    for (index, key) in supported.into_iter().enumerate() {
        if index > 0 {
            writeln!(out)?;
        }
        write_key(key, key.name.rsplit('.').next().unwrap_or(&key.name), out)?;
    }
    if !experimental.is_empty() {
        writeln!(out, "\nExperimental keys, which can go without notice\n")?;
        for key in experimental {
            write_key(key, &key.name, out)?;
        }
    }
    Ok(())
}

/// `[servers.<id>.<kind>]` and its keys, for a kind that registers any.
fn sub_table(kind: &ServerKind) -> Vec<ConfigKey> {
    if kind.keys.is_empty() {
        return Vec::new();
    }
    let table = format!("servers.<id>.{}", kind.name);
    let key = |name: String, shape: &str, read_by: Option<&str>, doc: String| ConfigKey {
        name,
        kind: shape.into(),
        required: false,
        default: None,
        default_text: None,
        experimental: false,
        read_by: read_by.map(str::to_string),
        doc,
    };
    let mut keys = vec![key(
        table.clone(),
        "table",
        None,
        format!("What only a `{}` server reads.", kind.name),
    )];
    keys.extend(kind.keys.iter().map(|(name, doc)| {
        key(
            format!("{table}.{name}"),
            "string",
            Some("daemon, client"),
            (*doc).to_string(),
        )
    }));
    keys
}

fn write_key(key: &ConfigKey, leaf: &str, out: &mut impl Write) -> Result<()> {
    if key.is_table() {
        writeln!(out, "[{}]", key.name)?;
        return write_doc(&key.doc, "    ", out);
    }
    let mut facts = vec![key.kind.clone()];
    facts.push(if key.required { "required" } else { "optional" }.to_string());
    if let Some(default) = key.default_text.as_ref().or(key.default.as_ref()) {
        facts.push(format!("default {default}"));
    }
    if let Some(read_by) = &key.read_by {
        facts.push(format!("read by {read_by}"));
    }
    writeln!(out, "  {leaf}  ({})", facts.join(", "))?;
    write_doc(&key.doc, "      ", out)
}

fn write_doc(doc: &str, indent: &str, out: &mut impl Write) -> Result<()> {
    for line in doc.lines() {
        if line.is_empty() {
            writeln!(out)?;
        } else {
            writeln!(out, "{indent}{line}")?;
        }
    }
    Ok(())
}

/// Reads `path` the way the daemon does, with this run's `--config` over it,
/// and prints what it resolves to. A refusal is an error, so the exit status
/// carries the verdict; a server whose kind is not in `served` is named, not
/// refused, since another build reading the same file may connect to it.
///
/// # Errors
///
/// When the file cannot be read or is refused, or `out` cannot be written.
pub fn check(
    path: &Path,
    instance: &Instance,
    served: &[BackendKind],
    json: bool,
    out: &mut impl Write,
) -> Result<()> {
    check_layered(
        path,
        &Layered::load_from(path, &[])?,
        instance,
        served,
        json,
        out,
    )
}

/// [`check`] over configuration already layered.
///
/// # Errors
///
/// When the configuration is refused or `out` cannot be written.
pub fn check_layered(
    path: &Path,
    layered: &Layered,
    instance: &Instance,
    served: &[BackendKind],
    json: bool,
    out: &mut impl Write,
) -> Result<()> {
    let config = &layered.config;
    let catalog = config.resolve(path)?;
    let roots = Roots::resolve(&config.files.roots, instance)?;
    let plugins = agent_plugins(config, instance);
    let found = plugins.read();
    let unserved: Vec<(&String, &BackendKind)> = config
        .backends
        .iter()
        .map(|(id, backend)| (id, &backend.kind))
        .filter(|(_, kind)| !served.contains(kind))
        .collect();
    if json {
        return document::emit(
            &document::ConfigCheck {
                file: path.display().to_string(),
                present: path.exists(),
                config,
                unknown_keys: config.unknown_keys(),
                unserved_servers: unserved.iter().map(|(id, _)| (*id).clone()).collect(),
                agent_plugins: document::AgentPluginFolder::of(&plugins, &found),
            },
            out,
        );
    }

    let state = if path.exists() {
        "present"
    } else {
        "absent, Uniji's defaults apply"
    };
    writeln!(out, "file: {} ({state})", path.display())?;
    if let Some(default) = catalog.default_adapter() {
        writeln!(out, "default agent: {}", default.id)?;
        writeln!(out, "agents:")?;
        for adapter in catalog.adapters() {
            writeln!(out, "  {}: {}", adapter.id, adapter.command)?;
        }
    } else {
        writeln!(out, "agents: none, {}", config.no_agent_hint())?;
    }
    if config.files.roots.is_empty() {
        writeln!(
            out,
            "files.roots: none declared, so the directory `uniji daemon` starts in is the only root (here {})",
            roots
                .as_slice()
                .first()
                .map_or_else(String::new, |root| root.display().to_string()),
        )?;
    } else {
        writeln!(out, "files.roots:")?;
        for root in roots.as_slice() {
            writeln!(out, "  {}", root.display())?;
        }
    }
    if !config.sessions.directories.is_empty() {
        writeln!(out, "sessions.directories:")?;
        for directory in &config.sessions.directories {
            writeln!(out, "  {}", directory.display())?;
        }
    }
    writeln!(out, "sessions.auto-title: {}", config.sessions.auto_title)?;
    list_explainer(config, out)?;
    list_plugins(&plugins, &found, out)?;
    writeln!(
        out,
        "worktrees.exclude-from-backups: {}",
        config.worktrees.exclude_from_backups
    )?;
    writeln!(
        out,
        "redaction.agent-stderr: {}",
        config.redaction.adapter_stderr
    )?;
    match config.listener_address(path)? {
        Some(address) => writeln!(out, "listener.address: {address}")?,
        None => writeln!(
            out,
            "listener.address: none, so no listener unless --listen names one"
        )?,
    }
    for key in config.unknown_keys() {
        if let Some(renamed) = uniji_config::renamed_key(&key) {
            writeln!(out, "ignored, renamed key: {key} is now {renamed}")?;
        } else {
            writeln!(out, "ignored, unknown key: {key}")?;
        }
    }
    for (id, kind) in unserved {
        writeln!(
            out,
            "skipped, servers.{id}: this uniji connects to {} servers only, not {kind}",
            crate::kinds::listed(served)
        )?;
    }
    Ok(())
}

/// The plugins `config` names, as the daemon of `instance` reads them.
pub fn agent_plugins(config: &UserConfig, instance: &Instance) -> AgentPlugins {
    let number = |part: &str| part.parse().unwrap_or(0);
    let version = semver::Version::new(
        number(env!("CARGO_PKG_VERSION_MAJOR")),
        number(env!("CARGO_PKG_VERSION_MINOR")),
        number(env!("CARGO_PKG_VERSION_PATCH")),
    );
    AgentPlugins::configured(&config.plugins, instance, version)
}

fn list_explainer(config: &UserConfig, out: &mut impl Write) -> Result<()> {
    for (key, value) in [
        ("explain.agent", &config.explain.agent),
        ("explain.model", &config.explain.model),
    ] {
        if let Some(value) = value {
            writeln!(out, "{key}: {value}")?;
        }
    }
    Ok(())
}

/// The plugins with hooks, listed since another tool may have put them there.
fn list_plugins(plugins: &AgentPlugins, found: &Found, out: &mut impl Write) -> Result<()> {
    let Some(folder) = plugins.folder() else {
        return Ok(writeln!(out, "plugins.folder: false")?);
    };
    let count = match found.plugins.len() {
        0 => "no plugin has hooks",
        1 => "1 plugin has hooks",
        _ => "several plugins have hooks",
    };
    writeln!(out, "plugins.folder: {} ({count})", folder.display())?;
    for plugin in &found.plugins {
        let handlers = plugin.handlers.iter();
        let hooks: Vec<String> = handlers
            .map(|one| format!("{} {}", one.event, one.command))
            .collect();
        writeln!(out, "  {}: {}", plugin.directory, hooks.join(", "))?;
    }
    for problem in &found.problems {
        writeln!(out, "  not run, {}: {}", problem.of, problem.detail)?;
    }
    Ok(())
}

pub(crate) fn listen_addr(
    config: &uniji_config::UserConfig,
) -> Result<Option<std::net::SocketAddr>> {
    if config.listener.address.is_none() {
        return Ok(None);
    }
    Ok(config.listener_address(&config_file()?)?)
}
