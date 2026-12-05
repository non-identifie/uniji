//! `uniji config`: the keys set, where the configuration file is, what it may say, and what
//! Uniji makes of the one on disk.

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Result, bail};
use uniji_config::config_keys::{ConfigKey, config_keys};
use uniji_config::layers::Layered;
use uniji_config::{BackendKind, Instance};
use uniji_daemon::browse::Roots;

use crate::document;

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
pub fn docs(offered: &[BackendKind], out: &mut impl Write) -> Result<()> {
    let mut keys = config_keys();
    for key in &mut keys {
        if key.name == "servers.<id>.kind" {
            key.kind = crate::kinds::spelled(offered, ", ");
        }
    }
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
            crate::kinds::spelled(served, " and ")
        )?;
    }
    Ok(())
}
