//! `uniji agent outdated` and `uniji agent upgrade`.

use std::cmp::Ordering;
use std::io::Write;

use anyhow::{Context, Result, anyhow, bail};
use uniji_config::UserConfig;
use uniji_daemon::probe::Answer;

use super::command::{Binary, CommandEdit, Install, Own, Package, read};
use super::config_edit::{edit_command, lock_config, write_config};
use super::install::{install_binary, install_root};
use super::latest::{Latest, compare};
use super::registry::platform_binary;
use super::{AdapterContext, describe};
use crate::document::{self, AdapterInstall};

struct Configured {
    id: String,
    command: String,
    install: Result<Install>,
}

fn configured(id: &str, command: &str, ctx: &AdapterContext<'_>) -> Configured {
    Configured {
        id: id.to_string(),
        command: command.to_string(),
        install: read(command, &ctx.instance.adapters_dir(), ctx.on_path)
            .ok_or_else(|| anyhow!("its command cannot be read")),
    }
}

/// `uniji agent outdated`: every adapter `config` declares, with the version it answers
/// `initialize` with and the latest. A version that cannot be read is `unknown`.
///
/// # Errors
///
/// When `out` cannot be written.
pub fn outdated(
    config: &UserConfig,
    json: bool,
    ctx: &AdapterContext<'_>,
    out: &mut impl Write,
) -> Result<()> {
    let adapters: Vec<Configured> = config
        .adapters
        .iter()
        .map(|(id, adapter)| configured(id, &adapter.command, ctx))
        .collect();
    let check = ctx.check;
    let answers: Vec<Result<Answer>> = std::thread::scope(|scope| {
        let probes: Vec<_> = adapters
            .iter()
            .map(|adapter| scope.spawn(|| check(&adapter.command)))
            .collect();
        probes
            .into_iter()
            .map(|probe| {
                probe
                    .join()
                    .unwrap_or_else(|_| Err(anyhow!("the check stopped")))
            })
            .collect()
    });
    let latest = Latest::new(ctx.fetch);
    let rows: Vec<document::OutdatedAdapter> = adapters
        .iter()
        .zip(answers)
        .map(|(adapter, answer)| row(adapter, answer, &latest))
        .collect();
    if json {
        return document::emit(&document::OutdatedList { adapters: rows }, out);
    }
    for row in &rows {
        write_row(row, out)?;
    }
    if rows.is_empty() {
        writeln!(out, "{}", config.no_agent_hint())?;
    }
    Ok(())
}

fn row(
    adapter: &Configured,
    answer: Result<Answer>,
    latest: &Latest<'_>,
) -> document::OutdatedAdapter {
    let mut notes = Vec::new();
    let installed = match answer {
        Ok(answer) => {
            if answer.version.is_none() {
                notes.push("the agent names no version".to_string());
            }
            answer.version
        }
        Err(error) => {
            notes.push(format!("{error:#}"));
            None
        }
    };
    let (install, package, pinned, upgrade, newest) = match &adapter.install {
        Ok(install) => (
            kind(install),
            package(install),
            pinned(install),
            upgrade_hint(&adapter.id, install),
            latest.version(&adapter.id, install),
        ),
        Err(error) => (
            AdapterInstall::Own,
            None,
            None,
            None,
            Err(anyhow!("{error:#}")),
        ),
    };
    let newest = match newest {
        Ok(version) => Some(version),
        Err(error) => {
            notes.push(format!("{error:#}"));
            None
        }
    };
    if let (Some(pinned), Some(installed)) = (pinned, &installed)
        && compare(pinned, installed) != Some(Ordering::Equal)
    {
        notes.push(format!(
            "the command pins {pinned}, and the agent answers {installed}"
        ));
    }
    let outdated = installed
        .as_deref()
        .and_then(|installed| compare(pinned.unwrap_or(installed), newest.as_deref()?))
        .map(|order| order == Ordering::Less);
    if upgrade.is_none() {
        notes.push(match &adapter.install {
            Ok(Install::Npx(_) | Install::Uvx(_)) => "the command pins no version".to_string(),
            _ => "it is upgraded the way it was installed".to_string(),
        });
    }
    document::OutdatedAdapter {
        id: adapter.id.clone(),
        install,
        package,
        installed,
        latest: newest,
        outdated,
        upgrade,
        notes,
    }
}

fn kind(install: &Install) -> AdapterInstall {
    match install {
        Install::Npx(_) => AdapterInstall::Npx,
        Install::Uvx(_) => AdapterInstall::Uvx,
        Install::Binary(_) => AdapterInstall::Binary,
        Install::Own(_) => AdapterInstall::Own,
    }
}

fn package(install: &Install) -> Option<String> {
    match install {
        Install::Npx(package) | Install::Uvx(package) => package.name.clone(),
        Install::Binary(_) => None,
        Install::Own(own) => own.npm.clone(),
    }
}

fn pinned(install: &Install) -> Option<&str> {
    match install {
        Install::Npx(package) | Install::Uvx(package) => {
            package.pin.as_ref().map(|pin| pin.version.as_str())
        }
        Install::Binary(binary) => Some(&binary.version),
        Install::Own(_) => None,
    }
}

fn upgrade_hint(id: &str, install: &Install) -> Option<String> {
    match install {
        Install::Own(own) => own.upgrade.clone(),
        _ => pinned(install).map(|_| upgrade_verb(id)),
    }
}

/// `uniji agent upgrade <id>`, as a shell reads it whatever the id holds.
pub(super) fn upgrade_verb(id: &str) -> String {
    let dashes = if id.starts_with('-') { "-- " } else { "" };
    format!("uniji agent upgrade {dashes}{}", shell_words::quote(id))
}

fn write_row(row: &document::OutdatedAdapter, out: &mut impl Write) -> Result<()> {
    let version = |version: &Option<String>| version.clone().unwrap_or("unknown".to_string());
    let install = match row.install {
        AdapterInstall::Npx => "npx",
        AdapterInstall::Uvx => "uvx",
        AdapterInstall::Binary => "binary",
        AdapterInstall::Own => "own",
    };
    let status = match row.outdated {
        Some(true) => "outdated",
        Some(false) => "current",
        None => "unknown",
    };
    writeln!(
        out,
        "{}\t{}\t{}\t{status}\t{install}\t{}",
        row.id,
        version(&row.installed),
        version(&row.latest),
        row.upgrade.as_deref().unwrap_or("-"),
    )?;
    for note in &row.notes {
        writeln!(out, "  note: {note}")?;
    }
    Ok(())
}

/// `uniji agent upgrade`: moves each adapter in `ids`, or every one, to its latest version,
/// keeping how it is installed.
///
/// # Errors
///
/// An id that is not configured, before anything is fetched; else after the others are done,
/// naming the adapters that were not upgraded.
pub fn upgrade(ids: &[String], ctx: &AdapterContext<'_>, out: &mut impl Write) -> Result<()> {
    let config = UserConfig::load_from(ctx.config_path)?;
    for id in ids {
        if !config.adapters.contains_key(id) {
            bail!("{id:?} is not configured; `uniji agent outdated` lists what is");
        }
    }
    let chosen: Vec<_> = config
        .adapters
        .iter()
        .filter(|(id, _)| ids.is_empty() || ids.contains(id))
        .collect();
    if chosen.is_empty() {
        writeln!(out, "{}", config.no_agent_hint())?;
    }
    let latest = Latest::new(ctx.fetch);
    let mut written = Vec::new();
    let mut failed = Vec::new();
    for (id, adapter) in chosen {
        let adapter = configured(id, &adapter.command, ctx);
        match upgrade_one(&adapter, &latest, ctx, out) {
            Ok(true) => written.push(id.as_str()),
            Ok(false) => {}
            Err(error) => {
                writeln!(out, "{id}: not upgraded: {error:#}")?;
                failed.push(id.as_str());
            }
        }
    }
    let applied = if written.is_empty() {
        Ok(())
    } else {
        apply(&written, ctx, out)
    };
    match (applied, failed.is_empty()) {
        (Ok(()), true) => Ok(()),
        (Ok(()), false) => bail!("not upgraded: {}", failed.join(", ")),
        (Err(error), true) => Err(error),
        (Err(error), false) => bail!("{error:#}\nnot upgraded: {}", failed.join(", ")),
    }
}

/// Hands the agents `written` to the running daemon, whose next session of each starts the
/// new version; a running turn finishes on the old one.
fn apply(written: &[&str], ctx: &AdapterContext<'_>, out: &mut impl Write) -> Result<()> {
    let path = ctx.config_path.display();
    match (ctx.reload)() {
        Ok(Some(reloaded)) => {
            let untaken: Vec<&str> = written
                .iter()
                .copied()
                .filter(|id| !reloaded.changed.iter().any(|taken| taken == id))
                .collect();
            if !untaken.is_empty() {
                bail!(
                    "written to {path}, but the running daemon did not change {}: it runs other \
                     agents than the file declares, as `--agent` or `--config` sets\n\
                     restart the daemon to apply it",
                    untaken.join(", ")
                );
            }
            writeln!(
                out,
                "written to {path}; the running daemon starts the new version for each agent's next session"
            )?;
        }
        Ok(None) => writeln!(out, "written to {path}; the daemon reads it when it starts")?,
        Err(error) => bail!(
            "written to {path}, but the running daemon did not take it: {error:#}\nrestart the daemon to apply it"
        ),
    }
    Ok(())
}

/// Whether the configuration file was written.
fn upgrade_one(
    adapter: &Configured,
    latest: &Latest<'_>,
    ctx: &AdapterContext<'_>,
    out: &mut impl Write,
) -> Result<bool> {
    let id = &adapter.id;
    let install = match &adapter.install {
        Ok(install) => install,
        Err(error) => bail!("{error:#}"),
    };
    let (word, old) = match install {
        Install::Own(own) => {
            write_own(id, own, out)?;
            return Ok(false);
        }
        Install::Npx(Package { pin: None, .. }) | Install::Uvx(Package { pin: None, .. }) => {
            writeln!(
                out,
                "{id}: its command pins no version, so it is left as it is"
            )?;
            return Ok(false);
        }
        Install::Npx(Package { pin: Some(pin), .. })
        | Install::Uvx(Package { pin: Some(pin), .. }) => (pin.word, &pin.version),
        Install::Binary(binary) => (binary.word, &binary.version),
    };
    let new = latest.version(id, install)?;
    match compare(old, &new) {
        Some(Ordering::Less) => {}
        Some(Ordering::Equal) => {
            writeln!(out, "{id}: already at {old}")?;
            return Ok(false);
        }
        Some(Ordering::Greater) => {
            writeln!(out, "{id}: {old} is newer than the latest, {new}")?;
            return Ok(false);
        }
        None => bail!("{old} and {new} do not compare"),
    }
    let to = match install {
        Install::Binary(binary) => download(binary, latest, ctx)?,
        Install::Npx(Package { pin: Some(pin), .. })
        | Install::Uvx(Package { pin: Some(pin), .. }) => format!("{}{new}", pin.prefix),
        _ => return Ok(false),
    };
    let edit = CommandEdit::new(&adapter.command, word, &to).with_context(|| {
        format!(
            "its command cannot be edited in place; change {old} to {new} in {}",
            ctx.config_path.display()
        )
    })?;
    let answer = (ctx.check)(&edit.after)
        .map_err(|error| anyhow!("{error:#}\nchecked {new}; nothing was written"))?;
    let _lock = lock_config(ctx.config_path)
        .with_context(|| format!("locking {}", ctx.config_path.display()))?;
    let source = std::fs::read_to_string(ctx.config_path)
        .with_context(|| format!("reading {}", ctx.config_path.display()))?;
    let edited = edit_command(&source, id, &edit, ctx.config_path)?;
    write_config(ctx.config_path, &edited)
        .with_context(|| format!("writing {}", ctx.config_path.display()))?;
    writeln!(out, "{id}: {old} -> {new}; {}", describe(&answer))?;
    Ok(true)
}

fn write_own(id: &str, own: &Own, out: &mut impl Write) -> Result<()> {
    let how = match &own.upgrade {
        Some(command) => format!("with: {command}"),
        None => "the way it was installed".to_string(),
    };
    writeln!(
        out,
        "{id}: {} is not Uniji's to change; upgrade it {how}",
        own.program
    )?;
    Ok(())
}

/// Unpack the registry's version beside the installed one, which a running adapter host may
/// still use, and return its executable.
fn download(binary: &Binary, latest: &Latest<'_>, ctx: &AdapterContext<'_>) -> Result<String> {
    let agent = latest.binary(binary)?;
    let target = platform_binary(agent, ctx.platform).with_context(|| {
        format!(
            "the registry has no {} binary for {}",
            agent.id,
            ctx.platform.join(", ")
        )
    })?;
    if !target.is_checked() {
        bail!(
            "the registry gives no sha256 for {} {}, and Uniji installs no unchecked binary",
            agent.id,
            agent.version
        );
    }
    let root = install_root(&ctx.instance.adapters_dir(), &agent.id, &agent.version)?;
    let executable = install_binary(ctx.fetch, target, &root)?;
    Ok(executable.display().to_string())
}
