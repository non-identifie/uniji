//! `uniji agent`: installing adapters from the ACP registry, and upgrading them.

pub(crate) mod command;
pub(crate) mod config_edit;
pub(crate) mod http;
pub mod install;
pub mod latest;
pub mod registry;
pub(crate) mod reload;
pub mod upgrade;

use std::io::Write;
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};
use uniji_config::UserConfig;
use uniji_daemon::probe::Answer;
use uniji_daemon::shim::{Agent, Written};
use uniji_protocol::daemon::ReloadAgentsResponse;

use crate::document::{self, AdapterSource};
use config_edit::{NewAdapter, lock_config, upsert_adapter, write_config};
use install::{Fetch, install_binary, install_root};
use registry::{Registry, Resolution, resolve};

/// Where the ACP registry's index is fetched from.
pub const REGISTRY_URL: &str =
    "https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json";

/// Starts an adapter command and reports what it answered to `initialize`.
pub type Check<'a> = &'a (dyn Fn(&str) -> Result<Answer> + Sync);

/// Asks the running daemon to reread its agents' commands, answering the ones that changed;
/// `None` when no daemon runs.
pub type Reload<'a> = &'a (dyn Fn() -> Result<Option<ReloadAgentsResponse>> + Sync);

/// Adds Uniji's hook to the configuration of the agent an id names, answering what it wrote;
/// `None` when Uniji has no hook for that agent.
pub type InstallHooks<'a> = &'a (dyn Fn(&str) -> Result<Option<(Agent, Vec<Written>)>> + Sync);

/// What the commands that install reach: the network, the configuration file, the
/// instance, this machine's platform and `PATH`, and the adapter check.
pub struct AdapterContext<'a> {
    /// Fetches the registry, npm's answers and a binary target's archive.
    pub fetch: &'a dyn Fetch,
    /// The configuration file the adapter is written to.
    pub config_path: &'a Path,
    /// The instance whose adapters directory a binary is unpacked into.
    pub instance: &'a uniji_config::Instance,
    /// The registry's platform keys for this machine, tried in order.
    pub platform: &'a [String],
    /// Finds a program on `PATH`, as `which` does.
    pub on_path: &'a dyn Fn(&str) -> Option<std::path::PathBuf>,
    /// Starts a command and reads its answer to `initialize`.
    pub check: Check<'a>,
    /// Hands the running daemon the agents written to the configuration file.
    pub reload: Reload<'a>,
    /// Adds Uniji's hook to an agent's own configuration.
    pub install_hooks: InstallHooks<'a>,
}

impl std::fmt::Debug for AdapterContext<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdapterContext")
            .field("config_path", &self.config_path)
            .field("platform", &self.platform)
            .finish_non_exhaustive()
    }
}

/// What `uniji agent add` was asked for.
#[derive(Debug, Clone, Copy, Default)]
pub struct AddRequest<'a> {
    /// The registry id.
    pub id: &'a str,
    /// The command line to use instead of anything the registry offers.
    pub command: Option<&'a str>,
    /// Write an id already configured anew.
    pub replace: bool,
    /// Write the command without checking it.
    pub no_check: bool,
    /// Do not add Uniji's hook to the agent's own configuration. One already there stays.
    pub no_hooks: bool,
}

pub(crate) fn fetch_registry(fetch: &dyn Fetch) -> Result<Registry> {
    let bytes = fetch
        .get(REGISTRY_URL)
        .with_context(|| format!("reading the ACP registry at {REGISTRY_URL}"))?;
    serde_json::from_slice(&bytes)
        .with_context(|| format!("the ACP registry at {REGISTRY_URL} is not the shape expected"))
}

fn source(agent: &registry::Agent) -> Option<AdapterSource> {
    if !agent.distribution.binary.is_empty() {
        Some(AdapterSource::Binary)
    } else if agent.distribution.npx.is_some() {
        Some(AdapterSource::Npx)
    } else if agent.distribution.uvx.is_some() {
        Some(AdapterSource::Uvx)
    } else {
        None
    }
}

/// `uniji agent list`, as text or as one JSON document.
///
/// # Errors
///
/// When `out` cannot be written.
pub fn list(
    registry: &Registry,
    config: &UserConfig,
    json: bool,
    out: &mut impl Write,
) -> Result<()> {
    if json {
        return document::emit(
            &document::AdapterList {
                adapters: registry
                    .agents
                    .iter()
                    .map(|agent| document::Adapter {
                        id: agent.id.clone(),
                        version: agent.version.clone(),
                        source: source(agent),
                        description: agent.description.clone(),
                        configured: config.adapters.contains_key(&agent.id),
                    })
                    .collect(),
            },
            out,
        );
    }
    for agent in &registry.agents {
        let source = match source(agent) {
            Some(AdapterSource::Binary) => "binary",
            Some(AdapterSource::Npx) => "npx",
            Some(AdapterSource::Uvx) => "uvx",
            None => "-",
        };
        let mark = if config.adapters.contains_key(&agent.id) {
            "*"
        } else {
            " "
        };
        let description = agent.description.lines().next().unwrap_or_default();
        writeln!(
            out,
            "{mark} {}\t{}\t{source}\t{description}",
            agent.id, agent.version
        )?;
    }
    Ok(())
}

/// `uniji agent add`: writes `id`'s command to the configuration file once it passes the check.
///
/// # Errors
///
/// When no command resolves, a download or the check fails, or the file cannot be read or
/// written; nothing is written then. Also when the agent is written and its hook is not.
pub fn add(
    registry: &Registry,
    request: &AddRequest<'_>,
    ctx: &AdapterContext<'_>,
    out: &mut impl Write,
) -> Result<()> {
    let id = request.id;
    let current = read_for_add(request, ctx.config_path)?;
    let agent = registry.find(id)?;
    let entry = |command: &str| NewAdapter {
        id: agent.id.clone(),
        name: agent.name.clone(),
        description: agent.description.clone(),
        command: command.to_string(),
    };
    // A file the daemon would refuse stops `add` before anything is downloaded.
    upsert_adapter(&current, &entry("placeholder"), ctx.config_path)?;

    let command = match resolve(agent, request.command, ctx.platform, ctx.on_path)? {
        Resolution::Command { command } => absolute_program(&command, ctx.on_path)?,
        Resolution::Download { target } => {
            note_dropped_env(&target.env.keys().cloned().collect::<Vec<_>>(), out)?;
            let root = install_root(&ctx.instance.adapters_dir(), &agent.id, &agent.version)?;
            let executable = install_binary(ctx.fetch, &target, &root)?;
            let program = executable.display().to_string();
            shell_words::join(std::iter::once(&program).chain(&target.args))
        }
        Resolution::Package {
            command,
            dropped_env,
        } => {
            note_dropped_env(&dropped_env, out)?;
            absolute_program(&command, ctx.on_path)?
        }
    };

    if !request.no_check {
        match (ctx.check)(&command) {
            Ok(answer) => writeln!(out, "{}", describe(&answer))?,
            Err(error) => bail!(
                "{error}\nchecked {command}; nothing was written. Pass --no-check to write it anyway"
            ),
        }
    }

    let lock = lock_config(ctx.config_path)
        .with_context(|| format!("locking {}", ctx.config_path.display()))?;
    let current = read_for_add(request, ctx.config_path)?;
    let unchanged =
        declared_command(&current, ctx.config_path, &agent.id).as_ref() == Some(&command);
    let written = upsert_adapter(&current, &entry(&command), ctx.config_path)?;
    write_config(ctx.config_path, &written)
        .with_context(|| format!("writing {}", ctx.config_path.display()))?;
    drop(lock);

    writeln!(out, "added {}: {command}", agent.id)?;
    let hooked = if request.no_hooks {
        Ok(())
    } else {
        add_hooks(&agent.id, ctx, out)
    };
    apply_added(&agent.id, unchanged, ctx, out)?;
    hooked
}

fn add_hooks(id: &str, ctx: &AdapterContext<'_>, out: &mut impl Write) -> Result<()> {
    let installed = (ctx.install_hooks)(id).with_context(|| {
        format!(
            "{id} is added without Uniji's hook, so `[[hooks]]` on tool calls do not reach it; \
             `uniji hooks install {id}` tries again"
        )
    })?;
    match installed {
        Some((agent, written)) => crate::shim::report(agent, &written, true, out),
        None => Ok(writeln!(
            out,
            "note: Uniji has no hook for {id} yet, so `[[hooks]]` on tool calls do not reach it"
        )?),
    }
}

fn declares(source: &str, path: &std::path::Path, id: &str) -> bool {
    declared_command(source, path, id).is_some()
}

fn declared_command(source: &str, path: &std::path::Path, id: &str) -> Option<String> {
    UserConfig::parse(source, path)
        .ok()?
        .adapters
        .remove(id)
        .map(|adapter| adapter.command)
}

/// Hands the agent `id` to the running daemon, which offers it from its next session on.
/// One `--replace` wrote with the command it already had, `unchanged`, moves nothing.
fn apply_added(
    id: &str,
    unchanged: bool,
    ctx: &AdapterContext<'_>,
    out: &mut impl Write,
) -> Result<()> {
    let path = ctx.config_path.display();
    let taken = |reloaded: &ReloadAgentsResponse| {
        unchanged
            || reloaded
                .added
                .iter()
                .chain(&reloaded.changed)
                .any(|taken| taken == id)
    };
    match (ctx.reload)() {
        Ok(Some(reloaded)) if taken(&reloaded) => {
            writeln!(
                out,
                "written to {path}; the running daemon starts {id}'s next session with it"
            )?;
        }
        Ok(Some(_)) => bail!(
            "written to {path}, but the running daemon did not take {id}: it runs other agents \
             than the file declares, as `--agent` or `--config` sets\n\
             restart the daemon to apply it"
        ),
        Ok(None) => writeln!(out, "written to {path}; the daemon reads it when it starts")?,
        Err(error) => bail!(
            "written to {path}, but the running daemon did not take it: {error:#}\nrestart the daemon to apply it"
        ),
    }
    Ok(())
}

/// The configuration file's text, refused when it already declares the id `request` adds
/// and `--replace` was not asked for.
fn read_for_add(request: &AddRequest<'_>, path: &std::path::Path) -> Result<String> {
    let id = request.id;
    let current = match std::fs::read_to_string(path) {
        Ok(source) => source,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
    };
    if !request.replace && declares(&current, path, id) {
        bail!(
            "{id:?} is already configured: `{}` upgrades it as it is installed, and `--replace` writes it anew",
            upgrade::upgrade_verb(id)
        );
    }
    Ok(current)
}

/// The daemon runs under a supervisor whose PATH and working directory are not
/// the shell's, so a program is written by its absolute path.
fn absolute_program(
    command: &str,
    on_path: &dyn Fn(&str) -> Option<std::path::PathBuf>,
) -> Result<String> {
    let mut parts = shell_words::split(command).context("parsing the agent command")?;
    let Some(program) = parts.first_mut() else {
        bail!("the agent command is empty");
    };
    let found = if program.contains('/') {
        std::path::absolute(&*program)
            .with_context(|| format!("resolving {program} against this directory"))?
    } else {
        on_path(program)
            .ok_or_else(|| anyhow!(uniji_daemon::preflight::missing_program_message(program)))?
    };
    *program = found.display().to_string();
    Ok(shell_words::join(&parts))
}

fn describe(answer: &Answer) -> String {
    let agent = answer.agent.as_deref().unwrap_or("the agent");
    if answer.sign_in.is_empty() {
        format!("checked: {agent} answers ACP")
    } else {
        format!(
            "checked: {agent} answers ACP; its sign-in is yours to do: {}",
            answer.sign_in.join(", ")
        )
    }
}

fn note_dropped_env(names: &[String], out: &mut impl Write) -> Result<()> {
    if !names.is_empty() {
        writeln!(
            out,
            "note: the registry sets {} for this agent; a command line cannot carry them, so they are not applied",
            names.join(", ")
        )?;
    }
    Ok(())
}
