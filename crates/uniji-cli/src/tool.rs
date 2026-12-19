//! `uniji tool`: the MCP servers the daemon declares, and the secrets they read.

use std::io::{IsTerminal as _, Write};

use anyhow::{Result, bail};
use clap::Subcommand;
use uniji_config::SecretStore;

use crate::secret_prompt;

#[derive(Subcommand)]
pub(crate) enum ToolAction {
    /// (experimental) The secrets a `{ secret = "<name>" }` value in `[tools]` reads.
    #[command(subcommand, subcommand_required = true, arg_required_else_help = true)]
    Secret(SecretAction),
}

#[derive(Subcommand)]
pub(crate) enum SecretAction {
    /// (experimental) Keep a secret under a name in this instance's `secrets.json`,
    /// replacing any held. Reads the value from stdin, or asks for it with echo off
    /// on a terminal; a flag would land in shell history.
    Set {
        /// The name a `{ secret = "<name>" }` value reads it by.
        name: String,
    },
}

pub(crate) async fn run(action: ToolAction, instance: &uniji_config::Instance) -> Result<()> {
    let ToolAction::Secret(SecretAction::Set { name }) = action;
    let secrets = instance.secrets();
    tokio::task::spawn_blocking(move || {
        set(&secrets, &name, read_value, &mut std::io::stdout().lock())
    })
    .await?
}

/// The value from stdin's first line, or asked for with echo off when stdin is a terminal.
fn read_value(name: &str) -> Result<String> {
    if std::io::stdin().is_terminal() {
        secret_prompt::ask_terminal(&format!("Secret {name}"))
    } else {
        secret_prompt::read_line(&mut std::io::stdin().lock())
    }
}

/// Keeps the value `read` returns under `name`, and says where without printing it.
fn set(
    secrets: &SecretStore,
    name: &str,
    read: impl FnOnce(&str) -> Result<String>,
    out: &mut impl Write,
) -> Result<()> {
    if name.is_empty() {
        bail!("a secret needs a name");
    }
    let value = read(name)?;
    if value.is_empty() {
        bail!("no value read for secret {name}: nothing was kept");
    }
    secrets.set(name, value)?;
    writeln!(out, "Kept secret {name} in {}", secrets.path().display())?;
    Ok(())
}
