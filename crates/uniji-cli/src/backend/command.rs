//! `uniji server` as the command line gives it, handed to what this module does.

use std::io::{BufRead, IsTerminal as _};

use anyhow::{Result, bail};

use crate::exit::{ExitKind, Failure};
use crate::server_kind::ServerKind;

/// The source that reads the link from stdin, as `uniji run -` reads its prompt.
const STDIN: &str = "-";

#[derive(clap::Args)]
pub(crate) struct BackendArgs {
    #[command(subcommand)]
    pub(crate) action: BackendAction,
}

#[derive(clap::Subcommand)]
pub(crate) enum BackendAction {
    /// Declare a server in the configuration file and keep its secret: from a
    /// `uniji://server/add` link, from `--kind` and `--address`, or again for a
    /// server already declared. A `uniji` link's code is traded for this
    /// machine's device token, re-keying the device when it already has one.
    /// An `ssh` server keeps no secret: one attended `ssh` settles the host key
    /// and asks the host for `uniji --version`. Neither does `vscode`, this
    /// machine's VS Code, which takes no `--address`: it is looked up.
    Add {
        /// A `uniji://server/add` link, an `ssh://` address, or the id of a
        /// server already declared. `-` reads the link from the first line of
        /// stdin: use it for a link that carries a token, which the process
        /// list and shell history would show as an argument.
        #[arg(value_name = "LINK|ID", required_unless_present = "kind")]
        source: Option<String>,
        /// What answers at `--address`, for a server no link describes.
        #[arg(long, value_parser = crate::kinds::parser(&[]), conflicts_with = "source")]
        kind: Option<uniji_config::BackendKind>,
        /// Where it answers, as `[servers.<id>] address` takes it.
        #[arg(long, conflicts_with = "source", requires = "kind")]
        address: Option<String>,
        /// The id to declare it under; defaults to the address's host.
        #[arg(long)]
        id: Option<String>,
        /// The name a client lists it under.
        #[arg(long)]
        name: Option<String>,
        /// The login, for a server that signs in with a password.
        #[arg(long)]
        username: Option<String>,
        /// The `uniji` binary on the host, for `ssh`, when a non-interactive
        /// login's `PATH` does not find it.
        #[arg(long)]
        command: Option<String>,
        /// Read the password or token from the first line of stdin instead of
        /// asking on the terminal.
        #[arg(long)]
        password_stdin: bool,
        /// Have this instance's daemon connect to it and serve its sessions beside its own,
        /// which the default instance does unasked for a kind it relays. Sets `relay = true`
        /// and keeps the credential in the daemon's `secrets.json`, moving there the one a
        /// server already declared has. Not for `ssh`.
        #[arg(long, conflicts_with = "no_relay")]
        relay: bool,
        /// Keep the daemon from relaying it: sets `relay = false` and keeps the credential
        /// for this machine's clients, moving back the one the daemon held.
        #[arg(long)]
        no_relay: bool,
    },
    /// Print each server's id, kind, name, address, whether it is off, whether the
    /// daemon relays it and whether it has a credential; never a secret.
    List(crate::JsonArg),
    /// Delete a server's table and credential. The device stays paired on the
    /// host until `uniji device revoke` there.
    Remove { id: String },
    /// Find the servers already running on this machine, each told from a stranger by the
    /// process holding its port and by what the port answers, and VS Code when it is
    /// installed, and say which are declared.
    /// In a terminal, then offer the others, adding each one said yes to as `add`
    /// does. Looking reads only and sends no credential.
    Discover(crate::JsonArg),
    /// Print the token a relayed server's agents present to this daemon's
    /// session tools, minted when the daemon first relays a server of a kind
    /// that takes them.
    Token { id: String },
}

pub(crate) fn run(
    action: BackendAction,
    instance: &uniji_config::Instance,
    kinds: &[ServerKind],
) -> Result<()> {
    let out = &mut std::io::stdout().lock();
    let credentials = instance.credentials();
    let secrets = instance.secrets();
    match action {
        BackendAction::Add {
            source,
            kind,
            address,
            id,
            name,
            username,
            command,
            password_stdin,
            relay,
            no_relay,
        } => {
            let link_on_stdin = source.as_deref() == Some(STDIN);
            if link_on_stdin && password_stdin {
                return Err(Failure::error(
                    ExitKind::Usage,
                    "`-` and --password-stdin both read stdin: pass one of them",
                ));
            }
            let source = if link_on_stdin {
                Some(link_line(&mut std::io::stdin().lock())?)
            } else {
                source
            };
            let ask = |what: &str| {
                if link_on_stdin && !std::io::stdin().is_terminal() {
                    bail!(
                        "no terminal to ask for the {what} on: pass the link as an argument with --password-stdin"
                    );
                }
                if password_stdin {
                    crate::secret_prompt::read_line(&mut std::io::stdin().lock())
                } else {
                    crate::secret_prompt::ask_terminal(what)
                }
            };
            add(
                super::AddRequest {
                    source,
                    kind,
                    address,
                    id,
                    name,
                    username,
                    command,
                    relay: (relay || no_relay).then_some(relay),
                    secret_given: password_stdin,
                },
                &ask,
                instance,
                kinds,
                out,
            )
        }
        BackendAction::Discover(output) => {
            let config = uniji_config::UserConfig::load()?;
            let home = crate::discover::home();
            let found = crate::discover::discover(
                kinds,
                &crate::discover::lsof,
                &config.backends,
                home.as_deref(),
                crate::discover::LOOK,
            )?;
            crate::discover::print(&found, output.json, out)?;
            if output.json || !crate::discover::Terminal::present() {
                return Ok(());
            }
            offer(
                &found,
                &config.backends.keys().cloned().collect(),
                instance,
                kinds,
                out,
            )
        }
        BackendAction::List(output) => super::list(
            &crate::server_kind::settled(uniji_config::UserConfig::load()?, instance, kinds),
            &credentials,
            &secrets,
            output.json,
            out,
        ),
        BackendAction::Token { id } => super::relay_token(&id, &instance.relay_tokens_file(), out),
        BackendAction::Remove { id } => super::remove(
            &id,
            &crate::config::config_file()?,
            &credentials,
            &secrets,
            &|config| crate::server_kind::settle_relays(config, instance, kinds),
            out,
        ),
    }
}

/// The `uniji://` link on the first line. Nothing else is taken, and no error repeats the line,
/// which may be a credential.
fn link_line(input: &mut impl BufRead) -> Result<String> {
    let line = crate::secret_prompt::read_line(input)?;
    if line.trim().is_empty() {
        bail!("stdin is empty: give a uniji://server/add link on its first line");
    }
    if super::link::read(&line).is_none() {
        bail!("the first line of stdin is no uniji://server/add link");
    }
    Ok(line)
}

/// Adds one server as `uniji server add` does, asking for its secret with `ask`.
fn add(
    request: super::AddRequest,
    ask: &dyn Fn(&str) -> Result<String>,
    instance: &uniji_config::Instance,
    kinds: &[ServerKind],
    mut out: &mut dyn std::io::Write,
) -> Result<()> {
    super::add(
        request,
        &super::AddContext {
            config_path: &crate::config::config_file()?,
            credentials: &instance.credentials(),
            secrets: &instance.secrets(),
            pairing: &super::UreqPairing::new(),
            translator: &crate::tui::Translator {
                program: crate::translator::program(),
                data_dir: instance.data_dir().to_path_buf(),
                open_within: None,
            },
            ask,
            device_name: &crate::secret_prompt::device_name(),
            ssh: &super::ssh_version,
            kinds,
            relays_by_default: instance.relays_by_default(),
        },
        &mut out,
    )
}

/// Offers the servers found and not declared on the terminal, adding each one said yes to.
pub(crate) fn offer(
    found: &[crate::discover::Found],
    declared_ids: &std::collections::BTreeSet<String>,
    instance: &uniji_config::Instance,
    kinds: &[ServerKind],
    out: &mut dyn std::io::Write,
) -> Result<()> {
    crate::discover::offer(
        found,
        declared_ids,
        &crate::discover::Terminal,
        &mut |request, ask, out| add(request, ask, instance, kinds, out),
        out,
    )
}
