//! A server kind a build connects to, and what `uniji server add` and the terminal client
//! do for it. Every build registers `uniji`, `ahp`, `vscode`, `ssh` and [`crate::translated`]'s; a
//! build that links more passes its own through [`crate::Extras::kinds`].

use std::collections::BTreeMap;

use anyhow::{Result, bail};
use uniji_client::backends::{Declared, Linking};
use uniji_config::{BackendKind, Credential, Instance, UserConfig};

use crate::ahp::RESOURCE_TOKEN;
use crate::tui::Translator;

/// Opens a link to a declared backend of the kind.
pub type Connect = fn(&Translator, Declared) -> Linking;

/// Reads an address `uniji server add` was given: `None` keeps it as given.
pub type ReadAddress = fn(&Translator, &str) -> Result<Option<ReadOut>>;

/// Asks for what the kind's credential holds.
pub type Login = fn(&Asking<'_>) -> Result<Credential>;

/// One kind's registration.
#[derive(Debug, Clone, Copy)]
pub struct ServerKind {
    /// What `kind` reads in `config.toml` and the link: lowercase letters, digits and dashes.
    pub name: &'static str,
    /// How the terminal client reaches it; without one, it is declared but not reached.
    pub connect: Option<Connect>,
    /// Turns a link it pairs from into the address it is reached at.
    pub read_address: Option<ReadAddress>,
    /// What `uniji server add` asks for; without one, the kind keeps an empty credential.
    pub login: Option<Login>,
    /// The directory under the instance's data directory where its translator keeps its
    /// listener token, for its pairing and token rotation commands.
    pub translator_dir: Option<&'static str>,
    /// The keys its `[servers.<id>.<name>]` sub-table reads, each with its doc: a string each,
    /// which `uniji config docs` lists.
    pub keys: &'static [(&'static str, &'static str)],
    /// How its agents call the daemon's session tools when the daemon relays it; without
    /// one, they get none.
    pub session_tools: Option<uniji_daemon::relay_callers::ToolCaller>,
    /// How `uniji server discover` tells its server from a stranger on this machine; without
    /// one, it is never found.
    pub recognise: Option<crate::discover::Recognise>,
    /// For a kind with no address: whether this machine has it.
    pub present: Option<fn() -> bool>,
    /// Whether the default instance's daemon relays a server of the kind whose `relay` is
    /// unset.
    pub relayed_by_default: bool,
}

/// An address [`ServerKind::read_address`] read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadOut {
    /// What `[servers.<id>] address` is written as.
    pub address: String,
    /// What the credential keeps of the address as given, by its name in the file.
    pub fields: BTreeMap<String, String>,
    /// Whether the id may come from the address's host; else the name, then the kind.
    pub host_names_it: bool,
}

/// What [`ServerKind::login`] reads from and asks with.
pub struct Asking<'a> {
    /// Where the server answers, as the file has it.
    pub address: &'a str,
    /// `--username`, or the one the link or the file holds.
    pub username: Option<&'a str>,
    /// The credential already kept under the id.
    pub held: &'a Credential,
    /// What [`ServerKind::read_address`] kept.
    pub fields: &'a BTreeMap<String, String>,
    pub(crate) translator: &'a Translator,
    pub(crate) ask: &'a dyn Fn(&str) -> Result<String>,
}

impl std::fmt::Debug for Asking<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Asking")
            .field("username", &self.username)
            .finish_non_exhaustive()
    }
}

impl Asking<'_> {
    /// The answer to `what`, which may be empty.
    ///
    /// # Errors
    ///
    /// When it cannot be read.
    pub fn ask(&self, what: &str) -> Result<String> {
        (self.ask)(what)
    }

    /// The answer to `what`, refused when empty.
    ///
    /// # Errors
    ///
    /// When it cannot be read or is empty.
    pub fn required(&self, what: &str) -> Result<String> {
        let answer = self.ask(what)?;
        if answer.is_empty() {
            bail!("no {what} given, so nothing was written");
        }
        Ok(answer)
    }
}

impl ServerKind {
    /// A Uniji daemon, reached over a WebSocket with the device token a pairing code
    /// traded for.
    #[must_use]
    pub fn uniji() -> Self {
        Self {
            name: "uniji",
            connect: Some(|_, declared| Box::pin(uniji_client::backends::uniji(declared))),
            read_address: None,
            login: None,
            translator_dir: None,
            keys: &[],
            session_tools: None,
            recognise: None,
            present: None,
            relayed_by_default: false,
        }
    }

    /// An Agent Host Protocol host, reached over a WebSocket by the translator this build
    /// links, with the token the host prints.
    #[must_use]
    pub fn ahp() -> Self {
        Self {
            name: "ahp",
            connect: Some(|_, declared| Box::pin(crate::ahp::connect(declared))),
            read_address: None,
            login: Some(|asking| {
                let held = asking.held;
                let token = match &held.token {
                    Some(held) => held.clone(),
                    None => asking.ask("AHP host token (empty when the host prints none)")?,
                };
                let resource_token = match held.field(RESOURCE_TOKEN) {
                    Some(given) => given.to_string(),
                    None if held.token.is_some() => String::new(),
                    None => asking.ask(
                        "token for the agents' sign-in, such as a GitHub token for Copilot (empty for none)",
                    )?,
                };
                let mut credential = Credential {
                    token: Some(token).filter(|token| !token.is_empty()),
                    ..Credential::default()
                };
                if !resource_token.is_empty() {
                    credential
                        .fields
                        .insert(RESOURCE_TOKEN.into(), resource_token.into());
                }
                Ok(credential)
            }),
            translator_dir: None,
            keys: &[],
            session_tools: None,
            recognise: None,
            present: None,
            relayed_by_default: false,
        }
    }

    /// This machine's VS Code, whose own Agent Host Protocol host is looked up at each
    /// connection and holds its agents' sign-ins.
    #[must_use]
    pub fn vscode() -> Self {
        Self {
            name: "vscode",
            connect: Some(|_, _| Box::pin(crate::vscode::connect())),
            read_address: None,
            login: None,
            translator_dir: None,
            keys: &[],
            session_tools: None,
            recognise: None,
            present: Some(crate::vscode::is_present),
            relayed_by_default: true,
        }
    }

    /// A Uniji daemon on another machine, reached by running `uniji connect` there over SSH.
    #[must_use]
    pub fn ssh() -> Self {
        Self {
            name: "ssh",
            connect: Some(|_, declared| Box::pin(std::future::ready(crate::tui::ssh(&declared)))),
            read_address: None,
            login: None,
            translator_dir: None,
            keys: &[],
            session_tools: None,
            recognise: None,
            present: None,
            relayed_by_default: false,
        }
    }

    /// Its name, as the configuration reads it.
    #[must_use]
    pub fn kind(&self) -> BackendKind {
        BackendKind::named(self.name)
    }
}

/// `uniji`, `ahp`, `vscode`, the translated kinds, then `extra`, then `ssh`, in the order a build lists them.
pub(crate) fn every(extra: &[ServerKind]) -> Vec<ServerKind> {
    let mut kinds = vec![ServerKind::uniji(), ServerKind::ahp(), ServerKind::vscode()];
    kinds.extend(crate::translated::kinds());
    kinds.extend_from_slice(extra);
    kinds.push(ServerKind::ssh());
    kinds
}

/// Settles every unset `relay` in `config` for `instance`: only the default instance relays a
/// kind registered as relayed by default.
pub fn settle_relays(config: &mut UserConfig, instance: &Instance, kinds: &[ServerKind]) {
    let by_default = instance.relays_by_default();
    config.relay_by_default(|kind| {
        by_default
            && kinds
                .iter()
                .any(|registered| registered.relayed_by_default && registered.name == kind.as_str())
    });
}

/// The configuration with `flags` over it, its relays settled as [`settle_relays`] does.
pub(crate) fn load_settled(
    flags: &[uniji_config::layers::Setting],
    instance: &Instance,
    kinds: &[ServerKind],
) -> Result<UserConfig, uniji_config::UserConfigError> {
    let config = uniji_config::layers::Layered::load(flags)?.config;
    Ok(settled(config, instance, kinds))
}

/// `config` with its relays settled as [`settle_relays`] does.
pub(crate) fn settled(
    mut config: UserConfig,
    instance: &Instance,
    kinds: &[ServerKind],
) -> UserConfig {
    settle_relays(&mut config, instance, kinds);
    config
}

pub(crate) fn names(kinds: &[ServerKind]) -> Vec<BackendKind> {
    kinds.iter().map(ServerKind::kind).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn relaying_kind() -> ServerKind {
        ServerKind {
            name: "relaying",
            relayed_by_default: true,
            ..ServerKind::ssh()
        }
    }

    fn settled(instance: &Instance) -> UserConfig {
        let mut config = UserConfig::parse(
            "[servers.unset]\nkind = \"relaying\"\naddress = \"a\"\n\
             [servers.marked]\nkind = \"relaying\"\naddress = \"b\"\nrelay = true\n\
             [servers.direct]\nkind = \"ahp\"\naddress = \"c\"\n",
            std::path::Path::new("config.toml"),
        )
        .expect("parses");
        let kinds = every(&[relaying_kind()]);
        settle_relays(&mut config, instance, &kinds);
        config
    }

    #[test]
    fn another_instance_relays_only_what_says_relay_true() {
        let fixtures = Instance::resolve(Some("fixtures"), None).expect("resolves");
        let config = settled(&fixtures);
        assert!(!config.backends["unset"].relays());
        assert!(config.backends["marked"].relays());
        assert!(!config.backends["direct"].relays());
    }

    #[test]
    fn a_data_dir_outside_the_default_instance_relays_nothing_unasked() {
        let home = tempfile::tempdir().expect("tempdir");
        let elsewhere =
            Instance::resolve(None, Some(&home.path().join(".uniji"))).expect("resolves");
        assert!(!settled(&elsewhere).backends["unset"].relays());
        assert!(settled(&elsewhere).backends["marked"].relays());
    }
}
