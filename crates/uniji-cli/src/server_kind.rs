//! A server kind a build connects to, and what `uniji server add` and the terminal client
//! do for it. Every build registers `uniji` and `ssh`; a build that links more passes its own
//! through [`crate::Extras::kinds`].

use std::collections::BTreeMap;

use anyhow::{Result, bail};
use uniji_client::backends::{Declared, Linking};
use uniji_config::{BackendKind, Credential};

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
    /// `--username`, or the one the link or the file holds.
    pub username: Option<&'a str>,
    /// The credential already kept under the id.
    pub held: &'a Credential,
    /// What [`ServerKind::read_address`] kept.
    pub fields: &'a BTreeMap<String, String>,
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
        }
    }

    /// Its name, as the configuration reads it.
    #[must_use]
    pub fn kind(&self) -> BackendKind {
        BackendKind::named(self.name)
    }
}

/// `uniji`, then `extra`, then `ssh`, in the order a build lists them.
pub(crate) fn every(extra: &[ServerKind]) -> Vec<ServerKind> {
    let mut kinds = vec![ServerKind::uniji()];
    kinds.extend_from_slice(extra);
    kinds.push(ServerKind::ssh());
    kinds
}

pub(crate) fn names(kinds: &[ServerKind]) -> Vec<BackendKind> {
    kinds.iter().map(ServerKind::kind).collect()
}
