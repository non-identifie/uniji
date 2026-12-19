//! The servers a client connects to, as `config.toml` declares them under
//! `[servers.<id>]`. Their secrets are state, kept in [`crate::CredentialStore`].

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// What answers at a server's address: the `kind` values of the
/// `uniji://server/add` link. Open: a build registers the kinds it connects to, and
/// every build connects to [`Self::UNIJI`] and [`Self::SSH`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct BackendKind(Cow<'static, str>);

impl BackendKind {
    /// A Uniji daemon.
    pub const UNIJI: Self = Self::named("uniji");

    /// A Uniji daemon on another machine, reached by running `uniji connect`
    /// there over SSH.
    pub const SSH: Self = Self::named("ssh");

    /// The kind spelled `name`, which must be lowercase letters, digits and dashes.
    #[must_use]
    pub const fn named(name: &'static str) -> Self {
        Self(Cow::Borrowed(name))
    }

    /// The spelling the link and `config.toml` use.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether a client needs a kept secret to connect: an `ssh` server
    /// leaves login to SSH.
    #[must_use]
    pub fn needs_credential(&self) -> bool {
        *self != Self::SSH
    }
}

impl fmt::Display for BackendKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A `kind` that is not lowercase letters, digits and dashes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0:?} is not a server kind: one is lowercase letters, digits and dashes")]
pub struct UnknownKind(pub String);

impl FromStr for BackendKind {
    type Err = UnknownKind;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let spelled = !text.is_empty()
            && text
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
        if spelled {
            Ok(Self(Cow::Owned(text.to_string())))
        } else {
            Err(UnknownKind(text.to_string()))
        }
    }
}

impl<'de> Deserialize<'de> for BackendKind {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

impl JsonSchema for BackendKind {
    fn schema_name() -> Cow<'static, str> {
        "ServerKind".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "What answers at a server's address; a build lists the kinds it connects to.",
            "type": "string",
            "pattern": "^[a-z0-9-]+$"
        })
    }
}

/// The servers this machine's clients connect to, and the daemon for one marked `relay`,
/// not what its own daemon runs: that is `[agents]`.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename = "UserServer", rename_all = "kebab-case")]
pub struct UserBackend {
    /// What answers at the address.
    #[schemars(extend("x-read-by" = "daemon, client"))]
    pub kind: BackendKind,
    /// Where it answers: `ws://` or `wss://` for `uniji`, anything `ssh` takes
    /// as a destination for `ssh` (a `Host` alias, `user@host` or
    /// `ssh://user@host:2222`), and the server's host for any other kind.
    #[schemars(extend("x-read-by" = "daemon, client"))]
    pub address: String,
    /// The name a client lists it under. Falls back to the id.
    #[schemars(extend("x-read-by" = "daemon, client"))]
    pub name: Option<String>,
    /// What only an `ssh` server reads; refused on a server of any other kind.
    pub ssh: Option<SshServer>,
    /// Kept in the file but not connected to.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon, client"))]
    pub off: bool,
    /// Whether the daemon connects to it and serves its sessions beside its own, with the
    /// credential in the daemon's `secrets.json`. A client on this machine then reaches it
    /// through the daemon alone. Refused on a `uniji` or `ssh` server.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon, client"))]
    pub relay: bool,
    #[serde(flatten, skip_serializing)]
    #[schemars(skip)]
    pub(crate) unknown: BTreeMap<String, toml::Value>,
}

/// `[servers.<id>.ssh]`: the keys only an `ssh` server reads. Refuses an unknown key.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct SshServer {
    /// The `uniji` binary on the host: a non-interactive login's `PATH` often
    /// leaves out `~/.local/bin`. Defaults to `uniji`.
    #[schemars(extend("x-read-by" = "client"))]
    pub command: Option<String>,
    /// The instance to reach on the host. Absent reaches its default instance.
    #[schemars(extend("x-read-by" = "client"))]
    pub instance: Option<String>,
}

impl UserBackend {
    /// An `ssh` server at `address` that no file declares, with every other key absent.
    #[must_use]
    pub fn ssh(address: impl Into<String>) -> Self {
        Self {
            kind: BackendKind::SSH,
            address: address.into(),
            name: None,
            ssh: None,
            off: false,
            relay: false,
            unknown: BTreeMap::new(),
        }
    }

    /// The name, else the id.
    #[must_use]
    pub fn name_or<'a>(&'a self, id: &'a str) -> &'a str {
        self.name.as_deref().unwrap_or(id)
    }

    /// The login its `[servers.<id>.<kind>]` names, for a kind that signs in with a password.
    #[must_use]
    pub fn username(&self) -> Option<&str> {
        self.unknown
            .get(self.kind.as_str())?
            .get("username")?
            .as_str()
    }

    /// Whether the daemon relays it: marked `relay`, and not `off`.
    #[must_use]
    pub fn is_relayed(&self) -> bool {
        self.relay && !self.off
    }

    /// The `uniji` binary its `[servers.<id>.ssh]` names, if any.
    #[must_use]
    pub fn ssh_command(&self) -> Option<&str> {
        self.ssh.as_ref()?.command.as_deref()
    }

    /// The instance its `[servers.<id>.ssh]` names, if any.
    #[must_use]
    pub fn ssh_instance(&self) -> Option<&str> {
        self.ssh.as_ref()?.instance.as_deref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Deserialize)]
    struct Holder {
        kind: BackendKind,
    }

    #[test]
    fn a_kind_reads_and_prints_as_the_link_spells_it() {
        for name in ["uniji", "ssh", "other-kind2"] {
            let kind: BackendKind = name.parse().expect("parses");
            assert_eq!(kind.as_str(), name);
            let held: Holder = toml::from_str(&format!("kind = \"{kind}\"")).expect("parses");
            assert_eq!(held.kind, kind);
        }
        assert_eq!("uniji".parse(), Ok(BackendKind::UNIJI));
        for bad in ["", "Other", "a b", "a_b"] {
            assert_eq!(bad.parse::<BackendKind>(), Err(UnknownKind(bad.into())));
            assert!(toml::from_str::<Holder>(&format!("kind = {bad:?}")).is_err());
        }
    }
}
