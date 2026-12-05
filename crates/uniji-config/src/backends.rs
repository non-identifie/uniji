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

/// The servers this machine's clients connect to, not what its own daemon
/// runs: that is `[agents]`.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename = "UserServer", rename_all = "kebab-case")]
pub struct UserBackend {
    /// What answers at the address.
    #[schemars(extend("x-read-by" = "client"))]
    pub kind: BackendKind,
    /// Where it answers: `ws://` or `wss://` for `uniji`, anything `ssh` takes
    /// as a destination for `ssh` (a `Host` alias, `user@host` or
    /// `ssh://user@host:2222`), and the server's host for any other kind.
    #[schemars(extend("x-read-by" = "client"))]
    pub address: String,
    /// The name a client lists it under. Falls back to the id.
    #[schemars(extend("x-read-by" = "client"))]
    pub name: Option<String>,
    /// The login, for a server that signs in with a password.
    #[schemars(extend("x-read-by" = "client"))]
    pub username: Option<String>,
    /// The `uniji` binary on the host, for `ssh`: a non-interactive login's
    /// `PATH` often leaves out `~/.local/bin`. Defaults to `uniji`.
    #[schemars(extend("x-read-by" = "client"))]
    pub command: Option<String>,
    /// The instance to reach on the host, for `ssh`. Absent reaches its
    /// default instance.
    #[schemars(extend("x-read-by" = "client"))]
    pub instance: Option<String>,
    /// Kept in the file but not connected to.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "client"))]
    pub off: bool,
    #[serde(flatten, skip_serializing)]
    #[schemars(skip)]
    pub(crate) unknown: BTreeMap<String, toml::Value>,
}

impl UserBackend {
    /// The name, else the id.
    #[must_use]
    pub fn name_or<'a>(&'a self, id: &'a str) -> &'a str {
        self.name.as_deref().unwrap_or(id)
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
