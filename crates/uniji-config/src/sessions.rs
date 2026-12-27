//! The configuration file's `[sessions]` table.

use std::collections::BTreeMap;
use std::path::PathBuf;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// `[sessions]`: what a session gets when it names nothing.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub struct Sessions {
    /// The agent a session gets when it names none. May be left out when
    /// one agent is declared; required with several, since the order of the
    /// `[agents]` tables decides nothing.
    #[serde(default, rename = "agent")]
    #[schemars(extend("x-read-by" = "daemon, client"))]
    pub adapter: Option<String>,
    /// The server a client connects to when `--server` names none. Absent,
    /// a client uses this instance's local daemon.
    #[serde(default, rename = "server")]
    #[schemars(extend("x-read-by" = "client"))]
    pub backend: Option<String>,
    /// The absolute paths every session's agent may work in beyond its working
    /// directory, before any a client names. An agent that takes no such roots
    /// is not handed them.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub directories: Vec<PathBuf>,
    /// Whether the daemon generates a title, once a turn ends, for a session that has
    /// only its first prompt line or its agent's own title. Off by default, because
    /// each title takes a call to a model.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub auto_title: bool,
    #[serde(flatten, skip_serializing)]
    #[schemars(skip)]
    pub(crate) unknown: BTreeMap<String, toml::Value>,
}
