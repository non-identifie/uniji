//! The configuration file's `[explain]` table.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// `[explain]`: the model that explains a shell command when a person asks what it does.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub struct Explain {
    /// The agent that explains every session's commands. Absent, a command is explained by its
    /// own session's agent, and goes to no other. One Uniji cannot start without tools explains
    /// nothing.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub agent: Option<String>,
    /// The model that agent answers with, by the id its model option takes. Absent, the newest
    /// model of its cheapest family.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub model: Option<String>,
    #[serde(flatten, skip_serializing)]
    #[schemars(skip)]
    pub(crate) unknown: BTreeMap<String, toml::Value>,
}

impl Explain {
    /// The key set to nothing but blanks, if one is.
    pub(crate) fn blank(&self) -> Option<&'static str> {
        [
            ("explain.agent", &self.agent),
            ("explain.model", &self.model),
        ]
        .into_iter()
        .find(|(_, value)| value.as_deref().is_some_and(|v| v.trim().is_empty()))
        .map(|(key, _)| key)
    }
}
