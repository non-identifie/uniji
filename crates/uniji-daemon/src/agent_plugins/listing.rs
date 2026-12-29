//! What `uniji plugin list` says of each plugin, the same whether a daemon answers or not.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::approvals::{Component, Standing};
use super::{Found, Hold};

/// The request that lists the plugins of the person's folder, answered by a daemon that runs
/// their processes.
pub const LIST_PLUGINS: &str = "list_plugins";

/// The answer to [`LIST_PLUGINS`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ListPluginsResponse {
    /// The plugins, in folder order.
    pub plugins: Vec<PluginListing>,
    /// What else is not loaded, and why, where no plugin's own state says it.
    pub problems: Vec<PluginProblem>,
}

/// One plugin of the person's folder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PluginListing {
    /// The name of its folder, which it is known by.
    pub folder: String,
    /// What its manifest calls it.
    pub name: String,
    /// Its own version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// How it stands.
    pub state: PluginState,
    /// Why, when the state alone does not say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// What it would run that the person has not approved.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unapproved: Vec<String>,
}

/// How a plugin stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum PluginState {
    /// Its process runs.
    Running,
    /// Its process failed and is started again after a wait.
    Restarting,
    /// Its process ended by itself, with success.
    Ended,
    /// Its process failed too often to be started again.
    Failed,
    /// Its process may run, and no daemon that runs one answered.
    NotRunning,
    /// It is loaded and declares no process.
    Loaded,
    /// A setting is wrong, so nothing of it runs.
    Disabled,
    /// Something of it waits for the person's approval.
    WaitingForApproval,
    /// A setting it requires has no value, so nothing of it runs.
    WaitingForSetting,
    /// It works with other versions of Uniji.
    OtherVersion,
    /// Its manifest, or Uniji's part of it, does not read.
    LeftOut,
}

/// Something of the plugins' folder that is not loaded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PluginProblem {
    /// The plugin's folder, or the folder of plugins itself.
    pub of: String,
    /// What is wrong with it.
    pub detail: String,
}

impl Standing<'_> {
    /// How the plugin stands. `process` is how its process does, and why, where something runs it.
    #[must_use]
    pub fn listing(&self, process: Option<(PluginState, Option<String>)>) -> PluginListing {
        let components = self.components();
        let waiting: Vec<&Component> = components.iter().filter(|one| !one.is_approved).collect();
        let is_the_process_waiting = waiting.iter().any(|one| one.hook.is_none());
        let has_process = components.iter().any(|one| one.hook.is_none());
        let (state, detail) = match &self.plugin.hold {
            Some(Hold::LeftOut(why)) => (PluginState::LeftOut, Some(why.clone())),
            Some(Hold::OtherVersion(range)) => (
                PluginState::OtherVersion,
                Some(format!("it works with {range}")),
            ),
            Some(Hold::Disabled(why)) => (PluginState::Disabled, Some(why.clone())),
            Some(Hold::Setting(name)) => {
                (PluginState::WaitingForSetting, Some(format!("`{name}`")))
            }
            None if is_the_process_waiting || (!has_process && !waiting.is_empty()) => {
                (PluginState::WaitingForApproval, None)
            }
            None if has_process => process.unwrap_or((PluginState::NotRunning, None)),
            None => (PluginState::Loaded, None),
        };
        let spelled = waiting.into_iter().map(|one| one.program.to_string());
        PluginListing {
            folder: self.plugin.directory.clone(),
            name: self.plugin.name.clone(),
            version: self.plugin.version.clone(),
            state,
            detail,
            unapproved: spelled.collect(),
        }
    }
}

impl Found {
    /// What is wrong that no plugin's own listing says.
    #[must_use]
    pub fn unlisted(&self) -> Vec<PluginProblem> {
        let problems = self.problems.iter().filter(|one| !one.is_its_hold);
        problems
            .map(|one| PluginProblem {
                of: one.of.clone(),
                detail: one.detail.clone(),
            })
            .collect()
    }
}
