//! `[plugins]`: the folder of Agent Plugins Uniji runs, what a person sets for each, and where
//! their hooks keep their data.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// `[plugins]`: the Agent Plugins Uniji runs.
#[derive(Clone, Default, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub struct AgentPlugins {
    /// The folder whose Agent Plugins' `hooks.json` hooks run after the `[[hooks]]` entries: in a
    /// session Uniji hosts, and elsewhere all but `Stop` through its hook in the agent. Tool calls
    /// need that hook everywhere. An absolute path, or `false` for none.
    #[serde(default)]
    #[schemars(extend(
        "x-read-by" = "daemon, uniji hook",
        "x-kind" = "absolute path or false",
        "x-default-text" = "~/.agents/plugins"
    ))]
    pub folder: Option<PluginFolder>,
    /// Every other key: a table is a plugin's, under its folder's name.
    #[serde(flatten, skip_serializing)]
    #[schemars(with = "BTreeMap<String, PluginTable>")]
    others: BTreeMap<String, toml::Value>,
}

const SETTINGS: &str = "settings";

/// What a person sets for one plugin, under the name of its folder.
#[derive(JsonSchema)]
#[allow(
    dead_code,
    reason = "read for its schema: a plugin's settings are checked against its own"
)]
struct PluginTable {
    /// The settings the plugin offers in its `plugin.json`, by name. A value is what the plugin
    /// says it is, or `{ secret = "<name>" }` for a sensitive one, which `uniji tool secret set
    /// <name>` keeps. A wrong one disables that plugin.
    #[serde(default)]
    #[schemars(extend(
        "x-read-by" = "daemon, uniji hook",
        "x-kind" = "table of values",
        "x-default-text" = "the plugin's own"
    ))]
    settings: BTreeMap<String, serde_json::Value>,
}

/// Names the plugins and never what is set for one, which may be a secret written by mistake.
impl std::fmt::Debug for AgentPlugins {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentPlugins")
            .field("folder", &self.folder)
            .field("others", &self.others.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl AgentPlugins {
    /// The folder read where the file names none: `~/.agents/plugins`.
    #[must_use]
    pub fn default_folder() -> Option<PathBuf> {
        Some(dirs::home_dir()?.join(".agents/plugins"))
    }

    /// Where plugins keep their data, a directory each. One place for every instance, so a
    /// plugin finds the same data with a daemon or without one.
    #[must_use]
    pub fn data_dir() -> Option<PathBuf> {
        Some(crate::paths::data_dir().ok()?.join("agent-plugins"))
    }

    /// What `[plugins.<folder>.settings]` holds as it is written, by folder: only the plugin
    /// says what is right.
    #[must_use]
    pub fn settings(&self) -> BTreeMap<String, toml::Value> {
        let tables = self.others.iter();
        tables
            .filter_map(|(folder, table)| Some((folder.clone(), table.get(SETTINGS)?.clone())))
            .collect()
    }

    /// The keys this build does not know, by dotted path under `plugins`.
    pub(crate) fn unknown_keys(&self) -> Vec<String> {
        let others = self.others.iter();
        others
            .flat_map(|(name, value)| match value {
                toml::Value::Table(table) => table
                    .keys()
                    .filter(|key| *key != SETTINGS)
                    .map(|key| format!("{name}.{key}"))
                    .collect(),
                _ => vec![name.clone()],
            })
            .collect()
    }

    pub(crate) fn relative_folder(&self) -> Option<&Path> {
        match &self.folder {
            Some(PluginFolder::Folder(folder)) if !folder.is_absolute() => Some(folder),
            _ => None,
        }
    }
}

/// Where the folder is, or that none is read.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "Written", into = "Written")]
#[non_exhaustive]
pub enum PluginFolder {
    /// `false`: no plugin's hooks run.
    Off,
    /// The folder each plugin is a directory of.
    Folder(PathBuf),
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(untagged)]
enum Written {
    Switch(bool),
    Folder(PathBuf),
}

impl TryFrom<Written> for PluginFolder {
    type Error = &'static str;

    fn try_from(written: Written) -> Result<Self, Self::Error> {
        match written {
            Written::Switch(false) => Ok(Self::Off),
            Written::Switch(true) => Err("takes an absolute path or `false`"),
            Written::Folder(folder) => Ok(Self::Folder(folder)),
        }
    }
}

impl From<PluginFolder> for Written {
    fn from(plugins: PluginFolder) -> Self {
        match plugins {
            PluginFolder::Off => Self::Switch(false),
            PluginFolder::Folder(folder) => Self::Folder(folder),
        }
    }
}

impl JsonSchema for PluginFolder {
    fn schema_name() -> Cow<'static, str> {
        "PluginFolder".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "A folder's absolute path, or `false`.",
            "oneOf": [{"type": "string"}, {"type": "boolean", "enum": [false]}]
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{UserConfig, UserConfigError};

    fn parse(source: &str) -> Result<UserConfig, UserConfigError> {
        UserConfig::parse(source, Path::new("/home/u/.config/uniji/config.toml"))
    }

    #[test]
    fn the_plugins_table_takes_a_folder_or_false() {
        let read = |value: &str| parse(&format!("[plugins]\nfolder = {value}\n"));
        let config = read("\"/srv/plugins\"").expect("a folder");
        assert_eq!(
            config.plugins.folder,
            Some(PluginFolder::Folder("/srv/plugins".into()))
        );
        assert!(!config.is_empty());
        let config = read("false").expect("none");
        assert_eq!(config.plugins.folder, Some(PluginFolder::Off));
        for refused in ["true", "\"plugins\"", "\"~/plugins\"", "3"] {
            read(refused).expect_err(refused);
        }
        assert_eq!(parse("").expect("empty").plugins.folder, None);
    }

    #[test]
    fn an_unknown_key_of_the_plugins_table_is_reported() {
        let config = parse("[plugins]\nfolders = false\n").expect("ignored");
        assert_eq!(config.unknown_keys(), ["plugins.folders"]);
        assert_eq!(config.plugins.folder, None);
        let config = parse("[plugins.notes]\ncolour = 1\n[plugins.notes.settings]\na = 1\n");
        assert_eq!(
            config.expect("ignored").unknown_keys(),
            ["plugins.notes.colour"]
        );
    }

    #[test]
    fn a_plugins_settings_are_kept_as_written_and_never_printed() {
        let source = "[plugins.notes.settings]\ntoken = \"plain\"\n[plugins.shop]\nsettings = 3\n";
        let plugins = parse(source).expect("the plugin judges them").plugins;
        let settings = plugins.settings();
        assert_eq!(settings["notes"]["token"].as_str(), Some("plain"));
        assert_eq!(settings["shop"].as_integer(), Some(3));
        assert!(!format!("{plugins:?}").contains("plain"));
        let written = serde_json::to_string(&plugins).expect("serializes");
        assert!(!written.contains("plain"));
    }
}
