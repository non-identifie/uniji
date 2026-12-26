//! `[plugins]`: the folder whose Agent Plugins' hooks Uniji runs, and where those
//! plugins keep their data.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// `[plugins]`: the Agent Plugins whose hooks Uniji runs.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize, JsonSchema)]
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
    #[serde(flatten, skip_serializing)]
    #[schemars(skip)]
    pub(crate) unknown: BTreeMap<String, toml::Value>,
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
    }
}
