//! Listing a directory inside a browsable root. The protocol specification's
//! *Directories* page states the rules.

use std::path::PathBuf;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// `_sh.uniji/directory/list`'s params: which directory to list. The protocol specification's
/// *Directories* page, § The entry screen and § Containment, states the rules.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ListDirectoryRequest {
    /// The directory to list, an absolute path; absent asks for the entry screen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<PathBuf>,
    /// The agent whose server is asked, named as it is advertised; absent asks the server the
    /// client is connected to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
}

impl ListDirectoryRequest {
    /// Asks the server the client is connected to for `path`.
    pub fn at(path: impl Into<PathBuf>) -> Self {
        Self {
            path: Some(path.into()),
            agent: None,
        }
    }
}

/// One row in a listing. The protocol specification's *Directories* page, § Entries, states the
/// rules.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DirectoryEntry {
    /// What to show: the row's own name in the directory listed, a link's included, or a root's full
    /// path in the set of roots.
    pub name: String,
    /// The absolute path to send back as the next `path`: canonical for a row that can be opened,
    /// and where the link sits for one that points out of every root.
    pub path: PathBuf,
    /// Whether the row can be opened: its canonical target is a directory inside a root.
    pub browsable: bool,
    /// Whether this directory is a repository root, holding a `.git` file or directory. Absent
    /// means the server does not say, never `false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_repo_root: Option<bool>,
}

/// What one directory holds.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DirectoryListing {
    /// The canonical path of the directory listed. Absent when the listing is the set of roots.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<PathBuf>,
    /// Where "up" leads. Absent at the top of a root and for the set of roots.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<PathBuf>,
    /// The rows that can be opened, then the rest, each group by `name` in code point order; the
    /// set of roots keeps the order its operator declared.
    #[serde(default)]
    pub entries: Vec<DirectoryEntry>,
    /// Whether `path` is inside a git repository. Absent when the server does not say, and for the
    /// set of roots.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_git: Option<bool>,
    /// `true` when the directory holds entries this listing leaves out for its
    /// size. Absent means none was left out for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated: Option<bool>,
}
