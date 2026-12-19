//! Which paths an agent's message names under `OpenCode`'s projects.
//! The `OpenCode` backend page § File links

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use uniji_server::file_links::sniff::{SNIFF_BYTES, media_type};
use uniji_server::file_links::{FileLookup, Found, absolute_path};

use crate::client::{Client, Read};
use crate::directory::{self, Project};
use crate::hub::encode;

/// Answers each path once per turn, since a message often names a file twice.
pub(crate) struct Lookup<'c> {
    client: &'c Client,
    cwd: Option<PathBuf>,
    projects: Vec<Project>,
    known: HashMap<String, Option<Found>>,
}

impl<'c> Lookup<'c> {
    /// `cwd` resolves a relative path; `projects` are the roots a file must sit in.
    pub(crate) fn new(client: &'c Client, cwd: Option<PathBuf>, projects: Vec<Project>) -> Self {
        Self {
            client,
            cwd,
            projects,
            known: HashMap::new(),
        }
    }

    /// `OpenCode` names no home, so a path from `~/` resolves to nothing.
    async fn find(&self, path: &str) -> Option<Found> {
        let absolute = absolute_path(path, self.cwd.as_deref(), None)?;
        let target = read_target(&self.projects, &absolute)?;
        match self
            .client
            .read(&target, Some(SNIFF_BYTES), SNIFF_BYTES)
            .await
            .ok()?
        {
            Read::Bytes(head) => Some(Found::at(&absolute, media_type(&head, &absolute))),
            Read::TooLarge(_) => None,
        }
    }
}

impl FileLookup for Lookup<'_> {
    async fn file(&mut self, path: &str) -> Option<Found> {
        if let Some(known) = self.known.get(path) {
            return known.clone();
        }
        let found = self.find(path).await;
        self.known.insert(path.to_string(), found.clone());
        found
    }
}

/// The `GET /api/fs/read/*` target of `path`, located at the project holding it: `OpenCode` reads
/// only a regular file whose target, symlinks resolved, sits inside the location.
pub(crate) fn read_target(projects: &[Project], path: &Path) -> Option<String> {
    let project = directory::holding(projects, path)?;
    let relative = path.strip_prefix(&project.root).ok()?;
    let segments: Vec<String> = relative
        .components()
        .map(|part| encode(&part.as_os_str().to_string_lossy()))
        .collect();
    if segments.is_empty() {
        return None;
    }
    Some(format!(
        "/api/fs/read/{}?location%5Bdirectory%5D={}",
        segments.join("/"),
        encode(&project.root.to_string_lossy())
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn project(root: &str) -> Project {
        Project {
            id: None,
            root: PathBuf::from(root),
            is_git: false,
        }
    }

    #[test]
    fn a_file_is_read_relative_to_the_innermost_project_holding_it() {
        let projects = [project("/w"), project("/w/sub")];
        assert_eq!(
            read_target(&projects, Path::new("/w/sub/My Notes/a.md")).as_deref(),
            Some("/api/fs/read/My%20Notes/a.md?location%5Bdirectory%5D=%2Fw%2Fsub")
        );
        assert_eq!(read_target(&projects, Path::new("/elsewhere/a.md")), None);
        assert_eq!(read_target(&projects, Path::new("/w")), None);
    }
}
