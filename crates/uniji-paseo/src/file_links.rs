//! Which paths an agent's message names under Paseo's projects.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use uniji_server::file_links::{FileLookup, Found, joined_path};

use crate::hub::Hub;

/// Answers each path once per turn, since a message often names a file twice.
pub(crate) struct Lookup<'h> {
    hub: &'h Hub,
    cwd: Option<PathBuf>,
    roots: Vec<PathBuf>,
    known: HashMap<String, Option<Found>>,
}

impl<'h> Lookup<'h> {
    /// `cwd` resolves a relative path; `roots` are the projects a file must sit in.
    pub(crate) fn new(hub: &'h Hub, cwd: Option<PathBuf>, roots: Vec<PathBuf>) -> Self {
        Self {
            hub,
            cwd,
            roots,
            known: HashMap::new(),
        }
    }

    async fn find(&self, path: &str) -> Option<Found> {
        let home = self.hub.home().map(Path::new);
        let joined = joined_path(path, self.cwd.as_deref(), home)?;
        self.hub.file_in_project(&self.roots, &joined).await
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
