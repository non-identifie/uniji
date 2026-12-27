//! Which paths an agent's message names under Paseo's projects.

use std::path::{Path, PathBuf};

use uniji_server::file_links::{FileLookup, Found, joined_path};

use crate::hub::Hub;

/// `cwd` resolves a relative path; `roots` are the projects a file must sit in.
pub(crate) struct Lookup<'h> {
    pub(crate) hub: &'h Hub,
    pub(crate) cwd: Option<PathBuf>,
    pub(crate) roots: Vec<PathBuf>,
}

impl FileLookup for Lookup<'_> {
    fn base(&self) -> Option<&Path> {
        self.cwd.as_deref()
    }

    async fn file(&mut self, path: &str) -> Option<Found> {
        let home = self.hub.home().map(Path::new);
        let joined = joined_path(path, self.cwd.as_deref(), home)?;
        self.hub.file_in_project(&self.roots, &joined).await
    }
}
