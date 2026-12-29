//! VS Code's own agent host, looked up in the registry VS Code keeps rather than at an address.

use std::path::{Path, PathBuf};

use anyhow::Result;
use uniji_ahp::vscode::Registry;
use uniji_client::{Away, Link};
use uniji_server::pipe::OpenError;

use crate::ahp::PipeLink;

/// A link to the host this machine's VS Code runs now.
///
/// # Errors
///
/// As [`connect_in`], and when no home directory says where VS Code keeps its registry.
pub(crate) async fn connect() -> Result<Box<dyn Link>> {
    match Registry::of_this_machine() {
        Some(registry) => connect_in(registry).await,
        None => Err(Away {
            reason: "VS Code cannot be looked up without a home directory".into(),
            closed: false,
        }
        .into()),
    }
}

/// A link to the host `registry` holds now.
///
/// # Errors
///
/// [`Away`] while it holds none this build can use.
#[doc(hidden)]
pub async fn connect_in(registry: Registry) -> Result<Box<dyn Link>> {
    match uniji_ahp::open_vscode_pipe(registry).await {
        Ok(pipe) => Ok(Box::new(PipeLink(pipe))),
        Err(OpenError::Away { reason, closed }) => Err(Away { reason, closed }.into()),
        Err(error) => Err(error.into()),
    }
}

/// Whether VS Code runs here or is installed.
pub(crate) fn is_present() -> bool {
    Registry::of_this_machine().is_some_and(|registry| registry.is_running())
        || installed_at(&install_paths()).is_some()
}

fn install_paths() -> Vec<PathBuf> {
    if cfg!(target_os = "macos") {
        let app = "Applications/Visual Studio Code.app";
        let own = crate::discover::home().map(|home| home.join(app));
        return std::iter::once(Path::new("/").join(app))
            .chain(own)
            .collect();
    }
    let packaged = [
        "/usr/bin/code",
        "/usr/share/code/bin/code",
        "/snap/bin/code",
    ];
    let path = std::env::var_os("PATH").unwrap_or_default();
    packaged
        .into_iter()
        .map(PathBuf::from)
        .chain(std::env::split_paths(&path).map(|directory| directory.join("code")))
        .collect()
}

fn installed_at(paths: &[PathBuf]) -> Option<&PathBuf> {
    paths.iter().find(|path| path.exists())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use super::*;

    #[test]
    fn vs_code_is_installed_where_one_of_its_paths_exists() {
        let dir = tempfile::tempdir().expect("a directory");
        let paths = [dir.path().join("absent"), dir.path().join("code")];
        assert_eq!(installed_at(&paths), None);
        std::fs::write(&paths[1], "").expect("writes");
        assert_eq!(installed_at(&paths), Some(&paths[1]));
    }
}
