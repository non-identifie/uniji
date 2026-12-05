//! Where Uniji keeps its data and reads its configuration.

use std::path::PathBuf;

/// The platform reports no data directory, and Uniji will not pick a shared one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "no data directory for uniji: set HOME, so the socket and sessions have a \
     private place to live"
)]
pub struct NoDataDir;

/// The default instance's data directory; [`crate::Instance`] derives every other.
///
/// No fallback to the system temporary directory: another local account can
/// create `/tmp/uniji` first and own the socket every session runs through.
pub(crate) fn data_dir() -> Result<PathBuf, NoDataDir> {
    Ok(dirs::home_dir().ok_or(NoDataDir)?.join(DEFAULT_DIR_NAME))
}

/// Creates `dir` and any missing parents readable by the current user alone,
/// and narrows `dir` itself to that when it already existed wider.
///
/// # Errors
///
/// Fails when a directory cannot be created or its permissions cannot be set.
pub fn create_private_dir(dir: &std::path::Path) -> std::io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(PRIVATE_DIR_MODE)
        .create(dir)?;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(PRIVATE_DIR_MODE))
}

/// The mode of a directory only its owner reads.
pub const PRIVATE_DIR_MODE: u32 = 0o700;

pub(crate) const DEFAULT_DIR_NAME: &str = ".uniji";

/// Directory Uniji reads its one user configuration file from, or `None` when
/// there is no home directory to anchor it to.
///
/// `$XDG_CONFIG_HOME/uniji` when that is absolute (the XDG Base Directory
/// specification ignores a relative one), else `~/.config/uniji` — on macOS as
/// well as Linux, deliberately, rather than `dirs::config_dir()`. On macOS
/// that function answers `~/Library/Application Support`, which `data_dir()`
/// also answers: the config file would land in the very directory the daemon
/// keeps its socket, log and sessions in, mixing a file the user edits with
/// state Uniji rewrites. `~/.config` is where a developer looks for a CLI's
/// configuration on either platform, and where the tools Uniji sits beside
/// already put theirs.
///
/// Only `uniji agent add` and `upgrade` write this file, and nothing else on the user's
/// behalf — see [`crate::UserConfig`]. Keeping the config out of the data
/// directory keeps a file the user edits apart from state Uniji rewrites.
///
/// No fallback to a shared temp directory, as for the data directory: the file names
/// **commands Uniji executes**, so a location another account can pre-create
/// is code execution under the invoking user. `None` means "no configuration".
#[must_use]
pub fn config_dir() -> Option<PathBuf> {
    config_dir_from(std::env::var_os("XDG_CONFIG_HOME"), dirs::home_dir())
}

fn config_dir_from(xdg: Option<std::ffi::OsString>, home: Option<PathBuf>) -> Option<PathBuf> {
    if let Some(xdg) = xdg.map(PathBuf::from)
        && xdg.is_absolute()
    {
        return Some(xdg.join("uniji"));
    }
    Some(home?.join(".config").join("uniji"))
}

/// Uniji's single configuration artifact on disk, or `None` when
/// [`config_dir`] has nowhere safe to put it.
#[must_use]
pub fn config_path() -> Option<PathBuf> {
    Some(config_dir()?.join("config.toml"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The reason `config_dir` does not use `dirs::config_dir`: on macOS that
    /// answers the same path as `data_dir`, which would drop a file the user
    /// edits into the directory the daemon rewrites — socket, log, sessions.
    /// Asserted rather than assumed, because the collision is invisible on
    /// Linux and this is a macOS-first project.
    #[test]
    fn the_config_directory_is_not_the_data_directory() {
        let config = config_dir().expect("this platform has a home directory");
        let data = data_dir().expect("this platform has a data directory");
        assert_ne!(config, data);
        assert!(
            !config.starts_with(&data),
            "config must not live inside the directory Uniji writes: {}",
            config.display()
        );
    }

    /// `~/.config/uniji` on every platform Uniji runs on, not just where XDG is
    /// native — the path a developer looks in for a CLI's configuration.
    #[test]
    fn the_config_directory_is_dot_config_uniji() {
        // Only meaningful when the environment is not redirecting it; the
        // override has its own contract and is not what this pins.
        if std::env::var_os("XDG_CONFIG_HOME").is_some_and(|v| PathBuf::from(v).is_absolute()) {
            return;
        }
        let config = config_dir().expect("this platform has a home directory");
        assert!(config.ends_with("uniji"), "{}", config.display());
        assert_eq!(
            config.parent().and_then(|p| p.file_name()),
            Some(std::ffi::OsStr::new(".config")),
            "{}",
            config.display()
        );
    }

    #[test]
    fn a_relative_xdg_config_home_is_ignored() {
        let home = Some(PathBuf::from("/home/u"));
        assert_eq!(
            config_dir_from(Some("rel/cfg".into()), home.clone()),
            Some(PathBuf::from("/home/u/.config/uniji"))
        );
        assert_eq!(
            config_dir_from(Some("".into()), home.clone()),
            Some(PathBuf::from("/home/u/.config/uniji"))
        );
        assert_eq!(
            config_dir_from(Some("/etc/xdg".into()), home),
            Some(PathBuf::from("/etc/xdg/uniji"))
        );
    }

    #[test]
    fn a_private_dir_is_created_and_narrowed_to_its_owner() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;

        let fresh = root.path().join("a/b");
        create_private_dir(&fresh).unwrap();
        assert_eq!(mode(&fresh), PRIVATE_DIR_MODE);

        let wide = root.path().join("wide");
        std::fs::create_dir(&wide).unwrap();
        std::fs::set_permissions(&wide, std::fs::Permissions::from_mode(0o755)).unwrap();
        create_private_dir(&wide).unwrap();
        assert_eq!(mode(&wide), PRIVATE_DIR_MODE);
    }
}
