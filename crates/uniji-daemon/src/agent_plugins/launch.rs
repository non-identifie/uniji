//! How a program of a plugin's `app.uniji` part is found and what it is started with.

use std::ffi::OsString;
use std::path::PathBuf;

use super::part::Program;
use super::settings::Values;
use super::{expanded, launched, program};

/// Hands a plugin's process the token it presents when it connects.
pub const TOKEN_ENV: &str = "UNIJI_PLUGIN_TOKEN";
/// Hands a plugin's programs its settings, as one JSON object.
pub const SETTINGS_ENV: &str = "UNIJI_PLUGIN_SETTINGS";

/// A program of a plugin, ready to be looked up and started.
#[derive(Debug, Clone, PartialEq)]
pub struct Launch {
    /// The plugin's folder.
    pub(super) directory: String,
    pub(super) program: Program,
    pub(super) root: PathBuf,
    pub(super) data: PathBuf,
    pub(super) settings: Values,
    pub(super) approved_path: Option<OsString>,
}

impl Launch {
    /// What a failure calls it.
    #[must_use]
    pub fn spelling(&self) -> String {
        format!("{}: {}", self.directory, self.program)
    }

    /// Whether it is a file of the plugin's own folder, rather than a name to look up.
    #[must_use]
    pub fn is_bundled(&self) -> bool {
        self.program.command.contains('/')
    }

    /// The daemon's `PATH`, then that of the shell the plugin was approved in.
    fn path(&self) -> OsString {
        let own = std::env::var_os("PATH");
        let both = [own.as_ref(), self.approved_path.as_ref()];
        let directories = both
            .into_iter()
            .flatten()
            .flat_map(std::env::split_paths)
            .filter(|directory| !directory.as_os_str().is_empty());
        std::env::join_paths(directories).unwrap_or_default()
    }

    /// The file it runs, as it is found now.
    ///
    /// # Errors
    ///
    /// When there is none.
    pub fn found(&self) -> Result<PathBuf, String> {
        let command = &self.program.command;
        let named = program(&self.root, command)?;
        if self.is_bundled() {
            return launched(&self.root, &named, command);
        }
        crate::preflight::resolve_program_on(command, &self.path()).ok_or_else(|| {
            format!(
                "`{command}` was not found on the daemon's `PATH`, nor on that of the shell the \
                 plugin was approved in: run `uniji plugin approve {}` from one that finds it",
                self.directory
            )
        })
    }

    /// The command that starts it, with its data directory made. What it reads and writes is the
    /// caller's to connect, and so is the daemon's socket.
    ///
    /// # Errors
    ///
    /// When the program is not found or the directory cannot be made.
    pub fn command(&self) -> Result<tokio::process::Command, String> {
        let mut command = tokio::process::Command::new(self.found()?);
        uniji_config::create_private_dir(&self.data)
            .map_err(|error| format!("no `PLUGIN_DATA` directory: {error}"))?;
        let (root, data) = (self.root.to_string_lossy(), self.data.to_string_lossy());
        let args = self.program.args.iter();
        command
            .args(args.map(|arg| expanded(arg, &root, &data)))
            .env("PLUGIN_ROOT", &self.root)
            .env("PLUGIN_DATA", &self.data)
            .env(SETTINGS_ENV, self.settings.json())
            .env("PATH", self.path())
            .env_remove(TOKEN_ENV)
            .current_dir(&self.root);
        Ok(command)
    }
}
