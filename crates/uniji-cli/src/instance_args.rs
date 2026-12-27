use std::path::PathBuf;

use anyhow::Result;

/// Which Uniji every command acts on.
#[derive(clap::Args)]
pub(crate) struct InstanceArgs {
    /// Run in the named instance, whose data lives in `~/.uniji-<NAME>`.
    /// Defaults to `UNIJI_INSTANCE`, else the default instance in `~/.uniji`.
    #[arg(long, global = true, value_name = "NAME")]
    pub(crate) instance: Option<String>,

    /// Run in the instance whose data lives in this directory; wins over
    /// `--instance` and `UNIJI_INSTANCE`.
    #[arg(long, global = true, value_name = "DIR")]
    pub(crate) data_dir: Option<PathBuf>,
}

impl InstanceArgs {
    pub(crate) fn resolve(&self) -> Result<uniji_config::Instance> {
        Ok(uniji_config::Instance::resolve(
            self.instance.as_deref(),
            self.data_dir.as_deref(),
        )?)
    }

    /// The instance of the daemon that started this process, unless another is named.
    fn hosting(&self) -> Result<uniji_config::Instance> {
        let socket = self.socket()?;
        socket
            .parent()
            .map_or_else(|| self.resolve(), |dir| Ok(uniji_config::Instance::at(dir)))
    }

    /// The socket of the daemon hosting the agent this runs under, unless an instance is
    /// named, else the instance's.
    pub(crate) fn socket(&self) -> Result<PathBuf> {
        if self.instance.is_none()
            && self.data_dir.is_none()
            && let Some(hosted) = std::env::var_os(crate::daemon_link::SOCKET_ENV)
        {
            return Ok(hosted.into());
        }
        Ok(self.resolve()?.socket())
    }
}

/// The instance an [`ExtraCommand`](crate::ExtraCommand) acts on: the one its command line names,
/// else that of the daemon whose agent, hook or plugin it runs as, else the default one.
///
/// # Errors
///
/// When the instance cannot be resolved.
pub fn instance_in(matches: &clap::ArgMatches) -> Result<uniji_config::Instance> {
    <InstanceArgs as clap::FromArgMatches>::from_arg_matches(matches)?.hosting()
}
