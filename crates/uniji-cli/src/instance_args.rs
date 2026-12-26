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
