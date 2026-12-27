//! `--server`, and the server it resolves to.

use anyhow::Result;
use clap::Args;

use crate::{backend, client_implementation, exit, print, server_kind, translator, tui};

#[derive(Args)]
pub(crate) struct BackendArg {
    /// The server to connect to, by its id in the configuration file; wins
    /// over `sessions.server`. With neither, this instance's own daemon.
    /// `run` and `session list` reach a declared `ssh` server; the other
    /// verbs reach only this instance's daemon.
    #[arg(long = "server", value_name = "ID")]
    pub(crate) backend: Option<String>,
}

impl BackendArg {
    /// Refuses a remote backend: only the terminal client reaches the declared backends so far.
    pub(crate) fn require_local(
        &self,
        instance: &uniji_config::Instance,
        kinds: &[server_kind::ServerKind],
    ) -> Result<()> {
        match self.server(instance, kinds)? {
            Server::Local => Ok(()),
            Server::Ssh(remote) => Err(not_built(&remote.id.0)),
        }
    }

    /// This instance's daemon, or a declared `ssh` backend; a remote backend of
    /// another kind is refused.
    pub(crate) fn server(
        &self,
        instance: &uniji_config::Instance,
        kinds: &[server_kind::ServerKind],
    ) -> Result<Server> {
        let config = server_kind::load_settled(&[], instance, kinds)?;
        match backend::select(&config, self.backend.as_deref(), &instance.credentials())? {
            backend::Selection::Local => Ok(Server::Local),
            backend::Selection::Remote(remote)
                if remote.backend.kind == uniji_config::BackendKind::SSH =>
            {
                Ok(Server::Ssh(Box::new(uniji_client::backends::Declared {
                    id: uniji_client::merge::BackendId(remote.id),
                    backend: remote.backend,
                    credential: remote.credential,
                })))
            }
            backend::Selection::Remote(remote) => Err(not_built(&remote.id)),
        }
    }
}

fn not_built(id: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "connecting to server {id} is not built for this command yet: it reaches only this instance's daemon"
    )
}

/// The server `run` and `session list` reach.
pub(crate) enum Server {
    Local,
    Ssh(Box<uniji_client::backends::Declared>),
}

impl Server {
    /// A connection to it; this instance's daemon is started when nothing listens.
    pub(crate) fn connect<'a>(
        &self,
        instance: &'a uniji_config::Instance,
        wanted: &'a uniji_client::daemon::Wanted,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<uniji_client::daemon::Connection>> + 'a>>
    {
        match self {
            Self::Local => Box::pin(print::connect(instance, wanted)),
            Self::Ssh(declared) => {
                let translator = tui::Translator {
                    program: translator::program(),
                    data_dir: instance.data_dir().to_path_buf(),
                    open_within: None,
                };
                let dial = tui::connectors(&translator, &[server_kind::ServerKind::ssh()])
                    .dial((**declared).clone(), client_implementation());
                Box::pin(async move {
                    dial.await
                        .map_err(|error| exit::classify(exit::ExitKind::NoDaemon, error))
                })
            }
        }
    }

    pub(crate) fn refusing_ephemeral(&self) -> Result<()> {
        match self {
            Self::Local => Ok(()),
            Self::Ssh(declared) => anyhow::bail!(
                "--ephemeral runs the daemon's core in this process, so it reaches no server: drop --server {}",
                declared.id.0
            ),
        }
    }
}
