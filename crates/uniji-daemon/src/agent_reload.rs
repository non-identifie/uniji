//! `_sh.uniji/agents/reload`: a running daemon takes a changed agent command.
//!
//! A reload only changes what the next connection starts with. A host started with the
//! command before is retired when a session next needs it, by the path an adapter
//! upgraded in place takes, so a turn running on it finishes there.

use std::sync::Arc;

use uniji_config::DeclaredAdapter;
use uniji_protocol::RpcError;
use uniji_protocol::daemon::ReloadAgentsResponse;

use crate::state::SharedState;

/// Reads the adapters again by the rules the daemon was started with.
pub type Reread = Arc<dyn Fn() -> anyhow::Result<Vec<DeclaredAdapter>> + Send + Sync>;

/// Where a reload reads the adapters from; none until the daemon is given one.
#[derive(Default)]
pub struct Source {
    reread: std::sync::Mutex<Option<Reread>>,
    /// Held from a reload's read to its redeclare, so an earlier read never lands last.
    reloading: tokio::sync::Mutex<()>,
}

impl Source {
    /// Reads the adapters through `reread` from now on.
    pub fn set(&self, reread: Reread) {
        *self.lock() = Some(reread);
    }

    fn get(&self) -> Option<Reread> {
        self.lock().clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Reread>> {
        self.reread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Source")
            .field("set", &self.lock().is_some())
            .finish()
    }
}

/// Rereads the adapters and takes each declared one's command, leaving every command as it
/// was when they cannot be read.
///
/// # Errors
///
/// When the daemon has nothing to reread, or the configuration does not read or validate.
pub async fn reload(state: &Arc<SharedState>) -> Result<ReloadAgentsResponse, RpcError> {
    let _reloading = state.agent_source.reloading.lock().await;
    let Some(reread) = state.agent_source.get() else {
        return Err(RpcError::internal_error(
            "this daemon was not started from a configuration it can reread",
        ));
    };
    let declared = tokio::task::spawn_blocking(move || reread())
        .await
        .map_err(|error| RpcError::internal_error(error.to_string()))?
        .map_err(|error| RpcError::internal_error(format!("{error:#}")))?;
    let changed = state.redeclare(&crate::advertised(declared));
    if !changed.is_empty() {
        tracing::info!(agents = %changed.join(", "), "agent commands reloaded");
    }
    Ok(ReloadAgentsResponse { changed })
}
