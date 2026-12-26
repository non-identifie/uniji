//! `_sh.uniji/agents/reload`: a running daemon takes its agents as declared now.
//!
//! A reload only changes what the next connection starts with. A host started with a
//! command changed since is retired when a session next needs it, by the path an adapter
//! upgraded in place takes, and one whose agent was removed is retired at once, so a turn
//! running on either finishes there.

use std::sync::Arc;

use uniji_config::DeclaredAdapter;
use uniji_protocol::RpcError;
use uniji_protocol::daemon::ReloadAgentsResponse;
use uniji_protocol::event::Event;
use uniji_protocol::initialize::AdvertisedAgent;
use uniji_protocol::session::AgentList;

use crate::adapter::AdapterRunner;
use crate::state::SharedState;

/// Reads the adapters again by the rules the daemon was started with.
pub type Reread = Arc<dyn Fn() -> anyhow::Result<Vec<DeclaredAdapter>> + Send + Sync>;

/// Builds the runner of an adapter a reload declares for the first time, by its name.
pub type Runners = Arc<dyn Fn(&str) -> AdapterRunner + Send + Sync>;

/// Where a reload reads the adapters from, and how it starts one it adds; neither until
/// the daemon is given it.
#[derive(Default)]
pub struct Source {
    reread: std::sync::Mutex<Option<Reread>>,
    runners: std::sync::Mutex<Option<Runners>>,
    /// Held from a reload's read to its redeclare, so an earlier read never lands last.
    reloading: tokio::sync::Mutex<()>,
}

impl Source {
    /// Reads the adapters through `reread` from now on.
    pub fn set(&self, reread: Reread) {
        *self.lock() = Some(reread);
    }

    /// Starts an adapter a reload adds with what `runners` builds for it.
    pub fn start_added_with(&self, runners: Runners) {
        *lock(&self.runners) = Some(runners);
    }

    fn get(&self) -> Option<Reread> {
        self.lock().clone()
    }

    fn runners(&self) -> Option<Runners> {
        lock(&self.runners).clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Reread>> {
        lock(&self.reread)
    }
}

fn lock<T>(held: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    held.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Source")
            .field("set", &self.lock().is_some())
            .finish()
    }
}

/// Rereads the adapters and declares them as they read now, leaving every one as it was
/// when they cannot be read, and tells every client when the list moved.
///
/// # Errors
///
/// When the daemon has nothing to reread, the configuration does not read or validate, or it
/// adds an agent the daemon was given no way to start.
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
    let now = crate::advertised(declared);
    let before = state.adapter_specs();
    let reloaded = compare(&before, &now);
    // Stored first: the registry admits a name at once, and a session started then reads
    // the command from here.
    state.redeclare(now.clone());
    if let Err(error) = state.adapters.redeclare(
        now.iter().map(|agent| agent.name.clone()).collect(),
        state.agent_source.runners().as_deref(),
    ) {
        state.redeclare(before);
        return Err(RpcError::internal_error(format!("{error:#}")));
    }
    for name in &reloaded.removed {
        crate::adapter::retire_undeclared(state, name).await;
    }
    if before != now {
        tracing::info!(
            changed = %reloaded.changed.join(", "),
            added = %reloaded.added.join(", "),
            removed = %reloaded.removed.join(", "),
            "agents reloaded"
        );
        state.publish(Event::AgentsChanged(AgentList {
            agents: stamped(state, now),
        }));
    }
    Ok(reloaded)
}

fn compare(before: &[AdvertisedAgent], now: &[AdvertisedAgent]) -> ReloadAgentsResponse {
    let was = |name: &str| before.iter().find(|agent| agent.name == name);
    let is = |name: &str| now.iter().any(|agent| agent.name == name);
    ReloadAgentsResponse {
        changed: now
            .iter()
            .filter(|agent| was(&agent.name).is_some_and(|was| was.command != agent.command))
            .map(|agent| agent.name.clone())
            .collect(),
        added: now
            .iter()
            .filter(|agent| was(&agent.name).is_none())
            .map(|agent| agent.name.clone())
            .collect(),
        removed: before
            .iter()
            .filter(|agent| !is(&agent.name))
            .map(|agent| agent.name.clone())
            .collect(),
    }
}

/// The agents as the handshake advertises them, each naming this daemon as its backend.
fn stamped(state: &SharedState, mut agents: Vec<AdvertisedAgent>) -> Vec<AdvertisedAgent> {
    let own = state.listed_id();
    for agent in &mut agents {
        agent.backend = Some(own.clone());
    }
    agents
}
