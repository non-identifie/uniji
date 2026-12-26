//! Daemons that check whether their agents would run the hooks declared.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio::sync::broadcast;

use super::hook_servers::hooked_parts;
use super::restore_into;
use crate::adapter::AdapterRunner;
use crate::sequence::SequencedEvent;
use crate::state::{Parts, SharedState};

/// [`super::harness_hooked`], refusing the sessions whose agent `shims` says would skip the hooks.
///
/// # Panics
///
/// If the adapters do not make a registry.
pub fn harness_shimmed(
    sessions_dir: PathBuf,
    adapters: Vec<(String, AdapterRunner)>,
    hooks: Vec<uniji_config::Hook>,
    shims: crate::shim::Shims,
    session_meta: crate::session_meta::SessionMeta,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    let hooks = crate::hooks::Hooks::new(hooks, None);
    let state = SharedState::new(Parts {
        shims: Some(Arc::new(shims)),
        session_meta,
        ..hooked_parts(sessions_dir, adapters, hooks)
    });
    let events_rx = state.events_tx.subscribe();
    (state, events_rx)
}

/// A daemon running `hooks`, refusing sessions as `shims` says where there are any.
///
/// # Panics
///
/// If the adapters do not make a registry.
pub fn harness_running(
    sessions_dir: PathBuf,
    adapters: Vec<(String, AdapterRunner)>,
    hooks: crate::hooks::Hooks,
    shims: Option<crate::shim::Shims>,
) -> Arc<SharedState> {
    SharedState::new(Parts {
        shims: shims.map(Arc::new),
        ..hooked_parts(sessions_dir, adapters, hooks)
    })
}

/// [`super::boot_restored`], with [`harness_shimmed`]'s refusals.
pub async fn boot_restored_shimmed(
    sessions_dir: &Path,
    adapters: Vec<(String, AdapterRunner)>,
    hooks: Vec<uniji_config::Hook>,
    shims: crate::shim::Shims,
    session_meta: crate::session_meta::SessionMeta,
) -> (Arc<SharedState>, crate::restore::Unsettled) {
    let (state, _events) = harness_shimmed(
        sessions_dir.to_path_buf(),
        adapters,
        hooks,
        shims,
        session_meta,
    );
    let unsettled = restore_into(&state, sessions_dir).await;
    (state, unsettled)
}
