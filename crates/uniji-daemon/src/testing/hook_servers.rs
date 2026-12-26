//! A daemon whose hooks have MCP servers to call.

use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::broadcast;

use super::{advertised, default_roots};
use crate::adapter::{AdapterRegistry, AdapterRunner};
use crate::declared_setup::DeclaredSetup;
use crate::sequence::SequencedEvent;
use crate::state::{Parts, SharedState};

/// [`harness_hooked`](super::harness_hooked), with the MCP servers of `declared` for the hooks to call.
///
/// # Panics
///
/// If the adapters do not make a registry.
pub fn harness_hooked_calling(
    sessions_dir: PathBuf,
    adapters: Vec<(String, AdapterRunner)>,
    hooks: Vec<uniji_config::Hook>,
    declared: &DeclaredSetup,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    let hooks = crate::hooks::Hooks::new(hooks, None).calling(declared);
    let state = SharedState::new(hooked_parts(sessions_dir, adapters, hooks));
    let events_rx = state.events_tx.subscribe();
    (state, events_rx)
}

/// What a daemon running `hooks` is made of.
// A fixture for tests, where adapters a registry refuses are a broken test.
#[allow(clippy::expect_used)]
pub(super) fn hooked_parts(
    sessions_dir: PathBuf,
    adapters: Vec<(String, AdapterRunner)>,
    hooks: crate::hooks::Hooks,
) -> Parts {
    let specs = advertised(&adapters);
    let push = crate::push::Push::new(
        sessions_dir.with_file_name("push.json"),
        crate::push::Timings::default(),
    );
    Parts {
        roots: default_roots(),
        hooks,
        ..Parts::new(
            sessions_dir,
            AdapterRegistry::new(adapters).expect("registry builds"),
            specs,
            push,
            semver::Version::parse(env!("CARGO_PKG_VERSION"))
                .expect("the crate's version is semver"),
        )
    }
}
