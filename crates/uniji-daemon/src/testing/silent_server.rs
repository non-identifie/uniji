//! Relayed servers that never list, or no longer do.

use std::sync::Arc;

use uniji_client::backends::{Connectors, Declared};
use uniji_client::{Away, Link};

use crate::state::SharedState;

/// Relays from `hub` a server `id` whose link is never made, so it never lists.
///
/// # Panics
///
/// When `id` does not make a server table.
pub fn relay_silent(hub: &Arc<SharedState>, id: &'static str) {
    relay_dialled(hub, id, std::future::pending);
}

/// Relays from `hub` a server `id` looked up on this machine and not found: its program is
/// `closed`, or could not be looked up.
///
/// # Panics
///
/// As [`relay_silent`].
pub fn relay_away(hub: &Arc<SharedState>, id: &'static str, closed: bool) {
    relay_dialled(hub, id, move || std::future::ready(Err(away(closed))));
}

/// Relays `server` from `hub` as `id`, found closed once its first link is lost.
///
/// # Panics
///
/// As [`relay_silent`].
pub fn relay_until_closed(hub: &Arc<SharedState>, id: &'static str, server: Arc<SharedState>) {
    let running = std::sync::Mutex::new(Some(server));
    relay_dialled(hub, id, move || {
        let server = running.lock().ok().and_then(|mut running| running.take());
        std::future::ready(match server {
            Some(server) => Ok(Box::new(super::relay::in_memory(server)) as Box<dyn Link>),
            None => Err(away(true)),
        })
    });
}

fn away(closed: bool) -> anyhow::Error {
    let reason = if closed {
        "it is not running"
    } else {
        "its registry cannot be read"
    };
    Away {
        reason: reason.to_string(),
        closed,
    }
    .into()
}

// A fixture for tests, where a malformed server table is a broken test; `# Panics` says so.
#[allow(clippy::expect_used)]
fn relay_dialled<F>(
    hub: &Arc<SharedState>,
    id: &'static str,
    dial: impl Fn() -> F + Send + Sync + 'static,
) where
    F: Future<Output = anyhow::Result<Box<dyn Link>>> + Send + 'static,
{
    let connectors = Connectors::new().with(uniji_config::BackendKind::named(id), move |_| dial());
    let declared = Declared {
        id: id.into(),
        backend: serde_json::from_value(serde_json::json!({"kind": id, "address": id}))
            .expect("a server table"),
        credential: uniji_config::Credential::default(),
    };
    hub.relays.relay(uniji_client::hub::Relays::new(
        Arc::new(connectors),
        vec![declared],
    ));
}
