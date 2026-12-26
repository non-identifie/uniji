//! A relayed server that never lists.

use std::sync::Arc;

use uniji_client::backends::{Connectors, Declared};

use crate::state::SharedState;

/// Relays from `hub` a server `id` whose link is never made, so it never lists.
///
/// # Panics
///
/// When `id` does not make a server table.
// A fixture for tests, where a malformed server table is a broken test; `# Panics` says so.
#[allow(clippy::expect_used)]
pub fn relay_silent(hub: &Arc<SharedState>, id: &'static str) {
    let connectors = Connectors::new().with(uniji_config::BackendKind::named(id), |_| {
        std::future::pending::<anyhow::Result<Box<dyn uniji_client::Link>>>()
    });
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
