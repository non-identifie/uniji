//! `_sh.uniji/server/discover`: the servers running on the daemon's machine that its
//! configuration does not declare. Which kinds are recognised, and how, is the build's, so
//! the build passes the look in as a [`Discoverer`].

use std::fmt;
use std::sync::Arc;

use uniji_protocol::RpcError;
use uniji_protocol::daemon::{DiscoverServersResponse, DiscoveredServer};

use crate::state::SharedState;

/// Looks for the servers beside the daemon, leaving out every one its configuration declares.
/// It blocks while it looks, a few seconds at most.
#[derive(Clone)]
pub struct Discoverer(Arc<dyn Fn() -> Vec<DiscoveredServer> + Send + Sync>);

impl Discoverer {
    /// The look `discover` runs.
    pub fn new(discover: impl Fn() -> Vec<DiscoveredServer> + Send + Sync + 'static) -> Self {
        Self(Arc::new(discover))
    }
}

impl fmt::Debug for Discoverer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Discoverer")
    }
}

/// Runs the build's look off the runtime's threads.
///
/// # Errors
///
/// `METHOD_NOT_FOUND` when the build passed no look, as for a method the daemon does not
/// declare, and an internal error when the look panics.
pub(crate) async fn discover(state: &SharedState) -> Result<DiscoverServersResponse, RpcError> {
    let Some(discoverer) = state.relays.discoverer() else {
        return Err(RpcError::method_not_found(
            uniji_protocol::daemon::method::DISCOVER_SERVERS,
        ));
    };
    let look = Arc::clone(&discoverer.0);
    let servers = tokio::task::spawn_blocking(move || look())
        .await
        .map_err(|error| RpcError::internal_error(format!("discovering servers: {error}")))?;
    Ok(DiscoverServersResponse { servers })
}
