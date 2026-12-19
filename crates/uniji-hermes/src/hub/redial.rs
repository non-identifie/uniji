//! Logging in to Hermes again once its socket dropped.

use std::future::Future;
use std::sync::Weak;

use uniji_protocol::backend::BackendLink;

use super::{Hub, LoginError, Opening, RECONNECT_CAP, RECONNECT_FIRST};

/// Logs in again once a socket dropped, so Hermes' `sessions.changed` keeps reaching
/// clients while none calls, then reads the list again for what the gap missed.
/// Boxed: `open_gateway` spawns the pump that spawns this, a cycle rustc cannot type unboxed.
pub(super) fn reconnect(hub: Weak<Hub>) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(redial(hub))
}

async fn redial(hub: Weak<Hub>) {
    let mut wait = RECONNECT_FIRST;
    loop {
        tokio::time::sleep(wait).await;
        let Some(hub) = hub.upgrade() else { return };
        match hub.open_gateway().await {
            Ok(_) => {
                hub.recovered().await;
                return;
            }
            Err(error @ (Opening::Login(LoginError::Refused) | Opening::TooOld(_))) => {
                tracing::warn!("logging in to Hermes again: {error}");
                hub.upstream.lost(BackendLink::Down, error.to_string());
                return;
            }
            Err(error) => {
                tracing::warn!("logging in to Hermes again: {error}");
                hub.upstream
                    .lost(BackendLink::Reconnecting, error.to_string());
            }
        }
        wait = (wait * 2).min(RECONNECT_CAP);
    }
}
