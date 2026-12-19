//! The event stream the hub follows.

use std::sync::Weak;

use uniji_protocol::backend::BackendLink;

use super::{Hub, locked};

/// Follows `/api/event` for as long as the hub lives, and re-reads the open sessions each time it
/// reconnects: the stream has no sequence and no replay.
pub(super) async fn follow(hub: Weak<Hub>) {
    let mut dropped = false;
    loop {
        let Some(this) = hub.upgrade() else {
            return;
        };
        let delay = *locked(&this.reconnect_delay);
        let silence = *locked(&this.stream_silence);
        let opened = this.client.events(silence).await;
        if let Err(error) = &opened {
            this.upstream_link
                .lost(BackendLink::Reconnecting, error.to_string());
        }
        if let Ok(mut stream) = opened {
            this.upstream_link.live();
            if dropped {
                this.lose_inbox_waits();
                locked(&this.catalogues).clear();
            }
            this.resync().await;
            drop(this);
            loop {
                let event = match stream.next().await {
                    Ok(Some(event)) => event,
                    Ok(None) => break,
                    Err(error) => {
                        tracing::warn!(%error, "reconnecting to the OpenCode event stream");
                        break;
                    }
                };
                let Some(this) = hub.upgrade() else {
                    return;
                };
                this.on_event(&event).await;
            }
            if let Some(this) = hub.upgrade() {
                this.upstream_link
                    .lost(BackendLink::Reconnecting, "the event stream ended");
                this.lose_inbox_waits();
                this.mute_streaming().await;
            }
            dropped = true;
        }
        tokio::time::sleep(delay).await;
    }
}
