//! Reconnecting to hydra after the link drops: the retries, and what is read again once back.

use std::collections::HashMap;
use std::sync::{Arc, Weak};

use tokio::time::Instant;

use super::{Attachment, Fold, Held, Hub, RECONNECT_FIRST, RECONNECT_MOST};
use crate::upstream::{Frames, Upstream};

impl Hub {
    pub(super) async fn after_reconnect(&self) {
        let hello = self.hello();
        self.list.lock().await.serving(&hello);
        if let Err(error) = self.reread_sessions().await {
            tracing::warn!("rereading hydra's session list after reconnecting: {error:#}");
        }
        self.reattach_all().await;
    }

    async fn reattach_all(&self) {
        let held: Vec<(String, Held)> = self
            .sessions
            .lock()
            .await
            .iter()
            .map(|(id, transcript)| (id.clone(), Arc::clone(transcript)))
            .collect();
        for (id, transcript) in held {
            // Under `opening`, as `attached_as` attaches: no prompt reads an attachment a failed
            // reattach is about to reset.
            let _opening = self.opening.lock().await;
            let attachment = transcript.lock().await.own.attachment;
            if attachment == Attachment::None {
                continue;
            }
            if let Err(error) = self.attach(&id, &transcript, attachment).await {
                tracing::warn!(session_id = %id, ?error, "could not reattach after reconnecting");
                transcript.lock().await.own.attachment = Attachment::None;
            }
        }
    }
}

/// Holds the hub only between attempts' reads, so a hub dropped while its
/// host is down ends the retries rather than being kept alive by them.
pub(super) async fn reconnect(
    hub: &Weak<Hub>,
    folds: &mut HashMap<String, Fold>,
) -> Option<(Arc<Hub>, Frames)> {
    let mut wait = RECONNECT_FIRST;
    loop {
        expiring(hub, folds, tokio::time::sleep(wait)).await?;
        let (url, token, liveness) = {
            let hub = hub.upgrade()?;
            (hub.url.clone(), hub.token.clone(), hub.liveness)
        };
        let connecting = Box::pin(Upstream::connect(&url, &token, liveness));
        match expiring(hub, folds, connecting).await? {
            Ok((upstream, frames, hello)) => {
                let hub = hub.upgrade()?;
                *hub.upstream
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = upstream;
                *hub.hello
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = hello;
                hub.upstream_link.live();
                return Some((hub, frames));
            }
            Err(error) => {
                tracing::warn!("reconnecting to hydra: {error:#}");
                wait = (wait * 2).min(RECONNECT_MOST);
            }
        }
    }
}

/// Every wait of the pump's, so a cut-off turn no re-attach settles ends on
/// time whether the link is up, down or mid-attempt.
pub(super) async fn expiring<T>(
    hub: &Weak<Hub>,
    folds: &mut HashMap<String, Fold>,
    waiting: impl Future<Output = T>,
) -> Option<T> {
    tokio::pin!(waiting);
    loop {
        let due = hub.upgrade()?.unresumed_at();
        // An overdue turn ends ahead of a frame ready alongside it, which may
        // be the attach reply that would otherwise settle it.
        tokio::select! {
            biased;
            () = until(due) => hub.upgrade()?.end_unresumed(folds).await,
            done = &mut waiting => return Some(done),
        }
    }
}

async fn until(due: Option<Instant>) {
    match due {
        Some(due) => tokio::time::sleep_until(due).await,
        None => std::future::pending().await,
    }
}
