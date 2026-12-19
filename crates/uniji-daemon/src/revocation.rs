//! Ending a paired device's connections once it is revoked.
//!
//! `uniji device revoke` edits the store from another process, so the listener
//! learns of it by watching the file, and [`crate::ipc::serve_connection_until`]
//! cuts the connection off.

use std::collections::HashSet;
use std::future::Future;
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;
use std::time::{Duration, SystemTime};

use anyhow::Result;
use tokio::sync::watch;
use uniji_server::devices::{DeviceId, DeviceStore};

pub(crate) const REVOCATION_POLL: Duration = Duration::from_secs(1);

/// The paired devices as last read, published to every connection.
#[derive(Clone)]
pub(crate) struct Revocations {
    store: DeviceStore,
    ids: watch::Receiver<HashSet<DeviceId>>,
}

impl Revocations {
    /// Polls the store's file every `every` and ends once every receiver is gone.
    pub(crate) fn watch(store: DeviceStore, every: Duration) -> Self {
        let initial = store.ids();
        // A store unreadable now is read again by the first poll, whatever its stamp.
        let mut seen = initial.is_ok().then(|| stamp(store.path()));
        let (publish, ids) = watch::channel(initial.unwrap_or_else(|error| {
            tracing::warn!("paired devices unreadable; starting with none: {error:#}");
            HashSet::new()
        }));
        tokio::spawn({
            let store = store.clone();
            async move {
                loop {
                    tokio::select! {
                        () = tokio::time::sleep(every) => {}
                        () = publish.closed() => return,
                    }
                    let now = Some(stamp(store.path()));
                    if now == seen {
                        continue;
                    }
                    // Stamped only once read, so a failed read is retried on the next poll.
                    match read_ids(&store).await {
                        Ok(ids) => {
                            seen = now;
                            publish.send_replace(ids);
                        }
                        Err(error) => {
                            tracing::warn!(
                                "paired devices unreadable; keeping the last set: {error:#}"
                            );
                        }
                    }
                }
            }
        });
        Self { store, ids }
    }

    /// The paired set, republished on each change the poll reads.
    pub(crate) fn paired(&self) -> watch::Receiver<HashSet<DeviceId>> {
        self.ids.clone()
    }

    /// Resolves once `id` is gone. A set read before the device paired could
    /// lack it, so a missing id is confirmed against the file before it counts.
    pub(crate) fn revoked(&self, id: DeviceId) -> impl Future<Output = ()> + Send + 'static {
        let mut ids = self.ids.clone();
        let store = self.store.clone();
        async move {
            let mut present = ids.borrow_and_update().contains(&id);
            loop {
                if !present && read_ids(&store).await.is_ok_and(|now| !now.contains(&id)) {
                    return;
                }
                if ids.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
                present = ids.borrow_and_update().contains(&id);
            }
        }
    }
}

async fn read_ids(store: &DeviceStore) -> Result<HashSet<DeviceId>> {
    let store = store.clone();
    tokio::task::spawn_blocking(move || store.ids()).await?
}

/// The store is replaced by rename, so its inode moves on every write.
fn stamp(path: &Path) -> Option<(Option<SystemTime>, u64, u64)> {
    let metadata = std::fs::metadata(path).ok()?;
    Some((metadata.modified().ok(), metadata.len(), metadata.ino()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_revocation_published_before_the_first_poll_still_ends_the_connection() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = DeviceStore::open(&dir.path().join(uniji_server::devices::DEVICES_FILE))
            .expect("opens");
        let id = store.provision("phone", "t").expect("provisions");
        let revocations = Revocations::watch(store.clone(), Duration::from_millis(10));
        store.revoke(&id.to_string()).expect("revokes");
        let mut published = revocations.ids.clone();
        tokio::time::timeout(
            Duration::from_secs(5),
            published.wait_for(|ids| !ids.contains(&id)),
        )
        .await
        .expect("the watcher published the revocation in time")
        .expect("the watcher is alive");

        tokio::time::timeout(Duration::from_secs(2), revocations.revoked(id))
            .await
            .expect("a revocation already published ends the connection");
    }

    #[tokio::test]
    async fn a_store_unreadable_when_watching_starts_is_read_once_it_reads() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(uniji_server::devices::DEVICES_FILE);
        let store = DeviceStore::open(&path).expect("opens");
        let id = store.provision("phone", "t").expect("provisions");
        let mode = std::fs::metadata(&path).expect("the store").permissions();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).expect("chmod");
        let revocations = Revocations::watch(store.clone(), Duration::from_millis(20));
        assert!(revocations.ids.borrow().is_empty());
        std::fs::set_permissions(&path, mode).expect("chmod back");

        let mut published = revocations.ids.clone();
        tokio::time::timeout(
            Duration::from_secs(5),
            published.wait_for(|ids| ids.contains(&id)),
        )
        .await
        .expect("the paired set is published once the store reads")
        .expect("the watcher is alive");
    }

    #[tokio::test]
    async fn a_revocation_read_while_the_store_is_unreadable_is_read_again() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(uniji_server::devices::DEVICES_FILE);
        let store = DeviceStore::open(&path).expect("opens");
        let id = store.provision("phone", "t").expect("provisions");
        let revocations = Revocations::watch(store.clone(), Duration::from_millis(20));
        let mode = std::fs::metadata(&path).expect("the store").permissions();
        store.revoke(&id.to_string()).expect("revokes");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).expect("chmod");
        tokio::time::sleep(Duration::from_millis(100)).await;
        // A mode change leaves the stamp as it was.
        std::fs::set_permissions(&path, mode).expect("chmod back");

        let mut published = revocations.ids.clone();
        tokio::time::timeout(
            Duration::from_secs(5),
            published.wait_for(|ids| !ids.contains(&id)),
        )
        .await
        .expect("the revocation is published once the store reads again")
        .expect("the watcher is alive");
    }
}
