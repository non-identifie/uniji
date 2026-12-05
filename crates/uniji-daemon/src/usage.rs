//! Account usage read from the usage sources beside the daemon on its host,
//! such as `OpenUsage`'s command.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use uniji_protocol::account::{Account, AccountListResponse};
use uniji_server::accounts::Accounts;
use uniji_server::snapshot::SnapshotHold;
use uniji_usage::{AccountSource, OpenUsage, REFRESH, first_reported};

use crate::state::SharedState;

/// What a daemon looks for on its own host, each where it installs.
pub(crate) fn discovered() -> Vec<Arc<dyn AccountSource>> {
    vec![Arc::new(OpenUsage::new(
        uniji_usage::openusage::BUNDLED_COMMAND,
    ))]
}

#[derive(Default)]
struct Held {
    /// Each source's last answered read, in the order the sources were given.
    reads: Vec<Vec<Account>>,
    accounts: Accounts,
}

/// Empty until [`watch`] is handed a source, and advertised only from then.
#[derive(Default)]
pub struct Usage {
    held: Mutex<Held>,
}

impl std::fmt::Debug for Usage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Usage").finish_non_exhaustive()
    }
}

impl Usage {
    pub(crate) fn advertised(&self) -> bool {
        !self.lock().reads.is_empty()
    }

    /// What `_sh.uniji/account/list` answers, `hold` begun under the lock every change is
    /// published under.
    pub(crate) fn list(&self, hold: &SnapshotHold) -> AccountListResponse {
        let usage = self.lock();
        hold.begin();
        usage.accounts.list()
    }

    fn lock(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Reads each source now and every [`REFRESH`] after, for as long as `state`
/// lives; a source that does not answer keeps its last reading.
pub fn watch(state: &Arc<SharedState>, sources: Vec<Arc<dyn AccountSource>>) {
    state.usage.lock().reads = vec![Vec::new(); sources.len()];
    for (at, source) in sources.into_iter().enumerate() {
        tokio::spawn(poll(Arc::downgrade(state), at, source));
    }
}

async fn poll(state: Weak<SharedState>, at: usize, source: Arc<dyn AccountSource>) {
    loop {
        let read = source.read().await;
        let Some(state) = state.upgrade() else {
            return;
        };
        match read {
            Ok(read) => heard(&state, at, read),
            Err(error) => tracing::debug!(source = at, "no accounts: {error:#}"),
        }
        drop(state);
        tokio::time::sleep(REFRESH).await;
    }
}

/// Published under the lock, so [`Usage::list`] never falls between two.
fn heard(state: &SharedState, at: usize, read: Vec<Account>) {
    let mut held = state.usage.lock();
    held.reads[at] = read;
    let served = first_reported(&held.reads);
    let mut events = Vec::new();
    held.accounts.replace(served, &mut events);
    for (event, seq) in events {
        match seq {
            Some(seq) => state.publish_at(event, seq),
            None => state.publish(event),
        }
    }
}

/// A daemon whose one source read `accounts`.
#[cfg(any(test, feature = "testing"))]
pub fn serving(state: &SharedState, accounts: Vec<Account>) {
    state.usage.lock().reads = vec![Vec::new()];
    heard(state, 0, accounts);
}

#[cfg(test)]
mod tests {
    use uniji_protocol::account::AccountRemovedNotification;
    use uniji_protocol::event::Event;
    use uniji_usage::source::fake::{FakeSource, account};

    use super::*;

    fn harness() -> (
        Arc<SharedState>,
        tokio::sync::broadcast::Receiver<crate::sequence::SequencedEvent>,
    ) {
        crate::testing::harness(vec![(
            "claude".to_string(),
            crate::testing::failing_runner(),
        )])
    }

    #[tokio::test]
    async fn a_daemon_given_no_source_advertises_no_accounts() {
        let (state, _) = harness();
        assert!(!state.usage.advertised());
    }

    #[tokio::test]
    async fn the_first_source_to_report_a_provider_is_retained_and_a_dropped_one_removed() {
        let (state, mut events) = harness();
        state.usage.lock().reads = vec![Vec::new(), Vec::new()];
        heard(&state, 1, vec![account("claude:sand", "claude")]);
        heard(&state, 0, vec![account("claude:openusage", "claude")]);
        assert!(state.usage.advertised());

        let listed = state.usage.list(&SnapshotHold::none());
        let ids: Vec<&str> = listed
            .accounts
            .iter()
            .map(|account| account.account_id.as_str())
            .collect();
        assert_eq!(ids, ["claude:openusage"]);
        let published: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
        let numbers: Vec<_> = published.iter().map(|sequenced| sequenced.seq).collect();
        assert_eq!(numbers, [Some(1), Some(2), Some(3)]);
        assert_eq!(listed.seq, 3);
        assert!(published.iter().any(|sequenced| sequenced.event
            == Event::AccountRemoved(AccountRemovedNotification {
                account_id: "claude:sand".into()
            })));
    }

    #[tokio::test(start_paused = true)]
    async fn a_poll_ends_with_its_daemon_even_while_the_source_is_silent() {
        let (state, _) = harness();
        let source: Arc<dyn AccountSource> = Arc::new(FakeSource::default());
        state.usage.lock().reads = vec![Vec::new()];
        let polling = tokio::spawn(poll(Arc::downgrade(&state), 0, source));
        drop(state);
        tokio::time::sleep(REFRESH * 2).await;
        assert!(polling.is_finished());
    }
}
