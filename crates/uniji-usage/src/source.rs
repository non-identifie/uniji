//! What a server reads accounts from, and how several readings combine.

use std::collections::HashSet;
use std::time::Duration;

use futures::future::BoxFuture;
use uniji_protocol::account::Account;

/// How often a server reads its sources again: `OpenUsage` refreshes its own
/// reading every five minutes, so a faster read learns nothing new.
pub const REFRESH: Duration = Duration::from_secs(300);

/// Somewhere a server reads provider accounts from.
pub trait AccountSource: Send + Sync + 'static {
    /// Every account the source knows: one missing from a read is gone.
    ///
    /// # Errors
    ///
    /// When the source cannot be read at all, which differs from reading none.
    fn read(&self) -> BoxFuture<'_, anyhow::Result<Vec<Account>>>;
}

/// For each provider, the accounts of the first source in `reads` to report it.
#[must_use]
pub fn first_reported(reads: &[Vec<Account>]) -> Vec<Account> {
    let mut served: Vec<Account> = Vec::new();
    for read in reads {
        let reported: HashSet<&str> = served.iter().map(|a| a.provider.as_str()).collect();
        let fresh: Vec<Account> = read
            .iter()
            .filter(|account| !reported.contains(account.provider.as_str()))
            .cloned()
            .collect();
        served.extend(fresh);
    }
    served
}

/// An [`AccountSource`] a test answers for, behind the `testing` feature.
#[cfg(any(test, feature = "testing"))]
pub mod fake {
    use std::sync::{Arc, Mutex, PoisonError};

    use futures::future::BoxFuture;
    use uniji_protocol::account::{Account, AccountReport};

    use super::AccountSource;

    /// Answers what it was last given, and fails while given nothing.
    #[derive(Clone, Debug, Default)]
    pub struct FakeSource(Arc<Mutex<Option<Vec<Account>>>>);

    impl FakeSource {
        /// A source that answers `accounts` until told otherwise.
        pub fn answering(accounts: Vec<Account>) -> Self {
            let source = Self::default();
            source.answer(Some(accounts));
            source
        }

        /// Answers `accounts` from now on, or fails when given `None`.
        pub fn answer(&self, accounts: Option<Vec<Account>>) {
            *self.0.lock().unwrap_or_else(PoisonError::into_inner) = accounts;
        }
    }

    impl AccountSource for FakeSource {
        fn read(&self) -> BoxFuture<'_, anyhow::Result<Vec<Account>>> {
            let held = self
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            Box::pin(async move { held.ok_or_else(|| anyhow::anyhow!("not answering")) })
        }
    }

    /// An available account with no windows or balances, observed at 1.
    pub fn account(id: &str, provider: &str) -> Account {
        Account {
            account_id: id.into(),
            provider: provider.into(),
            provider_name: provider.into(),
            adapters: vec![provider.into()],
            login: None,
            plan: None,
            observed_at: 1,
            report: AccountReport::Available {
                windows: Vec::new(),
                balances: Vec::new(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fake::account;
    use super::*;

    #[test]
    fn the_first_source_to_report_a_provider_keeps_it() {
        let reads = [
            vec![account("claude:openusage", "claude")],
            vec![
                account("claude:sand", "claude"),
                account("codex:sand", "codex"),
            ],
        ];
        let ids: Vec<String> = first_reported(&reads)
            .into_iter()
            .map(|account| account.account_id)
            .collect();
        assert_eq!(ids, ["claude:openusage", "codex:sand"]);
    }
}
