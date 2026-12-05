//! The accounts a server retains, whatever reads them, and what one connection
//! hears of them.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use uniji_protocol::account::{
    Account, AccountChangedNotification, AccountListResponse, AccountRemovedNotification,
};
use uniji_protocol::event::Event;
use uniji_protocol::initialize::SubscriptionsCapability;
use uniji_protocol::sequence::{Seq, Topic};

use crate::backend::Emitted;

/// The accounts last read, and the `accounts` topic's count of their changes.
#[derive(Debug, Default)]
pub struct Accounts {
    retained: BTreeMap<String, Account>,
    seq: Seq,
}

impl Accounts {
    /// `read` is every account known, so one missing from it is gone. Each change is
    /// pushed to `out` numbered, to be sent in that order.
    pub fn replace(&mut self, read: Vec<Account>, out: &mut Vec<Emitted>) {
        let read: BTreeMap<String, Account> = read
            .into_iter()
            .map(|account| (account.account_id.clone(), account))
            .collect();
        let gone: Vec<String> = self
            .retained
            .keys()
            .filter(|id| !read.contains_key(*id))
            .cloned()
            .collect();
        for account_id in gone {
            self.retained.remove(&account_id);
            let removed = Event::AccountRemoved(AccountRemovedNotification { account_id });
            self.number(removed, out);
        }
        for account in read.into_values() {
            self.update(account, out);
        }
    }

    /// Retains `account`, pushing a numbered change to `out` only when it differs from the
    /// one held.
    pub fn update(&mut self, account: Account, out: &mut Vec<Emitted>) {
        if self.retained.get(&account.account_id) == Some(&account) {
            return;
        }
        self.retained
            .insert(account.account_id.clone(), account.clone());
        let changed = Event::AccountChanged(AccountChangedNotification { account });
        self.number(changed, out);
    }

    fn number(&mut self, event: Event, out: &mut Vec<Emitted>) {
        self.seq += 1;
        out.push((event, Some(self.seq)));
    }

    /// What `_sh.uniji/account/list` answers.
    pub fn list(&self) -> AccountListResponse {
        AccountListResponse {
            accounts: self.retained.values().cloned().collect(),
            seq: self.seq,
        }
    }
}

/// What one connection hears of the `accounts` topic: nothing until it subscribes.
#[derive(Debug, Clone, Default)]
pub struct AccountsFeed(Arc<Mutex<Option<Seq>>>);

impl AccountsFeed {
    /// Every change numbered above `seq` is heard from here on.
    pub fn follow(&self, seq: Seq) {
        *self.through() = Some(seq);
    }

    /// Runs `send` for a change the connection hears, keeping [`AccountsFeed::follow`] waiting.
    pub fn deliver(&self, seq: Option<Seq>, send: impl FnOnce()) {
        let through = self.through();
        if through.is_some_and(|through| seq.is_none_or(|seq| seq > through)) {
            send();
        }
    }

    fn through(&self) -> MutexGuard<'_, Option<Seq>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What `sh.uniji/subscriptions` declares on a server that serves the `accounts` topic alone.
#[must_use]
pub fn subscriptions() -> SubscriptionsCapability {
    SubscriptionsCapability {
        topics: vec![Topic::Accounts.to_string()],
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn account(id: &str, observed_at: u64) -> Account {
        serde_json::from_value(json!({
            "accountId": id, "provider": "p", "providerName": "P", "agents": [],
            "observedAt": observed_at, "report": {"status": "error", "message": "x"}
        }))
        .expect("an account")
    }

    fn numbers(out: &[Emitted]) -> Vec<Option<Seq>> {
        out.iter().map(|(_, seq)| *seq).collect()
    }

    #[test]
    fn each_change_takes_the_next_number_and_the_list_reflects_the_last() {
        let mut accounts = Accounts::default();
        assert_eq!(accounts.list(), AccountListResponse::default());

        let mut out = Vec::new();
        accounts.replace(vec![account("a", 1), account("b", 1)], &mut out);
        accounts.replace(vec![account("a", 1), account("b", 1)], &mut out);
        assert_eq!(
            numbers(&out),
            [Some(1), Some(2)],
            "an unchanged read is no change"
        );

        out.clear();
        accounts.replace(vec![account("b", 2)], &mut out);
        assert_eq!(numbers(&out), [Some(3), Some(4)]);
        assert!(matches!(out[0].0, Event::AccountRemoved(_)));
        assert_eq!(
            accounts.list(),
            AccountListResponse {
                accounts: vec![account("b", 2)],
                seq: 4
            }
        );
    }

    #[test]
    fn a_feed_hears_the_changes_above_where_it_began() {
        let feed = AccountsFeed::default();
        let mut heard = Vec::new();
        let mut hear = |feed: &AccountsFeed, seq| feed.deliver(Some(seq), || heard.push(seq));
        hear(&feed, 1);
        feed.follow(2);
        hear(&feed, 2);
        hear(&feed, 3);
        assert_eq!(heard, [3]);
    }
}
