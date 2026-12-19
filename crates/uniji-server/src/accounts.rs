//! The accounts a server retains, whatever reads them, and what one connection
//! hears of them.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use uniji_protocol::account::{
    Account, AccountChangedNotification, AccountListResponse, AccountRemovedNotification,
    AccountReport, UsageWindow,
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
    pub fn update(&mut self, mut account: Account, out: &mut Vec<Emitted>) {
        if let AccountReport::Available { windows, .. } = &mut account.report {
            put_in_reading_order(windows);
        }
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

/// Shortest first, then the whole account before its parts, then by name: never the source's
/// order, which can change or say nothing.
fn put_in_reading_order(windows: &mut [UsageWindow]) {
    windows.sort_by_cached_key(|window| {
        let length = window.duration.filter(|duration| *duration > 0);
        (
            length.unwrap_or(u64::MAX),
            !covers_the_account(&window.label),
            window.label.to_lowercase(),
            window.id.clone(),
        )
    });
}

/// Whether `label` names a period and no model or part, as `Weekly` and `5-hour` do.
fn covers_the_account(label: &str) -> bool {
    const PERIOD_WORDS: [&str; 22] = [
        "session", "minute", "minutes", "hour", "hours", "hourly", "day", "days", "daily", "week",
        "weeks", "weekly", "month", "months", "monthly", "year", "yearly", "total", "usage",
        "limit", "all", "models",
    ];
    let label = label.to_lowercase();
    let mut words = label
        .split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .peekable();
    words.peek().is_some()
        && words.all(|word| {
            let unit = word.trim_start_matches(|c: char| c.is_ascii_digit());
            let counted = unit.len() < word.len() && ["", "m", "h", "d", "w"].contains(&unit);
            counted || PERIOD_WORDS.contains(&word)
        })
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

    fn served(windows: &[(&str, Option<u64>)]) -> Vec<String> {
        let windows: Vec<_> = windows
            .iter()
            .map(|(label, duration)| {
                json!({"id": label, "label": label, "primary": true, "duration": duration,
                       "level": "unknown"})
            })
            .collect();
        let account = serde_json::from_value(json!({
            "accountId": "a", "provider": "p", "providerName": "P", "agents": [],
            "observedAt": 1,
            "report": {"status": "available", "windows": windows, "balances": []}
        }))
        .expect("an account");
        let mut accounts = Accounts::default();
        accounts.update(account, &mut Vec::new());
        match &accounts.list().accounts[0].report {
            AccountReport::Available { windows, .. } => {
                windows.iter().map(|window| window.label.clone()).collect()
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn windows_are_served_in_one_order_whatever_the_source_sent() {
        let week = Some(604_800_000);
        let month = Some(2_678_400_000);
        let mut sent = [
            ("Api usage", month),
            ("Requests", None),
            ("Fable", week),
            ("Total usage", month),
            ("Weekly · Opus", week),
            ("Weekly", week),
            ("Session", Some(18_000_000)),
            ("Auto usage", month),
        ];
        let expected = [
            "Session",
            "Weekly",
            "Fable",
            "Weekly · Opus",
            "Total usage",
            "Api usage",
            "Auto usage",
            "Requests",
        ];
        assert_eq!(served(&sent), expected);
        sent.reverse();
        assert_eq!(served(&sent), expected);
    }

    #[test]
    fn a_label_of_period_words_alone_covers_the_account() {
        for label in [
            "Weekly",
            "5-hour",
            "5h",
            "7 days",
            "Total usage",
            "All models",
            "SESSION",
        ] {
            assert!(covers_the_account(label), "{label}");
        }
        for label in [
            "Fable",
            "Weekly · Opus",
            "Gemini session",
            "Api usage",
            "GPT 5",
            "",
        ] {
            assert!(!covers_the_account(label), "{label}");
        }
    }

    #[test]
    fn a_source_that_only_reorders_its_windows_changes_nothing() {
        let account = |labels: [&str; 2]| -> Account {
            let windows = labels.map(|label| {
                json!({"id": label, "label": label, "primary": true, "duration": 5, "level": "unknown"})
            });
            serde_json::from_value(json!({
                "accountId": "a", "provider": "p", "providerName": "P", "agents": [],
                "observedAt": 1,
                "report": {"status": "available", "windows": windows, "balances": []}
            }))
            .expect("an account")
        };
        let (mut accounts, mut out) = (Accounts::default(), Vec::new());
        accounts.replace(vec![account(["Fable", "Weekly"])], &mut out);
        accounts.replace(vec![account(["Weekly", "Fable"])], &mut out);
        assert_eq!(numbers(&out), [Some(1)]);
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
