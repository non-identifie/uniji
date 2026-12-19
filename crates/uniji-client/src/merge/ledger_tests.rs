//! The accounts each backend reports, merged into one ledger.

use super::tests::*;
use super::*;

#[test]
fn an_account_update_replaces_the_account_whole_and_a_removal_drops_it() {
    let mut ordering = Ordering {
        accounts: Some(0),
        ..Ordering::default()
    };
    let mut backend = reporting(Some(serde_json::json!({})));
    let mut heard = |method: &str, params: Value| {
        let Some(Read::Account(change)) = pushed(&mut ordering, method, &params) else {
            panic!("{method} is read as an account change");
        };
        backend.account(&change, 0);
        backend
            .accounts
            .iter()
            .map(|held| (held.account.account_id.clone(), held.account.observed_at))
            .collect::<Vec<_>>()
    };
    let mut seq = 0;
    let mut next = |mut params: Value| {
        seq += 1;
        params["_meta"] = serde_json::json!({"sh.uniji/seq": {"seq": seq, "topic": "accounts"}});
        params
    };
    let mut update = |account: Account| next(serde_json::json!({ "account": account }));
    let owned = |held: &[(&str, u64)]| {
        held.iter()
            .map(|(id, at)| ((*id).to_string(), *at))
            .collect::<Vec<_>>()
    };

    let first = heard(
        uniji_protocol::notification::ACCOUNT_CHANGED,
        update(account("a", "claude", 1)),
    );
    assert_eq!(first, owned(&[("a", 1)]));
    heard(
        uniji_protocol::notification::ACCOUNT_CHANGED,
        update(account("b", "codex", 1)),
    );
    let replaced = heard(
        uniji_protocol::notification::ACCOUNT_CHANGED,
        update(account("a", "claude", 2)),
    );
    assert_eq!(replaced, owned(&[("a", 2), ("b", 1)]), "it keeps its place");
    let removed = heard(
        uniji_protocol::notification::ACCOUNT_REMOVED,
        serde_json::json!({"accountId": "a",
            "_meta": {"sh.uniji/seq": {"seq": 4, "topic": "accounts"}}}),
    );
    assert_eq!(removed, owned(&[("b", 1)]));
}

#[test]
fn an_account_from_a_backend_that_does_not_advertise_them_is_dropped() {
    let mut backend = reporting(None);
    backend.account(
        &AccountChange::Updated(Box::new(account("a", "claude", 1))),
        0,
    );
    assert!(backend.accounts.is_empty());
    assert_eq!(backend.reads_for_others(), None);

    let usage = reporting(Some(serde_json::json!({"role": "usage"})));
    assert_eq!(usage.reads_for_others(), Some(true));
    let unknown_role = reporting(Some(serde_json::json!({"role": "forecast"})));
    assert_eq!(unknown_role.reads_for_others(), Some(false));
}

fn arrived(at: u64, account: Account) -> Heard {
    Heard {
        arrived: at,
        account,
    }
}

#[test]
fn two_readings_of_one_account_keep_the_newer() {
    let older = [
        arrived(0, account("a", "claude", 1)),
        arrived(1, account("b", "codex", 5)),
    ];
    let newer = [
        arrived(2, account("a", "claude", 3)),
        arrived(3, account("b", "codex", 4)),
    ];
    let merged = ledger(&[(false, &older), (false, &newer)]);
    assert_eq!(ids(&merged), [("a", 3), ("b", 5)]);
}

#[test]
fn a_usage_servers_account_yields_to_a_backends_own_for_its_provider() {
    let own = [arrived(2, account("claude:other", "claude", 1))];
    let read_for_others = [
        arrived(0, account("claude:openusage", "claude", 9)),
        arrived(1, account("codex:openusage", "codex", 9)),
    ];
    let merged = ledger(&[(true, &read_for_others), (false, &own)]);
    assert_eq!(ids(&merged), [("codex:openusage", 9), ("claude:other", 1)]);
    assert_eq!(ledger(&[(false, &[])]), []);
}

#[test]
fn accounts_keep_the_order_they_arrived_in_across_backends() {
    let first = [arrived(1, account("late", "claude", 1))];
    let second = [arrived(0, account("early", "codex", 1))];
    let merged = ledger(&[(false, &first), (false, &second)]);
    assert_eq!(ids(&merged), [("early", 1), ("late", 1)]);

    let mut backend = reporting(Some(serde_json::json!({})));
    backend.account(
        &AccountChange::Updated(Box::new(account("a", "claude", 1))),
        4,
    );
    backend.account(
        &AccountChange::Updated(Box::new(account("a", "claude", 2))),
        9,
    );
    assert_eq!(
        backend.accounts[0].arrived, 4,
        "a replaced account keeps its place"
    );
}
