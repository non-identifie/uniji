//! A session's context reading, whichever backend reports it.

use uniji_protocol::session::{SessionCost, SessionUsage};

/// The reading to send, or `None` when there is nothing new: a size of 0 is
/// no reading at all, and a repeat of `kept` is not a change. A reading with
/// no cost keeps `kept`'s, since a cost is cumulative.
#[must_use]
pub fn changed(
    kept: Option<&SessionUsage>,
    used: u64,
    size: u64,
    cost: Option<SessionCost>,
    at: u64,
) -> Option<SessionUsage> {
    if size == 0 {
        return None;
    }
    let cost = cost.or_else(|| kept.and_then(|kept| kept.cost.clone()));
    if kept.is_some_and(|kept| {
        (kept.used, kept.size, kept.cost.as_ref()) == (used, size, cost.as_ref())
    }) {
        return None;
    }
    Some(SessionUsage {
        used,
        size,
        measured_at: at,
        cost,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn usd(amount: f64) -> SessionCost {
        SessionCost {
            amount,
            currency: "USD".to_string(),
        }
    }

    #[test]
    fn only_a_new_reading_is_a_change() {
        let first = changed(None, 10, 100, None, 1).expect("a first reading");
        assert_eq!(changed(Some(&first), 10, 100, None, 2), None);
        assert_eq!(changed(Some(&first), 0, 0, None, 2), None);
        assert_eq!(
            changed(Some(&first), 20, 100, None, 3).map(|u| u.used),
            Some(20)
        );
    }

    #[test]
    fn a_new_cost_alone_is_a_change() {
        let first = changed(None, 10, 100, Some(usd(0.5)), 1).expect("a first reading");
        assert_eq!(changed(Some(&first), 10, 100, Some(usd(0.5)), 2), None);
        assert_eq!(
            changed(Some(&first), 10, 100, Some(usd(0.75)), 3).and_then(|u| u.cost),
            Some(usd(0.75))
        );
    }

    #[test]
    fn a_reading_without_a_cost_keeps_the_last_one() {
        let first = changed(None, 10, 100, Some(usd(0.5)), 1).expect("a first reading");
        assert_eq!(changed(Some(&first), 10, 100, None, 2), None);
        assert_eq!(
            changed(Some(&first), 20, 100, None, 3).and_then(|u| u.cost),
            Some(usd(0.5))
        );
    }
}
