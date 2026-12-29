//! What a row holds under `_meta["sh.uniji/items"]`: the things outside Uniji
//! its session works on, and what its line says of them.

use std::cmp::Reverse;

use serde::Deserialize;
use uniji_protocol::session::SessionInfo;

use crate::theme::Role;

const KEY: &str = "sh.uniji/items";

#[derive(Deserialize)]
struct Held {
    items: Vec<Item>,
}

#[derive(Deserialize)]
struct Item {
    kind: String,
    name: String,
    state: State,
    read_at: u64,
    holds_for: u64,
}

#[derive(Deserialize)]
struct State {
    word: String,
    mark: String,
    urgency: String,
    changed_at: u64,
}

impl Item {
    /// Most urgent first; a word this build does not know comes last.
    fn rank(&self) -> u8 {
        match self.state.urgency.as_str() {
            "blocked" => 0,
            "active" => 1,
            "ready" => 2,
            "done" => 3,
            _ => 4,
        }
    }

    fn done(&self) -> bool {
        self.state.urgency == "done"
    }

    fn out_of_date(&self, now: u64) -> bool {
        now >= self.read_at.saturating_add(self.holds_for)
    }
}

/// The words of the item that speaks for the session, and the role they are
/// written in: a current one before one out of date, then the most urgent, then
/// the one whose state changed last. Its state, with how many of its kind are
/// open from two up, or its name once the reading is out of date, which claims
/// no state.
pub(crate) fn said(info: &SessionInfo, now: u64) -> Option<(String, Role)> {
    let items = info.extension::<Held>(KEY)?.items;
    let speaking = items.iter().min_by_key(|item| {
        (
            item.out_of_date(now),
            item.rank(),
            Reverse(item.state.changed_at),
        )
    })?;
    if speaking.out_of_date(now) {
        return Some((speaking.name.clone(), Role::Ghost));
    }
    let role = match speaking.state.mark.as_str() {
        "conflict" | "failed" => Role::Failure,
        _ => Role::Dim,
    };
    let open = items
        .iter()
        .filter(|item| item.kind == speaking.kind && !item.done())
        .count();
    let word = &speaking.state.word;
    let words = if open > 1 && !speaking.done() {
        format!("{word} ×{open}")
    } else {
        word.clone()
    };
    Some((words, role))
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::sessions::tests::row;

    const NOW: u64 = 1_800_000_000_000;

    fn item(mark: &str, urgency: &str, changed_at: u64) -> Value {
        json!({
            "kind": "task",
            "name": "Task",
            "state": {"word": mark, "mark": mark, "urgency": urgency, "changed_at": changed_at},
            "read_at": NOW,
            "holds_for": 1000,
        })
    }

    fn told(items: &[Value], now: u64) -> Option<(String, Role)> {
        let mut info = row("s", &json!({})).info;
        info.set_extension(KEY, &json!({ "items": items }));
        said(&info, now)
    }

    #[test]
    fn only_a_failure_and_a_conflict_take_a_colour() {
        for (mark, role) in [
            ("conflict", Role::Failure),
            ("failed", Role::Failure),
            ("changes", Role::Dim),
            ("merged", Role::Dim),
            ("siren", Role::Dim),
        ] {
            let item = item(mark, "active", 0);
            assert_eq!(told(&[item], NOW), Some((mark.to_string(), role)), "{mark}");
        }
    }

    #[test]
    fn the_most_urgent_item_speaks_then_the_one_that_changed_last() {
        let speaks = |items: &[Value]| told(items, NOW).map(|(words, _)| words);
        let unknown = item("siren", "paging", 9);
        let done = item("merged", "done", 9);
        let ready = item("ready", "ready", 9);
        let earlier = item("draft", "active", 1);
        let later = item("running", "active", 2);
        assert_eq!(
            speaks(&[unknown.clone(), done.clone()]).as_deref(),
            Some("merged")
        );
        assert_eq!(speaks(&[done, ready.clone()]).as_deref(), Some("ready"));
        assert_eq!(
            speaks(&[ready, earlier.clone()]).as_deref(),
            Some("draft ×2")
        );
        assert_eq!(speaks(&[earlier, later]).as_deref(), Some("running ×2"));
    }

    #[test]
    fn a_reading_goes_out_of_date_by_the_clock() {
        let held = [item("failed", "blocked", 0)];
        assert_eq!(
            told(&held, NOW + 999),
            Some(("failed".into(), Role::Failure))
        );
        assert_eq!(told(&held, NOW + 1000), Some(("Task".into(), Role::Ghost)));
    }

    #[test]
    fn a_current_item_of_any_urgency_speaks_before_an_out_of_date_one() {
        let mut old = item("conflict", "blocked", 9);
        old["read_at"] = json!(NOW - 1000);
        for urgency in ["blocked", "active", "ready", "done", "paging"] {
            let current = item("running", urgency, 0);
            for held in [[old.clone(), current.clone()], [current, old.clone()]] {
                let (words, role) = told(&held, NOW).expect("an item speaks");
                assert!(words.starts_with("running"), "{urgency}: {words}");
                assert_eq!(role, Role::Dim, "{urgency}");
            }
        }
    }

    #[test]
    fn among_out_of_date_items_the_order_is_unchanged() {
        let named = |name: &str, urgency: &str, changed_at: u64| {
            let mut item = item("failed", urgency, changed_at);
            item["name"] = json!(name);
            item
        };
        let held = [
            named("Done", "done", 9),
            named("Earlier", "blocked", 1),
            named("Later", "blocked", 5),
        ];
        assert_eq!(told(&held, NOW + 1000), Some(("Later".into(), Role::Ghost)));
    }

    #[test]
    fn an_item_gives_its_place_up_when_its_reading_goes_out_of_date() {
        let mut current = item("running", "active", 0);
        current["kind"] = json!("change_request");
        current["read_at"] = json!(NOW + 500);
        let held = [item("conflict", "blocked", 0), current];
        assert_eq!(
            told(&held, NOW + 999),
            Some(("conflict".into(), Role::Failure))
        );
        assert_eq!(told(&held, NOW + 1000), Some(("running".into(), Role::Dim)));
    }

    #[test]
    fn a_row_without_the_key_says_nothing() {
        assert_eq!(said(&row("s", &json!({})).info, NOW), None);
        assert_eq!(told(&[], NOW), None);
    }
}
