//! A row's items: the state of the one that speaks for the session, after its repository.

use ratatui::layout::Size;
use serde_json::{Value, json};
use uniji_client::merge::MergedSession;
use uniji_tui::Shell;

use crate::support::{MINUTE, NOW, frame, loaded, session};

fn item(mark: &str, word: &str, urgency: &str) -> Value {
    json!({
        "plugin": "sample",
        "id": word,
        "kind": "change_request",
        "name": "Proposal",
        "label": "uniji 1",
        "url": "https://example.com/1",
        "state": {"word": word, "mark": mark, "urgency": urgency, "changed_at": NOW - MINUTE},
        "read_at": NOW - MINUTE,
        "holds_for": 10 * MINUTE,
    })
}

fn holding(items: &[Value]) -> MergedSession {
    let mut row = session("Parser", &json!({"headline": "drafted"}));
    row.info
        .set_extension("sh.uniji/items", &json!({ "items": items }));
    row
}

/// The line under the row's title, at a phone's width and at 80, and the one
/// line a wide list gives the row.
fn said(row: MergedSession) -> [String; 3] {
    let mut shell = Shell::new();
    shell.read(loaded(vec![row]));
    [(40, 1), (80, 1), (106, 0)].map(|(width, below)| {
        let rows = frame(&shell, Size::new(width, 24));
        let title = rows
            .iter()
            .position(|line| line.contains("Parser"))
            .expect("the row");
        let line = rows[title + below].trim();
        line.trim_start_matches("›● Parser")
            .trim_start()
            .to_string()
    })
}

fn each(row: MergedSession, words: &str) {
    for line in said(row) {
        assert!(line.starts_with(words), "{line:?} does not start {words:?}");
    }
}

#[test]
fn a_row_writes_its_items_state_after_the_repository() {
    let failing = holding(&[item("failed", "failing", "blocked")]);
    each(failing, "uniji · failing · drafted");
}

#[test]
fn two_open_items_are_counted_and_the_most_urgent_speaks() {
    let two = holding(&[
        item("ready", "ready", "ready"),
        item("failed", "failing", "blocked"),
        item("merged", "merged", "done"),
    ]);
    each(two, "uniji · failing ×2 · drafted");
}

#[test]
fn an_item_out_of_date_writes_its_name_and_no_state() {
    let mut old = item("failed", "failing", "blocked");
    old["read_at"] = json!(NOW - 11 * MINUTE);
    each(holding(&[old]), "uniji · Proposal · drafted");
}

#[test]
fn a_current_item_speaks_before_an_out_of_date_one() {
    let mut old = item("conflict", "conflict", "blocked");
    old["read_at"] = json!(NOW - 11 * MINUTE);
    old["kind"] = json!("task");
    let both = holding(&[old, item("failed", "failing", "active")]);
    each(both, "uniji · failing · drafted");
}

#[test]
fn an_item_marked_in_an_unknown_word_writes_what_it_says() {
    let unknown = holding(&[item("siren", "paging", "paging")]);
    each(unknown, "uniji · paging · drafted");
}

#[test]
fn a_row_with_no_item_says_nothing_of_one() {
    each(
        session("Parser", &json!({"headline": "drafted"})),
        "uniji · drafted",
    );
    each(holding(&[]), "uniji · drafted");
}
