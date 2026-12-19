//! What the client says when a backend refuses what it was asked, or a
//! setting could not be kept.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::layout::Size;
use ratatui::style::Color;
use serde_json::json;

use uniji_tui::keymap::Action;
use uniji_tui::{Capabilities, Shell};

use crate::frames::{a_session_open, at_every_width_and_depth, drawn, padded, toned};
use crate::support::{loaded, session};

const HEIGHT: u16 = 24;
const LIST: usize = 46;

fn a_list() -> Shell {
    let mut shell = Shell::new();
    shell.read(loaded(vec![session("Release plan", &json!({}))]));
    shell
}

#[test]
fn a_refused_row_action_is_said_under_the_header_until_the_next_key() {
    let mut shell = a_list();
    shell.acted("Not renamed", Ok(()));
    assert_eq!(shell.list_said(), None, "an action that went says nothing");

    shell.acted("Not archived", Err("the session is running".to_string()));
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        assert_eq!(
            frame.rows()[1],
            padded(" Not archived: the session is running", width)
        );
        assert_eq!(
            frame.buffer[(1, 1)].fg,
            toned(colour, (0xf8, 0x71, 0x71), 210, Color::Red),
            "said in the failure role"
        );
    });

    shell.press(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
    assert_eq!(shell.list_said(), None);
}

#[test]
fn a_pin_not_kept_with_no_composer_is_said_under_the_header() {
    let mut shell = a_list();
    shell.resize(Size::new(160, HEIGHT));
    shell.run(Action::PinSessions);
    assert_eq!(shell.take_pin(), Some(uniji_config::SessionList::Pinned));
    assert_eq!(shell.draft(), None, "nothing is open");

    shell.pin_kept(Err("read-only file system".to_string()));
    let rows = drawn(&shell, 160, HEIGHT, Capabilities::FLOOR).rows();
    assert_eq!(
        rows[1],
        padded(
            " The pin was not kept for the next run: read-only file system",
            160
        )
    );
}

#[test]
fn a_refusal_wraps_in_the_list_beside_a_session() {
    let mut shell = a_session_open();
    shell.resize(Size::new(160, HEIGHT));
    shell.run(Action::PinSessions);
    shell.acted(
        "Not archived",
        Err("the daemon holds no such session".to_string()),
    );
    let rows = drawn(&shell, 160, HEIGHT, Capabilities::FLOOR).rows();
    let beside: Vec<String> = rows[1..3]
        .iter()
        .map(|row| {
            row.chars()
                .take(LIST)
                .collect::<String>()
                .trim()
                .to_string()
        })
        .collect();
    assert_eq!(
        beside.join(" "),
        "Not archived: the daemon holds no such session"
    );
}

#[test]
fn a_pin_not_kept_on_an_empty_list_is_said_on_the_landing() {
    let mut shell = Shell::new();
    shell.read(loaded(Vec::new()));
    shell.resize(Size::new(160, HEIGHT));
    shell.run(Action::PinSessions);
    assert_eq!(shell.take_pin(), Some(uniji_config::SessionList::Pinned));
    shell.pin_kept(Err("read-only file system".to_string()));
    let rows = drawn(&shell, 160, HEIGHT, Capabilities::FLOOR).rows();
    let said = "The pin was not kept for the next run: read-only file system";
    assert!(rows.iter().any(|row| row.trim() == said), "{rows:#?}");
}

#[test]
fn a_read_mark_refused_is_said_over_the_draft() {
    let mut shell = a_session_open();
    let session = shell.open().expect("a session open").key.clone();
    shell.marked_read(&session, Ok(()));
    assert_eq!(shell.said(), None);
    shell.marked_read(&session, Err("link closed".to_string()));
    assert_eq!(
        shell.said().as_deref(),
        Some("Not marked read: link closed")
    );
    shell.marked_read(&session, Ok(()));
    assert_eq!(
        shell.said(),
        None,
        "a mark taken on the next read clears it"
    );
}
