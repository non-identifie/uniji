//! What the client says when a backend refuses what it was asked, or a
//! setting could not be kept.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::layout::Size;
use ratatui::style::Color;
use serde_json::json;

use uniji_client::merge::SessionKey;
use uniji_tui::keymap::Action;
use uniji_tui::{Capabilities, Request, Shell};

use crate::frames::{a_session_open, at_every_width_and_depth, drawn, padded, press, toned};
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
    let row = shell.selected().expect("a row").key.clone();
    shell.acted(&row, "Not renamed", Ok(()));
    assert_eq!(shell.list_said(), None, "an action that went says nothing");

    shell.acted(
        &row,
        "Not archived",
        Err("the session is running".to_string()),
    );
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
    let open = shell.open().expect("a session open").key.clone();
    shell.acted(
        &open,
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

/// Archives the open session from its transcript, and hands back its key.
fn asked_from_the_transcript(shell: &mut Shell) -> SessionKey {
    let open = shell.open().expect("a session open").key.clone();
    let mut reading = shell.reading().clone();
    reading.archivable.insert(open.clone());
    shell.read(reading);
    shell.run(Action::ArchiveSession);
    assert_eq!(shell.take_requests(), [Request::Archive(open.clone())]);
    open
}

fn rows_saying(shell: &Shell, width: u16, words: &str) -> usize {
    drawn(shell, width, HEIGHT, Capabilities::FLOOR)
        .rows()
        .iter()
        .filter(|row| row.contains(words))
        .count()
}

#[test]
fn a_row_action_refused_with_the_transcript_alone_is_said_over_the_draft() {
    for not_done in ["Not archived", "Not restored", "Not deleted"] {
        let mut shell = a_session_open();
        shell.resize(Size::new(80, HEIGHT));
        let open = asked_from_the_transcript(&mut shell);

        shell.acted(&open, not_done, Err("the session is running".to_string()));
        let words = format!("{not_done}: the session is running");
        assert_eq!(rows_saying(&shell, 80, &words), 1, "{not_done}");
        assert_eq!(shell.said(), Some(words));
        assert_eq!(shell.list_said(), None);
    }
}

#[test]
fn a_row_action_refused_is_said_once_at_120_columns() {
    for pinned in [true, false] {
        let mut shell = a_session_open();
        shell.resize(Size::new(120, HEIGHT));
        if pinned {
            shell.run(Action::PinSessions);
        }
        let open = asked_from_the_transcript(&mut shell);

        shell.acted(&open, "Not archived", Err("it is running".to_string()));
        let words = "Not archived: it is running";
        assert_eq!(rows_saying(&shell, 120, words), 1, "pinned: {pinned}");
        assert_eq!(shell.said().is_none(), pinned);
        assert_eq!(shell.list_said().is_some(), pinned);
    }
}

#[test]
fn a_row_action_refused_again_in_another_layout_is_said_once() {
    for pinned_first in [false, true] {
        let mut shell = a_session_open();
        shell.resize(Size::new(120, HEIGHT));
        if pinned_first {
            shell.run(Action::PinSessions);
        }
        let open = asked_from_the_transcript(&mut shell);
        shell.acted(&open, "Not archived", Err("it is running".to_string()));

        shell.run(Action::PinSessions);
        shell.acted(&open, "Not archived", Err("it is running".to_string()));
        if pinned_first {
            shell.run(Action::Sessions);
        }
        let words = "Not archived: it is running";
        assert_eq!(
            rows_saying(&shell, 120, words),
            1,
            "pinned first: {pinned_first}"
        );
    }
}

#[test]
fn a_row_action_refused_after_another_session_opened_is_left_off_its_draft() {
    let mut shell = a_session_open();
    shell.resize(Size::new(80, HEIGHT));
    let acted_on = asked_from_the_transcript(&mut shell);
    shell.run(Action::Sessions);
    press(&mut shell, KeyCode::Down);
    press(&mut shell, KeyCode::Enter);
    assert_ne!(shell.open().expect("a session open").key, acted_on);

    shell.acted(&acted_on, "Not archived", Err("it is running".to_string()));
    assert_eq!(shell.said(), None);
    shell.run(Action::Sessions);
    assert_eq!(rows_saying(&shell, 80, "Not archived: it is running"), 1);
}

#[test]
fn a_row_action_taken_clears_its_refusal_over_the_draft() {
    let mut shell = a_session_open();
    shell.resize(Size::new(80, HEIGHT));
    let open = asked_from_the_transcript(&mut shell);
    shell.acted(&open, "Not archived", Err("it is running".to_string()));

    shell.acted(&open, "Not restored", Ok(()));
    assert!(shell.said().is_some(), "another action says nothing of it");
    shell.acted(&open, "Not archived", Ok(()));
    assert_eq!(shell.said(), None);
}
