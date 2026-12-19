//! The floor: the smallest window the client draws in, which a phone terminal
//! held upright gives, and the sentence drawn under it.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::layout::Position;
use serde_json::json;
use uniji_tui::keymap::Action;
use uniji_tui::{Capabilities, FLOOR, Shell};

use crate::frames::{
    HEIGHT, TURN, asking, at_every_width_and_depth, composing, drawn, padded, permission, write,
};

/// The list's hints at the floor's 40 columns: the first that fit, in order.
const FLOOR_FOOTER: &str = " ^P palette  ^N new  ^F search";

#[test]
fn too_small_says_so() {
    let shell = Shell::new();
    at_every_width_and_depth(&shell, FLOOR.height - 1, true, |width, _, frame| {
        let rows = frame.rows();
        let said =
            format!("Window too small: uniji draws from 40 by 12, and this is {width} by 11.");
        assert_eq!(rows[0], padded(&said, width));
        assert!(
            rows[1..].iter().all(|row| row.trim().is_empty()),
            "{rows:?}"
        );
        assert!(!frame.has_colour());
    });

    let narrow = drawn(&shell, FLOOR.width - 1, HEIGHT, Capabilities::FLOOR);
    let said: Vec<String> = narrow
        .rows()
        .iter()
        .map(|row| row.trim().to_string())
        .filter(|row| !row.is_empty())
        .collect();
    assert_eq!(
        said.join(" "),
        "Window too small: uniji draws from 40 by 12, and this is 39 by 24."
    );

    let floor = drawn(&shell, FLOOR.width, FLOOR.height, Capabilities::FLOOR);
    assert!(!floor.text().contains("too small"), "{}", floor.text());
    assert_eq!(
        floor.rows().last().expect("a footer"),
        &padded(FLOOR_FOOTER, FLOOR.width),
        "at the floor the hints give way, from the last"
    );
}

#[test]
fn a_phone_window_draws_the_list_transcript_and_composer() {
    let mut shell = composing();
    let text = drawn(&shell, FLOOR.width, FLOOR.height, Capabilities::FLOOR).text();
    assert!(!text.contains("too small"), "{text}");
    assert!(text.contains(TURN[1].1), "the transcript: {text}");
    assert!(text.contains("› Write a prompt"), "the composer: {text}");

    shell.run(Action::Sessions);
    let rows = drawn(&shell, FLOOR.width, FLOOR.height, Capabilities::FLOOR).rows();
    assert!(
        rows.iter().any(|row| row.contains("Terminal client brief")),
        "the list alone, its row's title whole: {rows:?}"
    );
    assert!(
        !rows.iter().any(|row| row.contains(TURN[1].1)),
        "no transcript beside the list: {rows:?}"
    );
    assert_eq!(
        rows.last().expect("a footer"),
        &padded(FLOOR_FOOTER, FLOOR.width)
    );
}

#[test]
fn a_draft_taller_than_the_floor_keeps_its_cursor_line() {
    let mut shell = composing();
    for line in 1..=8 {
        write(&mut shell, &format!("line {line}"));
        shell.press(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::CONTROL));
    }
    write(&mut shell, "last");
    let frame = drawn(&shell, FLOOR.width, FLOOR.height, Capabilities::FLOOR);
    let rows: Vec<String> = frame
        .rows()
        .iter()
        .map(|row| row.trim_end().to_string())
        .collect();
    let footer = rows.len() - 1;
    assert_eq!(
        rows[footer - 6..footer],
        [
            format!(" {}", "─".repeat(usize::from(FLOOR.width) - 2)),
            "   line 5".to_string(),
            "   line 6".to_string(),
            "   line 7".to_string(),
            "   line 8".to_string(),
            "   last".to_string(),
        ],
        "the composer's rows less its rule hold the draft's last lines: {rows:?}"
    );
    assert_eq!(frame.cursor, Position::new(3 + 4, FLOOR.height - 2));
}

#[test]
fn a_tall_draft_leaves_a_docked_ask_its_option() {
    let mut shell = asking(&json!({
        "pendingPermissions": [permission("p-1", "Write src/main.rs")],
    }));
    for line in 1..=5 {
        write(&mut shell, &format!("line {line}"));
        shell.press(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::CONTROL));
    }
    let rows = drawn(&shell, FLOOR.width, FLOOR.height, Capabilities::FLOOR).rows();
    assert!(
        rows.iter()
            .any(|row| row.starts_with(" ? Write src/main.rs")),
        "the card's head: {rows:?}"
    );
    assert!(
        rows.iter().any(|row| row.trim_start().starts_with("Allow")),
        "the option chosen first: {rows:?}"
    );
}

#[test]
fn the_palette_at_the_floor_follows_its_selection() {
    let mut shell = Shell::new();
    shell.run(Action::Palette);
    for _ in 0..12 {
        shell.press(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
    }
    let rows = drawn(&shell, FLOOR.width, FLOOR.height, Capabilities::FLOOR).rows();
    assert!(
        rows.iter().any(|row| row.contains("│> ")),
        "the selected action is drawn: {rows:?}"
    );
    assert!(
        !rows.iter().any(|row| row.contains("│> Palette")),
        "the first action has scrolled away: {rows:?}"
    );
}
