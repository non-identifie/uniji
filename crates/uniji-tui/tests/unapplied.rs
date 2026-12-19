//! A configuration the local daemon has not applied, said where the list is drawn.

use ratatui::style::Color;
use serde_json::json;

use uniji_tui::sessions::Reading;
use uniji_tui::{Capabilities, Shell};

use crate::frames::{HEIGHT, at_every_width_and_depth, drawn, padded, toned};
use crate::support::{loaded, session};

const SAID: &str = " local: agents differ from the configuration, restart the daemon to apply it";

#[test]
fn a_configuration_the_daemon_has_not_applied_is_said() {
    let mut shell = Shell::new();
    let applied = loaded(vec![session("Golden files", &json!({}))]);
    shell.read(applied.clone());
    let frame = drawn(&shell, 80, HEIGHT, Capabilities::FLOOR);
    assert!(!frame.text().contains("configuration"), "{}", frame.text());

    shell.read(Reading {
        unapplied: true,
        ..applied
    });
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let said = frame.rows()[1].chars().take(80).collect::<String>();
        assert_eq!(said, padded(SAID, 80), "{width} columns");
        assert_eq!(
            frame.buffer[(1, 1)].fg,
            toned(colour, (0xfb, 0xbf, 0x24), 214, Color::Yellow)
        );
    });

    shell.read(Reading {
        unapplied: true,
        ..loaded(Vec::new())
    });
    let frame = drawn(&shell, 80, HEIGHT, Capabilities::FLOOR);
    assert!(frame.text().contains("No sessions"), "{}", frame.text());
    assert!(frame.text().contains(SAID.trim()), "{}", frame.text());
}
