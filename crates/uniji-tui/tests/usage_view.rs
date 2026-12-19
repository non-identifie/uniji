//! The usage view drawn at every width and colour depth, its cards folded, unfolded and scrolled.

use crossterm::event::KeyCode;
use ratatui::style::Color;
use serde_json::json;

use uniji_protocol::account::Account;
use uniji_tui::keymap::Action;
use uniji_tui::{Capabilities, Shell};

use crate::frames::{
    Frame, TALL, at_every_width_and_depth, cut, drawn, ended, padded, press, sessions, toned,
};
use crate::support::{MINUTE, NOW, loaded};
use uniji_tui::sessions::Reading;

pub(crate) fn usage_accounts() -> Vec<Account> {
    let hour = 60 * MINUTE;
    let day = 24 * hour;
    serde_json::from_value(json!([
        {
            "accountId": "claude", "provider": "claude", "providerName": "Claude", "agents": ["claude"],
            "login": "someone@example.com", "plan": "Max", "observedAt": NOW - 2 * MINUTE,
            "report": {"status": "available", "windows": [
                {"id": "five_hour", "label": "Session", "shortLabel": null, "primary": true,
                 "usedPct": 48, "duration": 5 * hour, "resetsAt": NOW + 2 * hour + 49 * MINUTE,
                 "runsOutAt": null, "level": "normal"},
                {"id": "seven_day", "label": "Weekly", "shortLabel": "wk", "primary": true,
                 "usedPct": 78, "duration": 7 * day, "resetsAt": NOW + 2 * day,
                 "runsOutAt": null, "level": "warning"},
                {"id": "seven_day_opus", "label": "Weekly Opus", "shortLabel": null, "primary": false,
                 "usedPct": 12, "duration": 7 * day, "resetsAt": NOW + 2 * day,
                 "runsOutAt": null, "level": "normal"}
            ], "balances": [
                {"id": "extra_usage", "label": "Extra usage", "unit": "usd", "used": 3.2,
                 "remaining": 46.8, "limit": 50, "resetsAt": null, "level": "normal"}
            ]}
        },
        {
            "accountId": "codex", "provider": "codex", "providerName": "Codex", "agents": ["codex"],
            "login": null, "plan": "Plus", "observedAt": NOW - 47 * MINUTE,
            "report": {"status": "available", "windows": [
                {"id": "primary", "label": "Session", "shortLabel": null, "primary": true,
                 "usedPct": 100, "duration": 5 * hour, "resetsAt": NOW + 2 * hour + 49 * MINUTE,
                 "runsOutAt": null, "level": "critical"},
                {"id": "secondary", "label": "Weekly", "shortLabel": null, "primary": true,
                 "usedPct": 40, "duration": 7 * day, "resetsAt": NOW + 3 * day,
                 "runsOutAt": null, "level": "normal"}
            ], "balances": []}
        },
        {
            "accountId": "gemini", "provider": "gemini", "providerName": "Gemini", "agents": ["gemini"],
            "login": null, "plan": null, "observedAt": NOW,
            "report": {"status": "unavailable", "reason": "expired"}
        },
        {
            "accountId": "empty", "provider": "other", "providerName": "Other", "agents": ["other"],
            "login": null, "plan": null, "observedAt": NOW,
            "report": {"status": "available", "windows": [], "balances": []}
        }
    ]))
    .expect("accounts decode")
}

/// The view's inner rows at `width`: the whole body under 88 columns, else 76 cells centred.
fn usage_rows(frame: &Frame, width: u16) -> (Vec<String>, u16) {
    let (left, wide) = if width < 88 {
        (0, width)
    } else {
        ((width - 76) / 2, 76)
    };
    let rows = frame.rows()[1..usize::from(TALL) - 2]
        .iter()
        .map(|row| cut(row, left + 1, wide - 2))
        .collect();
    (rows, wide - 2)
}

#[test]
fn the_usage_view() {
    let mut shell = Shell::new();
    shell.read(Reading {
        accounts: Some(usage_accounts()),
        ..loaded(sessions())
    });
    shell.run(Action::Usage);
    let attention = |colour| toned(colour, (0xfb, 0xbf, 0x24), 214, Color::Yellow);

    at_every_width_and_depth(&shell, TALL, false, |width, colour, frame| {
        let (rows, inner) = usage_rows(frame, width);
        let blank = padded("", inner);
        let expected = [
            ended("› Claude · Max", "2m ago", inner),
            ended("   Session", "48% · 13m over", inner),
            ended("   Weekly  near limit", "78% · 11h over", inner),
            ended("   Weekly Opus", "12% · 4d spare", inner),
            padded("   1 more", inner),
            blank.clone(),
            ended("  Codex · Plus", "stale · 47m", inner),
            ended("   Session full", "resets in 2h 49m", inner),
            padded("   1 more", inner),
            blank.clone(),
            ended("  Gemini", "now", inner),
            padded("   Login expired", inner),
            padded(
                "   Sign in to Gemini again on the server's machine to read this plan.",
                inner,
            ),
            blank,
        ];
        let words: Vec<&String> = rows
            .iter()
            .enumerate()
            .filter(|(at, _)| ![2, 4, 6, 11].contains(at))
            .map(|(_, row)| row)
            .take(expected.len())
            .collect();
        assert_eq!(
            words,
            expected.iter().collect::<Vec<_>>(),
            "{width} columns"
        );

        for (at, reset) in [
            (2, "resets in 2h 49m"),
            (4, "resets in 2d"),
            (6, "resets in 2d"),
        ] {
            let bar = &rows[at];
            assert!(bar.starts_with("   █"), "{width}: {bar}");
            assert!(bar.ends_with(&format!("░  {reset} ")), "{width}: {bar}");
            assert_eq!(bar.matches('│').count(), 1, "one pace tick: {bar}");
        }
        let wait = rows[11].trim_end();
        assert!(
            wait.starts_with("   ━") && wait.ends_with('─') && !wait.contains('█'),
            "a full window draws its wait: {wait}"
        );

        let text = frame.text();
        assert!(
            !text.contains("someone@example.com"),
            "the login is not drawn"
        );
        assert!(!text.contains("Other"), "an empty report is not drawn");
        assert_eq!(
            frame.rows().last().expect("a footer"),
            &padded(" up/down move  enter more  esc close", width)
        );
        let left = if width < 88 { 0 } else { (width - 76) / 2 };
        let level = left + 1 + u16::try_from("   Weekly  ".len()).expect("fits");
        assert_eq!(frame.buffer[(level, 4)].fg, attention(colour), "{colour:?}");
        let stale = left + inner - u16::try_from("stale · 47m".chars().count()).expect("fits");
        assert_eq!(
            frame.buffer[(stale, 10)].fg,
            attention(colour),
            "{colour:?}"
        );
    });

    let enter = |shell: &mut Shell| press(shell, KeyCode::Enter);
    enter(&mut shell);
    let unfolded = drawn(&shell, 120, TALL, Capabilities::FLOOR);
    let (rows, inner) = usage_rows(&unfolded, 120);
    assert_eq!(rows[7], padded("   1 more", inner));
    assert_eq!(rows[8], ended("   Extra usage", "$3.20 of $50.00", inner));

    press(&mut shell, KeyCode::Down);
    enter(&mut shell);
    let both = drawn(&shell, 120, TALL, Capabilities::FLOOR);
    let (rows, inner) = usage_rows(&both, 120);
    assert_eq!(rows[10], ended("› Codex · Plus", "stale · 47m", inner));
    assert_eq!(rows[14], ended("   Weekly", "40% · 1d spare", inner));

    press(&mut shell, KeyCode::Esc);
    assert!(!shell.showing_usage());
}

#[test]
fn a_card_taller_than_the_view_scrolls_within_it() {
    let windows: Vec<_> = (1..=7)
        .map(|at| {
            json!({"id": format!("w{at}"), "label": format!("Window {at}"), "shortLabel": null,
                   "primary": true, "usedPct": at * 10, "duration": null, "resetsAt": null,
                   "runsOutAt": null, "level": "normal"})
        })
        .collect();
    let account: Account = serde_json::from_value(json!({
        "accountId": "wide", "provider": "example", "providerName": "Example", "agents": ["example"], "login": null,
        "plan": null, "observedAt": NOW,
        "report": {"status": "available", "windows": windows, "balances": []},
    }))
    .expect("an account decodes");
    let mut shell = Shell::new();
    shell.read(Reading {
        accounts: Some(vec![account]),
        ..loaded(Vec::new())
    });
    shell.run(Action::Usage);
    let rows = |shell: &Shell| drawn(shell, 60, 16, Capabilities::FLOOR).rows();

    let top = rows(&shell);
    assert!(top[1].contains("› Example"), "{top:?}");
    assert!(!top.iter().any(|row| row.contains("Window 7 ")), "{top:?}");
    for _ in 0..3 {
        press(&mut shell, KeyCode::Down);
    }
    let bottom = rows(&shell);
    assert!(
        bottom[16 - 4].contains("Window 7 "),
        "the last window comes into view, in the server's order: {bottom:?}"
    );
    assert!(!bottom[1].contains("Example"), "{bottom:?}");
    for _ in 0..2 {
        press(&mut shell, KeyCode::Up);
    }
    assert_eq!(rows(&shell), top, "back to its header");
}
