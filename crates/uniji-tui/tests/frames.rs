//! Frames as text: a shell drawn into a buffer of cells, at three widths, at
//! each colour depth and with `NO_COLOR`.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::{Buffer, Cell, CellDiffOption};
use ratatui::layout::{Position, Size};
use ratatui::style::{Color, Modifier};
use std::collections::BTreeSet;
use std::sync::Arc;

use serde_json::{Value, json};

use uniji_client::asks::Asks;
use uniji_client::merge::{ListState, MergedSession, Opened};
use uniji_client::transcript::Transcript;
use uniji_protocol::account::Account;
use uniji_protocol::entry::TranscriptEntry;
use uniji_protocol::initialize::AdvertisedAgent;
use uniji_protocol::session_options::{
    self, SessionConfigOption, SessionConfigOptionCategory, SessionConfigSelectGroup,
    SessionConfigSelectOption,
};
use uniji_tui::keymap::{Action, Chord, KEYMAP};
use uniji_tui::new_session::Backend;
use uniji_tui::sessions::{Down, Reading};
use uniji_tui::transcript::Level;
use uniji_tui::{Capabilities, Colour, FLOOR, Ground, LOCAL, Marks, Pane, Request, Shell};

use crate::support::{MINUTE, NOW, loaded, session};

const WIDTHS: [u16; 3] = [80, 120, 160];
const HEIGHT: u16 = 24;
/// Tall enough for every section of [`sessions`] at once.
const TALL: u16 = 32;
/// The list's width where a transcript fits beside it, and the first width that fits both.
const LIST: u16 = 46;
const BESIDE: u16 = 107;
const FOOTER: &str = " ^P palette  ^N new  ^F search  ^A archive  ^L pin  ^C quit";
/// The footer while the transcript is at the front, which hints its own action
/// and leaves out the list's.
const TRANSCRIPT_FOOTER: &str = " ^P palette  ^N new  ^L pin  ^O level  ^G editor  ^C quit";
/// What leads the footer inside a session when no other session waits.
const NOBODY_WAITS: &str = "← sessions";
/// The transcript's hints after [`TRANSCRIPT_FOOTER`], each drawn where it fits whole.
const READING_HINTS: [&str; 5] = [
    "  ^S find",
    "  ^Y copy",
    "  ^E pager",
    "  ^U above",
    "  ^D below",
];
/// The composer's rows with nothing drafted: its rule, and the line a draft is
/// written on.
const COMPOSER_AT_REST: usize = 2;
const AT_REST: &str = " › Write a prompt";
const COLOURS: [Colour; 4] = [
    Colour::TrueColor,
    Colour::Indexed256,
    Colour::Ansi16,
    Colour::Off,
];

struct Frame {
    buffer: Buffer,
    cursor: Position,
}

impl Frame {
    fn rows(&self) -> Vec<String> {
        self.buffer
            .content()
            .chunks(usize::from(self.buffer.area.width))
            .map(|cells| cells.iter().map(Cell::symbol).collect())
            .collect()
    }

    fn text(&self) -> String {
        self.rows().join("\n")
    }

    fn has_colour(&self) -> bool {
        self.buffer
            .content()
            .iter()
            .any(|cell| cell.fg != Color::Reset || cell.bg != Color::Reset)
    }
}

fn drawn(shell: &Shell, width: u16, height: u16, capabilities: Capabilities) -> Frame {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).expect("a terminal");
    terminal
        .draw(|frame| shell.draw(frame, capabilities))
        .expect("draws");
    Frame {
        buffer: terminal.backend().buffer().clone(),
        cursor: terminal.get_cursor_position().expect("a cursor"),
    }
}

/// `draw` at each width and colour depth. The words are the same at every
/// depth, and `NO_COLOR` leaves no cell a colour.
fn at_every_width_and_depth(
    shell: &Shell,
    height: u16,
    kitty_keyboard: bool,
    check: impl Fn(u16, Colour, &Frame),
) {
    let answered = Capabilities {
        kitty_keyboard,
        ..Capabilities::FLOOR
    };
    at_every_width_and_depth_of(shell, height, answered, check);
}

/// [`at_every_width_and_depth`] on a terminal that answered as `answered`
/// does, but for its colour, on a dark background.
fn at_every_width_and_depth_of(
    shell: &Shell,
    height: u16,
    answered: Capabilities,
    check: impl Fn(u16, Colour, &Frame),
) {
    for width in WIDTHS {
        let mut words = None;
        for colour in COLOURS {
            let capabilities = Capabilities {
                colour,
                background: Some(Ground::Dark),
                ..answered
            };
            let frame = drawn(shell, width, height, capabilities);
            let text = frame.text();
            assert_eq!(
                words.get_or_insert_with(|| text.clone()),
                &text,
                "{width} columns, {colour:?}"
            );
            if colour == Colour::Off {
                assert!(!frame.has_colour(), "{width} columns: {text}");
            }
            check(width, colour, &frame);
        }
    }
}

/// The footer while the transcript is at the front, in a window `width` wide.
fn transcript_footer(width: u16) -> String {
    transcript_footer_led(NOBODY_WAITS, &[], width)
}

/// [`transcript_footer`] with `offered` hinted ahead of the reading hints.
fn transcript_footer_hinting(offered: &[&str], width: u16) -> String {
    transcript_footer_led(NOBODY_WAITS, offered, width)
}

/// [`transcript_footer_hinting`] led by who waits, as `lead` says it.
fn transcript_footer_led(lead: &str, offered: &[&str], width: u16) -> String {
    let room = usize::from(width) - 1;
    let mut footer = format!(" {lead}");
    let next = (lead != NOBODY_WAITS).then_some("^T next waiting");
    let own = TRANSCRIPT_FOOTER
        .trim_start()
        .split("  ")
        .flat_map(|hint| [Some(hint), next.filter(|_| hint == "^L pin")])
        .flatten()
        .map(|hint| format!("  {hint}"));
    let rest = offered
        .iter()
        .chain(&READING_HINTS)
        .map(ToString::to_string);
    for hint in own.chain(rest) {
        if footer.chars().count() + hint.chars().count() > room {
            break;
        }
        footer.push_str(&hint);
    }
    padded(&footer, width)
}

fn padded(text: &str, width: u16) -> String {
    format!("{text:<width$}", width = usize::from(width))
}

#[test]
fn too_small_says_so() {
    let shell = Shell::new();
    at_every_width_and_depth(&shell, FLOOR.height - 1, true, |width, _, frame| {
        let rows = frame.rows();
        let said =
            format!("Window too small: uniji draws from 60 by 16, and this is {width} by 15.");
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
        "Window too small: uniji draws from 60 by 16, and this is 59 by 24."
    );

    let floor = drawn(&shell, FLOOR.width, FLOOR.height, Capabilities::FLOOR);
    assert!(!floor.text().contains("too small"), "{}", floor.text());
    assert_eq!(
        floor.rows().last().expect("a footer"),
        &padded(FOOTER, FLOOR.width)
    );
}

#[test]
fn the_palette_lists_every_action() {
    let mut shell = Shell::new();
    shell.run(Action::Palette);
    let boxed = |left: &str, right: &str| {
        let gap = 58 - left.chars().count() - right.chars().count();
        format!("│{left}{}{right}│", " ".repeat(gap))
    };

    assert!(
        !shell.offered().contains(&Action::RenameSession),
        "with no row selected, a row's actions are not offered"
    );

    at_every_width_and_depth(&shell, HEIGHT, true, |width, _, frame| {
        let rows = frame.rows();
        for action in shell.offered() {
            let name = action.name();
            let listed = rows
                .iter()
                .filter(|row| {
                    row.contains(&format!("│> {name} ")) || row.contains(&format!("│  {name} "))
                })
                .count();
            assert_eq!(listed, 1, "{action:?}: {rows:?}");
        }
        let margin = usize::from((width - 60) / 2);
        let expected = [
            format!("┌ Palette {}┐", "─".repeat(49)),
            boxed("", ""),
            boxed("> Palette", "^P "),
            boxed("  New session", "^N "),
            boxed("  Search sessions", "^F "),
            boxed("  Archived sessions", "^A "),
            boxed("  Open session list", ""),
            boxed("  Pin session list", "^L "),
            boxed("  Transcript level", "^O "),
            boxed("  Edit draft in $EDITOR", "^G "),
            boxed("  Search transcript", "^S "),
            boxed("  Block above", "^U "),
            boxed("  Block below", "^D "),
            boxed("  Copy block", "^Y "),
            boxed("  Transcript in $PAGER", "^E "),
            boxed("  Mouse capture", ""),
            boxed("  Terminal report", "^. "),
            boxed("  Quit", "^C "),
            format!("└{}┘", "─".repeat(58)),
        ];
        for (offset, line) in expected.iter().enumerate() {
            let over: String = rows[1 + offset].chars().skip(margin).take(60).collect();
            assert_eq!(&over, line);
        }
        assert_eq!(
            frame.cursor,
            Position::new((width - 60) / 2 + 2, 2),
            "the cursor sits where the next typed letter lands"
        );
        assert_eq!(
            rows.last().expect("a footer"),
            &padded(" up/down move  enter run  esc close", width)
        );
    });

    at_every_width_and_depth(&shell, HEIGHT, false, |_, _, frame| {
        let rows = frame.rows();
        assert!(
            rows[17].contains(&boxed("  Terminal report", "")),
            "{rows:?}"
        );
        assert!(rows[18].contains(&boxed("  Quit", "^C ")), "{rows:?}");
    });
}

#[test]
fn the_footer_hints_leave_out_chords_the_terminal_cannot_send() {
    let shell = Shell::new();
    at_every_width_and_depth(&shell, HEIGHT, true, |width, _, frame| {
        assert_eq!(
            frame.rows().last().expect("a footer"),
            &padded(
                " ^P palette  ^N new  ^F search  ^A archive  ^L pin  ^. terminal  ^C quit",
                width
            )
        );
    });

    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let footer = frame.rows().pop().expect("a footer");
        assert_eq!(footer, padded(FOOTER, width));
        for binding in KEYMAP {
            let hinted =
                binding.action.pane() != Some(Pane::Transcript) && shell.offers(binding.action);
            assert_eq!(
                footer.contains(&binding.chord.label()),
                binding.chord.legacy() && hinted,
                "{binding:?}"
            );
        }
        let chord = match colour {
            Colour::TrueColor => Color::Rgb(0x60, 0xa5, 0xfa),
            Colour::Indexed256 => Color::Indexed(75),
            Colour::Ansi16 => Color::Blue,
            _ => Color::Reset,
        };
        assert_eq!(frame.buffer[(1, HEIGHT - 1)].fg, chord, "{colour:?}");
    });
    assert!(
        KEYMAP.iter().any(|binding| !binding.chord.legacy()),
        "no row of the keymap needs the kitty keyboard protocol, so nothing was left out"
    );
}

fn press(shell: &mut Shell, code: KeyCode) {
    shell.press(KeyEvent::new(code, KeyModifiers::NONE));
}

/// A row's first line: `left`, then `right` one cell short of `width`.
fn ended(left: &str, right: &str, width: u16) -> String {
    let gap = usize::from(width) - left.chars().count() - right.chars().count() - 1;
    format!("{left}{}{right} ", " ".repeat(gap))
}

fn cut(row: &str, from: u16, cells: u16) -> String {
    row.chars()
        .skip(usize::from(from))
        .take(usize::from(cells))
        .collect()
}

fn toned(colour: Colour, true_colour: (u8, u8, u8), indexed: u8, ansi: Color) -> Color {
    match colour {
        Colour::TrueColor => Color::Rgb(true_colour.0, true_colour.1, true_colour.2),
        Colour::Indexed256 => Color::Indexed(indexed),
        Colour::Ansi16 => ansi,
        _ => Color::Reset,
    }
}

/// One session for each section, and one archived.
fn sessions() -> Vec<MergedSession> {
    let ago = |minutes: u64| NOW - minutes * MINUTE;
    vec![
        session(
            "Site screenshots",
            &json!({"state": "_sh.uniji/asleep", "updatedAt": ago(24 * 60)}),
        ),
        session(
            "Release notes",
            &json!({
                "updatedAt": ago(3 * 60),
                "lastError": "the adapter refused the credential",
                "headline": "changelog entry drafted",
            }),
        ),
        session(
            "Why the gate waits",
            &json!({
                "updatedAt": ago(38),
                "unreadSince": ago(38),
                "headline": "The gate waits because a cold build doubles both of them",
            }),
        ),
        session(
            "Terminal client brief",
            &json!({
                "state": "running",
                "updatedAt": NOW - 10_000,
                "headline": "reading docs/behavior/composer.md",
            }),
        ),
        session(
            "Fix flaky reattach test",
            &json!({
                "state": "requires_action",
                "updatedAt": ago(2),
                "headline": "allow cargo nextest run",
            }),
        ),
        session(
            "Pinned plan",
            &json!({"mark": "pinned", "updatedAt": ago(5)}),
        ),
        session(
            "Parked idea",
            &json!({"mark": "parked", "updatedAt": ago(15 * 24 * 60)}),
        ),
        session(
            "Old spike",
            &json!({"state": "_sh.uniji/asleep", "archivedAt": ago(2 * 24 * 60)}),
        ),
    ]
}

/// [`sessions`] as the list draws it `width` cells wide, the row at `selected` marked.
/// A list `width` wide drawing a row on one line.
const ONE_LINE: u16 = 100;
/// The cells a one-line row gives its marker, lamp and title.
const TITLE_COLUMN: usize = 34;

/// A row of the list: its title line and its words, or one line holding both
/// from [`ONE_LINE`].
fn row(lead: &str, words: &str, age: &str, width: u16) -> Vec<String> {
    if width >= ONE_LINE {
        let pad = TITLE_COLUMN - lead.chars().count();
        let room = usize::from(width) - age.chars().count() - 2 - TITLE_COLUMN;
        let words = if words.chars().count() > room {
            format!(
                "{}…",
                words.chars().take(room - 1).collect::<String>().trim_end()
            )
        } else {
            words.to_string()
        };
        vec![ended(
            &format!("{lead}{}{words}", " ".repeat(pad)),
            age,
            width,
        )]
    } else {
        vec![ended(lead, age, width), format!("   {words}")]
    }
}

fn listed(width: u16, selected: usize) -> Vec<String> {
    let unread = if width == LIST {
        "uniji · The gate waits because a cold bui…"
    } else {
        "uniji · The gate waits because a cold build doubles both of them"
    };
    let rows = [
        ("● Pinned plan", "uniji · idle", "5m"),
        (
            "● Fix flaky reattach test",
            "uniji · allow cargo nextest run",
            "2m",
        ),
        (
            "● Terminal client brief",
            "uniji · reading docs/behavior/composer.md",
            "now",
        ),
        ("● Why the gate waits", unread, "38m"),
        (
            "● Release notes",
            "uniji · failed · changelog entry drafted",
            "3h",
        ),
        ("○ Site screenshots", "uniji · asleep", "1d"),
        ("● Parked idea", "uniji · idle", "2w"),
    ];
    let drawn = |at: usize| {
        let (left, words, age) = rows[at];
        let marker = if at == selected { '›' } else { ' ' };
        row(&format!("{marker}{left}"), words, age, width)
    };
    let mut lines = vec![ended(" uniji", "1 needs you", width), String::new()];
    for (header, at) in [
        (" Pinned 1", vec![0]),
        (" Needs you 1", vec![1]),
        (" Working 1", vec![2]),
        (" Unread 1", vec![3]),
        (" Idle 2", vec![4, 5]),
        (" Parked 1", vec![6]),
    ] {
        lines.push(header.to_string());
        for at in at {
            lines.extend(drawn(at));
        }
        lines.push(String::new());
    }
    lines.pop();
    lines
}

/// The rows of the body hold `listed` in the list's columns and nothing under it.
fn assert_lists(rows: &[String], listed: &[String], columns: u16) {
    let body = &rows[..rows.len() - 1];
    for (at, row) in body.iter().enumerate() {
        let expected = listed.get(at).map_or("", String::as_str);
        assert_eq!(cut(row, 0, columns), padded(expected, columns), "row {at}");
    }
}

#[test]
fn the_list_alone_takes_the_window() {
    let mut shell = Shell::new();
    shell.read(loaded(sessions()));

    at_every_width_and_depth(&shell, TALL, false, |width, colour, frame| {
        let rows = frame.rows();
        assert_lists(&rows, &listed(width, 0), width);
        assert_eq!(rows.last().expect("a footer"), &padded(FOOTER, width));

        let lamp = |row: u16| frame.buffer[(1, row)].fg;
        let attention = toned(colour, (0xfb, 0xbf, 0x24), 214, Color::Yellow);
        let ghost = toned(colour, (0x5e, 0x5e, 0x5e), 59, Color::DarkGray);
        let one_line = width >= ONE_LINE;
        let [needs_you, working, unread, released, asleep] = if one_line {
            [6, 9, 12, 15, 16]
        } else {
            [7, 11, 15, 19, 21]
        };
        assert_eq!(
            frame.buffer[(2, needs_you - 1)].fg,
            attention,
            "the header of Needs you"
        );
        assert_eq!(lamp(needs_you), attention);
        assert_eq!(
            lamp(working),
            toned(colour, (0x22, 0xd3, 0xee), 45, Color::Cyan)
        );
        assert_eq!(
            lamp(unread),
            toned(colour, (0x25, 0x63, 0xeb), 27, Color::Blue)
        );
        assert_eq!(lamp(released), ghost);
        assert_eq!(lamp(asleep), ghost);
        let failed = if one_line {
            (42, released)
        } else {
            (11, released + 1)
        };
        assert_eq!(
            frame.buffer[failed].fg,
            toned(colour, (0xf8, 0x71, 0x71), 210, Color::Red),
            "failed"
        );
        assert_eq!(
            frame.buffer[(0, 3)].fg,
            toned(colour, (0x60, 0xa5, 0xfa), 75, Color::Blue),
            "the selection's marker"
        );
        assert!(frame.buffer[(3, 3)].modifier.contains(Modifier::BOLD));
        assert!(!frame.buffer[(3, 7)].modifier.contains(Modifier::BOLD));
    });

    for width in [ONE_LINE - 1, ONE_LINE] {
        let rows = drawn(&shell, width, TALL, Capabilities::FLOOR).rows();
        assert_lists(&rows, &listed(width, 0), width);
    }
    assert_eq!(
        listed(ONE_LINE, 0).len() + 7,
        listed(ONE_LINE - 1, 0).len(),
        "one line a row from {ONE_LINE} cells"
    );

    shell.run(Action::PinSessions);
    let rows = drawn(&shell, 160, TALL, Capabilities::FLOOR).rows();
    assert_lists(&rows, &listed(160, 0), 160);
}

/// A session opened from [`sessions`], with the transcript at the front.
fn a_session_open() -> Shell {
    let mut shell = Shell::new();
    shell.read(loaded(sessions()));
    press(&mut shell, KeyCode::Down);
    press(&mut shell, KeyCode::Enter);
    assert_eq!(shell.front(), Pane::Transcript);
    shell
}

const OPEN_TITLE: &str = " Fix flaky reattach test";
/// Who waits beside [`OPEN_TITLE`]: the session it is, which waits, is not counted.
const OTHERS_WAIT: &str = "← 1 unread";

/// The rows of a session that is loading, `pane` wide, from its title down.
fn loading(pane: u16, rows: usize) -> Vec<String> {
    let rule = format!(" {}", "─".repeat(usize::from(pane) - 2));
    (0..rows)
        .map(|at| match rows - at {
            _ if at == 2 => " Loading the transcript…".to_string(),
            2 => rule.clone(),
            1 => AT_REST.to_string(),
            _ => String::new(),
        })
        .collect()
}

#[test]
fn a_session_takes_the_window() {
    let shell = a_session_open();

    at_every_width_and_depth(&shell, TALL, false, |width, _, frame| {
        let rows = frame.rows();
        let body = &rows[..rows.len() - 1];
        let said = loading(width, body.len());
        for (at, row) in body.iter().enumerate().skip(1) {
            assert_eq!(row, &padded(&said[at], width), "row {at}");
        }
        assert_eq!(
            rows[0],
            padded(OPEN_TITLE, width),
            "the footer says who waits"
        );
        assert!(frame.buffer[(1, 0)].modifier.contains(Modifier::BOLD));
        assert_eq!(
            rows.last().expect("a footer"),
            &transcript_footer_led(OTHERS_WAIT, &[], width),
            "the transcript is at the front"
        );
    });
}

#[test]
fn the_list_opens_as_a_drawer_where_it_fits() {
    let mut shell = a_session_open();
    shell.run(Action::Sessions);
    assert_eq!(shell.front(), Pane::List);

    at_every_width_and_depth(&shell, TALL, false, |width, colour, frame| {
        let rows = frame.rows();
        if width < BESIDE {
            assert_lists(&rows, &listed(width, 1), width);
            return;
        }
        assert_lists(&rows, &listed(LIST, 1), LIST);
        let pane = width - LIST - 1;
        let said = loading(pane, rows.len() - 1);
        for (at, row) in rows[..rows.len() - 1].iter().enumerate() {
            assert_eq!(cut(row, LIST, 1), "│", "row {at}");
            let expected = if at == 0 { OPEN_TITLE } else { &said[at] };
            assert_eq!(cut(row, LIST + 1, pane), padded(expected, pane), "row {at}");
        }
        let ghost = toned(colour, (0x5e, 0x5e, 0x5e), 59, Color::DarkGray);
        let title = &frame.buffer[(LIST + 2, 0)];
        assert_eq!(title.fg, ghost, "the session is dimmed behind the drawer");
        assert!(!title.modifier.contains(Modifier::BOLD));
    });

    for (width, drawer) in [(BESIDE - 1, false), (BESIDE, true)] {
        let rows = drawn(&shell, width, TALL, Capabilities::FLOOR).rows();
        assert_eq!(cut(&rows[0], LIST, 1) == "│", drawer, "{width} columns");
    }
}

#[test]
fn left_on_an_empty_draft_opens_the_list_and_right_or_enter_goes_back() {
    let mut shell = a_session_open();
    press(&mut shell, KeyCode::Left);
    assert_eq!(shell.front(), Pane::List);
    press(&mut shell, KeyCode::Right);
    assert_eq!(shell.front(), Pane::Transcript);

    press(&mut shell, KeyCode::Left);
    press(&mut shell, KeyCode::Enter);
    assert_eq!(shell.front(), Pane::Transcript);
    assert_eq!(
        shell.open().map(|row| row.info.title.as_str()),
        Some(OPEN_TITLE.trim()),
        "Enter on the open session's row goes back to it"
    );

    let mut nothing_open = Shell::new();
    nothing_open.read(loaded(sessions()));
    press(&mut nothing_open, KeyCode::Right);
    assert_eq!(nothing_open.front(), Pane::List, "nothing to go back to");
}

#[test]
fn left_in_a_draft_that_holds_text_moves_the_cursor() {
    let mut shell = a_session_open();
    write(&mut shell, "ab");
    press(&mut shell, KeyCode::Left);
    assert_eq!(shell.front(), Pane::Transcript);
    write(&mut shell, "c");
    let frame = drawn(&shell, 80, TALL, Capabilities::FLOOR);
    assert_eq!(composer_rows(&frame, 1), [" › acb".to_string()]);
}

#[test]
fn a_pinned_list_stays_beside_the_session() {
    let mut shell = a_session_open();
    shell.resize(Size::new(160, TALL));
    shell.run(Action::PinSessions);
    assert!(shell.pinned());
    assert_eq!(
        shell.front(),
        Pane::Transcript,
        "the composer keeps the keyboard"
    );
    assert_eq!(shell.take_pin(), Some(uniji_config::SessionList::Pinned));
    assert_eq!(shell.take_pin(), None, "kept once");

    at_every_width_and_depth(&shell, TALL, false, |width, colour, frame| {
        let rows = frame.rows();
        if width < BESIDE {
            assert_eq!(rows[0], padded(OPEN_TITLE, width));
            return;
        }
        assert_lists(&rows, &listed(LIST, 1), LIST);
        let pane = width - LIST - 1;
        assert_eq!(cut(&rows[0], LIST + 1, pane), padded(OPEN_TITLE, pane));
        let title = &frame.buffer[(LIST + 2, 0)];
        assert!(title.modifier.contains(Modifier::BOLD), "not dimmed");
        let ghost = toned(colour, (0x5e, 0x5e, 0x5e), 59, Color::DarkGray);
        if ghost != Color::Reset {
            assert_ne!(title.fg, ghost, "not dimmed");
        }
        assert_eq!(
            rows.last().expect("a footer"),
            &transcript_footer_led(OTHERS_WAIT, &[], width),
            "the transcript is at the front"
        );
    });

    shell.run(Action::PinSessions);
    assert!(!shell.pinned());
    assert_eq!(shell.take_pin(), Some(uniji_config::SessionList::Drawer));
    let rows = drawn(&shell, 160, TALL, Capabilities::FLOOR).rows();
    assert_eq!(rows[0], padded(OPEN_TITLE, 160));

    let mut narrow = a_session_open();
    narrow.resize(Size::new(80, TALL));
    narrow.run(Action::PinSessions);
    assert_eq!(
        narrow.front(),
        Pane::List,
        "under 107 columns it opens the list"
    );
    assert!(!narrow.pinned());
    assert_eq!(narrow.take_pin(), None);
}

#[test]
fn the_search_narrows_what_is_drawn() {
    let mut shell = Shell::new();
    shell.read(loaded(sessions()));
    shell.run(Action::Search);
    for typed in "Gate".chars() {
        press(&mut shell, KeyCode::Char(typed));
    }

    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        let columns = width;
        let listed = listed(columns, 3);
        let header = listed
            .iter()
            .position(|line| line == " Unread 1")
            .expect("an unread section");
        let rows = if columns >= ONE_LINE { 1 } else { 2 };
        let mut narrowed = vec![
            ended(" uniji", "1 needs you", columns),
            " Search: Gate".to_string(),
            String::new(),
        ];
        narrowed.extend_from_slice(&listed[header..=header + rows]);
        assert_lists(&frame.rows(), &narrowed, columns);
        assert_eq!(
            frame.cursor,
            Position::new(13, 1),
            "the cursor sits where the next typed letter lands"
        );
        assert_eq!(
            frame.rows().last().expect("a footer"),
            &padded(" up/down move  enter open  esc clear", width)
        );
    });

    for typed in "zzz".chars() {
        press(&mut shell, KeyCode::Char(typed));
    }
    let rows = drawn(&shell, 80, HEIGHT, Capabilities::FLOOR).rows();
    assert_eq!(rows[1], padded(" Search: Gatezzz", 80));
    assert_eq!(rows[3], padded(" No session matches", 80));

    press(&mut shell, KeyCode::Esc);
    let rows = drawn(&shell, 80, TALL, Capabilities::FLOOR).rows();
    assert_lists(&rows, &listed(80, 0), 80);
}

#[test]
fn the_rename_field() {
    let mut shell = Shell::new();
    shell.read(loaded(sessions()));
    shell.run(Action::RenameSession);
    for typed in " v2".chars() {
        press(&mut shell, KeyCode::Char(typed));
    }

    at_every_width_and_depth(&shell, TALL + 1, false, |width, _, frame| {
        let columns = width;
        let mut expected = listed(columns, 0);
        expected.insert(1, " Rename: Pinned plan v2".to_string());
        assert_lists(&frame.rows(), &expected, columns);
        assert_eq!(
            frame.cursor,
            Position::new(23, 1),
            "the cursor sits where the next typed letter lands"
        );
        assert_eq!(
            frame.rows().last().expect("a footer"),
            &padded(" enter rename  esc cancel", width)
        );
    });

    press(&mut shell, KeyCode::Esc);
    let rows = drawn(&shell, 80, TALL, Capabilities::FLOOR).rows();
    assert_lists(&rows, &listed(80, 0), 80);
}

#[test]
fn the_archive_is_listed_under_the_other_sections() {
    let mut shell = Shell::new();
    shell.read(loaded(sessions()));
    shell.run(Action::Archive);

    at_every_width_and_depth(&shell, TALL + 4, false, |width, _, frame| {
        let columns = width;
        let mut expected = listed(columns, 0);
        expected.extend([String::new(), " Archived 1".to_string()]);
        expected.extend(row(" ○ Old spike", "uniji", "2d", columns));
        assert_lists(&frame.rows(), &expected, columns);
    });

    shell.run(Action::Archive);
    let rows = drawn(&shell, 80, TALL + 4, Capabilities::FLOOR).rows();
    assert_lists(&rows, &listed(80, 0), 80);

    let mut none_archived = Shell::new();
    none_archived.read(loaded(vec![session("Release notes", &json!({}))]));
    none_archived.run(Action::Archive);
    let rows = drawn(&none_archived, 80, HEIGHT, Capabilities::FLOOR).rows();
    assert_eq!(rows[6], padded(" Archived 0", 80));
    assert_eq!(rows[7], padded("   nothing archived", 80));
}

#[test]
fn a_list_with_no_row_says_why() {
    let reading = |list| Reading {
        list,
        now: NOW,
        ..Reading::default()
    };
    for (list, said) in [
        (ListState::Loading, " Loading sessions…"),
        (
            ListState::Failed("refused".to_string()),
            " The sessions could not be read: refused",
        ),
    ] {
        let mut shell = Shell::new();
        shell.read(reading(list));
        at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
            let columns = width;
            assert_lists(
                &frame.rows(),
                &[" uniji".to_string(), String::new(), said.to_string()],
                columns,
            );
        });
    }
}

#[test]
fn a_live_link_is_silent_and_a_down_one_is_named() {
    let mut shell = Shell::new();
    shell.read(loaded(sessions()));
    at_every_width_and_depth(&shell, TALL, false, |_, _, frame| {
        assert!(!frame.text().contains("link"), "{}", frame.text());
    });

    let last_known: Vec<MergedSession> = sessions()
        .into_iter()
        .map(|row| MergedSession {
            last_known: true,
            ..row
        })
        .collect();
    let down = |reason: Option<&str>| Reading {
        down: vec![Down {
            backend: LOCAL.into(),
            reason: reason.map(str::to_string),
            reconnecting: false,
            restarting: false,
        }],
        ..loaded(last_known.clone())
    };
    shell.read(down(Some("connection reset")));
    at_every_width_and_depth(&shell, TALL, false, |width, colour, frame| {
        let columns = width;
        let mut expected = listed(columns, 0);
        expected.insert(1, " local: link down, connection reset".to_string());
        assert_lists(&frame.rows(), &expected, columns);
        assert_eq!(
            frame.buffer[(1, 1)].fg,
            toned(colour, (0xf8, 0x71, 0x71), 210, Color::Red)
        );
        let needs_you = if width >= ONE_LINE { 7 } else { 8 };
        assert_eq!(
            frame.buffer[(1, needs_you)].fg,
            toned(colour, (0x5e, 0x5e, 0x5e), 59, Color::DarkGray),
            "a last-known row's lamp says nothing"
        );
        assert_eq!(
            frame.buffer[(3, needs_you)].fg,
            toned(colour, (0xa3, 0xa3, 0xa3), 248, Color::DarkGray),
            "a last-known row's title is dimmed"
        );
    });

    shell.read(down(None));
    let rows = drawn(&shell, 80, TALL, Capabilities::FLOOR).rows();
    assert_eq!(rows[1], padded(" local: link down", 80));
}

#[test]
fn a_long_list_keeps_the_selected_row_in_view() {
    let rows = (1..=12_u64)
        .map(|at| {
            session(
                &format!("Session {at:02}"),
                &json!({"updatedAt": NOW - at * MINUTE}),
            )
        })
        .collect();
    let mut shell = Shell::new();
    shell.read(loaded(rows));
    let text = |shell: &Shell| drawn(shell, 80, FLOOR.height, Capabilities::FLOOR).text();

    assert!(text(&shell).contains("›● Session 01"), "{}", text(&shell));
    assert!(!text(&shell).contains("Session 12"), "{}", text(&shell));

    for _ in 0..11 {
        press(&mut shell, KeyCode::Down);
    }
    assert!(text(&shell).contains("›● Session 12"), "{}", text(&shell));
    assert!(!text(&shell).contains("Session 01"), "{}", text(&shell));
    assert!(text(&shell).contains(" uniji"), "the header stays");

    shell.run(Action::Archive);
    assert!(text(&shell).contains("›● Session 12"), "{}", text(&shell));
    assert!(text(&shell).contains(" Archived 0"), "{}", text(&shell));
    assert!(
        text(&shell).contains("   nothing archived"),
        "{}",
        text(&shell)
    );
    shell.run(Action::Archive);

    for _ in 0..11 {
        press(&mut shell, KeyCode::Up);
    }
    assert!(text(&shell).contains("›● Session 01"), "{}", text(&shell));
}

#[test]
fn a_long_title_is_cut_before_the_age() {
    let mut shell = Shell::new();
    shell.read(loaded(vec![session(
        "Rework the reattach path so a restarted daemon hands every turn back",
        &json!({"updatedAt": NOW - 2 * MINUTE}),
    )]));
    let mut drawer = shell.clone();
    press(&mut drawer, KeyCode::Enter);
    drawer.run(Action::Sessions);
    let rows = drawn(&drawer, 120, HEIGHT, Capabilities::FLOOR).rows();
    assert_eq!(
        cut(&rows[3], 0, LIST),
        "›● Rework the reattach path so a restarte… 2m "
    );
    let rows = drawn(&shell, 80, HEIGHT, Capabilities::FLOOR).rows();
    assert_eq!(
        rows[3],
        ended(
            "›● Rework the reattach path so a restarted daemon hands every turn back",
            "2m",
            80
        )
    );
}

#[test]
fn the_terminal_report_says_what_was_probed() {
    let mut shell = Shell::new();
    shell.run(Action::TerminalReport);
    for (capabilities, said) in [
        (
            Capabilities::FLOOR,
            [
                " colour: 16 colours",
                " background (OSC 11): not answered, drawn in 16 colours",
                " synchronized output: no",
                " kitty keyboard: no",
                " clipboard (OSC 52): no",
                " paths (OSC 8): plain",
            ],
        ),
        (
            Capabilities {
                colour: Colour::TrueColor,
                synchronized_output: true,
                kitty_keyboard: true,
                clipboard: true,
                hyperlinks: true,
                background: Some(Ground::Dark),
                ..Capabilities::FLOOR
            },
            [
                " colour: 24-bit",
                " background (OSC 11): dark",
                " synchronized output: yes",
                " kitty keyboard: yes",
                " clipboard (OSC 52): yes",
                " paths (OSC 8): sent as links",
            ],
        ),
        (
            Capabilities {
                colour: Colour::Off,
                background: Some(Ground::Light),
                ..Capabilities::FLOOR
            },
            [
                " colour: off, NO_COLOR is set",
                " background (OSC 11): light",
                " synchronized output: no",
                " kitty keyboard: no",
                " clipboard (OSC 52): no",
                " paths (OSC 8): plain",
            ],
        ),
        (
            Capabilities {
                colour: Colour::Indexed256,
                background: Some(Ground::Mid),
                ..Capabilities::FLOOR
            },
            [
                " colour: 256 colours",
                " background (OSC 11): mid grey, drawn in 16 colours",
                " synchronized output: no",
                " kitty keyboard: no",
                " clipboard (OSC 52): no",
                " paths (OSC 8): plain",
            ],
        ),
    ] {
        for width in WIDTHS {
            let rows = drawn(&shell, width, HEIGHT, capabilities).rows();
            for (row, line) in rows.iter().zip(said) {
                assert_eq!(row, &padded(line, width));
            }
        }
    }

    shell.run(Action::TerminalReport);
    let hidden = drawn(&shell, 80, HEIGHT, Capabilities::FLOOR).text();
    assert!(!hidden.contains("colour:"), "{hidden}");
}

fn starting_backend(worktree: bool, adapters: Vec<AdvertisedAgent>) -> Backend {
    Backend {
        id: LOCAL.into(),
        adapters,
        worktree,
        home: Some("/home/someone".to_string()),
        default_cwd: Some("/home/someone/work".to_string()),
    }
}

fn picker_shell(backends: Vec<Backend>) -> Shell {
    let mut shell = Shell::launched_in("/home/someone/src/uniji".into());
    shell.read(Reading {
        backends,
        ..loaded(Vec::new())
    });
    shell.run(Action::NewSession);
    shell
}

/// The picker's box as drawn at `width`, a row per entry, from its top border.
fn picker_box(frame: &Frame, width: u16, lines: &[&str]) {
    let rows = frame.rows();
    let margin = usize::from((width - 72) / 2);
    let top = rows
        .iter()
        .position(|row| row.contains("┌ New session "))
        .expect("the picker is drawn");
    let mut expected = vec![format!("┌ New session {}┐", "─".repeat(57))];
    expected.extend(lines.iter().map(|line| format!("│{line:<70}│")));
    expected.push(format!("└{}┘", "─".repeat(70)));
    for (offset, line) in expected.iter().enumerate() {
        let drawn: String = rows[top + offset].chars().skip(margin).take(72).collect();
        assert_eq!(&drawn, line, "{width} columns: {rows:#?}");
    }
}

fn press_all(shell: &mut Shell, codes: &[KeyCode]) {
    for code in codes {
        shell.press(KeyEvent::new(*code, KeyModifiers::NONE));
    }
}

#[test]
fn the_new_session_picker() {
    let mut labelled = AdvertisedAgent::new("claude", "claude-acp");
    labelled.label = Some("Claude Code".to_string());
    let agents = vec![
        AdvertisedAgent::unavailable(
            "gemini",
            "gemini-acp",
            Some("Install gemini-cli".to_string()),
        ),
        labelled,
        AdvertisedAgent::new("codex", "codex-acp"),
    ];
    let mut shell = picker_shell(vec![starting_backend(true, agents.clone())]);
    the_picker_opens_on_the_first_available_agent(&shell);

    press_all(&mut shell, &[KeyCode::Left]);
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        picker_box(
            frame,
            width,
            &[
                "   Server     local",
                " › Agent      gemini · Install gemini-cli  1 of 3",
                "   Directory  ~/src/uniji",
                "   Worktree   no",
            ],
        );
    });

    press_all(
        &mut shell,
        &[
            KeyCode::Right,
            KeyCode::Down,
            KeyCode::Char('/'),
            KeyCode::Down,
            KeyCode::Char(' '),
        ],
    );
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        picker_box(
            frame,
            width,
            &[
                "   Server     local",
                "   Agent      Claude Code  2 of 3",
                "   Directory  ~/src/uniji/",
                " › Worktree   yes, a new one on a new branch",
            ],
        );
    });

    press_all(&mut shell, &[KeyCode::Up]);
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        let rows = frame.rows();
        assert_eq!(
            rows.last().expect("a footer"),
            &padded(" up/down field  enter write  esc close", width)
        );
        let directory = rows
            .iter()
            .position(|row| row.contains(" › Directory"))
            .expect("the directory line");
        let typed = "~/src/uniji/".len();
        assert_eq!(
            frame.cursor,
            Position::new(
                (width - 72) / 2 + 1 + 3 + 11 + u16::try_from(typed).expect("short"),
                u16::try_from(directory).expect("short"),
            ),
            "the cursor sits after what is typed"
        );
    });

    the_start_is_said(&mut shell);

    let lone = picker_shell(vec![starting_backend(
        false,
        vec![AdvertisedAgent::new("codex", "codex-acp")],
    )]);
    at_every_width_and_depth(&lone, HEIGHT, false, |width, _, frame| {
        picker_box(
            frame,
            width,
            &["   Server     local", " › Directory  ~/src/uniji"],
        );
        assert!(!frame.text().contains("Agent"), "{}", frame.text());
        assert!(!frame.text().contains("Worktree"), "{}", frame.text());
    });
}

/// Enter on the picker: its choices become the new session's draft, and the
/// first prompt asks for the start.
fn the_start_is_said(shell: &mut Shell) {
    press_all(shell, &[KeyCode::Enter]);
    assert!(shell.new_session().is_none(), "the picker closed");
    assert_eq!(shell.take_start(), None, "nothing starts before a prompt");
    at_every_width_and_depth(shell, HEIGHT, false, |width, colour, frame| {
        let (from, pane) = transcript_pane(width);
        let rows = frame.rows();
        assert_eq!(cut(&rows[0], from, pane), padded(" New session", pane));
        assert_eq!(
            cut(&rows[2], from, pane),
            padded(" local · Claude Code · ~/src/uniji/ · new worktree", pane)
        );
        assert_eq!(
            frame.buffer[(from + 1, 2)].fg,
            toned(colour, (0xa3, 0xa3, 0xa3), 248, Color::DarkGray)
        );
        assert_eq!(
            cut(&rows[rows.len() - 2], from, pane),
            padded(AT_REST, pane)
        );
    });

    press_all(
        shell,
        &[KeyCode::Char('g'), KeyCode::Char('o'), KeyCode::Enter],
    );
    let start = shell
        .take_start()
        .expect("the first prompt asks for a start");
    assert_eq!(
        start.request.cwd.as_deref(),
        Some(std::path::Path::new("/home/someone/src/uniji"))
    );
    let asked = start.request.uniji();
    assert_eq!(
        asked.adapter.as_deref(),
        Some("claude"),
        "a labelled agent is asked for by its name"
    );
    assert!(asked.worktree.is_some());
}

fn the_picker_opens_on_the_first_available_agent(shell: &Shell) {
    at_every_width_and_depth(shell, HEIGHT, false, |width, colour, frame| {
        picker_box(
            frame,
            width,
            &[
                "   Server     local",
                " › Agent      Claude Code  2 of 3",
                "   Directory  ~/src/uniji",
                "   Worktree   no",
            ],
        );
        let rows = frame.rows();
        assert_eq!(
            rows.last().expect("a footer"),
            &padded(
                " up/down field  left/right change  enter write  esc close",
                width
            )
        );
        let mark = rows
            .iter()
            .position(|row| row.contains(" › Agent"))
            .expect("the agent line");
        let column = u16::try_from(usize::from((width - 72) / 2) + 2).expect("narrow");
        let row = u16::try_from(mark).expect("short");
        assert_eq!(
            frame.buffer[(column, row)].fg,
            toned(colour, (0x60, 0xa5, 0xfa), 75, Color::Blue)
        );
    });
}

#[test]
fn the_header_names_a_down_backend() {
    use uniji_client::merge::SessionKey;

    let local = session(
        "Local notes",
        &json!({"state": "running", "updatedAt": NOW - 10_000}),
    );
    let on_desk = |last_known: bool| {
        let row = session("Desk review", &json!({"updatedAt": NOW - 60 * MINUTE}));
        MergedSession {
            key: SessionKey {
                backend: "desk".into(),
                ..row.key
            },
            last_known,
            ..row
        }
    };
    let listed = |width: u16, down: Option<&str>| {
        let mut listed = vec![
            " uniji".to_string(),
            String::new(),
            " Working 1".to_string(),
        ];
        listed.extend(row("›● Local notes", "local · uniji", "now", width));
        listed.extend([String::new(), " Idle 1".to_string()]);
        listed.extend(row(" ● Desk review", "desk · uniji", "1h", width));
        if let Some(down) = down {
            listed.insert(1, down.to_string());
        }
        listed
    };

    let mut shell = Shell::new();
    shell.read(loaded(vec![local.clone(), on_desk(false)]));
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        let columns = width;
        assert_lists(&frame.rows(), &listed(columns, None), columns);
    });

    shell.read(Reading {
        down: vec![Down {
            backend: "desk".into(),
            reason: Some("connection refused".to_string()),
            reconnecting: false,
            restarting: false,
        }],
        ..loaded(vec![local, on_desk(true)])
    });
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let columns = width;
        assert_lists(
            &frame.rows(),
            &listed(columns, Some(" desk: link down, connection refused")),
            columns,
        );
        assert_eq!(
            frame.buffer[(1, 1)].fg,
            toned(colour, (0xf8, 0x71, 0x71), 210, Color::Red),
            "the down link is named in the failure role"
        );
        assert_eq!(
            frame.buffer[(1, 4)].fg,
            toned(colour, (0x22, 0xd3, 0xee), 45, Color::Cyan),
            "a live backend's row keeps its lamp"
        );
        assert_eq!(frame.buffer[(3, 4)].fg, Color::Reset);
        let desk = if width >= ONE_LINE { 7 } else { 8 };
        assert_eq!(
            frame.buffer[(1, desk)].fg,
            toned(colour, (0x5e, 0x5e, 0x5e), 59, Color::DarkGray),
            "the down backend's row is drawn as last known"
        );
        assert_eq!(
            frame.buffer[(3, desk)].fg,
            toned(colour, (0xa3, 0xa3, 0xa3), 248, Color::DarkGray)
        );
    });
}

#[test]
fn reconnecting_is_said() {
    use uniji_client::merge::SessionKey;

    let local = session(
        "Local notes",
        &json!({"state": "running", "updatedAt": NOW - 10_000}),
    );
    let on_desk = |last_known: bool| {
        let row = session("Desk review", &json!({"updatedAt": NOW - 60 * MINUTE}));
        MergedSession {
            key: SessionKey {
                backend: "desk".into(),
                ..row.key
            },
            last_known,
            ..row
        }
    };
    let listed = |width: u16, said: &[&str]| {
        let mut listed = vec![
            " uniji".to_string(),
            String::new(),
            " Working 1".to_string(),
        ];
        listed.extend(row("›● Local notes", "local · uniji", "now", width));
        listed.extend([String::new(), " Idle 1".to_string()]);
        listed.extend(row(" ● Desk review", "desk · uniji", "1h", width));
        for (at, line) in said.iter().enumerate() {
            listed.insert(1 + at, (*line).to_string());
        }
        listed
    };
    let link = |backend: &str, reconnecting: bool| Down {
        backend: backend.into(),
        reason: Some("connection refused".to_string()),
        reconnecting,
        restarting: false,
    };

    let mut shell = Shell::new();
    shell.read(loaded(vec![local.clone(), on_desk(false)]));
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        let columns = width;
        assert_lists(&frame.rows(), &listed(columns, &[]), columns);
    });

    shell.read(Reading {
        down: vec![link("desk", true)],
        ..loaded(vec![local.clone(), on_desk(true)])
    });
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let columns = width;
        assert_lists(
            &frame.rows(),
            &listed(columns, &[" Reconnecting to desk…"]),
            columns,
        );
        assert_eq!(
            frame.buffer[(1, 1)].fg,
            toned(colour, (0xa3, 0xa3, 0xa3), 248, Color::DarkGray),
            "reconnecting is said in the secondary role, not as a failure"
        );
        let desk = if width >= ONE_LINE { 7 } else { 8 };
        assert_eq!(
            frame.buffer[(1, desk)].fg,
            toned(colour, (0x5e, 0x5e, 0x5e), 59, Color::DarkGray),
            "the reconnecting backend's row is drawn as last known"
        );
    });

    shell.read(Reading {
        down: vec![link("attic", false), link("desk", true)],
        ..loaded(vec![local, on_desk(true)])
    });
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let columns = width;
        assert_lists(
            &frame.rows(),
            &listed(
                columns,
                &[
                    " Reconnecting to desk…",
                    " attic: link down, connection refused",
                ],
            ),
            columns,
        );
        assert_eq!(
            frame.buffer[(1, 2)].fg,
            toned(colour, (0xf8, 0x71, 0x71), 210, Color::Red),
            "a link not dialled again is named in the failure role"
        );
    });
}

#[test]
fn the_picker_names_a_left_out_backend() {
    use uniji_client::backends::{LeftOut, Why};

    let lone = || vec![AdvertisedAgent::new("codex", "codex-acp")];
    let desk = Backend {
        id: "desk".into(),
        ..starting_backend(false, lone())
    };
    let mut shell = Shell::launched_in("/home/someone/src/uniji".into())
        .starting_on(Some("desk".into()))
        .leaving_out(vec![
            LeftOut {
                id: "attic".into(),
                why: Why::Off,
            },
            LeftOut {
                id: "cellar".into(),
                why: Why::NoCredential,
            },
        ]);
    shell.read(Reading {
        backends: vec![starting_backend(false, lone()), desk],
        ..loaded(Vec::new())
    });
    shell.run(Action::NewSession);

    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        picker_box(
            frame,
            width,
            &[
                " › Server     desk  2 of 2",
                "   Directory  ~/work",
                "",
                " Left out: attic, off",
                " Left out: cellar, no credential (uniji server add cellar)",
            ],
        );
        let rows = frame.rows();
        let said = rows
            .iter()
            .position(|row| row.contains("Left out: attic"))
            .expect("the left-out backend is named");
        let column = u16::try_from(usize::from((width - 72) / 2) + 2).expect("narrow");
        assert_eq!(
            frame.buffer[(column, u16::try_from(said).expect("short"))].fg,
            toned(colour, (0xa3, 0xa3, 0xa3), 248, Color::DarkGray)
        );
    });

    press_all(&mut shell, &[KeyCode::Left]);
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        picker_box(
            frame,
            width,
            &[
                " › Server     local  1 of 2",
                "   Directory  ~/src/uniji",
                "",
                " Left out: attic, off",
                " Left out: cellar, no credential (uniji server add cellar)",
            ],
        );
    });
}

/// One session, open on what was sent, with its transcript at the front.
fn reading(entries: &[Value], level: Level) -> Shell {
    let mut shell = Shell::new();
    shell.read(loaded(vec![session("Terminal client brief", &json!({}))]));
    press(&mut shell, KeyCode::Enter);
    let open = shell.open().expect("a session is open").key.clone();
    let read: Transcript = entries
        .iter()
        .map(|sent| serde_json::from_value::<TranscriptEntry>(sent.clone()).expect("decodes"))
        .collect();
    shell.read_open(Some((open, Opened::Loaded(Arc::new(read)))));
    while shell.level() != level {
        shell.run(Action::Level);
    }
    shell
}

fn entry(id: u64, turn: u64, body: &Value) -> Value {
    json!({"id": id, "turn": turn, "recordedAt": 0, "updatedAt": 0, "body": body})
}

fn message(id: u64, turn: u64, kind: &str, text: &str) -> Value {
    entry(
        id,
        turn,
        &json!({
            "sessionUpdate": kind, "messageId": format!("m{id}"),
            "content": [{"type": "text", "text": text}],
        }),
    )
}

fn turn_end(id: u64, turn: u64, reason: &str) -> Value {
    entry(
        id,
        turn,
        &json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": reason}),
    )
}

fn call(id: u64, turn: u64, members: &Value) -> Value {
    let mut body = json!({
        "sessionUpdate": "tool_call_update", "toolCallId": format!("c{id}"),
        "status": "completed",
    });
    for (name, member) in members.as_object().expect("an object") {
        body[name] = member.clone();
    }
    entry(id, turn, &body)
}

/// Where the transcript pane starts in a window `width` wide, and how wide it
/// is: the window, while the list is not asked for.
fn transcript_pane(width: u16) -> (u16, u16) {
    (0, width)
}

/// The transcript's lines under its title and over a composer at rest, cut to
/// its pane and trimmed at their end.
fn transcript_rows(frame: &Frame) -> Vec<String> {
    let (from, pane) = transcript_pane(frame.buffer.area.width);
    let rows = frame.rows();
    rows[2..rows.len() - 1 - COMPOSER_AT_REST]
        .iter()
        .map(|row| cut(row, from, pane).trim_end().to_string())
        .collect()
}

fn longest(rows: &[String]) -> usize {
    rows.iter()
        .map(|row| row.chars().count())
        .max()
        .unwrap_or(0)
}

#[test]
fn a_transcript_that_is_not_read_says_why() {
    let mut shell = reading(&[], Level::Minimal);
    let open = shell.open().expect("a session is open").key.clone();
    let said = |shell: &Shell, width: u16| {
        transcript_rows(&drawn(shell, width, HEIGHT, Capabilities::FLOOR))[0].clone()
    };
    for width in WIDTHS {
        assert_eq!(said(&shell, width), " Nothing said yet");
    }

    shell.read_open(Some((open.clone(), Opened::Loading)));
    let refused = Opened::Failed("the backend refused it".to_string());
    let mut failed = shell.clone();
    failed.read_open(Some((open, refused)));
    at_every_width_and_depth(&failed, HEIGHT, false, |width, colour, frame| {
        let (from, _) = transcript_pane(width);
        assert_eq!(
            transcript_rows(frame)[0],
            " The transcript could not be read: the backend refused it"
        );
        assert_eq!(
            frame.buffer[(from + 1, 2)].fg,
            toned(colour, (0xf8, 0x71, 0x71), 210, Color::Red)
        );
        assert_eq!(said(&shell, width), " Loading the transcript…");
    });

    let other = session("Another session", &json!({})).key;
    shell.read_open(Some((other, Opened::Failed("not this one".to_string()))));
    assert_eq!(
        said(&shell, 80),
        " Loading the transcript…",
        "another session's transcript is not this pane's"
    );
}

#[test]
fn text_that_would_drive_the_terminal_is_drawn_and_never_obeyed() {
    let red = "\u{1b}[31mred\u{1b}[0m";
    let reply = format!("It is {red} and a\ttab.\n\n```\n\u{1b}[1mbold\u{1b}[0m code\n```");
    let shell = reading(
        &[
            message(1, 0, "user_message", &format!("Paint it {red}")),
            call(
                2,
                0,
                &json!({"kind": "execute", "title": "cargo \u{1b}]0;owned\u{7}test"}),
            ),
            call(
                3,
                0,
                &json!({"kind": "other", "title": format!("A {red} tool\u{7}")}),
            ),
            message(4, 0, "agent_message", &reply),
            turn_end(5, 0, "end_turn"),
        ],
        Level::Detailed,
    );

    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        let rows = transcript_rows(frame);
        assert_eq!(
            rows[..8],
            [
                "  Paint it red",
                " ⌄ 2 steps",
                "   $ cargo test",
                "   • A red tool",
                "",
                " It is red and a    tab.",
                "",
                "  bold code",
            ],
            "{width} columns"
        );
        let drawn = frame.text();
        assert!(
            !drawn.contains("[31m") && !drawn.contains("[0m") && !drawn.contains("owned"),
            "no part of a sequence is left drawn: {drawn}"
        );
    });
}

const MEASURE: usize = 88;
const PROSE: &str = "The bread stays dense because a cold kitchen slows the yeast enough that \
    the dough never doubles before the oven is ready, and the timer only counts the minutes \
    rather than the rise, so a longer proof in a warm corner does more for the loaf than any \
    change to the flour or the oven.";

#[test]
fn prose_holds_to_the_measure() {
    let shell = reading(
        &[
            message(1, 0, "user_message", "Why is the bread dense?"),
            message(2, 0, "agent_message", PROSE),
            turn_end(3, 0, "end_turn"),
        ],
        Level::Minimal,
    );

    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (from, pane) = transcript_pane(width);
        let column = if pane >= 100 {
            MEASURE
        } else {
            usize::from(pane)
        };
        let rows = transcript_rows(frame);
        assert_eq!(rows[0], "  Why is the bread dense?");
        assert_eq!(rows[1], "");
        let prose: Vec<&String> = rows[2..].iter().take_while(|row| !row.is_empty()).collect();

        let said: Vec<&str> = prose.iter().map(|row| row.trim()).collect();
        assert_eq!(said.join(" "), PROSE, "{width} columns");
        for row in &prose {
            assert!(row.chars().count() < column, "{width} columns: {row}");
            assert!(
                row.starts_with(' ') && !row.starts_with("  "),
                "prose starts at the pane's left edge: {row:?}"
            );
        }
        assert!(
            prose.iter().any(|row| row.chars().count() > column - 12),
            "prose fills its column at {width} columns: {prose:#?}"
        );
        assert_eq!(
            rows[prose.len() + 3],
            format!(" {}", "─".repeat(column - 2)),
            "the turn's rule runs the column"
        );

        let fill = frame.buffer[(from + 2, 2)].style();
        match colour {
            Colour::Off => assert!(
                fill.add_modifier.contains(Modifier::REVERSED),
                "a prompt reads without colour"
            ),
            _ => assert_eq!(
                fill.bg,
                Some(toned(colour, (0x60, 0xa5, 0xfa), 75, Color::Blue)),
                "{colour:?}"
            ),
        }
    });

    let drawn_at = |window: u16| {
        longest(&transcript_rows(&drawn(
            &shell,
            window,
            HEIGHT,
            Capabilities::FLOOR,
        )))
    };
    let pane_of_99 = 99;
    assert!(
        drawn_at(pane_of_99) > MEASURE,
        "a pane a cell short of the measure and its gutter is filled"
    );
    assert!(
        drawn_at(pane_of_99 + 1) < MEASURE,
        "a pane of 100 cells holds prose to the measure"
    );
}

#[test]
fn a_code_block_takes_the_pane_width() {
    let long = "0123456789".repeat(10);
    let path = "crates/uniji-tui/src/transcript.rs".to_string() + "::rows";
    let why = "It reads every turn of the open session into the rows a page draws";
    let reply = [
        "The function is one line:",
        "",
        "```rust",
        &long,
        "short();",
        "```",
        "",
        "| Where | Why |",
        "|---|---|",
        &format!("| {path} | {why} |"),
        "",
        "And that is all of it.",
    ]
    .join("\n");
    let shell = reading(
        &[
            message(1, 0, "user_message", "Show me"),
            message(2, 0, "agent_message", &reply),
            turn_end(3, 0, "end_turn"),
        ],
        Level::Minimal,
    );

    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (from, pane) = transcript_pane(width);
        let rows = transcript_rows(frame);
        assert_eq!(rows[2], " The function is one line:");

        let room = usize::from(pane) - 4;
        let code = if long.len() <= room {
            long.clone()
        } else {
            format!("{}…", &long[..room - 1])
        };
        assert_eq!(rows[4], format!("  {code}"), "{width} columns");
        assert_eq!(rows[5], "  short();");
        let block = code.chars().count().max(room.min(MEASURE - 4));
        let panel = toned(colour, (0x17, 0x17, 0x17), 234, Color::Reset);
        let filled = |column: usize, row: u16| {
            let column = from + u16::try_from(column).expect("a column");
            frame.buffer[(column, row)].bg == panel
        };
        if matches!(colour, Colour::TrueColor | Colour::Indexed256) {
            assert!(!filled(0, 7), "the pane's edge is not the block's");
            assert!(filled(1, 7) && filled(block + 2, 7), "{width} columns");
            assert!(
                !filled(block + 3, 7),
                "the block ends with its longest line"
            );
        }

        let wide = usize::from(pane) >= 100;
        assert_eq!(
            rows[4].chars().count() > MEASURE,
            wide,
            "a code block runs past the measure only where the pane does"
        );

        let table = &rows[7..];
        assert!(table[0].starts_with(" Where"), "{table:#?}");
        assert!(table[1].starts_with(" ──"), "{table:#?}");
        if wide {
            assert_eq!(table[2], format!(" {path} │ {why}"));
            assert!(table[2].chars().count() > MEASURE);
            assert_eq!(table[4], " And that is all of it.");
        } else {
            assert!(table[2].starts_with(" crates/uniji-tui/src/transcript.rs"));
            assert!(table[3].contains(" │ "), "a cell wraps inside its column");
            assert!(longest(table) < usize::from(pane));
        }
    });
}

/// One call of every kind and source, as a backend sends them.
fn every_call() -> Vec<Value> {
    let patch = [
        "diff --git /work/uniji/src/main.rs /work/uniji/src/main.rs",
        "--- /work/uniji/src/main.rs",
        "+++ /work/uniji/src/main.rs",
        "@@ -1,1 +1,1 @@",
        "-old();",
        "+new();",
    ]
    .join("\n");
    let at = |path: &str| json!({"path": format!("/work/uniji/{path}")});
    let told = |told: Value| json!({"sh.uniji/toolCall": told});
    vec![
        json!({"kind": "execute", "title": "cargo test -p uniji-tui"}),
        json!({
            "kind": "read", "title": "Read src/lib.rs (40 - 79)",
            "locations": [{"path": "/work/uniji/src/lib.rs", "line": 40}],
            "_meta": told(json!({"lastLine": 79})),
        }),
        json!({
            "kind": "edit", "title": "Edit src/main.rs", "locations": [at("src/main.rs")],
            "content": [{
                "type": "diff",
                "changes": [{"operation": "modify", "path": "/work/uniji/src/main.rs"}],
                "patch": {"format": "git_patch", "text": patch},
            }],
        }),
        json!({"kind": "delete", "title": "Delete old.rs", "locations": [at("old.rs")]}),
        json!({"kind": "move", "title": "Move a.rs", "locations": [at("a.rs"), at("b.rs")]}),
        json!({
            "kind": "search", "title": "grep \"fn wait_for\"",
            "_meta": told(json!({"query": "fn wait_for"})),
        }),
        json!({
            "kind": "fetch", "title": "Fetch the page",
            "_meta": told(json!({"url": "https://example.com/docs/warm"})),
        }),
        json!({
            "kind": "think", "title": "Map how the gate waits",
            "_meta": told(json!({
                "source": {"type": "agent", "agentType": "explorer"},
                "steps": [{"name": "read_file", "kind": "read"}, {"name": "grep", "kind": "search"}],
            })),
        }),
        json!({"kind": "switch_mode", "title": "Exited Plan Mode"}),
        json!({
            "kind": "other", "title": "mcp__notes__search_notes",
            "_meta": told(json!({
                "source": {"type": "mcp", "server": "notes", "tool": "search_notes"},
            })),
        }),
        json!({
            "kind": "other", "title": "kit:atomic-commits",
            "_meta": told(json!({"source": {"type": "skill", "name": "kit:atomic-commits"}})),
        }),
        json!({
            "kind": "other", "title": "ToolSearch", "name": "ToolSearch", "status": "failed",
            "_meta": told(json!({"source": {"type": "builtin"}})),
        }),
        json!({"kind": "other", "title": "Custom tool"}),
    ]
}

#[test]
fn plain_marks_lead_call_rows() {
    let mut entries = vec![message(1, 0, "user_message", "Use every tool")];
    for (id, members) in (2..).zip(&every_call()) {
        entries.push(call(id, 0, members));
    }
    entries.extend([
        message(20, 0, "agent_message", "Done."),
        turn_end(21, 0, "end_turn"),
        message(22, 1, "user_message", "Again"),
        message(23, 1, "agent_thought", "Where is the fold?"),
        call(24, 1, &json!({"kind": "read", "title": "Read a.rs"})),
        call(25, 1, &json!({"kind": "read", "title": "Read b.rs"})),
        entry(
            26,
            1,
            &json!({"sessionUpdate": "_sh.uniji/error", "message": "Rate limit reached"}),
        ),
        turn_end(27, 1, "error"),
    ]);
    let shell = reading(&entries, Level::Detailed);
    let marked = [
        "   $ cargo test -p uniji-tui",
        "   ≡ src/lib.rs  L40–79",
        "   ± src/main.rs  +1 −1",
        "   × old.rs",
        "   → a.rs  → b.rs",
        "   ∗ fn wait_for",
        "   ↗ example.com/docs/warm",
        "   & explorer Map how the gate waits  2 tools",
        "   ¶ Plan  approved",
        "   ◊ notes Search notes",
        "   § kit Atomic commits",
        "   ▪ Tool search  failed",
        "   • Custom tool",
    ];

    at_every_width_and_depth(&shell, TALL + 4, false, |width, colour, frame| {
        let (from, _) = transcript_pane(width);
        let rows = transcript_rows(frame);
        assert_eq!(rows[1], " ⌄ 13 steps");
        assert_eq!(rows[2..2 + marked.len()], marked, "{width} columns");
        for (row, line) in (4..).zip(marked) {
            let mark = &frame.buffer[(from + 3, row)];
            let led = line.chars().nth(3).expect("a mark").to_string();
            assert_eq!(mark.symbol(), led);
            assert_eq!(
                frame.buffer[(from + 4, row)].symbol(),
                " ",
                "a mark is one cell: {line}"
            );
            assert_eq!(
                mark.fg,
                toned(colour, (0x82, 0x82, 0x82), 244, Color::DarkGray),
                "{line}"
            );
        }

        let second = &rows[2 + marked.len() + 6..];
        assert_eq!(
            second[..4],
            [
                " ⌄ 2 steps",
                "   ∴ Where is the fold?",
                "   › ≡ 2 tools",
                "   ! Rate limit reached",
            ],
            "{width} columns"
        );
        let failed = u16::try_from(2 + marked.len() + 6 + 3 + 2).expect("a row");
        assert_eq!(
            frame.buffer[(from + 3, failed)].fg,
            toned(colour, (0xf8, 0x71, 0x71), 210, Color::Red),
            "an error's mark takes the failure role"
        );
        assert!(second[5].starts_with(" ── failed ─"), "{second:#?}");
    });
}

/// Each plain mark of a kind or a source, and the Nerd Font symbol the extended
/// set draws in its place.
const EXTENDED: [(char, char); 15] = [
    ('$', '\u{f120}'),
    ('≡', '\u{f15c}'),
    ('±', '\u{f440}'),
    ('×', '\u{f1f8}'),
    ('→', '\u{f0794}'),
    ('∗', '\u{f002}'),
    ('↗', '\u{f0ac}'),
    ('&', '\u{f0c0}'),
    ('¶', '\u{f10d4}'),
    ('•', '\u{f0ad}'),
    ('▪', '\u{f425}'),
    ('◊', '\u{f12e}'),
    ('§', '\u{f02d}'),
    ('?', '\u{f0817}'),
    ('‼', '\u{f0f3}'),
];

#[test]
fn both_mark_sets_keep_one_row_width() {
    let told = |told: Value| json!({"sh.uniji/toolCall": told});
    let mut calls = every_call();
    calls.extend([
        json!({
            "kind": "other", "title": "Asking for your input",
            "_meta": told(json!({
                "source": {"type": "builtin"},
                "role": {"type": "question", "questions": [{"question": "Keep the line?"}]},
            })),
        }),
        json!({
            "kind": "other", "title": "Background task finished",
            "_meta": told(json!({"role": {"type": "task_report"}})),
        }),
    ]);
    let mut entries = vec![message(1, 0, "user_message", "Use every tool")];
    for (id, members) in (2..).zip(&calls) {
        entries.push(call(id, 0, members));
    }
    entries.extend([
        message(20, 0, "agent_message", "Done."),
        turn_end(21, 0, "end_turn"),
        message(22, 1, "user_message", "Again"),
        message(23, 1, "agent_thought", "Where next?"),
        call(24, 1, &json!({"kind": "read", "title": "Read a.rs"})),
        call(25, 1, &json!({"kind": "edit", "title": "Edit b.rs"})),
        call(26, 1, &json!({"kind": "edit", "title": "Edit c.rs"})),
        turn_end(27, 1, "end_turn"),
    ]);
    let levels = [(Level::Detailed, TALL + 8), (Level::Full, 4 * TALL)];
    for ((level, height), width) in levels.into_iter().flat_map(|at| WIDTHS.map(|w| (at, w))) {
        let shell = reading(&entries, level);
        for colour in [Colour::TrueColor, Colour::Off] {
            let frame = |marks| {
                let capabilities = Capabilities {
                    colour,
                    marks,
                    ..Capabilities::FLOOR
                };
                drawn(&shell, width, height, capabilities)
            };
            let (plain, extended) = (frame(Marks::Plain), frame(Marks::Extended));
            if colour == Colour::Off {
                assert!(!plain.has_colour() && !extended.has_colour(), "{width}");
            }
            let mut drawn_in_place = Vec::new();
            for (at, (cell, put)) in plain
                .buffer
                .content()
                .iter()
                .zip(extended.buffer.content())
                .enumerate()
            {
                let (plain_mark, extended_mark) = (cell.symbol(), put.symbol());
                if plain_mark == extended_mark {
                    continue;
                }
                let pair = EXTENDED.iter().find(|(from, to)| {
                    plain_mark == from.to_string() && extended_mark == to.to_string()
                });
                assert!(
                    pair.is_some(),
                    "{width} columns, {colour:?}: cell {at} is {plain_mark:?} plain and \
                     {extended_mark:?} extended\n{}\n{}",
                    plain.text(),
                    extended.text(),
                );
                assert_eq!(cell.fg, put.fg, "a mark keeps its tone in either set");
                drawn_in_place.extend(pair);
            }
            for (from, to) in EXTENDED {
                assert!(
                    drawn_in_place.contains(&&(from, to)),
                    "{width} columns: {from} is never drawn as {to:?}\n{}",
                    extended.text()
                );
            }
            let rows = transcript_rows(&extended);
            let drawn_with = |wanted: &[&str]| {
                wanted
                    .iter()
                    .all(|line| rows.iter().any(|row| row.trim() == *line))
            };
            if level == Level::Full {
                assert!(
                    drawn_with(&["\u{f15c} Read file", "\u{f002} Grep"]),
                    "a sub-agent's steps draw the set too: {rows:#?}"
                );
            } else {
                assert!(
                    drawn_with(&["› \u{f15c} 3 tools  \u{f15c}1 \u{f440}2"]),
                    "a recap draws the set too: {rows:#?}"
                );
            }
        }
    }
}

fn usage_accounts() -> Vec<Account> {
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
            ended("   Weekly  near limit", "78% · 11h over", inner),
            ended("   Session", "48% · 13m over", inner),
            padded("   2 more", inner),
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
            .filter(|(at, _)| ![2, 4, 9].contains(at))
            .map(|(_, row)| row)
            .take(expected.len())
            .collect();
        assert_eq!(
            words,
            expected.iter().collect::<Vec<_>>(),
            "{width} columns"
        );

        for (at, reset) in [(2, "resets in 2d"), (4, "resets in 2h 49m")] {
            let bar = &rows[at];
            assert!(bar.starts_with("   █"), "{width}: {bar}");
            assert!(bar.ends_with(&format!("░  {reset} ")), "{width}: {bar}");
            assert_eq!(bar.matches('│').count(), 1, "one pace tick: {bar}");
        }
        let wait = rows[9].trim_end();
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
        assert_eq!(frame.buffer[(level, 2)].fg, attention(colour), "{colour:?}");
        let stale = left + inner - u16::try_from("stale · 47m".chars().count()).expect("fits");
        assert_eq!(frame.buffer[(stale, 8)].fg, attention(colour), "{colour:?}");
    });

    let enter = |shell: &mut Shell| press(shell, KeyCode::Enter);
    enter(&mut shell);
    let unfolded = drawn(&shell, 120, TALL, Capabilities::FLOOR);
    let (rows, inner) = usage_rows(&unfolded, 120);
    assert_eq!(rows[5], padded("   2 more", inner));
    assert_eq!(rows[6], ended("   Weekly Opus", "12% · 4d spare", inner));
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
    let rows = |shell: &Shell| drawn(shell, FLOOR.width, FLOOR.height, Capabilities::FLOOR).rows();

    let top = rows(&shell);
    assert!(top[1].contains("› Example"), "{top:?}");
    assert!(!top.iter().any(|row| row.contains("Window 1 ")), "{top:?}");
    for _ in 0..3 {
        press(&mut shell, KeyCode::Down);
    }
    let bottom = rows(&shell);
    assert!(
        bottom[usize::from(FLOOR.height) - 4].contains("Window 1 "),
        "the last window comes into view, tightest first: {bottom:?}"
    );
    assert!(!bottom[1].contains("Example"), "{bottom:?}");
    for _ in 0..2 {
        press(&mut shell, KeyCode::Up);
    }
    assert_eq!(rows(&shell), top, "back to its header");
}

const TURN: [(&str, &str); 2] = [
    ("user_message", "Why is the bread dense?"),
    ("agent_message", "The kitchen is cold."),
];

/// A session open on one settled turn, idle, its transcript at the front.
fn composing() -> Shell {
    reading(
        &[
            message(1, 0, TURN[0].0, TURN[0].1),
            message(2, 0, TURN[1].0, TURN[1].1),
            turn_end(3, 0, "end_turn"),
        ],
        Level::Minimal,
    )
}

fn write(shell: &mut Shell, text: &str) {
    for letter in text.chars() {
        press(shell, KeyCode::Char(letter));
    }
}

/// The pane's last rows over the footer, cut to the pane.
fn composer_rows(frame: &Frame, count: usize) -> Vec<String> {
    let (from, pane) = transcript_pane(frame.buffer.area.width);
    let rows = frame.rows();
    rows[rows.len() - 1 - count..rows.len() - 1]
        .iter()
        .map(|row| cut(row, from, pane).trim_end().to_string())
        .collect()
}

fn rule(width: u16) -> String {
    let (_, pane) = transcript_pane(width);
    format!(" {}", "─".repeat(usize::from(pane) - 2))
}

#[test]
fn the_composer_at_rest_and_drafting() {
    let mut shell = composing();
    let last = HEIGHT - 2;
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (from, _) = transcript_pane(width);
        assert_eq!(composer_rows(frame, 2), [rule(width), AT_REST.to_string()]);
        assert_eq!(
            frame.cursor,
            Position::new(from + 3, last),
            "the composer has the keyboard"
        );
        assert_eq!(
            frame.buffer[(from + 1, last)].fg,
            toned(colour, (0x60, 0xa5, 0xfa), 75, Color::Blue)
        );
        assert_eq!(
            frame.buffer[(from + 3, last)].fg,
            toned(colour, (0x5e, 0x5e, 0x5e), 59, Color::DarkGray),
            "what it says at rest is no draft"
        );
        assert_eq!(
            frame.rows().last().expect("a footer"),
            &transcript_footer(width)
        );
    });

    write(&mut shell, "Fix the parser");
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        let (from, _) = transcript_pane(width);
        assert_eq!(
            composer_rows(frame, 2),
            [rule(width), " › Fix the parser".to_string()]
        );
        assert_eq!(frame.cursor, Position::new(from + 3 + 14, last));
        assert_eq!(frame.buffer[(from + 3, last)].fg, Color::Reset);
    });

    press(&mut shell, KeyCode::Left);
    press(&mut shell, KeyCode::Left);
    press(&mut shell, KeyCode::Backspace);
    let (from, _) = transcript_pane(120);
    let edited = drawn(&shell, 120, HEIGHT, Capabilities::FLOOR);
    assert_eq!(composer_rows(&edited, 1), [" › Fix the parer"]);
    assert_eq!(
        edited.cursor,
        Position::new(from + 3 + 11, last),
        "the cursor is where the next letter lands"
    );

    shell.run(Action::Sessions);
    assert_eq!(shell.front(), Pane::List);
    write(&mut shell, "s");
    assert_eq!(
        shell.front(),
        Pane::Transcript,
        "a letter typed with the list at the front is the draft's"
    );
    press(&mut shell, KeyCode::Right);
    press(&mut shell, KeyCode::Right);
    shell.press(KeyEvent::new(KeyCode::Enter, KeyModifiers::ALT));
    write(&mut shell, "Then the tests");
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        let (from, _) = transcript_pane(width);
        assert_eq!(
            composer_rows(frame, 3),
            [
                rule(width),
                " › Fix the parser".to_string(),
                "   Then the tests".to_string()
            ]
        );
        assert_eq!(frame.cursor, Position::new(from + 3 + 14, last));
        assert_eq!(transcript_rows(frame)[0], format!("  {}", TURN[0].1));
    });
    assert_eq!(shell.take_requests(), [], "nothing was sent");
}

#[test]
fn a_long_draft_wraps_and_shows_its_last_lines() {
    let mut shell = composing();
    let long = "ab".repeat(80);
    write(&mut shell, &long);
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        let (from, pane) = transcript_pane(width);
        let room = usize::from(pane) - 4;
        let wrapped: Vec<&str> = long
            .as_bytes()
            .chunks(room)
            .map(|line| std::str::from_utf8(line).expect("ascii"))
            .collect();
        let mut expected = vec![rule(width)];
        for (at, line) in wrapped.iter().enumerate() {
            expected.push(format!("{}{line}", if at == 0 { " › " } else { "   " }));
        }
        assert_eq!(composer_rows(frame, expected.len()), expected);
        let tail = u16::try_from(wrapped.last().expect("a line").len()).expect("short");
        assert_eq!(frame.cursor, Position::new(from + 3 + tail, HEIGHT - 2));
    });

    let mut shell = composing();
    for line in 1..=8 {
        write(&mut shell, &format!("line {line}"));
        shell.press(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::CONTROL));
    }
    write(&mut shell, "last");
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        assert_eq!(
            composer_rows(frame, 7),
            [
                rule(width),
                "   line 4".to_string(),
                "   line 5".to_string(),
                "   line 6".to_string(),
                "   line 7".to_string(),
                "   line 8".to_string(),
                "   last".to_string(),
            ],
            "six lines at most, the cursor's among them"
        );
        assert_eq!(transcript_rows(frame)[0], format!("  {}", TURN[0].1));
    });
}

#[test]
fn a_send_is_echoed_and_a_kept_draft_says_why() {
    let mut shell = composing();
    let open = shell.open().expect("a session is open").key.clone();
    let asked = || uniji_tui::Request::Prompt {
        session: open.clone(),
        text: "And the tests?".to_string(),
    };

    press(&mut shell, KeyCode::Enter);
    assert_eq!(shell.take_requests(), [], "a blank draft sends nothing");
    write(&mut shell, "  And the tests? ");
    press(&mut shell, KeyCode::Enter);
    assert_eq!(shell.take_requests(), [asked()]);
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (from, _) = transcript_pane(width);
        let rows = transcript_rows(frame);
        let echo = rows
            .iter()
            .position(|row| row == "  And the tests?")
            .expect("the prompt is echoed");
        assert!(echo > 3, "under the turn before it: {rows:#?}");
        assert_eq!(rows[echo - 1], "");
        let fill = frame.buffer[(from + 2, u16::try_from(echo).expect("short") + 2)].style();
        match colour {
            Colour::Off => assert!(fill.add_modifier.contains(Modifier::REVERSED)),
            _ => assert_eq!(
                fill.bg,
                Some(toned(colour, (0x60, 0xa5, 0xfa), 75, Color::Blue))
            ),
        }
        assert_eq!(composer_rows(frame, 2), [rule(width), AT_REST.to_string()]);
    });

    write(&mut shell, "And then?");
    press(&mut shell, KeyCode::Enter);
    assert_eq!(
        shell.take_requests(),
        [],
        "a second send waits for the first"
    );
    assert_eq!(
        shell.said().as_deref(),
        Some("The prompt before is still being sent")
    );

    shell.sent(&open, Err("the agent is gone".to_string()));
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (from, _) = transcript_pane(width);
        assert_eq!(
            composer_rows(frame, 5),
            [
                rule(width),
                " Not sent: the agent is gone".to_string(),
                " › And the tests?".to_string(),
                String::new(),
                "   And then?".to_string(),
            ],
            "the prompt is back ahead of what was typed since"
        );
        assert_eq!(
            frame.buffer[(from + 1, HEIGHT - 5)].fg,
            toned(colour, (0xf8, 0x71, 0x71), 210, Color::Red)
        );
        assert!(
            !transcript_rows(frame).contains(&"  And the tests?".to_string()),
            "the echo is gone"
        );
    });

    let mut down = composing();
    let mut last_known = session("Terminal client brief", &json!({}));
    last_known.last_known = true;
    down.read(loaded(vec![last_known]));
    write(&mut down, "And the tests?");
    press(&mut down, KeyCode::Enter);
    assert_eq!(down.take_requests(), []);
    assert_eq!(
        down.said().as_deref(),
        Some("local is not reached: send once it is")
    );
}

#[test]
fn a_queued_prompt() {
    let mut shell = composing();
    shell.read(loaded(vec![session(
        "Terminal client brief",
        &json!({"state": "running", "capabilities": {"cancel": {}}}),
    )]));
    let open = shell.open().expect("a session is open").key.clone();
    write(&mut shell, "And the tests?");
    press(&mut shell, KeyCode::Enter);
    write(&mut shell, "Then the docs");
    press(&mut shell, KeyCode::Enter);
    assert_eq!(
        shell.take_requests(),
        [],
        "a turn that takes no message holds the prompt until it ends"
    );
    assert_eq!(shell.queued(), Some("And the tests?\n\nThen the docs"));
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (from, _) = transcript_pane(width);
        assert_eq!(
            composer_rows(frame, 3),
            [
                rule(width),
                " queued · And the tests?  Then the docs".to_string(),
                AT_REST.to_string(),
            ],
            "on one line between the rule and the draft"
        );
        assert_eq!(
            frame.buffer[(from + 1, HEIGHT - 3)].fg,
            toned(colour, (0xa3, 0xa3, 0xa3), 248, Color::DarkGray)
        );
        let footer = frame.rows().last().expect("a footer").clone();
        assert!(footer.contains("^X cancel"), "offered: {footer}");
        assert_eq!(
            footer.contains("^X cancel  ^B take back"),
            width > 80,
            "both are offered where both fit: {footer}"
        );
    });

    write(&mut shell, "typed since");
    shell.press(KeyEvent::new(KeyCode::Char('b'), KeyModifiers::CONTROL));
    assert_eq!(shell.queued(), None);
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        assert_eq!(
            composer_rows(frame, 6),
            [
                rule(width),
                " › And the tests?".to_string(),
                String::new(),
                "   Then the docs".to_string(),
                String::new(),
                "   typed since".to_string(),
            ],
            "taken back ahead of what was typed since"
        );
        let footer = frame.rows().last().expect("a footer").clone();
        assert!(!footer.contains("take back"), "nothing is queued: {footer}");
    });

    press(&mut shell, KeyCode::Enter);
    shell.press(KeyEvent::new(KeyCode::Char('x'), KeyModifiers::CONTROL));
    assert_eq!(shell.take_requests(), [uniji_tui::Request::Cancel(open)]);
    assert_eq!(shell.queued(), None, "a cancel takes the queue back");
    assert_eq!(
        shell
            .draft()
            .map(|draft| draft.text().to_string())
            .as_deref(),
        Some("And the tests?\n\nThen the docs\n\ntyped since")
    );
}

#[test]
fn an_echo_gives_way_to_the_transcripts_entry() {
    let mut shell = composing();
    let open = shell.open().expect("a session is open").key.clone();
    write(&mut shell, "And the tests?");
    press(&mut shell, KeyCode::Enter);
    let echoes = |shell: &Shell| {
        transcript_rows(&drawn(shell, 80, HEIGHT, Capabilities::FLOOR))
            .iter()
            .filter(|row| row.contains("And the tests?"))
            .count()
    };
    assert_eq!(echoes(&shell), 1);

    let read: Transcript = [
        message(1, 0, TURN[0].0, TURN[0].1),
        message(2, 0, TURN[1].0, TURN[1].1),
        turn_end(3, 0, "end_turn"),
        message(4, 1, "user_message", "And the tests?"),
    ]
    .iter()
    .map(|sent| serde_json::from_value::<TranscriptEntry>(sent.clone()).expect("decodes"))
    .collect();
    shell.read_open(Some((open.clone(), Opened::Loaded(Arc::new(read)))));
    assert_eq!(
        echoes(&shell),
        1,
        "the entry is drawn, and no echo beside it"
    );
    assert!(shell.sending());
    shell.sent(&open, Ok(()));
    assert!(!shell.sending());
    assert_eq!(echoes(&shell), 1);
    assert_eq!(shell.said(), None);
}

fn listed_entry(name: &str, browsable: bool) -> uniji_protocol::directory::DirectoryEntry {
    uniji_protocol::directory::DirectoryEntry {
        name: name.to_string(),
        path: std::path::Path::new("/work/uniji").join(name),
        browsable,
        is_repo_root: None,
    }
}

/// The one directory `shell` asked its backend to list, and the token its
/// answer carries.
fn asked(shell: &mut Shell) -> (std::path::PathBuf, u64) {
    match shell.take_requests().as_slice() {
        [
            uniji_tui::Request::List {
                backend,
                path,
                token,
            },
        ] => {
            assert_eq!(backend, &LOCAL.into());
            (path.clone(), *token)
        }
        other => panic!("one listing is asked for: {other:?}"),
    }
}

#[test]
fn an_at_word_lists_the_paths_it_completes() {
    let entry = listed_entry;
    let browsable = || Reading {
        browsable: [LOCAL.into()].into(),
        ..loaded(vec![session("Terminal client brief", &json!({}))])
    };

    let mut shell = composing();
    write(&mut shell, "@s");
    assert_eq!(
        shell.take_requests(),
        [],
        "a backend that lists no directory completes nothing"
    );
    assert!(shell.completion().is_none());

    let mut shell = composing();
    shell.read(browsable());
    write(&mut shell, "see @s");
    let (path, token) = asked(&mut shell);
    assert_eq!(path, std::path::Path::new("/work/uniji"));
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        assert_eq!(
            composer_rows(frame, 3),
            [
                "   reading…".to_string(),
                rule(width),
                " › see @s".to_string()
            ]
        );
        assert_eq!(
            frame.rows().last().expect("a footer"),
            &padded(" up/down move  tab take  esc close", width)
        );
    });

    shell.listed(
        token,
        Some(vec![
            entry("src", true),
            entry("Shell.md", false),
            entry("notes.md", false),
            entry("sessions.rs", false),
        ]),
    );
    press(&mut shell, KeyCode::Down);
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (from, _) = transcript_pane(width);
        assert_eq!(
            composer_rows(frame, 5),
            [
                "   src/".to_string(),
                " › Shell.md".to_string(),
                "   sessions.rs".to_string(),
                rule(width),
                " › see @s".to_string(),
            ]
        );
        let selected = frame.buffer[(from + 3, HEIGHT - 5)].style();
        assert!(selected.add_modifier.contains(Modifier::REVERSED));
        assert_eq!(
            selected.fg,
            Some(toned(colour, (0x60, 0xa5, 0xfa), 75, Color::Blue))
        );
        assert_eq!(
            frame.cursor,
            Position::new(from + 3 + 6, HEIGHT - 2),
            "the cursor stays in the draft"
        );
    });

    a_list_with_no_path_says_why(&mut shell);
}

fn a_list_with_no_path_says_why(shell: &mut Shell) {
    write(shell, "q");
    assert_eq!(shell.take_requests(), [], "the directory is read once");
    let none = drawn(shell, 80, HEIGHT, Capabilities::FLOOR);
    assert_eq!(composer_rows(&none, 3)[0], "   no path by that name");

    press(shell, KeyCode::Backspace);
    press(shell, KeyCode::Tab);
    assert_eq!(
        shell.draft().map(|draft| draft.text().to_string()),
        Some("see @src/".to_string())
    );
    let (path, token) = asked(shell);
    assert_eq!(path, std::path::Path::new("/work/uniji/src"));
    shell.listed(token, None);
    let refused = drawn(shell, 80, HEIGHT, Capabilities::FLOOR);
    assert_eq!(composer_rows(&refused, 3)[0], "   no path can be read here");

    press(shell, KeyCode::Esc);
    let closed = drawn(shell, 80, HEIGHT, Capabilities::FLOOR);
    assert_eq!(
        composer_rows(&closed, 2),
        [rule(80), " › see @src/".to_string()]
    );
    assert_eq!(
        closed.rows().last().expect("a footer"),
        &transcript_footer(80)
    );
}

fn advertised(commands: &[(&str, &str)]) -> Vec<uniji_protocol::entry::v2::AvailableCommand> {
    commands
        .iter()
        .map(|(name, description)| {
            serde_json::from_value(json!({
                "type": "command", "name": name, "description": description,
            }))
            .expect("decodes")
        })
        .collect()
}

#[test]
fn the_command_menu() {
    let mut shell = composing();
    let open = shell.open().expect("a session is open").key.clone();
    shell.read_commands(Some((
        open,
        advertised(&[
            ("compact", "Summarise the conversation"),
            ("review", "Review the changes"),
            ("$review-pr", "Review a pull request"),
            ("rewind", "Go back to an earlier prompt"),
        ]),
    )));
    write(&mut shell, "/");
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (from, _) = transcript_pane(width);
        assert_eq!(
            composer_rows(frame, 5),
            [
                " › /compact  Summarise the conversation".to_string(),
                "   /review  Review the changes".to_string(),
                "   /rewind  Go back to an earlier prompt".to_string(),
                rule(width),
                " › /".to_string(),
            ]
        );
        let selected = frame.buffer[(from + 3, HEIGHT - 6)].style();
        assert!(selected.add_modifier.contains(Modifier::REVERSED));
        assert_eq!(
            selected.fg,
            Some(toned(colour, (0x60, 0xa5, 0xfa), 75, Color::Blue))
        );
        assert_eq!(
            frame.cursor,
            Position::new(from + 4, HEIGHT - 2),
            "the cursor stays in the draft"
        );
        assert_eq!(
            frame.rows().last().expect("a footer"),
            &padded(" up/down move  tab take  esc close", width)
        );
    });

    write(&mut shell, "re");
    press(&mut shell, KeyCode::Down);
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        assert_eq!(
            composer_rows(frame, 4),
            [
                "   /review  Review the changes".to_string(),
                " › /rewind  Go back to an earlier prompt".to_string(),
                rule(width),
                " › /re".to_string(),
            ]
        );
    });

    press(&mut shell, KeyCode::Esc);
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        assert_eq!(composer_rows(frame, 2), [rule(width), " › /re".to_string()]);
        assert_eq!(
            frame.rows().last().expect("a footer"),
            &transcript_footer(width)
        );
    });

    press_all(
        &mut shell,
        &[KeyCode::Backspace, KeyCode::Backspace, KeyCode::Backspace],
    );
    write(&mut shell, "$");
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        assert_eq!(
            composer_rows(frame, 3),
            [
                " › $review-pr  Review a pull request".to_string(),
                rule(width),
                " › $".to_string(),
            ]
        );
    });

    press(&mut shell, KeyCode::Tab);
    assert!(shell.menu().is_none());
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        assert_eq!(
            composer_rows(frame, 2),
            [rule(width), " › $review-pr".to_string()]
        );
    });
}

/// The frame `shell` draws once its list is at the front.
fn list_at_the_front(shell: &Shell, width: u16) -> Vec<String> {
    list_frame(shell, width, Capabilities::FLOOR.colour).rows()
}

/// `shell` with the list brought to the front, drawn at `colour`.
fn list_frame(shell: &Shell, width: u16, colour: Colour) -> Frame {
    let mut front = shell.clone();
    if front.front() == Pane::Transcript {
        front.run(Action::Sessions);
    }
    let capabilities = Capabilities {
        colour,
        background: Some(Ground::Dark),
        ..Capabilities::FLOOR
    };
    drawn(&front, width, HEIGHT, capabilities)
}

#[test]
fn a_start_heads_its_section() {
    let backend = || {
        vec![starting_backend(
            false,
            vec![AdvertisedAgent::new("codex", "codex-acp")],
        )]
    };
    let working = session(
        "Terminal client brief",
        &json!({"state": "running", "updatedAt": NOW - 10_000}),
    );
    let mut shell = Shell::launched_in("/home/someone/src/uniji".into());
    shell.read(Reading {
        backends: backend(),
        ..loaded(vec![working.clone()])
    });

    write(&mut shell, "Fix the flaky test");
    assert!(
        shell.drafting_a_session(),
        "a letter typed with nothing open drafts a new session"
    );
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        let (from, pane) = transcript_pane(width);
        let rows = frame.rows();
        assert_eq!(cut(&rows[0], from, pane), padded(" New session", pane));
        assert_eq!(
            cut(&rows[2], from, pane),
            padded(" local · codex · ~/src/uniji", pane)
        );
        assert_eq!(
            composer_rows(frame, 2),
            [rule(width), " › Fix the flaky test".to_string()]
        );
    });

    press(&mut shell, KeyCode::Enter);
    let start = shell
        .take_start()
        .expect("the first prompt asks for a start");
    let list = list_at_the_front;
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (from, pane) = transcript_pane(width);
        let rows = frame.rows();
        assert_eq!(cut(&rows[0], from, pane), padded(" New session", pane));
        assert_eq!(
            transcript_rows(frame)[..3],
            ["  Fix the flaky test", "", " Starting…"]
        );
        assert_eq!(composer_rows(frame, 1), [AT_REST]);

        let columns = if width < BESIDE { width } else { LIST };
        let listed = [
            " uniji".to_string(),
            String::new(),
            " Working 2".to_string(),
            " ○ New session".to_string(),
            "   starting · Fix the flaky test".to_string(),
            ended("›● Terminal client brief", "now", columns),
            "   uniji".to_string(),
        ];
        let list = list(&shell, width);
        assert_lists(&list, &listed, columns);
        if width >= BESIDE {
            assert_eq!(
                list_frame(&shell, width, colour).buffer[(1, 3)].fg,
                toned(colour, (0x22, 0xd3, 0xee), 45, Color::Cyan),
                "a start's lamp is a working one"
            );
        }
    });

    shell.started(&start, Err("cwd is not a git repository".to_string()));
    a_refused_start_says_why(&shell);

    assert!(shell.offers(Action::RecoverStart));
    shell.run(Action::RecoverStart);
    assert!(!shell.offers(Action::RecoverStart));
    let recovered = drawn(&shell, 80, HEIGHT, Capabilities::FLOOR);
    assert_eq!(
        composer_rows(&recovered, 2),
        [rule(80), " › Fix the flaky test".to_string()]
    );
    assert!(
        !list(&shell, 80)
            .iter()
            .any(|row| row.contains("New session"))
    );
}

fn a_refused_start_says_why(shell: &Shell) {
    let list = list_at_the_front;
    at_every_width_and_depth(shell, HEIGHT, false, |width, colour, frame| {
        let (from, _) = transcript_pane(width);
        assert_eq!(
            transcript_rows(frame)[..3],
            [
                "  Fix the flaky test",
                "",
                " Not started: cwd is not a git repository"
            ]
        );
        assert_eq!(
            frame.buffer[(from + 1, 4)].fg,
            toned(colour, (0xf8, 0x71, 0x71), 210, Color::Red)
        );

        let columns = if width < BESIDE { width } else { LIST };
        let refused = "   not started · cwd is not a git repository";
        let listed = [
            " uniji".to_string(),
            String::new(),
            " Needs you 1".to_string(),
            " ○ New session".to_string(),
            refused.to_string(),
            String::new(),
            " Working 1".to_string(),
            ended("›● Terminal client brief", "now", columns),
            "   uniji".to_string(),
        ];
        assert_lists(&list(shell, width), &listed, columns);
        if width >= BESIDE {
            assert_eq!(
                list_frame(shell, width, colour).buffer[(3, 4)].fg,
                toned(colour, (0xf8, 0x71, 0x71), 210, Color::Red),
                "why it was not started is said in the failure role"
            );
        }
    });
}

const READ_FILE: &str = "/work/uniji/crates/uniji-tui/src/lib.rs";
const READ_SHOWN: &str = "crates/uniji-tui/src/lib.rs";

fn read_a_file() -> [Value; 3] {
    [
        message(1, 0, "user_message", "Read the crate"),
        call(
            2,
            0,
            &json!({"kind": "read", "title": "Read lib.rs", "locations": [{"path": READ_FILE}]}),
        ),
        turn_end(3, 0, "end_turn"),
    ]
}

#[test]
fn a_path_is_an_osc8_link() {
    let shell = reading(&read_a_file(), Level::Detailed);
    let linked = format!("\u{1b}]8;;file://{READ_FILE}\u{1b}\\{READ_SHOWN}\u{1b}]8;;\u{1b}\\");
    let wide = std::num::NonZeroU16::new(27).expect("not zero");
    let answered = Capabilities {
        hyperlinks: true,
        ..Capabilities::FLOOR
    };
    at_every_width_and_depth_of(&shell, HEIGHT, answered, |width, _, frame| {
        let (from, _) = transcript_pane(width);
        let content = frame.buffer.content();
        let at = content
            .iter()
            .position(|cell| cell.symbol() == linked)
            .unwrap_or_else(|| panic!("{width} columns: no link in {:?}", frame.rows()));
        let (x, _) = frame.buffer.pos_of(at);
        assert_eq!(x, from + 5, "the link opens where the path starts");
        assert_eq!(
            content[at].diff_option,
            CellDiffOption::ForcedWidth(wide),
            "the cells after it are its own"
        );
    });

    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        assert!(!frame.text().contains('\u{1b}'), "{width} columns");
        let path = format!("   ≡ {READ_SHOWN}");
        assert!(
            transcript_rows(frame).contains(&path),
            "plain where the terminal draws no link: {:?}",
            transcript_rows(frame)
        );
    });

    let mut elsewhere = session("Terminal client brief", &json!({}));
    elsewhere.key.backend = "studio".into();
    let mut remote = Shell::new();
    remote.read(loaded(vec![elsewhere]));
    press(&mut remote, KeyCode::Enter);
    let open = remote.open().expect("a session is open").key.clone();
    let read: Transcript = read_a_file()
        .iter()
        .map(|sent| serde_json::from_value::<TranscriptEntry>(sent.clone()).expect("decodes"))
        .collect();
    remote.read_open(Some((open, Opened::Loaded(Arc::new(read)))));
    remote.run(Action::Level);
    remote.run(Action::Level);
    at_every_width_and_depth_of(&remote, HEIGHT, answered, |width, _, frame| {
        assert!(
            !frame.text().contains('\u{1b}'),
            "{width} columns: a file on another host is not this one's to open"
        );
    });
}

#[test]
fn copy_without_osc52_offers_the_pager() {
    let answer = "The merge keeps a down link's rows.";
    let mut shell = reading(
        &[
            message(1, 0, "user_message", "Explain the merge"),
            message(2, 0, "agent_message", answer),
            turn_end(3, 0, "end_turn"),
        ],
        Level::Minimal,
    );
    shell.run(Action::CopyBlock);
    let copied = shell.take_copy().expect("the newest block");
    assert_eq!(copied, answer);
    shell.copied(copied.clone(), false);

    let said = " Could not reach the clipboard: ^E opens the block in the pager";
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (from, pane) = transcript_pane(width);
        let rows = frame.rows();
        let line = rows
            .iter()
            .position(|row| cut(row, from, pane).trim_end() == said)
            .unwrap_or_else(|| panic!("{width} columns: {rows:?}"));
        assert_eq!(
            frame.buffer[(from + 1, u16::try_from(line).expect("a row"))].fg,
            toned(colour, (0xf8, 0x71, 0x71), 210, Color::Red)
        );
        let block = rows
            .iter()
            .find(|row| row.contains(answer))
            .unwrap_or_else(|| panic!("{width} columns: {rows:?}"));
        assert_eq!(
            cut(block, from, 2),
            "│T",
            "the cursor marks the block it copied"
        );
    });

    shell.run(Action::Pager);
    assert_eq!(
        shell.take_page(),
        Some(copied),
        "the pager is offered the block"
    );
}

#[test]
fn the_transcript_search_is_drawn_under_the_title() {
    let mut shell = reading(
        &[
            message(1, 0, "user_message", "Explain the merge"),
            message(2, 0, "agent_message", "The merge keeps a down link's rows."),
            turn_end(3, 0, "end_turn"),
        ],
        Level::Minimal,
    );
    shell.run(Action::SearchTranscript);
    for typed in "merge".chars() {
        press(&mut shell, KeyCode::Char(typed));
    }
    assert_eq!(shell.found(), Some((2, 2)));
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        let (from, pane) = transcript_pane(width);
        let rows = frame.rows();
        assert_eq!(
            cut(&rows[1], from, pane),
            ended(" Find: merge", "2/2", pane),
            "{width} columns"
        );
        assert_eq!(
            frame.cursor,
            Position::new(from + 12, 1),
            "the cursor sits where the next typed letter lands"
        );
        assert_eq!(
            rows.last().expect("a footer"),
            &padded(" up/down hits  enter earlier  esc close", width)
        );
    });

    press(&mut shell, KeyCode::Char('z'));
    let frame = drawn(&shell, 80, HEIGHT, Capabilities::FLOOR);
    assert_eq!(frame.rows()[1], ended(" Find: mergez", "no match", 80));
}

/// Two settled turns of a session that forks and rewinds, at the front.
fn forking_and_rewinding() -> Shell {
    let mut shell = reading(
        &[
            message(1, 0, "user_message", "Explain the merge"),
            message(2, 0, "agent_message", "The merge keeps a down link's rows."),
            turn_end(3, 0, "end_turn"),
            message(4, 1, "user_message", "And the tests?"),
            message(5, 1, "agent_message", "They start a daemon."),
            turn_end(6, 1, "end_turn"),
        ],
        Level::Minimal,
    );
    shell.read(loaded(vec![session(
        "Terminal client brief",
        &json!({"capabilities": {
            "fork": {"history": ["verbatim"]},
            "rewind": {"modes": ["conversation", "both"], "duringTurn": "stop"},
        }}),
    )]));
    shell
}

#[test]
fn the_cursor_on_a_prompt() {
    let mut shell = forking_and_rewinding();
    shell.run(Action::BlockAbove);
    assert_eq!(
        shell.under_cursor().as_deref(),
        Some("They start a daemon.")
    );
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        assert_eq!(
            frame.rows().last().expect("a footer"),
            &transcript_footer(width),
            "what the agent said is neither forked from nor rewound to"
        );
    });

    shell.run(Action::BlockAbove);
    let marked = "│ And the tests?";
    let offered = ["  ^R rewind", "  ^K fork"];
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        let rows = transcript_rows(frame);
        assert!(
            rows.contains(&marked.to_string()),
            "{width} columns: {rows:#?}"
        );
        assert!(
            rows.contains(&"  Explain the merge".to_string()),
            "{rows:#?}"
        );
        let footer = frame.rows().last().expect("a footer").clone();
        assert_eq!(footer, transcript_footer_hinting(&offered, width));
        assert_eq!(
            footer.contains("^R rewind"),
            width > 80,
            "{width} columns: {footer}"
        );
        assert_eq!(
            footer.contains("^K fork"),
            width > 80,
            "{width} columns: {footer}"
        );
        assert_eq!(composer_rows(frame, 2), [rule(width), AT_REST.to_string()]);
    });

    shell.run(Action::Rewind);
    assert_eq!(shell.take_requests(), [], "nothing is asked before Enter");
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (from, _) = transcript_pane(width);
        assert_eq!(
            composer_rows(frame, 3),
            [
                rule(width),
                " Enter rewinds, files too · ^R keeps them · Esc cancels".to_string(),
                " › And the tests?".to_string(),
            ]
        );
        assert_eq!(
            frame.buffer[(from + 1, HEIGHT - 3)].fg,
            toned(colour, (0xa3, 0xa3, 0xa3), 248, Color::DarkGray)
        );
        assert_eq!(
            frame.cursor,
            Position::new(from + 3 + 14, HEIGHT - 2),
            "the next letter lands after the prompt's text"
        );
        let rows = frame.rows();
        let rows = &rows[2..rows.len() - 4];
        assert!(
            rows.iter().any(|row| cut(row, from, 16) == marked),
            "the cursor stays on the prompt: {rows:#?}"
        );
    });

    press(&mut shell, KeyCode::Esc);
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        assert_eq!(
            composer_rows(frame, 2),
            [rule(width), AT_REST.to_string()],
            "Escape takes the rewind back"
        );
    });
}

#[test]
fn a_fork_is_said_while_it_is_made() {
    let mut shell = forking_and_rewinding();
    let open = shell.open().expect("a session is open").key.clone();
    shell.run(Action::BlockAbove);
    shell.run(Action::BlockAbove);
    shell.run(Action::Fork);
    assert_eq!(
        shell.take_requests(),
        [uniji_tui::Request::Fork {
            session: open,
            message: "m4".to_string(),
            prompt: None,
        }],
        "a fork that copies the chat is asked for at once"
    );
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        assert_eq!(
            composer_rows(frame, 3),
            [
                rule(width),
                " Forking with a copy of the chat up to this prompt…".to_string(),
                " › And the tests?".to_string(),
            ]
        );
        assert_eq!(
            frame.rows().last().expect("a footer"),
            &transcript_footer(width),
            "neither is offered while the fork is made"
        );
    });
}

/// A session open on one prompt, its turn waiting on the asks `pending` lists
/// in the shape `_sh.uniji/session/open` answers with.
fn asking(pending: &Value) -> Shell {
    let mut shell = Shell::new();
    shell.read(loaded(vec![session(
        "Terminal client brief",
        &json!({"state": "requires_action"}),
    )]));
    press(&mut shell, KeyCode::Enter);
    let open = shell.open().expect("a session is open").key.clone();
    let read: Transcript = [message(1, 0, TURN[0].0, TURN[0].1)]
        .iter()
        .map(|sent| serde_json::from_value::<TranscriptEntry>(sent.clone()).expect("decodes"))
        .collect();
    let asks = Asks::opened(&open.id, pending, &read);
    shell.read_open(Some((open.clone(), Opened::Loaded(Arc::new(read)))));
    shell.read_asks(Some((open, asks)));
    shell
}

fn permission(id: &str, title: &str) -> Value {
    json!({
        "sessionId": "terminal-client-brief", "permissionId": id, "title": title,
        "options": [
            {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
            {"optionId": "always", "name": "Always allow", "kind": "allow_always"},
            {"optionId": "reject", "name": "Reject", "kind": "reject_once"},
        ],
    })
}

/// The card's rows over a composer at rest, cut to the pane.
fn card_rows(frame: &Frame, count: usize) -> Vec<String> {
    let mut rows = composer_rows(frame, count + COMPOSER_AT_REST);
    rows.truncate(count);
    rows
}

#[test]
fn the_permission_card() {
    let mut shell = asking(&json!({
        "pendingPermissions": [permission("p-1", "Write src/main.rs")],
    }));
    let options = "   Allow · Always allow, which the agent remembers · Reject";
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (from, pane) = transcript_pane(width);
        assert_eq!(
            card_rows(frame, 3),
            [
                rule(width),
                ended(" ? Write src/main.rs", "tab to choose", pane)
                    .trim_end()
                    .to_string(),
                options.to_string(),
            ]
        );
        let card = HEIGHT - 1 - u16::try_from(COMPOSER_AT_REST).expect("short") - 2;
        assert_eq!(
            frame.buffer[(from + 1, card)].fg,
            toned(colour, (0xfb, 0xbf, 0x24), 214, Color::Yellow),
            "the mark takes the attention role"
        );
        assert_eq!(composer_rows(frame, 2), [rule(width), AT_REST.to_string()]);
        assert_eq!(
            frame.cursor,
            Position::new(from + 3, HEIGHT - 2),
            "the composer keeps the keyboard"
        );
        assert_eq!(
            frame.rows().last().expect("a footer"),
            &transcript_footer(width)
        );
        assert_eq!(transcript_rows(frame)[0], format!("  {}", TURN[0].1));
    });

    press(&mut shell, KeyCode::Tab);
    press(&mut shell, KeyCode::Tab);
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (from, pane) = transcript_pane(width);
        assert_eq!(
            card_rows(frame, 2),
            [
                ended(" ? Write src/main.rs", "enter to answer", pane)
                    .trim_end()
                    .to_string(),
                options.to_string(),
            ]
        );
        let chosen = frame.buffer[(from + 11, HEIGHT - 4)].style();
        assert!(chosen.add_modifier.contains(Modifier::REVERSED));
        assert_eq!(
            chosen.fg,
            Some(toned(colour, (0x60, 0xa5, 0xfa), 75, Color::Blue))
        );
        assert!(
            !frame.buffer[(from + 3, HEIGHT - 4)]
                .style()
                .add_modifier
                .contains(Modifier::REVERSED),
            "only the option chosen is"
        );
    });
    assert_eq!(shell.take_requests(), [], "choosing answers nothing");

    let several = asking(&json!({
        "pendingPermissions": [permission("p-1", ""), permission("p-2", "Run the tests")],
    }));
    at_every_width_and_depth(&several, HEIGHT, false, |width, _, frame| {
        let (_, pane) = transcript_pane(width);
        assert_eq!(
            card_rows(frame, 2)[0],
            ended(
                " ? The agent asks to go on, and names nothing",
                "2 waiting · tab to choose",
                pane
            )
            .trim_end()
        );
    });
}

#[test]
fn a_question() {
    let question = json!({
        "sessionId": "terminal-client-brief", "elicitationId": "q-1", "mode": "form",
        "message": "A few questions before I continue",
        "requestedSchema": {"type": "object", "properties": {
            "question_0": {"type": "string", "title": "Store", "description": "Which store?",
                           "oneOf": [{"const": "Postgres", "title": "Postgres"},
                                     {"const": "SQLite", "title": "SQLite"}]},
            "question_0_custom": {"type": "string", "title": "Other",
                                  "_meta": {"sh.uniji/property": {"freeTextFor": "question_0"}}},
            "question_1": {"type": "array", "title": "Cache", "description": "Which cache?",
                           "items": {"anyOf": [{"const": "Redis", "title": "Redis"},
                                               {"const": "None", "title": "None"}]}},
        }, "required": ["question_1"]},
    });
    let mut shell = asking(&json!({"pendingElicitations": [question]}));
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        let (_, pane) = transcript_pane(width);
        let mut card = vec![
            rule(width),
            ended(
                " ? A few questions before I continue",
                "tab to choose",
                pane,
            )
            .trim_end()
            .to_string(),
            "   Store: Which store? (1 of 2)".to_string(),
        ];
        let items = "   [ ] Postgres · [ ] SQLite · The draft as your own answer · Next · Dismiss";
        if items.chars().count() < usize::from(pane) {
            card.push(items.to_string());
        } else {
            card.push(
                "   [ ] Postgres · [ ] SQLite · The draft as your own answer · Next".to_string(),
            );
            card.push("   Dismiss".to_string());
        }
        assert_eq!(card_rows(frame, card.len()), card);
    });

    write(&mut shell, "DuckDB");
    for _ in 0..3 {
        press(&mut shell, KeyCode::Tab);
    }
    press(&mut shell, KeyCode::Enter);
    assert_eq!(shell.draft().expect("a composer").text(), "");
    press(&mut shell, KeyCode::BackTab);
    press(&mut shell, KeyCode::BackTab);
    press(&mut shell, KeyCode::Enter);
    assert_eq!(
        shell.take_requests(),
        [],
        "a required question is unanswered"
    );
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (from, pane) = transcript_pane(width);
        let card = [
            ended(
                " ? A few questions before I continue",
                "enter to answer",
                pane,
            )
            .trim_end()
            .to_string(),
            "   Cache: Which cache? (2 of 2)".to_string(),
            "   Answer Cache first".to_string(),
            "   [ ] Redis · [ ] None · Back · Submit · Dismiss".to_string(),
        ];
        assert_eq!(card_rows(frame, card.len()), card);
        assert_eq!(
            frame.buffer[(from + 3, HEIGHT - 5)].fg,
            toned(colour, (0xa3, 0xa3, 0xa3), 248, Color::DarkGray)
        );
    });
}

fn choice(value: &str, name: &str) -> SessionConfigSelectOption {
    SessionConfigSelectOption::new(value, name)
}

/// A mode, a model in two groups with one recommended, a thinking level, and
/// two options the footer does not name.
fn agent_options(model: &str) -> Vec<SessionConfigOption> {
    vec![
        SessionConfigOption::boolean("fast", "Fast mode", false)
            .category(SessionConfigOptionCategory::ModelConfig),
        SessionConfigOption::select(
            "mode",
            "Mode",
            "plan",
            vec![choice("normal", "Normal"), choice("plan", "Plan")],
        )
        .category(SessionConfigOptionCategory::Mode),
        SessionConfigOption::select(
            "model",
            "Model",
            "large",
            vec![
                SessionConfigSelectGroup::new(
                    "current",
                    "Current",
                    vec![
                        session_options::marked_recommended(choice("standard", "Standard")),
                        choice("large", model),
                    ],
                ),
                SessionConfigSelectGroup::new("older", "Older", vec![choice("lite", "Lite")]),
            ],
        )
        .category(SessionConfigOptionCategory::Model),
        SessionConfigOption::select(
            "effort",
            "Effort",
            "high",
            vec![choice("low", "Low"), choice("high", "High")],
        )
        .category(SessionConfigOptionCategory::ThoughtLevel),
        SessionConfigOption::select(
            "style",
            "Output style",
            "concise",
            vec![
                choice("concise", "Concise"),
                choice("explanatory", "Explanatory"),
            ],
        ),
    ]
}

/// A session open on one turn, the model named `model`.
fn controlled(model: &str) -> Shell {
    let mut shell = composing();
    let open = shell.open().expect("a session is open").key.clone();
    shell.read_options(Some((open, agent_options(model))));
    shell
}

const NAMED: &str = "Plan · Large · High";
const LIST_HINTS: [&str; 7] = [
    "^P palette",
    "^N new",
    "^F search",
    "^A archive",
    "^L pin",
    "^C quit",
    "shift+tab next mode",
];
const TRANSCRIPT_HINTS: [&str; 13] = [
    NOBODY_WAITS,
    "^P palette",
    "^N new",
    "^L pin",
    "^O level",
    "^G editor",
    "^C quit",
    "^S find",
    "^Y copy",
    "^E pager",
    "^U above",
    "^D below",
    "shift+tab next mode",
];

/// The footer `width` wide: as many of `hints` as fit whole beside `named`,
/// which ends it.
fn footer_beside(hints: &[&str], named: &str, width: u16) -> String {
    let inner = usize::from(width) - 2;
    let room = inner - named.chars().count() - 2;
    let mut left = String::new();
    for hint in hints {
        let gap = if left.is_empty() { "" } else { "  " };
        if left.chars().count() + gap.len() + hint.chars().count() > room {
            break;
        }
        left.push_str(gap);
        left.push_str(hint);
    }
    let gap = inner - left.chars().count() - named.chars().count();
    format!(" {left}{}{named} ", " ".repeat(gap))
}

#[test]
fn who_waits_and_a_long_model_share_the_floor() {
    let long = "Large, with a context of a million";
    let mut shell = controlled(long);
    let mut rows = shell.reading().rows().to_vec();
    rows.push(session(
        "Review the plan",
        &json!({"needsUser": "review the plan", "updatedAt": NOW - MINUTE}),
    ));
    rows.push(session(
        "Why the gate waits",
        &json!({"unreadSince": NOW, "updatedAt": NOW - 2 * MINUTE}),
    ));
    shell.read(loaded(rows));
    let footer = drawn(&shell, FLOOR.width, FLOOR.height, Capabilities::FLOOR)
        .rows()
        .pop()
        .expect("a footer");
    assert_eq!(footer.chars().count(), usize::from(FLOOR.width));
    assert!(footer.starts_with(" ← 1 needs you · 1 unread"), "{footer}");
    assert!(
        footer.trim_end().ends_with("Plan"),
        "the model gives way: {footer}"
    );
}

#[test]
fn the_footer_names_mode_model_and_level() {
    let mut shell = controlled("Large");
    assert_eq!(shell.controls(), ["Plan", "Large", "High"]);
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        assert_eq!(
            frame.rows().pop().expect("a footer"),
            footer_beside(&TRANSCRIPT_HINTS, NAMED, width)
        );
        let named = width - 1 - 19;
        assert_eq!(
            frame.buffer[(named, HEIGHT - 1)].fg,
            toned(colour, (0x4a, 0xde, 0x80), 78, Color::Green),
            "a guarded mode takes the added role"
        );
        assert_eq!(
            frame.buffer[(named + 5, HEIGHT - 1)].fg,
            toned(colour, (0x5e, 0x5e, 0x5e), 59, Color::DarkGray),
            "the separator takes the ghost role"
        );
    });

    shell.run(Action::Sessions);
    assert_eq!(shell.front(), Pane::List);
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        assert_eq!(
            frame.rows().pop().expect("a footer"),
            footer_beside(&LIST_HINTS, NAMED, width),
            "the open session's are named with the list at the front"
        );
    });

    let floor = |shell: &Shell| {
        drawn(shell, FLOOR.width, FLOOR.height, Capabilities::FLOOR)
            .rows()
            .pop()
            .expect("a footer")
    };
    let shell = controlled("Large");
    assert_eq!(
        floor(&shell),
        footer_beside(&TRANSCRIPT_HINTS, NAMED, FLOOR.width),
        "at the floor the hints give way, from the last"
    );
    let long = "Large, with a context of a million";
    let shell = controlled(long);
    assert_eq!(
        floor(&shell),
        footer_beside(&TRANSCRIPT_HINTS, "Plan", FLOOR.width),
        "a name that does not fit whole beside who waits and the palette's hint gives way, from the last"
    );
}

#[test]
fn a_chooser_lists_an_options_choices() {
    let mut shell = controlled("Large");
    assert!(
        shell.offered().contains(&Action::Model),
        "an option with a choice to make is offered"
    );
    shell.run(Action::Model);
    assert!(shell.choosing());
    let boxed = |left: &str, right: &str| {
        let gap = 58 - left.chars().count() - right.chars().count();
        format!("│{left}{}{right}│", " ".repeat(gap))
    };
    let chooser_footer = ["up/down move", "enter set", "esc close"];
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        let rows = frame.rows();
        let margin = usize::from((width - 60) / 2);
        let expected = [
            format!("┌ Model {}┐", "─".repeat(51)),
            boxed("", ""),
            boxed(" Current", ""),
            boxed("  Standard", "recommended "),
            boxed("> Large", "current "),
            boxed(" Older", ""),
            boxed("  Lite", ""),
            format!("└{}┘", "─".repeat(58)),
        ];
        for (offset, line) in expected.iter().enumerate() {
            let over: String = rows[5 + offset].chars().skip(margin).take(60).collect();
            assert_eq!(&over, line, "{rows:?}");
        }
        assert_eq!(
            rows.last().expect("a footer"),
            &footer_beside(&chooser_footer, NAMED, width)
        );
    });

    write(&mut shell, "li");
    let narrowed = drawn(&shell, 120, HEIGHT, Capabilities::FLOOR);
    let rows: Vec<String> = narrowed
        .rows()
        .iter()
        .map(|row| row.chars().skip(30).take(60).collect())
        .collect();
    assert_eq!(rows[8], boxed(" Older", ""));
    assert_eq!(rows[9], boxed("> Lite", ""));
    assert_eq!(narrowed.cursor, Position::new(30 + 2 + 2, 7));

    press(&mut shell, KeyCode::Esc);
    assert!(!shell.choosing());
    assert!(shell.take_requests().is_empty(), "Escape sets nothing");
}

/// The background work view's rows inside its border, in a window `width` wide.
fn background_rows(frame: &Frame, width: u16) -> (Vec<String>, u16) {
    let (left, wide) = if width < 88 {
        (0, width)
    } else {
        ((width - 76) / 2, 76)
    };
    let rows = frame.rows()[1..usize::from(HEIGHT) - 2]
        .iter()
        .map(|row| cut(row, left + 1, wide - 2))
        .collect();
    (rows, wide - 2)
}

/// A session whose server counts one piece of background work, open on a
/// closed turn holding a read that ended inside it, a build that ended after
/// it and a running `sleep 60`, with accounts for the usage view too.
fn with_background_work() -> Shell {
    let ago = |minutes: u64| NOW - minutes * MINUTE;
    let stamped = |mut entry: Value, recorded: u64, updated: u64| {
        entry["recordedAt"] = json!(recorded);
        entry["updatedAt"] = json!(updated);
        entry
    };
    let entries = [
        stamped(message(1, 0, "user_message", "Build it"), ago(15), 0),
        stamped(
            call(2, 0, &json!({"kind": "read", "title": "README.md"})),
            ago(14),
            ago(14),
        ),
        stamped(
            call(3, 0, &json!({"kind": "execute", "title": "cargo build"})),
            ago(13),
            ago(2),
        ),
        stamped(
            call(
                4,
                0,
                &json!({"kind": "execute", "title": "sleep 60", "status": "in_progress"}),
            ),
            ago(12),
            0,
        ),
        stamped(turn_end(5, 0, "end_turn"), ago(11), 0),
    ];
    let mut shell = Shell::new();
    shell.read(Reading {
        accounts: Some(usage_accounts()),
        ..loaded(vec![session(
            "Terminal client brief",
            &json!({"background": 1}),
        )])
    });
    press(&mut shell, KeyCode::Enter);
    let open = shell.open().expect("a session is open").key.clone();
    let read: Transcript = entries
        .iter()
        .map(|sent| serde_json::from_value::<TranscriptEntry>(sent.clone()).expect("decodes"))
        .collect();
    shell.read_open(Some((open, Opened::Loaded(Arc::new(read)))));
    shell
}

#[test]
fn the_background_list() {
    let mut shell = with_background_work();
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let fold = transcript_rows(frame)
            .into_iter()
            .find(|row| row.contains("steps"))
            .expect("a fold");
        assert_eq!(fold, " › 3 steps · 3m · 1 running", "{width} columns");
        let (from, _) = transcript_pane(width);
        let row = transcript_rows(frame)
            .iter()
            .position(|row| row.contains("steps"))
            .expect("a fold");
        let count = from + u16::try_from(" › 3 steps · 3m · ".chars().count()).expect("fits");
        assert_eq!(
            frame.buffer[(count, u16::try_from(row + 2).expect("short"))].fg,
            toned(colour, (0x22, 0xd3, 0xee), 45, Color::Cyan),
            "{width} columns, {colour:?}"
        );
    });

    shell.run(Action::Usage);
    shell.run(Action::Background);
    assert!(shell.showing_background());
    assert!(
        !shell.showing_usage(),
        "one view has the keyboard at a time"
    );
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        let (rows, inner) = background_rows(frame, width);
        let expected = [
            " 1 running · 1 finished",
            "",
            " $ sleep 60",
            "   shell · running · 12m",
            " $ cargo build",
            "   shell · done · ran 11m",
            "",
            " Running until each one ends. The agent wakes when they report.",
        ]
        .map(|row| padded(row, inner));
        assert_eq!(rows[..expected.len()], expected, "{width} columns");
        assert!(
            rows[expected.len()..]
                .iter()
                .all(|row| row.trim().is_empty()),
            "a call that ended inside its turn is not listed: {rows:#?}"
        );
        assert!(frame.text().contains(" Background work "));
        assert_eq!(
            frame.rows().last().expect("a footer"),
            &padded(" up/down scroll  esc close", width)
        );

        let left = if width < 88 { 0 } else { (width - 76) / 2 };
        let working = toned(colour, (0x22, 0xd3, 0xee), 45, Color::Cyan);
        assert_eq!(frame.buffer[(left + 2, 1)].fg, working, "{colour:?}");
        let state = left + 1 + u16::try_from("   shell · ".chars().count()).expect("fits");
        assert_eq!(frame.buffer[(state, 4)].fg, working, "{colour:?}");
    });

    press(&mut shell, KeyCode::Esc);
    assert!(!shell.showing_background());

    shell.run(Action::Background);
    shell.run(Action::Usage);
    assert!(shell.showing_usage() && !shell.showing_background());
}

#[test]
fn the_footer_counts_who_waits_beside_the_open_session() {
    let mut rows = sessions();
    rows.push(session(
        "Review the plan",
        &json!({"needsUser": "review the plan", "updatedAt": NOW - 30 * MINUTE}),
    ));
    let mut shell = Shell::new();
    shell.read(loaded(rows));
    assert_eq!(shell.window_title(), "2 need you · Uniji");
    press(&mut shell, KeyCode::Down);
    press(&mut shell, KeyCode::Enter);
    let title = "Fix flaky reattach test · 2 need you · Uniji";
    let lead = "← 1 needs you · 1 unread";

    at_every_width_and_depth(&shell, TALL, false, |width, colour, frame| {
        assert_eq!(shell.window_title(), title, "{width} columns, {colour:?}");
        let rows = frame.rows();
        assert_eq!(rows[0], padded(OPEN_TITLE, width));
        assert_eq!(
            rows.last().expect("a footer"),
            &transcript_footer_led(lead, &[], width)
        );
        let footer = frame.buffer.area.height - 1;
        let at = |column: u16| frame.buffer[(column, footer)].fg;
        assert_eq!(
            at(1),
            toned(colour, (0x60, 0xa5, 0xfa), 75, Color::Blue),
            "the key"
        );
        assert_eq!(
            at(3),
            toned(colour, (0xfb, 0xbf, 0x24), 214, Color::Yellow),
            "who needs the reader"
        );
        assert_eq!(
            at(17),
            toned(colour, (0x25, 0x63, 0xeb), 27, Color::Blue),
            "what is unread"
        );
    });

    let mut alone = Shell::new();
    alone.read(loaded(vec![session(
        "Only one",
        &json!({"needsUser": "allow", "updatedAt": NOW - MINUTE}),
    )]));
    press(&mut alone, KeyCode::Enter);
    at_every_width_and_depth(&alone, TALL, false, |width, _, frame| {
        assert_eq!(
            frame.rows().last().expect("a footer"),
            &transcript_footer(width),
            "nobody else waits, so only the key is hinted"
        );
    });
    assert!(!alone.offers(Action::NextWaiting), "nowhere to go");
}

/// What a light terminal shows for `colour` over `ground`: `None` for a colour
/// its theme decides, which the sixteen ANSI colours are.
fn shown_rgb(colour: Color, ground: (u8, u8, u8)) -> Option<(u8, u8, u8)> {
    const CUBE: [u8; 6] = [0, 95, 135, 175, 215, 255];
    match colour {
        Color::Reset => Some(ground),
        Color::Rgb(red, green, blue) => Some((red, green, blue)),
        Color::Indexed(grey @ 232..) => {
            let level = 8 + 10 * (grey - 232);
            Some((level, level, level))
        }
        Color::Indexed(cube @ 16..=231) => {
            let at = usize::from(cube - 16);
            Some((CUBE[at / 36], CUBE[at / 6 % 6], CUBE[at % 6]))
        }
        _ => None,
    }
}

/// WCAG 2's contrast ratio.
fn contrast(one: (u8, u8, u8), other: (u8, u8, u8)) -> f64 {
    let luminance = |(red, green, blue): (u8, u8, u8)| {
        let linear = |channel: u8| {
            let channel = f64::from(channel) / 255.0;
            if channel <= 0.040_45 {
                channel / 12.92
            } else {
                ((channel + 0.055) / 1.055).powf(2.4)
            }
        };
        0.0722f64.mul_add(
            linear(blue),
            0.2126f64.mul_add(linear(red), 0.7152 * linear(green)),
        )
    };
    let (one, other) = (luminance(one), luminance(other));
    (one.max(other) + 0.05) / (one.min(other) + 0.05)
}

/// The cells of `frame` whose ink reads under 4.5:1 against what is behind it, on
/// a terminal whose ground is white and whose default ink is black.
fn unreadable_on_white(frame: &Frame) -> BTreeSet<String> {
    const WHITE: (u8, u8, u8) = (0xff, 0xff, 0xff);
    const BLACK: (u8, u8, u8) = (0, 0, 0);
    let mut unreadable = BTreeSet::new();
    for cell in frame.buffer.content() {
        if cell.symbol().trim().is_empty() {
            continue;
        }
        let reversed = cell.modifier.contains(Modifier::REVERSED);
        let (ink, ground) = if reversed {
            (shown_rgb(cell.bg, WHITE), shown_rgb(cell.fg, BLACK))
        } else {
            (shown_rgb(cell.fg, BLACK), shown_rgb(cell.bg, WHITE))
        };
        let (Some(ink), Some(ground)) = (ink, ground) else {
            continue;
        };
        let ratio = contrast(ink, ground);
        if ratio < 4.5 {
            unreadable.insert(format!("{:?} on {:?} at {ratio:.2}:1", cell.fg, cell.bg));
        }
    }
    unreadable
}

#[test]
fn every_role_reads_on_a_light_terminal() {
    let mut listing = Shell::new();
    listing.read(loaded(sessions()));
    let reply = "The function is one line:\n\n```rust\nshort();\n```\n\nAnd `code` in prose.";
    let mut entries = vec![
        message(1, 0, "user_message", "Use every tool"),
        message(2, 0, "agent_message", reply),
    ];
    for (id, members) in (3..).zip(&every_call()) {
        entries.push(call(id, 0, members));
    }
    entries.push(turn_end(30, 0, "error"));
    let reading = reading(&entries, Level::Detailed);

    let mut unreadable = BTreeSet::new();
    for colour in [Colour::TrueColor, Colour::Indexed256] {
        let light = Capabilities {
            colour,
            background: Some(Ground::Light),
            ..Capabilities::FLOOR
        };
        for (shell, height) in [(&listing, TALL), (&reading, TALL + 8)] {
            let frame = drawn(shell, 160, height, light);
            assert!(frame.has_colour(), "{colour:?}");
            unreadable.extend(unreadable_on_white(&frame));
        }
    }
    assert!(unreadable.is_empty(), "{unreadable:#?}");
}

/// A session open on a turn whose agent is thinking, read `status`.
fn thinking_in(status: &str) -> Shell {
    running_on(status, message(2, 1, "agent_thought", "Where is the fold?"))
}

/// A session open on a turn whose newest entry is `newest`, read `status`.
fn running_on(status: &str, newest: Value) -> Shell {
    let row = || session("Terminal client brief", &json!({"state": status}));
    let mut shell = Shell::new();
    shell.read(loaded(vec![row()]));
    press(&mut shell, KeyCode::Enter);
    let open = shell.open().expect("a session is open").key.clone();
    let read: Transcript = [message(1, 1, "user_message", "Fold the transcript"), newest]
        .iter()
        .map(|sent| serde_json::from_value::<TranscriptEntry>(sent.clone()).expect("decodes"))
        .collect();
    shell.read_open(Some((open, Opened::Loaded(Arc::new(read)))));
    shell
}

/// The cells of the working line's words: its row, and where they start and end.
fn working_words(frame: &Frame, words: &str) -> Option<(u16, u16, u16)> {
    frame.rows().iter().enumerate().find_map(|(y, row)| {
        let lead = row.find(" … ")?;
        let at = row[lead..].find(words)? + lead;
        let x = u16::try_from(row[..at].chars().count()).ok()?;
        let length = u16::try_from(words.chars().count()).ok()?;
        Some((u16::try_from(y).ok()?, x, x + length))
    })
}

fn inks(frame: &Frame, (y, from, to): (u16, u16, u16)) -> Vec<Color> {
    (from..to).map(|x| frame.buffer[(x, y)].fg).collect()
}

#[test]
fn the_working_line_while_a_turn_runs() {
    let ramp: [Color; 6] = [
        Color::Rgb(0x60, 0xa5, 0xfa),
        Color::Rgb(0x22, 0xd3, 0xee),
        Color::Rgb(0x4a, 0xde, 0x80),
        Color::Rgb(0xfa, 0xcc, 0x15),
        Color::Rgb(0xfb, 0x92, 0x3c),
        Color::Rgb(0xf8, 0x71, 0x71),
    ];
    let dim = Color::Rgb(0xa3, 0xa3, 0xa3);
    let mut shell = thinking_in("running");
    assert!(shell.beating());
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        assert!(
            working_words(frame, "Thinking").is_some(),
            "{width} columns: {}",
            frame.text()
        );
    });
    let true_colour = Capabilities {
        colour: Colour::TrueColor,
        background: Some(Ground::Dark),
        ..Capabilities::FLOOR
    };
    let still = drawn(&shell, 120, HEIGHT, true_colour);
    let cells = working_words(&still, "Thinking").expect("a working line");
    let before = inks(&still, cells);
    for _ in 0..3 {
        shell.beat();
    }
    let moved = drawn(&shell, 120, HEIGHT, true_colour);
    let after = inks(&moved, cells);
    assert_ne!(before, after, "the ramp moves with the beat");
    for ink in before.iter().chain(&after) {
        assert!(*ink == dim || ramp.contains(ink), "{ink:?}");
    }
    assert!(after.iter().any(|ink| ramp.contains(ink)));

    let mut ended = thinking_in("idle");
    assert!(!ended.beating());
    let idle = drawn(&ended, 120, HEIGHT, true_colour);
    ended.beat();
    assert_eq!(drawn(&ended, 120, HEIGHT, true_colour).buffer, idle.buffer);
    assert!(!idle.text().contains(" … "), "{}", idle.text());
}

#[test]
fn a_cut_working_line_reads_the_same_at_every_beat() {
    let mut shell = thinking_in("running");
    let first = drawn(&shell, FLOOR.width, HEIGHT, Capabilities::FLOOR).text();
    for _ in 0..8 {
        shell.beat();
        assert_eq!(
            drawn(&shell, FLOOR.width, HEIGHT, Capabilities::FLOOR).text(),
            first
        );
    }
}

/// [`controlled`], its mode `current` among `choices`.
fn in_mode(current: &str, choices: &[(&str, &str)]) -> Shell {
    let mut shell = controlled("Large");
    let open = shell.open().expect("a session is open").key.clone();
    let mut options = agent_options("Large");
    options[1] = SessionConfigOption::select(
        "mode",
        "Mode",
        current,
        choices
            .iter()
            .map(|(value, name)| choice(value, name))
            .collect::<Vec<_>>(),
    )
    .category(SessionConfigOptionCategory::Mode);
    shell.read_options(Some((open, options)));
    shell
}

/// The ink of the footer's cell `from_end` cells before its end.
fn footer_ink(frame: &Frame, from_end: u16) -> Color {
    let area = frame.buffer.area;
    frame.buffer[(area.width - 1 - from_end, area.height - 1)].fg
}

#[test]
fn the_footer_colours_the_mode_by_its_risk() {
    let dim = |colour| toned(colour, (0xa3, 0xa3, 0xa3), 248, Color::DarkGray);
    let shell = controlled("Large");
    at_every_width_and_depth(&shell, HEIGHT, false, |_, colour, frame| {
        assert_eq!(
            footer_ink(frame, 19),
            toned(colour, (0x4a, 0xde, 0x80), 78, Color::Green)
        );
        assert_eq!(footer_ink(frame, 12), dim(colour), "the model is muted");
        assert_eq!(footer_ink(frame, 4), dim(colour), "the level is muted");
    });

    let unguarded = in_mode(
        "bypassPermissions",
        &[("plan", "Plan"), ("bypassPermissions", "Bypass")],
    );
    at_every_width_and_depth(&unguarded, HEIGHT, false, |_, colour, frame| {
        assert_eq!(
            footer_ink(frame, 21),
            toned(colour, (0xf8, 0x71, 0x71), 210, Color::Red)
        );
    });

    let asking = in_mode("normal", &[("plan", "Plan"), ("normal", "Normal")]);
    at_every_width_and_depth(&asking, HEIGHT, false, |_, _, frame| {
        assert_eq!(
            footer_ink(frame, 21),
            Color::Reset,
            "a mode that asks is plain ink"
        );
    });
}

fn shift_tab(shell: &mut Shell) {
    shell.press(KeyEvent::new(KeyCode::BackTab, KeyModifiers::SHIFT));
}

fn mode_sets(shell: &mut Shell) -> Vec<String> {
    shell
        .take_requests()
        .into_iter()
        .filter_map(|request| match request {
            Request::SetOption { option, value, .. } if option == "mode" => Some(value),
            _ => None,
        })
        .collect()
}

#[test]
fn shift_tab_cycles_the_mode() {
    assert!(
        KEYMAP
            .iter()
            .any(|binding| binding.chord == Chord::SHIFT_TAB && binding.action == Action::NextMode)
    );
    let mut shell = controlled("Large");
    mode_sets(&mut shell);
    assert!(shell.offers(Action::NextMode));
    shift_tab(&mut shell);
    assert_eq!(mode_sets(&mut shell), ["normal"]);

    let mut shell = in_mode("normal", &[("normal", "Normal"), ("plan", "Plan")]);
    mode_sets(&mut shell);
    shift_tab(&mut shell);
    assert_eq!(
        mode_sets(&mut shell),
        ["plan"],
        "the last choice wraps to the first"
    );
}

#[test]
fn shift_tab_moves_a_docked_card_and_sets_no_mode() {
    let mut shell = asking(&json!({
        "pendingPermissions": [permission("p-1", "Write src/main.rs")],
    }));
    assert!(shell.docked().is_some());
    let open = shell.open().expect("a session is open").key.clone();
    shell.read_options(Some((open, agent_options("Large"))));
    press(&mut shell, KeyCode::Tab);
    let once = drawn(&shell, 120, HEIGHT, Capabilities::FLOOR).buffer;
    press(&mut shell, KeyCode::Tab);
    mode_sets(&mut shell);
    shift_tab(&mut shell);
    assert_eq!(drawn(&shell, 120, HEIGHT, Capabilities::FLOOR).buffer, once);
    assert!(!shell.offers(Action::NextMode), "the card takes Shift+Tab");
    assert!(
        !drawn(&shell, 160, HEIGHT, Capabilities::FLOOR)
            .text()
            .contains("shift+tab")
    );
    assert_eq!(mode_sets(&mut shell), Vec::<String>::new());
}

#[test]
fn no_mode_to_cycle_hints_no_shift_tab() {
    let mut shell = composing();
    mode_sets(&mut shell);
    shift_tab(&mut shell);
    assert_eq!(mode_sets(&mut shell), Vec::<String>::new());
    at_every_width_and_depth(&shell, HEIGHT, false, |_, _, frame| {
        assert!(!frame.text().contains("shift+tab"), "{}", frame.text());
    });
}

const WORDMARK: [&str; 4] = ["      ▀ ▀ ▀", "█ █▀█ █ █ █", "█▄█ █ █ █ █", "       ▀▀"];

/// Two backends, `desk`'s link down, and no session on either.
fn landing() -> Shell {
    let desk = Backend {
        id: "desk".into(),
        ..starting_backend(false, Vec::new())
    };
    let local = starting_backend(
        false,
        vec![
            AdvertisedAgent::new("claude", "claude-acp"),
            AdvertisedAgent::new("codex", "codex-acp"),
        ],
    );
    let mut shell = Shell::new().with_version("0.1.0");
    shell.read(Reading {
        backends: vec![local, desk],
        down: vec![Down {
            backend: "desk".into(),
            reason: Some("connection refused".to_string()),
            reconnecting: false,
            restarting: false,
        }],
        ..loaded(Vec::new())
    });
    shell
}

#[test]
fn the_empty_state() {
    let mut shell = landing();
    while shell.beating() {
        shell.beat();
    }
    let check = |width: u16, height: u16, colour: Colour, frame: &Frame| {
        let column = usize::from(width);
        let centred = |text: &str| {
            let pad = (column - text.chars().count()) / 2;
            format!("{}{text}", " ".repeat(pad))
        };
        let mark_at = (column - 11) / 2;
        let backends = ["local · live · 2 agents", "desk · link down"];
        let backends_at = (column - backends[0].chars().count()) / 2;
        let mut block: Vec<String> = WORDMARK
            .iter()
            .enumerate()
            .map(|(row, letters)| {
                let version = if row == 2 { "  0.1.0" } else { "" };
                format!("{}{letters}{version}", " ".repeat(mark_at))
            })
            .collect();
        block.extend([String::new(), centred("No sessions"), String::new()]);
        block.extend(backends.map(|line| format!("{}{line}", " ".repeat(backends_at))));
        block.extend([
            String::new(),
            centred("^N new session  ^P palette  ^C quit"),
        ]);
        let pane = usize::from(height) - 1;
        let top = (pane - block.len()) / 2;
        let mut expected = vec![String::new(); top];
        expected.extend(block);
        expected.resize(pane, String::new());
        let rows: Vec<String> = frame.rows()[..pane]
            .iter()
            .map(|row| row.trim_end().to_string())
            .collect();
        assert_eq!(rows, expected, "{width} columns, {colour:?}");
        if colour == Colour::TrueColor {
            for (y, letters) in WORDMARK.iter().enumerate() {
                for (at, letter) in letters.chars().enumerate() {
                    if letter == ' ' {
                        continue;
                    }
                    let stop = STOPS_DARK[at * 6 / 10];
                    let x = u16::try_from(mark_at + at).expect("fits");
                    let y = u16::try_from(top + y).expect("fits");
                    assert_eq!(
                        frame.buffer[(x, y)].fg,
                        Color::Rgb(stop.0, stop.1, stop.2),
                        "({at}, {y})"
                    );
                }
            }
        }
    };
    at_every_width_and_depth(&shell, HEIGHT, false, |width, colour, frame| {
        check(width, HEIGHT, colour, frame);
    });
    for colour in COLOURS {
        let capabilities = Capabilities {
            colour,
            background: Some(Ground::Dark),
            ..Capabilities::FLOOR
        };
        let frame = drawn(&shell, FLOOR.width, FLOOR.height, capabilities);
        check(FLOOR.width, FLOOR.height, colour, &frame);
    }

    let mut searching = landing();
    searching.run(Action::Search);
    write(&mut searching, "nothing");
    let text = drawn(&searching, 120, HEIGHT, Capabilities::FLOOR).text();
    assert!(text.contains(" No session matches"), "{text}");
    assert!(!text.contains(WORDMARK[1]), "{text}");
}

#[test]
fn the_wordmark_sweeps_once() {
    let ghost = Color::Rgb(0x5e, 0x5e, 0x5e);
    let true_colour = Capabilities {
        colour: Colour::TrueColor,
        background: Some(Ground::Dark),
        ..Capabilities::FLOOR
    };
    let mut shell = landing();
    assert!(shell.beating(), "an empty list sweeps its wordmark");
    let ink = |shell: &Shell, at: usize| {
        let frame = drawn(shell, 120, HEIGHT, true_colour);
        let y = frame
            .rows()
            .iter()
            .position(|row| row.contains(WORDMARK[1]))
            .expect("a wordmark");
        let x = frame.rows()[y].find(WORDMARK[1]).expect("a wordmark");
        let x = frame.rows()[y][..x].chars().count() + at;
        (
            frame.text(),
            frame.buffer[(
                u16::try_from(x).expect("fits"),
                u16::try_from(y).expect("fits"),
            )]
                .fg,
        )
    };
    let (words, last) = ink(&shell, 10);
    assert_eq!(last, ghost, "the last column waits for the sweep");
    let mut steps = 0;
    while shell.beating() {
        shell.beat();
        steps += 1;
        assert_eq!(ink(&shell, 10).0, words, "the words never change");
    }
    assert!(steps <= 12, "{steps} steps");
    let stop = STOPS_DARK[6];
    assert_eq!(ink(&shell, 10).1, Color::Rgb(stop.0, stop.1, stop.2));

    shell.read(Reading {
        now: NOW + MINUTE,
        ..shell.reading().clone()
    });
    assert!(!shell.beating(), "a list that stays empty sweeps once");
}

const STOPS_DARK: [(u8, u8, u8); 7] = [
    (0xf8, 0x71, 0x71),
    (0xfb, 0x92, 0x3c),
    (0xfa, 0xcc, 0x15),
    (0x4a, 0xde, 0x80),
    (0x60, 0xa5, 0xfa),
    (0x81, 0x8c, 0xf8),
    (0xc0, 0x84, 0xfc),
];

#[test]
fn the_working_line_keeps_each_grapheme_whole() {
    let title = "Read cafe\u{301}.md \u{26a0}\u{fe0f}";
    let newest = call(
        2,
        1,
        &json!({"kind": "read", "title": title, "status": "in_progress"}),
    );
    let mut shell = running_on("running", newest);
    let true_colour = Capabilities {
        colour: Colour::TrueColor,
        background: Some(Ground::Dark),
        ..Capabilities::FLOOR
    };
    for _ in 0..8 {
        let text = drawn(&shell, 120, HEIGHT, true_colour).text();
        assert!(text.contains("cafe\u{301}.md"), "{text}");
        assert!(text.contains("\u{26a0}\u{fe0f}"), "{text}");
        shell.beat();
    }
}

#[test]
fn the_empty_state_keeps_its_keys_at_the_floor() {
    let backend = |id: &str| Backend {
        id: id.into(),
        ..starting_backend(false, Vec::new())
    };
    let mut shell = Shell::new();
    shell.read(Reading {
        backends: ["local", "alpha", "beta", "gamma"].map(backend).to_vec(),
        down: vec![Down {
            backend: "gamma".into(),
            reason: None,
            reconnecting: false,
            restarting: false,
        }],
        ..loaded(Vec::new())
    });
    let rows = drawn(&shell, FLOOR.width, FLOOR.height, Capabilities::FLOOR).rows();
    let listed: Vec<&str> = rows[..rows.len() - 1]
        .iter()
        .map(|row| row.trim_end())
        .collect();
    assert!(
        listed
            .iter()
            .any(|row| row.trim() == "^N new session  ^P palette  ^C quit"),
        "{listed:#?}"
    );
    assert!(
        listed.iter().any(|row| row.trim() == "gamma · link down"),
        "{listed:#?}"
    );
}

#[test]
fn the_empty_state_lists_a_backend_that_never_answered() {
    let mut shell = Shell::new();
    shell.read(Reading {
        backends: vec![starting_backend(false, Vec::new())],
        down: vec![Down {
            backend: "desk".into(),
            reason: Some("connection refused".to_string()),
            reconnecting: false,
            restarting: false,
        }],
        ..loaded(Vec::new())
    });
    let text = drawn(&shell, 120, HEIGHT, Capabilities::FLOOR).text();
    assert!(text.contains("local · live · 0 agents"), "{text}");
    assert!(text.contains("desk · link down"), "{text}");
}
