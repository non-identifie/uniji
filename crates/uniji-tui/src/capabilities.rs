//! What the terminal can do, read from its answers to queries and never from `TERM`.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use uniji_config::Glyphs;

use crate::marks::Marks;
use crate::told::Focus;

/// How many colours the terminal draws, shallowest first: the probes keep the
/// greatest one an answer shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum Colour {
    /// None: `NO_COLOR` is set, and every state is still a word.
    Off,
    /// The sixteen ANSI colours, which is what a terminal that answers no probe gets.
    Ansi16,
    /// The 256-colour palette.
    Indexed256,
    /// 24-bit colour.
    TrueColor,
}

/// The terminal's background, which picks the scheme a frame is drawn in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Ground {
    /// White text reads better on it than black.
    Dark,
    /// Black text reads better on it than white, but no colour of the light
    /// scheme reads on it at 4.5:1.
    Mid,
    /// The light scheme reads on it at 4.5:1.
    Light,
}

/// What the terminal answered to the probes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "each is the answer to a probe of its own, and any mix of them is a terminal"
)]
pub struct Capabilities {
    /// The deepest palette the terminal kept when handed one; off under `NO_COLOR`.
    pub colour: Colour,
    /// Whether a frame is drawn between the synchronized-output marks.
    pub synchronized_output: bool,
    /// Whether the terminal speaks the kitty keyboard protocol, and so sends
    /// the chords the legacy encoding has no byte for.
    pub kitty_keyboard: bool,
    /// The marks a row leads with: what the terminal's name makes `auto` pick,
    /// until [`Self::picking`] applies what the file asks for.
    pub marks: Marks,
    /// Whether the terminal lists clipboard access among its device
    /// attributes, so a copy written over OSC 52 reaches the clipboard.
    pub clipboard: bool,
    /// Whether a path is sent as an OSC 8 hyperlink: the terminal took the
    /// probe's link as a sequence rather than printing it. Taking one is no
    /// proof of drawing it, and a terminal that ignores it shows the path
    /// plain, as one sent none would.
    pub hyperlinks: bool,
    /// The terminal's background, from its answer to OSC 11; `None` where it
    /// gave none, which draws in sixteen colours.
    pub background: Option<Ground>,
}

const ESC: u8 = 0x1b;

/// The queries, ending in the primary device attributes request: every terminal
/// answers that one, so its answer ends the wait for the others. OSC 11 asks for
/// the background colour. An OSC 8 link with no text sits between two cursor
/// position reports: a terminal that prints it instead of taking it reports the
/// cursor moved. Focus reports are
/// turned on before the last query, so a terminal that reports its focus when
/// asked to does so among the answers.
pub(crate) const QUERIES: &[u8] = b"\x1b[?u\
    \x1b[?2026$p\
    \x1b[48;2;1;2;3m\x1bP$qm\x1b\\\x1b[0m\
    \x1b[48;5;123m\x1bP$qm\x1b\\\x1b[0m\
    \x1b[>q\
    \x1b]11;?\x1b\\\
    \x1b[6n\x1b]8;;file:///\x1b\\\x1b]8;;\x1b\\\x1b[6n\
    \x1b[?1004h\
    \x1b[c";

/// The device attribute a terminal lists when a program may write its clipboard.
const CLIPBOARD_ATTRIBUTE: &[u8] = b"52";

impl Capabilities {
    /// What a terminal that answers no probe gets.
    pub const FLOOR: Self = Self {
        colour: Colour::Ansi16,
        synchronized_output: false,
        kitty_keyboard: false,
        marks: Marks::Plain,
        clipboard: false,
        hyperlinks: false,
        background: None,
    };

    /// Reads the terminal's answers to the probes. `no_color` is whether the
    /// environment sets `NO_COLOR`, which wins over what the terminal can draw.
    pub fn from_replies(replies: &[u8], no_color: bool) -> Self {
        let mut read = Self::FLOOR;
        let mut positions = Vec::new();
        for reply in Replies(replies) {
            match reply {
                Reply::Csi(b"?", _, b'u') => read.kitty_keyboard = true,
                Reply::Csi(b"?", attributes, b'c') => {
                    read.clipboard = attributes
                        .split(|byte| *byte == b';')
                        .any(|attribute| attribute == CLIPBOARD_ATTRIBUTE);
                }
                Reply::Csi(b"", position, b'R') => positions.push(position),
                Reply::Csi(b"?", b"2026;1$" | b"2026;2$" | b"2026;3$", b'y') => {
                    read.synchronized_output = true;
                }
                Reply::Dcs(version) if version.starts_with(b">|") => {
                    read.marks = Marks::for_terminal(&version[2..]);
                }
                Reply::Dcs(report) => read.colour = read.colour.max(reported_colour(report)),
                Reply::Osc(report) => {
                    if let Some(ground) = reported_background(report) {
                        read.background = Some(ground);
                    }
                }
                Reply::Csi(..) | Reply::Typed(_) | Reply::Unread => {}
            }
        }
        read.hyperlinks = matches!(positions.as_slice(), [before, after] if before == after);
        if no_color {
            read.colour = Colour::Off;
        }
        read
    }

    /// These capabilities with the marks `glyphs` asks for, which the file sets
    /// and which wins over what the terminal's name picked.
    #[must_use]
    pub fn picking(self, glyphs: Glyphs) -> Self {
        Self {
            marks: self.marks.picked(glyphs),
            ..self
        }
    }
}

/// Whether `replies` holds the answer to the last query, so nothing more is coming.
pub(crate) fn complete(replies: &[u8]) -> bool {
    Replies(replies).any(|reply| matches!(reply, Reply::Csi(b"?", _, b'c')))
}

/// A terminal reports the colour it kept, so one that took the 24-bit background
/// as given draws 24-bit colour. Terminals separate the fields with `:` or `;`,
/// and some leave the colour space's field empty.
fn reported_colour(report: &[u8]) -> Colour {
    let Some(sgr) = report
        .strip_prefix(b"1$r")
        .and_then(|rest| rest.strip_suffix(b"m"))
    else {
        return Colour::Ansi16;
    };
    let fields: Vec<&[u8]> = sgr
        .split(|byte| matches!(byte, b':' | b';'))
        .filter(|field| !field.is_empty())
        .collect();
    let kept = |wanted: &[&[u8]]| fields.windows(wanted.len()).any(|window| window == wanted);
    if kept(&[b"48", b"2", b"1", b"2", b"3"]) {
        Colour::TrueColor
    } else if kept(&[b"48", b"5", b"123"]) {
        Colour::Indexed256
    } else {
        Colour::Ansi16
    }
}

/// The ground an answer to OSC 11 reports: `11;rgb:` and three channels of one
/// to four hex digits each, on the scale each channel's own width sets.
fn reported_background(report: &[u8]) -> Option<Ground> {
    let channels: Vec<&[u8]> = report
        .strip_prefix(b"11;rgb:")?
        .split(|byte| *byte == b'/')
        .collect();
    let [red, green, blue] = channels.as_slice() else {
        return None;
    };
    let luminance = 0.0722f64.mul_add(
        light(blue)?,
        0.2126f64.mul_add(light(red)?, 0.7152 * light(green)?),
    );
    Some(if luminance >= LIGHT_FLOOR {
        Ground::Light
    } else if luminance > MIDDLE_GREY {
        Ground::Mid
    } else {
        Ground::Dark
    })
}

/// The luminance at which black and white text read at the same contrast, by WCAG 2.
const MIDDLE_GREY: f64 = 0.179_129;

/// The darkest ground the light scheme reads on at 4.5:1, which `theme` pins.
pub(crate) const LIGHT_FLOOR: f64 = 0.7;

/// A channel of an sRGB colour, as light rather than as encoded, from 0 to 1.
fn light(channel: &[u8]) -> Option<f64> {
    if !(1..=4).contains(&channel.len()) {
        return None;
    }
    let value = u16::from_str_radix(std::str::from_utf8(channel).ok()?, 16).ok()?;
    let full = (1u32 << (4 * channel.len())) - 1;
    let encoded = f64::from(value) / f64::from(full);
    Some(if encoded <= 0.040_45 {
        encoded / 12.92
    } else {
        ((encoded + 0.055) / 1.055).powf(2.4)
    })
}

/// The focus the last report among `replies` gave: a terminal that reports
/// focus as soon as it is asked to says so before its last answer.
pub(crate) fn focus(replies: &[u8]) -> Focus {
    Replies(replies).fold(Focus::Unreported, |focus, reply| match reply {
        Reply::Csi(b"", b"", b'I') => Focus::Focused,
        Reply::Csi(b"", b"", b'O') => Focus::Unfocused,
        _ => focus,
    })
}

/// The keys among `replies`: what the person typed while the probes waited,
/// which the wait read off the terminal and nothing else will read again.
pub(crate) fn typed_ahead(replies: &[u8]) -> Vec<KeyEvent> {
    let mut keys = Vec::new();
    for reply in Replies(replies) {
        match reply {
            Reply::Typed(typed) => {
                keys.extend(String::from_utf8_lossy(typed).chars().filter_map(typed_key));
            }
            Reply::Csi(b"", b"", arrow @ b'A'..=b'D') => {
                let code = match arrow {
                    b'A' => KeyCode::Up,
                    b'B' => KeyCode::Down,
                    b'C' => KeyCode::Right,
                    _ => KeyCode::Left,
                };
                keys.push(KeyEvent::new(code, KeyModifiers::NONE));
            }
            Reply::Csi(..) | Reply::Dcs(_) | Reply::Osc(_) | Reply::Unread => {}
        }
    }
    keys
}

/// The legacy encoding, which is all a terminal sends before the client asks
/// for the kitty keyboard protocol.
fn typed_key(typed: char) -> Option<KeyEvent> {
    let plain = |code| Some(KeyEvent::new(code, KeyModifiers::NONE));
    match typed {
        '\r' => plain(KeyCode::Enter),
        '\t' => plain(KeyCode::Tab),
        '\x7f' => plain(KeyCode::Backspace),
        '\x1b' => plain(KeyCode::Esc),
        '\x01'..='\x1a' => {
            let letter = char::from(u8::try_from(typed).ok()? + 0x60);
            Some(KeyEvent::new(KeyCode::Char(letter), KeyModifiers::CONTROL))
        }
        char::REPLACEMENT_CHARACTER => None,
        other if other.is_control() => None,
        printable => plain(KeyCode::Char(printable)),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Reply<'a> {
    /// A control sequence: its private marker, its parameters with any
    /// intermediate bytes, and its final byte.
    Csi(&'a [u8], &'a [u8], u8),
    /// A device control string, without its introducer and terminator.
    Dcs(&'a [u8]),
    /// An operating system command, without its introducer and its terminator,
    /// which is a string terminator or a bell.
    Osc(&'a [u8]),
    /// Bytes outside any sequence: text, control bytes, or a lone escape.
    Typed(&'a [u8]),
    /// A key the probes do not keep: Alt with a key, or a function key.
    Unread,
}

struct Replies<'a>(&'a [u8]);

impl<'a> Iterator for Replies<'a> {
    type Item = Reply<'a>;

    /// A sequence the buffer ends inside of ends the iteration: its rest has
    /// not been read yet.
    fn next(&mut self) -> Option<Reply<'a>> {
        let (&first, rest) = self.0.split_first()?;
        if first != ESC {
            let end = rest
                .iter()
                .position(|&byte| byte == ESC)
                .map_or(self.0.len(), |at| at + 1);
            let (typed, after) = self.0.split_at(end);
            self.0 = after;
            return Some(Reply::Typed(typed));
        }
        match rest.first() {
            None => {
                let escape = self.0;
                self.0 = rest;
                Some(Reply::Typed(escape))
            }
            Some(b'[') => {
                let body = &rest[1..];
                let end = body.iter().position(|byte| (0x40..=0x7e).contains(byte))?;
                self.0 = &body[end + 1..];
                let private = matches!(body.first(), Some(b'?' | b'>' | b'<' | b'='));
                let (marker, parameters) = body[..end].split_at(usize::from(private));
                Some(Reply::Csi(marker, parameters, body[end]))
            }
            Some(b'P') => {
                let body = &rest[1..];
                let end = body.windows(2).position(|pair| pair == [ESC, b'\\'])?;
                self.0 = &body[end + 2..];
                Some(Reply::Dcs(&body[..end]))
            }
            Some(b']') => {
                let body = &rest[1..];
                let (end, terminator) =
                    body.iter().enumerate().find_map(|(at, &byte)| match byte {
                        0x07 => Some((at, 1)),
                        ESC if body.get(at + 1) == Some(&b'\\') => Some((at, 2)),
                        _ => None,
                    })?;
                self.0 = &body[end + terminator..];
                Some(Reply::Osc(&body[..end]))
            }
            Some(b'O') => {
                self.0 = rest.get(2..)?;
                Some(Reply::Unread)
            }
            Some(_) => {
                self.0 = &rest[1..];
                Some(Reply::Unread)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shown(answer: &[u8]) -> String {
        String::from_utf8_lossy(answer).escape_debug().to_string()
    }

    #[test]
    fn a_silent_terminal_gets_the_floor() {
        assert_eq!(Capabilities::from_replies(b"", false), Capabilities::FLOOR);
        assert_eq!(
            Capabilities::from_replies(b"\x1b[?62;4c", false),
            Capabilities::FLOOR
        );
    }

    #[test]
    fn each_answer_raises_its_own_capability() {
        let kitty = Capabilities::from_replies(b"\x1b[?1u\x1b[?62c", false);
        assert!(kitty.kitty_keyboard);
        assert!(!kitty.synchronized_output);

        for (answer, supported) in [
            (&b"\x1b[?2026;1$y"[..], true),
            (b"\x1b[?2026;2$y", true),
            (b"\x1b[?2026;0$y", false),
            (b"\x1b[?2026;4$y", false),
            (b"\x1b[?2027;2$y", false),
        ] {
            let read = Capabilities::from_replies(answer, false);
            assert_eq!(read.synchronized_output, supported, "{}", shown(answer));
            assert!(!read.kitty_keyboard, "{}", shown(answer));
        }
    }

    #[test]
    fn the_colour_is_the_deepest_one_the_terminal_kept() {
        for (answer, colour) in [
            (&b"\x1bP1$r48:2:1:2:3m\x1b\\"[..], Colour::TrueColor),
            (b"\x1bP1$r0;48:2::1:2:3m\x1b\\", Colour::TrueColor),
            (b"\x1bP1$r48;2;1;2;3m\x1b\\", Colour::TrueColor),
            (
                b"\x1bP1$r48;5;16m\x1b\\\x1bP1$r48;5;123m\x1b\\",
                Colour::Indexed256,
            ),
            (b"\x1bP1$r0;48:5:123m\x1b\\", Colour::Indexed256),
            (b"\x1bP1$r0m\x1b\\\x1bP1$r0m\x1b\\", Colour::Ansi16),
            (b"\x1bP0$r\x1b\\", Colour::Ansi16),
        ] {
            assert_eq!(
                Capabilities::from_replies(answer, false).colour,
                colour,
                "{}",
                shown(answer)
            );
        }
    }

    #[test]
    fn the_background_is_the_ground_the_terminal_reported() {
        for (answer, ground) in [
            (
                &b"\x1b]11;rgb:ffff/ffff/ffff\x1b\\\x1b[?62c"[..],
                Some(Ground::Light),
            ),
            (b"\x1b]11;rgb:fd/f6/e3\x07\x1b[?62c", Some(Ground::Light)),
            (
                b"\x1b]11;rgb:0000/0000/0000\x1b\\\x1b[?62c",
                Some(Ground::Dark),
            ),
            (
                b"\x1b]11;rgb:1e1e/1e1e/2e2e\x07\x1b[?62c",
                Some(Ground::Dark),
            ),
            (b"\x1b]11;rgb:6/6/6\x07\x1b[?62c", Some(Ground::Dark)),
            (b"\x1b]11;rgb:8/8/8\x07\x1b[?62c", Some(Ground::Mid)),
            (b"\x1b]11;rgb:d0/d0/d0\x07\x1b[?62c", Some(Ground::Mid)),
            (b"\x1b]11;rgb:e0/e0/e0\x07\x1b[?62c", Some(Ground::Light)),
            (b"\x1b]11;rgba:ffff/ffff/ffff/ffff\x1b\\\x1b[?62c", None),
            (b"\x1b]11;rgb:fffff/ffff/ffff\x1b\\\x1b[?62c", None),
            (b"\x1b]11;rgb:ffff/ffff\x1b\\\x1b[?62c", None),
            (b"\x1b[?62c", None),
        ] {
            let read = Capabilities::from_replies(answer, false);
            assert_eq!(read.background, ground, "{}", shown(answer));
            assert_eq!(typed_ahead(answer), [], "{}", shown(answer));
            assert!(complete(answer), "{}", shown(answer));
        }
    }

    #[test]
    fn the_clipboard_is_reached_where_the_device_attributes_list_it() {
        for (answer, listed) in [
            (&b"\x1b[?62;22;52c"[..], true),
            (b"\x1b[?52c", true),
            (b"\x1b[?62;4c", false),
            (b"\x1b[?62;152c", false),
            (b"\x1b[?62;4;522c", false),
        ] {
            let read = Capabilities::from_replies(answer, false);
            assert_eq!(read.clipboard, listed, "{}", shown(answer));
        }
    }

    #[test]
    fn a_link_is_drawn_only_where_it_left_the_cursor_where_it_was() {
        let taken = Capabilities::from_replies(b"\x1b[1;1R\x1b[1;1R\x1b[?62c", false);
        assert!(taken.hyperlinks);
        let printed = Capabilities::from_replies(b"\x1b[1;1R\x1b[1;13R\x1b[?62c", false);
        assert!(!printed.hyperlinks);
        let unanswered = Capabilities::from_replies(b"\x1b[?62c", false);
        assert!(
            !unanswered.hyperlinks,
            "a terminal that reports no position"
        );
    }

    #[test]
    fn no_color_wins_over_what_the_terminal_draws() {
        let read = Capabilities::from_replies(b"\x1bP1$r48:2:1:2:3m\x1b\\\x1b[?1u", true);
        assert_eq!(read.colour, Colour::Off);
        assert!(read.kitty_keyboard);
    }

    #[test]
    fn the_wait_ends_on_the_device_attributes_and_not_before() {
        assert!(!complete(b""));
        assert!(!complete(b"\x1b[?1u\x1b[?2026;2$y\x1bP1$r0m\x1b\\"));
        assert!(!complete(b"\x1b[?62;4"));
        assert!(complete(b"\x1b[?1u\x1b[?62;4c"));
    }

    #[test]
    fn keys_typed_while_the_probes_wait_are_kept() {
        let read = b"q\x03\x1b[?1u\x1b[B\x1bP1$r48:2:1:2:3m\x1b\\\r\x1bx\x1bOP\x1bP>|ghostty 1.2\x1b\\\x10\x1b[?62c\x7f\x1b";
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        let ctrl = |letter| KeyEvent::new(KeyCode::Char(letter), KeyModifiers::CONTROL);
        assert_eq!(
            typed_ahead(read),
            [
                key(KeyCode::Char('q')),
                ctrl('c'),
                key(KeyCode::Down),
                key(KeyCode::Enter),
                ctrl('p'),
                key(KeyCode::Backspace),
                key(KeyCode::Esc),
            ]
        );
        let capabilities = Capabilities::from_replies(read, false);
        assert!(capabilities.kitty_keyboard);
        assert_eq!(capabilities.colour, Colour::TrueColor);
        assert_eq!(capabilities.marks, Marks::Extended);
        assert!(complete(read));

        assert_eq!(typed_ahead(b"\x1b[?1u\x1b[?2026;2$y\x1b[?62c"), []);
    }

    #[test]
    fn the_focus_is_the_last_report_among_the_answers() {
        assert_eq!(focus(b"\x1b[?1u\x1b[?62c"), Focus::Unreported);
        assert_eq!(focus(b"\x1b[?1u\x1b[I\x1b[?62c"), Focus::Focused);
        assert_eq!(focus(b"\x1b[I\x1b[O\x1b[?62c"), Focus::Unfocused);
        assert_eq!(
            typed_ahead(b"\x1b[Iq\x1b[O\x1b[?62c"),
            [KeyEvent::new(KeyCode::Char('q'), KeyModifiers::NONE)]
        );
    }

    #[test]
    fn what_was_typed_ahead_is_not_an_answer() {
        let typed = b"q\x1b[A\x1bOP\x1b[?1u";
        let read = Capabilities::from_replies(typed, false);
        assert!(read.kitty_keyboard);
        assert!(!complete(typed));
    }
}
