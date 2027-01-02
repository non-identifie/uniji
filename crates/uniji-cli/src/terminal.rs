//! Text from an agent or a paired device, made safe to put on a terminal.
//!
//! A control character in it would be read by the terminal as a command: OSC 52
//! writes the clipboard, OSC 8 disguises a link, cursor movement hides earlier
//! output. Neutralized text shows each one as a visible `\xNN` instead.

use std::borrow::Cow;
use std::fmt::Write as _;
use std::io::IsTerminal as _;

use tokio::io::AsyncWrite;

/// A sink that knows whether a terminal reads it.
pub trait Output: AsyncWrite + Unpin {
    /// Whether what is written here reaches a terminal rather than a pipe or file.
    fn is_terminal(&self) -> bool;
}

impl Output for tokio::io::Stdout {
    fn is_terminal(&self) -> bool {
        std::io::stdout().is_terminal()
    }
}

impl Output for Vec<u8> {
    fn is_terminal(&self) -> bool {
        false
    }
}

/// `text` with every C0 control but newline and tab, DEL and every C1 control
/// written as `\xNN`.
#[must_use]
pub fn neutralize(text: &str) -> Cow<'_, str> {
    if !text.chars().any(is_control) {
        return Cow::Borrowed(text);
    }
    let mut safe = String::with_capacity(text.len() + 8);
    for c in text.chars() {
        if is_control(c) {
            let _ = write!(safe, "\\x{:02x}", u32::from(c));
        } else {
            safe.push(c);
        }
    }
    Cow::Owned(safe)
}

/// [`neutralize`] for text that must stay on one line, so it cannot pass for the lines after it.
#[must_use]
pub fn one_line(text: &str) -> String {
    neutralize(text)
        .replace('\n', "\\x0a")
        .replace('\t', "\\x09")
}

/// `text` as it goes on a sink: neutralized when a terminal reads it, its exact
/// bytes otherwise.
#[must_use]
pub fn shown(text: &str, terminal: bool) -> Cow<'_, str> {
    if terminal {
        neutralize(text)
    } else {
        Cow::Borrowed(text)
    }
}

/// [`shown`] for standard error.
#[must_use]
pub fn on_stderr(text: &str) -> Cow<'_, str> {
    shown(text, std::io::stderr().is_terminal())
}

/// `rows` as lines, each column as wide as its widest cell and two spaces from the next.
pub(crate) fn table<const N: usize>(rows: &[[String; N]]) -> String {
    let mut widths = [0; N];
    for row in rows {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.chars().count());
        }
    }
    let mut text = String::new();
    for row in rows {
        let cells: Vec<String> = row
            .iter()
            .zip(widths)
            .map(|(cell, width)| format!("{cell:width$}"))
            .collect();
        text.push_str(cells.join("  ").trim_end());
        text.push('\n');
    }
    text
}

fn is_control(c: char) -> bool {
    c.is_control() && c != '\n' && c != '\t'
}

#[cfg(test)]
mod tests {
    use super::{neutralize, shown, table};

    #[test]
    fn plain_text_is_borrowed_untouched() {
        let text = "a reply\n\twith é and 日本\n";
        assert!(matches!(neutralize(text), std::borrow::Cow::Borrowed(t) if t == text));
    }

    #[test]
    fn an_osc_52_sequence_loses_its_escape_and_bell() {
        assert_eq!(
            neutralize("\x1b]52;c;aGVsbG8=\x07done"),
            "\\x1b]52;c;aGVsbG8=\\x07done"
        );
    }

    #[test]
    fn del_c1_and_carriage_return_are_shown() {
        assert_eq!(neutralize("a\u{7f}b\u{9b}2Jc\rd"), "a\\x7fb\\x9b2Jc\\x0dd");
    }

    #[test]
    fn a_table_pads_each_column_to_its_widest_cell_and_leaves_no_trailing_space() {
        let rows = [
            ["ID", "NAME", "SEEN"],
            ["1", "é日本语x", ""],
            ["22", "b", "no"],
        ];
        assert_eq!(
            table(&rows.map(|row| row.map(String::from))),
            "ID  NAME   SEEN\n1   é日本语x\n22  b      no\n"
        );
    }

    #[test]
    fn only_a_terminal_gets_the_neutralized_text() {
        assert_eq!(shown("a\x1b[2Jb", true), "a\\x1b[2Jb");
        assert_eq!(shown("a\x1b[2Jb", false), "a\x1b[2Jb");
    }
}
