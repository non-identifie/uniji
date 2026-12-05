//! The two sets of marks a row leads with, and which one a terminal draws.
//!
//! A row is read with the plain marks, and the set is picked as it is drawn: each
//! extended mark is one cell, as its plain one is, so a row's width holds in
//! either set.

use uniji_config::Glyphs;

use crate::calls::mark;

/// The set of marks a frame draws.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Marks {
    /// Characters every monospace font carries.
    #[default]
    Plain,
    /// Nerd Font symbols, one per kind and source of a call.
    Extended,
}

/// The terminals `auto` trusts with the extended marks: each ships the Nerd Font
/// symbols itself, and names itself first in its XTVERSION reply.
const SHIPS_THE_SYMBOLS: [&str; 2] = ["ghostty", "wezterm"];

/// Nerd Font codepoints, by the name Nerd Fonts gives each.
///
/// <https://github.com/ryanoasis/nerd-fonts/blob/master/glyphnames.json>
mod nerd {
    pub(super) const FA_TERMINAL: char = '\u{f120}';
    pub(super) const FA_FILE_TEXT: char = '\u{f15c}';
    pub(super) const OCT_DIFF: char = '\u{f440}';
    pub(super) const FA_TRASH: char = '\u{f1f8}';
    pub(super) const MD_ARROW_COLLAPSE_RIGHT: char = '\u{f0794}';
    pub(super) const FA_SEARCH: char = '\u{f002}';
    pub(super) const FA_GLOBE: char = '\u{f0ac}';
    pub(super) const FA_USERS: char = '\u{f0c0}';
    pub(super) const MD_CLIPBOARD_LIST: char = '\u{f10d4}';
    pub(super) const FA_WRENCH: char = '\u{f0ad}';
    pub(super) const OCT_TOOLS: char = '\u{f425}';
    pub(super) const FA_PUZZLE_PIECE: char = '\u{f12e}';
    pub(super) const FA_BOOK: char = '\u{f02d}';
    pub(super) const MD_COMMENT_QUESTION: char = '\u{f0817}';
    pub(super) const FA_BELL: char = '\u{f0f3}';
}

/// Each plain mark of a kind or a source with its extended one, after a shared
/// symbol map. A mark the map has no symbol for stays plain in both sets.
const EXTENDED: [(char, char); 15] = [
    (mark::EXECUTE, nerd::FA_TERMINAL),
    (mark::READ, nerd::FA_FILE_TEXT),
    (mark::EDIT, nerd::OCT_DIFF),
    (mark::DELETE, nerd::FA_TRASH),
    (mark::MOVE, nerd::MD_ARROW_COLLAPSE_RIGHT),
    (mark::SEARCH, nerd::FA_SEARCH),
    (mark::FETCH, nerd::FA_GLOBE),
    (mark::AGENT, nerd::FA_USERS),
    (mark::PLAN, nerd::MD_CLIPBOARD_LIST),
    (mark::OTHER, nerd::FA_WRENCH),
    (mark::BUILTIN, nerd::OCT_TOOLS),
    (mark::MCP, nerd::FA_PUZZLE_PIECE),
    (mark::SKILL, nerd::FA_BOOK),
    (mark::ASK, nerd::MD_COMMENT_QUESTION),
    (mark::NOTICE, nerd::FA_BELL),
];

impl Marks {
    /// What `auto` picks for a terminal whose XTVERSION reply names it `version`.
    pub(crate) fn for_terminal(version: &[u8]) -> Self {
        let name = version
            .split(|byte| matches!(byte, b' ' | b'('))
            .next()
            .unwrap_or_default();
        let ships = SHIPS_THE_SYMBOLS
            .iter()
            .any(|trusted| name.eq_ignore_ascii_case(trusted.as_bytes()));
        if ships { Self::Extended } else { Self::Plain }
    }

    /// The set `glyphs` asks for, `auto` keeping the one read off the terminal.
    pub(crate) fn picked(self, glyphs: Glyphs) -> Self {
        match glyphs {
            Glyphs::Plain => Self::Plain,
            Glyphs::Extended => Self::Extended,
            Glyphs::Auto => self,
        }
    }

    /// The mark this set draws for the plain mark `plain`.
    pub(crate) fn glyph(self, plain: char) -> char {
        match self {
            Self::Plain => plain,
            Self::Extended => EXTENDED
                .iter()
                .find(|(from, _)| *from == plain)
                .map_or(plain, |(_, to)| *to),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::Capabilities;
    use crate::text::cells;

    fn auto(replies: &[u8]) -> Marks {
        Capabilities::from_replies(replies, false)
            .picking(Glyphs::Auto)
            .marks
    }

    #[test]
    fn auto_is_extended_only_for_a_trusted_xtversion_reply() {
        for reply in [
            &b"\x1bP>|ghostty 1.2.3\x1b\\\x1b[?62c"[..],
            b"\x1bP>|WezTerm 20240203-110809-5046fc22\x1b\\\x1b[?62c",
            b"\x1b[?1u\x1bP>|wezterm\x1b\\\x1b[?62c",
        ] {
            assert_eq!(auto(reply), Marks::Extended, "{}", reply.escape_ascii());
        }
        for reply in [
            &b"\x1b[?62c"[..],
            b"",
            b"\x1bP>|tmux 3.5a\x1b\\\x1b[?62c",
            b"\x1bP>|kitty(0.39.1)\x1b\\\x1b[?62c",
            b"\x1bP>|XTerm(390)\x1b\\\x1b[?62c",
            b"\x1bP>|iTerm2 3.5.10\x1b\\\x1b[?62c",
            b"\x1bP>|ghostty-like 1.0\x1b\\\x1b[?62c",
            b"\x1bP>|\x1b\\\x1b[?62c",
            b"ghostty 1.2.3\x1b[?62c",
        ] {
            assert_eq!(auto(reply), Marks::Plain, "{}", reply.escape_ascii());
        }
    }

    #[test]
    fn the_file_wins_over_the_terminal() {
        let ghostty = b"\x1bP>|ghostty 1.2.3\x1b\\\x1b[?62c";
        let tmux = b"\x1bP>|tmux 3.5a\x1b\\\x1b[?62c";
        for (replies, glyphs, marks) in [
            (&ghostty[..], Glyphs::Plain, Marks::Plain),
            (tmux, Glyphs::Extended, Marks::Extended),
            (tmux, Glyphs::Auto, Marks::Plain),
        ] {
            let read = Capabilities::from_replies(replies, false).picking(glyphs);
            assert_eq!(read.marks, marks, "{glyphs:?}");
        }
    }

    #[test]
    fn every_mark_is_one_cell_in_either_set() {
        for (plain, extended) in EXTENDED {
            assert_eq!(cells(&plain.to_string()), 1, "{plain}");
            assert_eq!(cells(&extended.to_string()), 1, "{plain}");
            assert_eq!(Marks::Extended.glyph(plain), extended);
            assert_eq!(Marks::Plain.glyph(plain), plain);
        }
        let symbols: std::collections::HashSet<_> = EXTENDED.iter().map(|(_, to)| to).collect();
        assert_eq!(symbols.len(), EXTENDED.len(), "one symbol per mark");
        assert_eq!(Marks::Extended.glyph(mark::THOUGHT), mark::THOUGHT);
    }
}
