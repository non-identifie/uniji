//! Text in cells: what a run of it is drawn in, how wide it is, and how it is
//! cut or wrapped to a width.

use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};

use crate::theme::Scheme;
use crate::theme::{self, Role};

/// What fills the cells behind a run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Fill {
    #[default]
    None,
    /// What a person said.
    Prompt,
    /// A block that keeps its own lines: code, a file read, a diff.
    Panel,
}

/// How a run of text is drawn.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Ink {
    pub(crate) role: Option<Role>,
    pub(crate) fill: Fill,
    /// Bold, italic, underlined or struck: what a mark in the text asked for.
    pub(crate) marks: Modifier,
    /// The reference its cells open, by its place among its message's.
    pub(crate) link: Option<usize>,
}

impl Ink {
    pub(crate) const PROSE: Self = Self::plain(None);

    pub(crate) const fn plain(role: Option<Role>) -> Self {
        Self {
            role,
            fill: Fill::None,
            marks: Modifier::empty(),
            link: None,
        }
    }

    pub(crate) const fn of(role: Role) -> Self {
        Self::plain(Some(role))
    }

    pub(crate) const fn with(mut self, mark: Modifier) -> Self {
        self.marks = self.marks.union(mark);
        self
    }

    pub(crate) const fn leading_to(mut self, reference: usize) -> Self {
        self.link = Some(reference);
        self
    }

    pub(crate) const fn on(mut self, fill: Fill) -> Self {
        self.fill = fill;
        self
    }

    pub(crate) fn style(self, colour: Scheme) -> Style {
        let mut style = match self.fill {
            Fill::None => Style::new(),
            Fill::Prompt => theme::prompt(colour),
            Fill::Panel => theme::panel(colour),
        };
        if let Some(role) = self.role
            && self.fill != Fill::Prompt
        {
            style = style.patch(role.style(colour));
        }
        style.add_modifier(self.marks)
    }
}

/// Text drawn in one ink.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Run {
    pub(crate) text: String,
    pub(crate) ink: Ink,
}

impl Run {
    pub(crate) fn new(text: impl Into<String>, ink: Ink) -> Self {
        Self {
            text: text.into(),
            ink,
        }
    }

    pub(crate) fn prose(text: impl Into<String>) -> Self {
        Self::new(text, Ink::PROSE)
    }

    pub(crate) fn of(role: Role, text: impl Into<String>) -> Self {
        Self::new(text, Ink::of(role))
    }
}

pub(crate) fn line(runs: &[Run], colour: Scheme) -> Line<'static> {
    Line::from(
        runs.iter()
            .map(|run| Span::styled(run.text.clone(), run.ink.style(colour)))
            .collect::<Vec<_>>(),
    )
}

/// [`line`], with each run in [`Role::Ripple`] split into graphemes the thinking
/// ramp passes along, `beat` steps on.
pub(crate) fn line_at(runs: &[Run], colour: Scheme, beat: usize) -> Line<'static> {
    let mut spans = Vec::new();
    for run in runs {
        if run.ink.role != Some(Role::Ripple) {
            spans.push(Span::styled(run.text.clone(), run.ink.style(colour)));
            continue;
        }
        let letters: Vec<String> = Span::raw(run.text.as_str())
            .styled_graphemes(Style::new())
            .map(|grapheme| grapheme.symbol.to_string())
            .collect();
        let head = beat % (letters.len() + theme::RAMP);
        for (at, letter) in letters.into_iter().enumerate() {
            let style = match head.checked_sub(at) {
                Some(step) if step < theme::RAMP => theme::thinking(step, colour),
                _ => run.ink.style(colour),
            };
            spans.push(Span::styled(letter, style.add_modifier(run.ink.marks)));
        }
    }
    Line::from(spans)
}

pub(crate) fn cells(text: &str) -> usize {
    if text.is_ascii() {
        return text.len();
    }
    Span::raw(text).width()
}

fn letter_cells(letter: char) -> usize {
    if letter.is_ascii() {
        return 1;
    }
    cells(letter.encode_utf8(&mut [0; 4]))
}

pub(crate) fn runs_cells(runs: &[Run]) -> usize {
    runs.iter().map(|run| cells(&run.text)).sum()
}

/// `text` cut to `room` cells, its last one an ellipsis when something was cut.
pub(crate) fn fit(text: &str, room: usize) -> String {
    if cells(text) <= room {
        return text.to_string();
    }
    let mut kept = String::new();
    let mut taken = 0;
    for letter in text.chars() {
        let wide = letter_cells(letter);
        if taken + wide + 1 > room {
            break;
        }
        kept.push(letter);
        taken += wide;
    }
    if room > 0 {
        kept.push('…');
    }
    kept
}

/// As much of `text` as shows in `room` cells, and how many it takes.
pub(crate) fn within(text: &str, room: usize) -> (&str, usize) {
    let mut taken = 0;
    for (at, letter) in text.char_indices() {
        let wide = letter_cells(letter);
        if taken + wide > room {
            return (&text[..at], taken);
        }
        taken += wide;
    }
    (text, taken)
}

/// `text` cut to `room` cells with the ellipsis in its middle: what tells two
/// paths, addresses or patterns apart is at their end.
pub(crate) fn fit_middle(text: &str, room: usize) -> String {
    if cells(text) <= room {
        return text.to_string();
    }
    if room < 5 {
        return fit(text, room);
    }
    let tail_room = (room - 1).div_ceil(2);
    let head = fit(text, room - tail_room);
    let mut tail = Vec::new();
    let mut taken = 0;
    for letter in text.chars().rev() {
        let wide = letter_cells(letter);
        if taken + wide > tail_room {
            break;
        }
        tail.push(letter);
        taken += wide;
    }
    head.chars().chain(tail.into_iter().rev()).collect()
}

/// `runs` cut to `room` cells, the last one an ellipsis when something was cut.
pub(crate) fn fit_runs(runs: &[Run], room: usize) -> Vec<Run> {
    if runs_cells(runs) <= room {
        return runs.to_vec();
    }
    if room == 0 {
        return Vec::new();
    }
    let mut kept: Vec<(char, Ink)> = Vec::new();
    let mut taken = 0;
    let letters = runs
        .iter()
        .flat_map(|run| run.text.chars().map(move |letter| (letter, run.ink)));
    for (letter, ink) in letters {
        let wide = letter_cells(letter);
        if taken + wide + 1 > room {
            break;
        }
        kept.push((letter, ink));
        taken += wide;
    }
    let last = kept.last().map_or(Ink::PROSE, |(_, ink)| *ink);
    kept.push(('…', last));
    grouped(&kept)
}

/// `words` in lines of at most `width` cells, broken as [`wrap`] breaks them.
pub(crate) fn wrapped(words: &str, width: usize) -> Vec<String> {
    wrap(&[Run::of(Role::Faint, words)], width)
        .into_iter()
        .map(|line| line.iter().map(|run| run.text.as_str()).collect())
        .collect()
}

/// `runs` broken into lines of at most `width` cells: at a space where the line
/// has one, and anywhere in a token longer than the line. A newline in a run
/// always ends its line.
pub(crate) fn wrap(runs: &[Run], width: usize) -> Vec<Vec<Run>> {
    let width = width.max(1);
    let mut lines = Vec::new();
    let mut held: Vec<(char, Ink)> = Vec::new();
    let mut taken = 0;
    let mut last_space = None;
    let mut broken_by_width = false;

    let letters = runs
        .iter()
        .flat_map(|run| run.text.chars().map(move |letter| (letter, run.ink)));
    for (letter, ink) in letters {
        if letter == '\n' {
            lines.push(joined(&held));
            held.clear();
            taken = 0;
            last_space = None;
            broken_by_width = false;
            continue;
        }
        let wide = letter_cells(letter);
        if taken + wide > width {
            let carried = match last_space {
                Some(space) if letter != ' ' => {
                    let carried = held.split_off(space + 1);
                    held.pop();
                    carried
                }
                _ => Vec::new(),
            };
            lines.push(joined(&held));
            held = carried;
            taken = held.iter().map(|(letter, _)| letter_cells(*letter)).sum();
            last_space = None;
            broken_by_width = true;
        }
        if letter == ' ' {
            if held.is_empty() && broken_by_width {
                continue;
            }
            last_space = Some(held.len());
        }
        held.push((letter, ink));
        taken += wide;
    }
    if !held.is_empty() || lines.is_empty() {
        lines.push(joined(&held));
    }
    lines
}

fn joined(letters: &[(char, Ink)]) -> Vec<Run> {
    let mut end = letters.len();
    while end > 0 && letters[end - 1].0 == ' ' {
        end -= 1;
    }
    grouped(&letters[..end])
}

fn grouped(letters: &[(char, Ink)]) -> Vec<Run> {
    let mut runs: Vec<Run> = Vec::new();
    for (letter, ink) in letters {
        match runs.last_mut() {
            Some(run) if run.ink == *ink => run.text.push(*letter),
            _ => runs.push(Run::new(letter.to_string(), *ink)),
        }
    }
    runs
}

/// What a terminal would act on is left out, and a tab takes four cells: text
/// an agent or a tool wrote is drawn, never obeyed.
pub(crate) fn printable(text: &str) -> String {
    let mut shown = String::with_capacity(text.len());
    let mut letters = text.chars().peekable();
    while let Some(letter) = letters.next() {
        match letter {
            '\u{1b}' => skip_escape(&mut letters),
            '\t' => shown.push_str("    "),
            '\n' => shown.push('\n'),
            control if control.is_control() => {}
            other => shown.push(other),
        }
    }
    shown
}

/// [`printable`] for a field drawn on one line.
pub(crate) fn one_line(text: &str) -> String {
    printable(text).replace('\n', " ")
}

/// `text` with each control character drawn as a mark and nothing left out, for what a person
/// approves: [`printable`] drops whatever an escape sequence takes with it.
pub(crate) fn marked(text: &str) -> String {
    let mut shown = String::with_capacity(text.len());
    for letter in text.chars() {
        match letter {
            '\t' => shown.push_str("    "),
            '\n' => shown.push('\n'),
            '\u{7f}' => shown.push('␡'),
            control if control.is_control() => shown.push(control_picture(control)),
            other => shown.push(other),
        }
    }
    shown
}

fn control_picture(control: char) -> char {
    match u32::from(control) {
        code @ 0..=0x1f => char::from_u32(0x2400 + code),
        _ => None,
    }
    .unwrap_or(char::REPLACEMENT_CHARACTER)
}

/// A CSI sequence runs to its final byte, an OSC string to its terminator, and
/// any other escape takes one character.
fn skip_escape(letters: &mut std::iter::Peekable<std::str::Chars<'_>>) {
    match letters.next() {
        Some('[') => {
            for letter in letters.by_ref() {
                if ('\u{40}'..='\u{7e}').contains(&letter) {
                    break;
                }
            }
        }
        Some(']') => {
            while let Some(letter) = letters.next() {
                if letter == '\u{7}' {
                    break;
                }
                if letter == '\u{1b}' {
                    letters.next_if_eq(&'\\');
                    break;
                }
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(lines: &[Vec<Run>]) -> Vec<String> {
        lines
            .iter()
            .map(|line| line.iter().map(|run| run.text.as_str()).collect())
            .collect()
    }

    #[test]
    fn a_long_text_is_cut_to_its_room_with_an_ellipsis() {
        assert_eq!(fit("Release notes", 13), "Release notes");
        assert_eq!(fit("Release notes", 12), "Release not…");
        assert_eq!(fit("Release notes", 1), "…");
        assert_eq!(fit("Release notes", 0), "");
        assert_eq!(fit("日本語の題", 5), "日本…");
        assert_eq!(cells(&fit("日本語の題", 5)), 5);
        assert_eq!(cells(&fit("日本語の題", 6)), 5);
    }

    #[test]
    fn a_path_is_cut_in_its_middle() {
        let path = "crates/uniji-tui/src/transcript.rs";
        assert_eq!(fit_middle(path, 40), path);
        assert_eq!(fit_middle(path, 21), "crates/uni…nscript.rs");
        assert_eq!(cells(&fit_middle(path, 21)), 21);
        assert_eq!(fit_middle(path, 4), "cra…");
    }

    #[test]
    fn prose_wraps_at_a_space_and_a_long_token_anywhere() {
        let prose = [Run::prose("The gate waits on a warm build")];
        assert_eq!(
            words(&wrap(&prose, 12)),
            ["The gate", "waits on a", "warm build"]
        );
        assert_eq!(words(&wrap(&prose, 80)), ["The gate waits on a warm build"]);

        let token = [Run::prose("see /srv/demos/garden/a-very-long-path.rs now")];
        assert_eq!(
            words(&wrap(&token, 10)),
            [
                "see",
                "/srv/demos",
                "/garden/a-",
                "very-long-",
                "path.rs",
                "now"
            ]
        );
        assert_eq!(words(&wrap(&[], 10)), [""]);
    }

    #[test]
    fn a_newline_ends_its_line_and_an_ink_survives_the_break() {
        let bold = Ink::PROSE.with(Modifier::BOLD);
        let runs = [Run::prose("one\ntwo "), Run::new("three four", bold)];
        let lines = wrap(&runs, 9);
        assert_eq!(words(&lines), ["one", "two three", "four"]);
        assert_eq!(
            lines[1],
            [Run::prose("two "), Run::new("three", bold)],
            "each run keeps its ink"
        );
        assert_eq!(lines[2], [Run::new("four", bold)]);
    }

    #[test]
    fn what_a_terminal_would_act_on_is_left_out() {
        assert_eq!(
            printable(
                "\u{1b}[31mred\u{1b}[0m\tend\r\n\u{1b}]8;;http://x\u{7}link\u{1b}]8;;\u{1b}\\"
            ),
            "red    end\nlink"
        );
        assert_eq!(printable("bell\u{7} and \u{1b}c reset"), "bell and  reset");
    }

    #[test]
    fn runs_are_cut_with_one_ellipsis() {
        let runs = [Run::prose("docs/"), Run::of(Role::Dim, "behavior.md")];
        let cut = fit_runs(&runs, 9);
        assert_eq!(words(std::slice::from_ref(&cut)), ["docs/beh…"]);
        assert_eq!(cut[1].ink, Ink::of(Role::Dim));
        assert_eq!(fit_runs(&runs, 40), runs);
    }
}
