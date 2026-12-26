//! The composer: the draft a prompt is written in, the `@` paths completed in
//! it, and the start a new session's first prompt makes.

use std::path::{Path, PathBuf};

use ratatui::Frame;
use ratatui::layout::{Position, Rect};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Clear, Paragraph};
use uniji_client::merge::BackendId;
use uniji_protocol::directory::DirectoryEntry;
use uniji_protocol::session::NewSessionRequest;

use crate::text::{cells, fit, one_line};
use crate::theme::Scheme;
use crate::theme::{self, Role};

/// The most lines of a draft drawn at once: a longer one is the editor's.
const DRAFT_LINES: usize = 6;
/// The most paths listed at once under an `@`.
const LISTED: usize = 6;
const LEAD: &str = " › ";
const AT_REST: &str = "Write a prompt";
const QUEUED: &str = "queued · ";
const TAB: &str = "    ";

/// What the composer says over a draft it kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Said {
    pub(crate) words: String,
    /// Something did not complete, as opposed to something that waits.
    pub(crate) failed: bool,
}

/// What is written and not sent yet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Draft {
    text: String,
    /// A byte offset into `text`, on a character boundary.
    cursor: usize,
    pub(crate) said: Option<Said>,
}

impl Draft {
    /// What is written so far.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Where the next letter lands, as a byte offset into [`Self::text`].
    pub fn cursor(&self) -> usize {
        self.cursor
    }

    pub(crate) fn is_blank(&self) -> bool {
        self.text.trim().is_empty()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.text.is_empty() && self.said.is_none()
    }

    /// Line ends are read as one newline each, whatever wrote them.
    pub(crate) fn insert(&mut self, typed: &str) {
        let typed = typed.replace("\r\n", "\n").replace('\r', "\n");
        self.text.insert_str(self.cursor, &typed);
        self.cursor += typed.len();
        self.said = None;
    }

    pub(crate) fn backspace(&mut self) {
        if let Some(before) = self.text[..self.cursor].chars().next_back() {
            self.cursor -= before.len_utf8();
            self.text.remove(self.cursor);
            self.said = None;
        }
    }

    pub(crate) fn delete(&mut self) {
        if self.cursor < self.text.len() {
            self.text.remove(self.cursor);
            self.said = None;
        }
    }

    pub(crate) fn left(&mut self) {
        if let Some(before) = self.text[..self.cursor].chars().next_back() {
            self.cursor -= before.len_utf8();
        }
    }

    pub(crate) fn right(&mut self) {
        if let Some(after) = self.text[self.cursor..].chars().next() {
            self.cursor += after.len_utf8();
        }
    }

    pub(crate) fn set(&mut self, text: String) {
        self.cursor = text.len();
        self.text = text;
        self.said = None;
    }

    pub(crate) fn take(&mut self) -> String {
        self.cursor = 0;
        self.said = None;
        std::mem::take(&mut self.text)
    }

    /// Puts `text` back ahead of what was typed since, a blank line between.
    pub(crate) fn give_back(&mut self, text: &str) {
        let since = std::mem::take(&mut self.text);
        self.text = if since.trim().is_empty() {
            text.to_string()
        } else {
            format!("{text}\n\n{since}")
        };
        self.cursor = self.text.len();
    }

    pub(crate) fn replace(&mut self, range: std::ops::Range<usize>, with: &str) {
        self.cursor = range.start + with.len();
        self.text.replace_range(range, with);
        self.said = None;
    }
}

/// What a new session starts with, and the words that say so.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Chosen {
    pub(crate) backend: BackendId,
    pub(crate) request: NewSessionRequest,
    /// The backend, the agent, the directory and the worktree, as picked.
    pub(crate) words: Vec<String>,
}

/// A session not made yet: what it starts with, and its first prompt's draft.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Fresh {
    pub(crate) chosen: Chosen,
    pub(crate) draft: Draft,
}

/// A new session whose first prompt was sent, until its backend lists it.
#[derive(Debug, Clone, PartialEq)]
pub struct Starting {
    pub(crate) token: u64,
    pub(crate) chosen: Chosen,
    pub(crate) prompt: String,
    /// Why the backend did not make the session, once it answered so.
    pub(crate) refused: Option<String>,
}

impl Starting {
    /// The first prompt, sent once the session is made.
    pub fn prompt(&self) -> &str {
        &self.prompt
    }

    /// Why the session was not made, or `None` while its backend has not answered.
    pub fn refusal(&self) -> Option<&str> {
        self.refused.as_deref()
    }

    /// What its row of the session list says under its title.
    pub fn words(&self) -> String {
        match &self.refused {
            Some(reason) => format!("not started · {}", one_line(reason)),
            None => format!("starting · {}", one_line(&self.prompt)),
        }
    }
}

/// The `@` word the cursor is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AtWord<'a> {
    /// Where its `@` is.
    at: usize,
    quoted: bool,
    /// What follows the `@`, and the quote, up to the cursor.
    typed: &'a str,
}

impl AtWord<'_> {
    fn parent(&self) -> Option<&str> {
        self.typed.rsplit_once('/').map(|(parent, _)| parent)
    }

    fn name(&self) -> &str {
        self.typed
            .rsplit_once('/')
            .map_or(self.typed, |(_, name)| name)
    }

    fn directory_under(&self, base: &Path) -> PathBuf {
        match self.parent() {
            Some("") => PathBuf::from("/"),
            Some(parent) => base.join(parent),
            None => base.to_path_buf(),
        }
    }

    /// How much of `after`, the text that follows the cursor, is still the
    /// word: up to the next blank space, or through the quote that closes it.
    /// A quote left open ends at the cursor, since the line's rest may be prose.
    fn rest(&self, after: &str) -> usize {
        if !self.quoted {
            return after.find(char::is_whitespace).unwrap_or(after.len());
        }
        match after.find(['"', '\n']) {
            Some(closing) if after[closing..].starts_with('"') => closing + 1,
            _ => 0,
        }
    }

    /// The word once `entry` is taken: a directory stays open for the next
    /// name, and a path holding a space is quoted.
    fn taking(&self, entry: &DirectoryEntry) -> String {
        let path = match self.parent() {
            Some(parent) => format!("{parent}/{}", entry.name),
            None => entry.name.clone(),
        };
        let quoted = self.quoted || path.contains(char::is_whitespace);
        match (quoted, entry.browsable) {
            (false, true) => format!("@{path}/"),
            (false, false) => format!("@{path} "),
            (true, true) => format!("@\"{path}/"),
            (true, false) => format!("@\"{path}\" "),
        }
    }
}

fn at_word(text: &str, cursor: usize) -> Option<AtWord<'_>> {
    let before = text.get(..cursor)?;
    let starts_a_word = |at: usize| {
        before[..at]
            .chars()
            .next_back()
            .is_none_or(char::is_whitespace)
    };
    if let Some(at) = before.rfind("@\"") {
        let typed = &before[at + 2..];
        if !typed.contains(['"', '\n']) && starts_a_word(at) {
            return Some(AtWord {
                at,
                quoted: true,
                typed,
            });
        }
    }
    let at = before
        .char_indices()
        .rev()
        .find(|(_, letter)| letter.is_whitespace())
        .map_or(0, |(space, letter)| space + letter.len_utf8());
    before[at..].strip_prefix('@').map(|typed| AtWord {
        at,
        quoted: false,
        typed,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Listing {
    Asked,
    Read(Vec<DirectoryEntry>),
    Refused(String),
}

/// The paths offered under the `@` word the cursor is in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Completion {
    at: usize,
    directory: PathBuf,
    pub(crate) token: u64,
    listing: Listing,
    name: String,
    selected: usize,
}

impl Completion {
    /// The directory the names are read from, on the session's host.
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// The names that start with what is typed, whatever its case, in the
    /// backend's order. None until the backend has answered.
    pub fn matches(&self) -> Vec<&DirectoryEntry> {
        let Listing::Read(entries) = &self.listing else {
            return Vec::new();
        };
        let typed = self.name.to_lowercase();
        entries
            .iter()
            .filter(|entry| entry.name.to_lowercase().starts_with(&typed))
            .collect()
    }

    /// Whether the backend has answered for the directory.
    pub fn answered(&self) -> bool {
        self.listing != Listing::Asked
    }

    /// Why the backend lists nothing there: a directory outside what it
    /// lets a client browse, one it cannot read, a link that did not carry the
    /// request, or a reply that is not a listing.
    pub fn refused(&self) -> Option<&str> {
        match &self.listing {
            Listing::Refused(reason) => Some(reason),
            _ => None,
        }
    }

    /// The match Tab takes.
    pub fn selected(&self) -> Option<&DirectoryEntry> {
        self.matches().get(self.selected).copied()
    }

    pub(crate) fn step(&mut self, forward: bool) {
        let last = self.matches().len().saturating_sub(1);
        self.selected = if forward {
            (self.selected + 1).min(last)
        } else {
            self.selected.saturating_sub(1)
        };
    }

    pub(crate) fn read(&mut self, answer: Result<Vec<DirectoryEntry>, String>) {
        self.listing = answer.map_or_else(Listing::Refused, Listing::Read);
        self.selected = 0;
    }

    /// Writes the selected match into `draft` in place of the whole word,
    /// what follows the cursor in it included.
    pub(crate) fn take(&self, draft: &mut Draft) -> bool {
        let taken = self.selected().and_then(|entry| {
            let word = at_word(&draft.text, draft.cursor)?;
            let end = draft.cursor + word.rest(&draft.text[draft.cursor..]);
            let mut taken = word.taking(entry);
            if draft.text[end..].starts_with(char::is_whitespace) && taken.ends_with(' ') {
                taken.pop();
            }
            Some((word.at..end, taken))
        });
        match taken {
            Some((range, word)) => {
                draft.replace(range, &word);
                true
            }
            None => false,
        }
    }
}

/// What the `@` word under `draft`'s cursor completes from: `held` when it
/// already lists that word's directory, else a completion to ask `token` for.
/// `None` where the cursor is in no `@` word, or in the one `dismissed` names.
pub(crate) fn completing(
    draft: &Draft,
    base: &Path,
    held: Option<Completion>,
    dismissed: Option<usize>,
    token: u64,
) -> Option<Completion> {
    let word = at_word(&draft.text, draft.cursor)?;
    if dismissed == Some(word.at) {
        return None;
    }
    let directory = word.directory_under(base);
    let name = word.name().to_string();
    match held {
        Some(held) if held.at == word.at && held.directory == directory => {
            let selected = if held.name == name { held.selected } else { 0 };
            Some(Completion {
                name,
                selected,
                ..held
            })
        }
        _ => Some(Completion {
            at: word.at,
            directory,
            token,
            listing: Listing::Asked,
            name,
            selected: 0,
        }),
    }
}

pub(crate) fn at_word_start(draft: &Draft) -> Option<usize> {
    at_word(&draft.text, draft.cursor).map(|word| word.at)
}

struct Laid {
    lines: Vec<String>,
    /// The cursor's line and its cell on it.
    cursor: (usize, usize),
}

/// The draft's lines cut to `room` cells each. A tab is drawn as spaces, and
/// no other control character is drawn.
fn lay(draft: &Draft, room: usize) -> Laid {
    let room = room.max(1);
    let mut lines = vec![String::new()];
    let mut taken = 0;
    let mut cursor = (0, 0);
    for (at, letter) in draft.text.char_indices() {
        if at == draft.cursor {
            cursor = (lines.len() - 1, taken);
        }
        if letter == '\n' {
            lines.push(String::new());
            taken = 0;
            continue;
        }
        let mut held = [0; 4];
        let shown: &str = match letter {
            '\t' => TAB,
            control if control.is_control() => continue,
            _ => letter.encode_utf8(&mut held),
        };
        let wide = cells(shown);
        if taken + wide > room {
            lines.push(String::new());
            taken = 0;
            if at == draft.cursor {
                cursor = (lines.len() - 1, 0);
            }
        }
        if let Some(line) = lines.last_mut() {
            line.push_str(shown);
        }
        taken += wide;
    }
    if draft.cursor >= draft.text.len() {
        cursor = (lines.len() - 1, taken);
    }
    Laid { lines, cursor }
}

fn room(width: u16) -> usize {
    usize::from(width).saturating_sub(cells(LEAD) + 1)
}

/// The rows the composer takes in a pane `width` cells wide: a rule, the
/// prompt queued behind the turn, what it says over the draft, and the
/// draft's lines.
pub(crate) fn height(draft: &Draft, queued: Option<&str>, width: u16) -> u16 {
    let lines = lay(draft, room(width)).lines.len().min(DRAFT_LINES);
    let said = usize::from(draft.said.is_some());
    let queued = usize::from(queued.is_some());
    u16::try_from(1 + queued + said + lines).unwrap_or(u16::MAX)
}

/// The queued prompt is drawn on one line, as much of it as fits.
pub(crate) fn draw(
    frame: &mut Frame,
    area: Rect,
    draft: &Draft,
    queued: Option<&str>,
    keyboard: bool,
    colour: Scheme,
) {
    let width = usize::from(area.width);
    let laid = lay(draft, room(area.width));
    let mut lines = vec![Line::styled(
        format!(" {}", "─".repeat(width.saturating_sub(2))),
        Role::Ghost.style(colour),
    )];
    if let Some(queued) = queued {
        let text = fit(&one_line(queued), width.saturating_sub(cells(QUEUED) + 1));
        lines.push(Line::from(vec![
            Span::styled(format!(" {QUEUED}"), Role::Dim.style(colour)),
            Span::raw(text),
        ]));
    }
    if let Some(said) = &draft.said {
        let role = if said.failed {
            Role::Failure
        } else {
            Role::Dim
        };
        lines.push(Line::styled(
            fit(&format!(" {}", one_line(&said.words)), width),
            role.style(colour),
        ));
    }
    let head = lines.len();
    let shown = DRAFT_LINES
        .min(usize::from(area.height).saturating_sub(head))
        .max(1);
    let first = (laid.cursor.0 + 1).saturating_sub(shown);
    for (at, line) in laid.lines.iter().enumerate().skip(first).take(shown) {
        let lead = if at == 0 { LEAD } else { "   " };
        let mut spans = vec![Span::styled(lead, Role::Accent.style(colour))];
        if draft.text.is_empty() {
            spans.push(Span::styled(AT_REST, Role::Ghost.style(colour)));
        } else {
            spans.push(Span::raw(line.clone()));
        }
        lines.push(Line::from(spans));
    }
    frame.render_widget(Paragraph::new(lines), area);
    if keyboard {
        let row = head + laid.cursor.0 - first;
        let column = cells(LEAD) + laid.cursor.1;
        frame.set_cursor_position(Position::new(
            area.x
                .saturating_add(u16::try_from(column).unwrap_or(u16::MAX))
                .min(area.right().saturating_sub(1)),
            area.y
                .saturating_add(u16::try_from(row).unwrap_or(u16::MAX))
                .min(area.bottom().saturating_sub(1)),
        ));
    }
}

/// The list covers the last rows of `above`, so it sits on the composer's rule.
pub(crate) fn draw_completion(
    frame: &mut Frame,
    above: Rect,
    completion: &Completion,
    colour: Scheme,
) {
    let width = usize::from(above.width);
    let matches = completion.matches();
    let said = match &completion.listing {
        Listing::Asked => Some("reading…".to_string()),
        Listing::Refused(reason) => Some(format!("no path can be read here: {reason}")),
        Listing::Read(_) if matches.is_empty() => Some("no path by that name".to_string()),
        Listing::Read(_) => None,
    };
    let mut lines = Vec::new();
    if let Some(said) = said {
        lines.push(Line::styled(
            fit(&format!("   {said}"), width),
            Role::Dim.style(colour),
        ));
    }
    let listed = LISTED.min(usize::from(above.height).saturating_sub(lines.len()));
    let first = (completion.selected + 1).saturating_sub(listed);
    for (at, entry) in matches.iter().enumerate().skip(first).take(listed) {
        let here = at == completion.selected;
        let mark = if here { " › " } else { "   " };
        let tail = if entry.browsable { "/" } else { "" };
        let name = fit(
            &format!("{}{tail}", one_line(&entry.name)),
            width.saturating_sub(4),
        );
        let line = Line::from(format!("{mark}{name}"));
        lines.push(if here {
            line.style(theme::selected(colour))
        } else {
            line
        });
    }
    let rows = u16::try_from(lines.len())
        .unwrap_or(u16::MAX)
        .min(above.height);
    let area = Rect {
        y: above.bottom() - rows,
        height: rows,
        ..above
    };
    frame.render_widget(Clear, area);
    frame.render_widget(Paragraph::new(lines), area);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn draft(text: &str) -> Draft {
        let mut draft = Draft::default();
        draft.insert(text);
        draft
    }

    fn entry(name: &str, browsable: bool) -> DirectoryEntry {
        DirectoryEntry {
            name: name.to_string(),
            path: PathBuf::from("/work").join(name),
            browsable,
            is_repo_root: None,
        }
    }

    #[test]
    fn the_selected_completion_stays_drawn_where_fewer_rows_fit() {
        let typed = draft("@");
        let mut completion =
            completing(&typed, Path::new("/work"), None, None, 1).expect("a completion");
        completion.read(Ok(["a1", "a2", "a3", "a4", "a5", "a6"]
            .into_iter()
            .map(|name| entry(name, false))
            .collect()));
        for _ in 0..5 {
            completion.step(true);
        }
        let backend = ratatui::backend::TestBackend::new(30, 3);
        let mut terminal = ratatui::Terminal::new(backend).expect("a terminal");
        terminal
            .draw(|frame| draw_completion(frame, frame.area(), &completion, Scheme::Off))
            .expect("draws");
        let buffer = terminal.backend().buffer();
        let rows: Vec<String> = buffer
            .content()
            .chunks(usize::from(buffer.area.width))
            .map(|cells| cells.iter().map(ratatui::buffer::Cell::symbol).collect())
            .collect();
        assert_eq!(
            rows.iter().map(|row| row.trim_end()).collect::<Vec<_>>(),
            ["   a4", "   a5", " › a6"]
        );
    }

    #[test]
    fn a_draft_is_edited_at_its_cursor() {
        let mut draft = draft("héllo");
        draft.left();
        draft.left();
        draft.backspace();
        assert_eq!((draft.text(), draft.cursor()), ("hélo", 3));
        draft.left();
        draft.delete();
        assert_eq!((draft.text(), draft.cursor()), ("hlo", 1));
        draft.right();
        draft.insert("al\r\n");
        assert_eq!(draft.text(), "hlal\no");
        draft.right();
        draft.right();
        draft.delete();
        assert_eq!(draft.text(), "hlal\no", "nothing follows the cursor");

        assert_eq!(draft.take(), "hlal\no");
        assert_eq!((draft.text(), draft.cursor()), ("", 0));
        draft.backspace();
        draft.left();
        assert_eq!(draft, Draft::default());
    }

    #[test]
    fn a_prompt_given_back_leads_what_was_typed_since() {
        let mut held = Draft::default();
        held.give_back("first");
        assert_eq!(held.text(), "first");

        let mut held = draft("typed since");
        held.give_back("first");
        assert_eq!(held.text(), "first\n\ntyped since");
        assert_eq!(held.cursor(), held.text().len());
    }

    #[test]
    fn an_at_starts_a_word_or_is_text() {
        fn word(text: &str) -> Option<(usize, &str)> {
            at_word(text, text.len()).map(|word| (word.at, word.typed))
        }
        assert_eq!(word("@"), Some((0, "")));
        assert_eq!(word("read @src/ma"), Some((5, "src/ma")));
        assert_eq!(word("line\n@a"), Some((5, "a")));
        assert_eq!(word("mail a@b"), None, "an address is no path");
        assert_eq!(word("@src/main.rs then"), None, "the cursor left the word");
        assert_eq!(word("see @\"my dir/fi"), Some((4, "my dir/fi")));
        assert_eq!(
            word("see @\"my dir/file\" and"),
            None,
            "the quote is closed"
        );
        assert_eq!(at_word("@src", 2).map(|word| word.typed), Some("s"));
    }

    #[test]
    fn a_word_names_the_directory_it_reads() {
        let base = Path::new("/work");
        let directory = |text: &str| {
            at_word(text, text.len())
                .expect("an @ word")
                .directory_under(base)
        };
        assert_eq!(directory("@"), base);
        assert_eq!(directory("@ma"), base);
        assert_eq!(directory("@src/"), base.join("src"));
        assert_eq!(directory("@src/bin/ma"), base.join("src/bin"));
        assert_eq!(directory("@/etc/ho"), Path::new("/etc"));
        assert_eq!(directory("@/et"), Path::new("/"));
    }

    #[test]
    fn taking_a_match_writes_its_path() {
        let taken = |text: &str, entry: &DirectoryEntry| {
            at_word(text, text.len()).expect("an @ word").taking(entry)
        };
        assert_eq!(taken("@sr", &entry("src", true)), "@src/");
        assert_eq!(taken("@src/ma", &entry("main.rs", false)), "@src/main.rs ");
        assert_eq!(taken("@my", &entry("my notes", true)), "@\"my notes/");
        assert_eq!(
            taken("@\"my notes/to", &entry("to do.md", false)),
            "@\"my notes/to do.md\" "
        );
    }

    #[test]
    fn a_match_taken_inside_a_word_replaces_the_whole_word() {
        let base = Path::new("/work");
        let taken = |text: &str, back: usize, entry: DirectoryEntry| {
            let mut typed = draft(text);
            for _ in 0..back {
                typed.left();
            }
            let mut held = completing(&typed, base, None, None, 1).expect("an @ word");
            held.read(Ok(vec![entry]));
            assert!(held.take(&mut typed));
            (typed.text().to_string(), typed.cursor())
        };
        assert_eq!(
            taken("@src/main.rs then", 10, entry("main.rs", false)),
            ("@src/main.rs then".to_string(), 12),
            "the letters after the cursor go with the word, and one space stays"
        );
        assert_eq!(
            taken("@src/ma", 0, entry("main.rs", false)),
            ("@src/main.rs ".to_string(), 13)
        );
        assert_eq!(
            taken(
                "see @\"my notes/to do.md\" and",
                11,
                entry("to do.md", false)
            ),
            ("see @\"my notes/to do.md\" and".to_string(), 24),
            "through the quote that closes it"
        );
        assert_eq!(
            taken("@\"my no and more", 9, entry("my notes", true)),
            ("@\"my notes/ and more".to_string(), 11),
            "a quote left open ends at the cursor"
        );
    }

    #[test]
    fn a_completion_narrows_and_keeps_its_listing_within_a_directory() {
        let base = Path::new("/work");
        let mut typed = draft("read @");
        let mut held = completing(&typed, base, None, None, 1).expect("an @ word");
        assert_eq!(held.directory(), base);
        assert_eq!(held.matches(), [] as [&DirectoryEntry; 0], "not read yet");
        held.read(Ok(vec![
            entry("src", true),
            entry("Shell.md", false),
            entry("notes.md", false),
        ]));
        assert_eq!(held.matches().len(), 3);

        typed.insert("s");
        let mut held = completing(&typed, base, Some(held), None, 2).expect("an @ word");
        assert_eq!(held.token, 1, "the same directory is not asked for again");
        let names: Vec<&str> = held
            .matches()
            .iter()
            .map(|entry| entry.name.as_str())
            .collect();
        assert_eq!(names, ["src", "Shell.md"], "whatever the case");
        held.step(true);
        held.step(true);
        assert_eq!(
            held.selected().map(|entry| entry.name.as_str()),
            Some("Shell.md")
        );
        held.step(false);

        assert!(held.take(&mut typed));
        assert_eq!(typed.text(), "read @src/");
        let below = completing(&typed, base, Some(held), None, 3).expect("an @ word");
        assert_eq!(below.token, 3, "another directory is asked for");
        assert_eq!(below.directory(), base.join("src"));

        assert_eq!(
            completing(&typed, base, None, at_word_start(&typed), 4),
            None,
            "a dismissed word offers nothing"
        );
    }

    #[test]
    fn a_draft_wraps_at_its_room_and_keeps_its_cursor() {
        let mut typed = draft("abcdef\n\tgh");
        let laid = lay(&typed, 4);
        assert_eq!(laid.lines, ["abcd", "ef", "    ", "gh"]);
        assert_eq!(laid.cursor, (3, 2));
        for _ in 0..4 {
            typed.left();
        }
        assert_eq!(lay(&typed, 4).cursor, (1, 2), "at the end of `ef`");
        assert_eq!(height(&typed, None, 8), 5, "a rule over four lines");
        assert_eq!(height(&Draft::default(), None, 80), 2);
        assert_eq!(height(&Draft::default(), Some("next"), 80), 3);
    }
}
