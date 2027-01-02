//! Reading an open transcript: a search through it, the cursor on its blocks,
//! a block copied, and the whole of it handed to a pager.

use std::num::NonZeroU16;
use std::ops::Range;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::Frame;
use ratatui::buffer::{Buffer, CellDiffOption};
use ratatui::layout::Rect;
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;

use crate::capabilities::Capabilities;
use crate::composer::Said;
use crate::draw::put_cursor;
use crate::keymap::{self, Action};
use crate::marks::Marks;
use crate::page::{self, Anchor, Laid, Rest};
use crate::rows::{Body, DiffLine, Kind, Level, Name, Row};
use crate::shell::{Pane, Shell};
use crate::text::{cells, fit, within};
use crate::theme::Role;
use crate::theme::Scheme;

/// The lines one turn of a mouse wheel scrolls.
const WHEEL: usize = 3;

/// A search of the open transcript: what was typed, and which hit the window
/// is on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Find {
    pub(crate) query: String,
    /// An index into the hits, counted from the transcript's first line.
    at: Option<usize>,
}

/// The page laid for the transcript's window, how tall the window is, and
/// the page's line the window starts at.
pub(crate) struct Window {
    pub(crate) lines: Vec<Laid>,
    pub(crate) height: usize,
    pub(crate) top: usize,
}

impl Window {
    pub(crate) fn bottom(&self) -> usize {
        self.lines.len().saturating_sub(self.height)
    }

    /// Where the window is held to start at `top`, or `None` where that is
    /// the newest lines, which it then follows.
    pub(crate) fn held_at(&self, top: usize) -> Option<Anchor> {
        self.lines
            .get(top)
            .filter(|_| top < self.bottom())
            .map(Anchor::of)
    }
}

impl Shell {
    pub(crate) fn window(&self) -> Option<Window> {
        let body = self.transcript_lines(self.window_area())?;
        let lines = self.page(body.width, Marks::Plain, self.hyperlinks);
        let height = usize::from(body.height);
        let top = page::top(&lines, self.held_at, height);
        Some(Window { lines, height, top })
    }

    /// Whether the search of the transcript takes what is typed.
    pub(crate) fn find_has_the_keyboard(&self) -> bool {
        self.find.is_some() && self.front == Pane::Transcript && !self.an_overlay_has_the_keyboard()
    }

    /// What the transcript's search holds, or `None` while it is closed.
    pub fn finding(&self) -> Option<&str> {
        self.find.as_ref().map(|find| find.query.as_str())
    }

    /// Which hit of how many the window is on, the first counted as 1: `(0,
    /// 0)` where nothing matches, and `None` while the search is closed.
    pub fn found(&self) -> Option<(usize, usize)> {
        let find = self.find.as_ref()?;
        let hits = self.window().map(|window| hits(&window.lines, &find.query));
        let count = hits.map_or(0, |hits| hits.len());
        Some(match find.at {
            Some(at) if count > 0 => (at.min(count - 1) + 1, count),
            _ => (0, count),
        })
    }

    pub(crate) fn toggle_find(&mut self) {
        if self.open().is_none() {
            return;
        }
        self.front = Pane::Transcript;
        self.find = match self.find {
            Some(_) => None,
            None => Some(Find::default()),
        };
    }

    /// The search's own keys: what is typed narrows it to the newest hit,
    /// Enter and Up step to the hit before, Down to the hit after, Escape
    /// closes it where it stands. `false` for a key it has no use for.
    pub(crate) fn press_in_the_find(&mut self, key: KeyEvent) -> bool {
        let Some(find) = &mut self.find else {
            return false;
        };
        let typing = key.modifiers.difference(KeyModifiers::SHIFT).is_empty();
        match key.code {
            KeyCode::Esc => self.find = None,
            KeyCode::Enter | KeyCode::Up => self.go_to_hit(Some(false)),
            KeyCode::Down => self.go_to_hit(Some(true)),
            KeyCode::Backspace => {
                find.query.pop();
                self.go_to_hit(None);
            }
            KeyCode::Char(typed) if typing => {
                find.query.push(typed);
                self.go_to_hit(None);
            }
            _ => return false,
        }
        true
    }

    /// Moves the window to a hit: the newest with `None`, else the one after
    /// or before the one it is on, round from either end.
    fn go_to_hit(&mut self, forward: Option<bool>) {
        let (Some(window), Some(find)) = (self.window(), &self.find) else {
            return;
        };
        let hits = hits(&window.lines, &find.query);
        let Some(last) = hits.len().checked_sub(1) else {
            if let Some(find) = &mut self.find {
                find.at = None;
            }
            return;
        };
        let at = match (forward, find.at) {
            (Some(true), Some(at)) if at < last => at + 1,
            (Some(true), Some(_)) => 0,
            (Some(false), Some(at)) => at.checked_sub(1).unwrap_or(last),
            _ => last,
        };
        let line = hits[at];
        if let Some(find) = &mut self.find {
            find.at = Some(at);
        }
        let lead_in = window.height / 3;
        self.held_at = window.held_at(line.saturating_sub(lead_in));
        if window.lines[line].block {
            self.cursor = Some(Rest::of(&window.lines[line]));
        }
    }

    /// Moves the cursor a block up or down, and the window with it until the
    /// block shows. A cursor resting nowhere starts on the newest block in view.
    pub(crate) fn step_block(&mut self, forward: bool) {
        let Some(window) = self.window() else {
            return;
        };
        let blocks = page::blocks(&window.lines);
        let at = match self.resting(&window.lines, &blocks) {
            Some(at) if forward => (at + 1).min(blocks.len().saturating_sub(1)),
            Some(at) => at.saturating_sub(1),
            None => match newest_in_view(&window, &blocks) {
                Some(at) => at,
                None => return,
            },
        };
        let (rest, range) = blocks[at].clone();
        self.cursor = Some(rest);
        self.offer = None;
        self.reveal(&window, &range);
    }

    /// The cursor's block among `blocks`: the one it rests on, else the first
    /// after it once that one is no longer drawn.
    fn resting(&self, lines: &[Laid], blocks: &[(Rest, Range<usize>)]) -> Option<usize> {
        let rest = self.cursor?;
        blocks
            .iter()
            .position(|(held, _)| *held == rest)
            .or_else(|| {
                let after = lines.iter().position(|laid| laid.entry >= rest.entry)?;
                blocks.iter().position(|(_, range)| range.start >= after)
            })
            .or_else(|| blocks.len().checked_sub(1))
    }

    /// The block the cursor is drawn on among `lines`: its own, else the next
    /// drawn once its own is not.
    fn drawn_cursor(&self, lines: &[Laid]) -> Option<Rest> {
        let blocks = page::blocks(lines);
        let at = self.resting(lines, &blocks)?;
        Some(blocks[at].0)
    }

    /// Scrolls the least that brings `range` into the window, its first line
    /// first where it is taller than the window.
    fn reveal(&mut self, window: &Window, range: &Range<usize>) {
        let top = if range.start < window.top {
            range.start
        } else if range.end > window.top + window.height {
            range.start.min(range.end.saturating_sub(window.height))
        } else {
            return;
        };
        self.held_at = window.held_at(top);
    }

    /// The row the cursor is drawn on.
    pub(crate) fn row_under_cursor(&self) -> Option<Row> {
        let window = self.window()?;
        let rest = self.drawn_cursor(&window.lines)?;
        self.rows(self.level)
            .into_iter()
            .find(|row| row.entry == rest.entry && row.slot == rest.slot)
    }

    /// The text of the block the cursor rests on, as Copy takes it.
    pub fn under_cursor(&self) -> Option<String> {
        self.row_under_cursor().and_then(|row| text_of(&row.kind))
    }

    pub(crate) fn copy_block(&mut self) {
        if self.cursor.is_none() {
            self.step_block(false);
        }
        self.offer = None;
        self.to_copy = self.under_cursor();
    }

    /// The block the person asked to copy since the last call.
    pub fn take_copy(&mut self) -> Option<String> {
        self.to_copy.take()
    }

    /// Takes whether the copy of `text` reached the clipboard. Where it did
    /// not, the composer says so and the pager is offered the block.
    pub fn copied(&mut self, text: String, reached: bool) {
        let words = if reached {
            "Copied the block".to_string()
        } else {
            not_copied()
        };
        if let Some(draft) = self.draft_mut() {
            draft.said = Some(Said {
                words,
                failed: !reached,
            });
        }
        self.offer = (!reached).then_some(text);
    }

    /// The whole transcript, at the level that shows the most, as plain
    /// lines the window's width; or the block the clipboard did not take while
    /// the composer still offers it, or the ask the card cuts.
    pub(crate) fn page_transcript(&mut self) {
        let offered = self.offer.clone();
        let still_said = self
            .said()
            .is_some_and(|said| said.ends_with(&not_copied()));
        if let Some(block) = offered.filter(|_| still_said) {
            self.to_page = Some(block);
            return;
        }
        let window = self.window_area();
        if let Some(docked) = self.cut_ask(window).or_else(|| self.cut_request(window)) {
            self.to_page = Some(docked);
            return;
        }
        let rows = self.rows(Level::Full);
        if rows.is_empty() {
            return;
        }
        let width = self.window_area().width;
        let lines = page::lay(&rows, usize::from(width), Marks::Plain, false);
        let mut text = String::new();
        for laid in &lines {
            let line: String = laid.runs.iter().map(|run| run.text.as_str()).collect();
            text.push_str(line.trim_end());
            text.push('\n');
        }
        self.to_page = Some(text);
    }

    /// What the person asked to read in their pager since the last call.
    pub fn take_page(&mut self) -> Option<String> {
        self.to_page.take()
    }

    /// Takes whether the pager ran, and says why where it did not.
    pub fn paged(&mut self, ran: Result<(), String>) {
        let Err(reason) = ran else {
            return;
        };
        if let Some(draft) = self.draft_mut() {
            draft.said = Some(Said {
                words: format!("The pager did not run: {reason}"),
                failed: true,
            });
        }
    }

    /// Whether the terminal's mouse reaches the client. It does not until the
    /// palette asks, so the terminal selects what is on screen.
    pub fn mouse_captured(&self) -> bool {
        self.mouse
    }

    /// A turn of the mouse wheel: it scrolls the transcript at the front, and
    /// moves the list's selection.
    pub fn wheel(&mut self, up: bool) {
        match self.front {
            Pane::List => self.step(!up),
            Pane::Transcript => {
                let Some(window) = self.window() else {
                    return;
                };
                let top = if up {
                    window.top.saturating_sub(WHEEL)
                } else {
                    window.top + WHEEL
                };
                self.held_at = window.held_at(top);
            }
        }
    }
}

fn newest_in_view(window: &Window, blocks: &[(Rest, Range<usize>)]) -> Option<usize> {
    let end = window.top + window.height;
    blocks
        .iter()
        .rposition(|(_, range)| range.start < end)
        .or_else(|| blocks.len().checked_sub(1))
}

/// The page's lines that hold `query`, whatever its case.
fn hits(lines: &[Laid], query: &str) -> Vec<usize> {
    if query.is_empty() {
        return Vec::new();
    }
    let query = query.to_lowercase();
    lines
        .iter()
        .enumerate()
        .filter(|(_, laid)| {
            let line: String = laid.runs.iter().map(|run| run.text.as_str()).collect();
            line.to_lowercase().contains(&query)
        })
        .map(|(at, _)| at)
        .collect()
}

pub(crate) fn not_copied() -> String {
    let pager = keymap::named(Action::Pager);
    format!("Could not reach the clipboard: {pager} opens the block in the pager")
}

/// A block's text as it was written, not as it is laid out: a prompt or a
/// message whole, a call's name, answer and what it holds.
fn text_of(kind: &Kind) -> Option<String> {
    let text = match kind {
        Kind::Prompt { text, .. } | Kind::Prose { text, .. } => text.clone(),
        Kind::Marked(row) => {
            let mut lines = vec![match &row.name {
                Name::Text(runs) => runs.iter().map(|run| run.text.as_str()).collect(),
                Name::Path(path) => path.clone(),
                Name::Command(lines) => lines.join("\n"),
                Name::Verbatim(command) => command.clone(),
            }];
            lines.extend(row.answer.clone());
            for body in &row.body {
                match body {
                    Body::Log(text) | Body::Prose(text) => lines.push(text.clone()),
                    Body::Code { lines: code, .. } => lines.extend(code.iter().cloned()),
                    Body::Lines(laid) => lines.extend(
                        laid.iter()
                            .map(|runs| runs.iter().map(|run| run.text.as_str()).collect()),
                    ),
                    Body::Diff(diff) => lines.extend(diff.iter().filter_map(|line| match line {
                        DiffLine::File(path) => Some(path.clone()),
                        DiffLine::Gap => None,
                        DiffLine::Line { op, text, .. } => Some(format!("{op}{text}")),
                    })),
                    Body::Steps(steps) => lines.extend(steps.iter().map(|(mark, runs)| {
                        let text: String = runs.iter().map(|run| run.text.as_str()).collect();
                        format!("{mark} {text}")
                    })),
                    Body::More(_) => {}
                }
            }
            lines.join("\n")
        }
        _ => return None,
    };
    Some(text.trim_end().to_string())
}

/// The mark drawn in the first cell of each line of the cursor's block.
const CURSOR: &str = "│";
const FIND_LABEL: &str = " Find: ";

impl Shell {
    /// The search's field, on the line under the transcript's title.
    pub(crate) fn draw_find(&self, frame: &mut Frame, head: Rect, colour: Scheme) {
        let Some(find) = &self.find else {
            return;
        };
        let Some(row) = head.rows().nth(1) else {
            return;
        };
        let counted = match self.found() {
            Some((_, 0)) if !find.query.is_empty() => "no match".to_string(),
            Some((at, count)) if count > 0 => format!("{at}/{count}"),
            _ => String::new(),
        };
        let width = usize::from(row.width);
        let room = width.saturating_sub(FIND_LABEL.len() + cells(&counted) + 2);
        let query = fit(&find.query, room);
        let gap = width.saturating_sub(FIND_LABEL.len() + cells(&query) + cells(&counted) + 1);
        let line = Line::from(vec![
            Span::styled(FIND_LABEL, Role::Dim.style(colour)),
            Span::raw(query.clone()),
            Span::raw(" ".repeat(gap)),
            Span::styled(counted, Role::Dim.style(colour)),
        ]);
        frame.render_widget(Paragraph::new(line), row);
        if self.find_has_the_keyboard() {
            put_cursor(frame, row, FIND_LABEL.len() + cells(&query), 0);
        }
    }

    /// Marks the cursor's block on the lines drawn from `shown` in `body`, and
    /// makes each path and reference a link where the terminal takes OSC 8. A
    /// link's cells are sent as one, over whatever is drawn on them, so none is
    /// made under a dialog.
    pub(crate) fn mark_lines(
        &self,
        buffer: &mut Buffer,
        body: Rect,
        (lines, top): (&[Laid], usize),
        capabilities: Capabilities,
    ) {
        let cursor = self.drawn_cursor(lines);
        let shown = lines.iter().skip(top);
        let hyperlinks = capabilities.hyperlinks && !self.an_overlay_has_the_keyboard();
        for (laid, y) in shown.zip(body.rows().map(|row| row.y)) {
            if cursor.is_some_and(|rest| rest.holds(laid)) {
                buffer[(body.x, y)]
                    .set_symbol(CURSOR)
                    .set_style(Role::Accent.style(capabilities.scheme()));
            }
            for link in laid.links.iter().filter(|_| hyperlinks) {
                linked(buffer, body, y, link);
            }
        }
    }
}

/// Writes the link's cells as one, opened and closed around their text, so a
/// terminal draws them as one link and the cells after are not drawn again.
fn linked(buffer: &mut Buffer, body: Rect, y: u16, link: &page::Link) {
    let room = usize::from(body.width).saturating_sub(link.at);
    let (text, cells) = if link.cells > room {
        within(&link.text, room)
    } else {
        (link.text.as_str(), link.cells)
    };
    let (Ok(at), Ok(cells)) = (u16::try_from(link.at), u16::try_from(cells)) else {
        return;
    };
    let Some(wide) = NonZeroU16::new(cells) else {
        return;
    };
    buffer[(body.x + at, y)]
        .set_symbol(&format!(
            "\x1b]8;;{}\x1b\\{}\x1b]8;;\x1b\\",
            link.target, text
        ))
        .set_diff_option(CellDiffOption::ForcedWidth(wide));
}

#[cfg(test)]
mod tests {
    use ratatui::buffer::Buffer;
    use ratatui::layout::Rect;
    use ratatui::style::Style;

    use super::*;

    #[test]
    fn a_link_past_the_edge_is_the_part_that_shows() {
        let body = Rect::new(0, 0, 6, 1);
        let link = |at| page::Link {
            at,
            cells: 5,
            text: "a界bc".to_string(),
            target: "https://a.b/".to_string(),
        };
        for (at, shown) in [(3, "a界"), (4, "a"), (5, "a")] {
            let mut buffer = Buffer::empty(body);
            linked(&mut buffer, body, 0, &link(at));
            assert_eq!(
                buffer[(u16::try_from(at).expect("short"), 0)].symbol(),
                format!("\x1b]8;;https://a.b/\x1b\\{shown}\x1b]8;;\x1b\\")
            );
        }
        let mut buffer = Buffer::empty(body);
        linked(&mut buffer, body, 0, &link(6));
        assert_eq!(buffer, Buffer::empty(body));
    }

    #[test]
    fn a_link_over_a_wide_letter_carries_the_text_once() {
        let body = Rect::new(0, 0, 12, 1);
        let mut buffer = Buffer::empty(body);
        buffer.set_string(2, 0, "界.rs", Style::new());
        let link = page::Link {
            at: 2,
            cells: 5,
            text: "界.rs".to_string(),
            target: "file:///w/%E7%95%8C.rs".to_string(),
        };
        linked(&mut buffer, body, 0, &link);
        assert_eq!(
            buffer[(2, 0)].symbol(),
            "\x1b]8;;file:///w/%E7%95%8C.rs\x1b\\界.rs\x1b]8;;\x1b\\"
        );
        assert_eq!(
            buffer[(2, 0)].diff_option,
            CellDiffOption::ForcedWidth(NonZeroU16::new(5).expect("not zero"))
        );
    }
}
