//! A transcript's rows laid out as lines of cells for a pane's width.
//!
//! Prose holds to a measure at the pane's left edge. A block that keeps its own
//! lines starts at the same edge and runs as wide as the pane allows.

use uniji_protocol::entry::EntryId;

use crate::markdown::{self, Block};
use crate::marks::Marks;
use crate::references::{self, Reference};
use crate::rows::{Body, DiffLine, Kind, Marked, Name, Row, Slot};
use crate::text::{Fill, Ink, Run, cells, fit, fit_middle, fit_runs, runs_cells, wrap};
use crate::theme::Role;

/// The widest a line of prose runs.
pub(crate) const MEASURE: usize = 88;

/// The width a pane has to offer past the measure before the measure applies.
/// Under it a column that stopped short would read as a mistake.
pub(crate) const GUTTER: usize = 12;

/// Where a marked row's mark sits, and where its name starts and hangs.
const MARK_COLUMN: usize = 3;
const NAME_COLUMN: usize = 5;

/// The narrowest a table's column is squeezed to before its neighbours are.
const COLUMN_FLOOR: usize = 12;
const COLUMN_GAP: &str = " │ ";

/// One line of the page, and the row it was laid from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Laid {
    pub(crate) runs: Vec<Run>,
    pub(crate) entry: EntryId,
    pub(crate) slot: Slot,
    /// Which of its row's lines this is.
    pub(crate) line: usize,
    /// Whether its row is a block the transcript's cursor rests on.
    pub(crate) block: bool,
    pub(crate) links: Vec<Link>,
}

/// Cells of a line that open a file or a reference: where they start, how many,
/// and the `file://` or web address they open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Link {
    pub(crate) at: usize,
    pub(crate) cells: usize,
    /// What those cells draw.
    pub(crate) text: String,
    pub(crate) target: String,
}

impl Link {
    pub(crate) fn is_to_a_file(&self) -> bool {
        self.target.starts_with("file://")
    }
}

/// A row the transcript's cursor rests on, by what it was laid from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Rest {
    pub(crate) entry: EntryId,
    pub(crate) slot: Slot,
}

impl Rest {
    pub(crate) fn of(laid: &Laid) -> Self {
        Self {
            entry: laid.entry,
            slot: laid.slot,
        }
    }

    pub(crate) fn holds(self, laid: &Laid) -> bool {
        laid.block && Self::of(laid) == self
    }
}

/// The page's blocks in order, each with the range of its lines.
pub(crate) fn blocks(lines: &[Laid]) -> Vec<(Rest, std::ops::Range<usize>)> {
    let mut blocks: Vec<(Rest, std::ops::Range<usize>)> = Vec::new();
    for (at, laid) in lines.iter().enumerate().filter(|(_, laid)| laid.block) {
        match blocks.last_mut() {
            Some((rest, range)) if *rest == Rest::of(laid) && range.end == at => {
                range.end = at + 1;
            }
            _ => blocks.push((Rest::of(laid), at..at + 1)),
        }
    }
    blocks
}

/// Whether the cursor rests on a row of this kind. A prompt not yet in the
/// transcript has no entry to act on.
pub(crate) fn is_block(row: &Row) -> bool {
    row.entry != EntryId::MAX
        && matches!(
            row.kind,
            Kind::Prompt { .. } | Kind::Prose { .. } | Kind::Marked(_)
        )
}

/// `path` as a `file://` address, every byte a URI does not carry bare
/// written as `%XX`, so nothing in it can end the sequence it travels in.
pub(crate) fn file_url(path: &std::path::Path) -> String {
    use std::fmt::Write as _;
    use std::os::unix::ffi::OsStrExt as _;
    let mut url = String::from("file://");
    for byte in path.as_os_str().as_bytes() {
        if byte.is_ascii_alphanumeric() || b"/-._~".contains(byte) {
            url.push(char::from(*byte));
        } else {
            let _ = write!(url, "%{byte:02X}");
        }
    }
    url
}

/// A line of the page by what it was laid from, so it is found again once the
/// page around it changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Anchor {
    entry: EntryId,
    slot: Slot,
    line: usize,
}

impl Anchor {
    pub(crate) fn of(laid: &Laid) -> Self {
        Self {
            entry: laid.entry,
            slot: laid.slot,
            line: laid.line,
        }
    }
}

/// The first line a window `height` lines tall draws: the one held, else the
/// nearest row after it, and with nothing held the window's last `height`.
pub(crate) fn top(lines: &[Laid], held: Option<Anchor>, height: usize) -> usize {
    let bottom = lines.len().saturating_sub(height);
    let Some(held) = held else {
        return bottom;
    };
    let same_row = |laid: &Laid| laid.entry == held.entry && laid.slot == held.slot;
    lines
        .iter()
        .position(|laid| same_row(laid) && laid.line == held.line)
        .or_else(|| lines.iter().position(same_row))
        .or_else(|| lines.iter().position(|laid| laid.entry >= held.entry))
        .map_or(bottom, |found| found.min(bottom))
}

/// How wide prose runs in a pane `pane` cells wide.
pub(crate) fn column(pane: usize) -> usize {
    if pane >= MEASURE + GUTTER {
        MEASURE
    } else {
        pane
    }
}

/// Without `hyperlinks`, each reference's label is followed by its address.
pub(crate) fn lay(rows: &[Row], pane: usize, marks: Marks, hyperlinks: bool) -> Vec<Laid> {
    let widths = Widths {
        pane,
        column: column(pane),
        marks,
        hyperlinks,
    };
    let mut laid = Vec::new();
    for row in rows {
        let lines = widths.row(&row.kind);
        let mut file = link_of(&row.kind, &lines, marks);
        let references = references_of(&row.kind);
        let block = is_block(row);
        laid.extend(lines.into_iter().enumerate().map(|(line, runs)| {
            Laid {
                links: file
                    .take()
                    .into_iter()
                    .chain(links_in(&runs, references))
                    .collect(),
                runs,
                entry: row.entry,
                slot: row.slot,
                line,
                block,
            }
        }));
    }
    laid
}

/// Markdown's blocks as a docked card draws them in a pane: prose led by `lead` blank cells.
pub(crate) fn prose(blocks: &[Block], pane: usize, lead: usize) -> Vec<Vec<Run>> {
    let widths = Widths {
        pane,
        column: column(pane),
        marks: Marks::Plain,
        hyperlinks: false,
    };
    widths.blocks(blocks, lead)
}

/// Whether [`prose`] cuts some line of `blocks` short at the pane's edge.
pub(crate) fn clips(blocks: &[Block], pane: usize) -> bool {
    let widths = Widths {
        pane,
        column: column(pane),
        marks: Marks::Plain,
        hyperlinks: false,
    };
    let long_code = blocks.iter().any(|block| match block {
        Block::Code(code) => code.iter().any(|line| cells(line) > widths.wide()),
        _ => false,
    });
    long_code
        || widths
            .blocks(blocks, 0)
            .iter()
            .any(|line| runs_cells(line) > pane)
}

/// Where a marked row's path sits on its first line, when it names a file.
fn link_of(kind: &Kind, lines: &Lines, marks: Marks) -> Option<Link> {
    let Kind::Marked(row) = kind else {
        return None;
    };
    let (Name::Path(_), Some(file)) = (&row.name, &row.link) else {
        return None;
    };
    let head = head(row, marks);
    let path = lines.first()?.get(head.len())?;
    Some(Link {
        at: runs_cells(&head),
        cells: cells(&path.text),
        text: path.text.clone(),
        target: file_url(file),
    })
}

fn references_of(kind: &Kind) -> &[Reference] {
    match kind {
        Kind::Prompt { references, .. } | Kind::Prose { references, .. } => references,
        _ => &[],
    }
}

/// Where the line's runs open one of `references`.
fn links_in(runs: &[Run], references: &[Reference]) -> Vec<Link> {
    let mut at = 0;
    let mut links = Vec::new();
    for run in runs {
        let wide = cells(&run.text);
        if let Some(reference) = run.ink.link.and_then(|link| references.get(link)) {
            links.push(Link {
                at,
                cells: wide,
                text: run.text.clone(),
                target: reference.target.clone(),
            });
        }
        at += wide;
    }
    links
}

/// A marked row's mark, and its source where it has one.
fn head(row: &Marked, marks: Marks) -> Vec<Run> {
    let mut head = vec![
        blank(MARK_COLUMN),
        Run::of(row.tone, format!("{} ", marks.glyph(row.mark))),
    ];
    if let Some(source) = &row.source {
        head.push(ghost(format!("{source} ")));
    }
    head
}

#[derive(Debug, Clone, Copy)]
struct Widths {
    pane: usize,
    column: usize,
    marks: Marks,
    hyperlinks: bool,
}

type Lines = Vec<Vec<Run>>;

fn blank(cells: usize) -> Run {
    Run::prose(" ".repeat(cells))
}

fn ghost(text: impl Into<String>) -> Run {
    Run::of(Role::Ghost, text)
}

fn padded(text: &str, width: usize) -> String {
    let short = width.saturating_sub(cells(text));
    format!("{text}{}", " ".repeat(short))
}

impl Widths {
    /// What a wide block may take: the pane, less a cell at each edge and one
    /// of fill at each side of its text.
    fn wide(self) -> usize {
        self.pane.saturating_sub(4).max(1)
    }

    fn prose(self) -> usize {
        self.column.saturating_sub(2).max(1)
    }

    fn row(self, kind: &Kind) -> Lines {
        match kind {
            Kind::Prompt {
                text,
                from,
                references,
            } => self.prompt(text, from.as_deref(), references),
            Kind::Fold {
                open,
                label,
                running,
            } => {
                let mark = if *open { " ⌄ " } else { " › " };
                let mut line = vec![ghost(mark), Run::of(Role::Faint, label.clone())];
                if *running > 0 {
                    line.push(Run::of(Role::Faint, " · "));
                    line.push(Run::of(Role::Working, format!("{running} running")));
                }
                vec![line]
            }
            Kind::Prose {
                text,
                ink,
                references,
            } => {
                let blocks = markdown::referring(text, *ink, references, self.hyperlinks);
                self.blocks(&blocks, 1)
            }
            Kind::Marked(row) => self.marked(row),
            Kind::Recap(marks) => vec![recap(marks, self.marks)],
            Kind::Divider(words) => vec![self.ruled(Some(words), Role::Faint)],
            Kind::Rule(words) => vec![self.ruled(words.as_deref(), Role::Dim)],
            Kind::Working { mark, words, clock } => {
                let mut line = vec![Run::of(Role::Working, " … ")];
                if let Some(mark) = mark {
                    line.push(Run::of(
                        Role::Faint,
                        format!("{} ", self.marks.glyph(*mark)),
                    ));
                }
                let taken = runs_cells(&line) + clock.as_ref().map_or(0, |clock| cells(clock) + 2);
                let room = self.column.saturating_sub(taken + 1);
                line.push(Run::of(Role::Ripple, fit(words, room)));
                if let Some(clock) = clock {
                    line.push(ghost(format!("  {clock}")));
                }
                vec![line]
            }
            Kind::Attached(names) => {
                let room = self.column.saturating_sub(NAME_COLUMN + 1);
                let listed = fit(&names.join(" · "), room);
                vec![vec![
                    blank(MARK_COLUMN),
                    Run::of(Role::Faint, "▫ "),
                    Run::of(Role::Faint, listed),
                ]]
            }
            Kind::Gap => vec![Vec::new()],
        }
    }

    /// A rule across the column, its words set into it near its start.
    fn ruled(self, words: Option<&str>, role: Role) -> Vec<Run> {
        let width = self.prose();
        match words {
            None => vec![ghost(format!(" {}", "─".repeat(width)))],
            Some(words) => {
                let words = fit(words, width.saturating_sub(6));
                let rest = width.saturating_sub(cells(&words) + 4);
                vec![
                    ghost(" ── "),
                    Run::of(role, words),
                    ghost(format!(" {}", "─".repeat(rest.saturating_sub(1)))),
                ]
            }
        }
    }

    fn prompt(self, text: &str, from: Option<&str>, references: &[Reference]) -> Lines {
        let mut lines = Vec::new();
        if let Some(from) = from {
            let room = self.prose().saturating_sub(5);
            lines.push(vec![ghost(format!(" from {}", fit(from, room)))]);
        }
        let ink = Ink::PROSE.on(Fill::Prompt);
        let said = wrap(
            &references::verbatim(text.trim_end(), ink, references, self.hyperlinks),
            self.column.saturating_sub(4).max(1),
        );
        let widest = said.iter().map(|line| runs_cells(line)).max().unwrap_or(0);
        for line in said {
            let short = widest - runs_cells(&line);
            let mut filled = vec![blank(1), Run::new(" ", ink)];
            filled.extend(line);
            filled.push(Run::new(" ".repeat(short + 1), ink));
            lines.push(filled);
        }
        lines
    }

    /// Markdown's blocks, prose led by `lead` blank cells.
    fn blocks(self, blocks: &[Block], lead: usize) -> Lines {
        let mut lines = Vec::new();
        for block in blocks {
            match block {
                Block::Text { first, rest, runs } => {
                    let hung = runs_cells(first).max(runs_cells(rest));
                    let room = self.column.saturating_sub(lead + 1 + hung).max(1);
                    for (at, line) in wrap(runs, room).into_iter().enumerate() {
                        let prefix = if at == 0 { first } else { rest };
                        let mut whole = vec![blank(lead)];
                        whole.extend(prefix.iter().cloned());
                        whole.extend(line);
                        lines.push(whole);
                    }
                }
                Block::Code(code) => {
                    let numbered: Vec<(Option<usize>, &str)> =
                        code.iter().map(|line| (None, line.as_str())).collect();
                    lines.extend(self.panel(&numbered, Ink::PROSE));
                }
                Block::Table { head, rows } => lines.extend(self.table(head, rows)),
                Block::Rule => lines.push(vec![ghost(format!(" {}", "─".repeat(self.prose())))]),
                Block::Gap => lines.push(Vec::new()),
            }
        }
        lines
    }

    /// Lines that never wrap, on the panel's fill: as wide as the longest, no
    /// narrower than the column, and cut where the pane ends.
    fn panel(self, code: &[(Option<usize>, &str)], ink: Ink) -> Lines {
        let last = code.iter().filter_map(|(number, _)| *number).max();
        let numbers = last.map_or(0, |last| last.to_string().len() + 1);
        let longest = code.iter().map(|(_, text)| cells(text)).max().unwrap_or(0);
        let floor = self.column.saturating_sub(4);
        let width = (longest + numbers).max(floor).min(self.wide());
        let fill = ink.on(Fill::Panel);
        code.iter()
            .map(|(number, text)| {
                let mut line = vec![blank(1), Run::new(" ", fill)];
                if numbers > 0 {
                    let shown = number.map(|number| number.to_string()).unwrap_or_default();
                    let numbered = format!("{shown:>width$} ", width = numbers - 1);
                    line.push(Run::new(numbered, Ink::of(Role::Ghost).on(Fill::Panel)));
                }
                let room = width.saturating_sub(numbers);
                line.push(Run::new(
                    format!("{} ", padded(&fit(text, room), room)),
                    fill,
                ));
                line
            })
            .collect()
    }

    fn diff(self, diff: &[DiffLine]) -> Lines {
        let last = diff
            .iter()
            .filter_map(|line| match line {
                DiffLine::Line { number, .. } => *number,
                _ => None,
            })
            .max();
        let numbers = last.map_or(0, |last| last.to_string().len() + 1);
        let longest = diff
            .iter()
            .map(|line| match line {
                DiffLine::Line { text, .. } => cells(text) + 2,
                _ => 0,
            })
            .max()
            .unwrap_or(0);
        let floor = self.column.saturating_sub(4);
        let width = (longest + numbers).max(floor).min(self.wide());
        let panel = |role: Role| Ink::of(role).on(Fill::Panel);
        diff.iter()
            .map(|line| match line {
                DiffLine::File(path) => {
                    let room = self.wide();
                    vec![blank(2), Run::of(Role::Faint, fit_middle(path, room))]
                }
                DiffLine::Gap => vec![blank(2), ghost("⋯")],
                DiffLine::Line { number, op, text } => {
                    let role = match op {
                        '+' => Role::Added,
                        '-' => Role::Removed,
                        _ => Role::Dim,
                    };
                    let mut laid = vec![blank(1), Run::new(" ", panel(role))];
                    if numbers > 0 {
                        let shown = number.map(|number| number.to_string()).unwrap_or_default();
                        let numbered = format!("{shown:>width$} ", width = numbers - 1);
                        laid.push(Run::new(numbered, panel(Role::Ghost)));
                    }
                    let sign = if *op == '-' { '−' } else { *op };
                    let room = width.saturating_sub(numbers);
                    let shown = fit(&format!("{sign} {text}"), room);
                    laid.push(Run::new(format!("{} ", padded(&shown, room)), panel(role)));
                    laid
                }
            })
            .collect()
    }

    /// A table fits its columns to the pane: the widest narrow first, none
    /// under a floor, and a cell wraps inside its column.
    fn table(self, head: &[Vec<Run>], rows: &[Vec<Vec<Run>>]) -> Lines {
        let columns = rows
            .iter()
            .map(Vec::len)
            .chain([head.len()])
            .max()
            .unwrap_or(0);
        if columns == 0 {
            return Vec::new();
        }
        let mut widths = vec![1; columns];
        for row in rows.iter().chain([&head.to_vec()]) {
            for (at, cell) in row.iter().enumerate() {
                widths[at] = widths[at].max(runs_cells(cell));
            }
        }
        let room = self
            .pane
            .saturating_sub(2 + cells(COLUMN_GAP) * (columns - 1));
        while widths.iter().sum::<usize>() > room {
            let Some(widest) = widths
                .iter_mut()
                .filter(|width| **width > COLUMN_FLOOR)
                .max()
            else {
                break;
            };
            *widest -= 1;
        }

        let mut lines = table_row(head, &widths, true);
        let ruled: Vec<String> = widths.iter().map(|width| "─".repeat(*width)).collect();
        lines.push(vec![ghost(format!(" {}", ruled.join("─┼─")))]);
        for row in rows {
            lines.extend(table_row(row, &widths, false));
        }
        lines
    }

    fn marked(self, row: &Marked) -> Lines {
        let head = head(row, self.marks);
        let room = self.column.saturating_sub(runs_cells(&head) + 1).max(8);
        let note_cells = runs_cells(&row.note);
        let beside = if note_cells == 0 { 0 } else { note_cells + 2 };

        let mut named: Lines = match &row.name {
            Name::Path(path) => {
                let room = room.saturating_sub(beside).max(8);
                vec![vec![Run::of(Role::Faint, fit_middle(path, room))]]
            }
            Name::Text(runs) => within(wrap(runs, room), row.budget, room),
            Name::Command(lines) if lines.len() == 1 => {
                let command = [Run::of(Role::Faint, lines[0].clone())];
                within(wrap(&command, room), row.budget, room)
            }
            Name::Command(lines) => lines
                .iter()
                .take(row.budget)
                .map(|line| vec![Run::of(Role::Faint, fit(line, room))])
                .collect(),
            Name::Verbatim(command) => command
                .lines()
                .flat_map(|line| {
                    let wrapped =
                        wrap(&[Run::of(Role::Faint, line)], room.saturating_sub(2).max(1));
                    wrapped.into_iter().enumerate().map(|(at, mut line)| {
                        if at > 0 {
                            line.insert(0, blank(2));
                        }
                        line
                    })
                })
                .collect(),
        };
        if named.is_empty() {
            named.push(Vec::new());
        }

        let fits_beside = runs_cells(&named[0]) + beside <= room;
        let mut lines = Vec::new();
        for (at, name) in named.into_iter().enumerate() {
            let mut line = if at == 0 {
                head.clone()
            } else {
                vec![blank(NAME_COLUMN)]
            };
            line.extend(name);
            if at == 0 && beside > 0 && fits_beside {
                line.push(blank(2));
                line.extend(row.note.iter().cloned());
            }
            lines.push(line);
        }
        if beside > 0 && !fits_beside {
            let mut line = vec![blank(NAME_COLUMN)];
            line.extend(fit_runs(&row.note, room));
            lines.push(line);
        }
        if let Some(answer) = &row.answer {
            let room = self.column.saturating_sub(NAME_COLUMN + 3).max(1);
            for (at, line) in wrap(&[Run::prose(answer.clone())], room)
                .into_iter()
                .enumerate()
            {
                let arrow = if at == 0 { "→ " } else { "  " };
                let mut answered = vec![blank(NAME_COLUMN), ghost(arrow)];
                answered.extend(line);
                lines.push(answered);
            }
        }
        for body in &row.body {
            lines.extend(self.body(body));
        }
        lines
    }

    fn body(self, body: &Body) -> Lines {
        let hung = |line: Vec<Run>| {
            let mut whole = vec![blank(NAME_COLUMN)];
            whole.extend(line);
            whole
        };
        let room = self.column.saturating_sub(NAME_COLUMN + 1).max(1);
        match body {
            Body::Log(text) => wrap(&[Run::of(Role::Dim, text.clone())], room)
                .into_iter()
                .map(hung)
                .collect(),
            Body::Lines(lines) => lines
                .iter()
                .map(|line| hung(fit_runs(line, room)))
                .collect(),
            Body::Steps(steps) => steps
                .iter()
                .map(|(mark, line)| {
                    let mut led = vec![Run::of(
                        Role::Faint,
                        format!("{} ", self.marks.glyph(*mark)),
                    )];
                    led.extend(line.iter().cloned());
                    hung(fit_runs(&led, room))
                })
                .collect(),
            Body::Prose(text) => {
                let blocks = markdown::blocks(text, Ink::of(Role::Dim));
                self.blocks(&blocks, NAME_COLUMN)
            }
            Body::Code { lines, first } => {
                let numbered: Vec<(Option<usize>, &str)> = lines
                    .iter()
                    .enumerate()
                    .map(|(at, line)| (Some(first + at), line.as_str()))
                    .collect();
                self.panel(&numbered, Ink::of(Role::Dim))
            }
            Body::Diff(diff) => self.diff(diff),
            Body::More(hidden) => {
                let lines = if *hidden == 1 { "line" } else { "lines" };
                vec![hung(vec![ghost(format!("… {hidden} more {lines}"))])]
            }
        }
    }
}

fn table_row(row: &[Vec<Run>], widths: &[usize], heading: bool) -> Lines {
    let wrapped: Vec<Lines> = widths
        .iter()
        .enumerate()
        .map(|(at, width)| {
            let cell = row.get(at).map_or(&[][..], Vec::as_slice);
            wrap(cell, *width)
        })
        .collect();
    let tall = wrapped.iter().map(Vec::len).max().unwrap_or(1);
    (0..tall)
        .map(|at| {
            let mut line = vec![blank(1)];
            for (column, width) in widths.iter().enumerate() {
                if column > 0 {
                    line.push(ghost(COLUMN_GAP));
                }
                let cell = wrapped[column].get(at).cloned().unwrap_or_default();
                let cell = fit_runs(&cell, *width);
                let short = width - runs_cells(&cell).min(*width);
                line.extend(cell.into_iter().map(|mut run| {
                    if heading {
                        run.ink.role = Some(Role::Dim);
                    }
                    run
                }));
                if column + 1 < widths.len() {
                    line.push(blank(short));
                }
            }
            line
        })
        .collect()
}

/// The first `budget` lines, the last ending in an ellipsis when more were cut.
fn within(mut lines: Lines, budget: usize, room: usize) -> Lines {
    if lines.len() <= budget {
        return lines;
    }
    lines.truncate(budget.max(1));
    if let Some(last) = lines.last_mut() {
        let mut cut = fit_runs(last, room.saturating_sub(1));
        match cut.last_mut() {
            Some(run) => run.text.push('…'),
            None => cut.push(Run::of(Role::Faint, "…")),
        }
        *last = cut;
    }
    lines
}

fn recap(marks: &[(char, usize)], set: Marks) -> Vec<Run> {
    let count: usize = marks.iter().map(|(_, count)| count).sum();
    let lead = marks.first().map_or(' ', |(mark, _)| set.glyph(*mark));
    let mut line = vec![
        blank(MARK_COLUMN),
        ghost("› "),
        Run::of(Role::Faint, format!("{lead} {count} tools")),
    ];
    if marks.len() > 1 {
        let composition: Vec<String> = marks
            .iter()
            .map(|(mark, count)| format!("{}{count}", set.glyph(*mark)))
            .collect();
        line.push(ghost(format!("  {}", composition.join(" "))));
    }
    line
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(lines: &[Vec<Run>]) -> Vec<String> {
        lines
            .iter()
            .map(|line| line.iter().map(|run| run.text.as_str()).collect())
            .collect()
    }

    fn laid(kind: &Kind, pane: usize) -> Vec<String> {
        let widths = Widths {
            pane,
            column: column(pane),
            marks: Marks::Plain,
            hyperlinks: false,
        };
        text(&widths.row(kind))
    }

    #[test]
    fn a_held_line_is_found_again_once_the_page_changes() {
        let row = |entry: u64, slot: Slot, lines: usize| {
            (0..lines).map(move |line| Laid {
                runs: Vec::new(),
                entry,
                slot,
                line,
                block: true,
                links: Vec::new(),
            })
        };
        let page: Vec<Laid> = row(1, Slot::Own, 1)
            .chain(row(2, Slot::Fold, 1))
            .chain(row(3, Slot::Own, 4))
            .chain(row(4, Slot::Rule, 1))
            .collect();
        assert_eq!(top(&page, None, 3), 4, "with nothing held, the last lines");
        let held = Some(Anchor::of(&page[3]));
        assert_eq!(top(&page, held, 3), 3);

        let grown: Vec<Laid> = row(1, Slot::Own, 3)
            .chain(row(2, Slot::Fold, 1))
            .chain(row(3, Slot::Own, 9))
            .chain(row(4, Slot::Rule, 1))
            .chain(row(5, Slot::Own, 6))
            .collect();
        assert_eq!(top(&grown, held, 3), 5, "the same line of the same row");

        let folded: Vec<Laid> = row(1, Slot::Own, 1)
            .chain(row(2, Slot::Fold, 1))
            .chain(row(4, Slot::Rule, 1))
            .chain(row(5, Slot::Own, 6))
            .collect();
        assert_eq!(
            top(&folded, held, 3),
            2,
            "a row no longer drawn gives way to the next"
        );
        assert_eq!(
            top(&folded, held, 20),
            0,
            "a page shorter than the window starts it"
        );
    }

    #[test]
    fn a_file_address_carries_no_byte_that_could_end_its_sequence() {
        assert_eq!(
            file_url(std::path::Path::new("/work/a b/é\u{1b}]8;;\u{7}.rs")),
            "file:///work/a%20b/%C3%A9%1B%5D8%3B%3B%07.rs"
        );
    }

    #[test]
    fn the_measure_applies_once_the_pane_offers_it_and_a_gutter() {
        assert_eq!(column(80), 80);
        assert_eq!(column(99), 99);
        assert_eq!(column(100), MEASURE);
        assert_eq!(column(160), MEASURE);
    }

    #[test]
    fn a_marked_row_hangs_its_name_and_wraps_a_note_that_would_squeeze_it() {
        let mut row = Marked::new('$', Role::Faint, Name::Command(vec!["cargo build".into()]));
        row.note = vec![Run::of(Role::Attention, "exit 101")];
        assert_eq!(
            laid(&Kind::Marked(row.clone()), 80),
            ["   $ cargo build  exit 101"]
        );

        row.name = Name::Command(vec![
            "cd crates/uniji-tui".to_string(),
            "cargo test --test integration transcript::".to_string(),
            "echo done".to_string(),
        ]);
        row.budget = 2;
        assert_eq!(
            laid(&Kind::Marked(row.clone()), 30),
            [
                "   $ cd crates/uniji-tui",
                "     cargo test --test integ…",
                "     exit 101",
            ]
        );

        row.name = Name::Text(vec![Run::of(
            Role::Faint,
            "Map how the parser handles comments in every file",
        )]);
        row.note.clear();
        assert_eq!(
            laid(&Kind::Marked(row), 30),
            ["   $ Map how the parser", "     handles comments in…"]
        );
    }

    #[test]
    fn a_path_is_cut_in_its_middle_beside_its_note() {
        let mut row = Marked::new(
            '≡',
            Role::Faint,
            Name::Path("crates/uniji-tui/src/transcript.rs".to_string()),
        );
        row.note = vec![Run::of(Role::Faint, "L40–80")];
        assert_eq!(
            laid(&Kind::Marked(row), 34),
            ["   ≡ crates/un…nscript.rs  L40–80"]
        );
    }

    #[test]
    fn an_opened_command_is_whole_and_a_wrapped_line_hangs_two_cells_in() {
        let mut row = Marked::new(
            '$',
            Role::Faint,
            Name::Verbatim("cargo test --test integration\necho ok".to_string()),
        );
        row.body = vec![
            Body::More(3),
            Body::Log("  running 2 tests\nok".to_string()),
        ];
        assert_eq!(
            laid(&Kind::Marked(row), 26),
            [
                "   $ cargo test --test",
                "       integration",
                "     echo ok",
                "     … 3 more lines",
                "       running 2 tests",
                "     ok",
            ]
        );
    }

    #[test]
    fn a_table_narrows_its_widest_column_first_and_wraps_inside_it() {
        let cell = |text: &str| vec![Run::prose(text)];
        let head = vec![cell("Choice"), cell("Cost")];
        let rows = vec![
            vec![cell("Keep"), cell("A bounded wait that every gate pays")],
            vec![cell("Drop"), cell("None")],
        ];
        let widths = Widths {
            pane: 30,
            column: 30,
            marks: Marks::Plain,
            hyperlinks: false,
        };
        assert_eq!(
            text(&widths.table(&head, &rows)),
            [
                " Choice │ Cost",
                " ───────┼────────────────────",
                " Keep   │ A bounded wait that",
                "        │ every gate pays",
                " Drop   │ None",
            ]
        );
    }

    #[test]
    fn a_rule_carries_how_the_turn_stopped() {
        assert_eq!(laid(&Kind::Rule(None), 12), [" ──────────"]);
        assert_eq!(
            laid(&Kind::Rule(Some("cancelled".to_string())), 24),
            [" ── cancelled ────────"]
        );
        assert_eq!(
            laid(&Kind::Recap(vec![('≡', 3), ('∗', 2)]), 80),
            ["   › ≡ 5 tools  ≡3 ∗2"]
        );
    }
}
