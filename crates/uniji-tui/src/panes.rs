//! The two panes: the session list, and the open session's transcript.

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Position, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Wrap};
use uniji_client::merge::{ListState, MergedSession, Opened};
use uniji_protocol::session::SessionState;

use crate::attention;
use crate::capabilities::Capabilities;
use crate::commands;
use crate::composer::{self, Draft, Starting};
use crate::items;
use crate::landing;
use crate::page;
use crate::sessions::{self, Filed, Marks, Section};
use crate::shell::{self, Pane, Shell, Shown};
use crate::text::{self, cells, fit};
use crate::theme::Role;
use crate::theme::Scheme;

const LIST_WIDTH: u16 = 46;

/// The narrowest list that draws a row on one line.
pub(crate) const ONE_LINE: usize = 100;

/// The cells a one-line row gives its marker, lamp and title.
const TITLE_COLUMN: usize = 34;

/// The narrowest transcript drawn beside the list.
const TRANSCRIPT_BESIDE: u16 = 60;

/// The narrowest window that holds the list, a rule and a transcript beside it.
pub(crate) const BESIDE: u16 = LIST_WIDTH + 1 + TRANSCRIPT_BESIDE;

const SEARCH_LABEL: &str = " Search: ";
const RENAME_LABEL: &str = " Rename: ";
const SEPARATOR: &str = " · ";

/// The transcript pane's title and the blank line under it.
const TRANSCRIPT_HEAD: u16 = 2;

/// A docked card's rule, head and chosen option.
const CARD_LEAST: u16 = 3;

/// The transcript keeps at least three lines over a card.
fn card_room(above: Rect) -> usize {
    usize::from(above.height.saturating_sub(TRANSCRIPT_HEAD + 3))
}

fn request_room(above: Rect) -> attention::Room {
    attention::Room {
        width: usize::from(above.width),
        lines: card_room(above),
        opened: usize::from(above.height.saturating_sub(TRANSCRIPT_HEAD) / 2),
    }
}

enum Panes {
    /// The list beside the transcript: a drawer over it while the list has the
    /// keyboard, pinned beside it while the transcript has.
    Beside {
        list: Rect,
        rule: Rect,
        transcript: Rect,
        drawer: bool,
    },
    List(Rect),
    Transcript(Rect),
}

impl Shell {
    fn panes(&self, area: Rect) -> Panes {
        let shown = !matches!(self.shown(), Shown::Nothing);
        let drawer = self.front == Pane::List;
        if area.width >= BESIDE && shown && (drawer || self.pinned) {
            let [list, rule, transcript] = Layout::horizontal([
                Constraint::Length(LIST_WIDTH),
                Constraint::Length(1),
                Constraint::Fill(1),
            ])
            .areas(area);
            Panes::Beside {
                list,
                rule,
                transcript,
                drawer,
            }
        } else if self.front == Pane::Transcript {
            Panes::Transcript(area)
        } else {
            Panes::List(area)
        }
    }

    pub(crate) fn list_drawn(&self) -> bool {
        !matches!(self.panes(self.window_area()), Panes::Transcript(_))
    }

    pub(crate) fn draw_panes(&self, frame: &mut Frame, area: Rect, capabilities: Capabilities) {
        match self.panes(area) {
            Panes::Beside {
                list,
                rule,
                transcript,
                drawer,
            } => {
                self.draw_list(frame, list, capabilities);
                let ruled = Block::new()
                    .borders(Borders::LEFT)
                    .border_style(Role::Ghost.style(capabilities.scheme()));
                frame.render_widget(ruled, rule);
                self.draw_transcript(frame, transcript, capabilities);
                if drawer {
                    dim(frame.buffer_mut(), transcript, capabilities.scheme());
                }
            }
            Panes::Transcript(area) => self.draw_transcript(frame, area, capabilities),
            Panes::List(area) => self.draw_list(frame, area, capabilities),
        }
    }

    /// `None` where the list is drawn alone, or nothing is.
    pub(crate) fn transcript_lines(&self, window: Rect) -> Option<Rect> {
        let (pane, _) = self.above_the_composer(self.transcript_pane(window)?);
        let (pane, _) = self.above_the_dock(pane);
        let [_, lines] =
            Layout::vertical([Constraint::Length(TRANSCRIPT_HEAD), Constraint::Fill(1)])
                .areas(pane);
        Some(lines)
    }

    fn transcript_pane(&self, window: Rect) -> Option<Rect> {
        match self.panes(self.areas(window)?.panes) {
            Panes::Beside { transcript, .. } | Panes::Transcript(transcript) => Some(transcript),
            Panes::List(_) => None,
        }
    }

    /// What the docked ask says, where its card in `window` cuts it.
    pub(crate) fn cut_ask(&self, window: Rect) -> Option<String> {
        let (above, _) = self.above_the_composer(self.transcript_pane(window)?);
        let card = self.card()?;
        card.cuts_what_it_asks(usize::from(above.width), self.ask_room(above))
            .then(|| card.whole_text())
    }

    /// The room the request's card has in `window`, where the transcript pane is drawn.
    pub(crate) fn request_room(&self, window: Rect) -> Option<attention::Room> {
        let (above, _) = self.above_the_composer(self.transcript_pane(window)?);
        Some(request_room(above))
    }

    /// What an ask's card has, less the request's line over it.
    fn ask_room(&self, above: Rect) -> usize {
        card_room(above).saturating_sub(usize::from(self.request_card().is_some()))
    }

    /// The lines docked between the transcript and the composer: the request,
    /// and the ask under its first line.
    fn dock(&self, above: Rect, colour: Scheme) -> Vec<Line<'static>> {
        let width = usize::from(above.width);
        let request = self.request_card();
        let Some(ask) = self.card() else {
            return request.map_or_else(Vec::new, |card| card.lines(request_room(above), colour));
        };
        let mut lines: Vec<Line> = request
            .map(|card| card.line(width, colour))
            .into_iter()
            .collect();
        lines.extend(ask.lines(width, self.ask_room(above), colour));
        lines
    }

    /// Whether a view drawn over the panes takes what is typed, in `press_key`'s order.
    pub(crate) fn an_overlay_has_the_keyboard(&self) -> bool {
        self.palette.is_some()
            || self.chooser.is_some()
            || self.usage.is_some()
            || self.background.is_some()
            || self.new_session.is_some()
    }

    pub(crate) fn search_has_the_keyboard(&self) -> bool {
        self.search.is_some()
            && self.rename.is_none()
            && self.front == Pane::List
            && !self.an_overlay_has_the_keyboard()
    }

    pub(crate) fn rename_has_the_keyboard(&self) -> bool {
        self.rename.is_some() && self.front == Pane::List && !self.an_overlay_has_the_keyboard()
    }

    pub(crate) fn composer_has_the_keyboard(&self) -> bool {
        self.front == Pane::Transcript
            && !self.an_overlay_has_the_keyboard()
            && self.draft().is_some()
            && !self.find_has_the_keyboard()
    }

    /// The pane less the composer's rows, and those rows with the draft they
    /// draw. The transcript keeps at least three lines, and a docked ask its
    /// rule, head and chosen option.
    fn above_the_composer(&self, pane: Rect) -> (Rect, Option<(Rect, Draft)>) {
        let Some(draft) = self.draft() else {
            return (pane, None);
        };
        let card = match (self.card(), self.request_card()) {
            (Some(_), Some(_)) => CARD_LEAST + 1,
            (Some(_), None) => CARD_LEAST,
            (None, request) => {
                request.map_or(0, |card| u16::try_from(card.least()).unwrap_or(CARD_LEAST))
            }
        };
        let most = pane.height.saturating_sub(TRANSCRIPT_HEAD + 3 + card);
        let height = composer::height(&draft, self.queued(), pane.width).min(most);
        if height == 0 {
            return (pane, None);
        }
        let [above, rows] =
            Layout::vertical([Constraint::Fill(1), Constraint::Length(height)]).areas(pane);
        (above, Some((rows, draft)))
    }

    /// `above` less the docked cards' rows, and those rows, where one is docked.
    /// The transcript keeps at least three lines.
    fn above_the_dock(&self, above: Rect) -> (Rect, Option<Rect>) {
        let height = u16::try_from(self.dock(above, Scheme::Off).len()).unwrap_or(u16::MAX);
        if height == 0 {
            return (above, None);
        }
        let [above, rows] =
            Layout::vertical([Constraint::Fill(1), Constraint::Length(height)]).areas(above);
        (above, Some(rows))
    }

    fn draw_transcript(&self, frame: &mut Frame, area: Rect, capabilities: Capabilities) {
        let colour = capabilities.scheme();
        let (over, composer) = self.above_the_composer(area);
        let (above, docked) = self.above_the_dock(over);
        if let Some(rows) = docked {
            frame.render_widget(Paragraph::new(self.dock(over, colour)), rows);
        }
        match self.shown() {
            Shown::Session(_) => self.draw_open(frame, above, capabilities),
            Shown::Start(start) => draw_start(frame, above, start, capabilities),
            Shown::Fresh(fresh) => {
                let words = fresh.chosen.words.join(SEPARATOR);
                let said = Line::styled(
                    fit(&format!(" {words}"), usize::from(above.width)),
                    Role::Dim.style(colour),
                );
                draw_unmade(frame, above, vec![said]);
            }
            Shown::Nothing => {}
        }
        let Some((rows, draft)) = composer else {
            return;
        };
        let keyboard = self.composer_has_the_keyboard();
        composer::draw(frame, rows, &draft, self.queued(), keyboard, colour);
        if let Some(completion) = self.completion.as_ref().filter(|_| keyboard) {
            composer::draw_completion(frame, over, completion, colour);
        }
        if let Some(menu) = self.menu.as_ref().filter(|_| keyboard) {
            commands::draw(frame, over, menu, colour);
        }
    }

    /// Whether the list draws the empty state: loaded, holding nothing, and
    /// nothing searched for, renamed or starting.
    pub(crate) fn landing(&self) -> bool {
        matches!(self.reading.list, ListState::Loaded(_))
            && self.search.is_none()
            && self.rename.is_none()
            && self.making.is_empty()
            && self.sections().is_empty()
    }

    /// The lines under the list's title: a link that reconnects or is down, what
    /// of the configuration is not applied, and what went wrong for the list.
    /// The last two wrap rather than lose their reason.
    fn list_notices(&self, width: usize, colour: Scheme) -> Vec<Line<'static>> {
        let reconnecting =
            sessions::reconnecting_words(&self.reading.down).map(|words| (words, Role::Dim));
        let down = sessions::down_words(&self.reading.down).map(|words| (words, Role::Failure));
        let links = [reconnecting, down]
            .into_iter()
            .flatten()
            .map(|(words, role)| {
                Line::styled(fit(&format!(" {words}"), width), role.style(colour))
            });
        let unapplied =
            sessions::unapplied_words(self.reading.unapplied).map(|words| (words, Role::Attention));
        let said = self
            .list_said()
            .map(|said| (said.to_string(), Role::Failure));
        let wrapped = [unapplied, said]
            .into_iter()
            .flatten()
            .flat_map(|(words, role)| {
                text::wrapped(&words, width.saturating_sub(1))
                    .into_iter()
                    .map(move |line| Line::styled(format!(" {line}"), role.style(colour)))
            });
        links.chain(wrapped).collect()
    }

    fn draw_list(&self, frame: &mut Frame, area: Rect, capabilities: Capabilities) {
        let colour = capabilities.scheme();
        if self.landing() {
            let version = self.version.as_deref();
            let said = self.list_said();
            let lines = landing::lines(&self.reading, colour, area, version, self.sweep, said);
            frame.render_widget(Paragraph::new(lines), area);
            return;
        }
        let width = usize::from(area.width);
        let waiting = sessions::waiting_words(self.reading.waiting());
        let mut head = vec![between(
            Span::styled(" uniji", Style::new().add_modifier(Modifier::BOLD)),
            waiting.map(|words| Span::styled(words, Role::Attention.style(colour))),
            width,
        )];
        head.extend(self.list_notices(width, colour));
        let fields = [
            (
                SEARCH_LABEL,
                self.search.as_deref(),
                self.search_has_the_keyboard(),
            ),
            (
                RENAME_LABEL,
                self.renaming(),
                self.rename_has_the_keyboard(),
            ),
        ];
        for (label, text, keyboard) in fields {
            let Some(text) = text else {
                continue;
            };
            let room = width.saturating_sub(label.len() + 1);
            let shown = fit(text, room);
            if keyboard {
                let typed = u16::try_from(label.len() + cells(&shown)).unwrap_or(u16::MAX);
                let row = u16::try_from(head.len()).unwrap_or(u16::MAX);
                frame.set_cursor_position(Position::new(
                    area.x
                        .saturating_add(typed)
                        .min(area.right().saturating_sub(1)),
                    area.y.saturating_add(row),
                ));
            }
            head.push(Line::from(vec![
                Span::styled(label, Role::Dim.style(colour)),
                Span::raw(shown),
            ]));
        }
        head.push(Line::default());

        let [top, rows] = Layout::vertical([
            Constraint::Length(u16::try_from(head.len()).unwrap_or(u16::MAX)),
            Constraint::Fill(1),
        ])
        .areas(area);
        frame.render_widget(Paragraph::new(head), top);

        let mut sections = self.sections();
        let order = |section| Section::ORDER.iter().position(|held| *held == section);
        for started in [Section::NeedsYou, Section::Working] {
            let filed = sections.iter().any(|filed| filed.section == started);
            if !filed && !self.starts_in(started).is_empty() {
                let at = sections
                    .iter()
                    .position(|filed| order(filed.section) > order(started))
                    .unwrap_or(sections.len());
                sections.insert(
                    at,
                    Filed {
                        section: started,
                        rows: Vec::new(),
                    },
                );
            }
        }
        let said = match &self.reading.list {
            ListState::Loaded(_) if !sections.is_empty() => {
                return self.draw_sections(frame, rows, &sections, colour);
            }
            ListState::Loaded(_) if self.search.is_some() => {
                Line::styled(" No session matches", Role::Dim.style(colour))
            }
            ListState::Loaded(_) => Line::styled(" No sessions", Role::Dim.style(colour)),
            ListState::Failed(reason) => Line::styled(
                format!(" The sessions could not be read: {reason}"),
                Role::Failure.style(colour),
            ),
            _ => Line::styled(" Loading sessions…", Role::Dim.style(colour)),
        };
        frame.render_widget(Paragraph::new(said).wrap(Wrap { trim: false }), rows);
    }

    fn draw_sections(&self, frame: &mut Frame, area: Rect, sections: &[Filed<'_>], colour: Scheme) {
        let width = usize::from(area.width);
        let rows = self.reading.rows();
        let active = Marks::among(
            rows.iter()
                .filter(|row| sessions::section(&row.info) != Section::Archived),
        );
        let archive = Marks::among(rows.iter());
        let selected = self.selected().map(|row| &row.key);

        let mut lines = Vec::new();
        let mut selected_ends = 0;
        let mut rows_end = 0;
        for filed in sections {
            let tone = match filed.section {
                Section::NeedsYou => Role::Attention,
                Section::Working => Role::Working,
                Section::Unread => Role::Unread,
                _ => Role::Dim,
            };
            let starts = self.starts_in(filed.section);
            let held = filed.rows.len() + starts.len();
            lines.push(Line::from(vec![
                Span::styled(format!(" {}", filed.section.name()), tone.style(colour)),
                Span::styled(format!(" {held}"), Role::Faint.style(colour)),
            ]));
            for start in starts {
                lines.extend(start_lines(start, width, colour));
            }
            if filed.section == Section::Archived && filed.rows.is_empty() {
                lines.push(Line::styled(
                    "   nothing archived",
                    Role::Ghost.style(colour),
                ));
            }
            let marks = if filed.section == Section::Archived {
                archive
            } else {
                active
            };
            for row in &filed.rows {
                let here = selected == Some(&row.key);
                if width >= ONE_LINE {
                    lines.push(one_line(
                        row,
                        here,
                        filed.section,
                        marks,
                        self.reading.now,
                        width,
                        colour,
                    ));
                } else {
                    lines.push(title_line(row, here, self.reading.now, width, colour));
                    lines.push(words_line(
                        row,
                        filed.section,
                        marks,
                        self.reading.now,
                        width,
                        colour,
                    ));
                }
                rows_end = lines.len();
                if here {
                    selected_ends = rows_end;
                }
            }
            lines.push(Line::default());
        }
        // No row can be selected under the last one, so what follows it comes
        // into view with it: an archive listed with nothing archived.
        if selected_ends == rows_end {
            selected_ends = lines.len().saturating_sub(1);
        }

        let below = selected_ends.saturating_sub(usize::from(area.height));
        let scrolled = u16::try_from(below).unwrap_or(u16::MAX);
        frame.render_widget(Paragraph::new(lines).scroll((scrolled, 0)), area);
    }

    /// The open session's title, then its transcript: the window's last lines
    /// while it follows, else from the line the reader holds. Its title line
    /// ends in what is not drawn: the lines below, a level above the least,
    /// and the search.
    fn draw_open(&self, frame: &mut Frame, area: Rect, capabilities: Capabilities) {
        let Some(open) = self.open() else {
            return;
        };
        let colour = capabilities.scheme();
        let [head, body] =
            Layout::vertical([Constraint::Length(TRANSCRIPT_HEAD), Constraint::Fill(1)])
                .areas(area);
        let lines = self.page(body.width, capabilities.marks);
        let height = usize::from(body.height);
        let top = page::top(&lines, self.held_at, height);
        let below = lines.len().saturating_sub(top + height);

        let mut said = Vec::new();
        if below > 0 {
            said.push((format!("{below} below"), Role::Dim));
        }
        if self.level != crate::rows::Level::Minimal {
            said.push((self.level.name().to_string(), Role::Dim));
        }
        let width = usize::from(area.width);
        let mut ending = Vec::new();
        for (words, role) in said {
            if !ending.is_empty() {
                ending.push(Span::styled(SEPARATOR, Role::Ghost.style(colour)));
            }
            ending.push(Span::styled(words, role.style(colour)));
        }
        let taken: usize = ending.iter().map(Span::width).sum();
        let room = width.saturating_sub(1 + if taken == 0 { 0 } else { taken + 2 });
        let title = Span::styled(
            format!(" {}", fit(&text::one_line(&open.info.title), room)),
            Style::new().add_modifier(Modifier::BOLD),
        );
        let gap = width.saturating_sub(title.width() + taken + 1);
        let mut header = vec![title];
        if taken > 0 {
            header.push(Span::raw(" ".repeat(gap)));
            header.extend(ending);
        }
        frame.render_widget(Paragraph::new(Line::from(header)), head);
        self.draw_find(frame, head, colour);

        let said = match &self.transcript {
            Some(Opened::Loaded(read)) if read.entries().is_empty() && lines.is_empty() => {
                Line::styled(" Nothing said yet", Role::Dim.style(colour))
            }
            Some(Opened::Loaded(_)) => {
                let shown = &lines[top.min(lines.len())..(top + height).min(lines.len())];
                let drawn: Vec<Line> = shown
                    .iter()
                    .map(|laid| text::line_at(&laid.runs, colour, self.beat))
                    .collect();
                frame.render_widget(Paragraph::new(drawn), body);
                self.mark_lines(frame.buffer_mut(), body, (&lines, top), capabilities);
                return;
            }
            Some(Opened::Failed(reason)) => Line::styled(
                format!(" The transcript could not be read: {reason}"),
                Role::Failure.style(colour),
            ),
            _ => Line::styled(" Loading the transcript…", Role::Dim.style(colour)),
        };
        frame.render_widget(Paragraph::new(said).wrap(Wrap { trim: false }), body);
    }
}

const UNMADE: &str = " New session";

/// A session no backend holds yet, under the title every one has until then.
fn draw_unmade(frame: &mut Frame, area: Rect, body: Vec<Line<'static>>) {
    let [head, rows] =
        Layout::vertical([Constraint::Length(TRANSCRIPT_HEAD), Constraint::Fill(1)]).areas(area);
    let title = Line::styled(UNMADE, Style::new().add_modifier(Modifier::BOLD));
    frame.render_widget(Paragraph::new(title), head);
    frame.render_widget(Paragraph::new(body).wrap(Wrap { trim: false }), rows);
}

fn draw_start(frame: &mut Frame, area: Rect, start: &Starting, capabilities: Capabilities) {
    let colour = capabilities.scheme();
    let prompt = shell::echoed(start.prompt(), false);
    let mut body: Vec<Line> = page::lay(&prompt, usize::from(area.width), capabilities.marks)
        .iter()
        .map(|laid| text::line(&laid.runs, colour))
        .collect();
    body.push(Line::default());
    body.push(match start.refusal() {
        Some(reason) => Line::styled(
            format!(" Not started: {reason}"),
            Role::Failure.style(colour),
        ),
        None => Line::styled(" Starting…", Role::Dim.style(colour)),
    });
    draw_unmade(frame, area, body);
}

fn start_lines(start: &Starting, width: usize, colour: Scheme) -> [Line<'static>; 2] {
    let (lamp, said) = match start.refusal() {
        Some(_) => (Role::Attention, Role::Failure),
        None => (Role::Working, Role::Dim),
    };
    [
        Line::from(vec![
            Span::raw(" "),
            Span::styled("○", lamp.style(colour)),
            Span::raw(fit(UNMADE, width.saturating_sub(3))),
        ]),
        Line::styled(
            format!("   {}", fit(&start.words(), width.saturating_sub(4))),
            said.style(colour),
        ),
    ]
}

fn title_line(
    row: &MergedSession,
    here: bool,
    now: u64,
    width: usize,
    colour: Scheme,
) -> Line<'static> {
    let age = sessions::age(&row.info, now);
    let room = width.saturating_sub(cells(&age) + 2);
    let mut spans = titled(row, here, room, colour);
    let taken: usize = spans.iter().map(Span::width).sum();
    spans.push(Span::raw(" ".repeat((room + 1).saturating_sub(taken))));
    spans.push(Span::styled(age, Role::Faint.style(colour)));
    spans.push(Span::raw(" "));
    Line::from(spans)
}

/// The title and what the session says on one line, its age at the end.
fn one_line(
    row: &MergedSession,
    here: bool,
    filed: Section,
    marks: Marks,
    now: u64,
    width: usize,
    colour: Scheme,
) -> Line<'static> {
    let age = sessions::age(&row.info, now);
    let room = width.saturating_sub(cells(&age) + 2);
    let mut spans = titled(row, here, TITLE_COLUMN - 1, colour);
    let taken: usize = spans.iter().map(Span::width).sum();
    spans.push(Span::raw(" ".repeat(TITLE_COLUMN.saturating_sub(taken))));
    let words = worded(
        row,
        filed,
        marks,
        now,
        room.saturating_sub(TITLE_COLUMN + 1),
        colour,
    );
    let taken = TITLE_COLUMN + words.iter().map(Span::width).sum::<usize>();
    spans.extend(words);
    spans.push(Span::raw(" ".repeat((room + 1).saturating_sub(taken))));
    spans.push(Span::styled(age, Role::Faint.style(colour)));
    spans.push(Span::raw(" "));
    Line::from(spans)
}

/// The selection's marker, the lamp and the title, in at most `room` cells.
fn titled(row: &MergedSession, here: bool, room: usize, colour: Scheme) -> Vec<Span<'static>> {
    let info = &row.info;
    let lamp = if row.last_known {
        Role::Ghost
    } else if *info.status() == SessionState::Lost {
        Role::Failure
    } else {
        match sessions::asks(info) {
            Section::NeedsYou => Role::Attention,
            Section::Working => Role::Working,
            Section::Unread => Role::Unread,
            _ => Role::Ghost,
        }
    };
    let bound = info.status().is_bound() && sessions::section(info) != Section::Archived;
    let title = fit(&info.title, room.saturating_sub(3));
    let mut written = Style::new();
    if here {
        written = written.add_modifier(Modifier::BOLD);
    }
    if row.last_known {
        written = written.patch(Role::Dim.style(colour));
    }
    vec![
        Span::styled(if here { "›" } else { " " }, Role::Accent.style(colour)),
        Span::styled(if bound { "●" } else { "○" }, lamp.style(colour)),
        Span::raw(" "),
        Span::styled(title, written),
    ]
}

fn words_line(
    row: &MergedSession,
    filed: Section,
    marks: Marks,
    now: u64,
    width: usize,
    colour: Scheme,
) -> Line<'static> {
    let mut spans = vec![Span::raw("   ")];
    spans.extend(worded(
        row,
        filed,
        marks,
        now,
        width.saturating_sub(4),
        colour,
    ));
    Line::from(spans)
}

/// Where the session is, its item, its state, how it ended and what it says,
/// in at most `room` cells.
fn worded(
    row: &MergedSession,
    filed: Section,
    marks: Marks,
    now: u64,
    mut room: usize,
    colour: Scheme,
) -> Vec<Span<'static>> {
    let info = &row.info;
    let dim = |words: Vec<String>| words.into_iter().map(|word| (word, Role::Dim));
    let said = dim(sessions::place(row, marks))
        .chain(items::said(info, now))
        .chain(dim(sessions::state_words(info, filed)))
        .chain(
            sessions::outcome(info)
                .into_iter()
                .map(|word| (word.to_string(), Role::Failure)),
        )
        .chain(
            sessions::span(info)
                .into_iter()
                .map(|word| (word, Role::Faint)),
        );

    let mut spans = Vec::new();
    for (word, role) in said {
        if !spans.is_empty() {
            if room <= cells(SEPARATOR) {
                break;
            }
            spans.push(Span::styled(SEPARATOR, Role::Ghost.style(colour)));
            room -= cells(SEPARATOR);
        }
        let shown = fit(&word, room);
        room -= cells(&shown);
        spans.push(Span::styled(shown, role.style(colour)));
    }
    spans
}

/// `left` at the line's start and `right` one cell short of its end.
fn between(left: Span<'static>, right: Option<Span<'static>>, width: usize) -> Line<'static> {
    let Some(right) = right else {
        return Line::from(left);
    };
    let gap = width.saturating_sub(left.width() + right.width() + 1);
    Line::from(vec![left, Span::raw(" ".repeat(gap)), right])
}

/// Draws what `area` holds in the ghost role, as behind a drawer.
fn dim(buffer: &mut ratatui::buffer::Buffer, area: Rect, colour: Scheme) {
    let ghost = Role::Ghost.style(colour);
    for y in area.top()..area.bottom() {
        for x in area.left()..area.right() {
            if let Some(cell) = buffer.cell_mut((x, y)) {
                cell.set_style(ghost.remove_modifier(Modifier::BOLD));
                cell.set_bg(ratatui::style::Color::Reset);
            }
        }
    }
}
