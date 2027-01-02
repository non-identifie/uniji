//! A shell drawn into a frame of cells.

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Margin, Position, Rect, Size};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Clear, Paragraph, Wrap};

use crate::background;
use crate::capabilities::{Capabilities, Colour, Ground};
use crate::controls;
use crate::keymap::{self, Action};
use crate::palette::Palette;
use crate::sessions::{self, Section};
use crate::shell::{Pane, Shell, Shown};
use crate::theme::{self, Role, Scheme};
use crate::usage;

/// The smallest window the client draws in.
pub const FLOOR: Size = Size {
    width: 40,
    height: 12,
};

const PALETTE_WIDTH: u16 = 60;
/// The least of the panes worth leaving beside a view on each side.
const LEDGE: u16 = 6;

/// Clears a titled box over `body`, `width` wide where the ledges leave room, and gives its inside.
pub(crate) fn overlay(frame: &mut Frame, body: Rect, width: u16, title: &'static str) -> Rect {
    let width = if body.width < width + 2 * LEDGE {
        body.width
    } else {
        width
    };
    let area = Rect {
        x: body.x + (body.width - width) / 2,
        y: body.y,
        width,
        height: body.height,
    };
    framed(frame, area, title)
}

/// Clears `area` to a titled box, and gives its inside.
fn framed(frame: &mut Frame, area: Rect, title: impl Into<Line<'static>>) -> Rect {
    let block = Block::bordered().title(title);
    let inner = block.inner(area);
    frame.render_widget(Clear, area);
    frame.render_widget(block, area);
    inner
}

/// A box for `rows` rows a third of the way down `body`, and its inside.
pub(crate) fn dialog(
    frame: &mut Frame,
    body: Rect,
    width: u16,
    rows: usize,
    title: impl Into<Line<'static>>,
) -> Rect {
    let width = width.min(body.width.saturating_sub(4));
    let height = u16::try_from(rows)
        .unwrap_or(u16::MAX)
        .saturating_add(2)
        .min(body.height);
    let area = Rect {
        x: body.x + (body.width - width) / 2,
        y: body.y + (body.height - height) / 3,
        width,
        height,
    };
    framed(frame, area, title)
}

/// Draws `lines` over the last rows of `above`.
pub(crate) fn docked(frame: &mut Frame, above: Rect, lines: Vec<Line>) {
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

/// The cursor `column` cells into `row` of `area`, kept inside its right edge.
pub(crate) fn put_cursor(frame: &mut Frame, area: Rect, column: usize, row: usize) {
    let column = u16::try_from(column).unwrap_or(u16::MAX);
    let row = u16::try_from(row).unwrap_or(u16::MAX);
    frame.set_cursor_position(Position::new(
        area.x
            .saturating_add(column)
            .min(area.right().saturating_sub(1)),
        area.y.saturating_add(row),
    ));
}

/// Where a window's parts are drawn.
pub(crate) struct Areas {
    pub(crate) body: Rect,
    pub(crate) report: Option<Rect>,
    pub(crate) panes: Rect,
    pub(crate) footer: Rect,
}

impl Shell {
    /// Draws the shell with what the terminal can do: under [`FLOOR`] a
    /// sentence saying so, and from it the panes over a footer of key hints.
    pub fn draw(&self, frame: &mut Frame, capabilities: Capabilities) {
        let area = frame.area();
        let Some(areas) = self.areas(area) else {
            frame.render_widget(too_small(area), area);
            return;
        };
        if let Some(report) = areas.report {
            frame.render_widget(
                Paragraph::new(terminal_report(capabilities).to_vec()),
                report.inner(Margin::new(1, 0)),
            );
        }
        self.draw_panes(frame, areas.panes, capabilities);
        let footer = areas.footer.inner(Margin::new(1, 0));
        frame.render_widget(self.footer(capabilities, footer.width), footer);
        if let Some(picker) = &self.new_session {
            picker.draw(frame, areas.body, self.palette.is_none(), capabilities);
        }
        if let Some(view) = &self.usage {
            let drawn = usage::drawn(self.reading.accounts.as_deref());
            view.draw(frame, areas.body, &drawn, self.reading.now, capabilities);
        }
        if let Some(view) = &self.background {
            let work = self.work();
            view.draw(frame, areas.body, &work, self.reading.now, capabilities);
        }
        if let Some(chooser) = &self.chooser {
            chooser.draw(frame, areas.body, capabilities);
        }
        if let Some(palette) = &self.palette {
            draw_palette(frame, palette, &self.offered(), areas.body, capabilities);
        }
    }

    /// `None` for a window under [`FLOOR`], which draws no part.
    pub(crate) fn areas(&self, window: Rect) -> Option<Areas> {
        if window.width < FLOOR.width || window.height < FLOOR.height {
            return None;
        }
        let [body, footer] =
            Layout::vertical([Constraint::Fill(1), Constraint::Length(1)]).areas(window);
        let (report, panes) = if self.terminal_report {
            let [report, panes] =
                Layout::vertical([Constraint::Length(REPORT_LINES), Constraint::Fill(1)])
                    .areas(body);
            (Some(report), panes)
        } else {
            (None, body)
        };
        Some(Areas {
            body,
            report,
            panes,
            footer,
        })
    }

    /// As many hints as fit whole, in order.
    fn footer(&self, capabilities: Capabilities, width: u16) -> Line<'static> {
        let hints: Vec<(String, &str)> = if self.palette.is_some() {
            vec![
                ("up/down".to_string(), "move"),
                ("enter".to_string(), "run"),
                ("esc".to_string(), "close"),
            ]
        } else if self.chooser.is_some() {
            controls::HINTS
                .map(|(key, word)| (key.to_string(), word))
                .to_vec()
        } else if self.usage.is_some() {
            usage::HINTS
                .map(|(key, word)| (key.to_string(), word))
                .to_vec()
        } else if self.background.is_some() {
            background::HINTS
                .map(|(key, word)| (key.to_string(), word))
                .to_vec()
        } else if let Some(picker) = &self.new_session {
            picker.hints()
        } else if self.rename_has_the_keyboard() {
            vec![
                ("enter".to_string(), "rename"),
                ("esc".to_string(), "cancel"),
            ]
        } else if self.search_has_the_keyboard() {
            vec![
                ("up/down".to_string(), "move"),
                ("enter".to_string(), "open"),
                ("esc".to_string(), "clear"),
            ]
        } else if self.find_has_the_keyboard() {
            vec![
                ("up/down".to_string(), "hits"),
                ("enter".to_string(), "earlier"),
                ("esc".to_string(), "close"),
            ]
        } else if (self.completion.is_some() || self.menu.is_some())
            && self.composer_has_the_keyboard()
        {
            vec![
                ("up/down".to_string(), "move"),
                ("tab".to_string(), "take"),
                ("esc".to_string(), "close"),
            ]
        } else {
            keymap::sendable(capabilities.kitty_keyboard)
                .filter(|binding| binding.action.pane().is_none_or(|pane| pane == self.front))
                .filter(|binding| self.offers(binding.action))
                .map(|binding| (binding.chord.label(), binding.action.hint()))
                .collect()
        };
        let mut spans = self.who_waits(capabilities.scheme());
        let led: usize = spans.iter().map(Span::width).sum();
        let led_room = usize::from(width).saturating_sub(if led == 0 { 0 } else { led + 2 });
        let named = controls::fitting(self.named_controls(), &hints, led_room);
        let named_cells = controls::cells(&named);
        let mut room =
            usize::from(width).saturating_sub(named_cells + if named.is_empty() { 0 } else { 2 });
        room = room.saturating_sub(led);
        for (key, word) in hints {
            let gap = if spans.is_empty() { "" } else { "  " };
            let word = format!(" {word}");
            let wide = gap.len() + key.chars().count() + word.chars().count();
            if wide > room {
                break;
            }
            room -= wide;
            spans.push(Span::raw(gap));
            spans.push(Span::styled(key, Role::Accent.style(capabilities.scheme())));
            spans.push(Span::styled(word, Role::Dim.style(capabilities.scheme())));
        }
        if !named.is_empty() {
            let drawn: usize = spans.iter().map(Span::width).sum();
            spans.push(Span::raw(
                " ".repeat(usize::from(width).saturating_sub(drawn + named_cells)),
            ));
            spans.extend(controls::spans(&named, capabilities.scheme()));
        }
        Line::from(spans)
    }
}

impl Shell {
    /// Where the footer hints its own keys inside a session, the key that opens
    /// the list and who waits there: how many other sessions need the reader
    /// and how many are unread.
    fn who_waits(&self, colour: Scheme) -> Vec<Span<'static>> {
        let inside = self.front == Pane::Transcript
            && !self.an_overlay_has_the_keyboard()
            && !self.find_has_the_keyboard()
            && self.completion.is_none()
            && self.menu.is_none()
            && !matches!(self.shown(), Shown::Nothing);
        if !inside {
            return Vec::new();
        }
        let open = self.open().map(|row| &row.key);
        let waiting = self.reading.asking(Section::NeedsYou, open);
        let unread = self.reading.asking(Section::Unread, open);
        let mut spans = vec![Span::styled("←", Role::Accent.style(colour))];
        let mut said = Vec::new();
        if let Some(words) = sessions::waiting_words(waiting) {
            said.push((words, Role::Attention));
        }
        if unread > 0 {
            said.push((format!("{unread} unread"), Role::Unread));
        }
        if said.is_empty() {
            said.push(("sessions".to_string(), Role::Dim));
        }
        for (at, (words, role)) in said.into_iter().enumerate() {
            let gap = if at == 0 { " " } else { " · " };
            spans.push(Span::styled(gap, Role::Ghost.style(colour)));
            spans.push(Span::styled(words, role.style(colour)));
        }
        spans
    }
}

fn too_small(area: Rect) -> Paragraph<'static> {
    Paragraph::new(format!(
        "Window too small: uniji draws from {} by {}, and this is {} by {}.",
        FLOOR.width, FLOOR.height, area.width, area.height
    ))
    .wrap(Wrap { trim: true })
}

const REPORT_LINES: u16 = 6;

fn terminal_report(capabilities: Capabilities) -> [Line<'static>; REPORT_LINES as usize] {
    let yes_or_no = |supported| if supported { "yes" } else { "no" };
    let colour = match capabilities.colour {
        Colour::Off => "off, NO_COLOR is set",
        Colour::Ansi16 => "16 colours",
        Colour::Indexed256 => "256 colours",
        Colour::TrueColor => "24-bit",
    };
    let background = match capabilities.background {
        Some(Ground::Dark) => "dark",
        Some(Ground::Light) => "light",
        Some(Ground::Mid) => "mid grey, drawn in 16 colours",
        None => "not answered, drawn in 16 colours",
    };
    [
        format!("colour: {colour}"),
        format!("background (OSC 11): {background}"),
        format!(
            "synchronized output: {}",
            yes_or_no(capabilities.synchronized_output)
        ),
        format!("kitty keyboard: {}", yes_or_no(capabilities.kitty_keyboard)),
        format!("clipboard (OSC 52): {}", yes_or_no(capabilities.clipboard)),
        format!(
            "paths and references (OSC 8): {}",
            if capabilities.hyperlinks {
                "sent as links"
            } else {
                "plain"
            }
        ),
    ]
    .map(Line::from)
}

fn draw_palette(
    frame: &mut Frame,
    palette: &Palette,
    offered: &[Action],
    body: Rect,
    capabilities: Capabilities,
) {
    let inner = dialog(frame, body, PALETTE_WIDTH, offered.len() + 1, " Palette ");

    let matches = palette.matches(offered);
    let mut lines = vec![Line::from(format!(" {}", palette.query()))];
    if matches.is_empty() {
        lines.push(Line::styled(
            "  no action by that name",
            Role::Dim.style(capabilities.scheme()),
        ));
    }
    let room = usize::from(inner.height).saturating_sub(lines.len()).max(1);
    let selected = palette.selected(offered);
    let at = matches
        .iter()
        .position(|action| Some(*action) == selected)
        .unwrap_or(0);
    let first = (at + 1).saturating_sub(room);
    for action in matches.into_iter().skip(first).take(room) {
        lines.push(palette_row(
            action,
            selected == Some(action),
            usize::from(inner.width),
            capabilities,
        ));
    }
    frame.render_widget(Paragraph::new(lines), inner);

    put_cursor(frame, inner, 1 + palette.query().chars().count(), 0);
}

/// The chord is left blank when the terminal cannot send it: the name still runs the action.
fn palette_row(
    action: Action,
    selected: bool,
    width: usize,
    capabilities: Capabilities,
) -> Line<'static> {
    let marker = if selected { '>' } else { ' ' };
    let name = format!("{marker} {}", action.name());
    let chord = keymap::sendable(capabilities.kitty_keyboard)
        .find(|binding| binding.action == action)
        .map(|binding| binding.chord.label())
        .unwrap_or_default();
    let gap = width.saturating_sub(name.len() + chord.len() + 1);
    let row = Line::from(vec![
        Span::raw(name),
        Span::raw(" ".repeat(gap)),
        Span::styled(chord, Role::Accent.style(capabilities.scheme())),
        Span::raw(" "),
    ]);
    if selected {
        row.style(theme::selected(capabilities.scheme()))
    } else {
        row
    }
}
