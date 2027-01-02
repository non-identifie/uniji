//! What an empty list draws, centred in the pane: the wordmark in the identity
//! mark's stops beside the client's version, over an inventory of the backends
//! and a few keys.

use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::{Line, Span};

use crate::keymap::{self, Action};
use crate::sessions::{Reading, unapplied_words};
use crate::text::{cells, fit, wrapped};
use crate::theme::{self, Role, Scheme};

/// The wordmark's terminal cut: a cell is two square pixels.
const WORDMARK: [&str; 4] = ["      ▀ ▀ ▀", "█ █▀█ █ █ █", "█▄█ █ █ █ █", "       ▀▀"];
const WORDMARK_WIDTH: usize = 11;
/// The wordmark row the version sits on: the letters' baseline.
const BASELINE: usize = 2;

/// The beats the identity stops take to sweep across the wordmark once.
pub(crate) const SWEEP: usize = WORDMARK_WIDTH + 1;

const KEYS: [(Action, &str); 3] = [
    (Action::NewSession, "new session"),
    (Action::Palette, "palette"),
    (Action::Quit, "quit"),
];

/// The empty list's lines for `area`, each cut to its width. Where they outrun
/// its height, the wordmark goes first and then the backends, from the last,
/// so the keys stay. `sweep` is how far the stops have swept, `None` once done.
pub(crate) fn lines(
    reading: &Reading,
    colour: Scheme,
    area: Rect,
    version: Option<&str>,
    sweep: Option<usize>,
    said: Option<&str>,
) -> Vec<Line<'static>> {
    let (width, height) = (usize::from(area.width), usize::from(area.height));
    let backends = inventory(reading, colour);
    let widest = backends.iter().map(Line::width).max().unwrap_or(0);
    let mut lines = vec![centred(
        vec![Span::styled("No sessions", Role::Dim.style(colour))],
        width,
    )];
    let unapplied = unapplied_words(reading.unapplied).map(|words| (words, Role::Attention));
    let said = said.map(|said| (said.to_string(), Role::Failure));
    for (words, role) in [unapplied, said].into_iter().flatten() {
        lines.extend(
            wrapped(&words, width)
                .into_iter()
                .map(|line| centred(vec![Span::styled(line, role.style(colour))], width)),
        );
    }
    lines.push(Line::default());
    let backends_at = width.saturating_sub(widest) / 2;
    lines.extend(
        backends
            .into_iter()
            .map(|line| indented(line.spans, backends_at, width)),
    );
    let keys = centred(keys(colour), width);

    let mark: Vec<Line<'static>> = WORDMARK
        .iter()
        .enumerate()
        .map(|(row, letters)| {
            let mut spans = wordmark_row(letters, colour, sweep);
            if let (BASELINE, Some(version)) = (row, version) {
                spans.push(Span::raw("  "));
                spans.push(Span::styled(version.to_string(), Role::Faint.style(colour)));
            }
            indented(spans, width.saturating_sub(WORDMARK_WIDTH) / 2, width)
        })
        .chain([Line::default()])
        .collect();
    if mark.len() + lines.len() + 2 <= height {
        lines.splice(0..0, mark);
    }
    lines.truncate(height.saturating_sub(2).max(1));
    lines.push(Line::default());
    lines.push(keys);
    let top = height.saturating_sub(lines.len()) / 2;
    lines.splice(0..0, vec![Line::default(); top]);
    lines
}

/// Each backend in declared order, then any whose link went down before it
/// answered, with its link state.
fn inventory(reading: &Reading, colour: Scheme) -> Vec<Line<'static>> {
    let backends_down = || reading.down.iter().filter(|down| down.relayed.is_none());
    let never_answered = backends_down()
        .filter(|down| {
            reading
                .backends
                .iter()
                .all(|backend| backend.id != down.backend)
        })
        .map(|down| (&down.backend, None));
    reading
        .backends
        .iter()
        .map(|backend| (&backend.id, Some(backend.adapters.len())))
        .chain(never_answered)
        .map(|(id, agents)| {
            let down = backends_down().find(|down| &down.backend == id);
            let (state, role) = match down {
                None => ("live", Role::Added),
                Some(down) if down.link.is_redialled() => ("reconnecting", Role::Dim),
                Some(_) => ("link down", Role::Failure),
            };
            let mut spans = vec![
                Span::raw(id.to_string()),
                Span::styled(" · ", Role::Ghost.style(colour)),
                Span::styled(state, role.style(colour)),
            ];
            if let (None, Some(count)) = (down, agents) {
                let noun = if count == 1 { "agent" } else { "agents" };
                spans.push(Span::styled(" · ", Role::Ghost.style(colour)));
                spans.push(Span::styled(
                    format!("{count} {noun}"),
                    Role::Faint.style(colour),
                ));
            }
            Line::from(spans)
        })
        .collect()
}

fn keys(colour: Scheme) -> Vec<Span<'static>> {
    let mut keys = Vec::new();
    for (at, (action, words)) in KEYS.into_iter().enumerate() {
        if at > 0 {
            keys.push(Span::raw("  "));
        }
        keys.push(Span::styled(
            keymap::named(action),
            Role::Accent.style(colour),
        ));
        keys.push(Span::styled(format!(" {words}"), Role::Dim.style(colour)));
    }
    keys
}

/// One row of the wordmark, each column in the stop its place along the word
/// takes, and in the ghost role until the sweep has reached it.
fn wordmark_row(row: &str, colour: Scheme, sweep: Option<usize>) -> Vec<Span<'static>> {
    row.chars()
        .enumerate()
        .map(|(column, letter)| {
            let style = match sweep {
                _ if letter == ' ' => Style::new(),
                Some(reached) if column > reached => Role::Ghost.style(colour),
                _ => theme::mark(column * (theme::STOPS - 1) / (WORDMARK_WIDTH - 1), colour),
            };
            Span::styled(letter.to_string(), style)
        })
        .collect()
}

fn centred(spans: Vec<Span<'static>>, width: usize) -> Line<'static> {
    let drawn: usize = spans.iter().map(Span::width).sum();
    indented(spans, width.saturating_sub(drawn) / 2, width)
}

/// `spans` after `indent` blank cells, the last cut to what is left of `width`
/// and those past it dropped.
fn indented(spans: Vec<Span<'static>>, indent: usize, width: usize) -> Line<'static> {
    let mut left = width.saturating_sub(indent);
    let mut kept = vec![Span::raw(" ".repeat(indent.min(width)))];
    for span in spans {
        if left == 0 {
            break;
        }
        let text = fit(&span.content, left);
        left = left.saturating_sub(cells(&text));
        kept.push(Span::styled(text, span.style));
    }
    Line::from(kept)
}
