//! The request card: what the open session's agent waits on a person for,
//! docked over the composer while no turn runs. The wire is
//! `docs/protocol/session-setup.md`, § Dismissing a request.

use std::collections::HashMap;

use ratatui::layout::Rect;
use ratatui::style::Modifier;
use ratatui::text::Line;
use uniji_client::merge::{MergedSession, SessionKey};
use uniji_protocol::session::SessionState;

use crate::asks::{more_follows, reads_it_whole};
use crate::keymap::{self, Action};
use crate::markdown;
use crate::page;
use crate::shell::{Request, Shell};
use crate::text::{self, Ink, Run, cells, fit, one_line, printable};
use crate::theme::{Role, Scheme};

const INDENT: &str = "   ";
const MARK: &str = " ! ";
const NEEDS_YOU: &str = "Needs you";
const TAB_HINT: &str = "tab to choose";
const ENTER_HINT: &str = "enter to pick";
const DETAILS_AT_REST: usize = 6;
const RULE_AND_HEAD: usize = 2;

/// Something the card offers to pick, in the order it draws them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Item {
    /// *Show more*, or *Show less* once opened.
    Show,
    Dismiss,
}

/// What this client holds about requests beside what their rows say.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Held {
    /// The item Tab chose, on the request of this reason.
    chosen: Option<(String, Item)>,
    /// The reason whose details *Show more* opened.
    opened: Option<String>,
    /// Requests dismissed here, off the screen until their row drops them.
    dismissed: HashMap<SessionKey, String>,
    /// Why a dismissal did not go, by the reason it named.
    refused: HashMap<SessionKey, (String, String)>,
}

impl Held {
    /// Puts down what was chosen and opened, as leaving the session does.
    pub(crate) fn leave(&mut self) {
        self.chosen = None;
        self.opened = None;
    }
}

/// What the card draws.
pub(crate) struct Card<'a> {
    reason: &'a str,
    details: Option<&'a str>,
    dismissable: bool,
    opened: bool,
    chosen: Option<Item>,
    refused: Option<&'a str>,
}

/// The room a card is drawn in: its width and lines, and the most lines its
/// details take once opened.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Room {
    pub(crate) width: usize,
    pub(crate) lines: usize,
    pub(crate) opened: usize,
}

struct Laid {
    lines: Vec<Line<'static>>,
    items: Vec<Item>,
    /// Some of what the request says is drawn nowhere, and no item shows it.
    cut: bool,
}

/// The lines under the head: the reason where the head does not hold it, then the details.
struct Said {
    reason: Vec<Vec<Run>>,
    details: Vec<Vec<Run>>,
    /// *Show more* has lines to add.
    shows_more: bool,
    cut: bool,
    /// A line says the pager reads what is cut.
    noted: bool,
}

impl Card<'_> {
    /// The request's first line alone, as above a docked ask.
    pub(crate) fn line(&self, width: usize, colour: Scheme) -> Line<'static> {
        let mut runs = lead();
        let room = width.saturating_sub(text::runs_cells(&runs) + 1);
        runs.push(match self.refused {
            Some(words) => Run::of(Role::Failure, fit(&one_line(words), room)),
            None => bold(fit(&one_line(self.reason), room)),
        });
        text::line(&runs, colour)
    }

    /// The card's lines in `room`: its rule, its head, what it says, and its items.
    pub(crate) fn lines(&self, room: Room, colour: Scheme) -> Vec<Line<'static>> {
        self.lay(room, colour).lines
    }

    /// The fewest lines that keep its head, its items and a refusal.
    pub(crate) fn least(&self) -> usize {
        RULE_AND_HEAD + usize::from(self.refused.is_some()) + 1
    }

    pub(crate) fn items(&self, room: Room) -> Vec<Item> {
        self.lay(room, Scheme::Off).items
    }

    /// Whether `room` leaves out some of what the request says.
    pub(crate) fn cuts_what_it_says(&self, room: Room) -> bool {
        self.lay(room, Scheme::Off).cut
    }

    /// All the request says, for the pager.
    pub(crate) fn whole_text(&self) -> String {
        let mut text = one_line(self.reason);
        if let Some(details) = self.details {
            text.push_str("\n\n");
            text.push_str(&printable(details));
        }
        text.push('\n');
        text
    }

    fn lay(&self, room: Room, colour: Scheme) -> Laid {
        let inline = cells(&one_line(self.reason)) <= head_room(room.width, true);
        let said = self.said(room, inline);
        let mut items = Vec::new();
        if room.lines > RULE_AND_HEAD {
            if said.shows_more {
                items.push(Item::Show);
            }
            if self.dismissable {
                items.push(Item::Dismiss);
            }
        }
        let unsaid = said.cut && !said.noted && room.lines > RULE_AND_HEAD;

        let chosen = self.chosen.filter(|chosen| items.contains(chosen));

        let mut lines = vec![
            Line::styled(
                format!(" {}", "─".repeat(room.width.saturating_sub(2))),
                Role::Ghost.style(colour),
            ),
            self.head(
                room.width,
                inline || said.reason.is_empty(),
                (!items.is_empty()).then_some(if chosen.is_some() {
                    ENTER_HINT
                } else {
                    TAB_HINT
                }),
                colour,
            ),
        ];
        lines.extend(
            said.reason
                .iter()
                .chain(&said.details)
                .map(|runs| text::line(runs, colour)),
        );
        if let Some(words) = self.refused {
            lines.push(Line::styled(
                fit(&format!("{INDENT}{}", one_line(words)), room.width),
                Role::Failure.style(colour),
            ));
        }
        if !items.is_empty() || unsaid {
            lines.truncate(room.lines.saturating_sub(1));
            lines.push(self.item_line(&items, chosen, unsaid, colour));
        }
        lines.truncate(room.lines);
        Laid {
            lines,
            items,
            cut: said.cut,
        }
    }

    /// The reason comes first: details give way to it, and to the transcript.
    fn said(&self, room: Room, inline: bool) -> Said {
        let inner = room.width.saturating_sub(cells(INDENT) + 1);
        let fixed = RULE_AND_HEAD + usize::from(self.refused.is_some()) + 1;
        let left = room.lines.saturating_sub(fixed);

        let mut reason: Vec<Vec<Run>> = if inline {
            Vec::new()
        } else {
            text::wrapped(&one_line(self.reason), inner)
                .into_iter()
                .map(|line| vec![Run::prose(INDENT), bold(line)])
                .collect()
        };
        let reason_cut = reason.len() > left;
        reason.truncate(left);
        if reason_cut && let Some(last) = reason.last_mut().and_then(|runs| runs.last_mut()) {
            last.text = format!("{}…", fit(&last.text, inner.saturating_sub(1)));
        }

        let blocks = self.details.map_or_else(Vec::new, |details| {
            markdown::naming_addresses(details, Ink::of(Role::Dim))
        });
        let clipped = page::clips(&blocks, room.width);
        let mut details = page::prose(&blocks, room.width, cells(INDENT));
        let total = details.len();
        let fit_here = total.min(left - reason.len());
        let rest = fit_here.min(DETAILS_AT_REST);
        let most = fit_here.min(room.opened.max(rest));
        let shows_more = most > rest;
        let shown = if self.opened && shows_more {
            most
        } else {
            rest
        };
        let hidden = shown < total && (self.opened || !shows_more);
        details.truncate(shown);
        let noted = hidden && !details.is_empty();
        if let Some(last) = details.last_mut().filter(|_| noted) {
            let note = fit(&more_follows(total - shown + 1), inner);
            *last = vec![Run::prose(INDENT), Run::of(Role::Dim, note)];
        }
        Said {
            reason,
            details,
            shows_more,
            cut: reason_cut || hidden || clipped,
            noted,
        }
    }

    fn head(
        &self,
        width: usize,
        holds_reason: bool,
        hint: Option<&'static str>,
        colour: Scheme,
    ) -> Line<'static> {
        let mut runs = lead();
        if holds_reason {
            let room = head_room(width, hint.is_some());
            runs.push(bold(fit(&one_line(self.reason), room)));
        }
        if let Some(hint) = hint {
            let gap = width.saturating_sub(text::runs_cells(&runs) + cells(hint) + 1);
            runs.push(Run::prose(" ".repeat(gap)));
            runs.push(Run::of(Role::Dim, hint));
        }
        text::line(&runs, colour)
    }

    fn item_line(
        &self,
        items: &[Item],
        chosen: Option<Item>,
        unsaid: bool,
        colour: Scheme,
    ) -> Line<'static> {
        let mut runs = vec![Run::prose(INDENT)];
        for (at, item) in items.iter().enumerate() {
            if at > 0 {
                runs.push(Run::of(Role::Ghost, " · "));
            }
            let label = match item {
                Item::Show if self.opened => "Show less",
                Item::Show => "Show more",
                Item::Dismiss => "Dismiss",
            };
            let ink = if chosen == Some(*item) {
                Ink::of(Role::Accent).with(Modifier::REVERSED)
            } else {
                Ink::PROSE
            };
            runs.push(Run::new(label, ink));
        }
        if unsaid {
            if !items.is_empty() {
                runs.push(Run::of(Role::Ghost, " · "));
            }
            let words = if items.len() > 1 {
                format!("{} reads all", keymap::named(Action::Pager))
            } else {
                reads_it_whole()
            };
            runs.push(Run::of(Role::Dim, words));
        }
        text::line(&runs, colour)
    }
}

/// What the head leaves the reason, measured beside the longer hint so that
/// Tab moves no line of the card.
fn head_room(width: usize, hinted: bool) -> usize {
    let hint = if hinted {
        cells(TAB_HINT).max(cells(ENTER_HINT)) + 2
    } else {
        0
    };
    width.saturating_sub(text::runs_cells(&lead()) + hint + 1)
}

fn lead() -> Vec<Run> {
    vec![
        Run::new(MARK, Ink::of(Role::Attention).with(Modifier::BOLD)),
        Run::of(Role::Attention, NEEDS_YOU),
        Run::prose("  "),
    ]
}

fn bold(text: impl Into<String>) -> Run {
    Run::new(text.into(), Ink::PROSE.with(Modifier::BOLD))
}

/// The reason and details `row` holds a request with, while it reads *Needs you* for them.
fn raised(row: &MergedSession) -> Option<(&str, Option<&str>)> {
    let meta = &row.info.uniji;
    let resting = matches!(row.info.status(), SessionState::Idle | SessionState::Asleep);
    let request = meta.attention.as_ref().filter(|_| resting)?;
    Some((meta.needs_user.as_deref()?, request.details.as_deref()))
}

impl Shell {
    /// The request the card shows: the open session's, unless dismissed here.
    fn shown_request(&self) -> Option<(&MergedSession, &str, Option<&str>)> {
        let row = self.open()?;
        let (reason, details) = raised(row)?;
        let dismissed = self.attention.dismissed.get(&row.key);
        (dismissed.map(String::as_str) != Some(reason)).then_some((row, reason, details))
    }

    pub(crate) fn request_card(&self) -> Option<Card<'_>> {
        let (row, reason, details) = self.shown_request()?;
        let held = &self.attention;
        Some(Card {
            reason,
            details,
            dismissable: self.dismissable(),
            opened: held.opened.as_deref() == Some(reason),
            chosen: held
                .chosen
                .as_ref()
                .filter(|(on, _)| on == reason && self.docked().is_none())
                .map(|(_, item)| *item),
            refused: held
                .refused
                .get(&row.key)
                .filter(|(on, _)| on == reason)
                .map(|(_, words)| words.as_str()),
        })
    }

    pub(crate) fn dismissable(&self) -> bool {
        self.shown_request()
            .is_some_and(|(row, ..)| !row.last_known && self.reading.dismissable.contains(&row.key))
    }

    /// The card's items, none while an ask holds Tab.
    pub(crate) fn request_items(&self) -> Vec<Item> {
        let card = self.request_card().filter(|_| self.docked().is_none());
        match (card, self.request_room(self.window_area())) {
            (Some(card), Some(room)) => card.items(room),
            _ => Vec::new(),
        }
    }

    pub(crate) fn chosen_request(&self) -> Option<Item> {
        let chosen = self.request_card()?.chosen?;
        self.request_items().contains(&chosen).then_some(chosen)
    }

    /// The first Tab lands on *Dismiss*, wherever it is drawn.
    pub(crate) fn choose_request(&mut self) {
        let items = self.request_items();
        let next = match self.chosen_request() {
            Some(chosen) => items
                .iter()
                .position(|item| *item == chosen)
                .map(|at| items[(at + 1) % items.len()]),
            None => items.last().copied(),
        };
        let reason = self
            .shown_request()
            .map(|(_, reason, _)| reason.to_string());
        self.attention.chosen = reason.zip(next);
    }

    pub(crate) fn put_the_choice_down(&mut self) {
        self.attention.chosen = None;
    }

    pub(crate) fn pick_request(&mut self) {
        match self.chosen_request() {
            Some(Item::Dismiss) => self.dismiss_request(),
            Some(Item::Show) => {
                let reason = self
                    .shown_request()
                    .map(|(_, reason, _)| reason.to_string());
                self.attention.opened = reason
                    .filter(|reason| self.attention.opened.as_deref() != Some(reason.as_str()));
            }
            None => {}
        }
    }

    /// Takes the card down at once, and asks the backend to put the request aside.
    pub(crate) fn dismiss_request(&mut self) {
        let Some((row, reason, _)) = self.shown_request().filter(|_| self.dismissable()) else {
            return;
        };
        let (session, reason) = (row.key.clone(), reason.to_string());
        self.attention.leave();
        self.attention.refused.remove(&session);
        self.attention
            .dismissed
            .insert(session.clone(), reason.clone());
        self.requests
            .push(Request::DismissRequest { session, reason });
    }

    /// Takes the answer to [`Request::DismissRequest`]: a refused one brings the
    /// card back under why.
    pub fn dismissed_request(
        &mut self,
        session: &SessionKey,
        reason: &str,
        answer: Result<(), String>,
    ) {
        let Err(words) = answer else {
            return;
        };
        if self.attention.dismissed.get(session).map(String::as_str) != Some(reason) {
            return;
        }
        self.attention.dismissed.remove(session);
        self.attention.refused.insert(
            session.clone(),
            (reason.to_string(), format!("Not dismissed: {words}")),
        );
    }

    /// Whether the window draws enough of the request to dismiss it unprompted.
    pub(crate) fn request_drawn(&self) -> bool {
        match self.docked() {
            Some(_) => self
                .request_room(self.window_area())
                .is_some_and(|room| room.lines > 0),
            None => self.request_items().contains(&Item::Dismiss),
        }
    }

    /// Forgets what was held for a request its row no longer reads *Needs you* for.
    pub(crate) fn forget_requests_gone(&mut self) {
        let rows = self.reading.rows();
        let holds = |session: &SessionKey, reason: &str| {
            rows.iter()
                .any(|row| row.key == *session && raised(row).map(|(on, _)| on) == Some(reason))
        };
        let held = &mut self.attention;
        held.dismissed
            .retain(|session, reason| holds(session, reason));
        held.refused
            .retain(|session, (reason, _)| holds(session, reason));
        let shown = self
            .shown_request()
            .map(|(_, reason, _)| reason.to_string());
        let held = &mut self.attention;
        if held.chosen.as_ref().map(|(on, _)| on) != shown.as_ref() {
            held.chosen = None;
        }
        if held.opened != shown {
            held.opened = None;
        }
    }

    /// What the request says, where its card in `window` leaves some of it out.
    pub(crate) fn cut_request(&self, window: Rect) -> Option<String> {
        let card = self.request_card().filter(|_| self.docked().is_none())?;
        card.cuts_what_it_says(self.request_room(window)?)
            .then(|| card.whole_text())
    }
}
