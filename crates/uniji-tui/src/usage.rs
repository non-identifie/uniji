//! Usage: the accounts the backends report, read in a view the palette opens.

use std::cell::Cell;
use std::cmp::Ordering;
use std::collections::HashSet;

use crossterm::event::{KeyCode, KeyEvent};
use ratatui::Frame;
use ratatui::layout::{Rect, Size};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;
use uniji_protocol::account::{
    Account, AccountReport, BalanceUnit, UnavailableReason, UsageBalance, UsageLevel, UsageWindow,
};

use crate::capabilities::Capabilities;
use crate::draw::overlay;
use crate::text::{cells, fit};
use crate::theme::Role;
use crate::theme::Scheme;

const MINUTE: u64 = 60_000;
const HOUR: u64 = 60 * MINUTE;
const DAY: u64 = 24 * HOUR;
/// Three missed five-minute refreshes, which is what a throttled source looks like.
const STALE_AFTER: u64 = 15 * MINUTE;
const WIDTH: u16 = 76;
const INDENT: &str = "   ";
const SEPARATOR: &str = " · ";
/// How far over its pace tick a window fills hot, in points of the window.
const HOT: f64 = 5.0;

pub(crate) const HINTS: [(&str, &str); 3] =
    [("up/down", "move"), ("enter", "more"), ("esc", "close")];

/// The accounts worth a card, in the order they arrived: an available report
/// with no window and no balance says nothing.
pub(crate) fn drawn(accounts: Option<&[Account]>) -> Vec<&Account> {
    accounts
        .unwrap_or_default()
        .iter()
        .filter(|account| match &account.report {
            AccountReport::Available { windows, balances } => {
                !windows.is_empty() || !balances.is_empty()
            }
            _ => true,
        })
        .collect()
}

/// The open view: the card the arrows are on, how far a card taller than the
/// view is scrolled, and the cards showing what they fold.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct View {
    selected: usize,
    within: usize,
    unfolded: HashSet<String>,
    /// What the view last drew in, since drawing takes `&self` and the keys
    /// scroll a card by the room it had.
    drew_in: Cell<Size>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Stay,
    Close,
}

impl View {
    /// Up and Down move between the cards, and first through the selected
    /// card where it is taller than the view.
    pub(crate) fn press(&mut self, key: KeyEvent, drawn: &[&Account], now: u64) -> Outcome {
        let last = drawn.len().saturating_sub(1);
        self.selected = self.selected.min(last);
        let hidden = drawn
            .get(self.selected)
            .map_or(0, |account| self.hidden(account, now));
        match key.code {
            KeyCode::Esc => return Outcome::Close,
            KeyCode::Up if self.within > 0 => self.within -= 1,
            KeyCode::Up if self.selected > 0 => {
                self.selected -= 1;
                self.within = 0;
            }
            KeyCode::Down if self.within < hidden => self.within += 1,
            KeyCode::Down if self.selected < last => {
                self.selected += 1;
                self.within = 0;
            }
            KeyCode::Enter => {
                if let Some(account) = drawn.get(self.selected)
                    && !self.unfolded.remove(&account.account_id)
                {
                    self.unfolded.insert(account.account_id.clone());
                }
            }
            _ => {}
        }
        Outcome::Stay
    }

    /// How many of `account`'s lines its card cannot show at once, as last drawn.
    fn hidden(&self, account: &Account, now: u64) -> usize {
        let room = self.drew_in.get();
        if room.height == 0 {
            return 0;
        }
        let card = Card {
            now,
            width: usize::from(room.width),
            colour: Scheme::Off,
        };
        let unfolded = self.unfolded.contains(&account.account_id);
        card.lines(account, true, unfolded)
            .len()
            .saturating_sub(usize::from(room.height))
    }

    pub(crate) fn draw(
        &self,
        frame: &mut Frame,
        body: Rect,
        drawn: &[&Account],
        now: u64,
        capabilities: Capabilities,
    ) {
        let inner = overlay(frame, body, WIDTH, " Usage ");
        self.drew_in.set(inner.as_size());

        let card = Card {
            now,
            width: usize::from(inner.width),
            colour: capabilities.scheme(),
        };
        let selected = self.selected.min(drawn.len().saturating_sub(1));
        let room = usize::from(inner.height);
        let mut lines = Vec::new();
        let mut scrolled = 0;
        for (at, account) in drawn.iter().enumerate() {
            if at > 0 {
                lines.push(Line::default());
            }
            let starts = lines.len();
            let unfolded = self.unfolded.contains(&account.account_id);
            lines.extend(card.lines(account, at == selected, unfolded));
            if at == selected {
                let tall = lines.len() - starts;
                scrolled = if tall > room {
                    starts + self.within.min(tall - room)
                } else {
                    lines.len().saturating_sub(room)
                };
            }
        }
        let scrolled = u16::try_from(scrolled).unwrap_or(u16::MAX);
        frame.render_widget(Paragraph::new(lines).scroll((scrolled, 0)), inner);
    }
}

struct Card {
    now: u64,
    width: usize,
    colour: Scheme,
}

impl Card {
    fn lines(&self, account: &Account, selected: bool, unfolded: bool) -> Vec<Line<'static>> {
        let mut lines = vec![self.header(account, selected)];
        if let Some((word, why)) = no_report(account) {
            lines.push(Line::from(format!("{INDENT}{word}")));
            let room = self.width.saturating_sub(INDENT.len() + 1);
            lines.extend(
                wrapped(&why, room).into_iter().map(|line| {
                    Line::styled(format!("{INDENT}{line}"), Role::Dim.style(self.colour))
                }),
            );
            return lines;
        }
        let (shown, folded) = partitioned(account, self.now);
        for window in shown {
            lines.extend(self.window(window));
        }
        let balances = balances(account);
        let count = folded.len() + balances.len();
        if count == 0 {
            return lines;
        }
        lines.push(Line::styled(
            format!("{INDENT}{count} more"),
            Role::Dim.style(self.colour),
        ));
        if unfolded {
            for window in folded {
                lines.extend(self.window(window));
            }
            for balance in balances {
                lines.push(self.balance(balance));
            }
        }
        lines
    }

    fn header(&self, account: &Account, selected: bool) -> Line<'static> {
        let (age, stale) = freshness(account.observed_at, self.now);
        let age_role = if stale { Role::Attention } else { Role::Faint };
        let plan = account
            .plan
            .as_ref()
            .map(|plan| format!("{SEPARATOR}{plan}"))
            .unwrap_or_default();
        let room = self.width.saturating_sub(2 + cells(&age) + 2);
        let name = fit(&account.provider_name, room);
        let plan = fit(&plan, room.saturating_sub(cells(&name)));
        let gap = self
            .width
            .saturating_sub(2 + cells(&name) + cells(&plan) + cells(&age) + 1);
        let mut written = Style::new().add_modifier(Modifier::BOLD);
        if selected {
            written = written.patch(Role::Accent.style(self.colour));
        }
        Line::from(vec![
            Span::styled(
                if selected { "›" } else { " " },
                Role::Accent.style(self.colour),
            ),
            Span::raw(" "),
            Span::styled(name, written),
            Span::styled(plan, Role::Dim.style(self.colour)),
            Span::raw(" ".repeat(gap)),
            Span::styled(age, age_role.style(self.colour)),
            Span::raw(" "),
        ])
    }

    /// The name and level beside the value, over the bar and the reset.
    fn window(&self, window: &UsageWindow) -> [Line<'static>; 2] {
        let full = is_full(window);
        let reset = reset_words(window, self.now).unwrap_or_default();
        let (name, level, value) = if full {
            (format!("{} full", window.label), None, reset.clone())
        } else {
            let pace = pace(window, self.now).map(|(_, words)| words);
            let value = [Some(share(window.used_pct)), pace]
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
                .join(SEPARATOR);
            (window.label.clone(), level_word(window.level), value)
        };
        let first = self.ends(&name, level, &value);

        let room = self.width.saturating_sub(INDENT.len() + 1);
        let trailing = if full || reset.is_empty() {
            String::new()
        } else {
            format!("  {reset}")
        };
        let (bar_width, trailing) = if room > cells(&trailing) + 10 {
            (room - cells(&trailing), trailing)
        } else {
            (room, String::new())
        };
        let mut second = vec![Span::raw(INDENT)];
        second.extend(self.bar(window, bar_width));
        second.push(Span::styled(trailing, Role::Faint.style(self.colour)));
        [first, Line::from(second)]
    }

    fn balance(&self, balance: &UsageBalance) -> Line<'static> {
        self.ends(
            &balance.label,
            level_word(balance.level),
            &balance_words(balance),
        )
    }

    /// `name` and its level word at the indent, `value` one cell short of the end.
    fn ends(&self, name: &str, level: Option<&'static str>, value: &str) -> Line<'static> {
        let level = level.map(|word| format!("  {word}")).unwrap_or_default();
        let value = fit(value, self.width.saturating_sub(INDENT.len() + 3));
        let room = self
            .width
            .saturating_sub(INDENT.len() + cells(&value) + 3 + cells(&level));
        let name = fit(name, room);
        let gap = self
            .width
            .saturating_sub(INDENT.len() + cells(&name) + cells(&level) + cells(&value) + 1);
        Line::from(vec![
            Span::raw(INDENT),
            Span::raw(name),
            Span::styled(level, Role::Attention.style(self.colour)),
            Span::raw(" ".repeat(gap)),
            Span::raw(value),
            Span::raw(" "),
        ])
    }

    /// Used as a share of the bar, with a tick where linear pace would put it;
    /// a full window draws its wait instead: what is gone of it, then a hairline.
    fn bar(&self, window: &UsageWindow, width: usize) -> Vec<Span<'static>> {
        let expected = expected_pct(window, self.now);
        if is_full(window) {
            let gone = share_of(expected.unwrap_or(100.0), width);
            let faint = Role::Faint.style(self.colour);
            return vec![
                Span::styled("━".repeat(gone), faint),
                Span::styled("─".repeat(width - gone), faint),
            ];
        }
        let filled = share_of(window.used_pct.unwrap_or_default(), width);
        let tick = expected.map(|expected| share_of(expected, width).min(width.saturating_sub(1)));
        let over = pace(window, self.now).map(|(gap, _)| gap <= -HOT);
        let hot = over.unwrap_or(level_word(window.level).is_some());
        let fill = if hot { Role::Attention } else { Role::Dim };
        let (before, after) = match tick {
            Some(tick) => (tick, width - tick - 1),
            None => (width, 0),
        };
        let mut spans = track(filled.min(before), before, fill, self.colour);
        if tick.is_some() {
            spans.push(Span::raw("│"));
            spans.extend(track(
                filled.saturating_sub(before + 1),
                after,
                fill,
                self.colour,
            ));
        }
        spans
    }
}

fn track(filled: usize, width: usize, fill: Role, colour: Scheme) -> Vec<Span<'static>> {
    let filled = filled.min(width);
    vec![
        Span::styled("█".repeat(filled), fill.style(colour)),
        Span::styled("░".repeat(width - filled), Role::Ghost.style(colour)),
    ]
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss,
    reason = "a share clamped to 0..=100 of a width in cells"
)]
fn share_of(percent: f64, width: usize) -> usize {
    let percent = if percent.is_finite() { percent } else { 0.0 };
    ((percent.clamp(0.0, 100.0) / 100.0) * width as f64).round() as usize
}

#[expect(
    clippy::cast_precision_loss,
    reason = "a span in milliseconds stays far under 2^53"
)]
fn float(ms: u64) -> f64 {
    ms as f64
}

/// A primary window at the limit, which only waits for its reset.
fn is_full(window: &UsageWindow) -> bool {
    window.primary && window.used_pct.is_some_and(|used| used >= 100.0)
}

/// A whole percentage, but two decimals cut rather than rounded from 99.5, so
/// only 100 reads as full.
fn share(used: Option<f64>) -> String {
    let Some(used) = used.filter(|used| used.is_finite()) else {
        return "—".to_string();
    };
    if (99.5..100.0).contains(&used) {
        return format!("{:.2}%", (used * 100.0).floor() / 100.0);
    }
    format!("{used:.0}%")
}

/// Where usage would sit if spent evenly across the window, which needs its
/// length and its reset.
fn expected_pct(window: &UsageWindow, now: u64) -> Option<f64> {
    let duration = window.duration.filter(|duration| *duration > 0)?;
    let resets = window.resets_at?;
    let left = float(resets) - float(now);
    Some((100.0 * (1.0 - left / float(duration))).clamp(0.0, 100.0))
}

/// The gap to the pace tick in points of the window, spare when positive,
/// and its words.
fn pace(window: &UsageWindow, now: u64) -> Option<(f64, String)> {
    let used = window.used_pct.filter(|used| used.is_finite())?;
    let expected = expected_pct(window, now)?;
    let duration = window.duration?;
    let gap = expected - used;
    if gap.abs() < 1.0 {
        return Some((gap, "on pace".to_string()));
    }
    let span = span(gap.abs() / 100.0 * float(duration));
    let side = if gap > 0.0 { "spare" } else { "over" };
    Some((gap, format!("{span} {side}")))
}

/// Usage over an even pace, 1 being even. The floor keeps a window that just
/// started from reading as fast.
fn burn_rate(window: &UsageWindow, now: u64) -> Option<f64> {
    let used = window.used_pct.filter(|used| used.is_finite())?;
    Some(used / expected_pct(window, now)?.max(10.0))
}

/// Under an hour in minutes, never zero; under a day in hours; else in days.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a span clamped to a few years in hours"
)]
fn span(ms: f64) -> String {
    let hours = if ms.is_finite() {
        (ms / float(HOUR)).clamp(0.0, 1e6)
    } else {
        0.0
    };
    if hours < 1.0 {
        format!("{}m", ((hours * 60.0).round() as u64).max(1))
    } else if hours < 24.0 {
        format!("{}h", hours.round() as u64)
    } else {
        format!("{}d", (hours / 24.0).round() as u64)
    }
}

/// `minutes` in the first `most` units that read more than zero, each rounded down.
fn compact(minutes: u64, units: &[(u64, char)], most: usize) -> String {
    let mut left = minutes;
    let mut pieces = Vec::new();
    for (unit, letter) in units {
        let count = left / unit;
        if pieces.len() == most || count == 0 {
            continue;
        }
        pieces.push(format!("{count}{letter}"));
        left -= count * unit;
    }
    if pieces.is_empty() {
        let letter = units.last().map_or('m', |(_, letter)| *letter);
        return format!("0{letter}");
    }
    pieces.join(" ")
}

/// The time left before the reset, never a clock: the client reads no time zone.
fn reset_words(window: &UsageWindow, now: u64) -> Option<String> {
    let left = window.resets_at?.saturating_sub(now);
    if left == 0 {
        return Some("resets now".to_string());
    }
    Some(format!("resets in {}", time_left(left)))
}

pub(crate) fn time_left(left: u64) -> String {
    let units: &[(u64, char)] = if left < DAY {
        &[(60, 'h'), (1, 'm')]
    } else {
        &[(1_440, 'd'), (60, 'h')]
    };
    compact(left.div_ceil(MINUTE), units, 2)
}

/// The reading's age, and whether it is stale.
fn freshness(observed_at: u64, now: u64) -> (String, bool) {
    let elapsed = now.saturating_sub(observed_at);
    let age = compact(
        elapsed / MINUTE,
        &[(10_080, 'w'), (1_440, 'd'), (60, 'h'), (1, 'm')],
        1,
    );
    if elapsed >= STALE_AFTER {
        (format!("stale · {age}"), true)
    } else if elapsed < MINUTE {
        ("now".to_string(), false)
    } else {
        (format!("{age} ago"), false)
    }
}

fn level_word(level: UsageLevel) -> Option<&'static str> {
    match level {
        UsageLevel::Warning => Some("near limit"),
        UsageLevel::Critical => Some("almost out"),
        _ => None,
    }
}

fn level_rank(level: UsageLevel) -> u8 {
    match level {
        UsageLevel::Warning => 1,
        UsageLevel::Critical => 2,
        _ => 0,
    }
}

/// What is used of the limit; a source that counts only what remains reads as left.
fn balance_words(balance: &UsageBalance) -> String {
    let unit = &balance.unit;
    let of_limit = |part: f64| match balance.limit {
        Some(limit) => format!(
            "{} of {}",
            amount(part, unit, false),
            amount(limit, unit, true)
        ),
        None => amount(part, unit, true),
    };
    match (balance.used, balance.remaining) {
        (Some(used), _) => of_limit(used),
        (None, Some(remaining)) => format!("{} left", of_limit(remaining)),
        (None, None) => "—".to_string(),
    }
}

fn amount(value: f64, unit: &BalanceUnit, named: bool) -> String {
    if *unit == BalanceUnit::Usd {
        return format!("${value:.2}");
    }
    let tenths = (value * 10.0).round() / 10.0;
    let number = if tenths.fract() == 0.0 {
        format!("{tenths:.0}")
    } else {
        format!("{tenths:.1}")
    };
    if !named {
        return number;
    }
    match unit {
        BalanceUnit::Credits => format!("{number} credits"),
        BalanceUnit::Requests => format!("{number} requests"),
        BalanceUnit::Tokens => format!("{number} tokens"),
        BalanceUnit::Other(name) => format!("{number} {name}"),
        _ => number,
    }
}

/// What to say in place of a reading, and what to do about it.
fn no_report(account: &Account) -> Option<(String, String)> {
    let provider = &account.provider_name;
    let said = match &account.report {
        AccountReport::Available { .. } => return None,
        AccountReport::Unavailable { reason } => match reason {
            UnavailableReason::Expired => (
                "Login expired",
                format!("Sign in to {provider} again on the server's machine to read this plan."),
            ),
            UnavailableReason::Rejected => (
                "Login rejected",
                format!("Sign in to {provider} again on the server's machine."),
            ),
            UnavailableReason::NoQuota => (
                "No plan limits",
                "This account has no plan limits to report.".to_string(),
            ),
            UnavailableReason::Other(reason) => ("Unavailable", reason.clone()),
            _ => (
                "Unavailable",
                "This version of uniji cannot read why.".to_string(),
            ),
        },
        AccountReport::Error { message } => ("Could not read usage", message.clone()),
        _ => (
            "Unreadable report",
            "This version of uniji cannot read it.".to_string(),
        ),
    };
    Some((said.0.to_string(), said.1))
}

fn windows(account: &Account) -> &[UsageWindow] {
    match &account.report {
        AccountReport::Available { windows, .. } => windows,
        _ => &[],
    }
}

fn balances(account: &Account) -> &[UsageBalance] {
    match &account.report {
        AccountReport::Available { balances, .. } => balances,
        _ => &[],
    }
}

/// With two full, the later reset is the wait; an unknown reset is later than any.
fn full_window(account: &Account) -> Option<&UsageWindow> {
    windows(account)
        .iter()
        .filter(|window| is_full(window))
        .max_by_key(|window| window.resets_at.unwrap_or(u64::MAX))
}

/// The source's highest level first, then the fastest rate against an even
/// pace, then the highest share where no pace can be read.
fn tighter(a: &UsageWindow, b: &UsageWindow, now: u64) -> Ordering {
    let key = |window: &UsageWindow| {
        let rank = level_rank(window.level);
        match burn_rate(window, now) {
            Some(rate) => (rank, 1, rate),
            None => (rank, 0, window.used_pct.unwrap_or(-1.0)),
        }
    };
    let (a, b) = (key(a), key(b));
    b.0.cmp(&a.0).then(b.1.cmp(&a.1)).then(b.2.total_cmp(&a.2))
}

fn shortest_first(windows: &[UsageWindow]) -> Vec<&UsageWindow> {
    let mut ordered: Vec<&UsageWindow> = windows.iter().collect();
    ordered.sort_by_key(|window| {
        window
            .duration
            .filter(|duration| *duration > 0)
            .unwrap_or(u64::MAX)
    });
    ordered
}

fn is_unused(window: &UsageWindow, now: u64) -> bool {
    window.used_pct == Some(0.0) && window.resets_at.is_none_or(|resets| resets <= now)
}

/// The windows a card shows and those it folds, each shortest first. The tightest never folds,
/// and with nothing used the shortest stands for the rest.
fn partitioned(account: &Account, now: u64) -> (Vec<&UsageWindow>, Vec<&UsageWindow>) {
    let ordered = shortest_first(windows(account));
    if let Some(full) = full_window(account) {
        return ordered.into_iter().partition(|window| window.id == full.id);
    }
    let kept = if ordered.iter().all(|window| is_unused(window, now)) {
        ordered.first().copied()
    } else if ordered.iter().any(|window| window.primary) {
        ordered.iter().copied().min_by(|a, b| tighter(a, b, now))
    } else {
        None
    }
    .map(|window| &window.id);
    ordered
        .into_iter()
        .partition(|window| !is_unused(window, now) || Some(&window.id) == kept)
}

fn wrapped(text: &str, room: usize) -> Vec<String> {
    let mut lines: Vec<String> = Vec::new();
    let mut line = String::new();
    for word in text.split_whitespace() {
        let wider = cells(&line) + usize::from(!line.is_empty()) + cells(word);
        if !line.is_empty() && wider > room {
            lines.push(std::mem::take(&mut line));
        }
        if !line.is_empty() {
            line.push(' ');
        }
        line.push_str(word);
    }
    if !line.is_empty() || lines.is_empty() {
        lines.push(line);
    }
    lines.into_iter().map(|line| fit(&line, room)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn window(used: Option<f64>, duration: Option<u64>, resets_at: Option<u64>) -> UsageWindow {
        UsageWindow {
            id: "5h".into(),
            label: "Session".into(),
            short_label: None,
            primary: true,
            used_pct: used,
            duration,
            resets_at,
            runs_out_at: None,
            level: UsageLevel::Normal,
        }
    }

    #[test]
    fn only_a_hundred_reads_as_full() {
        assert_eq!(share(Some(48.0)), "48%");
        assert_eq!(share(Some(99.4)), "99%");
        assert_eq!(share(Some(99.76)), "99.76%");
        assert_eq!(share(Some(99.999)), "99.99%");
        assert_eq!(share(Some(100.0)), "100%");
        assert_eq!(share(None), "—");
        assert_eq!(share(Some(f64::NAN)), "—");
    }

    #[test]
    fn pace_is_read_from_the_length_and_the_reset() {
        let now = 1_000 * DAY;
        let words = |window: &UsageWindow| pace(window, now).map(|(_, words)| words);
        let half_gone = window(Some(30.0), Some(10 * HOUR), Some(now + 5 * HOUR));
        assert_eq!(words(&half_gone).as_deref(), Some("2h spare"));
        let over = window(Some(70.0), Some(10 * HOUR), Some(now + 5 * HOUR));
        assert_eq!(words(&over).as_deref(), Some("2h over"));
        let even = window(Some(50.4), Some(10 * HOUR), Some(now + 5 * HOUR));
        assert_eq!(words(&even).as_deref(), Some("on pace"));
        for unknown in [
            window(Some(50.0), None, Some(now)),
            window(Some(50.0), Some(HOUR), None),
            window(None, Some(HOUR), Some(now)),
        ] {
            assert_eq!(pace(&unknown, now), None);
        }
    }

    #[test]
    fn a_span_reads_in_its_largest_unit() {
        assert_eq!(span(10.0), "1m");
        assert_eq!(span(float(49 * MINUTE)), "49m");
        assert_eq!(span(float(16 * HOUR)), "16h");
        assert_eq!(span(float(3 * DAY)), "3d");
        assert_eq!(span(f64::INFINITY), "1m");
    }

    #[test]
    fn a_reset_reads_as_the_time_left() {
        let now = 1_000 * DAY;
        let words = |left| reset_words(&window(Some(1.0), None, Some(now + left)), now);
        assert_eq!(
            words(2 * HOUR + 49 * MINUTE).as_deref(),
            Some("resets in 2h 49m")
        );
        assert_eq!(words(30_000).as_deref(), Some("resets in 1m"));
        assert_eq!(words(3 * HOUR).as_deref(), Some("resets in 3h"));
        assert_eq!(
            words(3 * DAY + 4 * HOUR).as_deref(),
            Some("resets in 3d 4h")
        );
        assert_eq!(
            reset_words(&window(None, None, Some(now - 1)), now).as_deref(),
            Some("resets now")
        );
        assert_eq!(reset_words(&window(None, None, None), now), None);
    }

    #[test]
    fn a_reading_older_than_fifteen_minutes_is_stale() {
        let now = 1_000 * DAY;
        assert_eq!(freshness(now - 30_000, now), ("now".to_string(), false));
        assert_eq!(
            freshness(now - 2 * MINUTE, now),
            ("2m ago".to_string(), false)
        );
        assert_eq!(
            freshness(now - 47 * MINUTE, now),
            ("stale · 47m".to_string(), true)
        );
        assert_eq!(freshness(now + MINUTE, now), ("now".to_string(), false));
    }

    #[test]
    fn a_balance_reads_as_its_amount_of_its_limit() {
        let balance = |unit, used, limit| UsageBalance {
            id: "b".into(),
            label: "Extra usage".into(),
            unit,
            used,
            remaining: None,
            limit,
            resets_at: None,
            level: UsageLevel::Normal,
        };
        assert_eq!(
            balance_words(&balance(BalanceUnit::Usd, Some(3.2), Some(50.0))),
            "$3.20 of $50.00"
        );
        assert_eq!(
            balance_words(&balance(BalanceUnit::Credits, Some(12.25), None)),
            "12.3 credits"
        );
        assert_eq!(
            balance_words(&balance(BalanceUnit::Tokens, Some(400.0), Some(1000.0))),
            "400 of 1000 tokens"
        );
        assert_eq!(
            balance_words(&balance(
                BalanceUnit::Other("minutes".into()),
                Some(5.0),
                None
            )),
            "5 minutes"
        );
        assert_eq!(balance_words(&balance(BalanceUnit::Usd, None, None)), "—");

        let left = |remaining, limit| UsageBalance {
            remaining: Some(remaining),
            ..balance(BalanceUnit::Credits, None, limit)
        };
        assert_eq!(balance_words(&left(46.8, None)), "46.8 credits left");
        assert_eq!(
            balance_words(&left(40.0, Some(50.0))),
            "40 of 50 credits left"
        );
    }

    const NOW: u64 = 1_000 * DAY;

    fn named(id: &str, used: Option<f64>, hours: u64, left: u64) -> UsageWindow {
        UsageWindow {
            id: id.into(),
            primary: false,
            ..window(
                used,
                (hours > 0).then_some(hours * HOUR),
                (left > 0).then(|| NOW + left * HOUR),
            )
        }
    }

    /// The ids `partitioned` shows, then those it folds.
    fn split(windows: Vec<UsageWindow>) -> (Vec<String>, Vec<String>) {
        let account = Account {
            report: AccountReport::Available {
                windows,
                balances: Vec::new(),
            },
            ..serde_json::from_value(serde_json::json!({
                "accountId": "a", "provider": "example", "providerName": "Example",
                "agents": ["example"], "login": null, "plan": null, "observedAt": NOW,
                "report": {"status": "available", "windows": [], "balances": []},
            }))
            .expect("an account decodes")
        };
        let (shown, folded) = partitioned(&account, NOW);
        let ids = |windows: Vec<&UsageWindow>| {
            windows
                .iter()
                .map(|window| window.id.clone())
                .collect::<Vec<_>>()
        };
        (ids(shown), ids(folded))
    }

    #[test]
    fn windows_run_shortest_first_whatever_their_usage() {
        for (session, weekly) in [(1.0, 99.0), (99.0, 1.0)] {
            let (shown, folded) = split(vec![
                named("none", Some(50.0), 0, 0),
                named("weekly", Some(weekly), 168, 48),
                named("opus", Some(50.0), 168, 48),
                named("five", Some(session), 5, 2),
            ]);
            assert_eq!(shown, ["five", "weekly", "opus", "none"]);
            assert!(folded.is_empty(), "{folded:?}");
        }
        let zero = UsageWindow {
            duration: Some(0),
            ..named("zero", Some(5.0), 0, 0)
        };
        let (shown, _) = split(vec![zero, named("weekly", Some(5.0), 168, 48)]);
        assert_eq!(shown, ["weekly", "zero"]);
    }

    #[test]
    fn only_an_unused_window_folds() {
        let primary = |window: UsageWindow| UsageWindow {
            primary: true,
            ..window
        };
        let past = UsageWindow {
            resets_at: Some(NOW - 1),
            ..named("past", Some(0.0), 168, 0)
        };
        let (shown, folded) = split(vec![
            primary(named("idle_week", Some(0.0), 168, 0)),
            primary(named("idle_session", Some(0.0), 5, 0)),
            named("used", Some(3.0), 168, 0),
            named("running", Some(0.0), 168, 48),
            named("unknown", None, 168, 0),
            past,
            primary(named("main", Some(90.0), 168, 48)),
        ]);
        assert_eq!(shown, ["used", "running", "unknown", "main"]);
        assert_eq!(folded, ["idle_session", "idle_week", "past"]);

        let raised = UsageWindow {
            level: UsageLevel::Warning,
            ..primary(named("raised", Some(0.0), 168, 0))
        };
        let (shown, _) = split(vec![raised, named("five", Some(20.0), 5, 2)]);
        assert_eq!(shown, ["five", "raised"], "the tightest never folds");
    }

    #[test]
    fn the_tightest_window_is_the_fastest_judged_from_a_tenth_passed() {
        let passed = |id, used, length: u64, percent: u64| UsageWindow {
            resets_at: Some(NOW + length * HOUR / 100 * (100 - percent)),
            ..named(id, Some(used), length, 0)
        };
        let weekly = passed("weekly", 17.0, 168, 30);
        for (used, percent, first) in [
            (1.2, 14, Ordering::Greater),
            (2.0, 1, Ordering::Greater),
            (15.0, 5, Ordering::Less),
            (60.0, 50, Ordering::Less),
        ] {
            let session = passed("session", used, 5, percent);
            assert_eq!(
                tighter(&session, &weekly, NOW),
                first,
                "{used}% at {percent}%"
            );
        }
    }

    #[test]
    fn an_account_with_nothing_used_shows_its_shortest_window() {
        for primary in [true, false] {
            let idle = |id, hours| UsageWindow {
                primary,
                ..named(id, Some(0.0), hours, 0)
            };
            let (shown, folded) = split(vec![idle("weekly", 168), idle("five", 5)]);
            assert_eq!(shown, ["five"], "primary {primary}");
            assert_eq!(folded, ["weekly"], "primary {primary}");
        }

        let past = UsageWindow {
            primary: true,
            resets_at: Some(NOW - 1),
            ..named("weekly", Some(0.0), 168, 0)
        };
        let (shown, _) = split(vec![past, named("five", Some(0.0), 5, 0)]);
        assert_eq!(
            shown,
            ["five"],
            "a reset already past gives no pace to lead by"
        );
    }

    #[test]
    fn a_full_account_shows_its_full_window_alone() {
        let full = UsageWindow {
            primary: true,
            ..named("five", Some(100.0), 5, 2)
        };
        let (shown, folded) = split(vec![
            named("opus", Some(40.0), 168, 48),
            named("day", Some(92.0), 24, 3),
            full,
        ]);
        assert_eq!(shown, ["five"]);
        assert_eq!(folded, ["day", "opus"]);
    }

    #[test]
    fn a_text_wraps_at_its_spaces() {
        assert_eq!(
            wrapped("Sign in to Example again on the host.", 16),
            ["Sign in to", "Example again on", "the host."]
        );
        assert_eq!(wrapped("", 10), [""]);
        assert_eq!(wrapped("unbreakable", 5), ["unbr…"]);
    }
}
