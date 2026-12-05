//! Mode, model and thinking level: three of the open session's options, each
//! set from a chooser the palette opens, and named in the footer.
//!
//! Which option is which is read from its category, the first option of each
//! in the order declared. A select of one choice is named and never offered,
//! since no set would apply.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::Frame;
use ratatui::layout::{Position, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Clear, Paragraph};
use uniji_protocol::session_options::{
    self, SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory, SessionConfigSelect,
    SessionConfigSelectOption, SessionConfigSelectOptions,
};

use crate::capabilities::Capabilities;
use crate::keymap::Action;
use crate::text;
use crate::theme::Scheme;
use crate::theme::{self, Role};

const WIDTH: u16 = 60;

/// The keys the footer hints while a chooser is open.
pub(crate) const HINTS: [(&str, &str); 3] =
    [("up/down", "move"), ("enter", "set"), ("esc", "close")];

/// One of the three options the client sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Control {
    Mode,
    Model,
    Level,
}

impl Control {
    /// In the order the footer names them.
    const ALL: [Self; 3] = [Self::Mode, Self::Model, Self::Level];

    pub(crate) fn of(action: Action) -> Option<Self> {
        match action {
            Action::Mode => Some(Self::Mode),
            Action::Model => Some(Self::Model),
            Action::ThinkingLevel => Some(Self::Level),
            _ => None,
        }
    }

    pub(crate) fn action(self) -> Action {
        match self {
            Self::Mode => Action::Mode,
            Self::Model => Action::Model,
            Self::Level => Action::ThinkingLevel,
        }
    }

    fn category(self) -> SessionConfigOptionCategory {
        match self {
            Self::Mode => SessionConfigOptionCategory::Mode,
            Self::Model => SessionConfigOptionCategory::Model,
            Self::Level => SessionConfigOptionCategory::ThoughtLevel,
        }
    }

    fn select(
        self,
        options: &[SessionConfigOption],
    ) -> Option<(&SessionConfigOption, &SessionConfigSelect)> {
        let option = options.iter().find(|option| {
            option.category.as_ref() == Some(&self.category())
                && matches!(option.kind, SessionConfigKind::Select(_))
        })?;
        match &option.kind {
            SessionConfigKind::Select(select) => Some((option, select)),
            _ => None,
        }
    }

    /// The option's id and the choice after its current one, in declared order,
    /// the first after the last; `None` where it is not settable.
    pub(crate) fn next(self, options: &[SessionConfigOption]) -> Option<(String, String)> {
        if !self.settable(options) {
            return None;
        }
        let (option, select) = self.select(options)?;
        let listed = choices(select);
        let current = listed
            .iter()
            .position(|(_, choice)| choice.value == select.current_value);
        let next = current.map_or(0, |at| (at + 1) % listed.len());
        let (_, choice) = listed.get(next)?;
        Some((option.config_id.0.to_string(), choice.value.0.to_string()))
    }

    /// Whether the palette offers to set it: the session can change it, and lists more
    /// than one choice.
    pub(crate) fn settable(self, options: &[SessionConfigOption]) -> bool {
        self.select(options).is_some_and(|(option, select)| {
            !session_options::is_read_only(option) && choices(select).len() > 1
        })
    }
}

/// How far a mode lets the agent act without asking, by the id its agent
/// reports; an id not listed asks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Risk {
    Guarded,
    Asks,
    Edits,
    Unguarded,
}

impl Risk {
    pub(crate) fn of(mode: &str) -> Self {
        match mode {
            "plan" | "read-only" => Self::Guarded,
            "acceptEdits" | "workspace-write" | "auto" => Self::Edits,
            "bypassPermissions" | "full-access" | "yolo" | "agent-full-access" => Self::Unguarded,
            _ => Self::Asks,
        }
    }

    pub(crate) const fn role(self) -> Option<Role> {
        match self {
            Self::Guarded => Some(Role::Added),
            Self::Asks => None,
            Self::Edits => Some(Role::Attention),
            Self::Unguarded => Some(Role::Failure),
        }
    }
}

/// A control's current choice as the footer names it, and the role it is drawn in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Named {
    pub(crate) words: String,
    pub(crate) role: Option<Role>,
}

/// Each control's current choice as the footer names it, in order: the mode
/// coloured by its risk, the others muted.
pub(crate) fn named(options: &[SessionConfigOption]) -> Vec<Named> {
    Control::ALL
        .iter()
        .filter_map(|control| control.select(options).map(|found| (*control, found)))
        .map(|(control, (_, select))| {
            let current = choices(select)
                .into_iter()
                .find(|(_, choice)| choice.value == select.current_value)
                .map_or_else(
                    || select.current_value.0.to_string(),
                    |(_, choice)| choice.name.clone(),
                );
            let role = match control {
                Control::Mode => Risk::of(&select.current_value.0).role(),
                Control::Model | Control::Level => Some(Role::Dim),
            };
            Named {
                words: text::one_line(&current),
                role,
            }
        })
        .collect()
}

const SEPARATOR: &str = " · ";

/// The names that fit whole in a footer `width` wide beside the first of
/// `hints`, the palette's: the last given way first.
pub(crate) fn fitting(mut named: Vec<Named>, hints: &[(String, &str)], width: usize) -> Vec<Named> {
    let first = hints.first().map_or(0, |(key, word)| {
        text::cells(key) + 1 + text::cells(word) + 2
    });
    let room = width.saturating_sub(first);
    while cells(&named) > room {
        named.pop();
    }
    named
}

pub(crate) fn cells(named: &[Named]) -> usize {
    let separators = named.len().saturating_sub(1) * text::cells(SEPARATOR);
    named
        .iter()
        .map(|name| text::cells(&name.words))
        .sum::<usize>()
        + separators
}

pub(crate) fn spans(named: &[Named], colour: Scheme) -> Vec<Span<'static>> {
    let mut spans = Vec::new();
    for (at, name) in named.iter().enumerate() {
        if at > 0 {
            spans.push(Span::styled(SEPARATOR, Role::Ghost.style(colour)));
        }
        let style = name.role.map_or_else(Style::new, |role| role.style(colour));
        spans.push(Span::styled(name.words.clone(), style));
    }
    spans
}

/// Every choice in declared order, across groups, each beside its group's name.
fn choices(select: &SessionConfigSelect) -> Vec<(Option<&str>, &SessionConfigSelectOption)> {
    match &select.options {
        SessionConfigSelectOptions::Ungrouped(choices) => {
            choices.iter().map(|choice| (None, choice)).collect()
        }
        SessionConfigSelectOptions::Grouped(groups) => groups
            .iter()
            .flat_map(|group| {
                group
                    .options
                    .iter()
                    .map(|choice| (Some(group.name.as_str()), choice))
            })
            .collect(),
        _ => Vec::new(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Choice {
    value: String,
    name: String,
    group: Option<String>,
    current: bool,
    recommended: bool,
}

/// What a press in a chooser comes to.
pub(crate) enum Outcome {
    Stay,
    Close,
    /// Set the option named first to the value named second.
    Set(String, String),
}

/// An open chooser: one option's choices, narrowed by what is typed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Chooser {
    pub(crate) control: Control,
    config_id: String,
    title: String,
    choices: Vec<Choice>,
    query: String,
    selected: usize,
}

impl Chooser {
    /// `None` where `control` is not settable on `options`. The current choice
    /// is selected.
    pub(crate) fn open(control: Control, options: &[SessionConfigOption]) -> Option<Self> {
        let mut chooser = Self::over(control, options)?;
        chooser.selected = chooser
            .choices
            .iter()
            .position(|choice| choice.current)
            .unwrap_or_default();
        Some(chooser)
    }

    fn over(control: Control, options: &[SessionConfigOption]) -> Option<Self> {
        if !control.settable(options) {
            return None;
        }
        let (option, select) = control.select(options)?;
        let choices = choices(select)
            .into_iter()
            .map(|(group, choice)| Choice {
                value: choice.value.0.to_string(),
                name: text::one_line(&choice.name),
                group: group.map(text::one_line),
                current: choice.value == select.current_value,
                recommended: session_options::is_recommended(choice),
            })
            .collect();
        Some(Self {
            control,
            config_id: option.config_id.0.to_string(),
            title: text::one_line(&option.name),
            choices,
            query: String::new(),
            selected: 0,
        })
    }

    /// The chooser over `options` as they now stand, keeping what was typed
    /// and the choice selected; `None` once its control is not settable.
    pub(crate) fn reread(&self, options: &[SessionConfigOption]) -> Option<Self> {
        let mut chooser = Self::over(self.control, options)?;
        chooser.query.clone_from(&self.query);
        let held = self
            .matches()
            .get(self.selected)
            .map(|choice| choice.value.clone());
        chooser.selected = chooser
            .matches()
            .iter()
            .position(|choice| Some(&choice.value) == held.as_ref())
            .unwrap_or_default();
        Some(chooser)
    }

    fn matches(&self) -> Vec<&Choice> {
        let query = self.query.to_lowercase();
        self.choices
            .iter()
            .filter(|choice| choice.name.to_lowercase().contains(&query))
            .collect()
    }

    pub(crate) fn press(&mut self, key: KeyEvent) -> Outcome {
        let typing = key.modifiers.difference(KeyModifiers::SHIFT).is_empty();
        match key.code {
            KeyCode::Esc => return Outcome::Close,
            KeyCode::Enter => {
                return self
                    .matches()
                    .get(self.selected)
                    .map_or(Outcome::Stay, |choice| {
                        Outcome::Set(self.config_id.clone(), choice.value.clone())
                    });
            }
            KeyCode::Up => self.selected = self.selected.saturating_sub(1),
            KeyCode::Down => {
                let last = self.matches().len().saturating_sub(1);
                self.selected = (self.selected + 1).min(last);
            }
            KeyCode::Backspace => {
                self.query.pop();
                self.selected = 0;
            }
            KeyCode::Char(typed) if typing => {
                self.query.push(typed);
                self.selected = 0;
            }
            _ => {}
        }
        Outcome::Stay
    }

    /// Drawn over `body` as the palette is, a group's name over its first
    /// choice, and the selected choice kept in view.
    pub(crate) fn draw(&self, frame: &mut Frame, body: Rect, capabilities: Capabilities) {
        let colour = capabilities.scheme();
        let matches = self.matches();
        let mut rows: Vec<Result<&Choice, &str>> = Vec::new();
        let mut group = None;
        let mut selected_row = 0;
        for (at, choice) in matches.iter().enumerate() {
            if let Some(name) = choice.group.as_deref()
                && group != Some(name)
            {
                group = Some(name);
                rows.push(Err(name));
            }
            if at == self.selected {
                selected_row = rows.len();
            }
            rows.push(Ok(*choice));
        }
        let width = WIDTH.min(body.width.saturating_sub(4));
        let wanted = u16::try_from(rows.len().max(1)).unwrap_or(u16::MAX);
        let height = wanted.saturating_add(3).min(body.height);
        let area = Rect {
            x: body.x + (body.width - width) / 2,
            y: body.y + (body.height - height) / 3,
            width,
            height,
        };
        let block = Block::bordered().title(format!(" {} ", self.title));
        let inner = block.inner(area);
        frame.render_widget(Clear, area);
        frame.render_widget(block, area);

        let shown = usize::from(inner.height.saturating_sub(1)).max(1);
        let first = (selected_row + 1).saturating_sub(shown);
        let mut lines = vec![Line::from(format!(" {}", self.query))];
        if matches.is_empty() {
            lines.push(Line::styled(
                "  no choice by that name",
                Role::Dim.style(colour),
            ));
        }
        for (at, row) in rows.iter().enumerate().skip(first) {
            lines.push(match row {
                Err(group) => Line::styled(format!(" {group}"), Role::Dim.style(colour)),
                Ok(choice) => {
                    choice_row(choice, at == selected_row, usize::from(inner.width), colour)
                }
            });
        }
        frame.render_widget(Paragraph::new(lines), inner);

        let typed = u16::try_from(text::cells(&self.query)).unwrap_or(u16::MAX);
        let cursor = inner
            .x
            .saturating_add(1)
            .saturating_add(typed)
            .min(inner.right().saturating_sub(1));
        frame.set_cursor_position(Position::new(cursor, inner.y));
    }
}

fn choice_row(choice: &Choice, selected: bool, width: usize, colour: Scheme) -> Line<'static> {
    let marks: Vec<&str> = [
        (choice.current, "current"),
        (choice.recommended, "recommended"),
    ]
    .into_iter()
    .filter_map(|(marked, word)| marked.then_some(word))
    .collect();
    let said = marks.join(", ");
    let marker = if selected { '>' } else { ' ' };
    let room = width.saturating_sub(text::cells(&said) + 4);
    let name = format!("{marker} {}", text::fit(&choice.name, room));
    let gap = width.saturating_sub(text::cells(&name) + text::cells(&said) + 1);
    let row = Line::from(vec![
        Span::raw(name),
        Span::raw(" ".repeat(gap)),
        Span::styled(said, Role::Dim.style(colour)),
        Span::raw(" "),
    ]);
    if selected {
        row.style(theme::selected(colour))
    } else {
        row
    }
}

#[cfg(test)]
mod tests {
    use uniji_protocol::session_options::SessionConfigSelectOption as Pick;

    use super::*;

    fn words(options: &[SessionConfigOption]) -> Vec<String> {
        named(options)
            .into_iter()
            .map(|named| named.words)
            .collect()
    }

    #[test]
    fn risk_follows_the_mode_id() {
        for (mode, risk) in [
            ("plan", Risk::Guarded),
            ("read-only", Risk::Guarded),
            ("acceptEdits", Risk::Edits),
            ("workspace-write", Risk::Edits),
            ("auto", Risk::Edits),
            ("bypassPermissions", Risk::Unguarded),
            ("full-access", Risk::Unguarded),
            ("yolo", Risk::Unguarded),
            ("agent-full-access", Risk::Unguarded),
            ("normal", Risk::Asks),
            ("custom-mode", Risk::Asks),
        ] {
            assert_eq!(Risk::of(mode), risk, "{mode}");
        }
        assert_eq!(Risk::Asks.role(), None);
    }

    fn two_modes() -> Vec<SessionConfigOption> {
        let choices = vec![Pick::new("ask", "Ask"), Pick::new("yolo", "Bypass")];
        vec![
            SessionConfigOption::select("mode", "Mode", "ask", choices)
                .category(SessionConfigOptionCategory::Mode),
        ]
    }

    fn level(current: &str, choices: &[&str]) -> SessionConfigOption {
        SessionConfigOption::select(
            "effort",
            "Effort",
            current,
            choices
                .iter()
                .map(|choice| Pick::new(*choice, choice.to_uppercase()))
                .collect::<Vec<_>>(),
        )
        .category(SessionConfigOptionCategory::ThoughtLevel)
    }

    #[test]
    fn a_select_of_one_choice_is_named_and_not_offered() {
        let fixed = [level("low", &["low"])];
        assert_eq!(words(&fixed), ["LOW"]);
        assert!(!Control::Level.settable(&fixed));
        assert_eq!(Chooser::open(Control::Level, &fixed), None);

        let fixed: Vec<_> = two_modes()
            .into_iter()
            .map(session_options::marked_read_only)
            .collect();
        assert!(Control::Mode.settable(&two_modes()));
        assert!(!Control::Mode.settable(&fixed), "a read-only option");
        let boolean = [SessionConfigOption::boolean("plan", "Plan", true)
            .category(SessionConfigOptionCategory::Mode)];
        assert_eq!(
            words(&boolean),
            Vec::<String>::new(),
            "only a select is a mode"
        );
        assert!(!Control::Mode.settable(&boolean));
    }

    #[test]
    fn an_open_chooser_follows_a_new_set() {
        let mut chooser = Chooser::open(Control::Level, &[level("low", &["low", "mid", "max"])])
            .expect("three choices are settable");
        chooser.press(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));

        let moved = chooser
            .reread(&[level("max", &["low", "mid", "max"])])
            .expect("still settable");
        assert_eq!(
            moved
                .matches()
                .get(moved.selected)
                .map(|choice| choice.value.as_str()),
            Some("mid"),
            "the choice selected stays selected"
        );
        assert!(
            moved
                .choices
                .iter()
                .any(|choice| choice.current && choice.value == "max")
        );
        assert_eq!(chooser.reread(&[level("low", &["low"])]), None);
    }

    #[test]
    fn a_thinking_switch_ahead_of_the_level_leaves_the_level() {
        let thinking = SessionConfigOption::boolean("thinking", "Thinking", true)
            .category(SessionConfigOptionCategory::ThoughtLevel);
        let options = vec![thinking, level("high", &["low", "high"])];
        assert!(Control::Level.settable(&options));
    }

    #[test]
    fn a_choice_the_agent_names_is_drawn_never_obeyed() {
        let option = level("low", &["low", "high"]);
        let mut sneaky = option.clone();
        if let SessionConfigKind::Select(select) = &mut sneaky.kind
            && let SessionConfigSelectOptions::Ungrouped(choices) = &mut select.options
        {
            choices[0].name = "Low\u{1b}]52;c;aGk=\u{7}\nfast".to_string();
        }
        assert_eq!(words(&[sneaky]), ["Low fast"]);
    }
}
