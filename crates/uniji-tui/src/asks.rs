//! The ask card: the permission or the question the open session waits on,
//! docked over the composer. Tab chooses one of its items and Enter picks it,
//! so the draft keeps the keyboard throughout.

use std::collections::HashMap;

use ratatui::style::Modifier;
use ratatui::text::Line;
use serde_json::{Map, Value, json};
use uniji_client::asks::Ask;
use uniji_protocol::elicitation::{
    self, Choice, ElicitationPropertySchema, ElicitationRequestedNotification, Misfit, read_answer,
    read_picks,
};
use uniji_protocol::entry::v2;
use uniji_protocol::permission::PermissionRequestedNotification;
use uniji_server::elicitation::is_secret;

use crate::composer::Draft;
use crate::keymap::{self, Action};
use crate::text::{self, Ink, Run, cells, fit, marked, one_line};
use crate::theme::Role;
use crate::theme::Scheme;

const INDENT: &str = "   ";
const SEPARATOR: &str = " · ";
const MARK: &str = " ? ";
const GUTTER: &str = "│ ";
const NAMES_NOTHING: &str = "The agent asks to go on, and names nothing";
const RUN_THIS: &str = "Run this command";
const TAB_HINT: &str = "tab to choose";
const ENTER_HINT: &str = "enter to answer";
const HANG: &str = "  ";

/// How a question is answered: what `_sh.uniji/elicitation/respond` carries.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Reply {
    /// The form's answers, by property.
    Accept(Map<String, Value>),
    /// Not answered on the card: the person wrote to the agent instead.
    Decline,
    /// Dismissed, with no answer.
    Cancel,
}

impl Reply {
    /// The response `_sh.uniji/elicitation/respond` sends.
    pub fn response(&self) -> Value {
        match self {
            Self::Accept(content) => json!({"action": "accept", "content": content}),
            Self::Decline => json!({"action": "decline"}),
            Self::Cancel => json!({"action": "cancel"}),
        }
    }
}

/// A question's answers so far, and the page it shows.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Form {
    page: usize,
    answers: Map<String, Value>,
    /// What is typed and not taken yet, by the page whose answer is a secret.
    secrets: HashMap<String, Draft>,
}

/// Something the card offers to pick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Item {
    /// A permission's option, by its place among them.
    Option(usize),
    /// One of a question's choices on the page shown.
    Choice(usize),
    /// The draft, as the answer the page takes.
    Draft,
    Back,
    Next,
    Submit,
    Dismiss,
}

/// What picking a question's item came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Picked {
    /// The question is answered so.
    Reply(Reply),
    /// The form moved, and nothing is sent yet.
    Moved,
    /// The draft became an answer, and empties.
    TookDraft,
    /// Nothing moved, for this reason.
    Held(String),
}

/// A property a page asks, and the property that takes a typed answer of its own.
struct Page<'a> {
    key: &'a str,
    property: &'a ElicitationPropertySchema,
    own: Option<(&'a str, &'a ElicitationPropertySchema)>,
    /// Whether the answer typed for it is one.
    secret: bool,
}

/// What a page offers to pick, each value with its label.
enum Choices {
    One(Vec<(Value, String)>),
    Many(Vec<(Value, String)>),
    /// Nothing: its answer is typed.
    Typed,
}

fn pages(question: &ElicitationRequestedNotification) -> Vec<Page<'_>> {
    let properties = &question.requested_schema.properties;
    let companion_of = |key: &str| {
        elicitation::free_text_for(&properties[key])
            .filter(|target| *target != key && properties.contains_key(*target))
    };
    elicitation::in_order(&question.requested_schema)
        .into_iter()
        .filter(|(key, _)| companion_of(key).is_none())
        .map(|(key, property)| {
            let own = properties
                .iter()
                .find(|(other, _)| companion_of(other) == Some(key))
                .map(|(other, property)| (other.as_str(), property));
            Page {
                key,
                property,
                own,
                secret: is_secret(&question.requested_schema, own.map_or(key, |(own, _)| own)),
            }
        })
        .collect()
}

fn choices(property: &ElicitationPropertySchema) -> Choices {
    if matches!(property, ElicitationPropertySchema::Boolean(_)) {
        return Choices::One(vec![
            (Value::Bool(true), "Yes".to_string()),
            (Value::Bool(false), "No".to_string()),
        ]);
    }
    let Some(offered) = elicitation::choices(property) else {
        return Choices::Typed;
    };
    let offered = offered
        .into_iter()
        .map(|choice| (Value::from(choice.value), choice.title.to_string()))
        .collect();
    match property {
        ElicitationPropertySchema::Array(_) => Choices::Many(offered),
        _ => Choices::One(offered),
    }
}

fn named(property: &ElicitationPropertySchema) -> (Option<&str>, Option<&str>) {
    let (title, description) = elicitation::title_and_description(property);
    (kept(title), kept(description))
}

fn kept(text: Option<&str>) -> Option<&str> {
    text.map(str::trim).filter(|text| !text.is_empty())
}

fn not_blank(text: Option<&str>) -> Option<&str> {
    text.filter(|text| !text.trim().is_empty())
}

fn title_of<'a>(page: &Page<'a>) -> &'a str {
    named(page.property).0.unwrap_or(page.key)
}

impl Form {
    /// The page shown, counted from 0.
    pub(crate) fn shown(&self) -> usize {
        self.page
    }

    fn page<'p, 'a>(&self, pages: &'p [Page<'a>]) -> Option<&'p Page<'a>> {
        pages.get(self.page.min(pages.len().saturating_sub(1)))
    }

    /// The page shown, by its property, where a typed answer to it is a secret.
    pub(crate) fn secret_page(
        &self,
        question: &ElicitationRequestedNotification,
    ) -> Option<String> {
        let pages = pages(question);
        let page = self.page(&pages).filter(|page| page.secret)?;
        let typed = page.own.is_some() || matches!(choices(page.property), Choices::Typed);
        typed.then(|| page.key.to_string())
    }

    /// What is typed for the secret `page`, and not taken yet.
    pub(crate) fn secret(&self, page: &str) -> Draft {
        let mut draft = self.secrets.get(page).cloned().unwrap_or_default();
        draft.secret = true;
        draft
    }

    pub(crate) fn secret_mut(&mut self, page: String) -> &mut Draft {
        self.secrets.entry(page).or_default()
    }

    /// What the page shown offers, in the order the card draws it.
    pub(crate) fn items(&self, question: &ElicitationRequestedNotification) -> Vec<Item> {
        let pages = pages(question);
        let mut items = Vec::new();
        if let Some(page) = self.page(&pages) {
            let typed = match choices(page.property) {
                Choices::One(offered) | Choices::Many(offered) => {
                    (0..offered.len()).map(Item::Choice).collect()
                }
                Choices::Typed => vec![Item::Draft],
            };
            items.extend(typed);
            if page.own.is_some() {
                items.push(Item::Draft);
            }
        }
        let at = self.page.min(pages.len().saturating_sub(1));
        if at > 0 {
            items.push(Item::Back);
        }
        items.push(if at + 1 < pages.len() {
            Item::Next
        } else {
            Item::Submit
        });
        items.push(Item::Dismiss);
        items
    }

    /// Picks `item` of the page shown. `draft` is what the composer holds.
    pub(crate) fn pick(
        &mut self,
        question: &ElicitationRequestedNotification,
        item: Item,
        draft: &str,
    ) -> Picked {
        let pages = pages(question);
        let last = pages.len().saturating_sub(1);
        self.page = self.page.min(last);
        let Some(page) = pages.get(self.page) else {
            return match item {
                Item::Dismiss => Picked::Reply(Reply::Cancel),
                _ => Picked::Reply(Reply::Accept(Map::new())),
            };
        };
        match item {
            Item::Choice(at) => {
                match choices(page.property) {
                    Choices::One(offered) => {
                        if let Some((value, _)) = offered.get(at) {
                            if let Some(typed) = value.as_str()
                                && let Err(refused) = read_answer(page.property, typed)
                            {
                                return held(page, &refused);
                            }
                            self.answers.insert(page.key.to_string(), value.clone());
                            self.page = (self.page + 1).min(last);
                        }
                    }
                    Choices::Many(offered) => self.toggle(page.key, &offered, at),
                    Choices::Typed => {}
                }
                Picked::Moved
            }
            Item::Draft => self.take_draft(page, draft, last),
            Item::Back => {
                self.page = self.page.saturating_sub(1);
                Picked::Moved
            }
            Item::Next => {
                if let Some(refused) = self.miscounted(page) {
                    return refused;
                }
                self.page = (self.page + 1).min(last);
                Picked::Moved
            }
            Item::Submit => {
                if let Some(title) = self.unanswered(question, &pages) {
                    return Picked::Held(format!("Answer {title} first"));
                }
                pages
                    .iter()
                    .find_map(|page| self.miscounted(page))
                    .unwrap_or_else(|| Picked::Reply(Reply::Accept(self.answers.clone())))
            }
            Item::Dismiss => Picked::Reply(Reply::Cancel),
            Item::Option(_) => Picked::Moved,
        }
    }

    /// Picks or unpicks one of several choices, which stay in the form's order.
    fn toggle(&mut self, key: &str, offered: &[(Value, String)], at: usize) {
        let Some((value, _)) = offered.get(at) else {
            return;
        };
        let held = |candidate: &Value| {
            self.answers
                .get(key)
                .and_then(Value::as_array)
                .is_some_and(|picked| picked.contains(candidate))
        };
        let picked: Vec<Value> = offered
            .iter()
            .map(|(candidate, _)| candidate)
            .filter(|candidate| held(candidate) != (*candidate == value))
            .cloned()
            .collect();
        if picked.is_empty() {
            self.answers.remove(key);
        } else {
            self.answers.insert(key.to_string(), Value::Array(picked));
        }
    }

    /// The hold on a page with some choices picked, and too few or too many of them.
    fn miscounted(&self, page: &Page<'_>) -> Option<Picked> {
        let ElicitationPropertySchema::Array(multi) = page.property else {
            return None;
        };
        let picked = self.answers.get(page.key)?.as_array()?;
        let picked = picked.iter().filter_map(Value::as_str);
        let refused = read_picks(multi, picked.map(str::to_string).collect()).err()?;
        Some(held(page, &refused))
    }

    fn take_draft(&mut self, page: &Page<'_>, draft: &str, last: usize) -> Picked {
        let typed = draft.trim();
        if typed.is_empty() {
            return Picked::Held("Write the answer in the draft first".to_string());
        }
        let (key, property) = match (page.own, choices(page.property)) {
            (Some(own), Choices::One(_) | Choices::Many(_)) => own,
            _ => (page.key, page.property),
        };
        let as_typed = page.secret && matches!(property, ElicitationPropertySchema::String(_));
        let answer = if as_typed {
            draft.trim_end_matches('\n')
        } else {
            typed
        };
        match read_answer(property, answer) {
            Ok(value) => self.answers.insert(key.to_string(), json!(value)),
            Err(refused) => return held(page, &refused),
        };
        self.secrets.remove(page.key);
        self.page = (self.page + 1).min(last);
        Picked::TookDraft
    }

    /// The title of the first required question with no answer, its own typed one included.
    fn unanswered<'a>(
        &self,
        question: &ElicitationRequestedNotification,
        pages: &'a [Page<'a>],
    ) -> Option<&'a str> {
        elicitation::unanswered(&question.requested_schema, |key| {
            self.answers.contains_key(key)
        })
        .find_map(|key| pages.iter().find(|page| page.key == key))
        .map(title_of)
    }
}

fn held(page: &Page<'_>, refused: &Misfit) -> Picked {
    Picked::Held(format!("{} {refused}", title_of(page)))
}

/// What a card draws beside its ask.
pub(crate) struct Card<'a> {
    pub(crate) ask: &'a Ask,
    pub(crate) form: Option<&'a Form>,
    pub(crate) waiting: usize,
    pub(crate) choosing: Option<usize>,
    pub(crate) said: Option<(&'a str, bool)>,
}

impl Card<'_> {
    fn form(&self) -> Form {
        self.form.cloned().unwrap_or_default()
    }

    /// What can be picked, in the order the card draws it.
    pub(crate) fn items(&self) -> Vec<Item> {
        match self.ask {
            Ask::Permission(asked) => (0..asked.options.len()).map(Item::Option).collect(),
            Ask::Question(asked) => self.form().items(asked),
            _ => Vec::new(),
        }
    }

    /// The card's lines at `width` cells, at most `room` of them: its rule, its
    /// head, what it says, and its items, those around the one chosen kept
    /// where they do not all fit.
    pub(crate) fn lines(&self, width: usize, room: usize, colour: Scheme) -> Vec<Line<'static>> {
        let inner = inner_width(width);
        let (items, chosen) = self.item_lines(inner, colour);
        let (text, no_line_to_spare) = self.text_lines(width, room, items.len(), colour);
        let mut lines = vec![
            Line::styled(
                format!(" {}", "─".repeat(width.saturating_sub(2))),
                Role::Ghost.style(colour),
            ),
            self.head(width, no_line_to_spare, colour),
        ];
        lines.extend(text);
        let kept = usize::from(self.said.is_some()) + self.items_kept(room, items.len());
        let said_lines = |said: &str, lead: &'static str, width: usize| {
            text::wrap(&[Run::of(Role::Dim, said)], width)
                .into_iter()
                .map(move |wrapped| {
                    let mut runs = vec![Run::prose(INDENT), Run::of(Role::Ghost, lead)];
                    runs.extend(wrapped);
                    runs
                })
        };
        let mut about: Vec<Vec<Run>> = self
            .about()
            .iter()
            .flat_map(|said| said_lines(said, "", inner))
            .collect();
        let focused = self.focused_choice();
        if let Some(description) = not_blank(focused.and_then(|choice| choice.description)) {
            about.extend(said_lines(&one_line(description), "", inner));
        }
        let unpreviewed = about.len();
        let preview = not_blank(focused.and_then(|choice| choice.preview));
        for line in preview.map(str::lines).into_iter().flatten() {
            let width = inner.saturating_sub(cells(GUTTER));
            if line.trim().is_empty() {
                about.push(vec![
                    Run::prose(INDENT),
                    Run::of(Role::Ghost, GUTTER.trim_end()),
                ]);
            } else {
                about.extend(said_lines(line, GUTTER, width));
            }
        }
        let room_to_say = room.saturating_sub(lines.len() + kept);
        if about.len() > room_to_say && room_to_say > unpreviewed {
            about.truncate(room_to_say);
            if let Some(last) = about.last_mut() {
                *last = vec![
                    Run::prose(INDENT),
                    Run::of(Role::Ghost, GUTTER),
                    Run::of(Role::Dim, "…"),
                ];
            }
        }
        lines.extend(
            about
                .into_iter()
                .take(room_to_say)
                .map(|runs| text::line(&runs, colour)),
        );
        if let Some((words, failed)) = self.said {
            let role = if failed { Role::Failure } else { Role::Dim };
            lines.push(Line::styled(
                fit(&format!("{INDENT}{}", one_line(words)), width),
                role.style(colour),
            ));
        }
        let left = room.saturating_sub(lines.len());
        let first = chosen
            .map_or(0, |line| (line + 1).saturating_sub(left))
            .min(items.len().saturating_sub(left));
        lines.extend(items.into_iter().skip(first).take(left));
        lines.truncate(room);
        lines
    }

    /// What the person approves, down to a line saying more follows where it is
    /// cut, and whether not even that line fits.
    fn text_lines(
        &self,
        width: usize,
        room: usize,
        items: usize,
        colour: Scheme,
    ) -> (Vec<Line<'static>>, bool) {
        let whole = self.to_approve(width);
        let left = self.left_for_text(room, items);
        if whole.len() <= left {
            return (indented(&whole, Ink::PROSE, colour), false);
        }
        let Some(shown) = left.checked_sub(1) else {
            return (Vec::new(), true);
        };
        let mut lines = indented(&whole[..shown], Ink::PROSE, colour);
        let more = fit(&more_follows(whole.len() - shown), inner_width(width));
        lines.extend(indented(&[more], Ink::of(Role::Dim), colour));
        (lines, false)
    }

    /// Whether the card, at `width` cells and at most `room` lines, leaves out
    /// some of what the person approves.
    pub(crate) fn cuts_what_it_asks(&self, width: usize, room: usize) -> bool {
        let inner = inner_width(width);
        let items = self.item_lines(inner, Scheme::Off).0.len();
        self.to_approve(width).len() > self.left_for_text(room, items)
    }

    /// All a permission says, for the pager.
    pub(crate) fn whole_text(&self) -> String {
        let Ask::Permission(asked) = self.ask else {
            return String::new();
        };
        let title = asked.title.trim();
        let command = command_of(asked);
        let said = [
            Some(title).filter(|title| Some(*title) != command),
            command,
            asked.description.as_deref().map(str::trim),
        ];
        let mut text = said
            .into_iter()
            .flatten()
            .filter(|said| !said.is_empty())
            .map(marked)
            .collect::<Vec<_>>()
            .join("\n\n");
        text.push('\n');
        text
    }

    /// The lines under the head that say what a permission allows: its title
    /// where the head does not hold it, and its command where the title is not it.
    fn to_approve(&self, width: usize) -> Vec<String> {
        let Ask::Permission(asked) = self.ask else {
            return Vec::new();
        };
        let title = asked.title.trim();
        let title_below = !self.head_holds(title, width);
        let command = command_of(asked).filter(|command| *command != title);
        [title_below.then_some(title), command]
            .into_iter()
            .flatten()
            .flat_map(|said| hanging(said, inner_width(width)))
            .collect()
    }

    /// Measured beside the longer hint, so that Tab moves no line of the card.
    fn head_holds(&self, title: &str, width: usize) -> bool {
        title.is_empty()
            || (!title.contains('\n')
                && cells(&marked(title)) <= head_room(width, &self.head_ending(false, ENTER_HINT)))
    }

    /// Every line of a permission's options is kept while its text has one of
    /// its own; a question keeps the line of the one chosen.
    fn items_kept(&self, room: usize, items: usize) -> usize {
        let most = match self.ask {
            Ask::Permission(_) => {
                room.saturating_sub(RULE_AND_HEAD + usize::from(self.said.is_some()) + 1)
            }
            _ => 1,
        };
        items.min(most.max(1))
    }

    fn left_for_text(&self, room: usize, items: usize) -> usize {
        let said = usize::from(self.said.is_some());
        room.saturating_sub(RULE_AND_HEAD + said + self.items_kept(room, items))
    }

    fn head(&self, width: usize, no_line_to_spare: bool, colour: Scheme) -> Line<'static> {
        let asked = match self.ask {
            Ask::Permission(_) if no_line_to_spare => reads_it_whole(),
            Ask::Permission(asked) => {
                let title = asked.title.trim();
                let holds = self.head_holds(title, width);
                match command_of(asked) {
                    Some(_) if title.is_empty() => RUN_THIS.to_string(),
                    Some(command) if !holds && command == title => RUN_THIS.to_string(),
                    _ if !holds => "Allow this".to_string(),
                    _ => marked_line(title),
                }
            }
            Ask::Question(asked) => one_line(asked.message.trim()),
            _ => String::new(),
        };
        let asked = if asked.is_empty() {
            NAMES_NOTHING.to_string()
        } else {
            asked
        };
        let hint = if self.choosing.is_some() {
            ENTER_HINT
        } else {
            TAB_HINT
        };
        let ending = self.head_ending(no_line_to_spare, hint);
        let asked = fit(&asked, head_room(width, &ending));
        let taken = text::runs_cells(&ending);
        let gap = width.saturating_sub(cells(MARK) + cells(&asked) + taken + 1);
        let mut runs = vec![
            Run::new(MARK, Ink::of(Role::Attention).with(Modifier::BOLD)),
            Run::new(asked, Ink::PROSE.with(Modifier::BOLD)),
            Run::prose(" ".repeat(gap)),
        ];
        runs.extend(ending);
        text::line(&runs, colour)
    }

    fn head_ending(&self, no_line_to_spare: bool, hint: &str) -> Vec<Run> {
        let mut ending = Vec::new();
        if self.waiting > 1 && !no_line_to_spare {
            ending.push(Run::of(Role::Faint, format!("{} waiting", self.waiting)));
            ending.push(Run::of(Role::Ghost, SEPARATOR));
        }
        ending.push(Run::of(Role::Dim, hint));
        ending
    }

    /// The lines under the head: a permission's description, or the question
    /// the page asks and the answer typed for it so far.
    fn about(&self) -> Vec<String> {
        match self.ask {
            Ask::Permission(asked) => asked
                .description
                .as_deref()
                .map(str::trim)
                .filter(|said| !said.is_empty())
                .map(|said| vec![marked_line(said)])
                .unwrap_or_default(),
            Ask::Question(asked) => self.question_about(asked),
            _ => Vec::new(),
        }
    }

    /// The choice Tab is on, when it is one of a question's.
    fn focused_choice(&self) -> Option<Choice<'_>> {
        let Ask::Question(asked) = self.ask else {
            return None;
        };
        let Item::Choice(at) = *self.items().get(self.choosing?)? else {
            return None;
        };
        let pages = pages(asked);
        let property = self.form().page(&pages)?.property;
        elicitation::choices(property)?.into_iter().nth(at)
    }

    fn question_about(&self, asked: &ElicitationRequestedNotification) -> Vec<String> {
        let form = self.form();
        let pages = pages(asked);
        let Some(page) = form.page(&pages) else {
            return Vec::new();
        };
        let (title, description) = named(page.property);
        let mut asks = title.unwrap_or(page.key).to_string();
        if let Some(description) = description.filter(|said| Some(*said) != title) {
            asks = format!("{asks}: {description}");
        }
        if pages.len() > 1 {
            let at = form.page.min(pages.len() - 1) + 1;
            asks = format!("{asks} ({at} of {})", pages.len());
        }
        let mut lines = vec![one_line(&asks)];
        let typed = |key: &str| match form.answers.get(key) {
            Some(Value::String(text)) => Some(text.clone()),
            Some(Value::Number(number)) => Some(number.to_string()),
            _ => None,
        };
        let held = match choices(page.property) {
            Choices::Typed => typed(page.key),
            Choices::One(_) | Choices::Many(_) => page.own.and_then(|(own, _)| typed(own)),
        };
        if let Some(held) = held {
            lines.push(if page.secret {
                "Answered, and hidden".to_string()
            } else {
                format!("Answered: {}", one_line(&held))
            });
        }
        lines
    }

    fn choice_label(&self, asked: &ElicitationRequestedNotification, at: usize) -> Option<String> {
        let form = self.form();
        let pages = pages(asked);
        let page = form.page(&pages)?;
        let held = form.answers.get(page.key);
        let (title, picked) = match choices(page.property) {
            Choices::One(offered) => {
                let (value, title) = offered.get(at)?.clone();
                (title, held == Some(&value))
            }
            Choices::Many(offered) => {
                let (value, title) = offered.get(at)?.clone();
                let picked = held
                    .and_then(Value::as_array)
                    .is_some_and(|picked| picked.contains(&value));
                (title, picked)
            }
            Choices::Typed => return None,
        };
        let mark = if picked { "[x]" } else { "[ ]" };
        Some(format!("{mark} {}", one_line(&title)))
    }

    fn draft_label(&self, asked: &ElicitationRequestedNotification) -> &'static str {
        let form = self.form();
        let pages = pages(asked);
        let own = form.page(&pages).is_some_and(|page| {
            page.own.is_some()
                && matches!(choices(page.property), Choices::One(_) | Choices::Many(_))
        });
        if own {
            "The draft as your own answer"
        } else {
            "The draft as the answer"
        }
    }

    fn label(&self, item: Item) -> String {
        match (item, self.ask) {
            (Item::Option(at), Ask::Permission(asked)) => {
                asked.options.get(at).map(option_label).unwrap_or_default()
            }
            (Item::Choice(at), Ask::Question(asked)) => {
                self.choice_label(asked, at).unwrap_or_default()
            }
            (Item::Draft, Ask::Question(asked)) => self.draft_label(asked).to_string(),
            (Item::Back, _) => "Back".to_string(),
            (Item::Next, _) => "Next".to_string(),
            (Item::Submit, _) => "Submit".to_string(),
            (Item::Dismiss, _) => "Dismiss".to_string(),
            _ => String::new(),
        }
    }

    /// The items flowed onto lines `width` cells wide, and the line holding the
    /// one chosen.
    fn item_lines(&self, width: usize, colour: Scheme) -> (Vec<Line<'static>>, Option<usize>) {
        let chosen_ink = Ink::of(Role::Accent).with(Modifier::REVERSED);
        let mut lines: Vec<Vec<Run>> = Vec::new();
        let mut line: Vec<Run> = Vec::new();
        let mut taken = 0;
        let mut chosen_line = None;
        for (at, item) in self.items().into_iter().enumerate() {
            let label = fit(&self.label(item), width);
            let wide = cells(&label);
            if !line.is_empty() && taken + cells(SEPARATOR) + wide > width {
                lines.push(std::mem::take(&mut line));
                taken = 0;
            }
            if !line.is_empty() {
                line.push(Run::of(Role::Ghost, SEPARATOR));
                taken += cells(SEPARATOR);
            }
            let chosen = self.choosing == Some(at);
            if chosen {
                chosen_line = Some(lines.len());
            }
            line.push(Run::new(
                label,
                if chosen { chosen_ink } else { Ink::PROSE },
            ));
            taken += wide;
        }
        if !line.is_empty() {
            lines.push(line);
        }
        let drawn = lines
            .into_iter()
            .map(|runs| {
                let mut led = vec![Run::prose(INDENT)];
                led.extend(runs);
                text::line(&led, colour)
            })
            .collect();
        (drawn, chosen_line)
    }
}

const RULE_AND_HEAD: usize = 2;

fn inner_width(width: usize) -> usize {
    width.saturating_sub(cells(INDENT) + 1)
}

fn head_room(width: usize, ending: &[Run]) -> usize {
    width.saturating_sub(cells(MARK) + text::runs_cells(ending) + 2)
}

fn command_of(asked: &PermissionRequestedNotification) -> Option<&str> {
    match &asked.subject {
        Some(v2::RequestPermissionSubject::Command(subject)) => kept(Some(&subject.command)),
        _ => None,
    }
}

fn marked_line(said: &str) -> String {
    marked(said).replace('\n', " ")
}

/// Each line of `said` in at most `width` cells, what wraps set in from it.
fn hanging(said: &str, width: usize) -> Vec<String> {
    let width = width.saturating_sub(cells(HANG)).max(1);
    marked(said)
        .lines()
        .flat_map(|line| {
            text::wrapped(line, width)
                .into_iter()
                .enumerate()
                .map(|(at, part)| {
                    if at == 0 {
                        part
                    } else {
                        format!("{HANG}{part}")
                    }
                })
        })
        .collect()
}

fn indented(said: &[String], ink: Ink, colour: Scheme) -> Vec<Line<'static>> {
    said.iter()
        .map(|said| text::line(&[Run::prose(INDENT), Run::new(said.as_str(), ink)], colour))
        .collect()
}

pub(crate) fn reads_it_whole() -> String {
    format!("{} reads it whole", keymap::named(Action::Pager))
}

pub(crate) fn more_follows(lines: usize) -> String {
    let lines = match lines {
        1 => "1 more line".to_string(),
        many => format!("{many} more lines"),
    };
    format!("… {lines}: {}", reads_it_whole())
}

/// *Always allow* says the agent remembers it, which its name may not.
fn option_label(option: &v2::PermissionOption) -> String {
    let name = marked_line(option.name.trim());
    match option.kind {
        v2::PermissionOptionKind::AllowAlways => format!("{name}, which the agent remembers"),
        _ => name,
    }
}

pub(crate) fn option_id(asked: &PermissionRequestedNotification, item: Item) -> Option<String> {
    match item {
        Item::Option(at) => asked
            .options
            .get(at)
            .map(|option| option.option_id.to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn form() -> ElicitationRequestedNotification {
        let schema = json!({"type": "object", "properties": {
            "q0": {"type": "string", "title": "Store",
                   "oneOf": [{"const": "pg", "title": "Postgres"}, {"const": "lite", "title": "SQLite"}]},
            "q0_custom": {"type": "string", "title": "Other",
                          "_meta": {"sh.uniji/property": {"freeTextFor": "q0"}}},
            "q1": {"type": "array", "title": "Cache",
                   "items": {"anyOf": [{"const": "redis", "title": "Redis"}, {"const": "none", "title": "None"}]}},
            "q2": {"type": "integer", "title": "Workers"},
        }, "required": ["q0", "q2"]});
        serde_json::from_value(json!({
            "sessionId": "s", "elicitationId": "q", "mode": "form",
            "message": "A few questions", "requestedSchema": schema,
        }))
        .expect("a question")
    }

    #[test]
    fn a_form_pages_and_only_submit_answers_it() {
        let asked = form();
        let mut form = Form::default();
        assert_eq!(
            form.items(&asked),
            [
                Item::Choice(0),
                Item::Choice(1),
                Item::Draft,
                Item::Next,
                Item::Dismiss
            ],
            "the typed answer of its own sits beside the choices"
        );
        assert_eq!(form.pick(&asked, Item::Choice(1), ""), Picked::Moved);
        assert_eq!(
            form.items(&asked),
            [
                Item::Choice(0),
                Item::Choice(1),
                Item::Back,
                Item::Next,
                Item::Dismiss
            ],
            "a single choice moves on"
        );
        for at in [1, 0, 0, 0] {
            form.pick(&asked, Item::Choice(at), "");
        }
        assert_eq!(form.pick(&asked, Item::Next, ""), Picked::Moved);
        assert_eq!(
            form.pick(&asked, Item::Submit, ""),
            Picked::Held("Answer Workers first".to_string())
        );
        assert_eq!(
            form.pick(&asked, Item::Draft, "many"),
            Picked::Held("Workers takes a whole number".to_string())
        );
        assert_eq!(form.pick(&asked, Item::Draft, " 4 "), Picked::TookDraft);
        assert_eq!(
            form.items(&asked),
            [Item::Draft, Item::Back, Item::Submit, Item::Dismiss],
            "the last page does not submit itself"
        );
        let Picked::Reply(Reply::Accept(content)) = form.pick(&asked, Item::Submit, "") else {
            panic!("submitted");
        };
        assert_eq!(
            Value::Object(content),
            json!({"q0": "lite", "q1": ["redis", "none"], "q2": 4})
        );
        assert_eq!(
            form.pick(&asked, Item::Dismiss, ""),
            Picked::Reply(Reply::Cancel)
        );
    }

    #[test]
    fn a_form_pages_in_the_order_it_names_then_by_key() {
        let mut asked = form();
        let keys = |asked: &ElicitationRequestedNotification| {
            pages(asked)
                .iter()
                .map(|page| page.key.to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(keys(&asked), ["q0", "q1", "q2"]);
        asked.requested_schema.meta = json!({"sh.uniji/form": {"order": ["q2", "q0"]}})
            .as_object()
            .cloned();
        assert_eq!(keys(&asked), ["q2", "q0", "q1"]);
    }

    fn command_ask(title: &str, command: &str) -> Ask {
        Ask::Permission(
            serde_json::from_value(json!({
                "sessionId": "s", "permissionId": "p", "title": title,
                "subject": {"type": "command", "command": command, "cwd": "/Users/demo/garden"},
                "options": [
                    {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                    {"optionId": "reject", "name": "Reject", "kind": "reject_once"},
                ],
            }))
            .expect("a permission"),
        )
    }

    fn drawn(ask: &Ask, width: usize, room: usize) -> Vec<String> {
        Card {
            ask,
            form: None,
            waiting: 1,
            choosing: None,
            said: None,
        }
        .lines(width, room, Scheme::Off)
        .iter()
        .map(ToString::to_string)
        .collect()
    }

    #[test]
    fn a_long_command_is_whole_on_the_card() {
        let command = "git fetch origin main && git rebase origin/main && cargo build --release \
                       && rm -rf /Users/demo/garden/.git";
        assert_eq!(
            drawn(&command_ask(command, command), 80, 16)[1..],
            [
                " ? Run this command                                               tab to choose",
                "   git fetch origin main && git rebase origin/main && cargo build --release",
                "     && rm -rf /Users/demo/garden/.git",
                "   Allow · Reject",
            ]
        );
    }

    #[test]
    fn tab_moves_no_line_of_the_card() {
        for length in 55..70 {
            let command = "x".repeat(length);
            let ask = command_ask(&command, &command);
            let count = |choosing| {
                Card {
                    ask: &ask,
                    form: None,
                    waiting: 1,
                    choosing,
                    said: None,
                }
                .lines(80, 16, Scheme::Off)
                .len()
            };
            assert_eq!(count(None), count(Some(0)), "{length}");
        }
    }

    #[test]
    fn a_command_on_several_lines_keeps_them_under_its_title() {
        let script = "cd garden\nrm -rf .git";
        assert_eq!(
            drawn(&command_ask(script, script), 80, 16)[2..4],
            ["   cd garden", "   rm -rf .git"]
        );
        let titled = drawn(&command_ask("Reset the garden", script), 80, 16);
        assert!(titled[1].starts_with(" ? Reset the garden "), "{titled:?}");
        assert_eq!(titled[2..4], ["   cd garden", "   rm -rf .git"]);
    }

    #[test]
    fn a_command_with_no_title_is_named_as_one() {
        let lines = drawn(&command_ask(" ", "rm -rf .git"), 80, 16);
        assert!(lines[1].starts_with(" ? Run this command "), "{lines:?}");
        assert_eq!(lines[2], "   rm -rf .git");
    }

    #[test]
    fn an_escape_in_a_command_is_marked_and_hides_nothing_after_it() {
        let command = "echo hi \u{1b}]0;x; rm -rf .git\r\u{7f}\u{9b}";
        let marked = "echo hi ␛]0;x; rm -rf .git␍␡\u{fffd}";
        let whole = |ask: &Ask| {
            Card {
                ask,
                form: None,
                waiting: 1,
                choosing: None,
                said: None,
            }
            .whole_text()
        };

        let untitled = command_ask(command, command);
        assert!(drawn(&untitled, 80, 16)[1].starts_with(&format!(" ? {marked} ")));
        assert_eq!(whole(&untitled), format!("{marked}\n"));

        let titled = command_ask("Say hi", command);
        assert_eq!(drawn(&titled, 80, 16)[2], format!("   {marked}"));
        assert_eq!(whole(&titled), format!("Say hi\n\n{marked}\n"));

        let narrow = drawn(&untitled, 40, 16).join("\n");
        assert!(narrow.contains("rm -rf .git"), "{narrow}");
    }

    #[test]
    fn a_command_past_the_room_says_more_follows_and_the_key_that_reads_it() {
        let script = (1..=20)
            .map(|step| format!("echo {step}"))
            .collect::<Vec<_>>()
            .join("\n");
        let ask = command_ask(&script, &script);
        assert_eq!(
            drawn(&ask, 40, 7)[2..],
            [
                "   echo 1",
                "   echo 2",
                "   echo 3",
                "   … 17 more lines: ^E reads it whole",
                "   Allow · Reject",
            ]
        );
        assert_eq!(
            drawn(&ask, 40, 3)[1..],
            [
                " ? ^E reads it whole      tab to choose",
                "   Allow · Reject",
            ],
            "with no line to spare the head says it"
        );
    }

    #[test]
    fn a_long_description_leaves_room_for_the_option_chosen() {
        let ask = Ask::Permission(
            serde_json::from_value(json!({
                "sessionId": "s", "permissionId": "p", "title": "Run the tests",
                "description": "word ".repeat(200),
                "options": [
                    {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                    {"optionId": "reject", "name": "Reject", "kind": "reject_once"},
                ],
            }))
            .expect("a permission"),
        );
        let card = Card {
            ask: &ask,
            form: None,
            waiting: 1,
            choosing: Some(1),
            said: Some(("Not answered: the link is down", true)),
        };
        let lines: Vec<String> = card
            .lines(40, 5, Scheme::Off)
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(lines.len(), 5);
        assert_eq!(
            lines[2],
            format!("{INDENT}{}", "word ".repeat(7).trim_end())
        );
        assert_eq!(lines[3], "   Not answered: the link is down");
        assert_eq!(lines[4], "   Allow · Reject");
    }

    #[test]
    fn the_choice_tab_is_on_shows_its_description_and_preview() {
        let mut asked = form();
        let preview = "Title: Watch a tree\n\nline 3\nline 4\nline 5\nline 6";
        asked.requested_schema.properties["q0"] = serde_json::from_value(json!({
            "type": "string", "title": "Store",
            "oneOf": [
                {"const": "pg", "title": "Postgres", "description": "Server, shared",
                 "_meta": {"sh.uniji/enumOption": {"preview": preview}}},
                {"const": "lite", "title": "SQLite"}],
        }))
        .expect("a property");
        let ask = Ask::Question(asked);
        let card = |choosing, room| {
            Card {
                ask: &ask,
                form: None,
                waiting: 1,
                choosing,
                said: None,
            }
            .lines(40, room, Scheme::Off)
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
        };
        assert_eq!(
            card(Some(0), 20)[2..11],
            [
                "   Store (1 of 3)",
                "   Server, shared",
                "   │ Title: Watch a tree",
                "   │",
                "   │ line 3",
                "   │ line 4",
                "   │ line 5",
                "   │ line 6",
                "   [ ] Postgres · [ ] SQLite",
            ]
        );
        assert_eq!(
            card(Some(0), 8)[2..8],
            [
                "   Store (1 of 3)",
                "   Server, shared",
                "   │ Title: Watch a tree",
                "   │",
                "   │ …",
                "   [ ] Postgres · [ ] SQLite",
            ],
            "a preview that does not fit ends in an ellipsis, and the items keep their room"
        );
        assert_eq!(card(Some(1), 20)[3], "   [ ] Postgres · [ ] SQLite");
        assert_eq!(card(None, 20)[3], "   [ ] Postgres · [ ] SQLite");
    }

    fn asking(property: &Value) -> ElicitationRequestedNotification {
        serde_json::from_value(json!({
            "sessionId": "s", "elicitationId": "q", "mode": "form", "message": "One question",
            "requestedSchema": {"type": "object", "properties": {"a": property}},
        }))
        .expect("a question")
    }

    #[test]
    fn a_typed_answer_the_form_does_not_take_is_held_with_the_reason() {
        for (property, typed, reason) in [
            (
                json!({"type": "integer", "title": "Workers", "minimum": 2}),
                "1",
                "Workers takes at least 2",
            ),
            (
                json!({"type": "integer", "title": "Workers", "maximum": 8}),
                "9",
                "Workers takes at most 8",
            ),
            (
                json!({"type": "number", "title": "Ratio"}),
                "nan",
                "Ratio takes a number",
            ),
            (
                json!({"type": "string", "title": "Name", "maxLength": 4}),
                "abcde",
                "Name takes at most 4 characters",
            ),
            (
                json!({"type": "string", "title": "Mail", "format": "email"}),
                "nobody",
                "Mail takes an email address",
            ),
        ] {
            let asked = asking(&property);
            let mut form = Form::default();
            assert_eq!(
                form.pick(&asked, Item::Draft, typed),
                Picked::Held(reason.to_string())
            );
            assert_eq!(
                form.pick(&asked, Item::Submit, ""),
                Picked::Reply(Reply::Accept(Map::new())),
                "{typed} was not kept"
            );
        }
    }

    #[test]
    fn a_choice_its_own_property_does_not_take_is_held() {
        let asked = asking(&json!({
            "type": "string", "title": "Tag", "maxLength": 3, "enum": ["old", "older"]
        }));
        let mut form = Form::default();
        assert_eq!(
            form.pick(&asked, Item::Choice(1), ""),
            Picked::Held("Tag takes at most 3 characters".to_string())
        );
        assert_eq!(form.pick(&asked, Item::Choice(0), ""), Picked::Moved);
    }

    #[test]
    fn a_companion_answer_is_read_by_its_own_property() {
        let mut asked = form();
        asked.requested_schema.properties["q0_custom"] = serde_json::from_value(json!({
            "type": "string", "maxLength": 3, "_meta": {"sh.uniji/property": {"freeTextFor": "q0"}}
        }))
        .expect("a property");
        assert_eq!(
            Form::default().pick(&asked, Item::Draft, "DuckDB"),
            Picked::Held("Store takes at most 3 characters".to_string())
        );
    }

    #[test]
    fn too_few_or_too_many_choices_hold_next_and_submit() {
        let mut asked = form();
        asked.requested_schema.required = None;
        asked.requested_schema.properties["q1"] = serde_json::from_value(json!({
            "type": "array", "title": "Cache", "minItems": 2, "maxItems": 2,
            "items": {"type": "string", "enum": ["a", "b", "c"]},
        }))
        .expect("a property");
        let held = |reason: &str| Picked::Held(format!("Cache takes {reason} choices"));
        let mut form = Form::default();
        form.pick(&asked, Item::Next, "");
        form.pick(&asked, Item::Choice(0), "");
        assert_eq!(form.pick(&asked, Item::Next, ""), held("at least 2"));
        assert_eq!(form.pick(&asked, Item::Submit, ""), held("at least 2"));
        form.pick(&asked, Item::Choice(1), "");
        form.pick(&asked, Item::Choice(2), "");
        assert_eq!(form.pick(&asked, Item::Next, ""), held("at most 2"));
        form.pick(&asked, Item::Choice(2), "");
        assert_eq!(form.pick(&asked, Item::Next, ""), Picked::Moved);
        assert_eq!(form.shown(), 2);
    }

    #[test]
    fn a_typed_answer_of_its_own_answers_a_required_choice() {
        let asked = form();
        let mut form = Form::default();
        assert_eq!(
            form.pick(&asked, Item::Draft, ""),
            Picked::Held("Write the answer in the draft first".to_string())
        );
        assert_eq!(form.pick(&asked, Item::Draft, "DuckDB"), Picked::TookDraft);
        form.pick(&asked, Item::Next, "");
        form.pick(&asked, Item::Draft, "2");
        let Picked::Reply(Reply::Accept(content)) = form.pick(&asked, Item::Submit, "") else {
            panic!("submitted");
        };
        assert_eq!(
            Value::Object(content),
            json!({"q0_custom": "DuckDB", "q2": 2})
        );
    }
}
