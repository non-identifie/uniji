//! The ask card: the permission or the question the open session waits on,
//! docked over the composer. Tab chooses one of its items and Enter picks it,
//! so the draft keeps the keyboard throughout.

use ratatui::style::Modifier;
use ratatui::text::Line;
use serde_json::{Map, Value};
use uniji_client::asks::Ask;
use uniji_protocol::elicitation::{
    self, ElicitationPropertySchema, ElicitationRequestedNotification, MultiSelectItems,
};
use uniji_protocol::entry::v2;
use uniji_protocol::permission::PermissionRequestedNotification;

use crate::text::{self, Ink, Run, cells, fit, one_line};
use crate::theme::Role;
use crate::theme::Scheme;

const INDENT: &str = "   ";
const SEPARATOR: &str = " · ";
const MARK: &str = " ? ";
const NAMES_NOTHING: &str = "The agent asks to go on, and names nothing";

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
            Self::Accept(content) => serde_json::json!({"action": "accept", "content": content}),
            Self::Decline => serde_json::json!({"action": "decline"}),
            Self::Cancel => serde_json::json!({"action": "cancel"}),
        }
    }
}

/// A question's answers so far, and the page it shows.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Form {
    page: usize,
    answers: Map<String, Value>,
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
    own: Option<&'a str>,
}

enum Choices {
    One(Vec<(Value, String)>),
    Many(Vec<(String, String)>),
    Text,
    Number,
    Integer,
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
        .map(|(key, property)| Page {
            key,
            property,
            own: properties
                .keys()
                .find(|other| companion_of(other) == Some(key))
                .map(String::as_str),
        })
        .collect()
}

fn choices(property: &ElicitationPropertySchema) -> Choices {
    match property {
        ElicitationPropertySchema::String(string) => {
            if let Some(titled) = &string.one_of {
                return Choices::One(
                    titled
                        .iter()
                        .map(|option| (Value::from(option.value.clone()), option.title.clone()))
                        .collect(),
                );
            }
            match &string.enum_values {
                Some(values) => Choices::One(
                    values
                        .iter()
                        .map(|value| (Value::from(value.clone()), value.clone()))
                        .collect(),
                ),
                None => Choices::Text,
            }
        }
        ElicitationPropertySchema::Boolean(_) => Choices::One(vec![
            (Value::Bool(true), "Yes".to_string()),
            (Value::Bool(false), "No".to_string()),
        ]),
        ElicitationPropertySchema::Number(_) => Choices::Number,
        ElicitationPropertySchema::Integer(_) => Choices::Integer,
        ElicitationPropertySchema::Array(multi) => Choices::Many(match &multi.items {
            MultiSelectItems::Titled(titled) => titled
                .options
                .iter()
                .map(|option| (option.value.clone(), option.title.clone()))
                .collect(),
            MultiSelectItems::String(plain) => plain
                .values
                .iter()
                .map(|value| (value.clone(), value.clone()))
                .collect(),
            _ => Vec::new(),
        }),
        _ => Choices::Text,
    }
}

fn named(property: &ElicitationPropertySchema) -> (Option<&str>, Option<&str>) {
    let (title, description) = match property {
        ElicitationPropertySchema::String(p) => (&p.title, &p.description),
        ElicitationPropertySchema::Number(p) => (&p.title, &p.description),
        ElicitationPropertySchema::Integer(p) => (&p.title, &p.description),
        ElicitationPropertySchema::Boolean(p) => (&p.title, &p.description),
        ElicitationPropertySchema::Array(p) => (&p.title, &p.description),
        _ => return (None, None),
    };
    (kept(title.as_deref()), kept(description.as_deref()))
}

fn kept(text: Option<&str>) -> Option<&str> {
    text.map(str::trim).filter(|text| !text.is_empty())
}

fn title_of<'a>(page: &Page<'a>) -> &'a str {
    named(page.property).0.unwrap_or(page.key)
}

impl Form {
    /// The page shown, counted from 0.
    pub(crate) fn shown(&self) -> usize {
        self.page
    }

    fn page<'a>(&self, pages: &'a [Page<'a>]) -> Option<&'a Page<'a>> {
        pages.get(self.page.min(pages.len().saturating_sub(1)))
    }

    /// What the page shown offers, in the order the card draws it.
    pub(crate) fn items(&self, question: &ElicitationRequestedNotification) -> Vec<Item> {
        let pages = pages(question);
        let mut items = Vec::new();
        if let Some(page) = self.page(&pages) {
            let typed = match choices(page.property) {
                Choices::One(offered) => (0..offered.len()).map(Item::Choice).collect(),
                Choices::Many(offered) => (0..offered.len()).map(Item::Choice).collect(),
                Choices::Text | Choices::Number | Choices::Integer => vec![Item::Draft],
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
                            self.answers.insert(page.key.to_string(), value.clone());
                            self.page = (self.page + 1).min(last);
                        }
                    }
                    Choices::Many(offered) => self.toggle(page.key, &offered, at),
                    _ => {}
                }
                Picked::Moved
            }
            Item::Draft => self.take_draft(page, draft, last),
            Item::Back => {
                self.page = self.page.saturating_sub(1);
                Picked::Moved
            }
            Item::Next => {
                self.page = (self.page + 1).min(last);
                Picked::Moved
            }
            Item::Submit => match self.unanswered(question, &pages) {
                Some(title) => Picked::Held(format!("Answer {title} first")),
                None => Picked::Reply(Reply::Accept(self.answers.clone())),
            },
            Item::Dismiss => Picked::Reply(Reply::Cancel),
            Item::Option(_) => Picked::Moved,
        }
    }

    /// Picks or unpicks one of several choices, which stay in the form's order.
    fn toggle(&mut self, key: &str, offered: &[(String, String)], at: usize) {
        let Some((value, _)) = offered.get(at) else {
            return;
        };
        let held = |candidate: &str| {
            self.answers
                .get(key)
                .and_then(Value::as_array)
                .is_some_and(|picked| picked.iter().any(|picked| picked == candidate))
        };
        let picked: Vec<Value> = offered
            .iter()
            .filter(|(candidate, _)| held(candidate) != (candidate == value))
            .map(|(candidate, _)| Value::from(candidate.clone()))
            .collect();
        if picked.is_empty() {
            self.answers.remove(key);
        } else {
            self.answers.insert(key.to_string(), Value::Array(picked));
        }
    }

    fn take_draft(&mut self, page: &Page<'_>, draft: &str, last: usize) -> Picked {
        let typed = draft.trim();
        if typed.is_empty() {
            return Picked::Held("Write the answer in the draft first".to_string());
        }
        let (key, value) = match (page.own, choices(page.property)) {
            (Some(own), Choices::One(_) | Choices::Many(_)) => (own, Value::from(typed)),
            (_, Choices::Number) => match typed.parse::<f64>() {
                Ok(number) => (page.key, Value::from(number)),
                Err(_) => return Picked::Held(format!("{} takes a number", title_of(page))),
            },
            (_, Choices::Integer) => match typed.parse::<i64>() {
                Ok(number) => (page.key, Value::from(number)),
                Err(_) => return Picked::Held(format!("{} takes a whole number", title_of(page))),
            },
            _ => (page.key, Value::from(typed)),
        };
        self.answers.insert(key.to_string(), value);
        self.page = (self.page + 1).min(last);
        Picked::TookDraft
    }

    /// The first required question with no answer, its own typed one included.
    fn unanswered<'a>(
        &self,
        question: &ElicitationRequestedNotification,
        pages: &'a [Page<'a>],
    ) -> Option<&'a str> {
        let required = question.requested_schema.required.as_deref().unwrap_or(&[]);
        pages
            .iter()
            .filter(|page| required.iter().any(|key| key == page.key))
            .find(|page| {
                let answered = |key: &str| self.answers.contains_key(key);
                !answered(page.key) && !page.own.is_some_and(answered)
            })
            .map(title_of)
    }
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
        let mut lines = vec![
            Line::styled(
                format!(" {}", "─".repeat(width.saturating_sub(2))),
                Role::Ghost.style(colour),
            ),
            self.head(width, colour),
        ];
        let inner = width.saturating_sub(cells(INDENT) + 1);
        let (items, chosen) = self.item_lines(inner, colour);
        let kept = usize::from(self.said.is_some()) + items.len().min(1);
        let about: Vec<Line<'static>> = self
            .about()
            .iter()
            .flat_map(|said| text::wrap(&[Run::of(Role::Dim, said.clone())], inner))
            .map(|wrapped| {
                let mut runs = vec![Run::prose(INDENT)];
                runs.extend(wrapped);
                text::line(&runs, colour)
            })
            .collect();
        let room_to_say = room.saturating_sub(lines.len() + kept);
        lines.extend(about.into_iter().take(room_to_say));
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

    fn head(&self, width: usize, colour: Scheme) -> Line<'static> {
        let asked = match self.ask {
            Ask::Permission(asked) => one_line(asked.title.trim()),
            Ask::Question(asked) => one_line(asked.message.trim()),
            _ => String::new(),
        };
        let asked = if asked.is_empty() {
            NAMES_NOTHING.to_string()
        } else {
            asked
        };
        let mut ending = Vec::new();
        if self.waiting > 1 {
            ending.push(Run::of(Role::Faint, format!("{} waiting", self.waiting)));
            ending.push(Run::of(Role::Ghost, SEPARATOR));
        }
        let hint = if self.choosing.is_some() {
            "enter to answer"
        } else {
            "tab to choose"
        };
        ending.push(Run::of(Role::Dim, hint));
        let taken = text::runs_cells(&ending);
        let asked = fit(&asked, width.saturating_sub(cells(MARK) + taken + 2));
        let gap = width.saturating_sub(cells(MARK) + cells(&asked) + taken + 1);
        let mut runs = vec![
            Run::new(MARK, Ink::of(Role::Attention).with(Modifier::BOLD)),
            Run::new(asked, Ink::PROSE.with(Modifier::BOLD)),
            Run::prose(" ".repeat(gap)),
        ];
        runs.extend(ending);
        text::line(&runs, colour)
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
                .map(|said| vec![one_line(said)])
                .unwrap_or_default(),
            Ask::Question(asked) => self.question_about(asked),
            _ => Vec::new(),
        }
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
            Choices::Text | Choices::Number | Choices::Integer => typed(page.key),
            Choices::One(_) | Choices::Many(_) => page.own.and_then(typed),
        };
        if let Some(held) = held {
            lines.push(format!("Answered: {}", one_line(&held)));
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
                    .is_some_and(|picked| picked.iter().any(|picked| *picked == value));
                (title, picked)
            }
            _ => return None,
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

/// *Always allow* says the agent remembers it, which its name may not.
fn option_label(option: &v2::PermissionOption) -> String {
    let name = one_line(option.name.trim());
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
    use serde_json::json;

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
