//! Edits of the `hooks` in a YAML file that a person and their agent both write: whole lines are
//! added and taken out where a parse of the file places them, so its comments and layout stay.

use std::collections::{BTreeMap, BTreeSet};

use saphyr_parser::{Event, Marker, Parser, ScalarStyle, Span};

const HOOKS: &str = "hooks";

/// The key that has a map take in another's members.
const MERGE: &str = "<<";

/// A value with where it is written.
#[derive(Debug, Clone)]
pub(super) struct Node {
    value: Yaml,
    start: Place,
    end: Place,
    is_flow: bool,
}

/// Lines and columns count from zero, columns in characters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Place {
    line: usize,
    column: usize,
}

impl From<Marker> for Place {
    fn from(marker: Marker) -> Self {
        Self {
            line: marker.line().saturating_sub(1),
            column: marker.col(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Yaml {
    Scalar { text: String, is_plain: bool },
    List(Vec<Node>),
    Map(Vec<(Node, Node)>),
    Alias(usize),
}

/// Where a node is written is no part of what it says.
impl PartialEq for Node {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}

impl Node {
    pub(super) fn text(&self) -> Option<&str> {
        match &self.value {
            Yaml::Scalar { text, .. } => Some(text),
            _ => None,
        }
    }

    pub(super) fn get(&self, key: &str) -> Option<&Self> {
        self.pair(key).map(|(_, value)| value)
    }

    /// Whether it is a map of exactly these texts.
    pub(super) fn says(&self, members: &[(&str, &str)]) -> bool {
        let mut wanted = members.iter();
        self.pairs().len() == members.len()
            && wanted.all(|(key, text)| self.get(key).and_then(Self::text) == Some(*text))
    }

    fn pairs(&self) -> &[(Self, Self)] {
        match &self.value {
            Yaml::Map(pairs) => pairs,
            _ => &[],
        }
    }

    fn items(&self) -> &[Self] {
        match &self.value {
            Yaml::List(items) => items,
            _ => &[],
        }
    }

    /// The last one of the name, which is the one a reader keeps.
    fn pair(&self, key: &str) -> Option<&(Self, Self)> {
        let mut pairs = self.pairs().iter();
        pairs.rfind(|(held, _)| held.text() == Some(key))
    }

    fn is_empty(&self) -> bool {
        match &self.value {
            Yaml::Scalar { text, is_plain } => {
                *is_plain && matches!(text.as_str(), "" | "~" | "null" | "Null" | "NULL")
            }
            Yaml::List(items) => items.is_empty(),
            Yaml::Map(pairs) => pairs.is_empty(),
            Yaml::Alias(_) => false,
        }
    }
}

/// An entry to add to the list under `hooks.<event>`.
pub(super) struct Entry {
    pub(super) event: &'static str,
    /// Its members, each a line.
    pub(super) members: Vec<String>,
}

/// Tells an entry of ours from a person's.
pub(super) type IsOurs<'a> = &'a dyn Fn(&Node) -> bool;

/// The file's one document, `None` when it holds nothing but comments.
fn parse(text: &str) -> Result<Option<Node>, String> {
    let events: Vec<(Event<'_>, Span)> = Parser::new_from_str(text)
        .collect::<Result<_, _>>()
        .map_err(|error| format!("it is not YAML ({error})"))?;
    let lines: Vec<&str> = text.lines().collect();
    let mut events = events.into_iter();
    let mut root = None;
    while let Some((event, span)) = events.next() {
        match event {
            Event::DocumentStart(_) if root.is_some() => {
                return Err("it holds more than one YAML document".to_string());
            }
            Event::StreamStart
            | Event::StreamEnd
            | Event::DocumentStart(_)
            | Event::DocumentEnd
            | Event::Nothing => {}
            event => root = Some(node(event, span, &mut events, &lines)),
        }
    }
    Ok(root.filter(|root| root.is_flow || !root.is_empty()))
}

fn node<'a>(
    event: Event<'a>,
    span: Span,
    events: &mut dyn Iterator<Item = (Event<'a>, Span)>,
    lines: &[&str],
) -> Node {
    let start = Place::from(span.start);
    let mut end = Place::from(span.end);
    let opening = lines
        .get(start.line)
        .and_then(|line| line.chars().nth(start.column));
    let is_flow = matches!(opening, Some('[' | '{'));
    let mut inside = |closed: &mut Span| {
        let (event, span) = events.next()?;
        if matches!(event, Event::SequenceEnd | Event::MappingEnd) {
            *closed = span;
            return None;
        }
        Some(node(event, span, &mut *events, lines))
    };
    let mut closed = span;
    let value = match event {
        Event::SequenceStart(..) => {
            Yaml::List(std::iter::from_fn(|| inside(&mut closed)).collect())
        }
        Event::MappingStart(..) => {
            let mut pairs = Vec::new();
            while let Some(key) = inside(&mut closed) {
                let Some(value) = inside(&mut closed) else {
                    break;
                };
                pairs.push((key, value));
            }
            Yaml::Map(pairs)
        }
        Event::Alias(anchor) => Yaml::Alias(anchor),
        Event::Scalar(text, style, ..) => {
            if matches!(style, ScalarStyle::Literal | ScalarStyle::Folded) {
                end.line = last_of_block(lines, start.line);
            }
            Yaml::Scalar {
                text: text.into_owned(),
                is_plain: style == ScalarStyle::Plain,
            }
        }
        _ => Yaml::List(Vec::new()),
    };
    let last = match &value {
        Yaml::List(items) => items.last().map(|item| item.end),
        Yaml::Map(pairs) => pairs.last().map(|(key, value)| key.end.max(value.end)),
        _ => None,
    };
    if is_flow {
        // The span of what closes it runs on over a comment after it.
        end = closed.start.into();
        end.column += 1;
    } else if let Some(last) = last {
        end = last;
    }
    Node {
        value,
        start,
        end,
        is_flow,
    }
}

/// The last line of a block scalar that opens on `start`, whose span runs on over the comments
/// after it.
fn last_of_block(lines: &[&str], start: usize) -> usize {
    let indent = |line: &str| line.len() - line.trim_start_matches(' ').len();
    let mut body = lines.iter().enumerate().skip(start + 1);
    let mut body = body
        .by_ref()
        .filter(|(_, line)| !line.trim().is_empty())
        .peekable();
    let least = body.peek().map_or(0, |(_, line)| indent(line));
    body.take_while(|(_, line)| least > 0 && indent(line) >= least)
        .last()
        .map_or(start, |(at, _)| at)
}

/// The text of the value `path` leads to, `None` when there is none or the file is not YAML.
pub(super) fn scalar(text: &str, path: &[&str]) -> Option<String> {
    let root = parse(text).ok()??;
    let held = path.iter().try_fold(&root, |node, key| node.get(key))?;
    held.text().map(str::to_string)
}

/// Whether hooks may come from a merge, which one written beside it would hide.
fn has_merged_hooks(root: &Node) -> bool {
    match root.get(HOOKS) {
        None => root.get(MERGE).is_some(),
        Some(hooks) => hooks.get(MERGE).is_some(),
    }
}

/// Every entry of ours, with the event it is on.
pub(super) fn installed(text: &str, is_ours: IsOurs<'_>) -> Result<Vec<(String, Node)>, String> {
    let root = parse(text)?;
    let hooks = root.as_ref().and_then(|root| root.get(HOOKS));
    let events = hooks.map_or(&[][..], Node::pairs);
    Ok(events
        .iter()
        .flat_map(|(event, entries)| {
            let ours = entries.items().iter().filter(|entry| is_ours(entry));
            ours.map(|entry| (event.text().unwrap_or_default().to_string(), entry.clone()))
        })
        .collect())
}

/// The text with `entries` behind those already on their events, in place of any of ours.
pub(super) fn with(text: &str, entries: &[Entry], is_ours: IsOurs<'_>) -> Result<String, String> {
    let cleared = cleared(text, is_ours, Emptied::Stay)?;
    let root = parse(&cleared)?;
    let mut edit = Edit::of(&cleared);
    let end = edit.lines.len();
    match &root {
        None => {
            edit.add(end, 0, &format!("{HOOKS}:"));
            edit.add_events(end, 2, entries);
        }
        Some(root) => {
            let Some((first, _)) = root.pairs().first().filter(|_| !root.is_flow) else {
                return Err("it is not a block of `key: value` lines".to_string());
            };
            if has_merged_hooks(root) {
                return Err(format!(
                    "`{HOOKS}` may come from a `{MERGE}` merge; write its hooks out there first"
                ));
            }
            match root.pair(HOOKS) {
                None => {
                    let column = first.start.column;
                    edit.add(end, column, &format!("{HOOKS}:"));
                    edit.add_events(end, column + 2, entries);
                }
                Some((key, hooks)) if hooks.is_empty() => {
                    edit.blank(hooks);
                    edit.add_events(key.end.line + 1, key.start.column + 2, entries);
                }
                Some((_, hooks)) => edit.add_to(hooks, entries)?,
            }
        }
    }
    let edited = edit.done();
    if installed(&edited, is_ours)?.len() != entries.len() {
        return Err("Uniji's hook could not be placed in it".to_string());
    }
    kept(text, edited, is_ours)
}

/// The text without our entries, nor what they leave empty.
pub(super) fn without(text: &str, is_ours: IsOurs<'_>) -> Result<String, String> {
    cleared(text, is_ours, Emptied::Go)
}

/// What becomes of a key our entries leave with no value.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Emptied {
    Go,
    Stay,
}

fn cleared(text: &str, is_ours: IsOurs<'_>, left: Emptied) -> Result<String, String> {
    let root = parse(text)?;
    let Some((hooks_key, hooks)) = root.as_ref().and_then(|root| root.pair(HOOKS)) else {
        return Ok(text.to_string());
    };
    let mut edit = Edit::of(text);
    let mut emptied = 0;
    for (event, entries) in hooks.pairs() {
        let ours: Vec<&Node> = entries.items().iter().filter(|one| is_ours(one)).collect();
        if ours.is_empty() {
            continue;
        }
        for entry in &ours {
            if hooks.is_flow || entries.is_flow || !edit.starts_with_dash(entry) {
                return Err(on_one_line(event));
            }
            edit.gone.extend(entry.start.line..=entry.end.line);
        }
        if left == Emptied::Go && ours.len() == entries.items().len() {
            edit.gone.insert(event.start.line);
            emptied += 1;
        }
    }
    if edit.gone.is_empty() {
        return Ok(text.to_string());
    }
    if emptied == hooks.pairs().len() {
        edit.gone.insert(hooks_key.start.line);
    }
    let edited = edit.done();
    if !installed(&edited, is_ours)?.is_empty() {
        return Err("Uniji's hook could not be taken out of it".to_string());
    }
    kept(text, edited, is_ours)
}

fn on_one_line(event: &Node) -> String {
    format!(
        "`{HOOKS}.{}` is not a list with a `- ` line for each hook; write it as one first",
        event.text().unwrap_or_default()
    )
}

/// `edited`, once a parse of it says what `text` did, ours aside.
fn kept(text: &str, edited: String, is_ours: IsOurs<'_>) -> Result<String, String> {
    let theirs = |text: &str| -> Result<_, String> {
        let root = parse(text)?;
        let pairs = root.as_ref().map_or(&[][..], Node::pairs);
        let (hooks, rest): (Vec<_>, Vec<_>) = pairs
            .iter()
            .cloned()
            .partition(|(key, _)| key.text() == Some(HOOKS));
        let hooks: Vec<(Node, Vec<Node>)> = hooks
            .iter()
            .flat_map(|(_, hooks)| hooks.pairs())
            .map(|(event, entries)| {
                let theirs = entries.items().iter().filter(|entry| !is_ours(entry));
                (event.clone(), theirs.cloned().collect::<Vec<_>>())
            })
            .filter(|(_, entries)| !entries.is_empty())
            .collect();
        Ok((rest, hooks))
    };
    if theirs(text)? == theirs(&edited)? {
        Ok(edited)
    } else {
        Err("it could not be edited without changing the rest of it".to_string())
    }
}

/// Changes to a file's lines, all placed as the lines stood before any.
struct Edit {
    lines: Vec<String>,
    gone: BTreeSet<usize>,
    /// By the line they go before.
    added: BTreeMap<usize, Vec<String>>,
    newline: &'static str,
}

impl Edit {
    fn of(text: &str) -> Self {
        let newline = if text.contains("\r\n") { "\r\n" } else { "\n" };
        let mut lines: Vec<String> = text.split_inclusive('\n').map(str::to_string).collect();
        if let Some(last) = lines.last_mut().filter(|last| !last.ends_with('\n')) {
            last.push_str(newline);
        }
        Self {
            lines,
            gone: BTreeSet::new(),
            added: BTreeMap::new(),
            newline,
        }
    }

    fn add(&mut self, before: usize, column: usize, line: &str) {
        let line = format!("{}{line}{}", " ".repeat(column), self.newline);
        self.added.entry(before).or_default().push(line);
    }

    fn add_items<'a>(
        &mut self,
        before: usize,
        column: usize,
        entries: impl Iterator<Item = &'a Entry>,
    ) {
        for entry in entries {
            for (at, member) in entry.members.iter().enumerate() {
                let dash = if at == 0 { "- " } else { "  " };
                self.add(before, column, &format!("{dash}{member}"));
            }
        }
    }

    /// Each event with its entries, in the order the events first come.
    fn add_events(&mut self, before: usize, column: usize, entries: &[Entry]) {
        for (event, entries) in by_event(entries) {
            self.add(before, column, &format!("{event}:"));
            self.add_items(before, column + 2, entries.into_iter());
        }
    }

    fn add_to(&mut self, hooks: &Node, entries: &[Entry]) -> Result<(), String> {
        let Some((first, _)) = hooks.pairs().first().filter(|_| !hooks.is_flow) else {
            return Err(format!(
                "`{HOOKS}` is not a block with a line for each event; write it as one first"
            ));
        };
        let column = first.start.column;
        for (event, entries) in by_event(entries) {
            match hooks.pair(event) {
                None => {
                    let end = hooks.end.line + 1;
                    self.add(end, column, &format!("{event}:"));
                    self.add_items(end, column + 2, entries.into_iter());
                }
                Some((key, held)) if held.is_empty() => {
                    self.blank(held);
                    self.add_items(key.end.line + 1, column + 2, entries.into_iter());
                }
                Some((key, held)) => {
                    let dash = held.items().first().filter(|_| !held.is_flow);
                    let dash = dash.filter(|first| self.starts_with_dash(first));
                    let Some(dash) = dash.map(|first| self.indent(first.start.line)) else {
                        return Err(on_one_line(key));
                    };
                    self.add_items(held.end.line + 1, dash, entries.into_iter());
                }
            }
        }
        Ok(())
    }

    fn indent(&self, line: usize) -> usize {
        let line = self.lines.get(line).map_or("", String::as_str);
        line.chars().take_while(|c| *c == ' ').count()
    }

    fn starts_with_dash(&self, entry: &Node) -> bool {
        let line = self.lines.get(entry.start.line);
        line.is_some_and(|line| {
            let before: String = line.chars().take(entry.start.column).collect();
            before.trim() == "-"
        })
    }

    /// Takes an empty value off the line it is on, and leaves a comment there.
    fn blank(&mut self, value: &Node) {
        let (start, end) = (value.start, value.end);
        if start.line != end.line || start.column == end.column {
            return;
        }
        if let Some(line) = self.lines.get_mut(start.line) {
            let kept = line.chars().enumerate();
            *line = kept
                .filter(|(at, _)| !(start.column..end.column).contains(at))
                .map(|(_, c)| c)
                .collect();
        }
    }

    fn done(mut self) -> String {
        let mut text = String::new();
        for (at, line) in self.lines.iter().enumerate() {
            text.extend(self.added.remove(&at).unwrap_or_default());
            if !self.gone.contains(&at) {
                text.push_str(line);
            }
        }
        text.extend(self.added.into_values().flatten());
        text
    }
}

fn by_event(entries: &[Entry]) -> Vec<(&'static str, Vec<&Entry>)> {
    let mut events: Vec<(&'static str, Vec<&Entry>)> = Vec::new();
    for entry in entries {
        match events.iter_mut().find(|(event, _)| *event == entry.event) {
            Some((_, held)) => held.push(entry),
            None => events.push((entry.event, vec![entry])),
        }
    }
    events
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_ours(entry: &Node) -> bool {
        let command = entry.get("command").and_then(Node::text);
        command.is_some_and(|command| command.starts_with("ours"))
    }

    fn entry(event: &'static str, command: &str) -> Entry {
        Entry {
            event,
            members: vec![format!("command: \"{command}\""), "timeout: 300".into()],
        }
    }

    fn ours() -> [Entry; 3] {
        [
            entry("before", "ours before"),
            entry("prompt", "ours start"),
            entry("prompt", "ours prompt"),
        ]
    }

    const ALONE: &str = "hooks:
  before:
    - command: \"ours before\"
      timeout: 300
  prompt:
    - command: \"ours start\"
      timeout: 300
    - command: \"ours prompt\"
      timeout: 300
";

    fn there_and_back(file: &str) -> String {
        let edited = with(file, &ours(), &is_ours).expect(file);
        assert_eq!(
            with(&edited, &ours(), &is_ours).expect("again"),
            edited,
            "a second edit changes nothing"
        );
        let found = installed(&edited, &is_ours).expect("reads");
        let found: Vec<_> = found
            .iter()
            .map(|(event, entry)| (event.as_str(), entry.get("command").and_then(Node::text)))
            .collect();
        for wanted in [
            ("before", Some("ours before")),
            ("prompt", Some("ours start")),
            ("prompt", Some("ours prompt")),
        ] {
            assert!(found.contains(&wanted), "{edited}");
        }
        let back = without(&edited, &is_ours).expect("takes out");
        assert_eq!(installed(&back, &is_ours).expect("reads").len(), 0);
        edited
    }

    #[test]
    fn hooks_that_a_merge_may_bring_are_left_alone() {
        for file in [
            "base: &base\n  hooks: {}\n<<: *base\n",
            "base: &base\n  before: []\nhooks:\n  <<: *base\n",
        ] {
            let refused = with(file, &ours(), &is_ours).expect_err(file);
            assert!(refused.contains("merge"), "{refused}");
        }
        there_and_back("base: &base\n  a: 1\nmodel:\n  <<: *base\n");
        there_and_back("base: &base\n  a: 1\n<<: *base\nhooks:\n  before: []\n");
    }

    #[test]
    fn a_file_with_no_hooks_gets_a_block_at_its_end_and_loses_it_whole() {
        for file in ["", "# mine\n", "model: x\n", "a:\n  - 1\n\n# last\n"] {
            let edited = there_and_back(file);
            assert_eq!(edited, format!("{file}{ALONE}"));
            assert_eq!(without(&edited, &is_ours).expect("takes out"), file);
        }
        assert_eq!(there_and_back("a: 1"), format!("a: 1\n{ALONE}"));
    }

    #[test]
    fn an_empty_value_gives_way_and_its_comment_stays() {
        let children = ALONE.strip_prefix("hooks:\n").expect("a block");
        for (empty, left) in [
            ("hooks:", "hooks:"),
            ("hooks: {}", "hooks: "),
            ("hooks: null", "hooks: "),
            ("hooks: ~", "hooks: "),
            ("hooks: {}  # none yet", "hooks:   # none yet"),
            ("hooks:  # none yet", "hooks:  # none yet"),
        ] {
            let edited = there_and_back(&format!("{empty}\nmodel: x\n"));
            assert_eq!(edited, format!("{left}\n{children}model: x\n"));
        }
        let edited = there_and_back("hooks:\n  before: []\n  after:\n");
        assert!(
            edited.starts_with("hooks:\n  before: \n    - command"),
            "{edited}"
        );
    }

    #[test]
    fn a_persons_hooks_and_comments_stay_where_they_are() {
        let file = "# top
hooks:
    # why
    before:
    - command: theirs   # first
      matcher: >-
        term
        inal
    # after the last
    other:
    - command: |
        two
        lines
model: é # last
";
        let edited = there_and_back(file);
        assert_eq!(without(&edited, &is_ours).expect("takes out"), file);
        assert!(
            edited.contains(
                "        inal\n    - command: \"ours before\"\n      timeout: 300\n    # after"
            ),
            "{edited}"
        );
        assert!(
            edited.contains("        lines\n    prompt:\n      - command: \"ours start\"\n"),
            "{edited}"
        );
    }

    #[test]
    fn an_entry_the_agent_wrote_again_is_still_found_whole() {
        let folded = "hooks:
  before:
  - command: 'ours before
      and more'
    timeout: 300
  - {command: theirs}
model: x
";
        assert_eq!(
            without(folded, &is_ours).expect("takes out"),
            "hooks:\n  before:\n  - {command: theirs}\nmodel: x\n"
        );
    }

    #[test]
    fn windows_line_ends_stay() {
        let edited = there_and_back("a: 1\r\nhooks:\r\n  before:\r\n    - command: theirs\r\n");
        assert_eq!(edited.matches('\n').count(), edited.matches("\r\n").count());
    }

    #[test]
    fn what_cannot_be_edited_by_the_line_is_refused() {
        for file in [
            "hooks: {before: [{command: theirs}]}\n",
            "hooks:\n  before: [{command: theirs}]\n",
            "hooks:\n  before: theirs\n",
            "hooks: *x\n",
            "{model: x}\n",
            "- a\n",
            "a: 1\n---\nb: 2\n",
            "a: 1\n...\n",
            "a: [1\n",
            "shared: &x\n  before:\n    - command: theirs\nhooks: *x\n",
        ] {
            with(file, &ours(), &is_ours).expect_err(file);
        }
        without("hooks: {before: [{command: ours}]}\n", &is_ours).expect_err("on one line");
    }
}
