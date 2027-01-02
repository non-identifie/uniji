//! An open session's turns as rows a page lays out, and what each level shows of them.

use std::collections::HashMap;
use std::path::Path;

use serde_json::Value;

use uniji_protocol::entry::v2::{
    CompactionStatus, CompactionUpdate, ContentBlock, PermissionOptionKind, PlanEntryStatus,
    PlanUpdateContent, RequestPermissionOutcome, TerminalUpdate, ToolCallStatus,
};
use uniji_protocol::entry::{
    ElicitationBody, EntryBody, EntryId, ErrorBody, PermissionBody, TranscriptEntry,
};
use uniji_protocol::external_link::message_external_links;
use uniji_protocol::meta::{self, key};
use uniji_server::elicitation::is_secret;

use crate::calls::{self, Around, mark};
use crate::references::{self, Reference};
use crate::text::{Ink, Run, one_line, printable};
use crate::theme::Role;

/// How much of a turn shows. Each level shows everything the one before does.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum Level {
    /// A turn's prompt, its fold, what no fold may hide, and its answer.
    #[default]
    Minimal,
    /// And every message the agent wrote on the way.
    Extended,
    /// And the turn's steps, each closed: a row per call, a run of them as one.
    Detailed,
    /// And what each step holds: a command's output, a file read, a diff, a thought.
    Full,
}

impl Level {
    /// Every level, from least to most.
    pub const ALL: [Self; 4] = [Self::Minimal, Self::Extended, Self::Detailed, Self::Full];

    /// What the client calls it.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Minimal => "minimal",
            Self::Extended => "extended",
            Self::Detailed => "detailed",
            Self::Full => "full",
        }
    }

    /// The one above, and the least after the most.
    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::Minimal => Self::Extended,
            Self::Extended => Self::Detailed,
            Self::Detailed => Self::Full,
            Self::Full => Self::Minimal,
        }
    }

    /// How many lines a closed row's name may fill.
    const fn budget(self) -> usize {
        match self {
            Self::Minimal | Self::Extended => 1,
            Self::Detailed => 2,
            Self::Full => 3,
        }
    }
}

/// Whether the session's last turn still runs, and on whom it waits.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Live {
    #[default]
    Settled,
    Running,
    /// Blocked on a person: nothing is being worked on.
    Waiting,
}

/// What a row names: how it is cut and how many lines it may take.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Name {
    /// A sentence or a label, cut at its tail.
    Text(Vec<Run>),
    /// A path, an address or a pattern, on one line and cut in its middle.
    Path(String),
    /// A command's lines that carry content, each cut at its tail.
    Command(Vec<String>),
    /// An opened command, whole.
    Verbatim(String),
}

impl Name {
    pub(crate) fn first_line(&self) -> String {
        match self {
            Self::Text(runs) => runs
                .iter()
                .flat_map(|run| run.text.chars())
                .take_while(|letter| *letter != '\n')
                .collect(),
            Self::Path(path) => path.clone(),
            Self::Command(lines) => lines.first().cloned().unwrap_or_default(),
            Self::Verbatim(command) => command.lines().next().unwrap_or_default().to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DiffLine {
    File(String),
    /// Two hunks are apart, wherever in the file they sit.
    Gap,
    Line {
        /// `None` for a change the wire marks unplaced.
        number: Option<u32>,
        op: char,
        text: String,
    },
}

/// What an opened row holds under its name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Body {
    /// Read down, so it wraps.
    Log(String),
    /// Numbered from `first`, and never wrapped.
    Code {
        lines: Vec<String>,
        first: usize,
    },
    Diff(Vec<DiffLine>),
    Prose(String),
    Lines(Vec<Vec<Run>>),
    /// A sub-agent's calls, each line led by the plain mark of its kind or source.
    Steps(Vec<(char, Vec<Run>)>),
    /// How many lines the preview leaves out.
    More(usize),
}

/// A row led by a mark: a call, a thought, an error, a plan, an ask.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Marked {
    pub(crate) mark: char,
    pub(crate) tone: Role,
    pub(crate) source: Option<String>,
    pub(crate) name: Name,
    pub(crate) budget: usize,
    pub(crate) note: Vec<Run>,
    pub(crate) answer: Option<String>,
    pub(crate) body: Vec<Body>,
    /// The file a [`Name::Path`] names, absolute, where it names one.
    pub(crate) link: Option<std::path::PathBuf>,
}

impl Marked {
    pub(crate) fn new(mark: char, tone: Role, name: Name) -> Self {
        Self {
            mark,
            tone,
            source: None,
            name,
            budget: 1,
            note: Vec::new(),
            answer: None,
            body: Vec::new(),
            link: None,
        }
    }

    fn said(mark: char, tone: Role, role: Role, words: impl Into<String>) -> Self {
        Self::new(mark, tone, Name::Text(vec![Run::of(role, words)]))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Kind {
    Prompt {
        text: String,
        from: Option<String>,
        references: Vec<Reference>,
    },
    Fold {
        open: bool,
        label: String,
        /// How many of its calls still run after the turn ended.
        running: usize,
    },
    Prose {
        text: String,
        ink: Ink,
        references: Vec<Reference>,
    },
    Marked(Marked),
    /// A run of calls as one: each mark with its count, in order of first appearance.
    Recap(Vec<(char, usize)>),
    Divider(String),
    /// A turn's end, with how it stopped when it did not end well.
    Rule(Option<String>),
    Working {
        mark: Option<char>,
        words: String,
        clock: Option<String>,
    },
    Attached(Vec<String>),
    Gap,
}

/// Which of an entry's rows a row is, so a place in the transcript is found
/// again once the rows around it change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Slot {
    Fold,
    Own,
    Opened,
    Attached,
    Rule,
    Working,
    Gap,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Row {
    pub(crate) entry: EntryId,
    pub(crate) slot: Slot,
    pub(crate) kind: Kind,
}

#[derive(Clone, Copy)]
pub(crate) struct Open<'a> {
    pub(crate) entries: &'a [TranscriptEntry],
    pub(crate) level: Level,
    pub(crate) live: Live,
    /// Unix epoch milliseconds, for a running turn's clocks.
    pub(crate) now: u64,
    pub(crate) cwd: Option<&'a Path>,
    /// The server's counts of the session's background work, which outrank a
    /// call a backend left `in_progress`.
    pub(crate) background: crate::background::Counts,
    /// The title the session list holds for a session of the same backend.
    pub(crate) title: &'a dyn Fn(&str) -> Option<String>,
}

pub(crate) fn rows(open: &Open<'_>) -> Vec<Row> {
    let terminals: HashMap<String, &TerminalUpdate> = open
        .entries
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::TerminalUpdate(terminal) => {
                Some((terminal.terminal_id.to_string(), terminal))
            }
            _ => None,
        })
        .collect();
    let drawn: Vec<&TranscriptEntry> = open
        .entries
        .iter()
        .filter(|entry| !matches!(entry.body, EntryBody::TerminalUpdate(_)))
        .collect();
    let reader = Reader {
        open,
        counts_running: open.background.running() > 0,
        around: Around {
            terminals: &terminals,
            cwd: open.cwd,
            level: open.level,
        },
    };
    let turns: Vec<&[&TranscriptEntry]> = drawn.chunk_by(|a, b| a.turn == b.turn).collect();
    let mut rows = Vec::new();
    for (at, turn) in turns.iter().enumerate() {
        let last = at + 1 == turns.len();
        reader.turn(turn, last, &mut rows);
    }
    spaced(rows)
}

struct Reader<'a> {
    open: &'a Open<'a>,
    counts_running: bool,
    around: Around<'a>,
}

impl Reader<'_> {
    fn turn(&self, turn: &[&TranscriptEntry], last: bool, rows: &mut Vec<Row>) {
        let (ended, body) = match turn.split_last() {
            Some((end, body)) if matches!(end.body, EntryBody::TurnEnd(_)) => (Some(*end), body),
            _ => (None, turn),
        };
        let live = last && ended.is_none() && self.open.live != Live::Settled;
        let before = rows.len();

        let mut segments: Vec<&[&TranscriptEntry]> = Vec::new();
        let mut start = 0;
        for at in 1..body.len() {
            let steers = is_prompt(body[at]) && !is_prompt(body[at - 1]);
            if steers {
                segments.push(&body[start..at]);
                start = at;
            }
        }
        if start < body.len() {
            segments.push(&body[start..]);
        }
        for (at, segment) in segments.iter().enumerate() {
            let closes = at + 1 == segments.len();
            let ended_at = ended.filter(|_| closes).map(|end| end.recorded_at);
            let holds = ended.is_some() && self.counts_running;
            self.segment(segment, live && closes, ended_at, holds, rows);
        }

        let drew = rows.len() > before;
        match ended {
            Some(end) => {
                let EntryBody::TurnEnd(how) = &end.body else {
                    return;
                };
                let words = stop_words(&how.stop_reason);
                if drew || words.is_some() {
                    rows.push(Row {
                        entry: end.id,
                        slot: Slot::Rule,
                        kind: Kind::Rule(words),
                    });
                }
            }
            None if live && self.open.live == Live::Running => {
                rows.push(self.working(body.last().copied()));
            }
            None => {}
        }
    }

    fn segment(
        &self,
        segment: &[&TranscriptEntry],
        live: bool,
        ended_at: Option<u64>,
        holds: bool,
        rows: &mut Vec<Row>,
    ) {
        let prompts = segment.iter().take_while(|entry| is_prompt(entry)).count();
        let (prompt, rest) = segment.split_at(prompts);
        let answered = rest
            .iter()
            .rev()
            .take_while(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))
            .count();
        let (process, payload) = rest.split_at(rest.len() - answered);

        for entry in prompt {
            self.own(entry, Ink::PROSE, rows);
        }
        let only_dividers = process
            .iter()
            .all(|entry| matches!(entry.body, EntryBody::CompactionUpdate(_)));
        if let Some(first) = process.first().filter(|_| !only_dividers) {
            let folded = self.open.level < Level::Detailed;
            rows.push(Row {
                entry: first.id,
                slot: Slot::Fold,
                kind: Kind::Fold {
                    open: !folded,
                    label: self.fold_label(process, live, ended_at),
                    running: if holds { held(process) } else { 0 },
                },
            });
            if folded {
                for (at, entry) in process.iter().enumerate() {
                    if self.breaks_through(process, at) {
                        self.own(entry, Ink::of(Role::Dim), rows);
                    }
                }
            } else {
                self.unfolded(process, rows);
            }
        } else {
            for entry in process {
                self.own(entry, Ink::of(Role::Dim), rows);
            }
        }
        for entry in payload {
            self.own(entry, Ink::PROSE, rows);
        }
        let attached: Vec<String> = segment.iter().flat_map(|entry| attached(entry)).collect();
        if let (Some(last), false) = (segment.last(), attached.is_empty()) {
            rows.push(Row {
                entry: last.id,
                slot: Slot::Attached,
                kind: Kind::Attached(attached),
            });
        }
    }

    /// Below the level that opens calls, a run of two or more of them is one
    /// recap, unless the run is all there is.
    fn unfolded(&self, process: &[&TranscriptEntry], rows: &mut Vec<Row>) {
        let whole = process.iter().all(|entry| joins_a_run(entry));
        let recaps = self.open.level < Level::Full && !whole;
        let mut at = 0;
        while at < process.len() {
            let run = process[at..]
                .iter()
                .take_while(|entry| joins_a_run(entry))
                .count();
            if recaps && run >= 2 {
                let mut marks: Vec<(char, usize)> = Vec::new();
                for entry in &process[at..at + run] {
                    let EntryBody::ToolCallUpdate(call) = &entry.body else {
                        continue;
                    };
                    let mark = calls::mark_of(call);
                    match marks.iter_mut().find(|(held, _)| *held == mark) {
                        Some((_, count)) => *count += 1,
                        None => marks.push((mark, 1)),
                    }
                }
                rows.push(Row {
                    entry: process[at].id,
                    slot: Slot::Own,
                    kind: Kind::Recap(marks),
                });
                at += run;
            } else {
                self.own(process[at], Ink::of(Role::Dim), rows);
                at += 1;
            }
        }
    }

    /// What a closed fold may not hide: an ask, an error, a progress update, a
    /// compaction, an unreadable entry, the agent's words just before an ask,
    /// and from *Extended* every message.
    fn breaks_through(&self, process: &[&TranscriptEntry], at: usize) -> bool {
        match &process[at].body {
            EntryBody::AgentMessage(_) => {
                self.open.level >= Level::Extended
                    || process[at + 1..]
                        .iter()
                        .find(|entry| !matches!(entry.body, EntryBody::AgentMessage(_)))
                        .is_some_and(|next| is_ask(next))
            }
            EntryBody::AgentThought(_) => is_progress(process[at]),
            _ => is_ask(process[at]) || always_shown(process[at]),
        }
    }

    fn fold_label(
        &self,
        process: &[&TranscriptEntry],
        live: bool,
        ended_at: Option<u64>,
    ) -> String {
        let steps = process
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::ToolCallUpdate(_)))
            .count();
        let count = match (steps, process.len()) {
            (0, 1) => "1 note".to_string(),
            (0, notes) => format!("{notes} notes"),
            (1, _) => "1 step".to_string(),
            (steps, _) => format!("{steps} steps"),
        };
        let opened = process.first().map_or(0, |first| first.recorded_at);
        let closed = if live {
            self.open.now
        } else {
            let moved = process
                .last()
                .map(|last| last.recorded_at.max(last.updated_at));
            ended_at.filter(|at| *at > 0).or(moved).unwrap_or(0)
        };
        let took = (opened > 0 && closed >= opened)
            .then(|| duration(closed - opened))
            .flatten();
        match (took, live) {
            (Some(took), _) => format!("{count} · {took}"),
            (None, true) => format!("{count} · running"),
            (None, false) => count,
        }
    }

    fn working(&self, newest: Option<&TranscriptEntry>) -> Row {
        let (mark, words) = match newest.map(|entry| &entry.body) {
            Some(EntryBody::ToolCallUpdate(call)) => {
                let row = calls::row(call, self.around);
                let source = row.source.map(|source| format!("{source} · "));
                let named = format!("{}{}", source.unwrap_or_default(), row.name.first_line());
                (Some(row.mark), named)
            }
            Some(EntryBody::AgentThought(_)) => (Some(mark::THOUGHT), "Thinking".to_string()),
            Some(EntryBody::AgentMessage(_)) => (None, "Writing".to_string()),
            Some(EntryBody::CompactionUpdate(_)) => (None, "Compacting context".to_string()),
            _ => (None, "Working".to_string()),
        };
        let since = newest.map_or(0, |entry| entry.recorded_at);
        let clock = (since > 0 && self.open.now >= since)
            .then(|| step_clock(self.open.now - since))
            .flatten();
        Row {
            entry: newest.map_or(0, |entry| entry.id),
            slot: Slot::Working,
            kind: Kind::Working { mark, words, clock },
        }
    }

    fn own(&self, entry: &TranscriptEntry, ink: Ink, rows: &mut Vec<Row>) {
        let mut push = |slot: Slot, kind: Kind| {
            rows.push(Row {
                entry: entry.id,
                slot,
                kind,
            });
        };
        let budget = self.open.level.budget();
        let full = self.open.level == Level::Full;
        match &entry.body {
            EntryBody::UserMessage(message) => {
                let text = entry.body.text().unwrap_or_default();
                if let Some(job) = uniji_protocol::entry::delivery(message) {
                    let mut row = Marked::said('↓', Role::Faint, Role::Dim, job.name);
                    row.note = vec![Run::of(
                        Role::Ghost,
                        if job.hook { "hook" } else { "delivery" },
                    )];
                    if full && !text.trim().is_empty() {
                        row.body = vec![Body::Log(text)];
                    }
                    push(Slot::Own, Kind::Marked(row));
                } else {
                    let references = referred(&entry.body, &text);
                    push(Slot::Own, prompt(text, None, references));
                }
            }
            EntryBody::SessionMessage(message) => {
                let text = entry.body.text().unwrap_or_default();
                let from = message
                    .sender_session_id
                    .value()
                    .and_then(|sender| (self.open.title)(&sender.to_string()))
                    .unwrap_or_else(|| ANOTHER_AGENT.to_string());
                push(Slot::Own, prompt(text, Some(from), Vec::new()));
            }
            EntryBody::AgentMessage(_) => {
                let text = entry.body.text().unwrap_or_default();
                if !text.trim().is_empty() {
                    let references = referred(&entry.body, &text);
                    push(Slot::Own, prose(text, ink, references));
                }
            }
            EntryBody::AgentThought(_) => {
                let text = entry.body.text().unwrap_or_default();
                if text.trim().is_empty() {
                    return;
                }
                if is_progress(entry) {
                    push(Slot::Own, prose(text, ink, Vec::new()));
                    return;
                }
                let mut row = thought_row(entry, &text);
                row.budget = if full { usize::MAX } else { budget };
                push(Slot::Own, Kind::Marked(row));
            }
            EntryBody::ToolCallUpdate(call) => {
                let mut row = calls::row(call, self.around);
                row.budget = budget;
                push(Slot::Own, Kind::Marked(row));
            }
            EntryBody::PlanUpdate(plan) => {
                push(Slot::Own, Kind::Marked(plan_row(&plan.plan, full)));
            }
            EntryBody::CompactionUpdate(compaction) => {
                push(Slot::Own, Kind::Divider(compaction_words(compaction)));
                let summary: String = compaction
                    .summary
                    .value()
                    .into_iter()
                    .flatten()
                    .filter_map(text_of)
                    .collect();
                if full && !summary.trim().is_empty() {
                    let ink = Ink::of(Role::Dim);
                    push(Slot::Opened, prose(summary, ink, Vec::new()));
                }
            }
            EntryBody::Permission(ask) => push(Slot::Own, Kind::Marked(permission_row(ask, full))),
            EntryBody::Elicitation(asked) => push(Slot::Own, Kind::Marked(elicitation_row(asked))),
            EntryBody::Error(error) => {
                push(Slot::Own, Kind::Marked(error_row(error, self.open.now)));
            }
            EntryBody::Unknown(unknown) => {
                let mut row = Marked::said(
                    mark::UNREADABLE,
                    Role::Faint,
                    Role::Faint,
                    "an entry this client cannot read",
                );
                let tag = unknown.update.get("sessionUpdate").and_then(Value::as_str);
                if let Some(tag) = tag {
                    row.note = vec![Run::of(Role::Ghost, tag)];
                }
                push(Slot::Own, Kind::Marked(row));
            }
            EntryBody::TerminalUpdate(_) | EntryBody::TurnEnd(_) => {}
        }
    }
}

fn referred(body: &EntryBody, text: &str) -> Vec<Reference> {
    references::read(text, &message_external_links(body))
}

fn prompt(text: String, from: Option<String>, references: Vec<Reference>) -> Kind {
    Kind::Prompt {
        text,
        from,
        references,
    }
}

fn prose(text: String, ink: Ink, references: Vec<Reference>) -> Kind {
    Kind::Prose {
        text,
        ink,
        references,
    }
}

/// Its own prose is its name, and how long it took its note.
fn thought_row(entry: &TranscriptEntry, text: &str) -> Marked {
    let mut row = Marked::said(mark::THOUGHT, Role::Faint, Role::Faint, text.trim());
    let took = entry.updated_at.saturating_sub(entry.recorded_at);
    if entry.recorded_at > 0
        && let Some(took) = duration(took)
    {
        row.note = vec![Run::of(Role::Ghost, took)];
    }
    row
}

fn compaction_words(compaction: &CompactionUpdate) -> String {
    let status = compaction.status.value().cloned().unwrap_or_default();
    let words = match status {
        CompactionStatus::InProgress => "Compacting context",
        CompactionStatus::Completed => "Context compacted",
        CompactionStatus::Failed => "Compaction failed",
        CompactionStatus::Cancelled => "Compaction cancelled",
        _ => "Compaction",
    };
    words.to_string()
}

/// docs/protocol/transcript.md § *Messages from another session*.
const ANOTHER_AGENT: &str = "another agent";

fn is_prompt(entry: &TranscriptEntry) -> bool {
    entry.body.is_prompt()
}

fn text_of(block: &ContentBlock) -> Option<&str> {
    match block {
        ContentBlock::Text(text) => Some(text.text.as_str()),
        _ => None,
    }
}

fn message_meta(entry: &TranscriptEntry) -> Option<&serde_json::Map<String, Value>> {
    match &entry.body {
        EntryBody::UserMessage(message) => message.meta.value(),
        EntryBody::SessionMessage(message) => message.meta.value(),
        EntryBody::AgentMessage(message) => message.meta.value(),
        EntryBody::AgentThought(thought) => thought.meta.value(),
        _ => None,
    }
}

/// A thought the agent wrote for the person, which reads as narration.
fn is_progress(entry: &TranscriptEntry) -> bool {
    meta::member(message_meta(entry), key::MESSAGE, "progressUpdate") == Some(&Value::Bool(true))
}

fn refused(asked: &PermissionBody) -> bool {
    let Some(RequestPermissionOutcome::Selected(selected)) = &asked.outcome else {
        return false;
    };
    asked
        .options
        .iter()
        .find(|option| option.option_id == selected.option_id)
        .is_some_and(|option| {
            matches!(
                option.kind,
                PermissionOptionKind::RejectOnce | PermissionOptionKind::RejectAlways
            )
        })
}

/// An unanswered or refused permission, a form, or a question put to a person.
/// An allowed or withdrawn permission is routine, and stays folded.
fn is_ask(entry: &TranscriptEntry) -> bool {
    match &entry.body {
        EntryBody::Permission(asked) => asked.outcome.is_none() || refused(asked),
        EntryBody::Elicitation(_) => true,
        EntryBody::ToolCallUpdate(call) => calls::is_question(call),
        _ => false,
    }
}

fn always_shown(entry: &TranscriptEntry) -> bool {
    matches!(
        entry.body,
        EntryBody::Error(_) | EntryBody::CompactionUpdate(_) | EntryBody::Unknown(_)
    )
}

/// A call that is no question, and a permission that was allowed.
fn joins_a_run(entry: &TranscriptEntry) -> bool {
    match &entry.body {
        EntryBody::ToolCallUpdate(call) => !calls::is_question(call),
        EntryBody::Permission(asked) => {
            matches!(asked.outcome, Some(RequestPermissionOutcome::Selected(_))) && !refused(asked)
        }
        _ => false,
    }
}

fn attached(entry: &TranscriptEntry) -> Vec<String> {
    let name = |block: &ContentBlock| match block {
        ContentBlock::ResourceLink(link) => Some(link.name.clone()),
        _ => None,
    };
    match &entry.body {
        EntryBody::UserMessage(message) => message.content.value(),
        EntryBody::SessionMessage(message) => message.content.value(),
        EntryBody::AgentMessage(message) => message.content.value(),
        _ => None,
    }
    .into_iter()
    .flatten()
    .filter_map(name)
    .collect()
}

fn plan_row(plan: &PlanUpdateContent, full: bool) -> Marked {
    let mut row = Marked::said(mark::PLAN, Role::Faint, Role::Faint, "plan");
    match plan {
        PlanUpdateContent::Items(items) => {
            let done = items
                .entries
                .iter()
                .filter(|step| step.status == PlanEntryStatus::Completed)
                .count();
            let note = format!("{} steps · {done} done", items.entries.len());
            row.note = vec![Run::of(Role::Faint, note)];
            if full {
                let lines = items
                    .entries
                    .iter()
                    .map(|step| {
                        let (mark, role) = match step.status {
                            PlanEntryStatus::Completed => ('✓', Role::Ghost),
                            PlanEntryStatus::InProgress => ('›', Role::Dim),
                            PlanEntryStatus::Pending => ('·', Role::Faint),
                            PlanEntryStatus::Cancelled => ('×', Role::Faint),
                            _ => ('?', Role::Faint),
                        };
                        vec![Run::of(role, format!("{mark} {}", step.content))]
                    })
                    .collect();
                row.body = vec![Body::Lines(lines)];
            }
        }
        PlanUpdateContent::Markdown(markdown) => {
            let title = markdown
                .content
                .lines()
                .map(|line| line.trim_start_matches('#').trim())
                .find(|line| !line.is_empty());
            if let Some(title) = title {
                row.note = vec![Run::of(Role::Faint, title)];
            }
            if full {
                row.body = vec![Body::Prose(markdown.content.clone())];
            }
        }
        _ => {}
    }
    row
}

fn permission_row(asked: &PermissionBody, full: bool) -> Marked {
    let (word, role) = match &asked.outcome {
        None => ("waiting", Role::Attention),
        Some(RequestPermissionOutcome::Selected(_)) if refused(asked) => {
            ("refused", Role::Attention)
        }
        Some(RequestPermissionOutcome::Selected(_)) => ("allowed", Role::Faint),
        Some(_) => ("withdrawn", Role::Ghost),
    };
    // An allowed or withdrawn permission is routine, and is not drawn as an ask.
    let led = if role == Role::Attention {
        mark::ASK
    } else {
        mark::OTHER
    };
    let mut row = Marked::said(led, role, Role::Faint, asked.title.clone());
    row.note = vec![Run::of(role, word)];
    row.budget = if full && asked.outcome.is_none() {
        usize::MAX
    } else {
        2
    };
    row
}

fn answer_words(answer: &Value) -> String {
    match answer {
        Value::String(text) => text.clone(),
        Value::Array(picked) => picked
            .iter()
            .map(answer_words)
            .collect::<Vec<_>>()
            .join(", "),
        other => other.to_string(),
    }
}

fn elicitation_row(asked: &ElicitationBody) -> Marked {
    let response = asked
        .response
        .as_ref()
        .and_then(|response| serde_json::to_value(response).ok());
    let action = response
        .as_ref()
        .and_then(|response| response.get("action"))
        .and_then(Value::as_str);
    let (word, role) = match (&response, action) {
        (None, _) => ("waiting", Role::Attention),
        (_, Some("accept")) => ("answered", Role::Faint),
        (_, Some("decline")) => ("declined", Role::Attention),
        _ => ("withdrawn", Role::Ghost),
    };
    let mut row = Marked::said(mark::ASK, role, Role::Dim, asked.message.clone());
    row.note = vec![Run::of(role, word)];
    row.budget = usize::MAX;
    let answers: Vec<String> = response
        .as_ref()
        .and_then(|response| response.get("content"))
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .map(|(key, answer)| {
            if is_secret(&asked.requested_schema, key) {
                "a hidden answer".to_string()
            } else {
                answer_words(answer)
            }
        })
        .collect();
    if !answers.is_empty() {
        row.answer = Some(answers.join(" · "));
    }
    row
}

/// The code a turn refused for a login ends with.
const AUTH_REQUIRED: &str = "-32000";

/// The client's sentence for what failed and what the agent offers, over the
/// agent's own words, which are always kept.
fn error_row(error: &ErrorBody, now: u64) -> Marked {
    let mut said = Vec::new();
    let mut words = error.message.clone();
    if let Some(failure) = &error.failure {
        let mut sentence = match failure.category.as_str() {
            "access" => "The agent is not signed in.",
            "limit" => "The agent reached a limit.",
            "service" => "The agent's service reported an error.",
            "request" => "The agent could not process that request.",
            "connection" => "The agent lost its connection.",
            _ => "The agent reported a failure.",
        }
        .to_string();
        if let Some(resets_at) = failure.resets_at {
            let reset = match resets_at.saturating_sub(now) {
                0 => " The limit has reset.".to_string(),
                left => format!(" The limit resets in {}.", crate::usage::time_left(left)),
            };
            sentence.push_str(&reset);
        }
        for action in &failure.actions {
            let guidance = match action.as_str() {
                "login" => " Sign in to the agent on the server's machine.",
                "new_session" => " Start a new session to continue.",
                "retry" => " Try again.",
                _ => continue,
            };
            sentence.push_str(guidance);
        }
        said.push(Run::of(Role::Failure, format!("{sentence}\n")));
        if let Some(details) = &failure.details {
            words = format!("{words}\n{details}");
        }
        said.push(Run::of(Role::Dim, words));
    } else if error.code.as_deref() == Some(AUTH_REQUIRED) {
        let sentence =
            "The agent couldn't authenticate. Its login may have expired or been refused.\n";
        said.push(Run::of(Role::Failure, sentence));
        said.push(Run::of(Role::Dim, words));
    } else {
        said.push(Run::of(Role::Failure, words));
    }
    let mut row = Marked::new(mark::ERROR, Role::Failure, Name::Text(said));
    row.budget = usize::MAX;
    row
}

/// `None` for a turn that ended well.
fn stop_words(reason: &str) -> Option<String> {
    let known = match reason {
        "end_turn" => return None,
        "cancelled" => "cancelled",
        "refusal" => "refused",
        "max_tokens" => "out of tokens",
        "max_turn_requests" => "out of turns",
        "error" => "failed",
        other => return Some(other.replace('_', " ")),
    };
    Some(known.to_string())
}

/// The two largest units that fit, and nothing under a second.
pub(crate) fn duration(milliseconds: u64) -> Option<String> {
    let seconds = milliseconds / 1000;
    let (large, small) = match seconds {
        0 => return None,
        1..3600 => ((seconds / 60, 'm'), (seconds % 60, 's')),
        3600..86_400 => ((seconds / 3600, 'h'), (seconds % 3600 / 60, 'm')),
        _ => ((seconds / 86_400, 'd'), (seconds % 86_400 / 3600, 'h')),
    };
    let said: Vec<String> = [large, small]
        .into_iter()
        .filter(|(count, _)| *count > 0)
        .map(|(count, unit)| format!("{count}{unit}"))
        .collect();
    Some(said.join(" "))
}

/// The calls of a closed turn still `in_progress`: a call left `pending` is
/// not running, and a notice is no work of its own.
fn held(process: &[&TranscriptEntry]) -> usize {
    process
        .iter()
        .filter(|entry| match &entry.body {
            EntryBody::ToolCallUpdate(call) => {
                call.status.value() == Some(&ToolCallStatus::InProgress) && !calls::is_notice(call)
            }
            _ => false,
        })
        .count()
}

/// One unit, rounded down, and nothing under a second.
pub(crate) fn step_clock(milliseconds: u64) -> Option<String> {
    let seconds = milliseconds / 1000;
    Some(match seconds {
        0 => return None,
        1..60 => format!("{seconds}s"),
        60..3600 => format!("{}m", seconds / 60),
        3600..86_400 => format!("{}h", seconds / 3600),
        _ => format!("{}d", seconds / 86_400),
    })
}

fn is_marked(kind: &Kind) -> bool {
    matches!(kind, Kind::Marked(_) | Kind::Recap(_) | Kind::Attached(_))
}

/// Marked rows stack; prose, a prompt, a divider, a rule and the working line
/// stand apart from what is around them.
fn gap_between(above: &Kind, below: &Kind) -> bool {
    match (above, below) {
        (Kind::Prompt { .. }, Kind::Fold { .. } | Kind::Prompt { .. }) => false,
        (Kind::Fold { .. }, below) => !is_marked(below),
        (above, below) => !(is_marked(above) && is_marked(below)),
    }
}

fn spaced(rows: Vec<Row>) -> Vec<Row> {
    let mut spaced: Vec<Row> = Vec::with_capacity(rows.len() * 2);
    for row in rows {
        if let Some(above) = spaced.last()
            && gap_between(&above.kind, &row.kind)
        {
            spaced.push(Row {
                entry: row.entry,
                slot: Slot::Gap,
                kind: Kind::Gap,
            });
        }
        spaced.push(Row {
            kind: drawable(row.kind),
            ..row
        });
    }
    spaced
}

fn one_line_runs(runs: Vec<Run>) -> Vec<Run> {
    runs.into_iter()
        .map(|run| Run::new(one_line(&run.text), run.ink))
        .collect()
}

/// Text an agent, a tool or a person wrote is drawn and never obeyed, so what
/// would drive a terminal is taken out of every field before it is laid out.
/// Prose is cleaned where its Markdown is read.
fn drawable(kind: Kind) -> Kind {
    match kind {
        Kind::Prompt {
            text,
            from,
            references,
        } => Kind::Prompt {
            text: printable(&text),
            from: from.as_deref().map(one_line),
            references,
        },
        Kind::Marked(row) => Kind::Marked(Marked {
            source: row.source.as_deref().map(one_line),
            name: match row.name {
                Name::Text(runs) => Name::Text(
                    runs.into_iter()
                        .map(|run| Run::new(printable(&run.text), run.ink))
                        .collect(),
                ),
                Name::Path(path) => Name::Path(one_line(&path)),
                printed @ (Name::Command(_) | Name::Verbatim(_)) => printed,
            },
            note: one_line_runs(row.note),
            answer: row.answer.as_deref().map(printable),
            body: row
                .body
                .into_iter()
                .map(|body| match body {
                    Body::Log(text) => Body::Log(printable(&text)),
                    Body::Lines(lines) => {
                        Body::Lines(lines.into_iter().map(one_line_runs).collect())
                    }
                    Body::Steps(steps) => Body::Steps(
                        steps
                            .into_iter()
                            .map(|(mark, line)| (mark, one_line_runs(line)))
                            .collect(),
                    ),
                    cleaned => cleaned,
                })
                .collect(),
            ..row
        }),
        Kind::Working { mark, words, clock } => Kind::Working {
            mark,
            words: one_line(&words),
            clock,
        },
        Kind::Attached(names) => Kind::Attached(names.iter().map(|name| one_line(name)).collect()),
        Kind::Divider(words) => Kind::Divider(one_line(&words)),
        Kind::Rule(words) => Kind::Rule(words.as_deref().map(one_line)),
        ours @ (Kind::Fold { .. } | Kind::Prose { .. } | Kind::Recap(_) | Kind::Gap) => ours,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::background::Counts;

    const START: u64 = 1_800_000_000_000;

    fn entry(id: u64, turn: u64, body: &Value) -> TranscriptEntry {
        serde_json::from_value(json!({
            "id": id, "turn": turn, "recordedAt": START + id * 1000, "updatedAt": 0, "body": body,
        }))
        .expect("an entry decodes")
    }

    fn said(id: u64, turn: u64, kind: &str, text: &str) -> TranscriptEntry {
        entry(
            id,
            turn,
            &json!({
                "sessionUpdate": kind, "messageId": format!("m{id}"),
                "content": [{"type": "text", "text": text}],
            }),
        )
    }

    fn called(id: u64, turn: u64, kind: &str, title: &str) -> TranscriptEntry {
        entry(
            id,
            turn,
            &json!({
                "sessionUpdate": "tool_call_update", "toolCallId": format!("c{id}"),
                "title": title, "kind": kind, "status": "completed",
            }),
        )
    }

    fn ended(id: u64, turn: u64, reason: &str) -> TranscriptEntry {
        entry(
            id,
            turn,
            &json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": reason}),
        )
    }

    fn permission(id: u64, title: &str, option: &str) -> TranscriptEntry {
        entry(
            id,
            0,
            &json!({
                "sessionUpdate": "_sh.uniji/permission", "permissionId": format!("p{id}"),
                "title": title,
                "options": [{"optionId": "picked", "name": "Pick", "kind": option}],
                "outcome": {"outcome": "selected", "optionId": "picked"},
            }),
        )
    }

    /// What each row is and what it says, a gap as an empty line.
    fn read(entries: &[TranscriptEntry], level: Level, live: Live) -> Vec<String> {
        read_counting(entries, level, live, Counts::default())
    }

    fn counts(live: u32, paused: u32) -> Counts {
        Counts { live, paused }
    }

    /// [`read`] in a session whose server counts `background` pieces of work.
    fn read_counting(
        entries: &[TranscriptEntry],
        level: Level,
        live: Live,
        background: Counts,
    ) -> Vec<String> {
        let open = Open {
            entries,
            level,
            live,
            now: START + 60_000,
            cwd: None,
            background,
            title: &|_| None,
        };
        rows(&open)
            .into_iter()
            .map(|row| match row.kind {
                Kind::Prompt { text, .. } => format!("prompt: {text}"),
                Kind::Fold {
                    open,
                    label,
                    running,
                } => {
                    let held = if running > 0 {
                        format!(" · {running} running")
                    } else {
                        String::new()
                    };
                    format!(
                        "fold {}: {label}{held}",
                        if open { "open" } else { "closed" }
                    )
                }
                Kind::Prose { text, .. } => format!("prose: {text}"),
                Kind::Marked(row) => {
                    let note: String = row.note.iter().map(|run| run.text.as_str()).collect();
                    format!("{} {} [{note}]", row.mark, row.name.first_line())
                }
                Kind::Recap(marks) => format!("recap: {marks:?}"),
                Kind::Divider(words) => format!("divider: {words}"),
                Kind::Rule(words) => format!("rule: {}", words.unwrap_or_default()),
                Kind::Working { words, clock, .. } => {
                    format!("working: {words} {}", clock.unwrap_or_default())
                }
                Kind::Attached(names) => format!("attached: {}", names.join(", ")),
                Kind::Gap => String::new(),
            })
            .collect()
    }

    fn sent(id: u64, turn: u64, sender: Option<&str>, text: &str) -> TranscriptEntry {
        let mut body = json!({
            "sessionUpdate": "session_message", "messageId": format!("m{id}"),
            "content": [{"type": "text", "text": text}],
        });
        if let Some(sender) = sender {
            body["senderSessionId"] = json!(sender);
        }
        entry(id, turn, &body)
    }

    /// Each prompt's text and whom its caption names, with `title` as the session list.
    fn prompts(
        entries: &[TranscriptEntry],
        title: &dyn Fn(&str) -> Option<String>,
    ) -> Vec<(String, Option<String>)> {
        let open = Open {
            entries,
            level: Level::Minimal,
            live: Live::Settled,
            now: START + 60_000,
            cwd: None,
            background: Counts::default(),
            title,
        };
        rows(&open)
            .into_iter()
            .filter_map(|row| match row.kind {
                Kind::Prompt { text, from, .. } => Some((text, from)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_message_from_another_session_opens_its_turn_captioned_by_the_session_list() {
        let entries = [
            sent(1, 0, Some("lead"), "Review the fix"),
            said(2, 0, "agent_message", "Reviewing."),
            ended(3, 0, "end_turn"),
            sent(4, 1, Some("closed"), "And the tests"),
            ended(5, 1, "end_turn"),
            sent(6, 2, None, "Anyone there?"),
            said(7, 3, "user_message", "Thanks"),
        ];
        let listed = |id: &str| (id == "lead").then(|| "Fix login".to_string());
        let prompt = |text: &str, from: Option<&str>| (text.to_string(), from.map(str::to_string));
        assert_eq!(
            prompts(&entries, &listed),
            [
                prompt("Review the fix", Some("Fix login")),
                prompt("And the tests", Some("another agent")),
                prompt("Anyone there?", Some("another agent")),
                prompt("Thanks", None),
            ]
        );
    }

    fn turn() -> Vec<TranscriptEntry> {
        vec![
            said(1, 0, "user_message", "Fix the parser"),
            said(2, 0, "agent_thought", "Where is the fold?"),
            said(3, 0, "agent_message", "Looking at the fold first."),
            called(4, 0, "read", "Read fold.rs"),
            called(5, 0, "search", "grep fold"),
            called(6, 0, "edit", "Edit fold.rs"),
            said(7, 0, "agent_message", "Now the tests."),
            called(8, 0, "execute", "cargo test"),
            said(9, 0, "agent_message", "The parser is fixed."),
            ended(10, 0, "end_turn"),
        ]
    }

    #[test]
    fn each_level_shows_what_the_one_before_shows_and_more() {
        let turn = turn();
        assert_eq!(
            read(&turn, Level::Minimal, Live::Settled),
            [
                "prompt: Fix the parser",
                "fold closed: 4 steps · 8s",
                "",
                "prose: The parser is fixed.",
                "",
                "rule: ",
            ]
        );
        assert_eq!(
            read(&turn, Level::Extended, Live::Settled),
            [
                "prompt: Fix the parser",
                "fold closed: 4 steps · 8s",
                "",
                "prose: Looking at the fold first.",
                "",
                "prose: Now the tests.",
                "",
                "prose: The parser is fixed.",
                "",
                "rule: ",
            ]
        );
        assert_eq!(
            read(&turn, Level::Detailed, Live::Settled),
            [
                "prompt: Fix the parser",
                "fold open: 4 steps · 8s",
                "∴ Where is the fold? []",
                "",
                "prose: Looking at the fold first.",
                "",
                "recap: [('≡', 1), ('∗', 1), ('±', 1)]",
                "",
                "prose: Now the tests.",
                "",
                "$ cargo test []",
                "",
                "prose: The parser is fixed.",
                "",
                "rule: ",
            ]
        );
        let full = read(&turn, Level::Full, Live::Settled);
        assert_eq!(
            full[6..9],
            ["≡ Read fold.rs []", "∗ grep fold []", "± Edit fold.rs []"],
            "every call is a row once calls open"
        );
    }

    #[test]
    fn a_run_that_is_the_whole_process_is_not_a_recap() {
        let turn = vec![
            said(1, 0, "user_message", "Read both"),
            called(2, 0, "read", "Read a.rs"),
            called(3, 0, "read", "Read b.rs"),
            said(4, 0, "agent_message", "Read."),
            ended(5, 0, "end_turn"),
        ];
        assert_eq!(
            read(&turn, Level::Detailed, Live::Settled)[1..4],
            [
                "fold open: 2 steps · 3s",
                "≡ Read a.rs []",
                "≡ Read b.rs []"
            ]
        );
    }

    #[test]
    fn what_no_fold_may_hide_shows_at_minimal() {
        let progress = json!({
            "sessionUpdate": "agent_thought", "messageId": "m6",
            "content": [{"type": "text", "text": "Found the fold; wiring the hub next."}],
            "_meta": {"sh.uniji/message": {"progressUpdate": true}},
        });
        let compacted = json!({
            "sessionUpdate": "compaction_update", "compactionId": "k1", "status": "completed",
        });
        let turn = vec![
            said(1, 0, "user_message", "Deploy"),
            called(2, 0, "read", "Read deploy.sh"),
            said(3, 0, "agent_message", "I need to write the script."),
            permission(4, "Write deploy.sh", "reject_once"),
            permission(5, "Read notes.md", "allow_once"),
            entry(6, 0, &progress),
            entry(7, 0, &compacted),
            entry(8, 0, &json!({"sessionUpdate": "hologram", "x": 1})),
            entry(
                9,
                0,
                &json!({"sessionUpdate": "_sh.uniji/error", "message": "Rate limit reached"}),
            ),
            ended(10, 0, "error"),
        ];
        assert_eq!(
            read(&turn, Level::Minimal, Live::Settled),
            [
                "prompt: Deploy",
                "fold closed: 1 step · 8s",
                "",
                "prose: I need to write the script.",
                "",
                "? Write deploy.sh [refused]",
                "",
                "prose: Found the fold; wiring the hub next.",
                "",
                "divider: Context compacted",
                "",
                "□ an entry this client cannot read [hologram]",
                "! Rate limit reached []",
                "",
                "rule: failed",
            ],
            "the allowed permission and the call stay folded"
        );
    }

    #[test]
    fn a_waiting_permission_is_whole_at_the_full_level() {
        let script = "cd garden\ngit fetch\ngit rebase\nrm -rf .git";
        let mut waiting = permission(1, script, "allow_once");
        let EntryBody::Permission(asked) = &mut waiting.body else {
            panic!("a permission");
        };
        asked.outcome = None;
        let drawn = |level| {
            let rows = rows(&Open {
                entries: std::slice::from_ref(&waiting),
                level,
                live: Live::Waiting,
                now: START,
                cwd: None,
                background: Counts::default(),
                title: &|_| None,
            });
            crate::page::lay(&rows, 80, crate::marks::Marks::Plain, false)
                .iter()
                .map(|laid| laid.runs.iter().map(|run| run.text.as_str()).collect())
                .collect::<Vec<String>>()
                .join("\n")
        };
        for line in script.lines() {
            assert!(drawn(Level::Full).contains(line), "{line}");
        }
        assert!(drawn(Level::Minimal).contains("git fetch…"));
    }

    fn held_call(id: u64, turn: u64, status: &str) -> TranscriptEntry {
        entry(
            id,
            turn,
            &json!({
                "sessionUpdate": "tool_call_update", "toolCallId": format!("c{id}"),
                "title": "sleep 60", "kind": "execute", "status": status,
            }),
        )
    }

    #[test]
    fn a_closed_fold_counts_the_calls_still_running_while_the_server_counts_work() {
        let turns = [
            said(1, 0, "user_message", "Watch the build"),
            held_call(2, 0, "in_progress"),
            held_call(3, 0, "pending"),
            ended(4, 0, "end_turn"),
            said(5, 1, "user_message", "And now"),
            called(6, 1, "read", "README.md"),
            ended(7, 1, "end_turn"),
        ];
        let read = read_counting(&turns, Level::Minimal, Live::Settled, counts(1, 0));
        assert_eq!(read[1], "fold closed: 2 steps · 2s · 1 running");
        assert_eq!(
            read[6], "fold closed: 1 step · 1s",
            "a later turn holding nothing counts nothing"
        );
        assert_eq!(
            read_counting(&turns, Level::Minimal, Live::Settled, counts(0, 0))[1],
            "fold closed: 2 steps · 2s",
            "the server's count outranks a call left in progress"
        );

        let live = [
            said(1, 0, "user_message", "Watch the build"),
            held_call(2, 0, "in_progress"),
        ];
        assert_eq!(
            read_counting(&live, Level::Minimal, Live::Running, counts(1, 0))[1],
            "fold closed: 1 step · 58s",
            "a live turn holds nothing yet"
        );
    }

    #[test]
    fn a_count_of_paused_work_alone_holds_nothing_in_a_fold() {
        let turns = [
            said(1, 0, "user_message", "Watch the build"),
            held_call(2, 0, "in_progress"),
            held_call(3, 0, "paused"),
            ended(4, 0, "end_turn"),
        ];
        let paused_alone = read_counting(&turns, Level::Minimal, Live::Settled, counts(1, 1));
        assert_eq!(paused_alone[1], "fold closed: 2 steps · 2s");
        let one_runs = read_counting(&turns, Level::Minimal, Live::Settled, counts(2, 1));
        assert_eq!(one_runs[1], "fold closed: 2 steps · 2s · 1 running");
        let page = [turns[0].clone(), turns[1].clone(), turns[3].clone()];
        let off_page = read_counting(&page, Level::Minimal, Live::Settled, counts(1, 1));
        assert_eq!(off_page[1], "fold closed: 1 step · 2s");
        let running = read_counting(&page, Level::Minimal, Live::Settled, counts(2, 1));
        assert_eq!(running[1], "fold closed: 1 step · 2s · 1 running");
    }

    #[test]
    fn a_running_turn_ends_in_a_working_line_and_a_waiting_one_does_not() {
        let running = json!({
            "sessionUpdate": "tool_call_update", "toolCallId": "c2",
            "title": "cargo nextest run", "kind": "execute", "status": "in_progress",
        });
        let mut turn = vec![
            said(1, 0, "user_message", "Run the tests"),
            entry(2, 0, &running),
        ];
        assert_eq!(
            read(&turn, Level::Minimal, Live::Running),
            [
                "prompt: Run the tests",
                "fold closed: 1 step · 58s",
                "",
                "working: cargo nextest run 58s",
            ]
        );
        assert_eq!(
            read(&turn, Level::Minimal, Live::Waiting),
            ["prompt: Run the tests", "fold closed: 1 step · 58s"]
        );
        assert_eq!(
            read(&turn, Level::Minimal, Live::Settled),
            ["prompt: Run the tests", "fold closed: 1 step"],
            "a turn that is not running claims no clock"
        );

        turn.push(said(3, 0, "agent_message", "Streaming the ans"));
        assert_eq!(
            read(&turn, Level::Minimal, Live::Running)[2..],
            ["", "prose: Streaming the ans", "", "working: Writing 57s"]
        );
    }

    #[test]
    fn a_steer_opens_a_segment_and_only_the_last_shows_the_rule() {
        let turn = vec![
            said(1, 0, "user_message", "Start"),
            called(2, 0, "read", "Read a.rs"),
            said(3, 0, "user_message", "Also b.rs"),
            called(4, 0, "read", "Read b.rs"),
            said(5, 0, "agent_message", "Both read."),
            ended(6, 0, "end_turn"),
            said(7, 1, "user_message", "Thanks"),
            ended(8, 1, "end_turn"),
            ended(9, 2, "end_turn"),
            ended(10, 3, "cancelled"),
        ];
        assert_eq!(
            read(&turn, Level::Minimal, Live::Settled),
            [
                "prompt: Start",
                "fold closed: 1 step",
                "",
                "prompt: Also b.rs",
                "fold closed: 1 step · 2s",
                "",
                "prose: Both read.",
                "",
                "rule: ",
                "",
                "prompt: Thanks",
                "",
                "rule: ",
                "",
                "rule: cancelled",
            ],
            "a turn that drew nothing shows no rule unless it stopped badly"
        );
    }

    #[test]
    fn a_duration_is_its_two_largest_units() {
        assert_eq!(duration(999), None);
        assert_eq!(duration(18_000).as_deref(), Some("18s"));
        assert_eq!(duration(72_000).as_deref(), Some("1m 12s"));
        assert_eq!(duration(120_000).as_deref(), Some("2m"));
        assert_eq!(duration(3_900_000).as_deref(), Some("1h 5m"));
        assert_eq!(duration(93_600_000).as_deref(), Some("1d 2h"));
        assert_eq!(step_clock(59_999).as_deref(), Some("59s"));
        assert_eq!(step_clock(3_599_000).as_deref(), Some("59m"));
        assert_eq!(step_clock(500), None);
    }

    #[test]
    fn a_typed_failure_is_told_by_its_category_and_keeps_the_agents_words() {
        let typed = error_row(
            &serde_json::from_value(json!({
                "message": "The agent is temporarily rate limited.",
                "code": "session_failure",
                "failure": {"category": "limit", "details": "Resets at noon.",
                            "actions": ["retry", "hologram"]},
            }))
            .expect("decodes"),
            START,
        );
        let Name::Text(said) = &typed.name else {
            panic!("an error is words");
        };
        assert_eq!(said[0].text, "The agent reached a limit. Try again.\n");
        assert_eq!(
            said[1].text,
            "The agent is temporarily rate limited.\nResets at noon."
        );

        let quota = |now| {
            let row = error_row(
                &serde_json::from_value(json!({
                    "message": "The account has no available quota.",
                    "failure": {"category": "limit", "actions": [], "resetsAt": START},
                }))
                .expect("decodes"),
                now,
            );
            row.name.first_line()
        };
        assert_eq!(
            quota(START - 3 * 3_600_000 - 12 * 60_000),
            "The agent reached a limit. The limit resets in 3h 12m."
        );
        assert_eq!(
            quota(START),
            "The agent reached a limit. The limit has reset."
        );

        let refused = error_row(
            &ErrorBody {
                message: "Authentication required".to_string(),
                code: Some(AUTH_REQUIRED.to_string()),
                failure: None,
            },
            START,
        );
        assert!(
            refused
                .name
                .first_line()
                .starts_with("The agent couldn't authenticate.")
        );

        let plain = error_row(
            &ErrorBody {
                message: "boom".to_string(),
                code: Some("-32603".to_string()),
                failure: None,
            },
            START,
        );
        assert_eq!(plain.name.first_line(), "boom");
    }
}
