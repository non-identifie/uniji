//! Background work: what the open session's agent left running after its turn
//! ended, what is paused, and what has finished since, read in a view the
//! palette opens.

use std::cell::Cell;
use std::collections::HashMap;

use crossterm::event::{KeyCode, KeyEvent};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Clear, Paragraph};
use uniji_protocol::entry::v2::ToolCallStatus;
use uniji_protocol::entry::{EntryBody, TranscriptEntry, TurnIndex};

use crate::calls::{self, Around};
use crate::capabilities::Capabilities;
use crate::marks::Marks;
use crate::text::fit;
use crate::theme::Role;
use crate::theme::Scheme;
use crate::transcript::{Level, duration, step_clock};

const WIDTH: u16 = 76;
/// The least of the panes worth leaving beside the view on each side.
const LEDGE: u16 = 6;
const SEPARATOR: &str = " · ";
const WAKES: &str = "Running until each one ends. The agent wakes when they report.";
const NONE: &str = "Nothing runs in the background.";

pub(crate) const HINTS: [(&str, &str); 2] = [("up/down", "scroll"), ("esc", "close")];

/// Whether the server's `background` counts running work, and not only the
/// paused calls it includes.
pub(crate) fn counts_running(entries: &[TranscriptEntry], background: u32) -> bool {
    let paused = entries
        .iter()
        .filter(|entry| {
            matches!(&entry.body, EntryBody::ToolCallUpdate(call)
                if !calls::is_notice(call)
                    && call.status.value() == Some(&ToolCallStatus::Paused))
        })
        .count();
    usize::try_from(background).unwrap_or(usize::MAX) > paused
}

/// One piece of background work, read from the call that started it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Task {
    mark: char,
    title: String,
    kind: String,
    state: State,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// Since when, zero where the start is unknown.
    Running(u64),
    Paused,
    /// How it ended, and how long it ran where both ends are known.
    Finished(Ended, Option<u64>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ended {
    Done,
    Failed,
    Cancelled,
}

/// What the view lists of a session: the server's count, every call of a closed
/// turn that ran on past its turn's end, and every paused call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Work {
    pub(crate) background: u32,
    pub(crate) tasks: Vec<Task>,
}

impl Work {
    /// Running work first, in the order it started, then paused work, then
    /// finished work, the latest to finish first. A call left `in_progress`
    /// runs only while the server counts more than the paused calls, a call
    /// left `pending` never ran, and a finished call is listed only where it
    /// moved after its turn's end.
    pub(crate) fn of(entries: &[TranscriptEntry], background: u32) -> Self {
        let ends: HashMap<TurnIndex, u64> = entries
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
            .map(|entry| (entry.turn, entry.recorded_at))
            .collect();
        let counts_running = counts_running(entries, background);
        let terminals = HashMap::new();
        let around = Around {
            terminals: &terminals,
            cwd: None,
            level: Level::Minimal,
        };
        let mut running = Vec::new();
        let mut paused = Vec::new();
        let mut finished = Vec::new();
        for entry in entries {
            let EntryBody::ToolCallUpdate(call) = &entry.body else {
                continue;
            };
            let status = call.status.value().cloned().unwrap_or_default();
            let ended_at = ends.get(&entry.turn).copied();
            if calls::is_notice(call) || (ended_at.is_none() && status != ToolCallStatus::Paused) {
                continue;
            }
            let moved_after =
                ended_at.is_some_and(|ended_at| ended_at > 0 && entry.updated_at > ended_at);
            let ran = (entry.recorded_at > 0 && entry.updated_at >= entry.recorded_at)
                .then(|| entry.updated_at - entry.recorded_at);
            let state = match status {
                ToolCallStatus::InProgress if counts_running => State::Running(entry.recorded_at),
                ToolCallStatus::Paused => State::Paused,
                ToolCallStatus::Completed if moved_after => State::Finished(Ended::Done, ran),
                ToolCallStatus::Failed if moved_after => State::Finished(Ended::Failed, ran),
                ToolCallStatus::Cancelled if moved_after => State::Finished(Ended::Cancelled, ran),
                _ => continue,
            };
            let row = calls::row(call, around);
            let task = Task {
                mark: row.mark,
                title: row.name.first_line(),
                kind: calls::work_word(call),
                state,
            };
            match state {
                State::Running(_) => running.push(task),
                State::Paused => paused.push(task),
                State::Finished(..) => finished.push((entry.updated_at, task)),
            }
        }
        finished.sort_by_key(|(at, _)| std::cmp::Reverse(*at));
        running.extend(paused);
        running.extend(finished.into_iter().map(|(_, task)| task));
        Self {
            background,
            tasks: running,
        }
    }

    /// Whether there is anything to list.
    pub(crate) fn is_empty(&self) -> bool {
        self.background == 0 && self.tasks.is_empty()
    }

    /// The server's count less the paused calls it includes.
    fn running(&self) -> u32 {
        let paused = self
            .tasks
            .iter()
            .filter(|task| task.state == State::Paused)
            .count();
        self.background
            .saturating_sub(u32::try_from(paused).unwrap_or(u32::MAX))
    }

    /// `N running` from the server's count rather than the calls, then what is
    /// paused and what has finished.
    fn header(&self) -> String {
        let count = |wanted: fn(&State) -> bool| {
            self.tasks.iter().filter(|task| wanted(&task.state)).count()
        };
        let paused = count(|state| *state == State::Paused);
        let finished = count(|state| matches!(state, State::Finished(..)));
        let said: Vec<String> = [
            (self.running() > 0).then(|| format!("{} running", self.running())),
            (paused > 0).then(|| format!("{paused} paused")),
            (finished > 0).then(|| format!("{finished} finished")),
        ]
        .into_iter()
        .flatten()
        .collect();
        if said.is_empty() {
            return NONE.to_string();
        }
        said.join(SEPARATOR)
    }

    fn lines(&self, now: u64, width: usize, marks: Marks, colour: Scheme) -> Vec<Line<'static>> {
        let style = |role: Role| role.style(colour);
        let header = if self.running() > 0 {
            Role::Working
        } else {
            Role::Dim
        };
        let mut lines = vec![
            Line::styled(format!(" {}", self.header()), style(header)),
            Line::default(),
        ];
        for task in &self.tasks {
            let (lead, lead_role) = match task.state {
                State::Running(_) => (marks.glyph(task.mark), Role::Working),
                State::Paused => ('‖', Role::Attention),
                State::Finished(..) => (marks.glyph(task.mark), Role::Faint),
            };
            let room = width.saturating_sub(4);
            lines.push(Line::from(vec![
                Span::styled(format!(" {lead} "), style(lead_role)),
                Span::raw(fit(&task.title, room)),
            ]));
            let (word, role) = task.state.word(now);
            lines.push(Line::from(vec![
                Span::styled(format!("   {}{SEPARATOR}", task.kind), style(Role::Ghost)),
                Span::styled(word, style(role)),
            ]));
        }
        if self.running() > 0 {
            if !self.tasks.is_empty() {
                lines.push(Line::default());
            }
            lines.push(Line::styled(
                format!(" {}", fit(WAKES, width.saturating_sub(2))),
                style(Role::Dim),
            ));
        }
        lines
    }
}

impl State {
    fn word(self, now: u64) -> (String, Role) {
        match self {
            Self::Running(since) => {
                let clock = (since > 0 && now >= since)
                    .then(|| step_clock(now - since))
                    .flatten();
                let words = clock.map_or_else(
                    || "running".to_string(),
                    |clock| format!("running{SEPARATOR}{clock}"),
                );
                (words, Role::Working)
            }
            Self::Paused => ("paused".to_string(), Role::Attention),
            Self::Finished(how, ran) => {
                let (word, role) = match how {
                    Ended::Done => ("done", Role::Faint),
                    Ended::Failed => ("failed", Role::Attention),
                    Ended::Cancelled => ("cancelled", Role::Ghost),
                };
                let words = ran.and_then(duration).map_or_else(
                    || word.to_string(),
                    |ran| format!("{word}{SEPARATOR}ran {ran}"),
                );
                (words, role)
            }
        }
    }
}

/// The open view: how far its list is scrolled.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct View {
    top: usize,
    /// How many lines the view last had no room for, since drawing takes
    /// `&self` and the keys scroll by what it drew.
    hidden: Cell<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Stay,
    Close,
}

impl View {
    pub(crate) fn press(&mut self, key: KeyEvent) -> Outcome {
        match key.code {
            KeyCode::Esc => return Outcome::Close,
            KeyCode::Up => self.top = self.top.saturating_sub(1),
            KeyCode::Down if self.top < self.hidden.get() => self.top += 1,
            _ => {}
        }
        Outcome::Stay
    }

    pub(crate) fn draw(
        &self,
        frame: &mut Frame,
        body: Rect,
        work: &Work,
        now: u64,
        capabilities: Capabilities,
    ) {
        let width = if body.width < WIDTH + 2 * LEDGE {
            body.width
        } else {
            WIDTH
        };
        let area = Rect {
            x: body.x + (body.width - width) / 2,
            y: body.y,
            width,
            height: body.height,
        };
        let block = Block::bordered().title(" Background work ");
        let inner = block.inner(area);
        frame.render_widget(Clear, area);
        frame.render_widget(block, area);

        let lines = work.lines(
            now,
            usize::from(inner.width),
            capabilities.marks,
            capabilities.scheme(),
        );
        let hidden = lines.len().saturating_sub(usize::from(inner.height));
        self.hidden.set(hidden);
        let top = u16::try_from(self.top.min(hidden)).unwrap_or(u16::MAX);
        frame.render_widget(Paragraph::new(lines).scroll((top, 0)), inner);
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    const START: u64 = 1_800_000_000_000;
    const SECOND: u64 = 1000;

    fn entry(id: u64, turn: u64, at: (u64, u64), body: &Value) -> TranscriptEntry {
        serde_json::from_value(json!({
            "id": id, "turn": turn, "recordedAt": at.0, "updatedAt": at.1, "body": body,
        }))
        .expect("an entry decodes")
    }

    fn call(id: u64, at: (u64, u64), members: &Value) -> TranscriptEntry {
        let mut body = json!({
            "sessionUpdate": "tool_call_update", "toolCallId": format!("c{id}"),
            "title": format!("task {id}"), "kind": "execute",
        });
        for (name, member) in members.as_object().expect("an object") {
            body[name] = member.clone();
        }
        entry(id, 0, at, &body)
    }

    fn turn_end(id: u64, at: u64) -> TranscriptEntry {
        entry(
            id,
            0,
            (at, 0),
            &json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "end_turn"}),
        )
    }

    fn said(work: &Work, now: u64) -> Vec<String> {
        work.tasks
            .iter()
            .map(|task| format!("{}: {} · {}", task.title, task.kind, task.state.word(now).0))
            .collect()
    }

    #[test]
    fn running_work_comes_first_and_finished_work_says_how_it_ended() {
        let end = START + 10 * SECOND;
        let entries = [
            call(1, (START, START + SECOND), &json!({"status": "completed"})),
            call(
                2,
                (START + SECOND, end + 5 * SECOND),
                &json!({"status": "completed"}),
            ),
            call(
                3,
                (START + 2 * SECOND, 0),
                &json!({"status": "in_progress"}),
            ),
            call(4, (START + 3 * SECOND, 0), &json!({"status": "pending"})),
            call(
                5,
                (START + 4 * SECOND, end + 90 * SECOND),
                &json!({"status": "failed", "_meta": {"sh.uniji/toolCall": {"source": {"type": "agent"}}}}),
            ),
            call(6, (START + 5 * SECOND, 0), &json!({"status": "paused"})),
            turn_end(7, end),
        ];
        let now = START + 200 * SECOND;
        let work = Work::of(&entries, 2);
        assert_eq!(
            said(&work, now),
            [
                "task 3: shell · running · 3m",
                "task 6: shell · paused",
                "task 5: sub-agent · failed · ran 1m 36s",
                "task 2: shell · done · ran 14s",
            ]
        );
        assert_eq!(work.header(), "1 running · 1 paused · 2 finished");
    }

    #[test]
    fn the_servers_count_outranks_a_call_left_in_progress() {
        let entries = [
            call(1, (START, 0), &json!({"status": "in_progress"})),
            turn_end(2, START + SECOND),
        ];
        let work = Work::of(&entries, 0);
        assert_eq!(work.tasks, []);
        assert!(work.is_empty());
        assert_eq!(Work::of(&entries, 2).header(), "2 running");
    }

    #[test]
    fn a_count_of_paused_work_alone_runs_nothing() {
        let entries = [
            call(1, (START, 0), &json!({"status": "in_progress"})),
            call(2, (START, 0), &json!({"status": "paused"})),
            turn_end(3, START + SECOND),
        ];
        let work = Work::of(&entries, 1);
        assert_eq!(said(&work, START), ["task 2: shell · paused"]);
        assert_eq!(work.header(), "1 paused");
        assert_eq!(Work::of(&entries, 0).header(), "1 paused");
    }

    #[test]
    fn a_paused_call_of_a_live_turn_is_listed() {
        let live = [call(1, (START, 0), &json!({"status": "paused"}))];
        let work = Work::of(&live, 1);
        assert_eq!(said(&work, START), ["task 1: shell · paused"]);
        assert_eq!(work.header(), "1 paused");
    }

    #[test]
    fn a_live_turn_and_a_notice_hold_no_background_work() {
        let live = [call(1, (START, 0), &json!({"status": "in_progress"}))];
        assert_eq!(Work::of(&live, 1).tasks, []);

        let notice = [
            call(
                1,
                (START, START + 5 * SECOND),
                &json!({"status": "completed", "_meta": {"sh.uniji/toolCall": {"role": {"type": "task_report"}}}}),
            ),
            turn_end(2, START + SECOND),
        ];
        assert_eq!(Work::of(&notice, 0).tasks, []);
    }
}
