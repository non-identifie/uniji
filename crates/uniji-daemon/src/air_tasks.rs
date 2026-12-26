//! An adapter's background shells, `Monitor`s and workflows, read through
//! `JetBrains` AIR's private `asyncTasks` extension.
//!
//! A stopgap until the daemon speaks ACP v2 to its adapters, whose session
//! `background` list replaces it; delete this module then.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use agent_client_protocol::v1::schema::{
    SessionNotification, SessionUpdate, Terminal, ToolCallContent, ToolCallStatus, ToolCallUpdate,
};
use agent_client_protocol::{JsonRpcRequest, JsonRpcResponse};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::watch;
use uniji_protocol::entry::{EntryBody, EntryId, TranscriptEntry, v2};
use uniji_protocol::tool_call::ToolCallStep;
use uniji_server::air::AirName;
use uniji_server::fold::amend_held_call;
use uniji_server::sink::TranscriptSink;

use crate::acp::DaemonSink;
use crate::air_subagents::SubagentEnd;
use crate::session_file::Transcript;
use crate::session_view::publish_session_changed;
use crate::state::SharedState;

/// Where an adapter says a background task stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TaskState {
    /// The task is running.
    Running,
    /// The task is suspended and can resume.
    Paused,
    /// The task ended on its own.
    Completed,
    /// The task ended in error.
    Failed,
    /// The task was stopped, by a request or by the adapter's own reading.
    Stopped,
}

impl TaskState {
    fn is_live(self) -> bool {
        matches!(self, Self::Running | Self::Paused)
    }
}

/// `_session/async_task/stop`, and its reply. `stopped: false` is the adapter
/// declining: a task unknown, ended, not stoppable, or already being stopped.
/// The ACP backend page, § claude-agent-acp's AIR extension.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "_session/async_task/stop", response = StopReply)]
#[serde(rename_all = "camelCase")]
pub struct StopRequest {
    /// The adapter's id of the session the task belongs to.
    pub session_id: String,
    /// The adapter's id of the task to stop.
    pub async_task_id: String,
}

/// The adapter's answer to a [`StopRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonRpcResponse)]
pub struct StopReply {
    pub(crate) stopped: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AsyncTaskUpdate {
    Spawned {
        id: String,
        tool_call_id: Option<String>,
        can_stop: bool,
        output_file: Option<String>,
    },
    State {
        id: String,
        state: TaskState,
        tool_call_id: Option<String>,
        output_file: Option<String>,
    },
    Progress {
        id: String,
        tool_call_id: Option<String>,
        output_file: Option<String>,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Wire {
    async_task_id: String,
    state: Option<TaskState>,
    tool_call_id: Option<String>,
    #[serde(default)]
    can_stop: bool,
    output_file_path: Option<String>,
}

impl AsyncTaskUpdate {
    /// `None` when `update` is not one of the extension's three kinds.
    #[must_use]
    pub(crate) fn parse(update: &Value) -> Option<Result<Self, serde_json::Error>> {
        let kind = update.get("sessionUpdate").and_then(Value::as_str)?;
        let kind = AirName::spelled_among(
            kind,
            &[
                AirName::AsyncTaskSpawned,
                AirName::AsyncTaskStateUpdate,
                AirName::AsyncTaskProgress,
            ],
        )?;
        Some(Wire::deserialize(update).and_then(|wire| {
            let Wire {
                async_task_id: id,
                state,
                tool_call_id,
                can_stop,
                output_file_path: output_file,
            } = wire;
            Ok(match (kind, state) {
                (AirName::AsyncTaskSpawned, _) => Self::Spawned {
                    id,
                    tool_call_id,
                    can_stop,
                    output_file,
                },
                (AirName::AsyncTaskProgress, _) => Self::Progress {
                    id,
                    tool_call_id,
                    output_file,
                },
                (_, Some(state)) => Self::State {
                    id,
                    state,
                    tool_call_id,
                    output_file,
                },
                (_, None) => return Err(serde::de::Error::missing_field("state")),
            })
        }))
    }
}

#[derive(Debug, Clone)]
struct Task {
    state: TaskState,
    tool_call_id: Option<String>,
    can_stop: bool,
    stop_asked: bool,
    output_file: Option<String>,
    tail_end: Option<Arc<watch::Sender<bool>>>,
    subagent: Option<Subagent>,
}

/// What a sub-agent's task holds beyond a task's.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Subagent {
    /// The child's last message so far, which its call ends with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<Report>,
    /// The child sessions this child started, whose updates fold into its call.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nested: Vec<String>,
}

/// A sub-agent's last message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Report {
    /// The message's id, when the adapter names one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// The message's text.
    pub text: String,
    /// The adapter host's sequence number of the last chunk added.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
}

/// A chunk of a sub-agent's last message, as the session file keeps it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ReportChunk {
    /// The sub-agent's child session, its task's id.
    pub child: String,
    /// The message's id, when the adapter names one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// The chunk's text.
    pub text: String,
    /// The adapter host's sequence number of the update that carried it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
}

impl ReportChunk {
    /// Adds the chunk to the report of its task among `tasks`, when that is a sub-agent's.
    pub(crate) fn add_to(self, tasks: &mut [KeptTask]) {
        let task = tasks.iter_mut().find(|task| task.id == self.child);
        if let Some(subagent) = task.and_then(|task| task.subagent.as_mut()) {
            subagent.append_report(self.message_id, &self.text, self.seq);
        }
    }
}

impl Subagent {
    /// Adds a chunk of the child's message to its report; a new message starts it
    /// over, so the report is the child's last message. A chunk the adapter host
    /// replays after it was added is not added again, and answers `false`.
    pub(crate) fn append_report(
        &mut self,
        message_id: Option<String>,
        text: &str,
        seq: Option<u64>,
    ) -> bool {
        let last = self.report.as_ref().and_then(|report| report.seq);
        if seq.zip(last).is_some_and(|(seq, last)| seq <= last) {
            return false;
        }
        match &mut self.report {
            Some(report) if report.message_id == message_id => {
                report.text.push_str(text);
                report.seq = seq.or(report.seq);
            }
            report => {
                *report = Some(Report {
                    message_id,
                    text: text.to_string(),
                    seq,
                });
            }
        }
        true
    }
}

impl Task {
    fn bind(&mut self, tool_call_id: Option<String>) {
        self.tool_call_id = tool_call_id.or(self.tool_call_id.take());
    }

    fn note_output(&mut self, output_file: Option<String>) {
        self.output_file = output_file.or(self.output_file.take());
    }

    fn end_tail(&self) {
        if let Some(tail_end) = &self.tail_end {
            tail_end.send_replace(true);
        }
    }

    fn reading(&self) -> Option<CallReading> {
        let status = match self.state {
            TaskState::Running => v2::ToolCallStatus::InProgress,
            TaskState::Paused => v2::ToolCallStatus::Paused,
            TaskState::Failed => v2::ToolCallStatus::Failed,
            TaskState::Stopped if self.stop_asked => v2::ToolCallStatus::Cancelled,
            // The adapter also says `stopped` from its level reading, with no
            // one having asked, then corrects it.
            TaskState::Completed | TaskState::Stopped => v2::ToolCallStatus::Completed,
        };
        Some(CallReading {
            tool_call_id: self.tool_call_id.clone()?,
            status,
            cancellable: self.can_stop && self.state.is_live(),
        })
    }
}

/// A live task as the transcript keeps it, so a daemon re-attaching to the
/// host that still runs it can count it again.
/// The adapter-host design page, § What the daemon's restore becomes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct KeptTask {
    /// The adapter's id of the task.
    pub id: String,
    /// Where the task stood when the transcript last read it.
    pub state: TaskState,
    /// The call the task is shown on, once the adapter has named it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    /// Whether the adapter can stop the task.
    #[serde(default)]
    pub can_stop: bool,
    /// The file the adapter writes the task's output to, when it has named one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_file: Option<String>,
    /// A stop this daemon asked for, so the `stopped` that answers it after a
    /// restart still reads as a cancel.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stop_asked: bool,
    /// A sub-agent's, whose child session's id is the task's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent: Option<Subagent>,
}

/// What the call that started a task should read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CallReading {
    pub(crate) tool_call_id: String,
    pub(crate) status: v2::ToolCallStatus,
    pub(crate) cancellable: bool,
}

impl CallReading {
    pub(crate) fn applied_to(&self, call: v2::ToolCallUpdate) -> v2::ToolCallUpdate {
        uniji_server::fold::cancellable(call.status(self.status.clone()), self.cancellable)
    }
}

/// Ended tasks stay, up to `ENDED_KEPT`, so a corrected end or a late call id
/// still reaches the call.
#[derive(Debug, Clone, Default)]
pub struct AsyncTasks {
    tasks: HashMap<String, Task>,
    ended: VecDeque<String>,
    steps: HashMap<String, Steps>,
}

const ENDED_KEPT: usize = 64;

/// A sub-agent's steps: how many its call holds, and those not on it yet.
#[derive(Debug, Clone, Default)]
struct Steps {
    sent: usize,
    waiting: Vec<ToolCallStep>,
}

/// Steps wait until they are more than one in this many of those sent: each send rewrites the
/// call's whole list, so sending every step grows the session file with the square of them.
const SENT_PER_WAITING: usize = 10;

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Applied {
    /// The row's `background` or `backgroundPaused` moved.
    pub(crate) count_changed: bool,
    pub(crate) call: Option<CallReading>,
    pub(crate) follow: Option<Follow>,
}

/// A live background task whose output file the daemon starts reading into
/// its call's terminal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Follow {
    pub(crate) task_id: String,
    pub(crate) tool_call_id: String,
    pub(crate) output_file: String,
    /// The bytes of the file the call's terminal already holds.
    pub(crate) from: u64,
}

impl AsyncTasks {
    /// A state for a task never spawned is dropped: claude-agent-acp
    /// guarantees a spawn before any state, so one without is a task from
    /// before this daemon bound the session.
    pub(crate) fn apply(&mut self, update: AsyncTaskUpdate) -> Applied {
        let before = (self.live(), self.paused());
        let id = match &update {
            AsyncTaskUpdate::Spawned { id, .. }
            | AsyncTaskUpdate::Progress { id, .. }
            | AsyncTaskUpdate::State { id, .. } => id.clone(),
        };
        let call = match update {
            AsyncTaskUpdate::Spawned {
                id,
                tool_call_id,
                can_stop,
                output_file,
            } => {
                let task = self.tasks.entry(id).or_insert(Task {
                    state: TaskState::Running,
                    tool_call_id: None,
                    can_stop,
                    stop_asked: false,
                    output_file: None,
                    tail_end: None,
                    subagent: None,
                });
                task.can_stop = can_stop;
                task.bind(tool_call_id);
                task.note_output(output_file);
                task.reading()
            }
            AsyncTaskUpdate::Progress {
                id,
                tool_call_id,
                output_file,
            } => self.tasks.get_mut(&id).and_then(|task| {
                let newly_bound = tool_call_id.is_some() && task.tool_call_id != tool_call_id;
                task.bind(tool_call_id);
                task.note_output(output_file);
                if newly_bound { task.reading() } else { None }
            }),
            AsyncTaskUpdate::State {
                id,
                state,
                tool_call_id,
                output_file,
            } => {
                let Some(task) = self.tasks.get_mut(&id) else {
                    return Applied::default();
                };
                task.bind(tool_call_id);
                task.note_output(output_file);
                let was_live = task.state.is_live();
                if !was_live && state.is_live() {
                    None
                } else {
                    task.state = state;
                    let reading = task.reading();
                    if was_live && !state.is_live() {
                        task.end_tail();
                        self.keep_ended(id);
                    }
                    reading
                }
            }
        };
        Applied {
            count_changed: (self.live(), self.paused()) != before,
            call,
            follow: self.follow(&id),
        }
    }

    /// Once per task, and only while it runs: a task that ended before its
    /// call was named has nothing left to stream.
    fn follow(&mut self, id: &str) -> Option<Follow> {
        let task = self.tasks.get_mut(id)?;
        if task.tail_end.is_some() || !task.state.is_live() {
            return None;
        }
        let tool_call_id = task.tool_call_id.clone()?;
        let output_file = task.output_file.clone()?;
        task.tail_end = Some(Arc::new(watch::channel(false).0));
        Some(Follow {
            task_id: id.to_string(),
            tool_call_id,
            output_file,
            from: 0,
        })
    }

    /// Flips to `true` when the task [`Applied::follow`] named ends, and
    /// closes once the daemon forgets it.
    #[must_use]
    pub(crate) fn tail_end(&self, task_id: &str) -> Option<watch::Receiver<bool>> {
        self.tasks
            .get(task_id)?
            .tail_end
            .as_ref()
            .map(|tail_end| tail_end.subscribe())
    }

    #[must_use]
    pub(crate) fn tailed(&self, tool_call_id: &str) -> bool {
        self.tasks.values().any(|task| {
            task.tail_end.is_some() && task.tool_call_id.as_deref() == Some(tool_call_id)
        })
    }

    /// The task to stop for `tool_call_id`, marked so its `stopped` reads as
    /// the cancel it answers. Marked before the request goes out, because the
    /// adapter announces the end before it replies.
    pub(crate) fn claim_stop(&mut self, tool_call_id: &str) -> Option<String> {
        self.tasks.iter_mut().find_map(|(id, task)| {
            (task.can_stop
                && !task.stop_asked
                && task.state.is_live()
                && task.tool_call_id.as_deref() == Some(tool_call_id))
            .then(|| {
                task.stop_asked = true;
                id.clone()
            })
        })
    }

    pub(crate) fn release_stop(&mut self, task_id: &str) {
        if let Some(task) = self.tasks.get_mut(task_id) {
            task.stop_asked = false;
        }
    }

    fn keep_ended(&mut self, id: String) {
        self.ended.push_back(id);
        while self.ended.len() > ENDED_KEPT {
            if let Some(oldest) = self.ended.pop_front() {
                self.tasks.remove(&oldest);
            }
        }
    }

    /// Paused tasks included, as ACP v2 counts them as live background work.
    fn live(&self) -> u32 {
        let live = self
            .tasks
            .values()
            .filter(|task| task.state.is_live())
            .count();
        u32::try_from(live).unwrap_or(u32::MAX)
    }

    /// Absent at zero: an adapter without native sub-agent sessions reports no
    /// sub-agent, so a `0` would claim more than the daemon knows.
    #[must_use]
    pub fn background(&self) -> Option<u32> {
        Some(self.live()).filter(|live| *live > 0)
    }

    /// How many of [`Self::background`] are paused, absent at zero.
    #[must_use]
    pub fn paused(&self) -> Option<u32> {
        let paused = self
            .tasks
            .values()
            .filter(|task| task.state == TaskState::Paused)
            .count();
        Some(u32::try_from(paused).unwrap_or(u32::MAX)).filter(|paused| *paused > 0)
    }

    /// The live tasks, in a stable order so an unchanged set compares equal.
    #[must_use]
    pub(crate) fn kept(&self) -> Vec<KeptTask> {
        let mut kept: Vec<KeptTask> = self
            .tasks
            .iter()
            .filter(|(_, task)| task.state.is_live())
            .map(|(id, task)| KeptTask {
                id: id.clone(),
                state: task.state,
                tool_call_id: task.tool_call_id.clone(),
                can_stop: task.can_stop,
                output_file: task.output_file.clone(),
                stop_asked: task.stop_asked,
                subagent: task.subagent.clone(),
            })
            .collect();
        kept.sort_by(|a, b| a.id.cmp(&b.id));
        kept
    }

    /// The tasks a previous daemon kept. A task it was following reads as
    /// followed, so no update restarts its tail from the file's start and
    /// writes the output the transcript already holds a second time;
    /// [`resume_tails`] takes it on from where the terminal stopped.
    #[must_use]
    pub(crate) fn from_kept(kept: Vec<KeptTask>) -> Self {
        let tasks = kept
            .into_iter()
            .filter(|task| task.state.is_live())
            .map(|kept| {
                let followed = kept.tool_call_id.is_some() && kept.output_file.is_some();
                let task = Task {
                    state: kept.state,
                    tool_call_id: kept.tool_call_id,
                    can_stop: kept.can_stop,
                    stop_asked: kept.stop_asked,
                    output_file: kept.output_file,
                    tail_end: followed.then(|| Arc::new(watch::channel(false).0)),
                    subagent: kept.subagent,
                };
                (kept.id, task)
            })
            .collect();
        Self {
            tasks,
            ended: VecDeque::new(),
            steps: HashMap::new(),
        }
    }

    /// The live tasks marked followed, each with the signal its tail ends on.
    fn followed(&self) -> Vec<(Follow, watch::Receiver<bool>)> {
        self.tasks
            .iter()
            .filter(|(_, task)| task.state.is_live())
            .filter_map(|(id, task)| {
                let follow = Follow {
                    task_id: id.clone(),
                    tool_call_id: task.tool_call_id.clone()?,
                    output_file: task.output_file.clone()?,
                    from: 0,
                };
                Some((follow, task.tail_end.as_ref()?.subscribe()))
            })
            .collect()
    }

    /// The state of the live task `tool_call_id` started, if any.
    #[must_use]
    pub(crate) fn holding(&self, tool_call_id: &str) -> Option<TaskState> {
        self.tasks.values().find_map(|task| {
            (task.state.is_live() && task.tool_call_id.as_deref() == Some(tool_call_id))
                .then_some(task.state)
        })
    }

    #[must_use]
    pub(crate) fn ended_call(&self, tool_call_id: &str) -> bool {
        self.tasks
            .values()
            .any(|task| !task.state.is_live() && task.tool_call_id.as_deref() == Some(tool_call_id))
    }

    /// A sub-agent's child session starts, shown on `tool_call_id`. A second spawn of
    /// a known child changes nothing.
    pub(crate) fn spawn_subagent(&mut self, child: &str, tool_call_id: String) -> Applied {
        if self.tasks.contains_key(child) {
            return Applied::default();
        }
        self.tasks.insert(
            child.to_string(),
            Task {
                state: TaskState::Running,
                tool_call_id: Some(tool_call_id),
                can_stop: false,
                stop_asked: false,
                output_file: None,
                tail_end: None,
                subagent: Some(Subagent::default()),
            },
        );
        Applied {
            count_changed: true,
            ..Applied::default()
        }
    }

    /// A sub-agent's child session ends. `cancelled` reads as a cancel, as a stop
    /// this daemon asked for does.
    pub(crate) fn end_subagent(&mut self, child: &str, end: SubagentEnd) -> Applied {
        let state = match end {
            SubagentEnd::Completed => TaskState::Completed,
            SubagentEnd::Failed | SubagentEnd::Disconnected => TaskState::Failed,
            SubagentEnd::Cancelled => {
                if let Some(task) = self.tasks.get_mut(child) {
                    task.stop_asked = true;
                }
                TaskState::Stopped
            }
        };
        self.apply(AsyncTaskUpdate::State {
            id: child.to_string(),
            state,
            tool_call_id: None,
            output_file: None,
        })
    }

    /// The live sub-agents' child session ids, each with the children it started.
    pub(crate) fn subagents(&self) -> impl Iterator<Item = (&str, &[String])> {
        self.tasks.iter().filter_map(|(id, task)| {
            let subagent = task.subagent.as_ref().filter(|_| task.state.is_live())?;
            Some((id.as_str(), subagent.nested.as_slice()))
        })
    }

    fn subagent_mut(&mut self, child: &str) -> Option<&mut Subagent> {
        self.tasks.get_mut(child)?.subagent.as_mut()
    }

    /// Whether the chunk was added to a live sub-agent's report, and so is to be kept.
    pub(crate) fn note_report(&mut self, chunk: &ReportChunk) -> bool {
        let Some(subagent) = self.subagent_mut(&chunk.child) else {
            return false;
        };
        subagent.append_report(chunk.message_id.clone(), &chunk.text, chunk.seq)
    }

    /// Whether `nested`, started by `top`'s child, is new to it.
    pub(crate) fn note_nested(&mut self, top: &str, nested: &str) -> bool {
        let Some(subagent) = self.subagent_mut(top) else {
            return false;
        };
        let new = !subagent.nested.iter().any(|known| known == nested);
        if new {
            subagent.nested.push(nested.to_string());
        }
        new
    }

    /// Adds a step `child` took, and answers the ones its call is to be given now, if any.
    #[must_use]
    pub(crate) fn note_step(&mut self, child: &str, step: ToolCallStep) -> Vec<ToolCallStep> {
        let steps = self.steps.entry(child.to_string()).or_default();
        steps.waiting.push(step);
        if steps.waiting.len() * SENT_PER_WAITING <= steps.sent {
            return Vec::new();
        }
        steps.sent += steps.waiting.len();
        std::mem::take(&mut steps.waiting)
    }

    /// The steps `child`'s call is still owed, once the child has ended.
    #[must_use]
    pub(crate) fn last_steps(&mut self, child: &str) -> Vec<ToolCallStep> {
        self.steps
            .remove(child)
            .map(|steps| steps.waiting)
            .unwrap_or_default()
    }

    /// Every step still owed to a call, by child, for when no later one will send it.
    #[must_use]
    pub(crate) fn owed_steps(&mut self) -> Vec<(String, Vec<ToolCallStep>)> {
        self.steps
            .drain()
            .map(|(child, steps)| (child, steps.waiting))
            .filter(|(_, waiting)| !waiting.is_empty())
            .collect()
    }

    /// The report a sub-agent wrote, if any.
    #[must_use]
    pub(crate) fn report(&self, child: &str) -> Option<&str> {
        let report = self.tasks.get(child)?.subagent.as_ref()?.report.as_ref()?;
        Some(report.text.as_str()).filter(|text| !text.trim().is_empty())
    }

    /// Forgets every task, for when nothing can report their end any more,
    /// and names the calls left open that [`settle_abandoned`] must end;
    /// `None` when no task was live.
    #[must_use]
    pub(crate) fn abandon(&mut self) -> Option<Vec<String>> {
        let live = self.tasks.values().any(|task| task.state.is_live());
        let calls = self
            .tasks
            .values()
            .filter(|task| task.state.is_live())
            .filter_map(|task| task.tool_call_id.clone())
            .collect();
        self.tasks.values().for_each(Task::end_tail);
        self.tasks.clear();
        self.ended.clear();
        live.then_some(calls)
    }
}

/// Folds one of the extension's updates into the session; false when
/// `update` is not one, or is one this module cannot read.
pub(crate) async fn fold<S: TranscriptSink>(
    state: &Arc<SharedState>,
    sink: &S,
    update: &Value,
) -> bool {
    let session_id = sink.session_id();
    let update = match AsyncTaskUpdate::parse(update) {
        None => return false,
        Some(Ok(update)) => update,
        Some(Err(unreadable)) => {
            tracing::debug!(%session_id, %unreadable, "an unreadable AIR async task update");
            return false;
        }
    };
    let (applied, tail, kept_changed) = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return true;
        };
        let kept_before = entry.async_tasks.kept();
        let applied = entry.async_tasks.apply(update);
        let kept_changed = entry.async_tasks.kept() != kept_before;
        let tail = applied.follow.as_ref().and_then(|follow| {
            let ended = entry.async_tasks.tail_end(&follow.task_id)?;
            Some((follow.clone(), ended, Arc::clone(&entry.transcript)))
        });
        (applied, tail, kept_changed)
    };
    if applied.count_changed {
        publish_session_changed(state, &session_id.to_string()).await;
    }
    if let Some(reading) = applied.call {
        amend_held_call(sink, &reading.tool_call_id, |held| reading.applied_to(held)).await;
    }
    // After the call's amendment: a task forgotten first would leave its call
    // running on disk with nothing a re-attach could end it by.
    if kept_changed {
        keep_tasks(state, session_id).await;
    }
    if let Some((follow, ended, transcript)) = tail {
        crate::air_output::open(sink, &follow).await;
        crate::air_output::spawn_tail(
            Arc::clone(state),
            session_id.to_string(),
            transcript,
            follow,
            ended,
        );
    }
    true
}

/// Records the session's live tasks as they stand now, so concurrent folds
/// leave the last state on disk whatever order they finish in.
pub(crate) async fn keep_tasks(state: &Arc<SharedState>, session_id: &str) {
    let sessions = state.sessions.lock().await;
    if let Some(entry) = sessions.get(session_id) {
        crate::session_file::record_background(state, session_id, entry.async_tasks.kept()).await;
    }
}

/// Follows again the kept tasks of a session bound back to the host that
/// runs them, from the bytes each call's terminal already holds. Called once,
/// right after the bind: a tail a live daemon started reads as followed too.
pub(crate) async fn resume_tails(state: &Arc<SharedState>, session_id: &str) {
    let (followed, transcript) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return;
        };
        (entry.async_tasks.followed(), Arc::clone(&entry.transcript))
    };
    if followed.is_empty() {
        return;
    }
    let held = transcript.lock().await;
    let resumed: Vec<_> = followed
        .into_iter()
        .map(|(follow, ended)| {
            let from = held_terminal_bytes(&held, &follow.tool_call_id);
            (Follow { from, ..follow }, ended)
        })
        .collect();
    drop(held);
    let sink = DaemonSink {
        session_id,
        transcript: &transcript,
        state,
    };
    for (follow, ended) in resumed {
        // A restart between persisting the task and opening its terminal leaves the call without
        // one.
        crate::air_output::open(&sink, &follow).await;
        crate::air_output::spawn_tail(
            Arc::clone(state),
            session_id.to_string(),
            Arc::clone(&transcript),
            follow,
            ended,
        );
    }
}

fn held_terminal_bytes(
    entries: &[uniji_protocol::entry::TranscriptEntry],
    terminal_id: &str,
) -> u64 {
    entries
        .iter()
        .find_map(|entry| match &entry.body {
            uniji_protocol::entry::EntryBody::TerminalUpdate(terminal)
                if terminal.terminal_id.0.as_ref() == terminal_id =>
            {
                let output = terminal.output.value()?;
                data_encoding::BASE64.decode(output.data.as_bytes()).ok()
            }
            _ => None,
        })
        .map_or(0, |bytes| bytes.len() as u64)
}

/// Ends the calls of tasks [`AsyncTasks::abandon`] gave up on, so none stays
/// open, or cancellable, with nothing left to end it, and keeps no task for
/// the next daemon to count.
pub(crate) async fn settle_abandoned(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
    calls: Option<Vec<String>>,
) {
    let Some(calls) = calls else {
        return;
    };
    crate::air_subagents::send_owed_steps(state, session_id, transcript).await;
    cancel_calls(state, session_id, transcript, calls).await;
    crate::subagent_sessions::end_abandoned(state, session_id).await;
    crate::session_file::record_background(state, session_id, Vec::new()).await;
}

/// Cancels the calls `open` picks out of the transcript, but for those a live task holds.
// docs/protocol/prompt-turn.md § A turn a restart cut off
pub(crate) async fn cancel_untasked(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
    open: fn(&[TranscriptEntry]) -> Vec<(EntryId, EntryBody)>,
) {
    let tasks = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .map(|entry| entry.async_tasks.clone())
        .unwrap_or_default();
    let untasked: Vec<String> = open(&transcript.lock().await)
        .into_iter()
        .filter_map(|(_, settled)| match settled {
            EntryBody::ToolCallUpdate(call) => Some(call.tool_call_id.to_string()),
            _ => None,
        })
        .filter(|tool_call_id| tasks.holding(tool_call_id).is_none())
        .collect();
    cancel_calls(state, session_id, transcript, untasked).await;
}

/// Ends `calls` cancelled and no longer cancellable.
pub(crate) async fn cancel_calls(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
    calls: Vec<String>,
) {
    let sink = DaemonSink {
        session_id,
        transcript,
        state,
    };
    for tool_call_id in calls {
        let reading = CallReading {
            tool_call_id,
            status: v2::ToolCallStatus::Cancelled,
            cancellable: false,
        };
        amend_held_call(&sink, &reading.tool_call_id, |held| {
            reading.applied_to(held)
        })
        .await;
    }
}

/// An update replaces a call's whole content, so the terminal a tail follows
/// is put back into any update that would drop it.
async fn keep_terminal(state: &Arc<SharedState>, session_id: &str, update: &mut ToolCallUpdate) {
    let Some(content) = update.fields.content.as_mut() else {
        return;
    };
    let tool_call_id = update.tool_call_id.to_string();
    let shows_it = content.iter().any(
        |item| matches!(item, ToolCallContent::Terminal(terminal) if terminal.terminal_id.to_string() == tool_call_id),
    );
    if shows_it {
        return;
    }
    let tailed = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .is_some_and(|entry| entry.async_tasks.tailed(&tool_call_id));
    if tailed {
        content.push(ToolCallContent::Terminal(Terminal::new(tool_call_id)));
    }
}

/// A call whose task runs on reads as running: the adapter completes a
/// backgrounded Bash call as soon as the command detaches, after announcing
/// its task. A paused task's call keeps `paused`, and an ended task's call the
/// status its task ended it with, since codex-acp reports a stopped process
/// `failed` after the stop. True when the update names an ended task's call.
pub(crate) async fn hold_running(
    state: &Arc<SharedState>,
    session_id: &str,
    notification: &mut SessionNotification,
) -> bool {
    let SessionUpdate::ToolCallUpdate(update) = &mut notification.update else {
        return false;
    };
    keep_terminal(state, session_id, update).await;
    let tool_call_id = update.tool_call_id.to_string();
    let sessions = state.sessions.lock().await;
    let Some(tasks) = sessions.get(session_id).map(|entry| &entry.async_tasks) else {
        return false;
    };
    let detached = matches!(
        update.fields.status,
        Some(ToolCallStatus::Completed | ToolCallStatus::InProgress)
    );
    match tasks.holding(&tool_call_id) {
        Some(TaskState::Paused) if detached => update.fields.status = None,
        Some(_) if detached => update.fields.status = Some(ToolCallStatus::InProgress),
        None if tasks.ended_call(&tool_call_id) => {
            update.fields.status = None;
            return true;
        }
        Some(_) | None => {}
    }
    false
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn parsed(update: &Value) -> AsyncTaskUpdate {
        AsyncTaskUpdate::parse(update)
            .expect("an async task update")
            .expect("well formed")
    }

    fn spawned(id: &str, call: Option<&str>) -> AsyncTaskUpdate {
        parsed(&json!({
            "sessionUpdate": "async_task_spawned", "asyncTaskId": id, "name": "sleep 60",
            "taskType": "shell", "description": "", "showInTranscript": false,
            "canStop": true, "toolCallId": call,
        }))
    }

    fn reads(call: &str, status: v2::ToolCallStatus, cancellable: bool) -> CallReading {
        CallReading {
            tool_call_id: call.to_string(),
            status,
            cancellable,
        }
    }

    fn state(id: &str, state: &str) -> AsyncTaskUpdate {
        parsed(
            &json!({"sessionUpdate": "async_task_state_update", "asyncTaskId": id, "state": state}),
        )
    }

    fn shell(id: &str, call: Option<&str>, output: Option<&str>) -> AsyncTaskUpdate {
        parsed(&json!({
            "sessionUpdate": "async_task_spawned", "asyncTaskId": id, "taskType": "shell",
            "canStop": true, "toolCallId": call, "outputFilePath": output,
        }))
    }

    fn follows(id: &str, call: &str, output: &str) -> Follow {
        Follow {
            task_id: id.to_string(),
            tool_call_id: call.to_string(),
            output_file: output.to_string(),
            from: 0,
        }
    }

    #[test]
    fn a_live_shell_with_a_call_and_a_file_is_followed_once() {
        let mut tasks = AsyncTasks::default();
        let applied = tasks.apply(shell("t1", Some("call_1"), Some("/tmp/t1.output")));
        assert_eq!(
            applied.follow,
            Some(follows("t1", "call_1", "/tmp/t1.output"))
        );
        assert!(tasks.tailed("call_1"));
        let beat = parsed(&json!({
            "sessionUpdate": "async_task_progress", "asyncTaskId": "t1",
            "outputFilePath": "/tmp/t1.output",
        }));
        assert_eq!(tasks.apply(beat).follow, None);
    }

    #[test]
    fn a_shell_is_followed_once_its_call_and_file_are_both_known() {
        let mut tasks = AsyncTasks::default();
        assert_eq!(tasks.apply(shell("t1", None, None)).follow, None);
        let path = parsed(&json!({
            "sessionUpdate": "async_task_progress", "asyncTaskId": "t1",
            "outputFilePath": "/tmp/t1.output",
        }));
        assert_eq!(tasks.apply(path).follow, None);
        let call = parsed(&json!({
            "sessionUpdate": "async_task_progress", "asyncTaskId": "t1", "toolCallId": "call_1",
        }));
        assert_eq!(
            tasks.apply(call).follow,
            Some(follows("t1", "call_1", "/tmp/t1.output"))
        );
    }

    fn monitor(id: &str, call: Option<&str>, output: Option<&str>) -> AsyncTaskUpdate {
        parsed(&json!({
            "sessionUpdate": "async_task_spawned", "asyncTaskId": id, "taskType": "monitor",
            "canStop": true, "toolCallId": call, "outputFilePath": output,
        }))
    }

    #[test]
    fn a_running_monitor_is_followed() {
        let mut tasks = AsyncTasks::default();
        let applied = tasks.apply(monitor("m1", Some("call_m"), Some("/tmp/m1.output")));
        assert_eq!(
            applied.follow,
            Some(follows("m1", "call_m", "/tmp/m1.output"))
        );
        assert!(tasks.tailed("call_m"));
    }

    #[test]
    fn an_ended_task_is_not_followed() {
        let mut tasks = AsyncTasks::default();
        tasks.apply(shell("t1", None, Some("/tmp/t1.output")));
        tasks.apply(monitor("m1", None, Some("/tmp/m1.output")));
        for (id, call) in [("t1", "call_1"), ("m1", "call_m")] {
            tasks.apply(state(id, "completed"));
            let late = parsed(&json!({
                "sessionUpdate": "async_task_state_update", "asyncTaskId": id,
                "state": "completed", "toolCallId": call,
            }));
            assert_eq!(tasks.apply(late).follow, None);
            assert!(!tasks.tailed(call));
        }
    }

    #[test]
    fn a_task_naming_no_output_file_is_not_followed() {
        let mut tasks = AsyncTasks::default();
        assert_eq!(
            tasks.apply(monitor("m1", Some("call_m"), None)).follow,
            None
        );
        assert_eq!(tasks.apply(shell("t1", Some("call_1"), None)).follow, None);
        let beat = parsed(&json!({
            "sessionUpdate": "async_task_progress", "asyncTaskId": "m1",
        }));
        assert_eq!(tasks.apply(beat).follow, None);
        assert!(!tasks.tailed("call_m"));
        assert!(!tasks.tailed("call_1"));
    }

    #[test]
    fn a_followed_tasks_end_reaches_its_tail() {
        let mut tasks = AsyncTasks::default();
        tasks.apply(shell("t1", Some("call_1"), Some("/tmp/t1.output")));
        let ended = tasks.tail_end("t1").expect("a tail end");
        assert!(!*ended.borrow());
        tasks.apply(state("t1", "completed"));
        assert!(*ended.borrow());

        tasks.apply(shell("t2", Some("call_2"), Some("/tmp/t2.output")));
        let abandoned = tasks.tail_end("t2").expect("a tail end");
        let _ = tasks.abandon();
        assert!(*abandoned.borrow());
    }

    #[test]
    fn a_spawned_task_runs_until_its_end() {
        let mut tasks = AsyncTasks::default();
        assert!(tasks.apply(spawned("t1", Some("call_1"))).count_changed);
        assert_eq!(tasks.background(), Some(1));
        assert_eq!(tasks.holding("call_1"), Some(TaskState::Running));

        let applied = tasks.apply(state("t1", "completed"));
        assert_eq!(
            applied,
            Applied {
                count_changed: true,
                call: Some(reads("call_1", v2::ToolCallStatus::Completed, false)),
                follow: None,
            }
        );
        assert_eq!(tasks.background(), None);
        assert_eq!(tasks.holding("call_1"), None);
    }

    #[test]
    fn a_paused_task_is_counted_and_holds_its_call() {
        let mut tasks = AsyncTasks::default();
        tasks.apply(spawned("t1", Some("call_1")));
        let applied = tasks.apply(state("t1", "paused"));
        assert_eq!(
            applied,
            Applied {
                count_changed: true,
                call: Some(reads("call_1", v2::ToolCallStatus::Paused, true)),
                follow: None,
            }
        );
        assert_eq!(tasks.background(), Some(1));
        assert_eq!(tasks.paused(), Some(1));
        assert_eq!(tasks.holding("call_1"), Some(TaskState::Paused));
        assert!(tasks.apply(state("t1", "running")).count_changed);
        assert_eq!(tasks.paused(), None);
        assert!(!tasks.apply(state("t1", "running")).count_changed);
        assert!(tasks.apply(state("t1", "completed")).count_changed);
        assert_eq!(tasks.background(), None);
    }

    #[test]
    fn a_stopped_task_ends_its_call_completed_and_a_failed_one_failed() {
        let mut tasks = AsyncTasks::default();
        tasks.apply(spawned("t1", Some("call_1")));
        tasks.apply(spawned("t2", Some("call_2")));
        assert_eq!(
            tasks.apply(state("t1", "stopped")).call,
            Some(reads("call_1", v2::ToolCallStatus::Completed, false))
        );
        assert_eq!(
            tasks.apply(state("t2", "failed")).call,
            Some(reads("call_2", v2::ToolCallStatus::Failed, false))
        );
    }

    #[test]
    fn a_stop_this_daemon_asked_for_ends_its_call_cancelled() {
        let mut tasks = AsyncTasks::default();
        tasks.apply(spawned("t1", Some("call_1")));
        assert_eq!(tasks.claim_stop("call_1").as_deref(), Some("t1"));
        assert_eq!(tasks.claim_stop("call_1"), None);
        assert_eq!(
            tasks.apply(state("t1", "stopped")).call,
            Some(reads("call_1", v2::ToolCallStatus::Cancelled, false))
        );
        assert_eq!(tasks.claim_stop("call_1"), None);
    }

    #[test]
    fn a_released_stop_can_be_claimed_again_and_does_not_read_as_cancelled() {
        let mut tasks = AsyncTasks::default();
        tasks.apply(spawned("t1", Some("call_1")));
        tasks.claim_stop("call_1");
        tasks.release_stop("t1");
        assert_eq!(tasks.claim_stop("call_1").as_deref(), Some("t1"));
        tasks.release_stop("t1");
        assert_eq!(
            tasks.apply(state("t1", "stopped")).call,
            Some(reads("call_1", v2::ToolCallStatus::Completed, false))
        );
    }

    #[test]
    fn abandoning_names_only_the_calls_of_live_tasks() {
        let mut tasks = AsyncTasks::default();
        tasks.apply(spawned("ended", Some("call_ended")));
        tasks.apply(state("ended", "completed"));
        tasks.apply(spawned("paused", Some("call_paused")));
        tasks.apply(state("paused", "paused"));
        tasks.apply(spawned("unbound", None));

        assert_eq!(tasks.abandon(), Some(vec!["call_paused".to_string()]));
        assert_eq!(tasks.background(), None);
        assert_eq!(tasks.holding("call_paused"), None);
    }

    #[test]
    fn abandoning_with_nothing_live_names_nothing_to_settle() {
        let mut tasks = AsyncTasks::default();
        tasks.apply(spawned("ended", Some("call_ended")));
        tasks.apply(state("ended", "completed"));

        assert_eq!(tasks.abandon(), None);
    }

    #[test]
    fn a_report_chunk_replayed_after_it_was_added_is_not_added_again() {
        let mut subagent = Subagent::default();
        let message = || Some("m-1".to_string());
        assert!(subagent.append_report(message(), "Found ", Some(4)));
        assert!(subagent.append_report(message(), "it", Some(5)));
        assert!(!subagent.append_report(message(), "it", Some(5)));
        assert!(!subagent.append_report(message(), "Found ", Some(4)));
        assert_eq!(
            subagent.report.map(|report| report.text).as_deref(),
            Some("Found it")
        );
    }

    #[test]
    fn kept_tasks_count_and_end_as_they_did() {
        let mut before = AsyncTasks::default();
        before.apply(shell("t1", Some("call_1"), Some("/tmp/t1.output")));
        before.apply(spawned("t2", Some("call_2")));
        before.apply(state("t2", "paused"));
        before.apply(spawned("t3", Some("call_3")));
        before.apply(state("t3", "completed"));

        let mut after = AsyncTasks::from_kept(before.kept());
        assert_eq!(after.kept(), before.kept());
        assert_eq!(after.background(), Some(2));
        assert_eq!(after.holding("call_2"), Some(TaskState::Paused));
        assert_eq!(after.holding("call_3"), None);

        let ended = after.apply(state("t1", "completed"));
        assert!(ended.count_changed);
        assert_eq!(
            ended.call,
            Some(reads("call_1", v2::ToolCallStatus::Completed, false))
        );
    }

    #[test]
    fn a_kept_stop_still_reads_as_the_cancel_it_asked_for() {
        let mut before = AsyncTasks::default();
        before.apply(spawned("t1", Some("call_1")));
        assert_eq!(before.claim_stop("call_1").as_deref(), Some("t1"));

        let mut after = AsyncTasks::from_kept(before.kept());
        assert_eq!(
            after.apply(state("t1", "stopped")).call,
            Some(reads("call_1", v2::ToolCallStatus::Cancelled, false))
        );
    }

    #[test]
    fn a_kept_shell_is_not_followed_again() {
        let mut before = AsyncTasks::default();
        before.apply(shell("t1", Some("call_1"), Some("/tmp/t1.output")));

        let mut after = AsyncTasks::from_kept(before.kept());
        assert!(after.tailed("call_1"));
        let progress = parsed(&json!({
            "sessionUpdate": "async_task_progress", "asyncTaskId": "t1",
            "outputFilePath": "/tmp/t1.output",
        }));
        assert_eq!(after.apply(progress).follow, None);
    }

    #[test]
    fn a_task_that_cannot_stop_is_not_cancellable() {
        let mut tasks = AsyncTasks::default();
        let monitor = parsed(&json!({
            "sessionUpdate": "async_task_spawned", "asyncTaskId": "t1", "canStop": false,
            "toolCallId": "call_1",
        }));
        assert_eq!(
            tasks.apply(monitor).call,
            Some(reads("call_1", v2::ToolCallStatus::InProgress, false))
        );
        assert_eq!(tasks.claim_stop("call_1"), None);
    }

    #[test]
    fn a_progress_beat_changes_nothing_on_the_call() {
        let mut tasks = AsyncTasks::default();
        tasks.apply(spawned("t1", Some("call_1")));
        let beat = parsed(&json!({
            "sessionUpdate": "async_task_progress", "asyncTaskId": "t1", "toolCallId": "call_1",
        }));
        assert_eq!(tasks.apply(beat), Applied::default());
    }

    #[test]
    fn an_ended_reading_clears_the_capability_and_one_never_advertised_stays_absent() {
        let cancel = v2::ToolCallCapabilities::new().cancel(v2::ToolCallCancelCapabilities::new());
        let ended = CallReading {
            tool_call_id: "c".to_string(),
            status: v2::ToolCallStatus::Cancelled,
            cancellable: false,
        };
        let advertised = v2::ToolCallUpdate::new("c").capabilities(cancel);
        assert!(ended.applied_to(advertised).capabilities.is_null());
        assert!(
            ended
                .applied_to(v2::ToolCallUpdate::new("c"))
                .capabilities
                .is_undefined()
        );
    }

    #[test]
    fn a_state_for_an_unknown_task_changes_nothing() {
        let mut tasks = AsyncTasks::default();
        assert_eq!(tasks.apply(state("ghost", "completed")), Applied::default());
        assert_eq!(tasks.apply(state("ghost", "running")), Applied::default());
        assert_eq!(tasks.background(), None);
    }

    #[test]
    fn a_corrected_end_reaches_the_call() {
        let mut tasks = AsyncTasks::default();
        tasks.apply(spawned("t1", Some("call_1")));
        tasks.apply(state("t1", "stopped"));
        assert_eq!(
            tasks.apply(state("t1", "failed")),
            Applied {
                count_changed: false,
                call: Some(reads("call_1", v2::ToolCallStatus::Failed, false)),
                follow: None,
            }
        );
        assert_eq!(tasks.apply(state("t1", "running")), Applied::default());
        assert_eq!(tasks.background(), None);
    }

    #[test]
    fn a_call_named_after_the_end_is_ended() {
        let mut tasks = AsyncTasks::default();
        tasks.apply(spawned("t1", None));
        assert_eq!(tasks.apply(state("t1", "completed")).call, None);
        let late = parsed(&json!({
            "sessionUpdate": "async_task_state_update", "asyncTaskId": "t1",
            "state": "completed", "toolCallId": "call_1",
        }));
        assert_eq!(
            tasks.apply(late).call,
            Some(reads("call_1", v2::ToolCallStatus::Completed, false))
        );
    }

    #[test]
    fn only_the_latest_ended_tasks_are_kept() {
        let mut tasks = AsyncTasks::default();
        for n in 0..=ENDED_KEPT {
            let id = format!("t{n}");
            tasks.apply(spawned(&id, Some(&format!("call_{n}"))));
            tasks.apply(state(&id, "completed"));
        }
        assert_eq!(tasks.apply(state("t0", "failed")), Applied::default());
        assert!(tasks.apply(state("t1", "failed")).call.is_some());
    }

    #[test]
    fn a_task_spawned_without_a_call_is_counted() {
        let mut tasks = AsyncTasks::default();
        tasks.apply(spawned("t1", None));
        assert_eq!(tasks.background(), Some(1));
        assert_eq!(tasks.apply(state("t1", "completed")).call, None);
    }

    #[test]
    fn a_late_tool_call_id_binds_the_task() {
        let mut tasks = AsyncTasks::default();
        tasks.apply(spawned("t1", None));
        tasks.apply(parsed(&json!({
            "sessionUpdate": "async_task_progress", "asyncTaskId": "t1", "toolCallId": "call_1",
        })));
        assert_eq!(tasks.holding("call_1"), Some(TaskState::Running));
    }

    #[test]
    fn parse_ignores_other_updates_and_rejects_a_state_without_one() {
        assert!(
            AsyncTaskUpdate::parse(&json!({"sessionUpdate": "terminal_update", "terminalId": "x"}))
                .is_none()
        );
        assert!(
            AsyncTaskUpdate::parse(
                &json!({"sessionUpdate": "async_task_state_update", "asyncTaskId": "t1"})
            )
            .is_some_and(|parsed| parsed.is_err())
        );
    }
}
