//! An adapter's sub-agents, read through `JetBrains` AIR's `nativeSubagentSessions`:
//! the subagents RFD's earlier draft, which an adapter gives an AIR client in place
//! of ACP's `subagent_update`. Each child is a background task on its root session,
//! shown on a call the daemon rebuilds, since the adapter then sends no Agent call.
//!
//! A stopgap until the daemon speaks ACP v2 to its adapters, which send the RFD's
//! form to every client.

use std::collections::HashMap;
use std::sync::Arc;

use agent_client_protocol::v1::schema as v1;
use serde::Deserialize;
use serde_json::{Value, json};
use uniji_protocol::entry::{EntryBody, lift_v1, v2};
use uniji_protocol::meta::key;
use uniji_protocol::tool_call::ToolCallStep;
use uniji_server::air::AirName;
use uniji_server::fold::{TurnState, amend_held_call, apply_call};
use uniji_server::sink::TranscriptSink;
use uniji_server::source::named_call_source;

use crate::air_tasks::ReportChunk;
use crate::session_file::{Transcript, amend_entry};
use crate::session_view::publish_session_changed;
use crate::state::{SharedState, TurnControl};
use uniji_adapter_host::host_ack::{HostAcks, Route};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SubagentUpdate {
    Spawned {
        child: String,
        name: String,
        task: String,
        prompt: Option<String>,
        /// The agent granted the child `cancel`.
        cancel: bool,
    },
    Ended {
        child: String,
        end: SubagentEnd,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum SubagentEnd {
    Completed,
    Failed,
    Cancelled,
    Disconnected,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Wire {
    subagent_session_id: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    task: String,
    prompt: Option<String>,
    state: Option<SubagentEnd>,
    #[serde(default)]
    capabilities: Option<Value>,
}

impl SubagentUpdate {
    /// `None` when `update` is not one of the draft's two kinds.
    #[must_use]
    pub(crate) fn parse(update: &Value) -> Option<Result<Self, serde_json::Error>> {
        let kind = update.get("sessionUpdate").and_then(Value::as_str)?;
        let kind = AirName::spelled_among(
            kind,
            &[AirName::SubagentSpawned, AirName::SubagentStateUpdate],
        )?;
        Some(Wire::deserialize(update).and_then(|wire| {
            let Wire {
                subagent_session_id: child,
                name,
                task,
                prompt,
                state,
                capabilities,
            } = wire;
            let cancel = capabilities
                .as_ref()
                .and_then(|granted| granted.get("cancel"))
                .is_some_and(|cancel| !cancel.is_null());
            let task = title_of(&name, task, prompt.as_deref());
            match (kind, state) {
                (AirName::SubagentSpawned, _) => Ok(Self::Spawned {
                    child,
                    name,
                    task,
                    prompt,
                    cancel,
                }),
                (_, Some(end)) => Ok(Self::Ended { child, end }),
                (_, None) => Err(serde::de::Error::missing_field("state")),
            }
        }))
    }

    #[must_use]
    pub(crate) fn child(&self) -> &str {
        match self {
            Self::Spawned { child, .. } | Self::Ended { child, .. } => child,
        }
    }
}

/// claude-agent-acp sends the whole prompt as `task` when it has one, and the call's short
/// description as `name` (0.119.0, `src/native-subagents.ts` `subagentDescription`).
fn title_of(name: &str, task: String, prompt: Option<&str>) -> String {
    let is_prompt = prompt.is_some_and(|prompt| prompt.trim() == task.trim());
    if is_prompt && !name.trim().is_empty() {
        name.to_string()
    } else {
        task
    }
}

/// The child sessions a root session's channel takes the updates of, each by the
/// top-level child whose call it folds into: a child's own child folds into its
/// parent's call.
#[derive(Debug, Clone, Default)]
pub(crate) struct SubagentRoutes(Arc<std::sync::Mutex<Routes>>);

/// Once the channel acks to an adapter host, each child is routed there too, so the host
/// frames leave a child's update for its fold to ack.
#[derive(Default)]
struct Routes {
    tops: HashMap<String, String>,
    acks: Option<HostAcks>,
    routed: Vec<Route>,
}

impl std::fmt::Debug for Routes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Routes")
            .field("tops", &self.tops)
            .finish_non_exhaustive()
    }
}

impl SubagentRoutes {
    fn routes(&self) -> std::sync::MutexGuard<'_, Routes> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The top-level child `child` folds into, when it is one of this root's.
    #[must_use]
    pub(crate) fn top_of(&self, child: &str) -> Option<String> {
        self.routes().tops.get(child).cloned()
    }

    /// Takes `child`'s updates from now on, into `top`'s call, or its own when it is
    /// a top-level child.
    pub(crate) fn admit(&self, child: &str, top: Option<&str>) {
        let mut routes = self.routes();
        if routes.tops.contains_key(child) {
            return;
        }
        let top = top.unwrap_or(child).to_string();
        routes.tops.insert(child.to_string(), top);
        if let Some(route) = routes.acks.as_ref().map(|acks| acks.route(child)) {
            routes.routed.push(route);
        }
    }

    /// Routes every child to `acks`, the adapter host the channel acks to.
    pub(crate) fn ack_to(&self, acks: &HostAcks) {
        let mut held = self.routes();
        held.routed = held.tops.keys().map(|child| acks.route(child)).collect();
        held.acks = Some(acks.clone());
    }

    /// Stops routing the children to the adapter host, as the channel stops.
    pub(crate) fn release(&self) {
        let mut routes = self.routes();
        routes.acks = None;
        routes.routed.clear();
    }
}

/// Takes the updates of the live children a previous daemon kept, whose adapter host
/// still runs them. Called before the host replays what it holds for them.
pub(crate) async fn seed_routes(state: &SharedState, session_id: &str) {
    let sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get(session_id) else {
        return;
    };
    if let Some(routes) = entry.turn.as_ref().and_then(TurnControl::subagent_routes) {
        for (child, nested) in entry.async_tasks.subagents() {
            routes.admit(child, None);
            for nested in nested {
                routes.admit(nested, Some(child));
            }
        }
    }
}

/// The child session `update` announces, when it is a `subagent_spawned`.
#[must_use]
pub(crate) fn spawned_child(update: &Value) -> Option<&str> {
    let kind = update.get("sessionUpdate")?.as_str()?;
    AirName::spelled_among(kind, &[AirName::SubagentSpawned])?;
    update.get("subagentSessionId")?.as_str()
}

/// The id of the call a child session is shown on.
#[must_use]
pub(crate) fn call_id(child: &str) -> String {
    format!("subagent-{child}")
}

/// Folds one of the draft's updates into the session; false when `update` is not
/// one, or is one this module cannot read. The call is recorded only inside a turn,
/// since an entry recorded between turns would open one.
pub(crate) async fn fold<S: TranscriptSink>(
    state: &Arc<SharedState>,
    sink: &S,
    turn: Option<&mut TurnState>,
    update: &Value,
) -> bool {
    let session_id = sink.session_id().to_string();
    let update = match SubagentUpdate::parse(update) {
        None => return false,
        Some(Ok(update)) => update,
        Some(Err(unreadable)) => {
            tracing::debug!(%session_id, %unreadable, "an unreadable AIR sub-agent update");
            return false;
        }
    };
    let tool_call_id = call_id(update.child());
    let child_session = crate::subagent_sessions::child_id(&session_id, update.child());
    match &update {
        SubagentUpdate::Spawned { .. } => {
            crate::subagent_sessions::spawn(state, &session_id, &session_id, spawn_of(&update))
                .await;
        }
        SubagentUpdate::Ended { child, end } => {
            crate::subagent_sessions::end(state, &session_id, child, *end).await;
        }
    }
    let (applied, report, last_steps) = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(&session_id) else {
            return true;
        };
        let applied = match &update {
            SubagentUpdate::Spawned { child, .. } => entry
                .async_tasks
                .spawn_subagent(child, tool_call_id.clone()),
            SubagentUpdate::Ended { child, end } => entry.async_tasks.end_subagent(child, *end),
        };
        let report = entry.async_tasks.report(update.child()).map(str::to_string);
        let last_steps = match &update {
            SubagentUpdate::Spawned { .. } => Vec::new(),
            SubagentUpdate::Ended { child, .. } => entry.async_tasks.last_steps(child),
        };
        (applied, report, last_steps)
    };
    if let (SubagentUpdate::Spawned { name, task, .. }, Some(turn)) = (&update, turn)
        && !uniji_server::fold::holds_call(sink, &tool_call_id).await
    {
        let call = rebuilt_call(&tool_call_id, name, task, &child_session);
        apply_call(sink, &call, turn).await;
    }
    if applied.count_changed {
        publish_session_changed(state, &session_id).await;
    }
    if let Some(reading) = applied.call {
        amend_held_call(sink, &reading.tool_call_id, |held| {
            let held = with_steps(reading.applied_to(held), &last_steps);
            match &report {
                Some(report) => held.content(vec![
                    session_reference(&child_session),
                    v2::ToolCallContent::from(report.as_str()),
                ]),
                None => held,
            }
        })
        .await;
    }
    if applied.count_changed {
        crate::air_tasks::keep_tasks(state, &session_id).await;
    }
    true
}

fn spawn_of(update: &SubagentUpdate) -> crate::subagent_sessions::Spawn<'_> {
    let (name, task, prompt, cancel) = match update {
        SubagentUpdate::Spawned {
            name,
            task,
            prompt,
            cancel,
            ..
        } => (name.as_str(), task.as_str(), prompt.as_deref(), *cancel),
        SubagentUpdate::Ended { .. } => ("", "", None, false),
    };
    crate::subagent_sessions::Spawn {
        agent_id: update.child(),
        name,
        task,
        prompt,
        cancel,
    }
}

/// An update of a sub-agent's child session, for the call of its top-level child.
#[derive(Debug)]
pub(crate) struct ChildUpdate {
    pub(crate) top: String,
    /// The child session it came under.
    pub(crate) from: String,
    /// `None` for an update the SDK cannot type.
    pub(crate) notification: Option<Box<v1::SessionNotification>>,
    /// A sub-agent of the child's own that it starts or ends.
    pub(crate) subagent: Option<SubagentUpdate>,
    /// The adapter host's sequence number of the update.
    pub(crate) seq: Option<u64>,
}

/// Folds an update of a child session into its top-level child's call: a call it
/// makes as a step, and the text of the top-level child's last message as the
/// report its call ends with. Everything else a child says stays its own. What a
/// restart must not lose, the report and the children it started, is kept before
/// the update is acknowledged.
pub(crate) async fn fold_child<S: TranscriptSink>(
    state: &Arc<SharedState>,
    sink: &S,
    ChildUpdate {
        top,
        from,
        notification,
        subagent,
        seq,
    }: ChildUpdate,
) {
    let top = top.as_str();
    let root = sink.session_id();
    match &subagent {
        Some(
            spawned @ SubagentUpdate::Spawned {
                child: nested,
                name,
                task,
                ..
            },
        ) => {
            let parent = crate::subagent_sessions::child_id(root, &from);
            let new =
                crate::subagent_sessions::spawn(state, root, &parent, spawn_of(spawned)).await;
            {
                let mut sessions = state.sessions.lock().await;
                let Some(entry) = sessions.get_mut(root) else {
                    return;
                };
                if entry.async_tasks.note_nested(top, nested) {
                    let kept = entry.async_tasks.kept();
                    crate::session_file::record_background(state, root, kept).await;
                }
                crate::subagent_sessions::publish_children_locked(state, &sessions, root).await;
            }
            if new {
                let nested_session = crate::subagent_sessions::child_id(root, nested);
                let call = rebuilt_call(&call_id(nested), name, task, &nested_session);
                crate::subagent_sessions::link(state, root, &from, &call).await;
            }
            return;
        }
        Some(SubagentUpdate::Ended { child: nested, end }) => {
            crate::subagent_sessions::end(state, root, nested, *end).await;
            crate::subagent_sessions::publish_children(state, root).await;
            return;
        }
        None => {}
    }
    let Some(notification) = notification else {
        return;
    };
    crate::subagent_sessions::take_update(state, root, &from, &notification).await;
    match notification.update {
        v1::SessionUpdate::ToolCall(call) => {
            let steps = {
                let mut sessions = state.sessions.lock().await;
                let Some(entry) = sessions.get_mut(root) else {
                    return;
                };
                entry.async_tasks.note_step(top, step_of(&call))
            };
            if !steps.is_empty() {
                amend_held_call(sink, &call_id(top), |held| with_steps(held, &steps)).await;
            }
        }
        v1::SessionUpdate::AgentMessageChunk(chunk)
            if notification.session_id.0.as_ref() == top =>
        {
            let v1::ContentBlock::Text(text) = &chunk.content else {
                return;
            };
            let chunk = ReportChunk {
                child: top.to_string(),
                message_id: chunk.message_id.as_ref().map(ToString::to_string),
                text: text.text.clone(),
                seq,
            };
            let mut sessions = state.sessions.lock().await;
            let Some(entry) = sessions.get_mut(sink.session_id()) else {
                return;
            };
            if entry.async_tasks.note_report(&chunk) {
                crate::session_file::record_child_report(state, sink.session_id(), chunk).await;
            }
        }
        _ => {}
    }
}

/// A child's call as a step: its source is read only off claude-agent-acp's
/// `toolName`, as a call's is.
fn step_of(call: &v1::ToolCall) -> ToolCallStep {
    let claude_name = call
        .meta
        .as_ref()
        .and_then(|meta| meta.get("claudeCode")?.get("toolName")?.as_str());
    let name = claude_name
        .or(call.name.as_deref())
        .unwrap_or(call.title.as_str());
    let kind = lift_v1(&call.kind).unwrap_or(v2::ToolKind::Other);
    let mut step = ToolCallStep::new(name, kind);
    step.title = Some(call.title.clone()).filter(|title| !title.is_empty());
    step.source = claude_name.map(named_call_source);
    step
}

fn with_steps(held: v2::ToolCallUpdate, taken: &[ToolCallStep]) -> v2::ToolCallUpdate {
    let taken: Vec<Value> = taken
        .iter()
        .filter_map(|step| serde_json::to_value(step).ok())
        .collect();
    if taken.is_empty() {
        return held;
    }
    let mut meta = held.meta.value().cloned().unwrap_or_default();
    let ours = meta
        .entry(key::TOOL_CALL.to_string())
        .or_insert_with(|| json!({}));
    let Some(ours) = ours.as_object_mut() else {
        return held;
    };
    match ours.entry("steps").or_insert_with(|| json!([])) {
        Value::Array(steps) => steps.extend(taken),
        other => *other = Value::Array(taken),
    }
    held.meta(Some(meta))
}

/// Gives a session's calls the steps still held back for them, before its sub-agents are given up.
pub(crate) async fn send_owed_steps(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
) {
    let owed = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        entry.async_tasks.owed_steps()
    };
    add_steps(state, session_id, transcript, owed).await;
}

/// [`send_owed_steps`] for every session, before the daemon leaves.
pub(crate) async fn send_all_owed_steps(state: &SharedState) {
    let owing: Vec<_> = state
        .sessions
        .lock()
        .await
        .iter_mut()
        .map(|(id, entry)| {
            let owed = entry.async_tasks.owed_steps();
            (id.clone(), Arc::clone(&entry.transcript), owed)
        })
        .filter(|(_, _, owed)| !owed.is_empty())
        .collect();
    for (session_id, transcript, owed) in owing {
        add_steps(state, &session_id, &transcript, owed).await;
    }
}

async fn add_steps(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    owed: Vec<(String, Vec<ToolCallStep>)>,
) {
    for (child, steps) in owed {
        let call = call_id(&child);
        let shown_on = transcript.lock().await.iter().rev().find_map(|entry| {
            matches!(&entry.body, EntryBody::ToolCallUpdate(held) if held.tool_call_id.0.as_ref() == call)
                .then_some(entry.id)
        });
        let Some(entry_id) = shown_on else { continue };
        // Amended under the transcript's lock: the session's own task may still be folding.
        amend_entry(state, session_id, transcript, entry_id, |body| match body {
            EntryBody::ToolCallUpdate(held) => {
                Some(EntryBody::ToolCallUpdate(with_steps(held.clone(), &steps)))
            }
            _ => None,
        })
        .await;
    }
}

/// The call an adapter's Agent call would have been, which it does not send once
/// the child is a session of its own.
fn rebuilt_call(
    tool_call_id: &str,
    name: &str,
    task: &str,
    child_session: &str,
) -> v2::ToolCallUpdate {
    let title = if task.trim().is_empty() { name } else { task };
    let mut source = json!({"type": "agent"});
    if name != title {
        source["agentType"] = json!(name);
    }
    let meta = json!({key::TOOL_CALL: {"source": source}});
    v2::ToolCallUpdate::new(tool_call_id.to_string())
        .title(title.to_string())
        .kind(v2::ToolKind::Think)
        .status(v2::ToolCallStatus::InProgress)
        .content(vec![session_reference(child_session)])
        .meta(meta.as_object().cloned())
}

/// ACP's reference from a call to the session it delegated to.
fn session_reference(child_session: &str) -> v2::ToolCallContent {
    v2::ToolCallContent::Session(v2::SessionReference::new(child_session.to_string()))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_childs_update_waits_for_its_fold_to_be_acked() {
        let dir = tempfile::tempdir().expect("tempdir");
        let acks = HostAcks::new(dir.path().join("stub.1.sock"));
        let routes = SubagentRoutes::default();
        routes.admit("child-1", None);
        routes.ack_to(&acks);
        routes.admit("child-2", Some("child-1"));

        acks.done_unless_routed(Some("child-1"), 1);
        acks.done_unless_routed(Some("child-2"), 2);
        assert_eq!(acks.acked(), 0, "the host frames leave both to the fold");

        routes.release();
        acks.done_unless_routed(Some("child-1"), 3);
        acks.done(1);
        acks.done(2);
        assert_eq!(acks.acked(), 3);
    }

    fn parsed(update: &Value) -> SubagentUpdate {
        SubagentUpdate::parse(update)
            .expect("one of the draft's kinds")
            .expect("readable")
    }

    #[test]
    fn a_spawn_reads_its_child_name_task_and_prompt() {
        let update = json!({
            "sessionUpdate": "subagent_spawned", "subagentSessionId": "child-1",
            "name": "Explore", "task": "Map the parser", "prompt": "Read src/parse.rs",
            "capabilities": {},
        });
        assert_eq!(
            parsed(&update),
            SubagentUpdate::Spawned {
                child: "child-1".to_string(),
                name: "Explore".to_string(),
                task: "Map the parser".to_string(),
                prompt: Some("Read src/parse.rs".to_string()),
                cancel: false,
            }
        );
    }

    #[test]
    fn a_codex_spawn_reads_without_a_prompt() {
        let update = json!({
            "sessionUpdate": "subagent_spawned", "subagentSessionId": "thread-9",
            "name": "worker", "task": "Delegated task for worker", "capabilities": {},
        });
        assert!(matches!(
            parsed(&update),
            SubagentUpdate::Spawned { prompt: None, .. }
        ));
    }

    #[test]
    fn each_terminal_state_reads() {
        for (wire, end) in [
            ("completed", SubagentEnd::Completed),
            ("failed", SubagentEnd::Failed),
            ("cancelled", SubagentEnd::Cancelled),
            ("disconnected", SubagentEnd::Disconnected),
        ] {
            let update = json!({
                "sessionUpdate": "subagent_state_update", "subagentSessionId": "child-1",
                "state": wire,
            });
            assert_eq!(
                parsed(&update),
                SubagentUpdate::Ended {
                    child: "child-1".to_string(),
                    end
                }
            );
        }
    }

    #[test]
    fn another_update_is_not_one() {
        let update = json!({"sessionUpdate": "async_task_spawned", "asyncTaskId": "t"});
        assert!(SubagentUpdate::parse(&update).is_none());
    }

    #[test]
    fn a_state_update_without_a_state_is_unreadable() {
        let update = json!({
            "sessionUpdate": "subagent_state_update", "subagentSessionId": "child-1",
        });
        assert!(matches!(SubagentUpdate::parse(&update), Some(Err(_))));
    }
}
