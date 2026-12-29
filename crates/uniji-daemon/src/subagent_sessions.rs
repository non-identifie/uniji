//! An agent's sub-agents as sessions of their own, kept beside the session list rather than
//! in it, so no path that walks the list meets one.
//!
//! The protocol's *Session state* page, § Sub-agent, states the rules.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use agent_client_protocol::v1::schema as v1;
use uniji_protocol::RpcError;
use uniji_protocol::entry::{EntryBody, TurnEndBody, v2};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{STOP_ERROR, StateUpdateNotification};
use uniji_protocol::session::{
    CancelCapability, Checkout, OpenSessionRequest, OpenSessionResponse,
    SessionChangedNotification, SessionId, SessionInfo, SessionInfoCapabilities, SessionInfoMeta,
    SessionMark, SessionOrigin, SessionState,
};
use uniji_server::fold::{
    TurnState, amend_held_call, apply_call, handle_update, minted_message_id,
};
use uniji_server::rfc3339_from_millis;
use uniji_server::snapshot::SnapshotHold;

use crate::acp::DaemonSink;
use crate::air_subagents::SubagentEnd;
use crate::asks::Kind;
use crate::config::SessionConfig;
use crate::session_file::{SessionHeader, Transcript, now_ms, record_entry};
use crate::session_view::settings_of;
use crate::state::{SessionEntry, SharedState};

#[derive(Clone)]
pub(crate) struct Child {
    /// At the top of its chain of parents: the session whose sub-agent tasks say it is live.
    root: SessionId,
    parent: SessionId,
    agent_id: String,
    title: String,
    /// What it runs on, each option listing its current value alone.
    config: SessionConfig,
    /// Not kept across a restart.
    cancel: bool,
    created_at: u64,
    last_activity_at: Option<u64>,
    ended: bool,
    transcript: Arc<Transcript>,
    fold: Arc<tokio::sync::Mutex<TurnState>>,
    published: Option<SessionState>,
}

impl Child {
    pub(crate) fn transcript(&self) -> &Arc<Transcript> {
        &self.transcript
    }
}

#[derive(Debug)]
pub(crate) struct RestoredChild {
    pub(crate) header: SessionHeader,
    pub(crate) path: PathBuf,
    pub(crate) last_activity_at: Option<u64>,
    pub(crate) headline: Option<String>,
    pub(crate) config: SessionConfig,
    pub(crate) ended: bool,
}

pub(crate) struct Spawn<'a> {
    pub(crate) agent_id: &'a str,
    pub(crate) name: &'a str,
    pub(crate) task: &'a str,
    pub(crate) prompt: Option<&'a str>,
    pub(crate) cancel: bool,
}

/// Every sub-agent's session the daemon serves, by its id.
#[derive(Default)]
pub struct Subagents(std::sync::Mutex<HashMap<SessionId, Child>>);

impl std::fmt::Debug for Subagents {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subagents")
            .field("children", &self.held().len())
            .finish()
    }
}

impl Subagents {
    fn held(&self) -> std::sync::MutexGuard<'_, HashMap<SessionId, Child>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn get(&self, id: &str) -> Option<Child> {
        self.held().get(id).cloned()
    }

    fn root(&self, id: &str) -> Option<SessionId> {
        self.held().get(id).map(|child| child.root.clone())
    }

    /// Only an ended sub-agent's: nothing more is written to it.
    pub(crate) fn release_idle(&self, idle: std::time::Duration) -> usize {
        self.held()
            .values()
            .filter(|child| child.ended && child.transcript.release_if_idle(idle))
            .count()
    }

    pub(crate) fn holds(&self, id: &str) -> bool {
        self.held().contains_key(id)
    }

    pub(crate) fn parent_of(&self, id: &str) -> Option<SessionId> {
        self.held().get(id).map(|child| child.parent.clone())
    }

    fn of_root(&self, root: &str) -> Vec<(SessionId, Child)> {
        self.held()
            .iter()
            .filter(|(_, child)| child.root == root)
            .map(|(id, child)| (id.clone(), child.clone()))
            .collect()
    }

    fn all(&self) -> Vec<(SessionId, Child)> {
        self.held()
            .iter()
            .map(|(id, child)| (id.clone(), child.clone()))
            .collect()
    }

    /// The child as it was before it was marked ended; `None` when it had already ended.
    fn claim_end(&self, id: &str) -> Option<Child> {
        let mut held = self.held();
        let child = held.get_mut(id).filter(|child| !child.ended)?;
        let before = child.clone();
        child.ended = true;
        Some(before)
    }

    fn update(&self, id: &str, change: impl FnOnce(&mut Child)) {
        if let Some(child) = self.held().get_mut(id) {
            change(child);
        }
    }

    pub(crate) fn seed(&self, restored: Vec<RestoredChild>) {
        let parents: HashMap<String, Option<String>> = restored
            .iter()
            .map(|child| (child.header.session_id.clone(), child.header.parent.clone()))
            .collect();
        let root_of = |id: &str| {
            let mut root = id.to_string();
            for _ in 0..parents.len() {
                match parents.get(&root) {
                    Some(Some(parent)) => root.clone_from(parent),
                    _ => break,
                }
            }
            root
        };
        let mut held = self.held();
        for RestoredChild {
            header,
            path,
            last_activity_at,
            headline,
            config,
            ended,
        } in restored
        {
            let Some(parent) = header.parent.clone() else {
                continue;
            };
            let child = Child {
                root: root_of(&parent),
                parent,
                agent_id: header.acp_session_id.clone().unwrap_or_default(),
                title: header.label.clone(),
                config,
                cancel: false,
                created_at: header.created_at,
                last_activity_at,
                ended,
                transcript: Arc::new(Transcript::on_disk(path, headline)),
                fold: Arc::default(),
                published: (!ended).then_some(SessionState::Running),
            };
            held.insert(header.session_id, child);
        }
    }
}

/// On `root`'s adapter connection, whose ids the agent's own are unique within.
#[must_use]
pub(crate) fn child_id(root: &str, agent_id: &str) -> SessionId {
    let separator = uniji_config::ADAPTER_ID_SEPARATOR;
    let mut parts = root.splitn(3, separator);
    match (parts.next(), parts.next()) {
        (Some(adapter), Some(generation)) => {
            format!("{adapter}{separator}{generation}{separator}{agent_id}")
        }
        _ => agent_id.to_string(),
    }
}

/// Publishes nothing: the row goes out with its root's, once the root counts the child, so its
/// first row never reads `idle`.
/// Whether the sub-agent is new.
pub(crate) async fn spawn(
    state: &Arc<SharedState>,
    root: &str,
    parent: &str,
    spawn: Spawn<'_>,
) -> bool {
    let id = child_id(root, spawn.agent_id);
    if state.subagents.holds(&id) {
        return false;
    }
    if state.is_side_chat(root) {
        state.mark_side_chat(&id);
    }
    let (adapter, cwd, repo) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(root) else {
            return false;
        };
        (entry.adapter.clone(), entry.cwd.clone(), entry.repo.clone())
    };
    let title = [spawn.task, spawn.name]
        .into_iter()
        .find(|said| !said.trim().is_empty())
        .unwrap_or("Sub-agent")
        .to_string();
    let created_at = now_ms();
    let written = crate::session_file::persist_header(
        state,
        &SessionHeader {
            version: crate::stored::FORMAT_VERSION,
            session_id: id.clone(),
            label: title.clone(),
            label_n: 0,
            adapter,
            generation: generation_of(root),
            created_at,
            acp_session_id: Some(spawn.agent_id.to_string()),
            cwd,
            worktree: None,
            repo,
            notify: false,
            scripted: false,
            unattended: false,
            parent: Some(parent.to_string()),
            origin: None,
            inherits_through: None,
            unfinished_turn: None,
            subagent: true,
        },
    )
    .await;
    if !written && state.persistence.required(&state.sessions_dir) {
        tracing::warn!(session_id = %id, "could not write a sub-agent's header; serving it unkept");
    }
    let path = state
        .sessions_dir
        .join(crate::session_file::transcript_file_name(&id));
    let transcript = Arc::new(if written {
        Transcript::persisted(path, Vec::new())
    } else {
        Transcript::held(Vec::new())
    });
    let delegated = spawn
        .prompt
        .filter(|prompt| !prompt.trim().is_empty())
        .unwrap_or(&title)
        .to_string();
    let child = Child {
        root: root.to_string(),
        parent: parent.to_string(),
        agent_id: spawn.agent_id.to_string(),
        title,
        config: SessionConfig::default(),
        cancel: spawn.cancel,
        created_at,
        last_activity_at: Some(created_at),
        ended: false,
        transcript: Arc::clone(&transcript),
        fold: Arc::default(),
        published: None,
    };
    state.subagents.held().entry(id.clone()).or_insert(child);
    // Registered first: the entry is published to whoever follows the root.
    record_entry(state, &id, &transcript, |entry_id| {
        let message = v2::UserMessage::new(minted_message_id(entry_id))
            .content(vec![v2::ContentBlock::from(delegated)]);
        EntryBody::prompt(message, Some(parent.to_string()))
    })
    .await;
    true
}

fn generation_of(id: &str) -> u64 {
    id.split(uniji_config::ADAPTER_ID_SEPARATOR)
        .nth(1)
        .and_then(|generation| generation.parse().ok())
        .unwrap_or_default()
}

pub(crate) async fn take_update(
    state: &Arc<SharedState>,
    root: &str,
    agent_id: &str,
    notification: &v1::SessionNotification,
) {
    let id = child_id(root, agent_id);
    let Some(child) = state.subagents.get(&id) else {
        return;
    };
    let dir = state
        .sessions
        .lock()
        .await
        .get(root)
        .and_then(|entry| entry.cwd.clone());
    let mut update = notification.update.clone();
    uniji_server::agent_path::resolve_update(&mut update, dir.as_deref());
    let sink = DaemonSink {
        session_id: &id,
        transcript: &child.transcript,
        state,
    };
    handle_update(&sink, update.into(), &mut *child.fold.lock().await).await;
    let now = now_ms();
    state
        .subagents
        .update(&id, |child| child.last_activity_at = Some(now));
}

/// Puts `call`, naming a nested sub-agent, on the transcript of the sub-agent that started it.
pub(crate) async fn link(
    state: &Arc<SharedState>,
    root: &str,
    agent_id: &str,
    call: &v2::ToolCallUpdate,
) {
    let id = child_id(root, agent_id);
    let Some(child) = state.subagents.get(&id) else {
        return;
    };
    let sink = DaemonSink {
        session_id: &id,
        transcript: &child.transcript,
        state,
    };
    apply_call(&sink, call, &mut *child.fold.lock().await).await;
}

async fn close_link(state: &Arc<SharedState>, child: &Child, end: SubagentEnd) {
    let Some(parent) = state.subagents.get(&child.parent) else {
        return;
    };
    let status = match end {
        SubagentEnd::Completed => v2::ToolCallStatus::Completed,
        SubagentEnd::Cancelled => v2::ToolCallStatus::Cancelled,
        SubagentEnd::Failed | SubagentEnd::Disconnected => v2::ToolCallStatus::Failed,
    };
    let sink = DaemonSink {
        session_id: &child.parent,
        transcript: &parent.transcript,
        state,
    };
    let call = crate::air_subagents::call_id(&child.agent_id);
    amend_held_call(&sink, &call, |held| held.status(status)).await;
}

/// Emits no lifecycle turn end: a child's end reaches no hook or phone a session's would.
pub(crate) async fn end(state: &Arc<SharedState>, root: &str, agent_id: &str, end: SubagentEnd) {
    let id = child_id(root, agent_id);
    let Some(child) = state.subagents.claim_end(&id) else {
        return;
    };
    close_link(state, &child, end).await;
    let (stop_reason, error) = match end {
        SubagentEnd::Completed => ("end_turn", None),
        SubagentEnd::Cancelled => ("cancelled", None),
        SubagentEnd::Failed => (
            STOP_ERROR,
            Some(RpcError::internal_error("the sub-agent failed")),
        ),
        SubagentEnd::Disconnected => (
            STOP_ERROR,
            Some(RpcError::unreachable(
                "the sub-agent's connection ended".to_string(),
            )),
        ),
    };
    record_entry(state, &id, &child.transcript, |_| {
        EntryBody::TurnEnd(TurnEndBody {
            stop_reason: stop_reason.to_string(),
        })
    })
    .await;
    state.publish(Event::StateUpdate(StateUpdateNotification::turn_ended(
        id,
        stop_reason.to_string(),
        error,
    )));
}

/// Ends every sub-agent of `root` still running, whose work went with its root's agent.
pub(crate) async fn end_abandoned(state: &Arc<SharedState>, root: &str) {
    for (_, child) in state.subagents.of_root(root) {
        end(state, root, &child.agent_id, SubagentEnd::Disconnected).await;
    }
    publish_children(state, root).await;
}

fn status_of(
    state: &SharedState,
    id: &str,
    child: &Child,
    root: Option<&SessionEntry>,
) -> SessionState {
    let live = !child.ended
        && root.is_some_and(|root| {
            root.async_tasks
                .subagents()
                .any(|(top, nested)| top == child.agent_id || nested.contains(&child.agent_id))
        });
    if !live {
        SessionState::Idle
    } else if state.asks.has_pending_for(id, None) {
        SessionState::RequiresAction
    } else {
        SessionState::Running
    }
}

fn is_listed(status: &SessionState) -> bool {
    matches!(status, SessionState::Running | SessionState::RequiresAction)
}

/// Takes the child's transcript lock, after the session list the caller holds.
async fn summary_of(
    state: &SharedState,
    sessions: &HashMap<SessionId, SessionEntry>,
    id: &str,
    child: &Child,
) -> SessionInfo {
    let root = sessions.get(&child.root);
    let status = status_of(state, id, child, root);
    let capabilities = SessionInfoCapabilities {
        cancel: (child.cancel && is_listed(&status)).then_some(CancelCapability {}),
        ..SessionInfoCapabilities::default()
    };
    SessionInfo {
        id: id.to_string(),
        title: child.title.clone(),
        cwd: root.and_then(|root| root.cwd.clone()),
        updated_at: child.last_activity_at.map(rfc3339_from_millis),
        additional_directories: Vec::new(),
        archived: Some(false),
        uniji: SessionInfoMeta {
            adapter: root.map(|root| root.adapter.clone()).unwrap_or_default(),
            created_at: child.created_at,
            state: Some(status),
            last_error: None,
            headline: child.transcript.headline().await,
            capabilities,
            prompt_capabilities: Box::default(),
            archived_at: None,
            usage: None,
            account: None,
            settings: Some(settings_of(&child.config)),
            checkout: root.and_then(|root| {
                Checkout::of(
                    root.worktree
                        .as_ref()
                        .map(crate::worktree::ManagedWorktree::checkout),
                    root.repo.clone(),
                )
            }),
            last_prompt_at: None,
            turn_started_at: None,
            agent_session_id: Some(child.agent_id.clone()),
            background: None,
            background_paused: None,
            unread_since: None,
            mark: SessionMark::Unmarked,
            needs_user: None,
            attention: None,
            pending_archive: None,
            unattended: false,
            parent: Some(child.parent.clone()),
            origin: Some(Box::new(SessionOrigin::subagent(child.parent.clone()))),
            subagent: true,
        },
        extensions: serde_json::Map::new(),
    }
}

pub(crate) async fn listed(
    state: &SharedState,
    sessions: &HashMap<SessionId, SessionEntry>,
) -> Vec<SessionInfo> {
    let mut rows = Vec::new();
    for (id, child) in state.subagents.all() {
        let summary = summary_of(state, sessions, &id, &child).await;
        if summary.uniji.state.as_ref().is_some_and(is_listed) {
            rows.push(summary);
        }
    }
    rows
}

pub(crate) fn state_of(
    state: &SharedState,
    sessions: &HashMap<SessionId, SessionEntry>,
    id: &str,
) -> Option<SessionState> {
    let child = state.subagents.get(id)?;
    Some(status_of(state, id, &child, sessions.get(&child.root)))
}

/// Built and sent under the session list the caller holds, for the reason
/// [`crate::session_view::publish_session_changed`] gives.
pub(crate) async fn publish_children_locked(
    state: &SharedState,
    sessions: &HashMap<SessionId, SessionEntry>,
    root: &str,
) {
    for (id, child) in state.subagents.of_root(root) {
        let status = status_of(state, &id, &child, sessions.get(root));
        let moved = match &child.published {
            None => is_listed(&status),
            Some(published) => *published != status,
        };
        if !moved {
            continue;
        }
        publish_row(state, sessions, &id, &child, status).await;
    }
}

async fn publish_row(
    state: &SharedState,
    sessions: &HashMap<SessionId, SessionEntry>,
    id: &str,
    child: &Child,
    status: SessionState,
) {
    let summary = summary_of(state, sessions, id, child).await;
    state
        .subagents
        .update(id, |child| child.published = Some(status));
    state.publish(Event::SessionChanged(SessionChangedNotification {
        session: summary,
    }));
}

/// Takes what the agent says the sub-agent runs on. A child whose first row is not out yet
/// carries it there, and an ended one's last row stays its last.
pub(crate) async fn configure(
    state: &SharedState,
    id: &str,
    change: impl FnOnce(&mut SessionConfig),
) {
    let sessions = state.sessions.lock().await;
    let Some(mut child) = state.subagents.get(id) else {
        return;
    };
    let before = settings_of(&child.config);
    change(&mut child.config);
    crate::session_file::record_config(state, id, &child.config).await;
    let config = child.config.clone();
    state.subagents.update(id, |held| held.config = config);
    let status = status_of(state, id, &child, sessions.get(&child.root));
    if child.published.is_some() && is_listed(&status) && before != settings_of(&child.config) {
        publish_row(state, &sessions, id, &child, status).await;
    }
}

pub(crate) async fn publish_children(state: &SharedState, root: &str) {
    let sessions = state.sessions.lock().await;
    publish_children_locked(state, &sessions, root).await;
}

/// A sub-agent is never resumed, so it counts as active wherever its root is.
pub(crate) fn root_of(state: &SharedState, id: &str) -> Option<SessionId> {
    state.subagents.root(id)
}

/// `None` when `id` is no sub-agent's session.
pub(crate) fn options_of(
    state: &SharedState,
    id: &str,
) -> Option<Vec<uniji_protocol::session_options::SessionConfigOption>> {
    Some(state.subagents.get(id)?.config.presented())
}

/// # Errors
///
/// When `id` is a sub-agent's session.
pub(crate) fn refuse(state: &SharedState, id: &str, verb: &str) -> Result<(), RpcError> {
    if state.subagents.holds(id) {
        return Err(RpcError::invalid_params(format!(
            "session {id} is a sub-agent, which takes no {verb}"
        )));
    }
    Ok(())
}

/// `None` when `id` is no sub-agent's session.
pub(crate) async fn cancel(state: &SharedState, id: &str) -> Option<Result<(), RpcError>> {
    let child = state.subagents.get(id)?;
    if !child.cancel {
        return Some(Err(RpcError::invalid_params(format!(
            "session {id} is a sub-agent its agent does not let be cancelled"
        ))));
    }
    let turn = {
        let sessions = state.sessions.lock().await;
        let root = sessions.get(&child.root);
        if !is_listed(&status_of(state, id, &child, root)) {
            return Some(Err(RpcError::no_turn_running(id)));
        }
        root.and_then(|root| root.turn.clone())
    };
    let Some(turn) = turn else {
        return Some(Err(RpcError::no_turn_running(id)));
    };
    Some(
        turn.cancel_child(&child.agent_id)
            .map_err(|err| RpcError::unreachable(format!("could not reach the adapter: {err}"))),
    )
}

/// An ask a sub-agent raised is answerable on its own session, and on each sub-agent's session
/// above it.
pub(crate) fn show_ask<K: Kind>(
    state: &SharedState,
    root: &str,
    acp_session_id: &str,
    ask_id: &str,
) {
    let mut shown = Some(child_id(root, acp_session_id));
    while let Some(id) = shown.take() {
        let Some(child) = state.subagents.get(&id) else {
            return;
        };
        K::of(&state.asks).show_on_child(ask_id, id, |params| {
            state.publish(K::requested_event(params));
        });
        shown = (child.parent != root).then_some(child.parent);
    }
}

/// `_sh.uniji/session/open` for a sub-agent's session, which has no commands or
/// suggestions.
///
/// # Errors
///
/// When no sub-agent is held under the id.
pub(crate) async fn open(
    params: OpenSessionRequest,
    state: &SharedState,
    hold: &SnapshotHold,
    sessions: tokio::sync::MutexGuard<'_, HashMap<SessionId, SessionEntry>>,
) -> Result<OpenSessionResponse, RpcError> {
    let (Some(child), Some(status)) = (
        state.subagents.get(&params.session_id),
        state_of(state, &sessions, &params.session_id),
    ) else {
        return Err(RpcError::unknown_session(&params.session_id));
    };
    let transcript = child.transcript().lock().await;
    hold.begin();
    let page = uniji_server::page::newest(&transcript, params.limit);
    let pending_permissions = state.asks.permissions.pending_for(&params.session_id);
    let pending_elicitations = state.asks.elicitations.pending_for(&params.session_id);
    let seq = state.sequences.current_of(&params.session_id).await;
    drop(transcript);
    drop(sessions);
    Ok(OpenSessionResponse {
        cursors: Vec::new(),
        session_id: params.session_id,
        transcript: page.entries,
        pending_permissions,
        pending_elicitations,
        state: status,
        seq,
        config_options: child.config.presented(),
        available_commands: Vec::new(),
        prompt_suggestions: Vec::new(),
        earlier: page.earlier,
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn read_child(dir: &std::path::Path, agent_id: &str, ended: bool) -> Child {
        let path = dir.join(format!("{agent_id}.jsonl"));
        std::fs::write(&path, "").expect("writes");
        Child {
            root: "root".to_string(),
            parent: "root".to_string(),
            agent_id: agent_id.to_string(),
            title: String::new(),
            config: SessionConfig::default(),
            cancel: false,
            created_at: 0,
            last_activity_at: None,
            ended,
            transcript: Arc::new(Transcript::persisted(path, Vec::new())),
            fold: Arc::default(),
            published: None,
        }
    }

    #[tokio::test]
    async fn only_an_ended_sub_agents_transcript_is_released() {
        let dir = tempfile::tempdir().expect("temp dir");
        let subagents = Subagents::default();
        for (agent_id, ended) in [("live", false), ("ended", true)] {
            subagents.held().insert(
                agent_id.to_string(),
                read_child(dir.path(), agent_id, ended),
            );
        }
        assert_eq!(subagents.release_idle(Duration::ZERO), 1);
        for (agent_id, held) in [("live", true), ("ended", false)] {
            let child = subagents.get(agent_id).expect("held");
            assert_eq!(child.transcript.is_held().await, held, "{agent_id}");
        }
    }
}
