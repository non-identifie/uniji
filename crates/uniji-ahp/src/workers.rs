//! The worker chats a chat names as sub-agents, and the rows they are listed as.

use ahp_types::state::{BackgroundWork, ChatState, ResponsePart, ToolCallState, ToolResultContent};
use uniji_protocol::session::{SessionInfo, SessionInfoCapabilities, SessionOrigin, SessionState};

/// A worker chat a sub-agent runs in, as the chat that spawned it names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Named {
    pub chat: String,
    pub title: String,
}

/// What a chat followed as a session of its own is to the session it hangs under.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A worker chat a tool call spawned: it takes nothing from a person.
    Subagent,
    /// A fork or side chat, or any chat the host's catalog lists beside the main one.
    Chat,
}

/// A chat followed as a session of its own, whose id is its chat's URI.
#[derive(Clone, Debug)]
pub(crate) struct Worker {
    pub kind: Kind,
    /// A chat the host marks read-only takes no prompt, as a sub-agent takes none.
    pub read_only: bool,
    /// The chat's own agent, when the host names one; else its parent's.
    pub provider: Option<String>,
    pub parent: String,
    /// Kept when `parent` moves; absent for a chat the host names no source of.
    pub origin: Option<SessionOrigin>,
    pub title: String,
    pub created_at: u64,
    /// The state its row was last announced in.
    pub published: Option<SessionState>,
}

impl Worker {
    /// Whether a person may prompt, cancel or rewind it.
    pub(crate) fn takes_input(&self) -> bool {
        self.kind == Kind::Chat && !self.read_only
    }
}

/// Every worker chat `chat` names: in a tool call's `subagent` result, or as background work.
pub(crate) fn named(chat: &ChatState) -> Vec<Named> {
    let parts = chat
        .turns
        .iter()
        .flat_map(|turn| &turn.response_parts)
        .chain(
            chat.active_turn
                .iter()
                .flat_map(|turn| &turn.response_parts),
        );
    let mut named: Vec<Named> = Vec::new();
    let mut add = |found: Named| {
        if named.iter().all(|held| held.chat != found.chat) {
            named.push(found);
        }
    };
    for part in parts {
        let ResponsePart::ToolCall(call) = part else {
            continue;
        };
        for content in results(&call.tool_call).into_iter().flatten() {
            if let ToolResultContent::Subagent(subagent) = content {
                add(Named {
                    chat: subagent.resource.clone(),
                    title: subagent.title.clone(),
                });
            }
        }
    }
    for work in chat.background_work.iter().flatten() {
        if let BackgroundWork::Subagent(subagent) = work {
            add(Named {
                chat: subagent.chat.clone(),
                title: subagent.label.clone(),
            });
        }
    }
    named
}

fn results(call: &ToolCallState) -> Option<&Vec<ToolResultContent>> {
    match call {
        ToolCallState::Running(call) => call.content.as_ref(),
        ToolCallState::PendingResultConfirmation(call) => call.content.as_ref(),
        ToolCallState::Completed(call) => call.content.as_ref(),
        _ => None,
    }
}

/// How much of `chat`'s work runs in the background.
pub(crate) fn background(chat: &ChatState) -> u32 {
    chat.background_work
        .as_ref()
        .map_or(0, |work| u32::try_from(work.len()).unwrap_or(u32::MAX))
}

/// A followed chat's row: its parent's directory and agent. A sub-agent is granted nothing a
/// client may send it; any other chat keeps what its parent is granted.
pub(crate) fn row(
    id: &str,
    worker: &Worker,
    parent: &SessionInfo,
    state: SessionState,
) -> SessionInfo {
    let mut row = parent.clone();
    row.id = id.to_string();
    row.title.clone_from(&worker.title);
    row.archived = Some(false);
    row.uniji.created_at = worker.created_at;
    row.uniji.state = Some(state);
    row.uniji.last_error = None;
    row.uniji.headline = None;
    if !worker.takes_input() {
        row.uniji.capabilities = SessionInfoCapabilities::default();
        row.uniji.prompt_capabilities = Box::default();
    }
    row.uniji.archived_at = None;
    row.uniji.usage = None;
    row.uniji.background = None;
    row.uniji.unread_since = None;
    row.uniji.parent = Some(worker.parent.clone());
    row.uniji.origin = worker.origin.clone().map(Box::new);
    row.uniji.subagent = worker.kind == Kind::Subagent;
    row
}

/// A sub-agent is listed while it works or waits on a person; any other chat always is.
pub(crate) fn is_listed(worker: &Worker, state: &SessionState) -> bool {
    worker.kind == Kind::Chat
        || matches!(state, SessionState::Running | SessionState::RequiresAction)
}
