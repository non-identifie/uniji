//! What the fold reads, in types it owns: each protocol version is lifted into
//! [`FoldUpdate`] before the fold sees it.

use uniji_protocol::entry::v2;

use crate::sink::SessionChange;

/// One session update, as the fold reads it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum FoldUpdate {
    /// A piece of what the person said.
    UserMessageChunk(Chunk),
    /// A piece of what the agent said.
    AgentMessageChunk(Chunk),
    /// A piece of the agent's reasoning.
    AgentThoughtChunk(Chunk),
    /// A call announced whole: whatever the transcript holds for its id is
    /// replaced.
    ToolCall(ToolCallPatch),
    /// A call patched: a member the patch does not name carries forward.
    ToolCallUpdate(ToolCallPatch),
    /// A plan that carries no id of its own; the session holds one of these.
    Plan(Vec<v2::PlanEntry>),
    /// `None` here and below: the lift could not read the payload.
    PlanUpdate(Option<v2::PlanUpdate>),
    /// A plan the agent dropped.
    PlanRemoved {
        /// The dropped plan's id.
        plan_id: String,
    },
    /// Session state an open turn applies and an idle session ignores.
    SessionState(SessionChange),
    /// `session_info_update`.
    SessionInfo {
        /// The title the agent volunteered, if it named one.
        title: Option<String>,
    },
    /// The commands the agent offers.
    Commands(v2::AvailableCommandsUpdate),
    /// A notice relayed beside the session.
    Notice(Option<v2::Notice>),
    /// A compaction opened or closed.
    CompactionUpdate(Option<v2::CompactionUpdate>),
    /// A piece of a compaction's summary.
    CompactionSummaryChunk {
        /// The compaction the piece belongs to.
        compaction_id: String,
        /// The piece, or `None` when the lift could not read it.
        block: Option<v2::ContentBlock>,
    },
    /// A session cursor, which its server reads before the fold.
    Cursor,
    /// A kind with no transcript entry, named by its wire tag.
    Unmapped {
        /// The wire tag.
        variant: String,
    },
}

/// A streamed piece of a message, a thought or a summary.
#[derive(Debug, Clone)]
pub struct Chunk {
    pub(crate) message_id: Option<String>,
    /// `None` when the lift could not read the block.
    pub(crate) block: Option<v2::ContentBlock>,
}

/// What a tool-call update names; `None` leaves the held member as it was.
#[derive(Debug, Clone, Default)]
pub struct ToolCallPatch {
    pub(crate) tool_call_id: String,
    pub(crate) title: Option<String>,
    pub(crate) kind: Option<v2::ToolKind>,
    pub(crate) status: Option<v2::ToolCallStatus>,
    pub(crate) content: Option<Vec<v2::ToolCallContent>>,
    pub(crate) locations: Option<Vec<v2::ToolCallLocation>>,
    pub(crate) name: Option<String>,
    pub(crate) meta: Option<v2::Meta>,
    pub(crate) raw_output: Option<serde_json::Value>,
    /// The `description` of the call's raw input, not yet known to be the agent's account of it.
    pub(crate) input_description: Option<String>,
}

impl FoldUpdate {
    /// Whether this update is the agent speaking, which is what opens an
    /// unprompted turn and tells a relayed user message from an echo.
    #[must_use]
    pub fn is_agent_output(&self) -> bool {
        matches!(
            self,
            Self::AgentMessageChunk(_)
                | Self::AgentThoughtChunk(_)
                | Self::ToolCall(_)
                | Self::ToolCallUpdate(_)
                | Self::Plan(_)
                | Self::PlanUpdate(_)
                | Self::PlanRemoved { .. }
        )
    }

    /// The compaction this update opens, patches or extends.
    #[must_use]
    pub fn compaction_id(&self) -> Option<String> {
        match self {
            Self::CompactionUpdate(Some(update)) => Some(update.compaction_id.to_string()),
            Self::CompactionSummaryChunk { compaction_id, .. } => Some(compaction_id.clone()),
            _ => None,
        }
    }

    /// Whether this update moves a compaction to `completed`, `failed` or `cancelled`.
    #[must_use]
    pub fn ends_compaction(&self) -> bool {
        matches!(self, Self::CompactionUpdate(Some(update)) if matches!(
            update.status.value(),
            Some(
                v2::CompactionStatus::Completed
                    | v2::CompactionStatus::Failed
                    | v2::CompactionStatus::Cancelled
            )
        ))
    }

    /// The call a tool-call announcement or patch names.
    #[must_use]
    pub fn tool_call_id(&self) -> Option<&str> {
        match self {
            Self::ToolCall(patch) | Self::ToolCallUpdate(patch) => Some(&patch.tool_call_id),
            _ => None,
        }
    }
}
