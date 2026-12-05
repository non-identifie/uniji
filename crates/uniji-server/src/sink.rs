//! Where the ACP fold writes: a host's transcript and session state.

use std::future::Future;

use agent_client_protocol::v1::schema as v1;
use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};

/// A change to what a session *is*, rather than to its history.
#[derive(Debug, Clone, PartialEq)]
// Every host matches each change, so a new one must break them.
#[allow(clippy::exhaustive_enums)]
pub enum SessionChange {
    /// `current_mode_update`.
    Mode(String),
    /// `config_option_update`: the whole set, as ACP typed it.
    ConfigOptions(Vec<v1::SessionConfigOption>),
    /// `usage_update`: the context window's fill.
    Usage {
        /// Tokens in context.
        used: u64,
        /// The context window's size in tokens.
        size: u64,
        /// What the session has cost so far, when the agent reports it.
        cost: Option<uniji_protocol::session::SessionCost>,
    },
    /// `available_commands_update`.
    Commands(v2::AvailableCommandsUpdate),
    /// `session_info_update`: a title the agent volunteered.
    AgentTitle(String),
    /// Not a change to the session but relayed beside them: live, never recorded.
    Notice(v2::Notice),
    /// `plan_removed`, after the plan's entry was patched empty: live, never recorded.
    PlanRemoved(String),
}

/// The one session the fold is folding into.
///
/// Every future is `Send` because hosts drive the fold from a spawned task.
pub trait TranscriptSink: Sync {
    /// The id of that session.
    fn session_id(&self) -> &str;

    /// The first `Some` that `pick` returns, newest entry first.
    fn find_held<T: Send>(
        &self,
        pick: impl FnMut(&TranscriptEntry) -> Option<T> + Send,
    ) -> impl Future<Output = Option<T>> + Send;

    /// Appends the entry `body` builds from its new id, and returns the id.
    fn record(
        &self,
        body: impl FnOnce(EntryId) -> EntryBody + Send,
    ) -> impl Future<Output = EntryId> + Send;

    /// Appends `chunk` to the entry `entry_id` holds.
    fn append(
        &self,
        entry_id: EntryId,
        chunk: serde_json::Value,
    ) -> impl Future<Output = ()> + Send;

    /// Replaces the body of the entry `entry_id` holds.
    fn update(&self, entry_id: EntryId, body: EntryBody) -> impl Future<Output = ()> + Send;

    /// Applies `change` to the session's state.
    fn change_session(&self, change: SessionChange) -> impl Future<Output = ()> + Send;
}
