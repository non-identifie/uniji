//! What the daemon remembers of a session by its id alone.

use uniji_server::sync::locked;

use super::SharedState;

impl SharedState {
    pub(crate) fn mark_deleted(&self, session_id: &str) {
        locked(&self.deleted).insert(session_id.to_string());
    }

    #[must_use]
    pub(crate) fn is_deleted(&self, session_id: &str) -> bool {
        locked(&self.deleted).contains(session_id)
    }

    pub(crate) fn mark_side_chat(&self, session_id: &str) {
        locked(&self.side_chats).insert(session_id.to_string());
    }

    pub(crate) fn mark_toolless(&self, session_id: &str) {
        locked(&self.toolless).insert(session_id.to_string());
    }

    #[must_use]
    pub(crate) fn is_toolless(&self, session_id: &str) -> bool {
        locked(&self.toolless).contains(session_id)
    }

    /// Whether `session_id` is the session of a hook's side chat.
    #[must_use]
    pub(crate) fn is_side_chat(&self, session_id: &str) -> bool {
        locked(&self.side_chats).contains(session_id)
    }
}
