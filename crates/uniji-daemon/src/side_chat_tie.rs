//! Which side chats follow a session: docs/protocol/session-setup.md § Detaching a side chat.

use std::collections::HashMap;

use uniji_protocol::session::{SessionId, SideChat};

use crate::state::SessionEntry;

impl SessionEntry {
    /// The side chat's tie to its parent, until a person detaches it.
    pub(crate) fn side_chat(&self) -> Option<SideChat> {
        let origin = self.origin.as_ref()?;
        let under_its_origin = self.parent.as_ref() == Some(&origin.session_id);
        (self.is_a_side_chat() && under_its_origin && !self.detached)
            .then_some(SideChat { detachable: true })
    }
}

pub(crate) fn tied_to<'a>(
    sessions: &'a HashMap<SessionId, SessionEntry>,
    parent: &'a str,
) -> impl Iterator<Item = (&'a SessionId, &'a SessionEntry)> {
    sessions.iter().filter(move |(_, entry)| {
        entry.side_chat().is_some() && entry.parent.as_deref() == Some(parent)
    })
}

/// When a session archived now is filed. A tied side chat archived before its parent is always
/// earlier than it, and one archived with it never is, which [`filed_with`] reads.
pub(crate) fn filed_at(sessions: &HashMap<SessionId, SessionEntry>, session_id: &str) -> u64 {
    let after_its_side_chats = tied_to(sessions, session_id)
        .filter_map(|(_, chat)| chat.archived_at)
        .map(|at| at + 1);
    let with_its_parent = sessions
        .get(session_id)
        .filter(|entry| entry.side_chat().is_some())
        .and_then(|entry| sessions.get(entry.parent.as_ref()?))
        .and_then(|parent| parent.archived_at);
    after_its_side_chats
        .chain(with_its_parent)
        .fold(crate::session_file::now_ms(), u64::max)
}

/// The side chats archived with a parent filed at `at`, which come back with it.
pub(crate) fn filed_with(
    sessions: &HashMap<SessionId, SessionEntry>,
    parent: &str,
    at: u64,
) -> Vec<SessionId> {
    tied_to(sessions, parent)
        .filter(|(_, chat)| chat.archived_at.is_some_and(|filed| filed >= at))
        .map(|(id, _)| id.clone())
        .collect()
}
