use super::{Left, ReplayedFile};
use crate::subagent_sessions::RestoredChild;

impl ReplayedFile {
    pub(super) fn into_child(self) -> RestoredChild {
        RestoredChild {
            ended: self.cut_off.is_none_or(|cut| cut.left != Left::OpenTurn),
            config: self.standing.config,
            header: self.header,
            path: self.path,
            last_activity_at: self.last_activity_at,
            headline: self.headline,
        }
    }
}

#[cfg(feature = "testing")]
impl super::Restored {
    /// Holds the sub-agents in `state`, as a daemon start does, and returns their ids.
    pub fn seed_subagents(&mut self, state: &crate::state::SharedState) -> Vec<super::SessionId> {
        let children = std::mem::take(&mut self.subagents);
        let ids = children
            .iter()
            .map(|child| child.header.session_id.clone())
            .collect();
        state.subagents.seed(children);
        ids
    }
}
