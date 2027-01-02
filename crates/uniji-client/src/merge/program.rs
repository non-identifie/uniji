//! Whether the program a backend runs in is known to be closed.

use super::{BackendId, Merge};
use crate::Away;

/// What the last dial learned of the program a backend runs in, until the next one starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Program {
    Unknown,
    Closed,
}

impl Program {
    pub(super) fn behind(error: &anyhow::Error) -> Self {
        match Away::within(error) {
            Some(Away { closed: true, .. }) => Self::Closed,
            _ => Self::Unknown,
        }
    }
}

impl Merge {
    /// Whether `backend`'s last dial found the program it runs in closed, and none has begun
    /// since: it runs nothing.
    pub fn is_away(&self, backend: &BackendId) -> bool {
        self.lock()
            .iter()
            .any(|held| held.id == *backend && held.program == Program::Closed)
    }
}
