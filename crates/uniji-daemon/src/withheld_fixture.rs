//! Capabilities the fixture daemon leaves out of `initialize`, for a client
//! test of a host that lacks them.

use std::sync::atomic::{AtomicBool, Ordering};

/// Which capabilities `initialize` leaves out.
#[derive(Debug, Default)]
pub struct Withheld {
    worktree: AtomicBool,
    upload: AtomicBool,
}

impl Withheld {
    /// Leaves worktree creation out of later handshakes.
    pub fn withhold_worktree(&self) {
        self.worktree.store(true, Ordering::Relaxed);
    }

    /// Whether worktree creation is withheld.
    #[must_use]
    pub(crate) fn worktree(&self) -> bool {
        self.worktree.load(Ordering::Relaxed)
    }

    /// Leaves upload out of later handshakes.
    pub fn withhold_upload(&self) {
        self.upload.store(true, Ordering::Relaxed);
    }

    /// Whether upload is withheld.
    #[must_use]
    pub(crate) fn upload(&self) -> bool {
        self.upload.load(Ordering::Relaxed)
    }
}
