//! A daemon that dies between reading a prompt's reply and persisting the
//! turn's end, for a test of what the next daemon makes of that turn.

use std::sync::atomic::{AtomicBool, Ordering};

/// Whether the daemon stops at a turn's end, and whether it got there.
#[derive(Debug, Default)]
pub struct HeldTurnEnd {
    armed: AtomicBool,
    reached: AtomicBool,
}

impl HeldTurnEnd {
    /// Makes the next turn's end stop short of being persisted.
    pub fn arm(&self) {
        self.armed.store(true, Ordering::Relaxed);
    }

    /// Whether an armed hold has stopped a turn's end.
    #[must_use]
    pub fn reached(&self) -> bool {
        self.reached.load(Ordering::Relaxed)
    }

    /// Never returns once armed.
    pub(crate) async fn hold(&self) {
        if self.armed.load(Ordering::Relaxed) {
            self.reached.store(true, Ordering::Relaxed);
            std::future::pending::<()>().await;
        }
    }
}
