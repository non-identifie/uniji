//! A point in the daemon a test stops at and lets go of: a bind after its agent
//! answered, a connection's end before it ends its sessions, or a worktree
//! removal between its snapshot and the recheck before the remove.

use std::sync::atomic::{AtomicBool, Ordering};

/// Whether the next pass stops here, whether it got there, and its release.
#[derive(Debug)]
pub struct Held {
    armed: AtomicBool,
    reached: AtomicBool,
    release: tokio::sync::Semaphore,
}

impl Default for Held {
    fn default() -> Self {
        Self {
            armed: AtomicBool::new(false),
            reached: AtomicBool::new(false),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}

impl Held {
    /// Makes the next pass stop until [`Self::release`].
    pub fn arm(&self) {
        self.armed.store(true, Ordering::Relaxed);
    }

    /// Whether an armed hold has stopped a pass.
    #[must_use]
    pub fn reached(&self) -> bool {
        self.reached.load(Ordering::Relaxed)
    }

    /// Lets the stopped pass go on.
    pub fn release(&self) {
        self.release.add_permits(1);
    }

    pub(crate) async fn hold(&self) {
        if self.armed.swap(false, Ordering::Relaxed) {
            self.reached.store(true, Ordering::Relaxed);
            if let Ok(permit) = self.release.acquire().await {
                permit.forget();
            }
        }
    }
}
