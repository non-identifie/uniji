//! Holding a connection's live events while a snapshot is answered, so none above the
//! snapshot's `seq` overtakes it.

use std::sync::{Mutex, MutexGuard, PoisonError};

use tokio::sync::{mpsc, oneshot};

/// Begun as a snapshot is read, and released once its answer is queued.
#[derive(Debug)]
pub struct SnapshotHold {
    requests: Option<mpsc::UnboundedSender<oneshot::Receiver<()>>>,
    release: Mutex<Option<oneshot::Sender<()>>>,
}

/// The half of a [`SnapshotHold`] kept by whatever forwards the live events.
#[derive(Debug)]
pub struct Holds(mpsc::UnboundedReceiver<oneshot::Receiver<()>>);

impl SnapshotHold {
    /// A hold, and what the forwarder of the events it holds waits on.
    #[must_use]
    pub fn new() -> (Self, Holds) {
        let (requests, holds) = mpsc::unbounded_channel();
        let hold = Self {
            requests: Some(requests),
            release: Mutex::default(),
        };
        (hold, Holds(holds))
    }

    /// For a snapshot no connection's live events surround.
    #[must_use]
    pub fn none() -> Self {
        Self {
            requests: None,
            release: Mutex::default(),
        }
    }

    /// Holds every event published from here on. Never waits, so it is called under the lock
    /// the snapshot is read in, before anything the snapshot states is read.
    pub fn begin(&self) {
        let Some(requests) = &self.requests else {
            return;
        };
        let (release, released) = oneshot::channel();
        if requests.send(released).is_ok() {
            *self.held() = Some(release);
        }
    }

    /// Lets the events go on. Does nothing when no hold began.
    pub fn release(&self) {
        self.held().take();
    }

    /// Whether a hold has begun and not been released.
    #[must_use]
    pub fn is_held(&self) -> bool {
        self.held().is_some()
    }

    fn held(&self) -> MutexGuard<'_, Option<oneshot::Sender<()>>> {
        self.release.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Holds {
    /// Waits out every hold begun so far. Called with an event in hand: a hold that covers it
    /// was begun before it was published, so is already here.
    pub async fn wait_out(&mut self) {
        while let Ok(released) = self.0.try_recv() {
            let _ = released.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;

    #[test]
    fn a_hold_begun_is_waited_out_until_it_is_released() {
        let (hold, mut holds) = SnapshotHold::new();
        assert_eq!(holds.wait_out().now_or_never(), Some(()), "none begun");

        hold.begin();
        assert!(hold.is_held());
        {
            let mut waiting = std::pin::pin!(holds.wait_out());
            assert_eq!(waiting.as_mut().now_or_never(), None, "held");
            hold.release();
            assert_eq!(waiting.now_or_never(), Some(()), "released");
        }
        assert!(!hold.is_held());
        assert_eq!(holds.wait_out().now_or_never(), Some(()));
    }

    #[test]
    fn a_hold_dropped_unreleased_holds_nothing() {
        let (hold, mut holds) = SnapshotHold::new();
        hold.begin();
        drop(hold);
        assert_eq!(holds.wait_out().now_or_never(), Some(()));
    }
}
