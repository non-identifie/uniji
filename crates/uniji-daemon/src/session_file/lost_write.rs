//! The records a session's file needed and did not get, noted per task so the
//! turn driver leaves the update that wanted them unacknowledged.

use std::future::Future;

use crate::state::SharedState;
use uniji_protocol::sequence::Seq;

tokio::task_local! {
    static LOST_WRITE: std::cell::Cell<bool>;
}

/// Runs `work` noting each record a session's file needed and did not get, for
/// [`take_lost_write`] to read on the same task.
pub(crate) async fn keeping_writes<F: Future>(work: F) -> F::Output {
    LOST_WRITE.scope(std::cell::Cell::new(false), work).await
}

/// Whether a record was lost on this task since the last call. `false` outside
/// [`keeping_writes`].
pub(crate) fn take_lost_write() -> bool {
    LOST_WRITE.try_with(std::cell::Cell::take).unwrap_or(false)
}

/// Whether a write that answered `seq` was owed to a file and missed it.
pub(super) fn is_lost(state: &SharedState, session_id: &str, seq: Option<Seq>) -> bool {
    seq.is_none() && state.records(session_id) && state.persistence.required(&state.sessions_dir)
}

pub(super) fn note_lost_write(state: &SharedState, session_id: &str, seq: Option<Seq>) {
    if is_lost(state, session_id, seq) {
        let _ = LOST_WRITE.try_with(|lost| lost.set(true));
    }
}
