//! The records that title a session, one per tier of who chose the title.

use super::{Record, keeping_writes, persist_record, take_lost_write};
use crate::state::SharedState;

/// Persists a rename, and answers whether the file holds it, or needs none.
///
/// The in-memory half is the caller's: the label lives on the session entry, not
/// in the transcript vector, so there is no transcript lock to take here. The
/// caller holds the session-list lock across this call — see the `rename` verb for
/// why that ordering is the point rather than an accident.
pub(crate) async fn record_rename(
    state: &SharedState,
    session_id: &str,
    label: &str,
    generated: bool,
) -> bool {
    let label = label.to_string();
    kept(state, session_id, Record::Renamed { label, generated }).await
}

/// As [`record_rename`], for a title nobody chose.
pub(crate) async fn record_generated(state: &SharedState, session_id: &str, title: &str) -> bool {
    let title = title.to_string();
    kept(state, session_id, Record::Generated { title }).await
}

async fn kept(state: &SharedState, session_id: &str, record: Record) -> bool {
    keeping_writes(async {
        let _ = persist_record(state, session_id, record).await;
        !take_lost_write()
    })
    .await
}

pub(crate) async fn record_title(state: &SharedState, session_id: &str, title: &str, prompt: bool) {
    let _ = persist_record(
        state,
        session_id,
        Record::Titled {
            title: title.to_string(),
            prompt,
        },
    )
    .await;
}
