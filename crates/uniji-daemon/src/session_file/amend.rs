//! Changing an entry a transcript already holds.

use std::sync::Arc;

use uniji_protocol::entry::TranscriptUpdateNotification;
use uniji_protocol::entry::{BodyPatch, EntryBody, EntryId};
use uniji_protocol::event::Event;

use super::{Record, Transcript, now_ms, persist_and_publish};
use crate::state::SharedState;
use crate::stored::StoredPatch;

/// Moves the entry `entry_id` names to `next` — for a tool call progressing,
/// where the *shape* of the entry changes rather than its text growing.
///
/// Sends the members that changed, and nothing at all when none did or the
/// entry is not held. Holds
/// the transcript lock across the persist for the reason [`super::record_entry`]
/// does.
pub async fn update_entry(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    entry_id: EntryId,
    next: EntryBody,
) {
    let next = |held: &EntryBody| Some(crate::explain::kept(held, next));
    amend_entry(state, session_id, transcript, entry_id, next).await;
}

/// [`update_entry`] for a change that depends on the body held, built under
/// the lock from the body held then, so a patch landing since the caller last
/// read the entry is kept. `None` leaves the entry as it is.
pub async fn amend_entry(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    entry_id: EntryId,
    amend: impl FnOnce(&EntryBody) -> Option<EntryBody>,
) {
    amend_at(
        state,
        session_id,
        transcript,
        entry_id,
        Some(now_ms()),
        amend,
    )
    .await;
}

/// [`amend_entry`] for a change that is no activity of the entry's: its `updated_at` stays, which
/// a reader takes a call's duration and the session's last activity from.
pub(crate) async fn annotate_entry(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    entry_id: EntryId,
    amend: impl FnOnce(&EntryBody) -> Option<EntryBody>,
) {
    amend_at(state, session_id, transcript, entry_id, None, amend).await;
}

/// `at` is one reading for memory, disk and wire; `None` keeps the entry's own.
async fn amend_at(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    entry_id: EntryId,
    at: Option<u64>,
    amend: impl FnOnce(&EntryBody) -> Option<EntryBody>,
) {
    let mut held = transcript.lock().await;
    let Some(target) = held.iter_mut().rev().find(|entry| entry.id == entry_id) else {
        tracing::warn!(
            %session_id,
            entry_id,
            "dropping an update naming an entry that is not in the transcript"
        );
        return;
    };
    let Some(next) = amend(&target.body) else {
        return;
    };
    let Some(patch) = BodyPatch::between(&target.body, &next) else {
        return;
    };
    let stored = StoredPatch::of_update(&patch, &next);
    let at = at.unwrap_or(target.updated_at);
    target.body = next;
    target.updated_at = at;
    persist_and_publish(
        state,
        session_id,
        Ok(Record::Update {
            entry_id,
            body: None,
            patch: Some(stored),
            at,
        }),
        Event::TranscriptUpdate(TranscriptUpdateNotification {
            session_id: session_id.to_string(),
            entry_id,
            body: patch,
            at,
        }),
    )
    .await;
}
