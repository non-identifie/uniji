//! The session cursors the daemon announces, one before each prompt it can fork or rewind at.
//! Specified in the daemon's turns page, § Cursors.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

use uniji_protocol::entry::v2::CursorCapabilities;
use uniji_protocol::entry::{EntryBody, EntryId, TranscriptEntry};
use uniji_protocol::event::Event;
use uniji_protocol::session::{
    CursorUpdate, CursorUpdateNotification, RewindMode, SessionId, prompt_cursor,
};

use crate::state::{SessionEntry, SharedState};

/// The prompts with a checkpoint, by `messageId`.
pub(crate) type Checkpoints = HashSet<String>;

/// Reads the session's checkpoints, taking the session-list lock for a moment: it asks git, so
/// no caller may hold that lock across it.
pub(crate) async fn checkpoints(state: &SharedState, session_id: &str) -> Checkpoints {
    let worktree: Option<PathBuf> = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| Some(entry.worktree.as_ref()?.path.clone()));
    match worktree {
        Some(worktree) => crate::checkpoint::kept(&worktree, session_id).await,
        None => Checkpoints::new(),
    }
}

/// The cursors before the prompts of `transcript` that `shown` holds too.
pub(crate) fn before_prompts(
    entry: &SessionEntry,
    transcript: &[TranscriptEntry],
    checkpoints: &Checkpoints,
    shown: &[TranscriptEntry],
) -> Vec<CursorUpdate> {
    let (Some(first), Some(last)) = (shown.first(), shown.last()) else {
        return Vec::new();
    };
    if !entry.forks || entry.live_prompt_tx().is_none() {
        return Vec::new();
    }
    let from = transcript.partition_point(|held| held.id < first.id);
    let to = transcript.partition_point(|held| held.id <= last.id);
    (from..to)
        .filter_map(|at| before_prompt(entry, transcript, checkpoints, at))
        .collect()
}

/// A message another session sent gets none: no client may rewind to one.
/// docs/protocol/transcript.md § Messages from another session
fn before_prompt(
    entry: &SessionEntry,
    transcript: &[TranscriptEntry],
    checkpoints: &Checkpoints,
    at: usize,
) -> Option<CursorUpdate> {
    let EntryBody::UserMessage(message) = &transcript[at].body else {
        return None;
    };
    if crate::fork::steered(transcript, at) {
        return None;
    }
    let message_id = message.message_id.to_string();
    let forks = crate::fork::cut_at(transcript, at, entry.inherits_through.as_deref()).is_some();
    let rewinds = forks || entry.agent_cursors.at(transcript[at].id).is_some();
    let restores = checkpoints.contains(&message_id);
    let modes: Vec<RewindMode> = [
        (rewinds, RewindMode::Conversation),
        (restores, RewindMode::Files),
        (forks && restores, RewindMode::Both),
    ]
    .into_iter()
    .filter_map(|(served, mode)| served.then_some(mode))
    .collect();
    (forks || !modes.is_empty()).then(|| prompt_cursor(&message_id, forks, &modes))
}

/// Pushes the cursor before `prompt`, or before every prompt without one. Sent under the
/// transcript's lock, so none follows the rewind that dropped its prompt.
pub(crate) async fn announce(state: &Arc<SharedState>, session_id: &str, prompt: Option<EntryId>) {
    push(state, session_id, prompt, false).await;
}

/// [`announce`] for a prompt whose agent cursor changed, cleared when nothing serves it any more.
pub(crate) async fn changed(state: &Arc<SharedState>, session_id: &str, prompt: EntryId) {
    push(state, session_id, Some(prompt), true).await;
}

async fn push(
    state: &Arc<SharedState>,
    session_id: &str,
    prompt: Option<EntryId>,
    announced: bool,
) {
    let checkpoints = checkpoints(state, session_id).await;
    let sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get(session_id) else {
        return;
    };
    let transcript = entry.transcript.lock().await;
    let shown = match prompt {
        Some(prompt) => {
            let Some(at) = transcript.iter().rposition(|held| held.id == prompt) else {
                return;
            };
            &transcript[at..=at]
        }
        None => &transcript[..],
    };
    let mut cursors = before_prompts(entry, &transcript, &checkpoints, shown);
    if announced && entry.forks && cursors.is_empty() {
        cursors.extend(shown.iter().filter_map(cleared));
    }
    for cursor in cursors {
        state.publish(pushed(&session_id.to_owned(), cursor));
    }
}

/// What takes back the cursor before `prompt`.
fn cleared(prompt: &TranscriptEntry) -> Option<CursorUpdate> {
    let EntryBody::UserMessage(message) = &prompt.body else {
        return None;
    };
    let cursor_id = prompt_cursor(&message.message_id.to_string(), false, &[]).cursor_id;
    Some(CursorUpdate::new(cursor_id).capabilities(None::<CursorCapabilities>))
}

/// `cursor` as the update that announces it.
pub(crate) fn pushed(session_id: &SessionId, cursor: CursorUpdate) -> Event {
    Event::CursorUpdate(CursorUpdateNotification {
        session_id: session_id.clone(),
        cursor,
    })
}
