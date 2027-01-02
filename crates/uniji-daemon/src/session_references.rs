//! `_sh.uniji/session/references`: what a session's transcript names or holds, and what the
//! linked extensions add. The protocol's *Session references* page states the rules.

use std::sync::Arc;

use serde_json::Value;
use uniji_protocol::RpcError;
use uniji_protocol::entry::{EntryBody, EntryId, TranscriptEntry};
use uniji_protocol::session::{
    Reference, ReferenceKind, SessionId, SessionReferencesRequest, SessionState,
};
use uniji_server::references::{self, Listed, is_read};

use crate::session_file::Transcript;
use crate::session_view::status_of;
use crate::state::SharedState;

/// How many entries are copied before the transcript is let go for whoever waits on it.
const COPIED_AT_ONCE: usize = 2_000;

/// # Errors
///
/// When the session is unknown.
pub(crate) async fn answer(
    params: SessionReferencesRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let listed = list(&params.session_id, state).await?;
    crate::ipc::encode_result(&references::answer(&params, listed)?)
}

/// The session list's lock is held to find the transcript and to read titles, never while an
/// extension answers or a transcript is read back, copied or scanned.
async fn list(session_id: &SessionId, state: &Arc<SharedState>) -> Result<Listed, RpcError> {
    let (transcript, running) = find(session_id, state).await?;
    let contributed = state.extensions.references(session_id).await;
    let Copied { messages, growing } = copy(&transcript).await?;
    let growing = growing.filter(|_| running);
    let read = move || references::list(&messages, growing, contributed);
    let mut listed = tokio::task::spawn_blocking(read)
        .await
        .map_err(|error| RpcError::internal_error(format!("reading the references: {error}")))?;
    title(&mut listed.references, state).await;
    Ok(listed)
}

async fn find(
    session_id: &SessionId,
    state: &Arc<SharedState>,
) -> Result<(Arc<Transcript>, bool), RpcError> {
    let sessions = state.sessions.lock().await;
    let (transcript, status) = if let Some(entry) = sessions.get(session_id) {
        let status = status_of(state, session_id, entry);
        (Arc::clone(&entry.transcript), Some(status))
    } else {
        let child = state
            .subagents
            .get(session_id)
            .ok_or_else(|| RpcError::unknown_session(session_id))?;
        let status = crate::subagent_sessions::state_of(state, &sessions, session_id);
        (Arc::clone(child.transcript()), status)
    };
    let running = matches!(
        status,
        Some(SessionState::Running | SessionState::RequiresAction)
    );
    Ok((transcript, running))
}

struct Copied {
    messages: Vec<TranscriptEntry>,
    /// The transcript's last entry, when it is an agent's message.
    growing: Option<EntryId>,
}

async fn copy(transcript: &Transcript) -> Result<Copied, RpcError> {
    let mut messages = Vec::new();
    let mut read_through: Option<EntryId> = None;
    let mut cuts = None;
    loop {
        let entries = transcript
            .try_lock_read()
            .await
            .ok_or_else(|| RpcError::internal_error("the transcript could not be read"))?;
        if cuts.replace(entries.cuts()) != Some(entries.cuts()) {
            messages.clear();
            read_through = None;
        }
        let from = entries.partition_point(|entry| Some(entry.id) <= read_through);
        let rest = &entries[from..];
        let piece = &rest[..rest.len().min(COPIED_AT_ONCE)];
        messages.extend(piece.iter().filter(|entry| is_read(&entry.body)).cloned());
        read_through = piece.last().map(|entry| entry.id).or(read_through);
        if piece.len() == rest.len() {
            let growing = entries
                .last()
                .filter(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))
                .map(|entry| entry.id);
            return Ok(Copied { messages, growing });
        }
        drop(entries);
        tokio::task::yield_now().await;
    }
}

/// A session that is gone keeps its id for a label.
async fn title(references: &mut [Reference], state: &SharedState) {
    let is_session = |reference: &Reference| reference.kind == ReferenceKind::Session;
    if !references.iter().any(is_session) {
        return;
    }
    let sessions = state.sessions.lock().await;
    for reference in references.iter_mut().filter(|held| is_session(held)) {
        let entry = reference
            .session_id
            .as_ref()
            .and_then(|id| sessions.get(id));
        if let Some(entry) = entry.filter(|entry| !entry.label.is_empty()) {
            reference.label.clone_from(&entry.label);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::agent_text;

    fn said(id: EntryId, text: &str) -> TranscriptEntry {
        TranscriptEntry {
            id,
            turn: 0,
            recorded_at: id,
            updated_at: 0,
            body: agent_text(text)(id),
        }
    }

    #[tokio::test]
    async fn a_transcript_that_cannot_be_read_is_an_error_and_not_an_empty_list() {
        let gone = tempfile::tempdir().expect("temp dir").path().join("gone");
        assert!(copy(&Transcript::on_disk(gone, None)).await.is_err());
        assert!(copy(&Transcript::default()).await.is_ok());
    }

    #[tokio::test]
    async fn a_rewind_between_two_pieces_starts_the_copy_again() {
        let long = (1..=5_000).map(|id| said(id, "before")).collect();
        let transcript = Arc::new(Transcript::held(long));
        let held = transcript.lock().await;
        let copied = {
            let transcript = Arc::clone(&transcript);
            tokio::spawn(async move { copy(&transcript).await })
        };
        tokio::task::yield_now().await;
        let cut = {
            let transcript = Arc::clone(&transcript);
            tokio::spawn(async move {
                let mut entries = transcript.lock().await;
                entries.truncate(1_000);
                entries.push(said(1_001, "after"));
            })
        };
        tokio::task::yield_now().await;
        drop(held);

        cut.await.expect("cut");
        let messages = copied.await.expect("copied").expect("read").messages;
        assert_eq!(messages.len(), 1_001);
        assert_eq!(messages.last(), Some(&said(1_001, "after")));
    }
}
