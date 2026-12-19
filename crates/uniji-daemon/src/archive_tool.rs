//! An agent archiving its own session: the tool's call arms the session, and
//! the turn's end fires it. Arming is described in the daemon-hooks design page.

use std::sync::Arc;

use agent_client_protocol::v1::schema::StopReason;
use serde_json::Value;
use uniji_protocol::{
    RpcError,
    session::{ArchiveSessionRequest, SessionId},
};

use crate::ipc::{archive, encode_result};
use crate::session_file::record_archive_armed;
use crate::state::SharedState;
use uniji_protocol::daemon::{ArchiveSelfOutcome, ArchiveSelfRequest, ArchiveSelfResponse};

pub(crate) fn session_gone() -> RpcError {
    RpcError::invalid_params("this session is gone")
}

pub(crate) fn token_session(state: &SharedState, token: &str) -> Result<SessionId, RpcError> {
    state
        .extensions
        .session_tokens()
        .session(token)
        .ok_or_else(session_gone)
}

/// Arms a session whose turn is running, since the caller is that turn and
/// archiving now would cancel it. With no turn running it archives at once.
pub(crate) async fn arm(
    params: ArchiveSelfRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = state
        .extensions
        .session_tokens()
        .session(&params.token)
        .ok_or_else(session_gone)?;
    if let Some(other) = params.session_id.filter(|other| *other != session_id) {
        tracing::info!(%session_id, %other, "archive of another session called");
        archive(ArchiveSessionRequest::new(other), state).await?;
        return encode_result(&ArchiveSelfResponse {
            outcome: ArchiveSelfOutcome::Archived,
        });
    }
    tracing::info!(%session_id, "archive called");
    let (admission, turn) = {
        let sessions = state.sessions.lock().await;
        let entry = sessions.get(&session_id).ok_or_else(session_gone)?;
        (entry.admission.clone(), entry.turn.clone())
    };
    // Shut so a prompt either raises the count first or waits for the archive.
    let _admission = admission.write().await;
    // Checked under the lock a turn's end lowers the count under, so the end sees this arm.
    let armed = {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(&session_id).ok_or_else(session_gone)?;
        let running = turn.is_some_and(|turn| turn.is_running());
        if running {
            entry.archive_armed = true;
            record_archive_armed(state, &session_id, true).await;
        }
        running
    };
    let outcome = if armed {
        ArchiveSelfOutcome::Armed
    } else {
        archive(ArchiveSessionRequest::new(session_id), state).await?;
        ArchiveSelfOutcome::Archived
    };
    encode_result(&ArchiveSelfResponse { outcome })
}

/// Answers whether it held the session armed.
pub(crate) async fn disarm(state: &SharedState, session_id: &str) -> bool {
    let mut sessions = state.sessions.lock().await;
    let held = sessions
        .get_mut(session_id)
        .is_some_and(|entry| std::mem::take(&mut entry.archive_armed));
    if held {
        record_archive_armed(state, session_id, false).await;
    }
    held
}

#[must_use]
pub(crate) fn ends_normally(stop_reason: StopReason) -> bool {
    stop_reason == StopReason::EndTurn
}

/// Spawned because the caller is the task driving the turns, which the archive
/// ends and must not wait on.
pub(crate) fn fire(state: &Arc<SharedState>, session_id: &SessionId) {
    let state = state.clone();
    let session_id = session_id.clone();
    tokio::spawn(async move {
        archive_unless_prompted(&state, &session_id).await;
    });
}

/// Admission is shut from the check through the archive, so a prompt either
/// raises the count first and keeps the session, or waits for the archive.
async fn archive_unless_prompted(state: &Arc<SharedState>, session_id: &SessionId) {
    let (admission, turn) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return;
        };
        (entry.admission.clone(), entry.turn.clone())
    };
    let _admission = admission.write().await;
    if turn.is_some_and(|turn| turn.is_running()) {
        tracing::info!(%session_id, "a prompt arrived as the turn ended; keeping the session");
        return;
    }
    let params = ArchiveSessionRequest::new(session_id.clone());
    if let Err(error) = archive(params, state).await {
        tracing::warn!(%session_id, ?error, "the armed archive did not land");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use uniji_protocol::{
        prompt::{PromptRequest, PromptRequestExt},
        request::ClientRequest,
        session::{NewSessionRequest, NewSessionResponse},
    };

    use super::*;
    use crate::ipc::handle_request;
    use crate::proxy::TraceLog;
    use crate::testing::{Gate, harness, stub_runner};

    #[tokio::test]
    async fn a_prompt_admitted_after_the_turn_settled_keeps_the_session() {
        let gate = Gate::closed();
        let (state, _events) = harness(vec![(
            "claude".to_string(),
            stub_runner(
                "acp",
                Some(gate.clone()),
                TraceLog::new(),
                Arc::new(AtomicUsize::new(0)),
            ),
        )]);
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &state,
        )
        .await
        .expect("starts");
        let session_id = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                session_id.clone(),
                "just in time".to_string(),
            )),
            &state,
        )
        .await
        .expect("accepted");

        archive_unless_prompted(&state, &session_id).await;

        let archived_at = state.sessions.lock().await[&session_id].archived_at;
        assert_eq!(archived_at, None);
        gate.open();
    }

    #[test]
    fn only_end_turn_is_a_normal_end() {
        assert!(ends_normally(StopReason::EndTurn));
        for short in [
            StopReason::MaxTokens,
            StopReason::MaxTurnRequests,
            StopReason::Refusal,
            StopReason::Cancelled,
        ] {
            assert!(!ends_normally(short), "{short:?}");
        }
    }
}
