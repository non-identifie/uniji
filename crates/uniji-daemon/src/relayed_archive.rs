//! An agent on a relayed server archiving its own session: the call arms the session here, and
//! the turn's end, read off the watch link, sends the archive to its server.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use serde_json::Value;
use uniji_client::merge::BackendId;
use uniji_protocol::RpcError;
use uniji_protocol::daemon::{ArchiveSelfOutcome, ArchiveSelfRequest, ArchiveSelfResponse};
use uniji_protocol::entry::{EntryBody, TranscriptEntry, TurnIndex};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{ArchiveSessionRequest, SessionId};

use crate::ipc::encode_result;
use crate::session_home;
use crate::state::SharedState;

const END_TURN: &str = "end_turn";

/// How long a transcript that lags the turn on its row waits to be read again.
const REREAD: Duration = Duration::from_millis(250);

/// The relayed sessions to archive at their turn's end, lost when the daemon restarts.
#[derive(Debug, Default)]
pub(crate) struct RelayedArms(Mutex<Arms>);

#[derive(Debug, Default)]
struct Arms {
    last: u64,
    standing: HashMap<SessionId, u64>,
}

impl RelayedArms {
    fn held(&self) -> MutexGuard<'_, Arms> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Replaces any arm `session` stands under, and answers the new one for [`Self::take`].
    fn arm(&self, session: &SessionId) -> u64 {
        let mut held = self.held();
        held.last += 1;
        let arm = held.last;
        held.standing.insert(session.clone(), arm);
        arm
    }

    /// Ends `arm`, answering whether `session` still stood under it.
    fn take(&self, session: &SessionId, arm: u64) -> bool {
        let mut held = self.held();
        let stands = held.standing.get(session) == Some(&arm);
        if stands {
            held.standing.remove(session);
        }
        stands
    }

    pub(crate) fn disarm(&self, session: &str) {
        if self.held().standing.remove(session).is_some() {
            tracing::info!(session, "a prompt keeps an armed relayed session");
        }
    }
}

/// Arms `session`, on the relayed server `backend`, or refuses what its server would refuse
/// once the turn is over and nobody reads the answer.
///
/// # Errors
///
/// When the call names another session, the server does not archive this one, no turn of its is
/// listed in time, or its server does not open it.
pub(crate) async fn arm(
    params: ArchiveSelfRequest,
    session: SessionId,
    backend: BackendId,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    if params.session_id.is_some_and(|other| other != session) {
        return Err(RpcError::invalid_request(
            "a session on a relayed server archives only itself: call archive_session with no id",
        ));
    }
    let row = session_home::row_on(state, &backend, &session)
        .ok_or_else(crate::archive_tool::session_gone)?;
    if uniji_server::bot::of(&row).is_some() {
        return Err(uniji_server::bot::session_is_bot("archived"));
    }
    if !session_home::offers_archive(state, &backend, &session) {
        return Err(RpcError::invalid_request(format!(
            "the relayed server {backend} does not archive this session"
        )));
    }
    let no_turn = || {
        RpcError::invalid_request(format!(
            "{backend} lists no running turn on this session, whose end would archive it"
        ))
    };
    if !session_home::has_turn_soon(state, &backend, &session).await {
        return Err(no_turn());
    }
    let turn = tokio::time::timeout(
        session_home::WITHIN,
        running_turn(state, &backend, &session),
    )
    .await
    .map_err(|_| no_turn())??;
    let arm = state.relays.arms().arm(&session);
    tracing::info!(session, server = %backend, "archive called on a relayed session");
    tokio::spawn(settle(Arc::clone(state), backend, session, turn, arm));
    encode_result(&ArchiveSelfResponse {
        outcome: ArchiveSelfOutcome::Armed,
        prompt: None,
    })
}

async fn settle(
    state: Arc<SharedState>,
    backend: BackendId,
    session: SessionId,
    turn: TurnIndex,
    arm: u64,
) {
    let ends = tokio::select! {
        ends = ended_normally(&state, &backend, &session, turn) => ends,
        () = state.shutdown.wait() => return,
    };
    if !state.relays.arms().take(&session, arm) || !ends {
        return;
    }
    let archive = ClientRequest::Archive(ArchiveSessionRequest::new(session.clone()));
    if let Err(error) = session_home::request(&state, &backend, archive).await {
        tracing::warn!(session, server = %backend, ?error, "the armed archive did not land");
    }
}

/// Waits for the session's turns to end. The row carries no stop reason and can miss the end
/// between two turns, so the transcript's last entry says how the last one ended and which it was.
async fn ended_normally(
    state: &SharedState,
    backend: &BackendId,
    session: &SessionId,
    turn: TurnIndex,
) -> bool {
    if !session_home::turn_over(state, backend, session).await {
        return false;
    }
    match session_home::opened(state, backend, session).await {
        Ok(opened) => opened
            .transcript
            .last()
            .is_some_and(|last| last.turn == turn && is_normal_end(last)),
        Err(error) => {
            tracing::warn!(session, server = %backend, ?error, "how the turn ended is unread");
            false
        }
    }
}

/// The running turn's index, once the transcript holds an entry of it. No index is worked out
/// from the turn before: a server may number turns by date.
pub(crate) async fn running_turn(
    state: &SharedState,
    backend: &BackendId,
    session: &SessionId,
) -> Result<TurnIndex, RpcError> {
    loop {
        let opened = session_home::opened(state, backend, session).await?;
        if let Some(turn) = opened.transcript.last().and_then(open_turn) {
            return Ok(turn);
        }
        tokio::time::sleep(REREAD).await;
    }
}

fn open_turn(last: &TranscriptEntry) -> Option<TurnIndex> {
    (!matches!(last.body, EntryBody::TurnEnd(_))).then_some(last.turn)
}

fn is_normal_end(entry: &TranscriptEntry) -> bool {
    matches!(&entry.body, EntryBody::TurnEnd(end) if end.stop_reason == END_TURN)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(turn: TurnIndex, body: &serde_json::Value) -> TranscriptEntry {
        let entry = serde_json::json!({"id": 1, "turn": turn, "at": 1, "body": body});
        serde_json::from_value(entry).expect("an entry")
    }

    #[test]
    fn a_turn_with_no_entry_yet_has_no_index() {
        let end =
            serde_json::json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "end_turn"});
        let said = serde_json::json!({"sessionUpdate": "user_message", "messageId": "m",
            "content": [{"type": "text", "text": "go"}]});

        assert_eq!(open_turn(&entry(4, &end)), None);
        assert_eq!(
            open_turn(&entry(1_766_000_000_000, &said)),
            Some(1_766_000_000_000)
        );
    }

    #[test]
    fn an_arm_replaced_or_dropped_settles_nothing() {
        let arms = RelayedArms::default();
        let session = SessionId::from("s");
        let first = arms.arm(&session);
        let second = arms.arm(&session);

        assert!(!arms.take(&session, first));
        assert!(arms.take(&session, second));
        assert!(!arms.take(&session, second));

        let third = arms.arm(&session);
        arms.disarm(&session);
        assert!(!arms.take(&session, third));
    }
}
