//! Closing, archiving and reopening a session, and telling its adapter.

use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use crate::lifecycle::{CloseReason, Lifecycle};
use uniji_protocol::{
    RpcError,
    session::{
        ArchiveSessionRequest, ArchiveSessionResponse, CloseSessionRequest, CloseSessionResponse,
        SessionId, SessionMark, UnarchiveSessionRequest, UnarchiveSessionResponse,
    },
};

use super::dispatch::encode_result;
use super::prompt::{Revive, archived};
use crate::session_file::Transcript;
use crate::session_view::publish_session_changed;
use crate::state::{DaemonCommand, SharedState, TurnControl};

/// How long a close waits on the agent to end a cancelled turn.
const TURN_STOP: Duration = Duration::from_secs(5);

/// Releases the ACP session bound behind one Uniji session.
///
/// **Close, not delete.** The session row stays, with its id, its label and its
/// transcript; the next prompt binds a fresh ACP session through
/// [`bind_session`](super::bind::bind_session), exactly as it does for a session
/// restored from disk. This is the same end state
/// [`crate::adapter::fail_adapter_sessions`] reaches, and reaching it
/// deliberately is the whole verb — until now the only ways there were a crash
/// and a daemon restart.
///
/// **`errored` is not set.** That flag says the adapter went away under the
/// session, which is a different fact from a client being finished with it, and
/// a client renders the two differently.
///
/// **A running turn is stopped first.** Dropping the sender alone would not
/// reach the agent: the task driving the session is parked inside the turn and
/// only notices a closed channel once that turn ends, so a close on a busy
/// session would leave the agent working for a session nobody is watching —
/// the opposite of freeing it. The cancel is best-effort: an agent already
/// unreachable, or that does not stop within [`TURN_STOP`], is one more reason
/// to release, not a reason to refuse.
///
/// **Already unbound is a no-op, not a refusal** — the one place this parts
/// company with `cancel`. Cancelling names an action that either happened or
/// did not, so "nothing to stop" is worth reporting; closing names a state the
/// caller wants the session in, and it is in that state either way. A client
/// closing a session another client already closed has nothing to correct.
///
/// **What the binding lock does not cover.** A `prompt` that already cloned the
/// sender before this ran still holds a live one, so its text queues and the
/// driver runs that turn before its `recv` reports the channel closed. The
/// session list is correct throughout — the session reads unbound from the
/// moment this returns — and the extra turn is bounded at the one already in
/// flight, but a client racing its own close against its own prompt can see a
/// turn end on a session it just closed. Closing that window means the event
/// stream carrying a binding generation, which is a wider change than this
/// verb.
pub(crate) async fn close(
    params: CloseSessionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    release(&params.session_id.to_string(), state, Release::Close).await;
    encode_result(&CloseSessionResponse::new())
}

/// ACP's archive frees the session as `session/close` would, so the adapter is
/// sent one or the other, never both.
pub(crate) async fn archive(
    params: ArchiveSessionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.to_string();
    crate::subagent_sessions::refuse(state, &session_id, "archive")?;
    let (adapter, generation, acp_session_id) = adapter_session(&session_id, state).await?;
    if !release(&session_id, state, Release::Archive).await {
        return Err(RpcError::unknown_session(&session_id));
    }
    if let Some(acp_session_id) = acp_session_id {
        send_if_running(
            state,
            &adapter,
            generation,
            DaemonCommand::ArchiveAcpSession { acp_session_id },
        )
        .await;
    }
    encode_result(&ArchiveSessionResponse::new())
}

pub(crate) async fn unarchive(
    params: UnarchiveSessionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.to_string();
    let (adapter, generation, acp_session_id) = adapter_session(&session_id, state).await?;
    reopen(&session_id, "unarchive", state).await?;
    if let Some(acp_session_id) = acp_session_id {
        send_if_running(
            state,
            &adapter,
            generation,
            DaemonCommand::UnarchiveAcpSession { acp_session_id },
        )
        .await;
    }
    encode_result(&UnarchiveSessionResponse::new())
}

async fn adapter_session(
    session_id: &str,
    state: &Arc<SharedState>,
) -> Result<(String, u64, Option<String>), RpcError> {
    let sessions = state.sessions.lock().await;
    let entry = sessions
        .get(session_id)
        .ok_or_else(|| RpcError::unknown_session(session_id))?;
    Ok((
        entry.adapter.clone(),
        entry.generation,
        entry.acp_session_id.clone(),
    ))
}

/// What a release does beyond freeing the agent.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Release {
    /// ACP's close: the adapter is sent `session/close`, and the session stays listed.
    Close,
    /// ACP's archive: the caller tells the adapter, and the session is filed away.
    Archive,
}

impl Release {
    const fn cutting_a_turn(self) -> &'static str {
        match self {
            Self::Close => "was closed before its turn ended",
            Self::Archive => "was archived before its turn ended",
        }
    }
}

/// Ends the running turn before its session is released, so that the turn's `idle` comes ahead of
/// the `asleep` row, whether or not the agent answers its cancel.
// docs/protocol/session-setup.md § Closing a session
async fn end_turn(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    transcript: &Arc<Transcript>,
    turn: &TurnControl,
) {
    let stopping = async {
        super::cancel::stop_turn(state, session_id, || turn.cancel_all()).await?;
        turn.stopped().await
    };
    match tokio::time::timeout(TURN_STOP, stopping).await {
        Ok(Ok(())) => return,
        Ok(Err(error)) => {
            tracing::warn!(%session_id, %error, "could not stop the running turn; releasing anyway");
        }
        Err(_) => tracing::warn!(%session_id, "the running turn did not stop; releasing anyway"),
    }
    crate::turn_end::cut(state, session_id, transcript, turn).await;
}

/// Closes or archives one session, as `kind` says; false when no such session is there.
pub(super) async fn release(
    session_id: &SessionId,
    state: &Arc<SharedState>,
    kind: Release,
) -> bool {
    let params = CloseSessionRequest::new(session_id.clone());
    // Read out and release: the cancel notification travels the turn's own
    // path, which nothing may find the session-list lock held on.
    let (binding, turn, transcript) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return false;
        };
        (
            entry.binding.clone(),
            entry.turn.clone(),
            Arc::clone(&entry.transcript),
        )
    };

    // Held across the release, in `bind_session`'s order (this lock, then the session list),
    // so a concurrent bind cannot publish a sender after this close observed `None`.
    let _binding = binding.lock().await;
    crate::archive_tool::disarm(state, session_id).await;
    crate::finish_notice::released(state, session_id, kind.cutting_a_turn()).await;

    if let Some(turn) = turn.filter(TurnControl::is_running) {
        end_turn(state, session_id, &transcript, &turn).await;
    }

    let released = {
        let mut sessions = state.sessions.lock().await;
        // Re-read rather than reuse: the session-list lock was released for the
        // cancel above, and the session could have gone away over it.
        let Some(entry) = sessions.get_mut(session_id) else {
            return false;
        };
        // Dropping the sender is what ends the task driving the turns, which
        // drops the ACP session with it.
        let released = entry.release_binding();
        let acp_session_id = entry.acp_session_id.clone().filter(|_| released);
        (
            released,
            entry.adapter.clone(),
            entry.generation,
            acp_session_id,
        )
    };
    let (released, adapter, generation, acp_session_id) = released;
    crate::needs_user_tool::clear(state, session_id).await;
    state.extensions.closed(session_id).await;

    if let Some(acp_session_id) = acp_session_id.filter(|_| kind == Release::Close) {
        send_if_running(
            state,
            &adapter,
            generation,
            DaemonCommand::CloseAcpSession { acp_session_id },
        )
        .await;
    }
    if released {
        // The agent never answers a permission once unbound, so the cards are swept as on a cancel.
        state.resolve_pending_asks(session_id);
    }

    let (closed_now, due, abandoned_calls, transcript) = {
        let mut sessions = state.sessions.lock().await;
        let at = crate::side_chat_tie::filed_at(&sessions, session_id);
        let Some(entry) = sessions.get_mut(session_id) else {
            return false;
        };
        let closed_now = kind == Release::Archive && entry.archived_at.is_none();
        let abandoned_calls = if released || closed_now {
            entry.async_tasks.abandon()
        } else {
            None
        };
        if closed_now {
            entry.archived_at = Some(at);
            entry.archive_terms.forget_check();
            // A close is not an adapter exit, so a lost session closes `asleep`
            // (`docs/protocol/session-setup.md` § Closing a session).
            entry.errored = false;
            // Replay unmarks and reads on the `closed` record, so no `marked` or `unread` one is
            // written.
            entry.mark = SessionMark::Unmarked;
            entry.unread_since = None;
            crate::session_file::record_closed(state, session_id, Some(at)).await;
        }
        let transcript = Arc::clone(&entry.transcript);
        let due = closed_now
            .then(|| crate::hooks::Archiving::of(state, &sessions, session_id))
            .flatten()
            .and_then(|archiving| state.hooks.await_removal(archiving));
        (closed_now, due.map(Box::new), abandoned_calls, transcript)
    };
    crate::air_tasks::settle_abandoned(state, session_id, &transcript, abandoned_calls).await;

    if released {
        state.emit_lifecycle(Lifecycle::SessionClosed {
            session_id: params.session_id.clone().to_string(),
            reason: CloseReason::ClientRequested,
        });
    }
    if closed_now {
        crate::air_suggestions::clear(state, session_id).await;
    }
    if released || closed_now {
        publish_session_changed(state, session_id).await;
        tracing::info!(session_id = %params.session_id, "closed the session at a client's request");
    }
    if let Some(due) = due {
        crate::hooks::raise_archived(state, *due);
    }
    let state = Arc::clone(state);
    tokio::spawn(async move { crate::worktree_removal::sweep(&state).await });
    true
}

/// To the connection that holds the session's ACP session, else to whichever
/// of the adapter's runs: an asleep session's own connection may be gone.
pub(crate) async fn send_if_running(
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    command: DaemonCommand,
) {
    let own = crate::adapter::sender_for(state, adapter, generation).await;
    let reachable = match own {
        Some(cmd_tx) => Some(cmd_tx),
        None => crate::adapter::running_sender(state, adapter).await,
    };
    if let Some(cmd_tx) = reachable {
        let _ = cmd_tx.send(command);
    }
}

/// Clears a session's `archivedAt`, persisting and publishing the change. A
/// session that is not archived is left alone.
pub(super) async fn reopen(
    session_id: &str,
    request: &'static str,
    state: &Arc<SharedState>,
) -> Result<(), RpcError> {
    reopen_unless(session_id, Revive::Yes, request, state).await
}

pub(super) async fn reopen_unless(
    session_id: &str,
    revive: Revive,
    request: &'static str,
    state: &Arc<SharedState>,
) -> Result<(), RpcError> {
    let no_removal = crate::worktree_removal::hold_off_removal().await;
    let (reopened, worktree, side_chats) = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return Err(RpcError::unknown_session(session_id));
        };
        if revive.refuses(entry.archived_at) {
            return Err(archived(session_id));
        }
        let filed_at = entry.archived_at.take();
        let reopened = filed_at.is_some();
        if reopened {
            crate::session_file::record_closed(state, session_id, None).await;
        }
        let cwd = entry.cwd.clone();
        let worktree = cwd.and_then(|cwd| crate::worktree::holding(&sessions, &cwd));
        let side_chats = filed_at
            .map(|at| crate::side_chat_tie::filed_with(&sessions, session_id, at))
            .unwrap_or_default();
        (reopened, worktree, side_chats)
    };
    if reopened {
        if let Some((owner, worktree)) = &worktree
            && crate::worktree::hold(worktree, owner).await == crate::worktree::Hold::Released
        {
            crate::worktree::mark_released(state, owner).await;
        }
        publish_session_changed(state, &session_id.to_string()).await;
        tracing::info!(session_id, request, "reopened an archived session");
    }
    drop(no_removal);
    // Spawned, so a client that disconnects does not leave some of them archived.
    let returning = side_chats
        .into_iter()
        .map(|side_chat| tokio::spawn(reopen_side_chat(side_chat, state.clone())));
    futures::future::join_all(returning).await;
    Ok(())
}

/// Boxed because restoring the side chat reopens it in turn.
fn reopen_side_chat(
    session_id: SessionId,
    state: Arc<SharedState>,
) -> futures::future::BoxFuture<'static, ()> {
    Box::pin(async move {
        let params = UnarchiveSessionRequest::new(session_id.clone());
        if let Err(error) = unarchive(params, &state).await {
            tracing::warn!(%session_id, ?error, "a side chat stays archived as its parent returns");
        }
    })
}
