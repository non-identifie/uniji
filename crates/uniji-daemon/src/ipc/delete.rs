//! `session/delete`: the session, its file and the agent's own copy.

use std::sync::Arc;

use serde_json::Value;
use uniji_protocol::RpcError;
use uniji_protocol::event::Event;
use uniji_protocol::session::{
    DeleteSessionRequest, DeleteSessionResponse, SessionDeletedNotification, SessionId,
};

use super::close::{Release, release, send_if_running};
use super::dispatch::encode_result;
use crate::state::{DaemonCommand, SharedState, TurnControl};
use crate::worktree_removal::an_open_session_runs_in;

pub(crate) async fn delete(
    params: DeleteSessionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.to_string();
    delete_side_chats(&session_id, state).await?;
    let binding = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .map(|entry| entry.binding.clone());
    let Some(binding) = binding else {
        return encode_result(&DeleteSessionResponse::new());
    };
    release(&session_id, state, Release::Close).await;
    // Held through the removal, so a resume racing this delete either finds no
    // row or left a binding released below; `bind_session` takes it first too.
    let _binding = binding.lock().await;
    // Before the row goes: a file left behind would restore the session on the next start.
    if let Err(err) = crate::session_file::remove_session_file(state, &session_id).await {
        tracing::warn!(%session_id, %err, "refusing a delete whose session file stays");
        return Err(RpcError::internal_error(format!(
            "the session's file could not be removed, so it was not deleted: {err}"
        )));
    }
    let removed = {
        let mut sessions = state.sessions.lock().await;
        let removed = sessions.remove(&session_id);
        state.hooks.forget_start(&session_id);
        // Published under the lock, for `publish_session_changed`'s reason: a
        // `session/list` snapshot and its `seq` must agree on this row.
        if removed.is_some() {
            state.push.forget(params.session_id.clone().to_string());
            state.publish(Event::SessionDeleted(SessionDeletedNotification {
                session_id: params.session_id.clone().to_string(),
            }));
        }
        removed
    };
    let Some(mut entry) = removed else {
        return encode_result(&DeleteSessionResponse::new());
    };
    if entry.prompt_tx.take().is_some() {
        if let Some(turn) = entry.turn.take().filter(TurnControl::is_running) {
            let _ = turn.cancel();
        }
        state.resolve_pending_asks(&session_id);
        if let Some(acp_session_id) = entry.acp_session_id.clone() {
            send_if_running(
                state,
                &entry.adapter,
                entry.generation,
                DaemonCommand::CloseAcpSession { acp_session_id },
            )
            .await;
        }
    }
    state.extensions.deleted(&session_id).await;
    if let Some(worktree) = &entry.worktree {
        crate::checkpoint::forget(&worktree.main_checkout, &session_id).await;
        let in_use = an_open_session_runs_in(&*state.sessions.lock().await, &worktree.path);
        if !in_use {
            crate::worktree::unlock(worktree, &session_id).await;
        }
    }
    if let Some(acp_session_id) = entry.acp_session_id {
        // Started if it is down, so the agent's own copy goes too.
        match crate::adapter::adapter_sender(state, Some(&entry.adapter)).await {
            Ok(cmd_tx) => ask_agent_to_delete(&cmd_tx, acp_session_id, &session_id),
            Err(error) => tracing::warn!(
                session_id = %params.session_id,
                %error,
                "the agent keeps its copy: its adapter could not be started"
            ),
        }
    }
    tracing::info!(session_id = %params.session_id, "deleted the session at a client's request");
    encode_result(&DeleteSessionResponse::new())
}

/// Before the parent, so that a side chat that cannot be deleted refuses the whole delete, and
/// the parent finds nothing running in its worktree.
async fn delete_side_chats(parent: &str, state: &Arc<SharedState>) -> Result<(), RpcError> {
    // Read again for each, since a person can detach one while another is deleted.
    while let Some(side_chat) = a_side_chat_of(parent, state).await {
        Box::pin(delete(DeleteSessionRequest::new(side_chat), state)).await?;
    }
    Ok(())
}

async fn a_side_chat_of(parent: &str, state: &SharedState) -> Option<SessionId> {
    let sessions = state.sessions.lock().await;
    let mut tied = crate::side_chat_tie::tied_to(&sessions, parent);
    tied.next().map(|(id, _)| id.clone())
}

fn ask_agent_to_delete(
    cmd_tx: &tokio::sync::mpsc::UnboundedSender<DaemonCommand>,
    acp_session_id: String,
    session_id: &str,
) {
    if cmd_tx
        .send(DaemonCommand::DeleteAcpSession { acp_session_id })
        .is_err()
    {
        tracing::warn!(%session_id, "the agent keeps its copy: its adapter's connection closed");
    }
}

#[cfg(test)]
mod tests {
    use crate::log_capture::Captured;

    #[test]
    fn a_delete_its_adapter_cannot_take_is_logged() {
        let (log, _guard) = Captured::start();
        let (cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
        drop(cmd_rx);

        super::ask_agent_to_delete(&cmd_tx, "acp-1".to_owned(), "stub:1:acp-1");

        assert!(
            log.text().contains("its adapter's connection closed"),
            "{}",
            log.text()
        );
    }
}
