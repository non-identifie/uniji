//! Accepting a prompt and handing it to the session's turn.

use std::sync::Arc;

use serde_json::Value;
use tokio::sync::oneshot;

use uniji_protocol::entry::v2;
use uniji_protocol::prompt::ContentBlock;
use uniji_protocol::{
    RpcError,
    prompt::{
        IdempotencyKey, PromptDelivery, PromptRequest, PromptRequestExt as _, PromptResponse,
        check_prompt,
    },
    session::SessionId,
};

use super::bind::bind_session;
use super::close::reopen_unless;
use super::dispatch::encode_result;
use crate::session_view::publish_session_changed;
use crate::state::{HandedPrompt, QueuedReply, SharedState, TurnControl, Withdrawal};
use crate::unanswered::{never_sent, no_agent_answered};

/// The sender a client names, with the title this daemon holds for it; a
/// client never vouches for a review or a title.
pub(super) async fn named_sender(
    session_id: Option<SessionId>,
    state: &SharedState,
) -> Result<Option<uniji_server::sender::Sender>, RpcError> {
    let Some(session_id) = session_id else {
        return Ok(None);
    };
    let title = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .map(|entry| entry.label.clone())
        .ok_or_else(|| {
            RpcError::invalid_params(format!(
                "the sender {session_id} is not in the session list"
            ))
        })?;
    Ok(Some(uniji_server::sender::Sender {
        session_id,
        title: Some(title),
    }))
}

async fn prompt_sender(
    params: &PromptRequest,
    state: &SharedState,
) -> Result<Option<uniji_server::sender::Sender>, RpcError> {
    named_sender(
        uniji_protocol::prompt::named_sender(params.meta.as_ref()),
        state,
    )
    .await
}

async fn note_a_person_wrote(state: &SharedState, session_id: &str) {
    if let Some(entry) = state.sessions.lock().await.get_mut(session_id) {
        entry.last_prompt_at = Some(crate::session_file::now_ms());
    }
}

/// What no agent's capabilities can excuse in a prompt.
pub(crate) async fn refuse_unservable(
    prompt: &[ContentBlock],
    uploader: &str,
    state: &SharedState,
) -> Result<(), RpcError> {
    check_prompt(
        prompt,
        &uniji_protocol::prompt::PromptCapabilities::new()
            .image(uniji_protocol::prompt::PromptImageCapabilities::new())
            .audio(uniji_protocol::prompt::PromptAudioCapabilities::new())
            .embedded_context(uniji_protocol::prompt::PromptEmbeddedContextCapabilities::new()),
    )?;
    crate::media::refuse_unheld(prompt, uploader, &state.sessions_dir).await
}

/// Where an accepted prompt stands: inserted already, or queued behind a turn
/// until the task driving the session hands it over.
pub struct Insertion {
    /// Resolves with the prompt's message id once the agent has it, or with why a steer failed;
    /// closes when the prompt is discarded first.
    pub answered: oneshot::Receiver<Result<v2::MessageId, RpcError>>,
    pub(crate) withdrawal: Option<Withdrawal>,
    /// A turn was running when the prompt was accepted.
    pub(crate) queued: bool,
}

impl std::fmt::Debug for Insertion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Insertion")
            .field("withdrawable", &self.withdrawal.is_some())
            .finish_non_exhaustive()
    }
}

/// Accepts a `session/prompt`, answering its held answer and how to withdraw it. A keyed
/// one is accepted once, whichever of its attempts asks first.
/// <https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#retrying-a-prompt>
/// A prompt `uniji_server::serve` hands over, answered once its turn takes it. A prompt
/// queued behind a running turn says so through `withdrawal`, and is withdrawn on request
/// until it is handed over. A retried key already recorded is answered with its message.
pub(crate) async fn served_prompt(
    params: PromptRequest,
    mut withdrawal: uniji_server::backend::Withdrawal,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    if let Some(key) = &params.idempotency_key
        && let Some(message_id) = recorded(&params.session_id.0, key, state).await
    {
        return encode_result(&PromptResponse::new(message_id));
    }
    let session_id = params.session_id.to_string();
    let sender = prompt_sender(&params, state).await?;
    let mut insertion = accept_prompt(params, sender, serde_json::Map::new(), state).await?;
    let queued = insertion.withdrawal.take().filter(|_| insertion.queued);
    if queued.is_some()
        && let Some(signal) = withdrawal.queued()
    {
        let _ = signal.send(());
    }
    let answering = answer(insertion);
    tokio::pin!(answering);
    tokio::select! {
        answered = &mut answering => return answered,
        () = withdrawal.requested() => {}
    }
    if queued.is_some_and(|queued| queued.withdraw()) {
        publish_session_changed(state, &session_id).await;
    }
    answering.await
}

async fn recorded(
    session_id: &str,
    key: &IdempotencyKey,
    state: &SharedState,
) -> Option<v2::MessageId> {
    let transcript = state
        .sessions
        .lock()
        .await
        .get(session_id)?
        .transcript
        .clone();
    transcript.lock().await.recorded(key)
}

async fn answer(insertion: Insertion) -> Result<Value, RpcError> {
    encode_result(&PromptResponse::new(inserted(insertion).await?))
}

async fn inserted(insertion: Insertion) -> Result<v2::MessageId, RpcError> {
    insertion.answered.await.unwrap_or_else(|_| {
        Err(RpcError::request_cancelled(
            "the prompt was withdrawn before it reached the agent",
        ))
    })
}

pub(crate) async fn accept_prompt(
    params: PromptRequest,
    sender: Option<uniji_server::sender::Sender>,
    extension_meta: serde_json::Map<String, serde_json::Value>,
    state: &Arc<SharedState>,
) -> Result<Insertion, RpcError> {
    let uploader = params.session_id.0.to_string();
    accept_uploaded_prompt(
        params,
        &uploader,
        sender,
        extension_meta,
        Revive::Yes,
        state,
    )
    .await
}

/// A fork's first prompt, whose uploads were made against `source`.
/// `docs/protocol/files.md` § Uploading a file
pub(crate) async fn prompt_fork(
    params: PromptRequest,
    source: &str,
    state: &Arc<SharedState>,
) -> Result<(), RpcError> {
    let sender = prompt_sender(&params, state).await?;
    let insertion = accept_uploaded_prompt(
        params,
        source,
        sender,
        serde_json::Map::new(),
        Revive::Yes,
        state,
    )
    .await?;
    inserted(insertion).await.map(drop)
}

pub(super) fn archived(session_id: &str) -> RpcError {
    RpcError::invalid_params(format!("session {session_id} is archived"))
}

/// Whether a prompt to an archived session unarchives it, or is refused.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Revive {
    Yes,
    No,
}

pub(super) async fn accept_uploaded_prompt(
    params: PromptRequest,
    uploader: &str,
    sender: Option<uniji_server::sender::Sender>,
    extension_meta: serde_json::Map<String, serde_json::Value>,
    revive: Revive,
    state: &Arc<SharedState>,
) -> Result<Insertion, RpcError> {
    crate::subagent_sessions::refuse(state, &params.session_id.0, "prompt")?;
    let delivery = params.delivery()?;
    let _in_flight = state.shutdown.admitting();
    if state.shutdown.is_draining() {
        return Err(RpcError::unreachable(
            "the daemon is restarting and takes no new turns; retry once it is back",
        ));
    }
    // What no agent's capabilities can excuse is refused before the implied resume.
    refuse_unservable(&params.prompt, uploader, state).await?;
    let hops = crate::message_hops::next_hops(state, sender.as_ref()).await?;
    reopen_unless(&params.session_id.0, revive, "prompt", state).await?;
    crate::drain::move_off_retiring_host(state, &params.session_id.0).await;
    let admission = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&*params.session_id.0) else {
            return Err(RpcError::unknown_session(&params.session_id.0));
        };
        entry.admission.clone()
    };
    let _admitting = admission.read().await;
    // The lock is released before binding: the bind records its result in the session list,
    // so holding it across that round trip would deadlock.
    let (transcript, prompt_tx) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&*params.session_id.0) else {
            return Err(RpcError::unknown_session(&params.session_id.0));
        };
        // An armed archive can land between `reopen_unless` and the admission lock.
        if revive == Revive::No && entry.archived_at.is_some() {
            return Err(archived(&params.session_id.0));
        }
        (entry.transcript.clone(), entry.live_prompt_tx())
    };

    // A session restored from disk has no ACP session until first prompted; binding it here
    // makes the restore transparent.
    let prompt_tx = match prompt_tx {
        Some(prompt_tx) => prompt_tx,
        None => bind_session(&params.session_id.0, &transcript, state).await?,
    };

    // Read after the bind: a session bound by this call had no turn control or declared
    // capabilities before it.
    let (turn, steer_handle, capabilities) = {
        let sessions = state.sessions.lock().await;
        let entry = sessions.get(&*params.session_id.0);
        (
            entry.and_then(|entry| entry.turn.clone()),
            entry.and_then(|entry| entry.steer_handle.clone()),
            entry
                .and_then(|entry| entry.prompt_capabilities.clone())
                .unwrap_or_default(),
        )
    };
    check_prompt(&params.prompt, &capabilities)?;
    // docs/protocol/steering.md § Delivery
    let steering = delivery == Some(PromptDelivery::Steer)
        && turn.as_ref().is_some_and(TurnControl::is_running);
    if steering && steer_handle.is_none() {
        return Err(RpcError::steering_unsupported(&params.session_id.0));
    }
    crate::archive_tool::disarm(state, &params.session_id.0).await;
    if steering {
        crate::needs_user_tool::clear(state, &params.session_id.to_string()).await;
    }
    if sender.is_none() {
        note_a_person_wrote(state, &params.session_id.0).await;
    }
    // A steer's agent can act on it before the steer is recorded, so the count rises now.
    if steering {
        crate::message_hops::raise(state, &params.session_id.0, hops).await;
    }
    let queued = turn.as_ref().is_some_and(TurnControl::is_running);

    // The turn task records the prompt as it takes it, then answers, so a prompt is never
    // recorded without its turn (`docs/protocol/prompt-turn.md` § Where the prompt is recorded).
    let (reply, answered) = QueuedReply::new();
    // Counted before the send: the session task can finish the turn once it is queued, and a
    // count raised afterwards could be lowered first, leaving a turn reported running forever.
    if let Some(turn) = &turn {
        turn.accepted_prompt(&reply);
    }
    let insertion = Insertion {
        answered,
        queued,
        withdrawal: turn.as_ref().map(|turn| reply.withdrawal(turn.clone())),
    };
    if turn.is_some() && !steering {
        // The row just moved to `Working`, which a client offering a stop control needs now.
        publish_session_changed(state, &params.session_id.to_string()).await;
    }
    let handed = HandedPrompt {
        prompt: params.prompt,
        key: params.idempotency_key,
        sender,
        hops,
        extension_meta,
        reply,
        steer: steer_handle.filter(|_| steering),
    };
    let sent = match &turn {
        Some(turn) if steering => turn.steer(handed),
        _ => prompt_tx.send(handed).is_ok(),
    };
    if !sent {
        if let Some(turn) = &turn {
            turn.finished();
        }
        // Every path that lowers a turn count publishes the row. No turn ran, so no turn ends.
        publish_session_changed(state, &params.session_id.to_string()).await;
        return Err(RpcError::unreachable("session task is no longer running"));
    }
    Ok(insertion)
}

// docs/protocol/steering.md § When a steer fails
pub(crate) fn steer_failure(error: &agent_client_protocol::Error) -> RpcError {
    let message = format!("steering the adapter: {error}");
    if let Some(relayed) = crate::agent_refusal::relayed(error) {
        relayed
    } else if never_sent(error) {
        RpcError::unreachable(message)
    } else if no_agent_answered(error) {
        RpcError::unanswered(message)
    } else {
        RpcError::agent_failed(message, Some(&error.message))
    }
}
