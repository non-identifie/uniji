//! Accepting a prompt and handing it to the session's turn.

use std::sync::Arc;

use serde_json::Value;
use tokio::sync::oneshot;

use uniji_config::HookEvent;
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
use uniji_server::sender::Sender;

use super::bind::bind_session;
use super::close::reopen_unless;
use super::dispatch::encode_result;
use crate::hooks::PromptPlace;
use crate::recording::Recording;
use crate::session_view::publish_session_changed;
use crate::state::{HandedPrompt, PromptTx, QueuedReply, SharedState, TurnControl, Withdrawal};
use crate::unanswered::{never_sent, no_agent_answered};

/// The sender a client names, with the title this daemon holds for it; a
/// client never vouches for a review or a title.
pub(super) async fn named_sender(
    session_id: Option<SessionId>,
    state: &SharedState,
) -> Result<Option<Sender>, RpcError> {
    let Some(session_id) = session_id else {
        return Ok(None);
    };
    let held = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .map(|entry| entry.label.clone());
    let title = match held {
        Some(title) => title,
        None => crate::session_home::row(state, &session_id)
            .await?
            .map(|row| row.title)
            .ok_or_else(|| {
                RpcError::invalid_params(format!(
                    "the sender {session_id} is not in the session list"
                ))
            })?,
    };
    Ok(Some(Sender {
        session_id,
        title: Some(title),
    }))
}

async fn prompt_sender(
    params: &PromptRequest,
    state: &SharedState,
) -> Result<Option<Sender>, RpcError> {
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
    let mut insertion = accept_prompt(params, sender, Recording::default(), state).await?;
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

pub(crate) async fn recorded(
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
    sender: Option<Sender>,
    recording: Recording,
    state: &Arc<SharedState>,
) -> Result<Insertion, RpcError> {
    let uploader = params.session_id.0.to_string();
    accept_uploaded_prompt(
        params,
        &uploader,
        sender,
        recording,
        Revive::Yes,
        Origin::Caller,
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
        Recording::default(),
        Revive::Yes,
        Origin::Caller,
        state,
    )
    .await?;
    inserted(insertion).await.map(drop)
}

pub(super) fn archived(session_id: &str) -> RpcError {
    uniji_server::placement::archived(session_id)
}

/// Who a prompt speaks for.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Origin {
    /// A person or an agent, whose prompt changes the situation an armed archive was armed in.
    Caller,
    /// A `PreArchive` hook that has the agent check first, which changes the situation as a
    /// caller's prompt does.
    Check,
    /// The daemon telling a parent its child finished, which changes the parent's situation as
    /// a caller's prompt does.
    Notice {
        /// Its count in the message budget, which never refuses it.
        hops: u32,
    },
    /// A `Stop` or `SessionStart` hook, whose prompt is a step of the turn that is ending or
    /// the session's first.
    Hook,
}

impl Origin {
    /// Runs the `UserPromptSubmit` hooks on a caller's prompt, which holds its place among the
    /// session's prompts until the answer is dropped. A hook's own prompt raises none.
    async fn guarded(
        self,
        state: &Arc<SharedState>,
        session_id: &SessionId,
        prompt: &mut Vec<ContentBlock>,
    ) -> Result<Option<PromptPlace>, RpcError> {
        match self {
            Self::Caller => {
                state
                    .hooks
                    .prompt_submitted(state, session_id, prompt)
                    .await
            }
            Self::Check | Self::Notice { .. } | Self::Hook => Ok(None),
        }
    }

    async fn hops(self, state: &SharedState, sender: Option<&Sender>) -> Result<u32, RpcError> {
        match self {
            Self::Notice { hops } => Ok(hops),
            _ => crate::message_hops::next_hops(state, sender).await,
        }
    }

    /// A caller's prompt disarms an armed archive, and a person's is noted; a hook's keeps the
    /// archive and marks the turn it starts.
    async fn settle(
        self,
        state: &Arc<SharedState>,
        session_id: &SessionId,
        turn: Option<&TurnControl>,
        by_a_person: bool,
    ) {
        match (self, turn) {
            (Self::Caller | Self::Check | Self::Notice { .. }, turn) => {
                // A cancel can withdraw a hook's queued prompt, which leaves the mark behind.
                if let Some(turn) = turn.filter(|turn| !turn.is_running()) {
                    turn.take_hook_chain();
                }
                if crate::archive_tool::disarm(state, session_id)
                    .await
                    .is_some()
                {
                    publish_session_changed(state, session_id).await;
                }
                if self != Self::Check {
                    crate::archive_tool::forget_check(state, session_id).await;
                }
                if by_a_person {
                    note_a_person_wrote(state, session_id).await;
                }
            }
            (Self::Hook, Some(turn)) => turn.mark_hook_chain(),
            (Self::Hook, None) => {}
        }
    }

    /// Counts the prompt among the session's outstanding ones, marks the row for a check, and
    /// arms the session for an archive waiting on the prompt.
    async fn count_in(
        self,
        state: &Arc<SharedState>,
        session_id: &SessionId,
        turn: Option<&TurnControl>,
        reply: &QueuedReply,
    ) {
        if let Some(turn) = turn {
            turn.accepted_prompt(reply);
        }
        if self == Self::Check {
            crate::archive_tool::mark_checking(state, session_id).await;
        }
        if self != Self::Hook {
            crate::archive_tool::arm_for_waiting(state, session_id).await;
        }
    }

    /// Undoes [`Self::count_in`] for a prompt that never reached the session's task.
    async fn count_out(self, state: &SharedState, session_id: &str, turn: Option<&TurnControl>) {
        if let Some(turn) = turn {
            turn.finished();
        }
        if self != Self::Hook {
            crate::archive_tool::disarm(state, session_id).await;
        }
    }
}

/// Queues `text` as the session's next turn on behalf of a hook on `event`, leaving an armed
/// archive armed. Answers whether it was queued: not while a prompt is already outstanding,
/// which is the next turn.
pub(crate) async fn send_hook_prompt(
    state: &Arc<SharedState>,
    session_id: &str,
    event: HookEvent,
    text: String,
) -> Result<bool, RpcError> {
    let running = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.turn.clone())
        .is_some_and(|turn| turn.is_running());
    if running {
        tracing::info!(
            session_id,
            "a hook's prompt is dropped: a prompt is already queued"
        );
        return Ok(false);
    }
    let params = PromptRequest::text(session_id.to_string(), text);
    let mut marked = serde_json::Map::new();
    marked.insert(
        crate::hooks::HOOK_META.into(),
        serde_json::json!({"event": event.as_str()}),
    );
    let insertion = accept_uploaded_prompt(
        params,
        session_id,
        None,
        Recording::marked(marked).by_a_hook(format!("{} hook", event.as_str())),
        Revive::No,
        Origin::Hook,
        state,
    )
    .await?;
    // The caller is the task driving the turns, which takes the prompt only after this returns.
    drop(insertion);
    Ok(true)
}

fn refuse_draining(state: &SharedState) -> Result<(), RpcError> {
    if state.shutdown.is_draining() {
        return Err(RpcError::unreachable(
            "the daemon is restarting and takes no new turns; retry once it is back",
        ));
    }
    Ok(())
}

/// Whether a prompt to an archived session unarchives it, or is refused.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Revive {
    Yes,
    No,
    /// Undoes the archive the prompt was sent under, if any, and none that landed since.
    SentUnder(Option<u64>),
}

impl Revive {
    pub(super) fn refuses(self, archived_at: Option<u64>) -> bool {
        archived_at.is_some()
            && match self {
                Self::Yes => false,
                Self::No => true,
                Self::SentUnder(sent_under) => archived_at != sent_under,
            }
    }

    async fn as_sent(self, state: &SharedState, session_id: &str) -> Self {
        if self != Self::Yes {
            return self;
        }
        let sessions = state.sessions.lock().await;
        Self::SentUnder(sessions.get(session_id).and_then(|entry| entry.archived_at))
    }
}

fn takes_messages(steered: Option<&TurnControl>, prompts: &PromptTx) -> bool {
    steered.map_or_else(|| !prompts.is_closed(), TurnControl::takes_steers)
}

/// Sends a prompt with the session list locked, so the agent cannot repeat a dismissed reason
/// before the dismissal ends. One that was not sent ends none, and closes no question.
async fn hand_over(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    typed: bool,
    reachable: bool,
    deliver: impl FnOnce() -> bool,
) -> bool {
    let mut sessions = state.sessions.lock().await;
    // Before the send: codex-acp steers a running turn with a dismissal, which would otherwise
    // land in the turn this message starts.
    let closed = typed && reachable && state.close_asks_for_message(session_id);
    let sent = deliver();
    if sent
        && typed
        && let Some(entry) = sessions.get_mut(session_id)
        && entry.attention.person_wrote()
    {
        crate::session_file::record_needs_user(state, session_id, &entry.attention).await;
    }
    drop(sessions);
    if closed {
        publish_session_changed(state, session_id).await;
    }
    sent
}

pub(crate) async fn accept_uploaded_prompt(
    mut params: PromptRequest,
    uploader: &str,
    sender: Option<Sender>,
    recording: Recording,
    revive: Revive,
    origin: Origin,
    state: &Arc<SharedState>,
) -> Result<Insertion, RpcError> {
    crate::subagent_sessions::refuse(state, &params.session_id.0, "prompt")?;
    let delivery = params.delivery()?;
    refuse_draining(state)?;
    // What no agent's capabilities can excuse is refused before the hooks and the implied resume.
    refuse_unservable(&params.prompt, uploader, state).await?;
    let session_id = params.session_id.to_string();
    let revive = revive.as_sent(state, &session_id).await;
    // Not counted as in flight: a slow hook would hold the daemon's restart.
    let _place = origin
        .guarded(state, &session_id, &mut params.prompt)
        .await?;
    let _in_flight = state.shutdown.admitting();
    refuse_draining(state)?;
    let hops = origin.hops(state, sender.as_ref()).await?;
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
        // An archive can land between `reopen_unless` and the admission lock.
        if revive.refuses(entry.archived_at) {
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
    let by_a_person = sender.is_none();
    origin
        .settle(state, &session_id, turn.as_ref(), by_a_person)
        .await;
    if steering {
        crate::needs_user_tool::clear(state, &params.session_id.to_string()).await;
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
    origin
        .count_in(state, &session_id, turn.as_ref(), &reply)
        .await;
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
        recording,
        reply,
        steer: steer_handle.filter(|_| steering),
    };
    let typed = by_a_person && origin == Origin::Caller;
    let reachable = takes_messages(turn.as_ref().filter(|_| steering), &prompt_tx);
    let deliver = || match &turn {
        Some(turn) if steering => turn.steer(handed),
        _ => prompt_tx.send(handed).is_ok(),
    };
    let sent = hand_over(state, &session_id, typed, reachable, deliver).await;
    if !sent {
        origin.count_out(state, &session_id, turn.as_ref()).await;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attention::{Attention, Request};
    use crate::testing::requests::started;

    #[tokio::test]
    async fn only_a_prompt_that_was_sent_ends_a_dismissal() {
        let (state, _events) = crate::testing::harness(vec![(
            "stub".to_string(),
            crate::testing::brief_stub_runner("acp", None),
        )]);
        let id = started(&state, None).await;
        if let Some(entry) = state.sessions.lock().await.get_mut(&id) {
            entry.attention.raise(Request::new("Merge", None), 0);
            entry.attention.dismiss("Merge");
        }

        assert!(!hand_over(&state, &id, true, false, || false).await);
        assert_eq!(
            state.sessions.lock().await[&id].attention.dismissed(),
            Some("Merge")
        );

        assert!(hand_over(&state, &id, true, true, || true).await);
        assert_eq!(state.sessions.lock().await[&id].attention, Attention::Quiet);
    }
    #[tokio::test]
    async fn only_a_message_the_session_takes_closes_its_async_question() {
        let (state, _events) = crate::testing::harness(vec![(
            "stub".to_string(),
            crate::testing::brief_stub_runner("acp", None),
        )]);
        let id = started(&state, None).await;
        let asked = crate::elicitation_lease::Asked {
            tool_call_id: None,
            message: "Which store?".to_string(),
            requested_schema: uniji_protocol::elicitation::ElicitationSchema::default(),
            url: None,
            deadline_at: None,
            meta: None,
        };
        let hold = crate::asks::AskHold::until_message();
        let elicitations = &state.asks.elicitations;
        let (_params, _answer) = elicitations.register(None, id.clone(), asked, hold, |_| Ok(()));

        assert!(!hand_over(&state, &id, true, false, || false).await);
        assert!(elicitations.has_pending_for(&id, None), "refused");
        assert!(hand_over(&state, &id, false, true, || true).await);
        assert!(elicitations.has_pending_for(&id, None), "not typed");

        assert!(hand_over(&state, &id, true, true, || true).await);
        assert!(!elicitations.has_pending_for(&id, None));
    }
}
