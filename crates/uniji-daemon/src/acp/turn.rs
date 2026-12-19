//! Running one prompted turn and folding what the agent streams during it.

use std::path::PathBuf;

use agent_client_protocol::v1::schema::{self as v1, StopReason};
use anyhow::Result;
use futures::future::BoxFuture;
use tokio::sync::{mpsc, oneshot};

use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::v2;
use uniji_server::fold::{TurnState, apply_call, handle_update};
use uniji_server::own_turn::OwnTurns;

use super::driver::lower_to_v1;
use super::runner::ASKED_PROTOCOL;
use super::sink::DaemonSink;
use super::unknown_updates::fold_unknown;
use crate::air_skill::SkillFile;
use crate::channel::{SessionChannel, TurnUpdate};
use crate::pending_steers::PendingSteers;
use crate::state::{
    Admitting, HandedPrompt, Handoff, PromptAnswer, QueuedReply, SharedState, TurnControl,
};

/// What a turn asks of the control over it: whether a cancel already stopped
/// it, and when its agent went away.
pub(crate) trait TurnGate {
    fn hand_over_then(
        &self,
        send: &mut dyn FnMut() -> Result<(), agent_client_protocol::Error>,
    ) -> Result<Handoff, agent_client_protocol::Error>;
    fn gone(&self) -> BoxFuture<'_, ()>;
    fn answered(&self);
    fn hand_steer(&self, reply: &QueuedReply) -> Option<PromptAnswer>;
    fn steer_settled(&self) -> bool;
    fn steer_handed_back(&self, reply: &QueuedReply, answer: PromptAnswer) -> bool;
}

impl TurnGate for TurnControl {
    fn hand_over_then(
        &self,
        send: &mut dyn FnMut() -> Result<(), agent_client_protocol::Error>,
    ) -> Result<Handoff, agent_client_protocol::Error> {
        TurnControl::hand_over_then(self, send)
    }

    fn gone(&self) -> BoxFuture<'_, ()> {
        Box::pin(TurnControl::gone(self))
    }

    fn answered(&self) {
        TurnControl::answered(self);
    }

    fn hand_steer(&self, reply: &QueuedReply) -> Option<PromptAnswer> {
        TurnControl::hand_steer(self, reply)
    }

    fn steer_settled(&self) -> bool {
        TurnControl::steer_settled(self)
    }

    fn steer_handed_back(&self, reply: &QueuedReply, answer: PromptAnswer) -> bool {
        TurnControl::steer_handed_back(self, reply, answer)
    }
}

/// The conductor relays the error its own closed connection failed the prompt with, so the
/// SDK's `is_incoming_transport_closed` marker is lost and the reason is what is left to read.
fn adapter_hung_up(error: &agent_client_protocol::Error) -> bool {
    error
        .data
        .as_ref()
        .and_then(|data| data.get("reason"))
        .is_some_and(|reason| reason == agent_client_protocol::INCOMING_TRANSPORT_CLOSED_REASON)
}

async fn unreported(
    hung_up: Option<&(agent_client_protocol::Error, tokio::time::Instant)>,
) -> agent_client_protocol::Error {
    match hung_up {
        Some((error, deadline)) => {
            tokio::time::sleep_until(*deadline).await;
            error.clone()
        }
        None => std::future::pending().await,
    }
}

/// How long a turn whose connection closed waits for the adapter's exit to end it.
const EXIT_REPORT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Also whether the update only settles the call of a background task that already ended.
pub(super) async fn take_in(
    sink: &DaemonSink<'_>,
    notification: v1::SessionNotification,
) -> (v1::SessionNotification, Option<EntryId>, bool) {
    let DaemonSink {
        session_id,
        transcript,
        state,
    } = *sink;
    let mut notification = crate::media::link_agent_media(notification, &state.sessions_dir).await;
    let dir = agent_dir(state, session_id).await;
    uniji_server::agent_path::resolve_update(&mut notification.update, dir.as_deref());
    let settles_ended_task =
        crate::air_tasks::hold_running(state, session_id, &mut notification).await;
    crate::air_suggestions::take(state, session_id, transcript, &notification).await;
    crate::agent_cursors::take(state, session_id, transcript, &notification).await;
    let failure = crate::air_failure::take(state, session_id, transcript, &notification).await;
    (notification, failure, settles_ended_task)
}

/// Where the session's agent runs: its `cwd`, or the daemon's own directory,
/// where a session restored without one is started.
pub(super) async fn agent_dir(state: &SharedState, session_id: &str) -> Option<PathBuf> {
    let cwd = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.cwd.clone());
    cwd.or_else(|| std::env::current_dir().ok())
}

/// Runs one turn against whichever kind of session backs it, fresh or resumed alike.
pub(super) async fn run_turn(
    sink: &DaemonSink<'_>,
    session: &mut dyn SessionChannel,
    prompt: &[v2::ContentBlock],
    steers: &mut PendingSteers,
    own_turns: &mut OwnTurns,
    gate: &impl TurnGate,
    delivering: Admitting<'_>,
) -> Result<StopReason, agent_client_protocol::Error> {
    let DaemonSink {
        session_id, state, ..
    } = *sink;
    crate::air_suggestions::clear(state, session_id).await;
    let prompt = crate::media::hand_uploads_over(prompt, &state.sessions_dir);
    let prompt = lower_to_v1(&prompt).map_err(agent_client_protocol::Error::into_internal_error)?;
    #[cfg(test)]
    state.stalls.send.wait(session_id).await;
    let handoff = gate.hand_over_then(&mut || session.send_prompt(prompt.clone()))?;
    drop(delivering);
    match handoff {
        Handoff::Sent => {}
        Handoff::Cancelled => return Ok(StopReason::Cancelled),
        Handoff::Gone => {
            return Err(agent_client_protocol::Error::new(
                i32::try_from(uniji_protocol::error_code::AGENT_UNAVAILABLE).unwrap_or(-31004),
                "the agent went away before the prompt reached it",
            ));
        }
    }

    let mut turn = TurnState::default();
    let mut hung_up = None;

    loop {
        let update = tokio::select! {
            biased;
            () = gate.gone() => {
                return Err(agent_client_protocol::Error::internal_error().data("the agent is gone"));
            }
            progress = steers.progress() => {
                steers.advance(progress, sink, gate, Some(&mut turn)).await;
                continue;
            }
            update = session.read_update() => update?,
            error = unreported(hung_up.as_ref()) => {
                gate.answered();
                return Err(error);
            }
        };
        match update {
            TurnUpdate::Notification(notification) => {
                let (notification, failure, _) = take_in(sink, notification).await;
                if let Some(failure) = failure {
                    turn.interpose(failure);
                }
                let skill = SkillFile::named_by(&notification.update);
                handle_update(sink, notification.update.into(), &mut turn).await;
                if let Some(skill) = skill {
                    skill.attach(sink).await;
                }
                session.handled();
            }
            TurnUpdate::Unknown(update) => {
                // The prompt's answer ends this turn; its state is only learnt.
                if own_turns.state(&update).is_none() {
                    fold_unknown(sink, &mut turn, update).await;
                }
                session.handled();
            }
            TurnUpdate::Ended(stop_reason) => {
                gate.answered();
                steers.settle_before_the_end(sink, gate).await;
                return Ok(stop_reason);
            }
            TurnUpdate::Asked { call, applied } => {
                asked(sink, &call, Some(&mut turn), applied).await;
            }
            TurnUpdate::Child(child) => {
                crate::air_subagents::fold_child(state, sink, child).await;
                session.handled();
            }
            TurnUpdate::HandedOver(_) => session.handled(),
            // The adapter's exit ends this turn, saying how it exited.
            TurnUpdate::Failed(error) if session.is_hosted() && adapter_hung_up(&error) => {
                hung_up = Some((error, tokio::time::Instant::now() + EXIT_REPORT_TIMEOUT));
            }
            // Handed up, not ended here: `drive_turns` owns `last_error`, the turn end's `error`,
            // the row change and the turn count.
            TurnUpdate::Failed(error) => {
                gate.answered();
                steers.settle_before_the_end(sink, gate).await;
                return Err(error);
            }
        }
    }
}

/// Applies a [`TurnUpdate::Asked`] call, and tells the request waiting on it.
pub(super) async fn asked(
    sink: &DaemonSink<'_>,
    call: &v2::ToolCallUpdate,
    turn: Option<&mut TurnState>,
    applied: oneshot::Sender<()>,
) {
    let mut idle = TurnState::default();
    apply_call(sink, call, turn.unwrap_or(&mut idle)).await;
    let _ = applied.send(());
}

/// The prompts one session has accepted and no turn has taken yet.
pub(crate) struct Inbox {
    pub(super) prompts: mpsc::UnboundedReceiver<HandedPrompt>,
    /// Queued behind a turn the agent started on its own.
    pub(super) waiting: Option<HandedPrompt>,
    pub(super) steers: PendingSteers,
    pub(super) turn_ended: bool,
    pub(super) own_turns: OwnTurns,
}

impl Inbox {
    pub(crate) fn new(
        prompts: mpsc::UnboundedReceiver<HandedPrompt>,
        steers: mpsc::UnboundedReceiver<HandedPrompt>,
    ) -> Self {
        Self {
            prompts,
            waiting: None,
            steers: PendingSteers::new(steers),
            turn_ended: false,
            own_turns: OwnTurns::for_protocol(ASKED_PROTOCOL.as_u16().into()),
        }
    }

    /// What a turn that ended left to run, the steers it missed first.
    pub(super) fn next_after_a_turn(&mut self) -> Option<HandedPrompt> {
        if let Some(missed) = self.steers.take_missed() {
            return Some(missed);
        }
        if std::mem::take(&mut self.turn_ended)
            && let Some(steer) = self.steers.take_waiting()
        {
            return Some(steer);
        }
        self.waiting.take()
    }

    pub(super) async fn next_without_an_agent(&mut self) -> Option<HandedPrompt> {
        self.steers.give_up();
        match self.waiting.take() {
            Some(prompt) => Some(prompt),
            None => self.prompts.recv().await,
        }
    }
}
