//! The steers one session has accepted and no turn has taken yet, held by the task that drives
//! its turns. `docs/protocol/steering.md`

use std::time::Duration;

use futures::future::BoxFuture;
use tokio::sync::mpsc;
use uniji_protocol::RpcError;
use uniji_protocol::entry::EntryId;
use uniji_server::fold::{TurnState, minted_message_id};

use crate::acp::{DaemonSink, TurnGate, lower_to_v1, record_handed};
use crate::ipc::steer_failure;
use crate::session_view::publish_session_changed;
use crate::state::{HandedPrompt, PromptAnswer};
use crate::steer::SteeringResponse;

/// How long a turn's end waits for the agent's answer to a steer sent into it.
const ANSWER_GRACE: Duration = Duration::from_secs(2);

/// One steer is asked of the agent at a time, so they join a turn, or miss it, in order.
pub(crate) struct PendingSteers {
    waiting: mpsc::UnboundedReceiver<HandedPrompt>,
    asked: Option<Asked>,
    missed: Option<HandedPrompt>,
}

struct Asked {
    steer: Option<HandedPrompt>,
    answer: Option<PromptAnswer>,
    reply: BoxFuture<'static, Result<SteeringResponse, agent_client_protocol::Error>>,
}

impl Drop for Asked {
    fn drop(&mut self) {
        if let Some(answer) = self.answer.take() {
            let _ = answer.send(Err(RpcError::unanswered(
                "the agent went away before it answered the steer",
            )));
        }
    }
}

/// What a pending steer needs next, for [`PendingSteers::advance`].
pub(crate) enum Progress {
    Waiting(Box<HandedPrompt>),
    Replied(Result<SteeringResponse, agent_client_protocol::Error>),
}

impl PendingSteers {
    pub(crate) fn new(waiting: mpsc::UnboundedReceiver<HandedPrompt>) -> Self {
        Self {
            waiting,
            asked: None,
            missed: None,
        }
    }

    /// Cancel safe, and pending forever while there is nothing to do.
    pub(crate) async fn progress(&mut self) -> Progress {
        if let Some(asked) = &mut self.asked {
            return Progress::Replied((&mut asked.reply).await);
        }
        if self.missed.is_none()
            && let Some(steer) = self.waiting.recv().await
        {
            return Progress::Waiting(Box::new(steer));
        }
        std::future::pending().await
    }

    /// Whether a steer waits for the running turn to end.
    pub(crate) fn has_missed(&self) -> bool {
        self.missed.is_some()
    }

    /// Takes one step, and splits `turn` at a steer that joined it.
    pub(crate) async fn advance(
        &mut self,
        progress: Progress,
        sink: &DaemonSink<'_>,
        gate: &impl TurnGate,
        turn: Option<&mut TurnState>,
    ) {
        match progress {
            Progress::Waiting(steer) => self.ask(*steer, sink, gate),
            Progress::Replied(reply) => {
                if let Some(entry) = self.settle(reply, sink, gate).await
                    && let Some(turn) = turn
                {
                    turn.interpose(entry);
                }
            }
        }
    }

    /// Asks the agent to take `steer` into its running turn.
    fn ask(&mut self, steer: HandedPrompt, sink: &DaemonSink<'_>, gate: &impl TurnGate) {
        let Some(handle) = steer.steer.clone() else {
            self.missed = Some(steer);
            return;
        };
        let Some(answer) = gate.hand_steer(&steer.reply) else {
            return;
        };
        let prompt = crate::media::hand_uploads_over(&steer.prompt, &sink.state.sessions_dir);
        match lower_to_v1(&prompt) {
            Ok(prompt) => {
                self.asked = Some(Asked {
                    steer: Some(steer),
                    answer: Some(answer),
                    reply: Box::pin(async move { handle.steer(prompt).await }),
                });
            }
            Err(error) => {
                gate.steer_settled();
                let _ = answer.send(Err(RpcError::internal_error(error.to_string())));
            }
        }
    }

    /// Takes the agent's reply to the steer asked of it, and answers the entry it was recorded as
    /// if the agent took it.
    async fn settle(
        &mut self,
        reply: Result<SteeringResponse, agent_client_protocol::Error>,
        sink: &DaemonSink<'_>,
        gate: &impl TurnGate,
    ) -> Option<EntryId> {
        let mut asked = self.asked.take()?;
        let (steer, answer) = (asked.steer.take()?, asked.answer.take()?);
        let (answered, entry) = match reply {
            Ok(SteeringResponse::PromptRequired { .. }) => {
                if gate.steer_handed_back(&steer.reply, answer) {
                    self.missed = Some(steer);
                } else {
                    publish_session_changed(sink.state, &sink.session_id.to_string()).await;
                }
                return None;
            }
            Ok(SteeringResponse::Injected | SteeringResponse::StartedNewTurn) => {
                let entry =
                    record_handed(sink.state, sink.session_id, sink.transcript, &steer).await;
                (Ok(minted_message_id(entry).into()), Some(entry))
            }
            Err(error) => (Err(steer_failure(&error)), None),
        };
        tracing::info!(session_id = %sink.session_id, joined = entry.is_some(), "a steer was answered");
        if !gate.steer_settled() {
            publish_session_changed(sink.state, &sink.session_id.to_string()).await;
        }
        let _ = answer.send(answered);
        entry
    }

    /// Settles the steer asked of a turn that is ending, so that one it took is recorded in it.
    pub(crate) async fn settle_before_the_end(
        &mut self,
        sink: &DaemonSink<'_>,
        gate: &impl TurnGate,
    ) {
        let Some(asked) = &mut self.asked else {
            return;
        };
        match tokio::time::timeout(ANSWER_GRACE, &mut asked.reply).await {
            Ok(reply) => {
                self.settle(reply, sink, gate).await;
            }
            Err(_) => {
                tracing::warn!(session_id = %sink.session_id, "a turn ended with its steer unanswered");
            }
        }
    }

    /// The next steer no turn took.
    pub(crate) fn take_missed(&mut self) -> Option<HandedPrompt> {
        self.missed.take()
    }

    /// The next steer sent for a turn that has ended.
    pub(crate) fn take_waiting(&mut self) -> Option<HandedPrompt> {
        if self.asked.is_some() {
            return None;
        }
        self.waiting.try_recv().ok()
    }

    /// Answers the steer asked of an agent that is gone.
    pub(crate) fn give_up(&mut self) {
        self.asked = None;
    }
}
