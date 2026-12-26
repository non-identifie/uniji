//! A prompt added to the running turn through hydra's `_session/steering`.

use serde_json::{Value, json};
use tokio::sync::oneshot;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::prompt::{PromptRequest, PromptResponse};
use uniji_server::backend::{Reply, Withdrawal};

use super::{Asked, Awaiting, Hub, error_code, refusal, sender};
use crate::upstream::Failure;
use uniji_protocol::entry::{lift_v1, v2};

impl Hub {
    /// Adds a prompt to the running turn; `withdrawal` can take it back while it waits.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn steer(&self, params: PromptRequest, mut withdrawal: Withdrawal) -> Reply {
        let id = params.session_id.0.clone();
        match self.running(&id).await {
            Ok(_) => {}
            Err(error) if error.code == error_code::NO_TURN_RUNNING => {
                return self.prompt_withdrawable(params, withdrawal).await;
            }
            Err(error) => return Err(error),
        }
        self.vouch(sender::named_on_prompt(&params)).await?;
        let (blocks, uploads) = self.inline_uploads(&id, &params.prompt)?;
        let recorded = self.keep_inline_media(&id, params.prompt.clone());
        let (accepted, mut started) = oneshot::channel();
        let pending = self.start_awaiting(
            "_session/steering",
            json!({"sessionId": id, "prompt": blocks}),
            Awaiting::Steered {
                session_id: id.to_string(),
                prompt: recorded,
                sent: blocks.clone(),
                accepted: Some(accepted),
            },
        )?;
        let steering = pending.id;
        let answered =
            pending
                .answer()
                .await
                .map_err(|error| match error.downcast_ref::<Failure>() {
                    Some(_) => refusal(&id, &error),
                    None => RpcError::unanswered(format!("{error:#}")),
                })?;
        match answered.get("outcome").and_then(Value::as_str) {
            Some("injected") => {}
            Some("startedNewTurn") => {
                if let Some(queued) = withdrawal.queued() {
                    let _ = queued.send(());
                }
            }
            Some("promptRequired") => return self.prompt_withdrawable(params, withdrawal).await,
            outcome => {
                return Err(RpcError::agent_failed(
                    format!(
                        "hydra could not steer the turn: {}",
                        outcome.unwrap_or("no outcome")
                    ),
                    None,
                ));
            }
        }
        self.lock_uploads().sent(&uploads);
        let started = tokio::select! {
            started = &mut started => started,
            () = withdrawal.requested() => {
                self.withdraw_steer(&id, steering);
                started.await
            }
        };
        let message_id = started.unwrap_or_else(|_| {
            Err(RpcError::unanswered(
                "hydra took the steer and never recorded it here",
            ))
        })?;
        serde_json::to_value(PromptResponse::new(message_id))
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// An amending steer is named by `prompt_queue/added` ahead of the steering reply, so one
    /// not found here has already started and cannot be withdrawn.
    fn withdraw_steer(&self, session_id: &str, steering: u64) {
        let named = self
            .lock_prompts()
            .named
            .iter()
            .find_map(|(message_id, asked)| {
                (asked.steering == Some(steering)).then(|| message_id.clone())
            });
        if let Some(message_id) = named {
            self.cancel_queued(session_id, &message_id);
        }
    }

    /// hydra's amend queues a steer under the steerer's `clientId`, ahead of the
    /// steering reply (`Session.steer`); it is recorded when it starts, as a prompt is.
    pub(super) fn steer_born(&self, session_id: &str, params: &Value) -> Asked {
        let sent = params.get("prompt").cloned().unwrap_or(Value::Null);
        let mut awaiting = self.lock_awaiting();
        let matched = awaiting
            .iter_mut()
            .find_map(|(request, awaiting)| match awaiting {
                Awaiting::Steered {
                    session_id: steered,
                    prompt,
                    sent: steer,
                    accepted,
                } if steered == session_id && *steer == sent && accepted.is_some() => {
                    Some((prompt.clone(), accepted.take(), *request))
                }
                _ => None,
            });
        drop(awaiting);
        let (prompt, accepted, steering) = matched.map_or_else(
            || {
                let prompt = sent
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|block| lift_v1::<_, v2::ContentBlock>(block).ok())
                    .collect();
                (prompt, None, None)
            },
            |(prompt, accepted, request)| (prompt, accepted, Some(request)),
        );
        Asked {
            request: None,
            prompt,
            sender: None,
            sent,
            steering,
            accepted: accepted.unwrap_or_else(|| oneshot::channel().0),
            echoed: false,
            withdrawn: false,
            cancelled: false,
            queued: None,
        }
    }
}
