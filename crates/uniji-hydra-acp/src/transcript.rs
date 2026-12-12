//! What the translator holds of one hydra session beyond the shared transcript
//! store: how it is attached, and how a rewind cuts it.

use uniji_protocol::entry::TranscriptEntry;
use uniji_protocol::envelope::RpcError;
use uniji_server::fold;
use uniji_server::transcript;

pub(crate) use uniji_server::transcript::{Origin, end_turn, fail_turn};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Attachment {
    /// hydra drops every attachment when it closes a session.
    #[default]
    None,
    /// Reads a cold session without resurrecting its agent; refused a prompt.
    Viewer,
    Live,
}

#[derive(Debug, Default)]
pub(crate) struct Extras {
    /// The id hydra gave this translator's attachment, which its
    /// `prompt_queue/added` names as the originator of a prompt sent here.
    pub client_id: Option<String>,
    pub attachment: Attachment,
}

pub(crate) type Transcript = transcript::Transcript<Extras>;
pub(crate) type Sink<'a> = transcript::Sink<'a, Extras>;

pub(crate) trait Rewind {
    fn keep_through(&self, target: &str) -> Result<Option<String>, RpcError>;
    fn cut_after_turn(&mut self, keep_through: Option<&str>) -> bool;
}

impl Rewind for Transcript {
    /// The `keepThrough` that returns hydra to before the prompt `target`:
    /// `None` for the first prompt. hydra cuts by turn and knows only the ids
    /// it named, so a turn between the two that it named none of is refused.
    fn keep_through(&self, target: &str) -> Result<Option<String>, RpcError> {
        let prompts: Vec<(&TranscriptEntry, String)> = self
            .entries()
            .iter()
            .filter_map(|entry| Some((entry, entry.body.prompt_message_id()?.to_string())))
            .collect();
        let named =
            |(entry, id): &(&TranscriptEntry, String)| *id != fold::minted_message_id(entry.id);
        let Some(at) = prompts.iter().position(|(_, id)| id == target) else {
            return Err(RpcError::no_fork_point(
                format!("no prompt {target} in this session's transcript"),
                None,
            ));
        };
        let unnamed = || {
            RpcError::no_fork_point(
                format!("hydra cannot cut before {target}: it names no turn to keep through"),
                None,
            )
        };
        if !named(&prompts[at]) {
            return Err(unnamed());
        }
        let earlier = &prompts[..at];
        let Some(kept) = earlier.iter().rposition(named) else {
            return if earlier.is_empty() {
                Ok(None)
            } else {
                Err(unnamed())
            };
        };
        let turn = earlier[kept].0.turn;
        let steered_into_it = earlier[kept + 1..]
            .iter()
            .all(|(entry, _)| entry.turn == turn);
        if !steered_into_it || prompts[at].0.turn == turn {
            return Err(unnamed());
        }
        Ok(Some(earlier[kept].1.clone()))
    }

    /// Drops every entry after the turn holding the prompt `keep_through`, or
    /// every entry for `None`, as hydra's `truncateAfterTurn` does; `true`
    /// when anything was dropped.
    fn cut_after_turn(&mut self, keep_through: Option<&str>) -> bool {
        let cut = match keep_through {
            None => 0,
            Some(keep) => {
                let Some(turn) = self.entries().iter().find_map(|entry| {
                    let id = entry.body.prompt_message_id()?;
                    (id.to_string() == keep).then_some(entry.turn)
                }) else {
                    return false;
                };
                self.entries()
                    .iter()
                    .position(|entry| entry.turn > turn)
                    .unwrap_or(self.entries().len())
            }
        };
        if cut == self.entries().len() {
            return false;
        }
        self.truncate(cut);
        true
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::{Mutex, broadcast};
    use uniji_protocol::entry::{EntryBody, TurnEndBody, v2};
    use uniji_server::sink::TranscriptSink;

    use super::*;

    async fn held(bodies: Vec<EntryBody>) -> Mutex<Transcript> {
        let transcript = Mutex::new(Transcript::default());
        let (events, _) = broadcast::channel(64);
        let sink = Sink {
            session_id: "s1",
            transcript: &transcript,
            events: &events,
            origin: Origin::default(),
        };
        for body in bodies {
            sink.record(|_| body).await;
        }
        transcript
    }

    fn prompt(message_id: &str) -> EntryBody {
        EntryBody::UserMessage(v2::UserMessage::new(message_id.to_string()))
    }

    fn end() -> EntryBody {
        EntryBody::TurnEnd(TurnEndBody {
            stop_reason: "end_turn".into(),
        })
    }

    #[tokio::test]
    async fn a_steer_injected_into_the_kept_turn_is_kept_with_it() {
        let transcript = held(vec![
            prompt("p1"),
            prompt("msg-2"),
            end(),
            prompt("p2"),
            end(),
        ])
        .await;

        assert_eq!(
            transcript.lock().await.keep_through("p2"),
            Ok(Some("p1".into()))
        );
    }

    #[tokio::test]
    async fn a_turn_hydra_named_no_prompt_of_cannot_be_kept_through() {
        let transcript = held(vec![
            prompt("p1"),
            end(),
            prompt("msg-3"),
            end(),
            prompt("p2"),
            end(),
        ])
        .await;
        let transcript = transcript.lock().await;

        assert_eq!(
            transcript.keep_through("p2").map_err(|error| error.code),
            Err(uniji_protocol::envelope::error_code::INVALID_PARAMS)
        );
        assert!(transcript.keep_through("msg-3").is_err());
    }

    #[tokio::test]
    async fn a_cut_keeps_the_kept_turn_whole_and_never_reuses_an_id() {
        let transcript = held(vec![prompt("p1"), end(), prompt("p2"), end()]).await;

        {
            let mut transcript = transcript.lock().await;
            assert!(transcript.cut_after_turn(Some("p1")));
            assert!(!transcript.cut_after_turn(Some("p1")));
            assert_eq!(transcript.entries().len(), 2);
        }
        let (events, _) = broadcast::channel(4);
        let sink = Sink {
            session_id: "s1",
            transcript: &transcript,
            events: &events,
            origin: Origin::default(),
        };

        assert_eq!(sink.record(|_| prompt("p3")).await, 5);
    }
}
