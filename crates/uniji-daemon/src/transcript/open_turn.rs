//! Holding a transcript while the turn an entry belongs to is still the open one.

use std::sync::Arc;

use uniji_protocol::entry::{EntryBody, TurnIndex};

use super::{Entries, Transcript, next_turn};

/// The transcript, held, while its open turn is `turn` (any, when `None`) and has not ended:
/// what an entry recorded outside the turn's own task checks, so it never joins another turn.
pub(crate) async fn hold_open_turn(
    transcript: &Arc<Transcript>,
    turn: Option<TurnIndex>,
) -> Option<(TurnIndex, HeldEntries<'_>)> {
    let held = transcript.lock().await;
    let ended = held
        .last()
        .is_some_and(|last| matches!(last.body, EntryBody::TurnEnd(_)));
    let open = next_turn(&held);
    (!ended && turn.is_none_or(|turn| turn == open)).then_some((open, held))
}

/// A transcript's entries under its lock.
pub(crate) type HeldEntries<'a> = tokio::sync::MappedMutexGuard<'a, Entries>;

#[cfg(test)]
mod tests {
    use uniji_protocol::entry::{TranscriptEntry, v2};

    use super::*;

    #[tokio::test]
    async fn an_open_turn_is_held_only_until_it_ends_or_the_next_one_opens() {
        let entry = |id, turn, body| TranscriptEntry {
            id,
            turn,
            recorded_at: 0,
            updated_at: 0,
            body,
        };
        let said = || EntryBody::AgentMessage(v2::AgentMessage::new("m"));
        let ended = || {
            EntryBody::TurnEnd(uniji_protocol::entry::TurnEndBody {
                stop_reason: "end_turn".to_string(),
            })
        };
        let open = Arc::new(Transcript::held(vec![entry(1, 0, said())]));
        assert_eq!(
            hold_open_turn(&open, None).await.map(|(turn, _)| turn),
            Some(0)
        );
        assert!(hold_open_turn(&open, Some(0)).await.is_some());

        let ended_turn = Arc::new(Transcript::held(vec![
            entry(1, 0, said()),
            entry(2, 0, ended()),
        ]));
        assert!(hold_open_turn(&ended_turn, None).await.is_none());

        let next_turn = Arc::new(Transcript::held(vec![
            entry(1, 0, said()),
            entry(2, 0, ended()),
            entry(3, 1, said()),
        ]));
        assert!(hold_open_turn(&next_turn, Some(0)).await.is_none());
        assert!(hold_open_turn(&next_turn, Some(1)).await.is_some());
    }
}
