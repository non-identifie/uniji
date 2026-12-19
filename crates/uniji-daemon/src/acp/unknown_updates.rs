//! Folding the updates the ACP SDK cannot type.

use uniji_server::fold::{TurnState, fold_terminal_item, record_unknown};
use uniji_server::own_turn::{OwnTurns, StateSignal};

use super::between_turns::{end_own_turn, open_unprompted_turn};
use super::sink::DaemonSink;
use crate::state::TurnControl;
use crate::turn_signal::Signal;

pub(super) async fn fold_unknown(
    sink: &DaemonSink<'_>,
    turn: &mut TurnState,
    update: serde_json::Value,
) {
    fold_unknown_in(sink, Some(turn), update).await;
}

/// `turn` is `None` between turns, where nothing may open one.
async fn fold_unknown_in(
    sink: &DaemonSink<'_>,
    turn: Option<&mut TurnState>,
    update: serde_json::Value,
) {
    let mut idle = TurnState::default();
    let open = turn.is_some();
    let turn = turn.unwrap_or(&mut idle);
    if crate::air_subagents::fold(sink.state, sink, open.then_some(&mut *turn), &update).await {
        return;
    }
    if !crate::air_tasks::fold(sink.state, sink, &update).await
        && !fold_terminal_item(sink, turn, &update).await
    {
        let entry_id = record_unknown(sink, update).await;
        turn.interpose(entry_id);
    }
}

/// Reads an update the SDK cannot type while no prompt runs: an agent's
/// `state_update` opens or ends its own turn, anything else is folded. A turn
/// the previous daemon prompted (`inherited`) ends on its handed-over answer.
pub(super) async fn take_idle_unknown(
    sink: &DaemonSink<'_>,
    own_turns: &mut OwnTurns,
    turns: &TurnControl,
    unprompted: &mut Option<TurnState>,
    inherited: bool,
    update: serde_json::Value,
) {
    let session_id = &sink.session_id.to_owned();
    let DaemonSink {
        transcript, state, ..
    } = *sink;
    match own_turns.state(&update) {
        Some(StateSignal::Running) if unprompted.is_none() => {
            open_unprompted_turn(session_id, state, turns).await;
            *unprompted = Some(TurnState::default());
        }
        Some(StateSignal::Idle { stop_reason, error }) if unprompted.is_some() && !inherited => {
            *unprompted = None;
            end_own_turn(
                session_id,
                transcript,
                state,
                turns,
                Signal::Idle { stop_reason, error },
            )
            .await;
        }
        Some(_) => {}
        None => fold_unknown_in(sink, unprompted.as_mut(), update).await,
    }
}
