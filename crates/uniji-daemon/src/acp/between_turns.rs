//! What an agent streams while no prompt runs, and the turns it opens on its own.

use std::sync::Arc;

use uniji_protocol::session::SessionId;
use uniji_server::fold::{FoldUpdate, TurnState, fold_idle_update, handle_update};
use uniji_server::own_turn::OwnTurns;

use super::sink::DaemonSink;
use crate::session_file::Transcript;
use crate::session_view::publish_session_changed;
use crate::state::{SharedState, TurnControl};
use crate::turn_signal::Signal;

/// A late update to an ended background task's call still amends that call, though it opens no
/// turn, as does an agent that reports its state amending a call already held: background work.
/// So does a late update to a compaction already held. A call first announced while idle is not
/// recorded, since an entry would open a transcript turn.
pub(super) async fn fold_between_turns(
    sink: &DaemonSink<'_>,
    update: FoldUpdate,
    settles_ended_task: bool,
) {
    let background_call = match update.tool_call_id() {
        Some(id) => uniji_server::fold::holds_call(sink, id).await,
        None => false,
    };
    let held_compaction = match update.compaction_id() {
        Some(id) => uniji_server::fold::holds_compaction(sink, &id).await,
        None => false,
    };
    if settles_ended_task || background_call || held_compaction {
        handle_update(sink, update, &mut TurnState::default()).await;
    } else {
        fold_idle_update(sink, update).await;
    }
}

/// Opens the agent's own turn when `update` arriving between turns starts one: agent output,
/// or a compaction, which opens it as upkeep.
pub(super) async fn opens_own_turn(
    sink: &DaemonSink<'_>,
    own_turns: OwnTurns,
    turns: &TurnControl,
    update: &FoldUpdate,
    settles_ended_task: bool,
) -> bool {
    if settles_ended_task {
        return false;
    }
    let upkeep = if own_turns.opens_on(update) {
        None
    } else if own_turns.infers_end() && opens_upkeep(sink, update).await {
        update.compaction_id()
    } else {
        return false;
    };
    turns.set_upkeep(upkeep);
    open_unprompted_turn(&sink.session_id.to_owned(), sink.state, turns).await;
    true
}

/// Whether `update` ends the agent's own turn, given whether its adapter marked the end
/// (`marked`). Upkeep ends with its own compaction, and turns to work once the agent speaks;
/// the adapter settling an ended task's call is not the agent speaking.
pub(super) async fn ends_own_turn(
    sink: &DaemonSink<'_>,
    turns: &TurnControl,
    update: &FoldUpdate,
    marked: bool,
    settles_ended_task: bool,
) -> bool {
    if turns.is_upkeep() && update.is_agent_output() && !settles_ended_task {
        turns.set_upkeep(None);
        publish_session_changed(sink.state, &sink.session_id.to_owned()).await;
    }
    match turns.upkeep_compaction() {
        Some(upkeep) => update.ends_compaction() && update.compaction_id() == Some(upkeep),
        None => marked,
    }
}

/// Whether `update` opens an upkeep turn: a compaction the transcript does not hold yet,
/// which the agent started between turns.
async fn opens_upkeep(sink: &DaemonSink<'_>, update: &FoldUpdate) -> bool {
    match update.compaction_id() {
        Some(id) => !uniji_server::fold::holds_compaction(sink, &id).await,
        None => false,
    }
}

pub(super) async fn note_ask_settled(state: &Arc<SharedState>, session_id: &str) {
    if let Some(turn) = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.turn.as_ref())
    {
        turn.ask_settled();
    }
}

pub(super) async fn open_unprompted_turn(
    session_id: &SessionId,
    state: &Arc<SharedState>,
    turns: &TurnControl,
) {
    tracing::info!(%session_id, "the agent started a turn on its own");
    turns.agent_started_alone();
    state.adopt_asks_into_turn(session_id);
    announce_unprompted_turn(session_id, state).await;
}

pub(super) async fn end_own_turn(
    session_id: &SessionId,
    transcript: &Arc<Transcript>,
    state: &Arc<SharedState>,
    turns: &TurnControl,
    signal: Signal,
) {
    crate::turn_signal::end(state, session_id, transcript, turns, signal, || {}).await;
}

pub(super) async fn announce_unprompted_turn(session_id: &SessionId, state: &Arc<SharedState>) {
    crate::air_suggestions::hide(state, session_id).await;
    crate::needs_user_tool::clear(state, session_id).await;
    publish_session_changed(state, session_id).await;
}
