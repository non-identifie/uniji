//! How a turn ends, whichever way it ended: the transcript's side and the session's.

use std::sync::Arc;

use agent_client_protocol::v1::schema::StopReason;
use uniji_config::StopInput;
use uniji_protocol::RpcError;
use uniji_protocol::entry::{self, BodyPatch, EntryBody, TranscriptEntry, TurnEndBody};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{STOP_CANCELLED, STOP_ERROR, StateUpdateNotification};
use uniji_protocol::session::SessionId;

use crate::archive_tool;
use crate::hooks::Followed;
use crate::lifecycle::Lifecycle;
use crate::session_file::{Record, Transcript, record_entry};
use crate::session_view::publish_session_changed;
use crate::state::{SessionEntry, SharedState, TurnControl};

/// How a turn ended, as its caller saw it.
#[derive(Debug)]
pub(crate) enum Ending {
    /// The agent stopped, saying why.
    Stopped(StopReason),
    /// The daemon took the agent's silence for an `end_turn`: its open calls may still be running.
    WentQuiet,
    /// The agent answered the turn with an error.
    Failed(agent_client_protocol::Error),
}

impl From<Result<StopReason, agent_client_protocol::Error>> for Ending {
    fn from(outcome: Result<StopReason, agent_client_protocol::Error>) -> Self {
        outcome.map_or_else(Self::Failed, Self::Stopped)
    }
}

impl Ending {
    fn is_normal(&self) -> bool {
        match self {
            Self::Stopped(reason) => archive_tool::ends_normally(*reason),
            Self::WentQuiet => true,
            Self::Failed(_) => false,
        }
    }

    fn runs_stop_hooks(&self) -> bool {
        !matches!(self, Self::Stopped(StopReason::Cancelled) | Self::Failed(_))
    }
}

/// What the locked phase of an adapter's exit leaves for [`finish`].
pub(crate) struct Settled {
    turn_was_running: bool,
    unread_since: Option<u64>,
}

/// Records again the arm that replay clears at the turn end just recorded.
async fn rerecord_arm(state: &SharedState, session_id: &str) {
    let sessions = state.sessions.lock().await;
    let armed = sessions
        .get(session_id)
        .is_some_and(SessionEntry::is_archive_armed);
    if armed {
        crate::session_file::record_archive_armed(state, session_id, true).await;
    }
}

/// Ends a turn the agent ran, prompted or its own, on the caller's `turns`: an entry may be
/// unbound from it by then, and the count must still drop. `recorded` runs once the end is
/// persisted, before the settling, so a host's acknowledgement never waits on it.
pub(crate) async fn end(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    transcript: &Arc<Transcript>,
    turns: &TurnControl,
    ending: Ending,
    recorded: impl FnOnce(),
) {
    if !turns.claim_end() {
        recorded();
        return;
    }
    let closing = record(state, session_id, transcript, &ending).await;
    recorded();
    let normal = ending.is_normal();
    let names_the_session = ending.runs_stop_hooks() && !turns.is_upkeep();
    // Under one lock with the count's drop: no row reads idle without its stamp, or running after
    // the turn's `idle`, and an arm checking the turn under it lands before or after. A normal
    // end leaves the arm for the `Stop` hooks to read and for whatever changes the session
    // meanwhile to clear.
    let (turn, unread_since) = {
        let mut sessions = state.sessions.lock().await;
        let turn = announce(state, session_id, sessions.get(session_id), closing);
        let (stamped, disarmed) = sessions.get_mut(session_id).map_or((None, false), |entry| {
            let disarmed = !normal && entry.is_archive_armed();
            if disarmed {
                entry.pending_archive = None;
            }
            let stamped = (!turns.is_upkeep())
                .then(|| crate::unread::stamp(entry))
                .flatten();
            (stamped, disarmed)
        });
        if disarmed {
            crate::session_file::record_archive_armed(state, session_id, false).await;
        }
        turns.turn_ended();
        // A check still queued behind this turn is what the row goes on saying.
        if let Some(entry) = sessions.get_mut(session_id)
            && !turns.is_running()
            && !entry.is_archive_armed()
        {
            entry.pending_archive = None;
        }
        (turn, stamped)
    };
    if let Some(since) = unread_since {
        crate::unread::persist_stamp(state, session_id, since).await;
    }
    crate::air_suggestions::restore(state, session_id).await;
    // A request the agent registered after a cancel's sweep is still pending here.
    state.resolve_turn_asks(session_id);
    // A queued prompt is about to run: the row must not read as waiting on anyone.
    if normal && !turns.is_running() {
        crate::needs_user_tool::settle_turn(state, session_id).await;
    } else {
        crate::needs_user_tool::clear(state, session_id).await;
    }
    if !matches!(ending, Ending::Failed(_)) {
        clear_last_error(state, session_id).await;
    }
    publish_session_changed(state, session_id).await;
    crate::worktree::observe_branch(state, session_id).await;
    let stopped = turn.filter(|_| ending.runs_stop_hooks() && !state.is_side_chat(session_id));
    let followed = if let Some(turn) = stopped {
        Box::pin(state.hooks.turn_end(state, &turn)).await
    } else {
        state.hooks.forget_context(session_id);
        Followed::default()
    };
    // A hook's prompt keeps an armed archive for the last turn of its chain.
    if followed.prompted {
        rerecord_arm(state, session_id).await;
        return;
    }
    if names_the_session {
        crate::ipc::title_automatically(state, session_id).await;
    }
    crate::finish_notice::turn_ended(state, session_id).await;
    if !normal {
        return;
    }
    // A prompt still outstanding was accepted to be run, so it owes no archive.
    if followed.held || turns.is_running() {
        if archive_tool::take_arm(state, session_id).await {
            publish_session_changed(state, session_id).await;
        }
    } else if let Some(arm) = archive_tool::standing_arm(state, session_id).await {
        archive_tool::fire(state, session_id, arm);
    }
}

/// The locked phase of an adapter's exit, as [`crate::turn_signal::lost_locked`] runs it.
pub(crate) fn settle_locked(
    state: &SharedState,
    session_id: &str,
    entry: &mut SessionEntry,
    message: &str,
) -> Settled {
    entry.last_error = Some(message.to_string());
    let turn_was_running = entry.turn.as_ref().is_some_and(|turn| {
        let handed = turn.abandoned();
        turn.withdraw_queued();
        handed
    });
    let unread_since = turn_was_running
        .then(|| crate::unread::stamp(entry))
        .flatten();
    if turn_was_running {
        state.resolve_turn_asks(session_id);
    }
    Settled {
        turn_was_running,
        unread_since,
    }
}

/// The rest of the adapter's exit, once the lock is released: a turn it took records
/// `recorded`, then closes failed with `error`. The `lost` row goes out before the turn's end,
/// so a reader learns why the turn ended as it learns that it did.
pub(crate) async fn finish(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    transcript: &Arc<Transcript>,
    settled: Settled,
    recorded: EntryBody,
    error: RpcError,
) {
    if let Some(since) = settled.unread_since {
        crate::unread::persist_stamp(state, session_id, since).await;
    }
    crate::air_suggestions::clear(state, session_id).await;
    crate::needs_user_tool::clear(state, session_id).await;
    archive_tool::disarm(state, session_id).await;
    state.hooks.forget_context(session_id);
    publish_session_changed(state, session_id).await;
    if !settled.turn_was_running {
        crate::finish_notice::agent_exited(state, session_id).await;
        return;
    }
    record_entry(state, session_id, transcript, |_| recorded).await;
    cancel_open_calls(state, session_id, transcript).await;
    let closing = close_turn(state, session_id, transcript, STOP_ERROR, Some(error)).await;
    announce(
        state,
        session_id,
        state.sessions.lock().await.get(session_id),
        closing,
    );
    crate::worktree::observe_branch(state, session_id).await;
    crate::finish_notice::agent_exited(state, session_id).await;
}

/// Ends `cancelled` a turn whose agent did not stop it, for a session about to be released.
pub(crate) async fn cut(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    transcript: &Arc<Transcript>,
    turn: &TurnControl,
) {
    let handed = turn.abandoned();
    turn.withdraw_queued();
    if !handed {
        return;
    }
    cancel_open_calls(state, session_id, transcript).await;
    let closing = close_turn(state, session_id, transcript, STOP_CANCELLED, None).await;
    announce(
        state,
        session_id,
        state.sessions.lock().await.get(session_id),
        closing,
    );
}

async fn record(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
    ending: &Ending,
) -> Closing {
    state.fixtures.hold_turn_end().await;
    if !matches!(ending, Ending::WentQuiet) {
        cancel_open_calls(state, session_id, transcript).await;
    }
    match ending {
        Ending::Stopped(reason) => {
            let name = stop_reason_name(*reason);
            close_turn(state, session_id, transcript, &name, None).await
        }
        Ending::WentQuiet => {
            let name = stop_reason_name(StopReason::EndTurn);
            close_turn(state, session_id, transcript, &name, None).await
        }
        Ending::Failed(failure) => fail_turn(state, session_id, transcript, failure).await,
    }
}

pub(crate) const CLEAN_STOP: &str = "end_turn";

/// The turn a restart cut off, stopped for `reason` in records for one batch write, with no
/// connection to publish to; its calls died with the daemon, so all are settled: a turn left open, or the background calls a clean end left running,
/// closed as a turn of its own. Empty when the restart cut nothing off.
// docs/protocol/prompt-turn.md § A turn a restart cut off
pub(crate) fn restored(
    transcript: &[TranscriptEntry],
    reason: StopReason,
) -> serde_json::Result<Vec<Record>> {
    let Some(last) = transcript.last() else {
        return Ok(Vec::new());
    };
    let (settled, turn) = match &last.body {
        EntryBody::TurnEnd(end) if end.stop_reason == CLEAN_STOP => {
            let live = uniji_server::turn::cancel_live_calls(transcript);
            if live.is_empty() {
                return Ok(Vec::new());
            }
            (live, last.turn + 1)
        }
        EntryBody::TurnEnd(_) => return Ok(Vec::new()),
        _ => (uniji_server::turn::cancel_open_calls(transcript), last.turn),
    };
    // Dated by the last activity, so a restart neither lengthens the turn nor lifts its row.
    let at = settled
        .iter()
        .filter_map(|(entry_id, _)| transcript.iter().find(|entry| entry.id == *entry_id))
        .fold(last.recorded_at.max(last.updated_at), |at, entry| {
            at.max(entry.recorded_at).max(entry.updated_at)
        });
    let end = TranscriptEntry {
        id: last.id + 1,
        turn,
        recorded_at: at,
        updated_at: 0,
        body: EntryBody::TurnEnd(TurnEndBody {
            stop_reason: stop_reason_name(reason),
        }),
    };
    let updates = settled.iter().filter_map(|(entry_id, next)| {
        let held = transcript.iter().find(|entry| entry.id == *entry_id)?;
        let change = BodyPatch::between(&held.body, next)?;
        Some(Record::update(*entry_id, &change, at))
    });
    Ok(updates.chain([Record::entry(&end)?]).collect())
}

/// The reason is published and recorded *before* the turn end it explains.
async fn fail_turn(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
    failure: &agent_client_protocol::Error,
) -> Closing {
    let typed = crate::air_failure::from_error(failure);
    let message = if typed.is_some() {
        failure.message.clone()
    } else {
        failure.to_string()
    };
    let error = RpcError {
        code: i64::from(i32::from(failure.code)),
        message: failure.message.clone(),
        data: failure.data.clone(),
    };
    if let Some(entry) = state.sessions.lock().await.get_mut(session_id) {
        entry.last_error = Some(message.clone());
    }
    let code = if typed.is_some() {
        entry::SESSION_FAILURE.to_string()
    } else {
        error.code.to_string()
    };
    record_entry(state, session_id, transcript, |_| {
        EntryBody::Error(entry::ErrorBody {
            message,
            code: Some(code),
            failure: typed,
        })
    })
    .await;
    close_turn(state, session_id, transcript, STOP_ERROR, Some(error)).await
}

async fn cancel_open_calls(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
) {
    let open = uniji_server::turn::cancel_open_calls;
    crate::air_tasks::cancel_untasked(state, session_id, transcript, open).await;
}

/// A turn whose end the transcript holds, not yet announced.
struct Closing {
    stop_reason: String,
    error: Option<RpcError>,
}

/// Records the entry that lets a reloaded transcript group into the turns a live one saw. Its
/// caller must [`announce`] what it returns.
async fn close_turn(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
    stop_reason: &str,
    error: Option<RpcError>,
) -> Closing {
    crate::file_links::link_turn(state, session_id, transcript, crate::file_links::DEADLINE).await;
    record_entry(state, session_id, transcript, |_| {
        EntryBody::TurnEnd(TurnEndBody {
            stop_reason: stop_reason.to_string(),
        })
    })
    .await;
    Closing {
        stop_reason: stop_reason.to_string(),
        error,
    }
}

/// Publishes the `idle` that frees the composer, under the session-list lock its caller holds.
/// Returns what the lifecycle event carried, or `None` for a session no longer listed.
fn announce(
    state: &SharedState,
    session_id: &str,
    entry: Option<&SessionEntry>,
    Closing { stop_reason, error }: Closing,
) -> Option<StopInput> {
    state.publish(Event::StateUpdate(StateUpdateNotification::turn_ended(
        session_id.to_string(),
        stop_reason.clone(),
        error,
    )));
    let turn = hook_payload(state, session_id, entry?, stop_reason);
    // Inline rather than spawned: `emit_lifecycle` never awaits.
    state.emit_lifecycle(Lifecycle::TurnEnded(Box::new(turn.clone())));
    Some(turn)
}

/// Read before [`end`] disarms the archive, so `armed` says what the hook can still change.
fn hook_payload(
    state: &SharedState,
    session_id: &str,
    entry: &SessionEntry,
    stop_reason: String,
) -> StopInput {
    StopInput {
        envelope: crate::hooks::envelope(state, session_id, entry),
        continuation_active: entry
            .turn
            .as_ref()
            .is_some_and(TurnControl::take_hook_chain),
        armed: entry.is_archive_armed() && stop_reason == CLEAN_STOP,
        stop_reason,
    }
}

/// ACP's spelling, read off the serde tag, so a variant a newer SDK adds
/// reaches the wire as ACP spells it.
fn stop_reason_name(reason: StopReason) -> String {
    serde_json::to_value(reason)
        .ok()
        .and_then(|value| value.as_str().map(String::from))
        .unwrap_or_else(|| "unknown".to_string())
}

/// For a turn that ended with any stop reason but `error`. Clearing on a turn *start* would
/// hide a session that fails every time it is asked.
pub(crate) async fn clear_last_error(state: &SharedState, session_id: &str) {
    if let Some(entry) = state.sessions.lock().await.get_mut(session_id) {
        entry.last_error = None;
    }
}

/// The transcript half alone, for the fold's tests, which drive `run_turn` with no session.
#[cfg(test)]
pub(crate) async fn record_ending(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
    ending: &Ending,
) {
    let closing = record(state, session_id, transcript, ending).await;
    announce(
        state,
        session_id,
        state.sessions.lock().await.get(session_id),
        closing,
    );
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use agent_client_protocol::v1::schema::StopReason;
    use serde::de::DeserializeOwned;
    use serde_json::{Value, json};
    use uniji_protocol::entry::EntryBody;
    use uniji_protocol::event::Event;
    use uniji_protocol::prompt::{PromptRequest, PromptRequestExt, TurnState};
    use uniji_protocol::request::ClientRequest;
    use uniji_protocol::session::{
        ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewSessionResponse,
        NewWorktree, OpenSessionRequest, OpenSessionResponse, SessionState,
    };

    use super::Ending;
    use crate::adapter::AdapterRunner;
    use crate::ipc::handle_request;
    use crate::state::SharedState;
    use crate::testing::{
        CancelLog, Gate, PromptLog, Wake, erroring_stub_runner, exiting_runner,
        gated_erroring_stub_runner, harness, harness_at, waking_stub_runner,
    };

    const SOON: Duration = Duration::from_secs(5);

    async fn until(what: &str, mut ready: impl AsyncFnMut() -> bool) {
        tokio::time::timeout(SOON, async {
            while !ready().await {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
    }

    async fn call<T: DeserializeOwned>(state: &Arc<SharedState>, request: ClientRequest) -> T {
        let result = handle_request(request, state).await.expect("served");
        serde_json::from_value(result).expect("decodes")
    }

    /// The stub agent; with `hold`, it keeps every prompt it is handed.
    fn stub(wake: &Wake, prompts: &PromptLog, hold: bool) -> AdapterRunner {
        let gate = hold.then(Gate::closed);
        waking_stub_runner(
            "stub",
            gate,
            CancelLog::new(),
            wake.clone(),
            prompts.clone(),
            None,
        )
    }

    /// The session's id and the one its agent minted.
    async fn open(state: &Arc<SharedState>, request: NewSessionRequest) -> (String, String) {
        let created: NewSessionResponse = call(state, ClientRequest::NewSession(request)).await;
        let id = created.session_id.to_string();
        let acp = state.sessions.lock().await[&id].acp_session_id.clone();
        (id, acp.expect("bound"))
    }

    async fn session(state: &Arc<SharedState>, adapter: &str) -> (String, String) {
        open(
            state,
            NewSessionRequest::default().with_adapter(adapter.to_string()),
        )
        .await
    }

    async fn prompt(state: &Arc<SharedState>, id: &str) {
        let request = PromptRequest::text(id.to_string(), "ping".to_string());
        call::<Value>(state, ClientRequest::Prompt(request)).await;
    }

    /// Prompts `id` and waits until the agent holds the turn.
    async fn handed(state: &Arc<SharedState>, id: &str, prompts: &PromptLog) {
        prompt(state, id).await;
        until("the agent to hold the turn", async || {
            !prompts.prompts().is_empty()
        })
        .await;
    }

    /// What a person sees once a turn is over: the row, and the error and end closing the
    /// transcript.
    #[derive(Debug, PartialEq)]
    struct Reading {
        status: SessionState,
        unread: bool,
        last_error: bool,
        needs_user: bool,
        tail: Vec<String>,
    }

    fn row(status: SessionState, unread: bool, last_error: bool, tail: &[&str]) -> Reading {
        let tail = tail.iter().map(ToString::to_string).collect();
        Reading {
            status,
            unread,
            last_error,
            needs_user: false,
            tail,
        }
    }

    async fn reading(state: &Arc<SharedState>, id: &str) -> Reading {
        let rows: ListSessionsResponse = call(
            state,
            ClientRequest::ListSessions(ListSessionsRequest::default()),
        )
        .await;
        let row = rows
            .sessions
            .into_iter()
            .find(|row| row.id == id)
            .expect("listed");
        let open = OpenSessionRequest {
            session_id: id.to_string(),
            limit: None,
        };
        let opened: OpenSessionResponse = call(state, ClientRequest::OpenSession(open)).await;
        let mut tail: Vec<String> = opened
            .transcript
            .iter()
            .rev()
            .map_while(|entry| match &entry.body {
                EntryBody::TurnEnd(end) => Some(end.stop_reason.clone()),
                EntryBody::Error(_) => Some("error entry".to_string()),
                _ => None,
            })
            .take(2)
            .collect();
        tail.reverse();
        Reading {
            status: row.status().clone(),
            unread: row.uniji.unread_since.is_some(),
            last_error: row.uniji.last_error.is_some(),
            needs_user: row.uniji.needs_user.is_some(),
            tail,
        }
    }

    async fn reads(state: &Arc<SharedState>, id: &str, expected: &Reading) {
        let settled = tokio::time::timeout(SOON, async {
            while reading(state, id).await != *expected {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        if settled.is_err() {
            assert_eq!(reading(state, id).await, *expected, "{id}");
        }
    }

    fn state_update(state: &str, stop_reason: &str) -> Value {
        json!({"sessionUpdate": "state_update", "state": state, "stopReason": stop_reason,
            "error": {"code": -32000, "message": "the agent failed"}})
    }

    #[tokio::test]
    async fn an_agent_stop_ends_both_turns_alike() {
        let wake = Wake::new();
        let (state, _events) =
            harness(vec![("stub".into(), stub(&wake, &PromptLog::new(), false))]);
        let (prompted, _) = session(&state, "stub").await;
        let (own, acp) = session(&state, "stub").await;

        prompt(&state, &prompted).await;
        wake.start(&acp).expect("the stub is up");
        wake.end(&acp).expect("the stub is up");

        let expected = row(SessionState::Idle, true, false, &["end_turn"]);
        reads(&state, &prompted, &expected).await;
        reads(&state, &own, &expected).await;
    }

    #[tokio::test]
    async fn an_agent_failure_ends_both_turns_alike() {
        let wake = Wake::new();
        let (state, _events) = harness(vec![
            ("stub".into(), stub(&wake, &PromptLog::new(), false)),
            (
                "erroring".into(),
                erroring_stub_runner("erroring", "the agent failed"),
            ),
        ]);
        let (prompted, _) = session(&state, "erroring").await;
        let (own, acp) = session(&state, "stub").await;

        prompt(&state, &prompted).await;
        wake.raw(&acp, &state_update("running", "end_turn"))
            .expect("the stub is up");
        wake.start(&acp).expect("the stub is up");
        wake.raw(&acp, &state_update("idle", "error"))
            .expect("the stub is up");

        let expected = row(SessionState::Idle, true, true, &["error entry", "error"]);
        reads(&state, &prompted, &expected).await;
        reads(&state, &own, &expected).await;
    }

    #[tokio::test]
    async fn an_adapter_exit_ends_both_turns_alike() {
        let (wake, prompts, stop) = (Wake::new(), PromptLog::new(), Gate::closed());
        let runner = exiting_runner(stub(&wake, &prompts, true), stop.clone());
        let (state, _events) = harness(vec![("stub".into(), runner)]);
        let (prompted, _) = session(&state, "stub").await;
        let (own, acp) = session(&state, "stub").await;

        handed(&state, &prompted, &prompts).await;
        wake.start(&acp).expect("the stub is up");
        reads(&state, &own, &row(SessionState::Running, false, false, &[])).await;
        stop.open();

        let expected = row(SessionState::Lost, true, true, &["error entry", "error"]);
        reads(&state, &prompted, &expected).await;
        reads(&state, &own, &expected).await;
    }

    #[tokio::test]
    async fn an_adapter_exit_with_no_turn_records_no_end() {
        let stop = Gate::closed();
        let runner = exiting_runner(stub(&Wake::new(), &PromptLog::new(), false), stop.clone());
        let (state, _events) = harness(vec![("stub".into(), runner)]);
        let (idle, _) = session(&state, "stub").await;

        stop.open();

        reads(&state, &idle, &row(SessionState::Lost, false, true, &[])).await;
    }

    /// As the tool raises it: after the transcript's last entry, so only later work overtakes it.
    async fn needs_user(state: &Arc<SharedState>, id: &str) {
        if let Some(entry) = state.sessions.lock().await.get_mut(id) {
            let after = entry
                .transcript
                .lock()
                .await
                .last()
                .map_or(0, |entry| entry.id);
            entry.attention.raise(
                crate::attention::Request::new("approve the deploy", None),
                after,
            );
        }
    }

    #[tokio::test]
    async fn a_prompted_failure_announces_its_end_before_its_row() {
        let gate = Gate::closed();
        let runner = gated_erroring_stub_runner("erroring", "the agent failed", gate.clone());
        let (state, _events) = harness(vec![("erroring".into(), runner)]);
        let (id, _) = session(&state, "erroring").await;
        prompt(&state, &id).await;
        until("the driver to take the prompt", async || {
            !state.sessions.lock().await[&id]
                .transcript
                .lock()
                .await
                .is_empty()
        })
        .await;
        needs_user(&state, &id).await;
        let mut events = state.events_tx.subscribe();

        gate.open();

        // A client learns a session went idle from a `state_update` without a stop reason.
        let first_idle = tokio::time::timeout(SOON, async {
            loop {
                if let Event::StateUpdate(update) = events.recv().await.expect("publishing").event
                    && update.session_id == id
                    && update.state == TurnState::Idle
                {
                    return update;
                }
            }
        })
        .await
        .expect("the session goes idle");
        assert!(
            first_idle.stop_reason.is_some(),
            "the session read idle before its turn ended"
        );
    }

    /// Holds the session-list lock across every yield, so the ending is stopped wherever it
    /// takes it.
    #[tokio::test]
    async fn no_row_reads_running_once_the_turns_idle_is_out() {
        let (prompts, gate) = (PromptLog::new(), Gate::closed());
        let runner = waking_stub_runner(
            "stub",
            Some(gate.clone()),
            CancelLog::new(),
            Wake::new(),
            prompts.clone(),
            None,
        );
        let (state, _events) = harness(vec![("stub".into(), runner)]);
        let (id, _) = session(&state, "stub").await;
        handed(&state, &id, &prompts).await;
        let mut events = state.events_tx.subscribe();

        gate.open();

        let status = tokio::time::timeout(SOON, async {
            loop {
                let sessions = state.sessions.lock().await;
                tokio::task::yield_now().await;
                while let Ok(sent) = events.try_recv() {
                    if sent.event.turn_end().is_some() {
                        return crate::session_view::status_of(&state, &id, &sessions[&id]);
                    }
                }
            }
        })
        .await
        .expect("the turn ends");
        assert_eq!(status, SessionState::Idle);
    }

    #[tokio::test]
    async fn an_own_turn_ending_abnormally_clears_needs_user() {
        let wake = Wake::new();
        let (state, _events) =
            harness(vec![("stub".into(), stub(&wake, &PromptLog::new(), false))]);
        let (id, acp) = session(&state, "stub").await;
        wake.raw(&acp, &state_update("running", "end_turn"))
            .expect("the stub is up");
        wake.start(&acp).expect("the stub is up");
        reads(&state, &id, &row(SessionState::Running, false, false, &[])).await;
        needs_user(&state, &id).await;

        wake.raw(&acp, &state_update("idle", "error"))
            .expect("the stub is up");

        reads(
            &state,
            &id,
            &row(SessionState::Idle, true, true, &["error entry", "error"]),
        )
        .await;
    }

    /// Fails the session while its connection still runs, as a reattach that overflowed does,
    /// so no dropped connection settles anything for the ending.
    async fn ends_its_connection(state: &Arc<SharedState>, id: &str) {
        let generation = state.sessions.lock().await[id].generation;
        crate::adapter::fail_adapter_sessions(state, "stub", generation, "overflowed").await;
    }

    #[tokio::test]
    async fn an_adapter_exit_resolves_the_turns_asks() {
        let (wake, prompts) = (Wake::new(), PromptLog::new());
        let (state, _events) = harness(vec![("stub".into(), stub(&wake, &prompts, true))]);
        let (id, acp) = session(&state, "stub").await;
        handed(&state, &id, &prompts).await;
        wake.ask_permission(&acp).expect("the stub is up");
        until("the ask", async || {
            state.asks.permissions.has_pending_for(&id, None)
        })
        .await;

        ends_its_connection(&state, &id).await;

        assert!(
            !state.asks.permissions.has_pending_for(&id, None),
            "the turn's ask is still pending"
        );
    }

    fn git(dir: &std::path::Path, args: &[&str]) {
        let status = crate::testing::fixture_git(dir)
            .args(args)
            .status()
            .expect("git runs");
        assert!(status.success(), "git {args:?}");
    }

    #[tokio::test]
    async fn an_adapter_exit_reads_the_branch() {
        let tmp = tempfile::tempdir().expect("temp dir");
        let root = tmp.path().join("project");
        std::fs::create_dir(&root).expect("the repo dir");
        git(&root, &["init", "-q"]);
        git(&root, &["commit", "-q", "--allow-empty", "-m", "c"]);
        let prompts = PromptLog::new();
        let runner = stub(&Wake::new(), &prompts, true);
        let (state, _events) = harness_at(
            tmp.path().join("data/sessions"),
            vec![("stub".into(), runner)],
        );
        let request = NewSessionRequest {
            cwd: Some(root),
            ..NewSessionRequest::default()
        }
        .with_adapter("stub".to_string())
        .with_worktree(NewWorktree {});
        let (id, _) = open(&state, request).await;
        handed(&state, &id, &prompts).await;
        let tree = state.sessions.lock().await[&id]
            .worktree
            .as_ref()
            .map(|tree| tree.path.clone());
        git(
            &tree.expect("a managed worktree"),
            &["branch", "-m", "feat/x"],
        );

        ends_its_connection(&state, &id).await;

        let sessions = state.sessions.lock().await;
        let seen = sessions[&id]
            .worktree
            .as_ref()
            .and_then(|tree| tree.last_seen_branch.as_deref());
        assert_eq!(seen, Some("feat/x"));
    }

    #[tokio::test]
    async fn an_adapter_exit_during_compaction_leaves_the_session_unread() {
        let prompts = PromptLog::new();
        let (state, _events) = harness(vec![("stub".into(), stub(&Wake::new(), &prompts, true))]);
        let (id, _) = session(&state, "stub").await;
        handed(&state, &id, &prompts).await;
        if let Some(turn) = &state.sessions.lock().await[&id].turn {
            turn.set_upkeep(Some("compaction-1".to_string()));
        }

        ends_its_connection(&state, &id).await;

        assert!(reading(&state, &id).await.unread);
    }

    /// Ends the agent's own turn after its adapter's exit ended it, answering how many turn
    /// ends the transcript holds.
    async fn ends_after_the_exit(answered: bool) -> usize {
        let (state, _events) = harness(vec![(
            "stub".into(),
            stub(&Wake::new(), &PromptLog::new(), false),
        )]);
        let (id, _) = session(&state, "stub").await;
        let (transcript, turns) = {
            let sessions = state.sessions.lock().await;
            (
                Arc::clone(&sessions[&id].transcript),
                sessions[&id].turn.clone().expect("bound"),
            )
        };
        turns.agent_started_alone();
        ends_its_connection(&state, &id).await;
        if answered {
            turns.answered();
        }

        let ending = Ending::Stopped(StopReason::EndTurn);
        super::end(&state, &id, &transcript, &turns, ending, || {}).await;

        let held = transcript.lock().await;
        held.iter()
            .filter(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
            .count()
    }

    #[tokio::test]
    async fn a_turn_its_adapter_exit_already_ended_is_not_ended_again() {
        assert_eq!(ends_after_the_exit(false).await, 1);
    }

    /// The prompt's answer can mark the turn ending after the exit already took it.
    #[tokio::test]
    async fn a_turn_answered_after_its_adapter_exit_is_not_ended_again() {
        assert_eq!(ends_after_the_exit(true).await, 1);
    }

    /// Swept while the exit still holds the session list, before a prompt can bind a new
    /// agent whose own ask a later sweep would take.
    #[tokio::test]
    async fn an_adapter_exit_resolves_the_turns_asks_before_releasing_the_session() {
        let (wake, prompts) = (Wake::new(), PromptLog::new());
        let (state, _events) = harness(vec![("stub".into(), stub(&wake, &prompts, true))]);
        let (id, acp) = session(&state, "stub").await;
        handed(&state, &id, &prompts).await;
        wake.ask_permission(&acp).expect("the stub is up");
        until("the ask", async || {
            state.asks.permissions.has_pending_for(&id, None)
        })
        .await;
        let held = state.stalls.publish.arm(&id);

        let ending = tokio::spawn({
            let (state, id) = (Arc::clone(&state), id.clone());
            async move { ends_its_connection(&state, &id).await }
        });
        held.reached().await;
        let pending = state.asks.permissions.has_pending_for(&id, None);
        held.release();
        ending.await.expect("the exit ends");

        assert!(
            !pending,
            "the ask was still pending once the session was released"
        );
    }
}
