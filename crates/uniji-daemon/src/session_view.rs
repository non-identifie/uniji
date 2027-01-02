//! A session's row in the session list, as `list_sessions` answers it and every
//! transition publishes it.

use std::sync::Arc;

use uniji_protocol::event::Event;
use uniji_protocol::session::{
    Checkout, ExplainCapability, ForkCapability, ForkHistory, RewindCapability, RewindMode,
    SessionChangedNotification, SessionId, SessionInfo, SessionInfoCapabilities, SessionInfoMeta,
    SessionMark, SessionState,
};
use uniji_server::rfc3339_from_millis;

use crate::state::{SessionEntry, SharedState, TurnControl};

/// How long a session label may be. Long enough for a sentence naming what the
/// session is about, bounded so a client that keeps renaming cannot grow every
/// `list_sessions` response without limit.
pub(crate) const LABEL_LIMIT: usize = 200;

/// A session's status, derived from live daemon state on every read.
///
/// `errored` first, for the reason it always was: an adapter that has gone is
/// not working and is not blocked, whatever the turn counter and the permission
/// registry still say. Both outlive the process they describe. A permission
/// raised by an adapter that has since died is not a question anyone can
/// answer, so it outranks `blocked` too.
///
/// Unboundness second, and it is the fact this function was previously unable
/// to report at all: a session with no agent behind it reported `idle`, which
/// is what a live session waiting for a prompt reports.
///
/// `last_error` is deliberately **not** consulted. A session whose turns are
/// failing is bound and idle, and saying so is honest; that it cannot currently
/// succeed is reported beside its status, not folded into it.
pub(crate) fn status_of(
    state: &Arc<SharedState>,
    id: &SessionId,
    entry: &SessionEntry,
) -> SessionState {
    if entry.errored {
        return SessionState::Lost;
    }
    if state.drains.holds(id) {
        return SessionState::Running;
    }
    if entry.live_prompt_tx().is_none() {
        return SessionState::Asleep;
    }
    uniji_server::state::bound_status(
        state.blocks_turn(id),
        entry.turn.as_ref().is_some_and(TurnControl::is_running),
    )
}

/// Builds the session list's row for one session, from live daemon state.
///
/// **The one place a [`SessionInfo`] is built from a [`SessionEntry`].**
/// `list_sessions` and [`publish_session_changed`] both call this rather than
/// each assembling their own literal — if the snapshot and the push built a row
/// differently, they could disagree, and a client would have no way to tell
/// which one is right.
///
/// **Two fields are a deliberate exception to "a pushed row is complete":
/// `last_activity_at` and `headline`.** Both move with every recorded entry —
/// a streamed chunk included — and publishing on that cadence would flood the
/// `sessions` topic, so nothing does. A pushed row's pair can therefore lag the
/// session's real last activity until the next session list publish (a turn ending,
/// a rename, and so on). Every other field here is current as of the moment
/// this ran; these two are current only as of the last transition that
/// happened to publish.
///
/// **Takes this session's transcript lock**, second after the session list the
/// caller holds — the global order [`crate::session_file::record_entry`]
/// documents — so a caller must not already hold it.
pub(crate) async fn summary_of(
    state: &Arc<SharedState>,
    id: &SessionId,
    entry: &SessionEntry,
) -> SessionInfo {
    let headline = entry.transcript.headline().await;
    let status = status_of(state, id, entry);
    let mut capabilities = if status.is_bound() {
        let mut capabilities = SessionInfoCapabilities::bound(entry.steer_handle.is_some());
        capabilities.fork = entry.forks.then(|| ForkCapability {
            history: vec![ForkHistory::Verbatim],
            side_chat: !entry.is_a_side_chat(),
        });
        capabilities.rewind = entry.forks.then(|| RewindCapability {
            modes: if entry.worktree.is_some() {
                vec![
                    RewindMode::Conversation,
                    RewindMode::Files,
                    RewindMode::Both,
                ]
            } else {
                vec![RewindMode::Conversation]
            },
            during_turn: uniji_protocol::session::RewindDuringTurn::Stop,
        });
        state
            .fixtures
            .advertise(&mut capabilities, entry.is_a_side_chat());
        capabilities
    } else {
        SessionInfoCapabilities::default()
    };
    capabilities.explain =
        crate::explain::serving_agent(state, entry).map(|_| ExplainCapability::default());
    let mut row = SessionInfo {
        id: id.clone(),
        title: entry.label.clone(),
        cwd: entry.cwd.clone(),
        updated_at: entry.last_activity_at.map(rfc3339_from_millis),
        additional_directories: entry.client_setup.additional_directories.clone(),
        archived: Some(entry.archived_at.is_some()),
        uniji: SessionInfoMeta {
            adapter: entry.adapter.clone(),
            created_at: entry.created_at,
            state: Some(status),
            last_error: entry.last_error.clone(),
            headline,
            capabilities,
            prompt_capabilities: Box::new(entry.prompt_capabilities.clone().unwrap_or_default()),
            archived_at: entry.archived_at,
            usage: entry.usage.clone(),
            account: None,
            settings: Some(settings_of(&entry.config)),
            checkout: Checkout::of(
                entry
                    .worktree
                    .as_ref()
                    .map(crate::worktree::ManagedWorktree::checkout),
                entry.repo.clone(),
            ),
            last_prompt_at: entry.last_prompt_at,
            turn_started_at: None,
            agent_session_id: entry.acp_session_id.clone(),
            background: entry.async_tasks.background(),
            background_paused: entry.async_tasks.paused(),
            unread_since: entry.unread_since,
            mark: entry.mark.clone(),
            needs_user: uniji_server::state::needs_user(
                entry.attention.reason().map(str::to_string),
                state.has_background_ask(id),
            ),
            attention: entry.attention.on_row(),
            pending_archive: entry.pending_archive.clone(),
            unattended: entry.unattended,
            parent: entry.parent.clone(),
            origin: entry.origin.clone().map(Box::new),
            subagent: false,
            side_chat: entry.side_chat(),
        },
        extensions: serde_json::Map::new(),
    };
    state.extensions.add_row_keys(&mut row);
    if entry.scripted {
        uniji_protocol::daemon::mark_scripted(&mut row);
    }
    row
}

/// Labelled as `session/options` presents them, as `uniji_server::model_config::readings` does.
pub(crate) fn settings_of(
    config: &crate::config::SessionConfig,
) -> Vec<uniji_protocol::session::SettingReading> {
    uniji_protocol::session_options::readings(&config.presented())
}

/// Publishes this session's row as it now stands.
///
/// Called at every transition a session list row can show, so a client never has to
/// derive one. Re-reads the entry rather than taking a summary argument: the
/// caller has usually just mutated the session under a lock it has since
/// dropped, and the summary a reader wants is the one that is true now.
///
/// **Takes the session-list lock, and holds it across the send.** Every
/// caller must not already hold it — see the lock order documented on
/// [`SharedState::sessions`] — and must not hold any one session's transcript
/// lock either, since that lock is taken second in the order this daemon
/// observes throughout.
///
/// **Building the summary and publishing it are one critical section**: taken
/// separately, two publishers of the same session can
/// interleave — one reads `Working`, the other reads `Idle`, and whichever
/// publishes *second* wins the sequence number regardless of which read
/// happened first. A client applying `session_changed` in sequence order (
/// `sessions[s.id] = s`) would then hold the stale value permanently, with
/// nothing to correct it — exactly the failure mode a whole-summary push
/// exists to rule out. Safe to hold across: [`SharedState::publish`] never
/// awaits, and the sequence number it assigns is a bare `fetch_add`.
///
/// Silently does nothing for a session that has since vanished: a caller
/// racing a session's removal has nothing left to tell anyone about.
pub(crate) async fn publish_session_changed(state: &Arc<SharedState>, id: &SessionId) {
    let sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get(id) else {
        return;
    };
    let summary = summary_of(state, id, entry).await;
    observe_for_push(state, &summary, entry);
    // Test-only seam (`crate::stall::Stalls::publish`), between the read and the send with
    // `sessions` still held, to force the interleaving under test.
    #[cfg(test)]
    state.stalls.publish.wait(id).await;
    state.publish(Event::SessionChanged(SessionChangedNotification {
        session: summary,
    }));
    crate::subagent_sessions::publish_children_locked(state, &sessions, id).await;
}

/// A daemon going down takes its adapters with it, and that is not a session
/// being lost.
fn observe_for_push(state: &SharedState, summary: &SessionInfo, entry: &SessionEntry) {
    if state.shutdown.is_triggered() {
        return;
    }
    let oldest = state.asks.oldest_for(&summary.id);
    state.push.observe(crate::push::Observation {
        session_id: summary.id.clone(),
        status: summary.status().clone(),
        upkeep: entry.turn.as_ref().is_some_and(TurnControl::is_upkeep),
        background_open: summary.uniji.background.is_some(),
        failed: summary.uniji.last_error.is_some(),
        set_aside: summary.uniji.mark == SessionMark::SetAside,
        notify: entry.notify,
        unattended: entry.unattended,
        needs_user: summary.uniji.needs_user.clone(),
        silenced: entry.attention.is_silenced(),
        last_prompt_at: summary.uniji.last_prompt_at,
        oldest_ask: oldest.as_ref().map(|(arrival, _)| *arrival),
        said: crate::push::Said {
            title: summary.title.clone(),
            headline: summary.uniji.headline.clone(),
            last_error: summary.uniji.last_error.clone(),
            ask: crate::push::waits_on(summary, oldest.as_ref().map(|(_, ask)| ask)),
        },
    });
}
