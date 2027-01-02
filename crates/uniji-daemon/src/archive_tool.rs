//! An agent archiving its own session: the tool's call arms the session, and
//! the turn's end fires it. Arming is described in the daemon-hooks design page.

use std::collections::HashMap;
use std::sync::Arc;

use agent_client_protocol::v1::schema::StopReason;
use serde_json::Value;
use uniji_config::{ArchiveOrigin, PreArchiveInput};
use uniji_protocol::{
    RpcError,
    archive::{archive_checking, forced_archive, is_forced_archive},
    prompt::{PromptRequest, PromptRequestExt},
    session::{
        ArchiveSessionRequest, DisarmArchiveRequest, DisarmArchiveResponse, PendingArchive,
        SessionId, UnarchiveSessionRequest,
    },
};

use crate::hooks::Verdict;
use crate::ipc::{Origin, Revive, accept_uploaded_prompt, archive, encode_result, unarchive};
use crate::recording::Recording;
use crate::session_file::record_archive_armed;
use crate::session_view::publish_session_changed;
use crate::side_chat_tie::tied_to;
use crate::state::{SessionEntry, SharedState, TurnControl};
use uniji_protocol::daemon::{ArchiveSelfOutcome, ArchiveSelfRequest, ArchiveSelfResponse};

pub(crate) fn session_gone() -> RpcError {
    RpcError::invalid_params("this session is gone")
}

pub(crate) fn token_session(state: &SharedState, token: &str) -> Result<SessionId, RpcError> {
    state
        .extensions
        .session_tokens()
        .session(token)
        .ok_or_else(session_gone)
}

/// Who is archiving, and what they said, for the guards of `PreArchive`.
struct Asked {
    origin: ArchiveOrigin,
    caller: Option<SessionId>,
    note: Option<String>,
    force: bool,
}

/// What a client shows beside its offer to force an archive the agent was asked to check.
const ALREADY_CHECKED: &str =
    "The agent was already asked to check this session, and it is still open.";

/// How a session's archive was asked for, and what came of asking.
#[derive(Clone, Copy, Debug, Default)]
pub struct ArchiveTerms {
    /// It skips the guards of the session's side chats too.
    forced: bool,
    /// Only the parent's archive asked for it, so it ends with the tie.
    follows_parent: bool,
    /// The agent was sent a check since the last message or archive, so none is sent again.
    check_sent: bool,
}

impl ArchiveTerms {
    pub(crate) fn forget_check(&mut self) {
        self.check_sent = false;
    }
}

enum Gate {
    /// Nothing guards the archive, or the guards let it through.
    Open { guarded: bool },
    /// Guards asked whoever is archiving to check first, with this text.
    Check(String),
}

/// A refusal is the error; a forced archive, an archived session and a daemon with no guard
/// declared are open and unguarded.
async fn gate(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    asked: &Asked,
) -> Result<Gate, RpcError> {
    if asked.force || !state.hooks.guards_archive() {
        return Ok(Gate::Open { guarded: false });
    }
    let running_ask = {
        let sessions = state.sessions.lock().await;
        let entry = sessions
            .get(session_id)
            .ok_or_else(|| RpcError::unknown_session(session_id))?;
        (entry.archived_at.is_none()).then(|| PreArchiveInput {
            envelope: crate::hooks::envelope(state, session_id, entry),
            worktree: entry
                .worktree
                .as_ref()
                .map(|tree| tree.path.to_string_lossy().into_owned()),
            origin: asked.origin,
            caller: asked.caller.clone(),
            note: asked.note.clone(),
            running: entry.turn.as_ref().is_some_and(TurnControl::is_running),
            background_tasks: entry.async_tasks.background().unwrap_or(0),
        })
    };
    let Some(ask) = running_ask else {
        return Ok(Gate::Open { guarded: false });
    };
    match state.hooks.archive_before(state, &ask).await {
        Verdict::Allow => Ok(Gate::Open { guarded: true }),
        Verdict::Hold { detail, hook } => Err(RpcError::archive_held(&detail, Some(&hook))),
        Verdict::Check(text) => Ok(Gate::Check(text)),
    }
}

/// `session/archive` as a person's client sends it. With a guard declared and the session's
/// turn running, an allowed archive arms rather than cancelling the turn, since a check
/// cannot run during a cancel. A `continue` answer is a turn on the session, unless an archive
/// already pends there: a second check would disarm it. Once a check has ended with the session
/// open, the archive is held instead, so a client can offer to force it.
pub(crate) async fn archive_asked(
    params: ArchiveSessionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    if let Some(entry) = (state.sessions.lock().await).get_mut(&*params.session_id.0) {
        entry.archive_terms.follows_parent = false;
    }
    archive_as_a_person(params, state).await
}

async fn archive_as_a_person(
    params: ArchiveSessionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.to_string();
    crate::subagent_sessions::refuse(state, &session_id, "archive")?;
    let asked = Asked {
        origin: ArchiveOrigin::Client,
        caller: None,
        note: None,
        force: is_forced_archive(&params),
    };
    match gate(state, &session_id, &asked).await? {
        Gate::Open { guarded: false } => {
            let answer = archive(params, state).await?;
            archive_side_chats(&session_id, asked.force, None, state).await;
            Ok(answer)
        }
        Gate::Open { guarded: true } => {
            if arm_or_archive(&session_id, false, state).await? == ArchiveSelfOutcome::Armed {
                return encode_result(&archive_checking());
            }
            archive_side_chats(&session_id, false, None, state).await;
            encode_result(&uniji_protocol::session::ArchiveSessionResponse::new())
        }
        Gate::Check(_) if has_pending_archive(state, &session_id).await => {
            encode_result(&archive_checking())
        }
        Gate::Check(_) if !claim_check(state, &session_id).await => {
            Err(RpcError::archive_held(ALREADY_CHECKED, None))
        }
        Gate::Check(text) => {
            let uploader = session_id.clone();
            let handed = framed_check(&text);
            let check = PromptRequest::text(uploader.clone(), handed.clone());
            drop(
                accept_uploaded_prompt(
                    check,
                    &uploader,
                    None,
                    Recording::default()
                        .by_a_hook("Archive check".to_string())
                        .reworded(handed, text),
                    Revive::No,
                    Origin::Check,
                    state,
                )
                .await?,
            );
            encode_result(&archive_checking())
        }
    }
}

/// Archives the side chats tied to a parent that was just archived, each as a person archiving it
/// would, so one its guards hold stays open. `caller` is the session whose turn asked for it.
async fn archive_side_chats(
    parent: &str,
    force: bool,
    caller: Option<&str>,
    state: &Arc<SharedState>,
) {
    let side_chats: Vec<_> = {
        let sessions = state.sessions.lock().await;
        if !is_archived(&sessions, parent) {
            return;
        }
        tied_to(&sessions, parent)
            .filter(|(_, chat)| chat.archived_at.is_none())
            .map(|(id, _)| id.clone())
            .collect()
    };
    // Spawned, so a client that disconnects does not leave some of them behind.
    let archiving = side_chats.into_iter().map(|side_chat| {
        let calling = caller == Some(side_chat.as_str());
        tokio::spawn(archive_side_chat(
            side_chat,
            parent.to_string(),
            force,
            calling,
            state.clone(),
        ))
    });
    futures::future::join_all(archiving).await;
}

/// Boxed because [`archive_as_a_person`] archives a session's side chats in turn.
fn archive_side_chat(
    side_chat: SessionId,
    parent: SessionId,
    force: bool,
    calling: bool,
    state: Arc<SharedState>,
) -> futures::future::BoxFuture<'static, ()> {
    Box::pin(async move {
        if !follow_the_parent(&side_chat, &parent, &state).await {
            return;
        }
        // An unguarded archive would cancel the very turn that asked for it.
        let archived = if calling && (force || !state.hooks.guards_archive()) {
            arm_or_archive(&side_chat, force, &state).await.map(drop)
        } else {
            let params = ArchiveSessionRequest::new(side_chat.clone());
            let params = if force {
                forced_archive(params)
            } else {
                params
            };
            archive_as_a_person(params, &state).await.map(drop)
        };
        if let Err(error) = archived {
            tracing::warn!(%parent, %side_chat, ?error, "a side chat stays open as its parent is archived");
            return;
        }
        restore_if_left_behind(&side_chat, &parent, &state).await;
    })
}

/// Notes whose archive this is, unless one of the side chat's own already pends. Answers whether
/// the side chat is still tied, since its turn in the cascade can come after a detach.
async fn follow_the_parent(side_chat: &str, parent: &str, state: &SharedState) -> bool {
    let mut sessions = state.sessions.lock().await;
    if !tied_to(&sessions, parent).any(|(id, _)| id == side_chat) {
        return false;
    }
    if let Some(entry) = sessions.get_mut(side_chat)
        && entry.pending_archive.is_none()
    {
        entry.archive_terms.follows_parent = true;
    }
    true
}

/// Ends the armed archive of a side chat being detached, when only its parent's asked for it.
/// Called under the lock that ends the tie; the caller publishes the row.
pub(crate) async fn stop_following(
    state: &SharedState,
    session_id: &str,
    entry: &mut SessionEntry,
) {
    if entry.is_archive_armed() && entry.archive_terms.follows_parent {
        entry.pending_archive = None;
        record_archive_armed(state, session_id, false).await;
    }
}

/// Its guards can take longer than its parent stays archived, or its tie lasts.
async fn restore_if_left_behind(side_chat: &SessionId, parent: &str, state: &Arc<SharedState>) {
    let left_behind = {
        let sessions = state.sessions.lock().await;
        let follows = is_archived(&sessions, parent)
            && tied_to(&sessions, parent).any(|(id, _)| id == side_chat);
        is_archived(&sessions, side_chat) && !follows
    };
    if left_behind
        && let Err(error) = unarchive(UnarchiveSessionRequest::new(side_chat.clone()), state).await
    {
        tracing::warn!(%parent, %side_chat, ?error, "a side chat stays archived without its parent");
    }
}

fn is_archived(sessions: &HashMap<SessionId, SessionEntry>, session_id: &str) -> bool {
    sessions
        .get(session_id)
        .is_some_and(|entry| entry.archived_at.is_some())
}

async fn has_pending_archive(state: &SharedState, session_id: &str) -> bool {
    let sessions = state.sessions.lock().await;
    sessions
        .get(session_id)
        .is_some_and(|entry| entry.pending_archive.is_some())
}

/// Answers whether the agent is still to be sent a check. Claimed before the prompt is sent, so an
/// agent that cannot be reached does not trap its session.
async fn claim_check(state: &SharedState, session_id: &str) -> bool {
    let mut sessions = state.sessions.lock().await;
    sessions
        .get_mut(session_id)
        .is_none_or(|entry| !std::mem::replace(&mut entry.archive_terms.check_sent, true))
}

pub(crate) async fn forget_check(state: &SharedState, session_id: &str) {
    if let Some(entry) = state.sessions.lock().await.get_mut(session_id) {
        entry.archive_terms.forget_check();
    }
}

/// A guard's `continue` reason as the session's agent reads it after a swipe.
fn framed_check(text: &str) -> String {
    format!(
        "The user asked to archive this session, and their check asks first:\n\n\
         {text}\n\nOnce it is done, call archive_session with a note saying what you found, \
         or say why this session should stay."
    )
}

/// What `archive_session` asks, answered. A guard's `continue` reason comes back as the
/// result, for the agent to act on and call again.
pub(crate) async fn arm(
    params: ArchiveSelfRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = token_session(state, &params.token)?;
    let other = params.session_id.filter(|other| *other != session_id);
    let asked = Asked {
        origin: if other.is_some() {
            ArchiveOrigin::Agent
        } else {
            ArchiveOrigin::Tool
        },
        caller: other.is_some().then(|| session_id.clone()),
        note: params.note,
        force: params.force.unwrap_or(false),
    };
    let target = other.clone().unwrap_or_else(|| session_id.clone());
    if other.is_none() {
        note_its_own_archive(state, &session_id).await;
    }
    if let Some(other) = &other {
        crate::subagent_sessions::refuse(state, other, "archive")?;
    }
    let gated = gate(state, &target, &asked).await?;
    if let Gate::Check(text) = gated {
        if other.is_none() {
            mark_checking(state, &session_id).await;
            publish_session_changed(state, &session_id).await;
        }
        return encode_result(&ArchiveSelfResponse {
            outcome: ArchiveSelfOutcome::Checking,
            prompt: Some(text),
        });
    }
    if let Some(other) = other {
        tracing::info!(%session_id, %other, "archive of another session called");
        crate::finish_notice::disarm_for(state, &other, &session_id).await;
        archive(ArchiveSessionRequest::new(other.clone()), state).await?;
        archive_side_chats(&other, asked.force, Some(&session_id), state).await;
        return encode_result(&ArchiveSelfResponse {
            outcome: ArchiveSelfOutcome::Archived,
            prompt: None,
        });
    }
    tracing::info!(%session_id, "archive called");
    let outcome = arm_or_archive(&session_id, asked.force, state).await?;
    if outcome == ArchiveSelfOutcome::Archived {
        archive_side_chats(&session_id, asked.force, None, state).await;
    }
    encode_result(&ArchiveSelfResponse {
        outcome,
        prompt: None,
    })
}

/// An agent that calls for its own archive while it checks first answers whoever asked for the
/// check, so the terms stay theirs.
async fn note_its_own_archive(state: &SharedState, session_id: &str) {
    if let Some(entry) = state.sessions.lock().await.get_mut(session_id)
        && entry.pending_archive != Some(PendingArchive::Checking)
    {
        entry.archive_terms.follows_parent = false;
    }
}

/// Arms a session whose turn is running, since the caller may be that turn and archiving now
/// would cancel it. A prompt still in its `UserPromptSubmit` hooks counts as a turn once they
/// let it through, so the archive waits behind it, and the prompt arms the session as it is
/// accepted ([`arm_for_waiting`]).
async fn arm_or_archive(
    session_id: &SessionId,
    force: bool,
    state: &Arc<SharedState>,
) -> Result<ArchiveSelfOutcome, RpcError> {
    let admission = {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(session_id).ok_or_else(session_gone)?;
        entry.archive_terms.forced = force;
        entry.admission.clone()
    };
    let (_waiting, arm) = {
        let _admission = admission.write().await;
        if arm_if_running(session_id, state).await? {
            return Ok(ArchiveSelfOutcome::Armed);
        }
        if !state.hooks.holds_a_prompt(session_id) {
            return archive_now(session_id, state).await;
        }
        let waiting = state.hooks.mark_waiting_archive(session_id);
        (waiting, last_arm(state, session_id).await?)
    };
    // Admission is let go first: the prompt ahead in the line needs it.
    let _place = state.hooks.line_up(session_id).await;
    let _admission = admission.write().await;
    if last_arm(state, session_id).await? != arm || arm_if_running(session_id, state).await? {
        return Ok(ArchiveSelfOutcome::Armed);
    }
    archive_now(session_id, state).await
}

async fn archive_now(
    session_id: &SessionId,
    state: &Arc<SharedState>,
) -> Result<ArchiveSelfOutcome, RpcError> {
    archive(ArchiveSessionRequest::new(session_id.clone()), state).await?;
    Ok(ArchiveSelfOutcome::Archived)
}

async fn last_arm(state: &SharedState, session_id: &SessionId) -> Result<u64, RpcError> {
    let sessions = state.sessions.lock().await;
    let entry = sessions.get(session_id).ok_or_else(session_gone)?;
    Ok(entry.archive_arm)
}

/// Arms a session an archive waits on, as a prompt it waits behind is accepted. Called before
/// the prompt is sent, so its turn's end settles the arm however soon it comes.
pub(crate) async fn arm_for_waiting(state: &Arc<SharedState>, session_id: &SessionId) {
    if state.hooks.has_waiting_archive(session_id)
        && let Err(error) = arm_if_running(session_id, state).await
    {
        tracing::warn!(%session_id, ?error, "the waiting archive did not arm");
    }
}

/// Called with admission held, so no prompt raises the count between this and what follows.
async fn arm_if_running(
    session_id: &SessionId,
    state: &Arc<SharedState>,
) -> Result<bool, RpcError> {
    // Checked under the lock a turn's end lowers the count under, so the end sees this arm.
    let armed = {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(session_id).ok_or_else(session_gone)?;
        let running = entry.turn.as_ref().is_some_and(TurnControl::is_running);
        if running {
            entry.pending_archive = Some(PendingArchive::Armed);
            entry.archive_arm += 1;
            record_archive_armed(state, session_id, true).await;
        }
        running
    };
    if armed {
        publish_session_changed(state, session_id).await;
    }
    Ok(armed)
}

/// Marks a session whose agent checks before an archive, which its turn's end clears. The
/// caller publishes the row.
pub(crate) async fn mark_checking(state: &SharedState, session_id: &str) {
    let mut sessions = state.sessions.lock().await;
    if let Some(entry) = sessions.get_mut(session_id)
        && entry.turn.as_ref().is_some_and(TurnControl::is_running)
        && !entry.is_archive_armed()
    {
        entry.pending_archive = Some(PendingArchive::Checking);
    }
}

/// Ends whatever archive the session's turn was to settle, and answers it. The caller
/// publishes the row.
pub(crate) async fn disarm(state: &SharedState, session_id: &str) -> Option<PendingArchive> {
    let mut sessions = state.sessions.lock().await;
    let pending = sessions.get_mut(session_id)?.pending_archive.take();
    if pending == Some(PendingArchive::Armed) {
        record_archive_armed(state, session_id, false).await;
    }
    pending
}

/// The arm the session stands under, for [`fire`] to settle and no other.
pub(crate) async fn standing_arm(state: &SharedState, session_id: &str) -> Option<u64> {
    let sessions = state.sessions.lock().await;
    sessions
        .get(session_id)
        .filter(|entry| entry.is_archive_armed())
        .map(|entry| entry.archive_arm)
}

/// Answers whether the session was armed, and leaves a check as it is.
pub(crate) async fn take_arm(state: &SharedState, session_id: &str) -> bool {
    let mut sessions = state.sessions.lock().await;
    let Some(entry) = sessions
        .get_mut(session_id)
        .filter(|entry| entry.is_archive_armed())
    else {
        return false;
    };
    entry.pending_archive = None;
    record_archive_armed(state, session_id, false).await;
    true
}

/// A person keeping an armed session. A check is left to the turn that runs it, which can
/// still arm. Specified in the session-setup protocol page, § Keeping an armed session.
pub(crate) async fn keep(
    params: DisarmArchiveRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = &params.session_id;
    if state.subagents.holds(session_id) {
        return encode_result(&DisarmArchiveResponse::default());
    }
    let kept = {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions
            .get_mut(session_id)
            .ok_or_else(|| RpcError::unknown_session(session_id))?;
        let armed = entry.is_archive_armed();
        if armed {
            if !record_archive_armed(state, session_id, false).await {
                return Err(RpcError::internal_error("the change could not be saved"));
            }
            entry.pending_archive = None;
        }
        armed
    };
    if kept {
        tracing::info!(%session_id, "a person kept an armed session");
        publish_session_changed(state, session_id).await;
    }
    encode_result(&DisarmArchiveResponse::default())
}

#[must_use]
pub(crate) fn ends_normally(stop_reason: StopReason) -> bool {
    stop_reason == StopReason::EndTurn
}

/// Spawned because the caller is the task driving the turns, which the archive
/// ends and must not wait on.
pub(crate) fn fire(state: &Arc<SharedState>, session_id: &SessionId, arm: u64) {
    let state = state.clone();
    let session_id = session_id.clone();
    tokio::spawn(async move {
        archive_unless_prompted(&state, &session_id, arm).await;
    });
}

/// Admission is shut from the check through the archive, so a prompt either
/// raises the count first and keeps the session, or waits for the archive. The arm is
/// taken under it too, so a rewind already admitted disarms first. A prompt still in its
/// `UserPromptSubmit` hooks is not admitted yet, so the archive lines up behind it.
async fn archive_unless_prompted(state: &Arc<SharedState>, session_id: &SessionId, arm: u64) {
    let place = state.hooks.line_up(session_id).await;
    let admission = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return;
        };
        entry.admission.clone()
    };
    let admitted = admission.write().await;
    let (turn, forced, tie_ended) = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions
            .get_mut(session_id)
            .filter(|entry| entry.is_archive_armed() && entry.archive_arm == arm)
        else {
            return;
        };
        entry.pending_archive = None;
        record_archive_armed(state, session_id, false).await;
        let ArchiveTerms {
            forced,
            follows_parent,
            ..
        } = entry.archive_terms;
        let tie_ended = follows_parent && entry.side_chat().is_none();
        (entry.turn.clone(), forced, tie_ended)
    };
    if turn.is_some_and(|turn| turn.is_running()) {
        tracing::info!(%session_id, "a prompt arrived as the turn ended; keeping the session");
        publish_session_changed(state, session_id).await;
        return;
    }
    if tie_ended {
        tracing::info!(%session_id, "detached since its parent was archived; keeping the session");
        publish_session_changed(state, session_id).await;
        return;
    }
    let params = ArchiveSessionRequest::new(session_id.clone());
    if let Err(error) = archive(params, state).await {
        tracing::warn!(%session_id, ?error, "the armed archive did not land");
        return;
    }
    drop((admitted, place));
    archive_side_chats(session_id, forced, None, state).await;
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use uniji_protocol::prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt};

    use super::*;
    use crate::proxy::TraceLog;
    use crate::testing::requests::{prompted, started};
    use crate::testing::{Gate, harness, stub_runner};

    #[tokio::test]
    async fn a_prompt_admitted_after_the_turn_settled_keeps_the_session() {
        let gate = Gate::closed();
        let (state, _events) = harness(vec![(
            "claude".to_string(),
            stub_runner(
                "acp",
                Some(gate.clone()),
                TraceLog::new(),
                Arc::new(AtomicUsize::new(0)),
            ),
        )]);
        let session_id = started(&state, None).await;
        prompted(&state, &session_id, "just in time").await;
        if let Some(entry) = state.sessions.lock().await.get_mut(&session_id) {
            entry.pending_archive = Some(PendingArchive::Armed);
        }

        archive_unless_prompted(&state, &session_id, 0).await;

        let archived_at = state.sessions.lock().await[&session_id].archived_at;
        assert_eq!(archived_at, None);
        gate.open();
    }

    #[tokio::test]
    async fn a_disarm_before_the_armed_archive_is_admitted_keeps_the_session() {
        let (state, _events) = harness(vec![(
            "claude".to_string(),
            stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
        )]);
        let session_id = started(&state, None).await;
        let admission = {
            let mut sessions = state.sessions.lock().await;
            let entry = sessions.get_mut(&session_id).expect("listed");
            entry.pending_archive = Some(PendingArchive::Armed);
            entry.admission.clone()
        };
        let rewinding = admission.write().await;

        let archiving = archive_unless_prompted(&state, &session_id, 0);
        let disarming = async {
            tokio::task::yield_now().await;
            assert!(take_arm(&state, &session_id).await);
            drop(rewinding);
        };
        tokio::join!(archiving, disarming);

        let archived_at = state.sessions.lock().await[&session_id].archived_at;
        assert_eq!(archived_at, None);
    }

    #[tokio::test]
    async fn an_archive_scheduled_for_one_arm_leaves_a_later_one_standing() {
        let (state, _events) = harness(vec![(
            "claude".to_string(),
            stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
        )]);
        let session_id = started(&state, None).await;
        if let Some(entry) = state.sessions.lock().await.get_mut(&session_id) {
            entry.pending_archive = Some(PendingArchive::Armed);
            entry.archive_arm = 2;
        }

        archive_unless_prompted(&state, &session_id, 1).await;

        let sessions = state.sessions.lock().await;
        assert_eq!(sessions[&session_id].archived_at, None);
        assert!(sessions[&session_id].is_archive_armed());
    }

    #[tokio::test]
    async fn a_turn_cancelled_before_the_waiting_archive_runs_keeps_the_session() {
        let gate = Gate::closed();
        let (state, _events) = harness(vec![(
            "claude".to_string(),
            stub_runner(
                "acp",
                Some(gate.clone()),
                TraceLog::new(),
                Arc::new(AtomicUsize::new(0)),
            ),
        )]);
        let session_id = started(&state, None).await;
        let in_its_hooks = state.hooks.line_up_prompt(&session_id).await;
        let archiving = {
            let (state, session_id) = (state.clone(), session_id.clone());
            tokio::spawn(async move { arm_or_archive(&session_id, false, &state).await })
        };
        while !state.hooks.has_waiting_archive(&session_id) {
            tokio::task::yield_now().await;
        }

        let accepted = accept_uploaded_prompt(
            PromptRequest::text(session_id.clone(), "later".to_string()),
            &session_id,
            None,
            Recording::default(),
            Revive::No,
            Origin::Notice { hops: 0 },
            &state,
        )
        .await
        .expect("accepted");
        crate::ipc::cancel_session(CancelSessionNotification::new(session_id.clone()), &state)
            .await
            .expect("cancels");
        gate.open();
        let turn = state.sessions.lock().await[&session_id].turn.clone();
        while turn.as_ref().is_some_and(TurnControl::is_running) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        drop((in_its_hooks, accepted));

        let outcome = archiving.await.expect("joins").expect("answers");
        assert_eq!(outcome, ArchiveSelfOutcome::Armed);
        let sessions = state.sessions.lock().await;
        assert_eq!(sessions[&session_id].archived_at, None);
        assert!(!sessions[&session_id].is_archive_armed());
    }

    #[tokio::test]
    async fn a_turn_that_starts_while_the_archive_waits_for_admission_arms_it() {
        let gate = Gate::closed();
        let (state, _events) = harness(vec![(
            "claude".to_string(),
            stub_runner(
                "acp",
                Some(gate.clone()),
                TraceLog::new(),
                Arc::new(AtomicUsize::new(0)),
            ),
        )]);
        let session_id = started(&state, None).await;
        drop(
            accept_uploaded_prompt(
                PromptRequest::text(session_id.clone(), "wake".to_string()),
                &session_id,
                None,
                Recording::default(),
                Revive::No,
                Origin::Caller,
                &state,
            )
            .await
            .expect("accepted"),
        );
        // Held aside and put back under admission, as a prompt that binds an asleep session does.
        let (admission, turn) = {
            let mut sessions = state.sessions.lock().await;
            let entry = sessions.get_mut(&session_id).expect("held");
            (entry.admission.clone(), entry.turn.take())
        };
        let waking = admission.read().await;
        let archiving = {
            let (state, session_id) = (state.clone(), session_id.clone());
            tokio::spawn(async move { arm_or_archive(&session_id, false, &state).await })
        };
        while admission.try_read().is_ok() {
            tokio::task::yield_now().await;
        }
        if let Some(entry) = state.sessions.lock().await.get_mut(&session_id) {
            entry.turn = turn;
        }
        drop(waking);

        let outcome = archiving.await.expect("joins").expect("answers");
        assert_eq!(outcome, ArchiveSelfOutcome::Armed);
        assert_eq!(state.sessions.lock().await[&session_id].archived_at, None);
    }

    #[test]
    fn only_end_turn_is_a_normal_end() {
        assert!(ends_normally(StopReason::EndTurn));
        for short in [
            StopReason::MaxTokens,
            StopReason::MaxTurnRequests,
            StopReason::Refusal,
            StopReason::Cancelled,
        ] {
            assert!(!ends_normally(short), "{short:?}");
        }
    }
}
