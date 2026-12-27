//! A session's rewind: `conversation` forks before the target prompt and rebinds the session to
//! the fork; `files` restores the checkpoint taken before it.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use uniji_protocol::entry::{EntryId, TranscriptEntry};
use uniji_protocol::{
    RpcError,
    session::{RewindMode, RewindRequest},
};

use crate::adapter::adapter_sender;
use crate::checkpoint::Restore;
use crate::fork::{AgentCut, Cut, cut, prompt_position};
use crate::state::{DaemonCommand, SharedState, TurnControl};

/// How long a cancelled turn may take to end before the rewind gives up,
/// holding the session's admission all the while.
const TURN_STOP: Duration = Duration::from_secs(30);

struct Target {
    adapter: String,
    generation: u64,
    acp_session_id: String,
    cwd: Option<PathBuf>,
    /// Where the fork is cut, or a fresh session without it.
    cut: Option<AgentCut>,
    /// What the `session/new` of a rewind with no `cut` carries.
    meta: Option<serde_json::Map<String, Value>>,
    from: EntryId,
    turn: Option<TurnControl>,
}

/// The checkpoint a `files` or `both` rewind restores, in the worktree it
/// was taken of.
struct Checkpoint {
    worktree: PathBuf,
    commit: String,
}

/// The session keeps its turn driver until the fork's replaces it, so a rewind
/// that fails at any step leaves it bound as it was.
pub(crate) async fn serve(
    params: RewindRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let (grant, running, admission) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&params.session_id) else {
            return Err(RpcError::unknown_session(&params.session_id));
        };
        let summary = crate::session_view::summary_of(state, &params.session_id, entry).await;
        (
            summary.uniji.capabilities.rewind,
            entry.turn.as_ref().is_some_and(TurnControl::is_running),
            entry.admission.clone(),
        )
    };
    uniji_server::rewind::admit(&params, grant.as_ref(), running)?;

    let admission = admission.write_owned().await;
    let state = state.clone();
    // A connection that closes drops its request, and a rewind runs to its end all the same.
    tokio::spawn(async move {
        let _admission = admission;
        match params.mode {
            RewindMode::Files => files(&params, &state).await,
            _ => conversation(&params, &state).await,
        }
    })
    .await
    .map_err(|error| RpcError::internal_error(format!("the rewind did not finish: {error}")))??;
    Ok(Value::Object(serde_json::Map::new()))
}

async fn files(params: &RewindRequest, state: &Arc<SharedState>) -> Result<(), RpcError> {
    let (worktree, turn) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&params.session_id) else {
            return Err(RpcError::unknown_session(&params.session_id));
        };
        if !names_a_prompt(&entry.transcript.lock().await, &params.message_id) {
            return Err(RpcError::no_fork_point(
                format!("no prompt {}", params.message_id),
                None,
            ));
        }
        (entry.worktree.clone(), entry.turn.clone())
    };
    let checkpoint = find_checkpoint(params, worktree.map(|worktree| worktree.path)).await?;
    stop(params, turn.as_ref(), state).await?;
    backed_up(checkpoint, state)
        .await?
        .apply()
        .await
        .map_err(|error| RpcError::internal_error(format!("restoring the files: {error}")))
}

/// A checkpoint outlives the prompt a conversation rewind drops.
fn names_a_prompt(transcript: &[TranscriptEntry], message_id: &str) -> bool {
    transcript.iter().any(|entry| {
        entry
            .body
            .prompt_message_id()
            .is_some_and(|id| id.to_string() == message_id)
    })
}

async fn conversation(params: &RewindRequest, state: &Arc<SharedState>) -> Result<(), RpcError> {
    let target = resolve(params, state).await?;
    let checkpoint = if params.mode == RewindMode::Both {
        let worktree = state
            .sessions
            .lock()
            .await
            .get(&params.session_id)
            .and_then(|entry| {
                entry
                    .worktree
                    .as_ref()
                    .map(|worktree| worktree.path.clone())
            });
        Some(find_checkpoint(params, worktree).await?)
    } else {
        None
    };

    let cwd = match target.cwd {
        Some(cwd) => cwd,
        None => std::env::current_dir().map_err(|error| {
            RpcError::internal_error(format!("resolving the working directory: {error}"))
        })?,
    };
    crate::shim::refuse_unhooked(state, &target.adapter, Some(&cwd), target.meta).await?;

    stop(params, target.turn.as_ref(), state).await?;

    let files = match checkpoint {
        Some(checkpoint) => Some(backed_up(checkpoint, state).await?),
        None => None,
    };
    let from = target.from;
    let cmd_tx = adapter_sender(state, Some(&target.adapter))
        .await
        .map_err(|error| error.unavailable())?;
    let (reply, replied) = tokio::sync::oneshot::channel();
    cmd_tx
        .send(DaemonCommand::RebindRewound {
            session_id: params.session_id.clone(),
            acp_session_id: target.acp_session_id.clone(),
            cwd,
            cut: target.cut,
            from,
            files,
            reply,
        })
        .map_err(|_| RpcError::unreachable("agent connection is not running"))?;
    replied
        .await
        .map_err(|_| RpcError::unreachable("agent connection dropped the reply"))??;

    state.extensions.rewound(&params.session_id, from).await;
    crate::ipc::send_if_running(
        state,
        &target.adapter,
        target.generation,
        DaemonCommand::CloseAcpSession {
            acp_session_id: target.acp_session_id,
        },
    )
    .await;
    crate::air_suggestions::clear(state, &params.session_id).await;
    crate::session_view::publish_session_changed(state, &params.session_id).await;
    Ok(())
}

async fn find_checkpoint(
    params: &RewindRequest,
    worktree: Option<PathBuf>,
) -> Result<Checkpoint, RpcError> {
    let Some(worktree) = worktree else {
        return Err(uniji_protocol::session::rewind_unsupported(
            &params.session_id,
            &params.mode,
        ));
    };
    match crate::checkpoint::find(&worktree, &params.session_id, &params.message_id).await {
        Some(commit) => Ok(Checkpoint { worktree, commit }),
        None => Err(RpcError::no_fork_point(
            format!(
                "no checkpoint was taken before prompt {}",
                params.message_id
            ),
            None,
        )),
    }
}

async fn backed_up(checkpoint: Checkpoint, state: &SharedState) -> Result<Restore, RpcError> {
    let scratch = crate::checkpoint::scratch_dir(&state.sessions_dir);
    let backup = crate::checkpoint::snapshot(&checkpoint.worktree, &scratch)
        .await
        .map_err(|error| RpcError::internal_error(format!("snapshotting the files: {error}")))?;
    Ok(Restore {
        worktree: checkpoint.worktree,
        scratch,
        checkpoint: checkpoint.commit,
        backup,
    })
}

// docs/protocol/rewind.md § A running turn
async fn stop(
    params: &RewindRequest,
    turn: Option<&TurnControl>,
    state: &Arc<SharedState>,
) -> Result<(), RpcError> {
    let session_id = &params.session_id;
    let Some(turn) = turn.filter(|turn| turn.is_running()) else {
        // A turn that ended normally leaves its arm standing while the `Stop` hooks run.
        if crate::archive_tool::take_arm(state, session_id).await {
            crate::session_view::publish_session_changed(state, session_id).await;
        }
        return Ok(());
    };
    let unsent = |error| RpcError::unreachable(format!("could not stop the running turn: {error}"));
    // Asks resolved before the wait: an agent blocked on one may not end its turn until answered.
    crate::ipc::stop_turn(state, session_id, || turn.cancel_all())
        .await
        .map_err(unsent)?;
    match tokio::time::timeout(TURN_STOP, turn.stopped()).await {
        Ok(stopped) => stopped.map_err(unsent),
        Err(_) => Err(RpcError::unreachable("the running turn did not stop")),
    }
}

async fn resolve(params: &RewindRequest, state: &Arc<SharedState>) -> Result<Target, RpcError> {
    let sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get(&params.session_id) else {
        return Err(RpcError::unknown_session(&params.session_id));
    };
    let bound = entry.live_prompt_tx().is_some();
    let Some(acp_session_id) = entry.acp_session_id.clone().filter(|_| bound) else {
        return Err(uniji_protocol::session::rewind_unsupported(
            &params.session_id,
            &params.mode,
        ));
    };
    let transcript = entry.transcript.lock().await;
    let from = transcript[prompt_position(&transcript, &params.message_id)?].id;
    let cursor = match params.mode {
        RewindMode::Conversation => entry.agent_cursors.at(from),
        _ => None,
    };
    let cut = match (
        cut(
            &transcript,
            Some(&params.message_id),
            entry.inherits_through.as_deref(),
        ),
        cursor,
    ) {
        (Ok(Cut::BeforeAnyPrompt), _) => None,
        (Ok(Cut::AfterAgentMessage { message_id, .. }), _) => {
            Some(AgentCut::AfterMessage(message_id))
        }
        (Err(_), Some(cursor)) => Some(AgentCut::AtCursor(cursor.to_owned())),
        (Err(refusal), None) => return Err(refusal),
    };
    // Only a rewind to before any prompt opens a new agent session, which takes the `_meta`.
    let meta = state
        .session_meta
        .for_adapter(&entry.adapter, entry.unattended)
        .filter(|_| cut.is_none());
    Ok(Target {
        meta,
        adapter: entry.adapter.clone(),
        generation: entry.generation,
        acp_session_id,
        cwd: entry.cwd.clone(),
        cut,
        from,
        turn: entry.turn.clone(),
    })
}
