//! `_sh.uniji/session/rewind`: `conversation` forks before the target prompt and rebinds
//! the session to the fork; `files` restores the checkpoint taken before it.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use uniji_protocol::entry::TranscriptEntry;
use uniji_protocol::{
    RpcError,
    session::{RewindMode, RewindRequest},
};

use crate::adapter::adapter_sender;
use crate::checkpoint::Restore;
use crate::fork::{Cut, cut, prompt_position};
use crate::state::{DaemonCommand, SharedState, TurnControl};

/// How long a cancelled turn may take to end before the rewind gives up,
/// holding the session's admission all the while.
const TURN_STOP: Duration = Duration::from_secs(30);

struct Target {
    adapter: String,
    generation: u64,
    acp_session_id: String,
    cwd: Option<PathBuf>,
    cut: Option<String>,
    from: uniji_protocol::entry::EntryId,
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
        let summary = crate::ipc::summary_of(state, &params.session_id, entry).await;
        (
            summary.uniji.capabilities.rewind,
            entry.turn.as_ref().is_some_and(TurnControl::is_running),
            entry.admission.clone(),
        )
    };
    uniji_server::rewind::admit(&params, grant.as_ref(), running)?;

    let _admission = admission.write().await;
    match params.mode {
        RewindMode::Files => files(&params, state).await?,
        _ => conversation(&params, state).await?,
    }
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

    stop(params, target.turn.as_ref(), state).await?;

    let files = match checkpoint {
        Some(checkpoint) => Some(backed_up(checkpoint, state).await?),
        None => None,
    };
    let cwd = match target.cwd {
        Some(cwd) => cwd,
        None => std::env::current_dir().map_err(|error| {
            RpcError::internal_error(format!("resolving the working directory: {error}"))
        })?,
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
    crate::ipc::publish_session_changed(state, &params.session_id).await;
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
    let Some(turn) = turn.filter(|turn| turn.is_running()) else {
        return Ok(());
    };
    let session_id = &params.session_id;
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
    let cut = match cut(&transcript, Some(&params.message_id))? {
        Cut::BeforeFirstPrompt => None,
        Cut::AfterAgentMessage { message_id, .. } => Some(message_id),
    };
    let from = transcript[prompt_position(&transcript, &params.message_id)?].id;
    Ok(Target {
        adapter: entry.adapter.clone(),
        generation: entry.generation,
        acp_session_id,
        cwd: entry.cwd.clone(),
        cut,
        from,
        turn: entry.turn.clone(),
    })
}
