//! Draining an adapter host this daemon will not keep: its running turns
//! finish before it stops.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

use crate::host::attach::{RESUME_METHOD, TURN_ENDED_METHOD};
use crate::hosted::{attach, remove_host_files, stop_host};
use crate::restore::{Unsettled, settle_restored};
use crate::state::SharedState;

/// How often a draining host is asked whether anything is still in flight.
pub(crate) const DRAIN_POLL: Duration = Duration::from_secs(1);

/// The sessions whose turn runs on a host this daemon cannot attach to, which
/// refuse a prompt until that host is done.
#[derive(Debug, Default)]
pub struct Drains(std::sync::Mutex<HashSet<String>>);

impl Drains {
    pub(crate) fn holds(&self, session_id: &str) -> bool {
        self.lock().contains(session_id)
    }

    fn insert(&self, session_ids: impl IntoIterator<Item = String>) {
        self.lock().extend(session_ids);
    }

    fn remove(&self, session_ids: &[String]) {
        let mut held = self.lock();
        for session_id in session_ids {
            held.remove(session_id);
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashSet<String>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Lets the host at `socket`, retiring in the registry, finish what its
/// sessions have in flight, putting each to sleep as its work ends, then stops it.
pub(crate) fn retire(state: &Arc<SharedState>, adapter: String, generation: u64, socket: PathBuf) {
    let state = state.clone();
    tokio::spawn(async move {
        loop {
            let (slept, bound) = sleep_idle(&state, &adapter, generation).await;
            for session_id in &slept {
                crate::needs_user_tool::clear(&state, session_id).await;
                crate::ipc::publish_session_changed(&state, session_id).await;
            }
            if bound == 0 {
                break;
            }
            tokio::time::sleep(DRAIN_POLL).await;
        }
        tracing::info!(%adapter, generation, socket = %socket.display(), "retiring an adapter host");
        state.adapters.release_retired(&adapter, generation);
        stop_host(&socket);
        remove_host_files(&socket);
    });
}

/// Unbinds each session bound to `adapter`'s connection `generation` with no
/// turn, question or background work in flight, under one lock so no prompt
/// starts a turn in between; returns them and how many stay bound.
async fn sleep_idle(state: &SharedState, adapter: &str, generation: u64) -> (Vec<String>, usize) {
    let mut sessions = state.sessions.lock().await;
    let mut slept = Vec::new();
    let mut bound = 0;
    for (session_id, entry) in sessions.iter_mut() {
        if entry.adapter != adapter || entry.generation != generation || entry.prompt_tx.is_none() {
            continue;
        }
        let busy = entry
            .turn
            .as_ref()
            .is_some_and(crate::state::TurnControl::is_running)
            || state.has_pending_asks(session_id)
            || entry.async_tasks.background().is_some();
        if busy {
            bound += 1;
        } else {
            entry.release_binding();
            slept.push(session_id.clone());
        }
    }
    (slept, bound)
}

/// Holds one connection to the host at `socket` until every turn it lists has
/// sent `_sh.uniji/turn_ended`, the host goes, or the agent asks something only
/// a daemon could answer. One connection, since each attach restarts the
/// host's idle timer, and `turns` keeps an end nobody acknowledged.
async fn watch_turns_end(socket: &Path) {
    let Ok((stream, attached)) = attach(socket).await else {
        return;
    };
    let mut running: HashSet<String> = attached.turns.into_iter().collect();
    if running.is_empty() || !attached.asking.is_empty() {
        return;
    }
    let (read, mut write) = stream.into_split();
    let resume =
        serde_json::json!({"jsonrpc": "2.0", "method": RESUME_METHOD, "params": {"acked": 0}});
    if write
        .write_all(format!("{resume}\n").as_bytes())
        .await
        .is_err()
    {
        return;
    }
    let mut lines = BufReader::new(read).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let Ok(frame) = serde_json::from_str::<serde_json::Value>(&line) else {
            continue;
        };
        let method = frame.get("method").and_then(serde_json::Value::as_str);
        if method == Some(TURN_ENDED_METHOD) {
            if let Some(session_id) = frame["params"]["sessionId"].as_str() {
                running.remove(session_id);
            }
            if running.is_empty() {
                return;
            }
        } else if method.is_some() && frame.get("id").is_some() {
            return;
        }
    }
}

/// Leaves the host at `socket`, on a wire version this daemon does not speak,
/// to finish the turns in `turns`, then stops it and closes them as
/// interrupted. Only the frames frozen across wire versions reach it.
pub(crate) fn wait_out(state: &Arc<SharedState>, socket: PathBuf, turns: Unsettled) {
    let sessions: Vec<String> = turns.keys().cloned().collect();
    state.drains.insert(sessions.iter().cloned());
    let state = state.clone();
    tokio::spawn(async move {
        watch_turns_end(&socket).await;
        tracing::info!(socket = %socket.display(), "stopping a drained adapter host");
        stop_host(&socket);
        remove_host_files(&socket);
        settle_restored(&state, turns).await;
        for session_id in &sessions {
            let transcript = state
                .sessions
                .lock()
                .await
                .get(session_id)
                .map(|entry| entry.transcript.clone());
            if let Some(transcript) = transcript {
                transcript.reread().await;
            }
        }
        state.drains.remove(&sessions);
        for session_id in &sessions {
            crate::ipc::publish_session_changed(&state, session_id).await;
        }
    });
}
