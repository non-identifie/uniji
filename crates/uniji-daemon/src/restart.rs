//! The daemon's own guard for leaving: it exits for its supervisor once its
//! binary on disk has changed, and on SIGTERM or an interrupt. None waits for a turn to end:
//! every adapter runs under an adapter host that outlives the daemon and hands
//! its turn, asks and unacknowledged updates to the next one. Only a prompt not
//! yet sent to its host holds the exit, since no host could hand it over.
//!
//! The exit is clean, and the restart is the supervisor's: `uniji-service`
//! writes `KeepAlive` and `Restart=always` for the daemon job.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::state::SharedState;

const POLL: Duration = Duration::from_secs(5);
const ADMISSION_POLL: Duration = Duration::from_millis(20);

/// Starts both guards for a daemon that is serving.
pub(crate) fn guard(state: &Arc<SharedState>) {
    if let Some(path) = running_binary() {
        watch_binary(state.clone(), path, POLL);
    } else {
        tracing::warn!("the running binary has no readable path; not watching it");
    }
    tokio::spawn(await_signal(state.clone()));
}

/// Refuses new turns, then stops the daemon once no prompt is still being
/// admitted. Draining first means the admissions waited on can only shrink.
pub async fn leave(state: &Arc<SharedState>) {
    state.shutdown.begin_drain();
    while state.shutdown.admissions() > 0 {
        tokio::time::sleep(ADMISSION_POLL).await;
    }
    crate::air_subagents::send_all_owed_steps(state).await;
    tracing::info!("stopping for the supervisor to restart; adapter hosts keep their turns");
    state.shutdown.trigger();
}

/// An interrupt from a terminal leaves as SIGTERM does, since a plugin's process is in a group of
/// its own that the terminal does not reach. A second one is obeyed at once.
async fn await_signal(state: Arc<SharedState>) {
    use tokio::signal::unix::{SignalKind, signal};

    let listening = signal(SignalKind::terminate())
        .and_then(|term| Ok((term, signal(SignalKind::interrupt())?)));
    let (mut term, mut interrupt) = match listening {
        Ok(listening) => listening,
        Err(err) => {
            tracing::warn!(
                ?err,
                "cannot listen for signals; one stops the daemon at once"
            );
            return;
        }
    };
    tokio::select! {
        _ = term.recv() => tracing::info!("SIGTERM received"),
        _ = interrupt.recv() => tracing::info!("interrupted"),
    }
    tokio::spawn(async move {
        interrupt.recv().await;
        std::process::exit(130);
    });
    leave(&state).await;
}

/// Leaves after `path` stops being the build it is when this is called: the
/// baseline is read here, not in the spawned task, so a swap right after the
/// call is still seen.
pub fn watch_binary(state: Arc<SharedState>, path: PathBuf, poll: Duration) {
    let Some(started_as) = Build::of(&path) else {
        tracing::warn!(path = %path.display(), "cannot read the running binary; not watching it");
        return;
    };
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(poll).await;
            if Build::of(&path).is_some_and(|now| now != started_as) {
                tracing::info!(path = %path.display(), "the binary changed on disk; leaving");
                leave(&state).await;
                return;
            }
        }
    });
}

/// `argv[0]` when absolute, else `current_exe`. `current_exe` names the build
/// file itself, which a package upgrade removes; `argv[0]` is the path the
/// supervisor launched, which then leads to the new build.
#[must_use]
pub fn running_binary() -> Option<PathBuf> {
    std::env::args_os()
        .next()
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| std::env::current_exe().ok())
}

/// A build on disk: where its path leads, and the size and modification time an
/// installer that copies over the file changes in place.
#[derive(PartialEq, Eq)]
struct Build {
    resolved: PathBuf,
    len: u64,
    modified: Option<SystemTime>,
}

impl Build {
    /// `None` while the path cannot be read, as mid-swap: no verdict, not a change.
    fn of(path: &Path) -> Option<Self> {
        let resolved = std::fs::canonicalize(path).ok()?;
        let metadata = std::fs::metadata(&resolved).ok()?;
        Some(Self {
            resolved,
            len: metadata.len(),
            modified: metadata.modified().ok(),
        })
    }
}
