//! `PostArchive`, which runs once what an archive does with the session's tree is settled: the
//! tree is gone, or is kept for a reason no later sweep will find gone.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use uniji_config::{HookEnvelope, HookEvent, PostArchiveInput, TreeRemoval};
use uniji_protocol::session::SessionId;

use super::command::{Ended, Failure, still_there};
use super::{Hooks, envelope, fed};
use crate::lifecycle::Lifecycle;
use crate::state::{SessionEntry, SharedState};

const REOPENED: &str = "the session was reopened";

/// The archives whose tree may still be removed, held in memory alone.
#[derive(Debug, Default)]
pub(super) struct Archives {
    waiting: Mutex<HashMap<SessionId, Archiving>>,
    rearmed: AtomicBool,
}

impl Archives {
    fn waiting(&self) -> MutexGuard<'_, HashMap<SessionId, Archiving>> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What a `PostArchive` carries of the session, read as it archives since a delete takes it.
#[derive(Debug)]
pub(crate) struct Archiving {
    envelope: HookEnvelope,
    tree: Option<PathBuf>,
    /// The main checkout of the tree the session runs in.
    checkout: Option<PathBuf>,
}

impl Archiving {
    pub(crate) fn of(
        state: &SharedState,
        sessions: &HashMap<SessionId, SessionEntry>,
        session_id: &str,
    ) -> Option<Self> {
        let entry = sessions.get(session_id)?;
        let shared = entry.source_worktree.as_ref().map(|from| &from.worktree);
        let checkout = entry
            .worktree
            .as_ref()
            .or(shared)
            .map(|tree| tree.main_checkout.clone())
            .or_else(|| {
                let (_, tree) = crate::worktree::holding(sessions, entry.cwd.as_deref()?)?;
                Some(tree.main_checkout)
            });
        Some(Self {
            envelope: envelope(state, session_id, entry),
            tree: entry.worktree.as_ref().map(|tree| tree.path.clone()),
            checkout,
        })
    }

    fn due(&self, removal: TreeRemoval, kept_because: Option<String>) -> Due {
        Due {
            ask: PostArchiveInput {
                envelope: self.envelope.clone(),
                worktree: self
                    .tree
                    .as_ref()
                    .map(|tree| tree.to_string_lossy().into_owned()),
                removal,
                kept_because,
            },
            checkout: self.checkout.clone(),
        }
    }
}

/// A `PostArchive` to raise now.
pub(crate) struct Due {
    ask: PostArchiveInput,
    checkout: Option<PathBuf>,
}

impl Hooks {
    /// Holds `archiving` until its tree's removal settles, and answers what is due at once: the
    /// archive itself when it has no tree, or the earlier one a reopen left waiting.
    ///
    /// Called under the session-list lock, which [`Self::rearm_archives`] reads under.
    pub(crate) fn await_removal(&self, archiving: Archiving) -> Option<Due> {
        if archiving.tree.is_none() {
            return Some(archiving.due(TreeRemoval::NoTree, None));
        }
        let session_id = archiving.envelope.session_id.clone();
        let earlier = self.archives.waiting().insert(session_id, archiving)?;
        Some(earlier.due(TreeRemoval::Kept, Some(REOPENED.to_owned())))
    }

    /// Takes up again, once, the waits a restart dropped: an archived session's tree still on
    /// disk with no lasting reason recorded. Runs before the first sweep removes anything.
    pub(crate) async fn rearm_archives(&self, state: &SharedState) {
        if self.archives.rearmed.swap(true, Ordering::SeqCst) {
            return;
        }
        let sessions = state.sessions.lock().await;
        for (session_id, entry) in sessions.iter() {
            let unraised = entry.archived_at.is_some()
                && entry.worktree.as_ref().is_some_and(|tree| {
                    !tree.released
                        && tree.path.exists()
                        && tree.kept.as_ref().is_none_or(|kept| kept.passes)
                });
            if unraised && let Some(archiving) = Archiving::of(state, &sessions, session_id) {
                self.archives
                    .waiting()
                    .entry(session_id.clone())
                    .or_insert(archiving);
            }
        }
    }

    /// Ends the waits a sweep settled, `lasting` being the reasons it kept a tree for that will
    /// not pass.
    pub(crate) async fn settle_archives(
        &self,
        state: &Arc<SharedState>,
        lasting: &HashMap<SessionId, String>,
    ) {
        let mut due = Vec::new();
        {
            let sessions = state.sessions.lock().await;
            self.archives.waiting().retain(|session_id, archiving| {
                let entry = sessions.get(session_id);
                let settled = archiving
                    .tree
                    .as_deref()
                    .and_then(|tree| settled(tree, entry, lasting.get(session_id)));
                let Some((removal, kept_because)) = settled else {
                    return true;
                };
                due.push(archiving.due(removal, kept_because));
                false
            });
        }
        for due in due {
            raise_archived(state, due);
        }
    }

    /// Every `PostArchive` hook in order, in the session's directory, or in the main
    /// checkout once that is gone.
    async fn run_archived(&self, Due { ask, checkout }: Due) {
        let event = HookEvent::PostArchive;
        let steps = self.steps(event);
        if steps.is_empty() {
            return;
        }
        let Ok(input) = fed(event, &ask) else {
            return;
        };
        let session = ask.envelope.cwd.as_deref().map(Path::new);
        let cwd = session
            .into_iter()
            .chain(checkout.as_deref())
            .find(|dir| dir.is_dir())
            .or_else(|| still_there(session, event));
        for step in steps {
            let failure = match step.feed(&input, cwd, self.door()).await {
                Ok(Ended::Answered(_)) => continue,
                Ok(Ended::Denied(reason)) => Failure::Crashed(format!("exited with 2: {reason}")),
                Err(failure) => failure,
            };
            tracing::warn!(
                %event,
                hook = step.spelling(),
                session = %ask.envelope.session_id,
                "a hook {failure}"
            );
        }
    }
}

/// Tells plugins, and starts the `PostArchive` hooks, which nothing waits on.
pub(crate) fn raise_archived(state: &Arc<SharedState>, due: Due) {
    state.emit_lifecycle(Lifecycle::SessionArchived(Box::new(due.ask.clone())));
    if state.is_side_chat(&due.ask.envelope.session_id) {
        return;
    }
    let state = Arc::clone(state);
    tokio::spawn(async move { state.hooks.run_archived(due).await });
}

/// What became of `tree`, `None` while a later sweep may still remove it.
fn settled(
    tree: &Path,
    entry: Option<&SessionEntry>,
    lasting: Option<&String>,
) -> Option<(TreeRemoval, Option<String>)> {
    let kept = |why: String| Some((TreeRemoval::Kept, Some(why)));
    match tree.try_exists() {
        Ok(false) => return Some((TreeRemoval::Removed, None)),
        Err(error) => return kept(format!("it could not be looked up: {error}")),
        Ok(true) => {}
    }
    let Some(entry) = entry else {
        return kept("the session was deleted".to_owned());
    };
    if entry.archived_at.is_none() {
        return kept(REOPENED.to_owned());
    }
    if entry.worktree.as_ref().is_some_and(|tree| tree.released) {
        return kept("a person took it over".to_owned());
    }
    kept(lasting?.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log_capture::Captured;

    #[tokio::test]
    async fn an_archive_no_hook_follows_says_nothing_of_its_gone_directory() {
        let home = tempfile::tempdir().expect("a directory");
        let due = Due {
            ask: PostArchiveInput {
                envelope: HookEnvelope {
                    cwd: Some(home.path().join("gone").display().to_string()),
                    ..HookEnvelope::default()
                },
                worktree: None,
                removal: TreeRemoval::Removed,
                kept_because: None,
            },
            checkout: None,
        };
        let (log, _guard) = Captured::start();

        Hooks::default().run_archived(due).await;

        let log = log.text();
        assert!(!log.contains("directory is gone"), "{log}");
    }
}
