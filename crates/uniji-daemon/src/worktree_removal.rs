//! Removing an archived session's worktree behind a snapshot ref.

use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use regex::Regex;
use uniji_client::merge::BackendId;

use crate::relay_callers::Holder;
use crate::state::SharedState;
use crate::worktree::{Hold, KeptTree, ManagedWorktree, git_lines};

const ARCHIVE_NAMESPACE: &str = "refs/uniji/archive";

const REMOVING_NAMESPACE: &str = "refs/uniji/removing";

/// An untracked or carried ignored file larger than this keeps the tree.
pub const CARRIED_FILE_CAP: u64 = 16 * 1024 * 1024;

const RETRY_EVERY: Duration = Duration::from_secs(10 * 60);

/// Bounds the recheck made while reopening is held off for every session.
const RECHECK_TIMEOUT: Duration = Duration::from_secs(60);

/// Matched against a path relative to the tree. Kept in step with the `archive`
/// skill's `CACHE_RE`, the other reader of `session-clean.rebuildable`.
const REBUILDABLE: &str = r"(^|/)(node_modules|target|dist|build|out|\.build|\.swiftpm|DerivedData|\.venv|venv|__pycache__|\.next|\.nuxt|\.turbo|\.cache|[^/]*_cache|coverage|\.gradle|Pods|\.hermit|\.dart_tool|\.flutter-plugins[^/]*|[^/]*\.xcodeproj|[^/]*\.xcframework|\.DS_Store)(/|$)|\.log$";

/// The snapshot ref an archive leaves for `session_id`.
#[must_use]
pub fn archive_ref(session_id: &str) -> String {
    format!(
        "{ARCHIVE_NAMESPACE}/{}",
        crate::checkpoint::ref_component(session_id)
    )
}

/// Names the snapshot from before `git worktree remove` starts until the tree is gone,
/// so a removal a restart or a failing git cut short is finished rather than snapshotted
/// again over what is left.
#[must_use]
pub fn removal_ref(session_id: &str) -> String {
    format!(
        "{REMOVING_NAMESPACE}/{}",
        crate::checkpoint::ref_component(session_id)
    )
}

/// Why a removal left the tree on disk. Its text is what `checkout.kept` carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Kept {
    OpenSession,
    RelayedSession(BackendId),
    RelayedUnlisted(BackendId),
    Process {
        pid: u32,
        name: Option<String>,
        agent: Option<String>,
    },
    IdleProcess {
        pid: u32,
        name: Option<String>,
        agent: Option<String>,
    },
    ProcessesUnreadable(String),
    Submodule(String),
    EmbeddedRepository(String),
    NestedWorktree(String),
    PerWorktreeRef(String),
    OverCap {
        path: String,
        bytes: u64,
    },
    SnapshotFailed(String),
    Reopened,
    ChangedAfterSnapshot,
    RecheckTimedOut,
    UnappliedSnapshot(String),
    RemovalFailed(String),
}

impl std::fmt::Display for Kept {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OpenSession => write!(f, "another open session runs in it"),
            Self::RelayedSession(server) => {
                write!(
                    f,
                    "a session open on the relayed server {server} runs in it"
                )
            }
            Self::RelayedUnlisted(server) => {
                write!(
                    f,
                    "the relayed server {server} has not listed all its sessions"
                )
            }
            Self::Process { pid, name, agent } => {
                write!(f, "a process works in it")?;
                describe_process(f, *pid, name.as_deref(), agent.as_deref())
            }
            Self::IdleProcess { pid, name, agent } => {
                write!(f, "a process sits in it")?;
                describe_process(f, *pid, name.as_deref(), agent.as_deref())?;
                write!(f, ", within the grace after the archive")
            }
            Self::ProcessesUnreadable(why) => {
                write!(f, "the processes working in it could not be read: {why}")
            }
            Self::Submodule(path) => write!(f, "it holds a submodule at {path}"),
            Self::EmbeddedRepository(path) => {
                write!(f, "it holds a repository at {path}")
            }
            Self::NestedWorktree(path) => write!(f, "it holds a worktree at {path}"),
            Self::PerWorktreeRef(name) => write!(f, "only this worktree holds the ref {name}"),
            Self::OverCap { path, bytes } => write!(
                f,
                "{path} is {bytes} bytes, over the {CARRIED_FILE_CAP}-byte snapshot cap"
            ),
            Self::SnapshotFailed(why) => write!(f, "the snapshot failed: {why}"),
            Self::Reopened => write!(f, "the session reopened while its work was saved"),
            Self::ChangedAfterSnapshot => write!(f, "it changed after its snapshot was taken"),
            Self::RecheckTimedOut => write!(
                f,
                "rechecking it before removal took over {}s",
                RECHECK_TIMEOUT.as_secs()
            ),
            Self::UnappliedSnapshot(name) => {
                write!(f, "an earlier archive's snapshot {name} was never applied")
            }
            Self::RemovalFailed(why) => write!(f, "git could not remove it: {why}"),
        }
    }
}

impl Kept {
    /// Whether a later sweep may find the reason gone, with nothing done to the tree.
    pub(crate) fn passes(&self) -> bool {
        matches!(
            self,
            Self::OpenSession
                | Self::RelayedSession(_)
                | Self::RelayedUnlisted(_)
                | Self::Process { .. }
                | Self::IdleProcess { .. }
                | Self::ProcessesUnreadable(_)
                | Self::Reopened
                | Self::ChangedAfterSnapshot
                | Self::RecheckTimedOut
        )
    }

    fn remembered(&self) -> KeptTree {
        KeptTree {
            why: self.to_string(),
            passes: self.passes(),
        }
    }
}

fn describe_process(
    f: &mut std::fmt::Formatter<'_>,
    pid: u32,
    name: Option<&str>,
    agent: Option<&str>,
) -> std::fmt::Result {
    write!(f, " (pid {pid}")?;
    if let Some(name) = name {
        write!(f, ", {name}")?;
    }
    if let Some(agent) = agent {
        write!(f, ", started under the {agent} agent")?;
    }
    write!(f, ")")
}

static SWEEP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

static REMOVING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Held while a session reopens, so no tree is removed under it.
pub(crate) async fn hold_off_removal() -> tokio::sync::MutexGuard<'static, ()> {
    REMOVING.lock().await
}

/// Tries to remove every archived session's tree still on disk, recording why each
/// one stays. Runs one at a time; a caller arriving mid-sweep waits and sweeps again.
pub async fn sweep(state: &Arc<SharedState>) {
    let _one_at_a_time = SWEEP.lock().await;
    state.hooks.rearm_archives(state).await;
    expire(state).await;
    let mut lasting = HashMap::new();
    for (owner, worktree) in candidates(state).await {
        if crate::worktree::hold(&worktree, &owner).await == Hold::Released {
            crate::worktree::mark_released(state, &owner).await;
            continue;
        }
        let outcome = remove(state, &owner, &worktree).await;
        match &outcome {
            Ok(Removal::Released) => {
                crate::worktree::mark_released(state, &owner).await;
                continue;
            }
            Ok(Removal::Removed) => {
                tracing::info!(session_id = %owner, path = %worktree.path.display(), "removed an archived session's worktree");
            }
            Err(kept) => {
                tracing::info!(session_id = %owner, path = %worktree.path.display(), %kept, "kept an archived session's worktree");
            }
        }
        let kept = outcome.err().map(|kept| kept.remembered());
        if let Some(kept) = kept.as_ref().filter(|kept| !kept.passes) {
            lasting.insert(owner.clone(), kept.why.clone());
        }
        set_kept(state, &owner, kept).await;
    }
    state.hooks.settle_archives(state, &lasting).await;
}

/// Sweeps once now and then every 10 minutes, for trees kept by something that has
/// since gone.
pub(crate) fn watch(state: &Arc<SharedState>) {
    let state = Arc::downgrade(state);
    tokio::spawn(async move {
        let mut every = tokio::time::interval(RETRY_EVERY);
        loop {
            every.tick().await;
            let Some(state) = state.upgrade() else {
                return;
            };
            sweep(&state).await;
        }
    });
}

async fn candidates(state: &SharedState) -> Vec<(String, ManagedWorktree)> {
    let sessions = state.sessions.lock().await;
    let mut found = Vec::new();
    for (id, entry) in sessions.iter() {
        let Some(worktree) = entry
            .worktree
            .as_ref()
            .filter(|worktree| !worktree.released)
        else {
            continue;
        };
        if entry.archived_at.is_some() && worktree.path.exists() {
            found.push((id.clone(), worktree.clone()));
        }
    }
    found
}

fn an_open_session_runs_in(
    sessions: &std::collections::HashMap<
        uniji_protocol::session::SessionId,
        crate::state::SessionEntry,
    >,
    path: &Path,
) -> bool {
    sessions.values().any(|entry| {
        entry.archived_at.is_none()
            && entry
                .cwd
                .as_deref()
                .is_some_and(|cwd| cwd.starts_with(path))
    })
}

fn free_of_relayed_sessions(state: &SharedState, names: &[PathBuf]) -> Result<(), Kept> {
    match crate::relay_callers::holder_of(state, names) {
        None => Ok(()),
        Some(Holder::Session(server)) => Err(Kept::RelayedSession(server)),
        Some(Holder::Unlisted(server)) => Err(Kept::RelayedUnlisted(server)),
    }
}

/// Beside the sessions directory, as [`uniji_config::Instance::hosts_dir`] places it.
fn hosts_dir(state: &SharedState) -> PathBuf {
    state.sessions_dir.with_file_name("hosts")
}

enum Removal {
    Removed,
    Released,
}

async fn remove(
    state: &SharedState,
    owner: &str,
    worktree: &ManagedWorktree,
) -> Result<Removal, Kept> {
    if an_open_session_runs_in(&*state.sessions.lock().await, &worktree.path) {
        return Err(Kept::OpenSession);
    }
    let mut names = vec![worktree.path.clone()];
    names.extend(tokio::fs::canonicalize(&worktree.path).await);
    free_of_relayed_sessions(state, &names)?;
    let archived_at = state
        .sessions
        .lock()
        .await
        .get(owner)
        .and_then(|entry| entry.archived_at)
        .unwrap_or_default();
    let grace = u64::try_from(state.worktree_idle_grace.as_millis()).unwrap_or(u64::MAX);
    let idle_until = archived_at.saturating_add(grace);
    if let Some(process) = process_in(&worktree.path, &hosts_dir(state), idle_until).await? {
        return Err(process);
    }
    let begun = removal_begun(&worktree.main_checkout, owner).await;
    let scratch = crate::checkpoint::scratch_dir(&state.sessions_dir);
    let (mut branch, taken) = if begun {
        let branch = crate::worktree::registered_branch(worktree)
            .await
            .or_else(|| worktree.last_seen_branch.clone())
            .unwrap_or_else(|| worktree.branch.clone());
        (Some(branch), None)
    } else {
        if snapshot_of(&worktree.main_checkout, owner).await.is_some() {
            return Err(Kept::UnappliedSnapshot(archive_ref(owner)));
        }
        let carried = survey(worktree).await?;
        let taken = snapshot(worktree, &scratch, &carried)
            .await
            .map_err(Kept::SnapshotFailed)?;
        (None, Some(taken))
    };
    state.fixtures.hold_removal().await;
    {
        let _no_reopen = REMOVING.lock().await;
        if let Some(taken) = &taken {
            match recheck(state, owner, worktree, &scratch, taken, idle_until).await {
                Ok(checked_out) => branch = checked_out,
                Err(Halt::Released) => return Ok(Removal::Released),
                Err(Halt::Kept(kept)) => return Err(kept),
            }
        }
        let sessions = state.sessions.lock().await;
        if an_open_session_runs_in(&sessions, &worktree.path) {
            return Err(Kept::OpenSession);
        }
        free_of_relayed_sessions(state, &names)?;
        let still_archived_at = sessions.get(owner).and_then(|entry| entry.archived_at);
        if still_archived_at.unwrap_or_default() != archived_at {
            return Err(Kept::Reopened);
        }
        drop(sessions);
        if let Some(taken) = &taken {
            begin_removal(&worktree.main_checkout, owner, &taken.commit)
                .await
                .map_err(Kept::SnapshotFailed)?;
        }
        if state.fixtures.removal_cut_short() {
            return Err(Kept::RemovalFailed(
                "a test fixture cut it short".to_owned(),
            ));
        }
        let git_failed = if begun {
            None
        } else {
            let removed = uniji_server::repo::detached_git()
                .arg("-C")
                .arg(&worktree.main_checkout)
                // git removes a locked worktree only when forced twice.
                .args(["worktree", "remove", "--force", "--force"])
                .arg(&worktree.path)
                .stdout(Stdio::null())
                .output()
                .await;
            crate::worktree::failure_of("worktree remove", &worktree.path, removed)
        };
        if let Err(why) = finish_removal(worktree, owner).await {
            return Err(Kept::RemovalFailed(
                git_failed.map_or_else(|| why.clone(), |failed| format!("{failed}; {why}")),
            ));
        }
        if let Some(failed) = git_failed {
            tracing::info!(session_id = %owner, %failed, "git stopped part-way through a removal, which the daemon finished");
        }
    }
    if let Some(branch) = branch {
        delete_if_landed(&worktree.main_checkout, &branch).await;
    }
    Ok(Removal::Removed)
}

/// Why a recheck stopped a removal after its snapshot.
enum Halt {
    Released,
    Kept(Kept),
}

impl From<Kept> for Halt {
    fn from(kept: Kept) -> Self {
        Self::Kept(kept)
    }
}

/// [`still_as_snapshotted`], bounded so one tree cannot hold off every reopen.
async fn recheck(
    state: &SharedState,
    owner: &str,
    worktree: &ManagedWorktree,
    scratch: &Path,
    taken: &Snapshot,
    idle_until: u64,
) -> Result<Option<String>, Halt> {
    let recheck = still_as_snapshotted(state, owner, worktree, scratch, taken, idle_until);
    let rechecked = tokio::time::timeout(RECHECK_TIMEOUT, recheck)
        .await
        .unwrap_or(Err(Halt::Kept(Kept::RecheckTimedOut)));
    if rechecked.is_err() {
        keep_snapshot_of_vanished_tree(worktree, owner, &taken.commit).await;
    }
    rechecked
}

/// Rechecks, under `REMOVING`, what the snapshot was taken behind: anything written
/// since would be deleted with the tree and held by no ref. The slow checks run
/// first, so the quick ones read the tree as close to the remove as they can.
/// Answers the branch checked out, read last.
async fn still_as_snapshotted(
    state: &SharedState,
    owner: &str,
    worktree: &ManagedWorktree,
    scratch: &Path,
    taken: &Snapshot,
    idle_until: u64,
) -> Result<Option<String>, Halt> {
    if let Some(process) = process_in(&worktree.path, &hosts_dir(state), idle_until).await? {
        return Err(process.into());
    }
    let carried = survey(worktree).await?;
    let now = crate::checkpoint::tree_of(&worktree.path, scratch, &carried)
        .await
        .map_err(Kept::SnapshotFailed)?;
    if now != taken.tree {
        return Err(Kept::ChangedAfterSnapshot.into());
    }
    if crate::worktree::hold(worktree, owner).await == Hold::Released {
        return Err(Halt::Released);
    }
    let head = git_lines(&worktree.path, &["rev-parse", "--verify", "HEAD"])
        .await
        .and_then(|lines| lines.into_iter().next());
    if head.as_deref() != Some(taken.head.as_str()) {
        return Err(Kept::ChangedAfterSnapshot.into());
    }
    Ok(crate::worktree::checked_out_branch(&worktree.path).await)
}

/// A tree something else deleted after its snapshot leaves the snapshot as its only
/// copy, so it gets the archive ref a resume applies. No removal marker: one would let
/// a later sweep delete whatever is put at the path next.
async fn keep_snapshot_of_vanished_tree(worktree: &ManagedWorktree, owner: &str, commit: &str) {
    if worktree.path.exists() {
        return;
    }
    let name = archive_ref(owner);
    if git_lines(&worktree.main_checkout, &["update-ref", &name, commit, ""])
        .await
        .is_none()
    {
        tracing::warn!(session_id = %owner, %name, "a vanished tree's snapshot is held by no ref");
    }
}

/// Whether what stands of `session_id`'s tree is to be deleted: its removal began behind the
/// snapshot it still holds, or its rebuild was never kept, with or without a snapshot.
pub(crate) async fn removal_begun(checkout: &Path, session_id: &str) -> bool {
    let resolve = |name: String| async move {
        git_lines(
            checkout,
            &[
                "rev-parse",
                "--verify",
                "--quiet",
                &format!("{name}^{{commit}}"),
            ],
        )
        .await
        .and_then(|lines| lines.into_iter().next())
    };
    match (
        resolve(removal_ref(session_id)).await,
        resolve(archive_ref(session_id)).await,
    ) {
        (Some(removing), Some(snapshot)) => removing == snapshot,
        (removing, None) => removing.is_some(),
        (None, Some(_)) => false,
    }
}

/// Deletes what is left of a tree whose removal began, unregisters it, and drops the
/// removal ref. `git worktree remove` stops at the first directory it cannot write,
/// after deleting the tree's administrative directory, so this opens directories up
/// rather than ask git again.
///
/// # Errors
///
/// Why the tree, or the removal ref, is still there.
pub(crate) async fn finish_removal(
    worktree: &ManagedWorktree,
    session_id: &str,
) -> Result<(), String> {
    delete_directory(&worktree.path).await?;
    crate::worktree::unlock(worktree, session_id).await;
    let _ = git_lines(&worktree.main_checkout, &["worktree", "prune"]).await;
    forget_removal(&worktree.main_checkout, session_id).await
}

/// # Errors
///
/// When git could not delete the removal ref.
pub(crate) async fn forget_removal(checkout: &Path, session_id: &str) -> Result<(), String> {
    let name = removal_ref(session_id);
    git_lines(checkout, &["update-ref", "-d", &name])
        .await
        .map(drop)
        .ok_or_else(|| format!("git could not delete {name}"))
}

/// Deletes a worktree's directory, whatever modes its own directories were left with.
///
/// # Errors
///
/// Why it is still there.
pub(crate) async fn delete_directory(path: &Path) -> Result<(), String> {
    let owned = path.to_path_buf();
    tokio::task::spawn_blocking(move || delete_tree(&owned))
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| format!("deleting {}: {error}", path.display()))
}

fn delete_tree(path: &Path) -> std::io::Result<()> {
    let gone = |result: std::io::Result<()>| match result {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        other => other,
    };
    if gone(std::fs::remove_dir_all(path)).is_ok() {
        return Ok(());
    }
    open_up(path);
    gone(std::fs::remove_dir_all(path))
}

/// Gives the owner full access to every directory under `dir`, links not followed.
fn open_up(dir: &Path) {
    use std::os::unix::fs::PermissionsExt as _;
    let Ok(meta) = std::fs::symlink_metadata(dir) else {
        return;
    };
    if !meta.is_dir() {
        return;
    }
    let mut permissions = meta.permissions();
    permissions.set_mode(permissions.mode() | 0o700);
    let _ = std::fs::set_permissions(dir, permissions);
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        open_up(&entry.path());
    }
}

const FETCH_TIMEOUT: Duration = Duration::from_secs(60);

/// Deletes `branch` when it has landed on `origin`'s default branch, read after a
/// fetch: a stale remote ref makes unlanded work look landed, so any failure keeps it.
async fn delete_if_landed(main_checkout: &Path, branch: &str) {
    match landed(main_checkout, branch).await {
        Ok(true) => {}
        Ok(false) => return,
        Err(why) => {
            tracing::info!(%branch, %why, "kept an archived session's branch");
            return;
        }
    }
    let deleted = uniji_server::repo::detached_git()
        .arg("-C")
        .arg(main_checkout)
        .args(["branch", "-D", branch])
        .stdout(Stdio::null())
        .output()
        .await;
    match crate::worktree::failure_of("branch -D", main_checkout, deleted) {
        None => tracing::info!(%branch, "deleted an archived session's landed branch"),
        Some(failure) => tracing::warn!(%branch, %failure, "a landed branch was left behind"),
    }
}

/// Whether every commit on `branch` is on the default branch or patch-equivalent to
/// one there, which `git cherry` marks `-`, with no merge commit missing from it.
async fn landed(main_checkout: &Path, branch: &str) -> Result<bool, String> {
    let fetch = uniji_server::repo::detached_git()
        .arg("-C")
        .arg(main_checkout)
        .args(["fetch", "--quiet", "--prune", "origin"])
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .output();
    let fetched = tokio::time::timeout(FETCH_TIMEOUT, fetch)
        .await
        .map_err(|_| format!("git fetch took over {}s", FETCH_TIMEOUT.as_secs()))?;
    if let Some(failure) = crate::worktree::failure_of("fetch", main_checkout, fetched) {
        return Err(failure);
    }
    let default = git_lines(
        main_checkout,
        &["symbolic-ref", "-q", "refs/remotes/origin/HEAD"],
    )
    .await
    .and_then(|lines| lines.into_iter().next())
    .ok_or_else(|| "origin names no default branch".to_owned())?;
    let local = format!("refs/heads/{branch}");
    // `git cherry` skips merge commits, whose resolution may be work of its own.
    let merges = git_lines(
        main_checkout,
        &["rev-list", "--merges", &format!("{default}..{local}")],
    )
    .await
    .ok_or_else(|| format!("git rev-list {default}..{local} failed"))?;
    if !merges.is_empty() {
        return Ok(false);
    }
    let unmerged = git_lines(main_checkout, &["cherry", &default, &local])
        .await
        .ok_or_else(|| format!("git cherry {default} {local} failed"))?;
    Ok(!unmerged.iter().any(|line| line.starts_with('+')))
}

/// Commits the tree, untracked and `carried` ignored files included, on top of its
/// `HEAD`, so commits no branch holds stay reachable from the ref [`begin_removal`] sets.
struct Snapshot {
    commit: String,
    tree: String,
    head: String,
}

async fn snapshot(
    worktree: &ManagedWorktree,
    scratch: &Path,
    carried: &[String],
) -> Result<Snapshot, String> {
    let tree = crate::checkpoint::tree_of(&worktree.path, scratch, carried).await?;
    let head = git_lines(&worktree.path, &["rev-parse", "--verify", "HEAD"])
        .await
        .and_then(|lines| lines.into_iter().next())
        .ok_or_else(|| "the tree has no HEAD".to_owned())?;
    let commit =
        crate::checkpoint::commit(&worktree.path, &tree, Some(&head), "uniji archive").await?;
    Ok(Snapshot { commit, tree, head })
}

/// Creates the archive ref and the removal ref on `commit` in one ref transaction, so a
/// restart never leaves a snapshot without the record that its removal began.
async fn begin_removal(checkout: &Path, session_id: &str, commit: &str) -> Result<(), String> {
    let changes = format!(
        "create {} {commit}\ncreate {} {commit}\n",
        archive_ref(session_id),
        removal_ref(session_id)
    );
    update_refs(checkout, &changes).await
}

/// Marks a tree about to be rebuilt from `commit`, its snapshot where it has one, as one whose
/// removal began, so a rebuild cut short before [`keep_rebuilt`] is deleted and made again.
///
/// # Errors
///
/// When git could not write the removal ref.
pub(crate) async fn begin_rebuild(
    checkout: &Path,
    session_id: &str,
    commit: &str,
) -> Result<(), String> {
    let change = format!("update {} {commit}\n", removal_ref(session_id));
    update_refs(checkout, &change).await
}

/// Ends what [`begin_rebuild`] began, dropping the snapshot too once it was `applied`. For a
/// caller holding [`hold_off_removal`].
///
/// # Errors
///
/// When either ref is no longer on `commit` or could not be deleted. Neither is then, and the
/// tree must not be used: the next removal would delete it with no snapshot of its work.
pub(crate) async fn keep_rebuilt(
    checkout: &Path,
    session_id: &str,
    commit: &str,
    applied: bool,
) -> Result<(), String> {
    let begun = format!("delete {} {commit}\n", removal_ref(session_id));
    let changes = if applied {
        format!("{begun}delete {} {commit}\n", archive_ref(session_id))
    } else {
        begun
    };
    update_refs(checkout, &changes).await
}

/// Runs `changes`, lines of `git update-ref --stdin`, as one transaction.
async fn update_refs(checkout: &Path, changes: &str) -> Result<(), String> {
    use tokio::io::AsyncWriteExt as _;
    let mut child = uniji_server::repo::detached_git()
        .arg("-C")
        .arg(checkout)
        .args(["update-ref", "--stdin"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("running git update-ref: {error}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(changes.as_bytes())
            .await
            .map_err(|error| format!("writing to git update-ref: {error}"))?;
    }
    crate::worktree::failure_of("update-ref", checkout, child.wait_with_output().await)
        .map_or(Ok(()), Err)
}

/// The snapshot commit and the `HEAD` it was taken on.
pub(crate) async fn snapshot_of(checkout: &Path, session_id: &str) -> Option<(String, String)> {
    let resolve = |rev: String| async move {
        git_lines(checkout, &["rev-parse", "--verify", "--quiet", &rev])
            .await
            .and_then(|lines| lines.into_iter().next())
    };
    let snapshot = resolve(format!("{}^{{commit}}", archive_ref(session_id))).await?;
    let base = resolve(format!("{snapshot}^")).await?;
    Some((snapshot, base))
}

/// Leaves the ref, which [`keep_rebuilt`] deletes once the tree is kept. On a `HEAD` that
/// moved on since archiving the work is merged onto it; a `HEAD` lacking the archived
/// commits, or a conflict, leaves the tree as rebuilt.
///
/// # Errors
///
/// Why the snapshot was not applied.
pub(crate) async fn apply_snapshot(
    tree: &Path,
    scratch: &Path,
    (snapshot, base): (&str, &str),
) -> Result<(), String> {
    let head = git_lines(tree, &["rev-parse", "--verify", "HEAD"])
        .await
        .and_then(|lines| lines.into_iter().next())
        .ok_or_else(|| "the rebuilt tree has no HEAD".to_owned())?;
    let target = if head == base {
        snapshot.to_owned()
    } else if git_lines(tree, &["merge-base", "--is-ancestor", base, &head])
        .await
        .is_none()
    {
        return Err(format!(
            "{head} does not contain {base}, the HEAD the snapshot was taken on"
        ));
    } else {
        let merge_base = format!("--merge-base={base}");
        git_lines(
            tree,
            &["merge-tree", "--write-tree", &merge_base, &head, snapshot],
        )
        .await
        .and_then(|lines| lines.into_iter().next())
        .ok_or_else(|| format!("the snapshot {snapshot} conflicts with {head}"))?
    };
    crate::checkpoint::restore(tree, scratch, &target).await
}

/// How long a snapshot ref is kept before expiry takes it.
pub(crate) const SNAPSHOT_LIFETIME: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// A snapshot's age is its commit date. Only an archived session's snapshot whose tree
/// is gone expires: while the tree stands, half deleted or kept over a snapshot a resume
/// could not apply, the ref may hold the only copy of its work. Expiry takes the
/// checkpoints of every session that ran in the tree with it.
pub async fn expire(state: &SharedState) {
    let trees: Vec<(String, ManagedWorktree, Vec<String>)> = {
        let sessions = state.sessions.lock().await;
        sessions
            .iter()
            .filter(|(_, entry)| entry.archived_at.is_some())
            .filter_map(|(id, entry)| Some((id, entry.worktree.as_ref()?)))
            .map(|(id, worktree)| {
                let runners = sessions
                    .iter()
                    .filter(|(_, entry)| {
                        entry
                            .cwd
                            .as_deref()
                            .is_some_and(|cwd| cwd.starts_with(&worktree.path))
                    })
                    .map(|(runner, _)| runner.clone())
                    .chain(std::iter::once(id.clone()))
                    .collect();
                (id.clone(), worktree.clone(), runners)
            })
            .collect()
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    for (owner, worktree, runners) in trees {
        if tokio::fs::try_exists(&worktree.path).await.unwrap_or(true) {
            continue;
        }
        let checkout = &worktree.main_checkout;
        let name = archive_ref(&owner);
        let Some(written) = git_lines(
            checkout,
            &[
                "log",
                "-1",
                "--format=%ct",
                &format!("{name}^{{commit}}"),
                "--",
            ],
        )
        .await
        .and_then(|lines| lines.into_iter().next())
        .and_then(|seconds| seconds.parse::<u64>().ok()) else {
            continue;
        };
        if now.saturating_sub(written) < SNAPSHOT_LIFETIME.as_secs() {
            continue;
        }
        if git_lines(checkout, &["update-ref", "-d", &name])
            .await
            .is_none()
        {
            tracing::warn!(session_id = %owner, %name, "an expired snapshot ref could not be deleted");
            continue;
        }
        if let Err(why) = forget_removal(checkout, &owner).await {
            tracing::warn!(session_id = %owner, %why, "an expired snapshot's removal ref was left behind");
        }
        for runner in runners {
            crate::checkpoint::forget(checkout, &runner).await;
        }
        tracing::info!(session_id = %owner, %name, "an archive snapshot expired");
    }
}

pub(crate) async fn set_kept(state: &Arc<SharedState>, session_id: &str, kept: Option<KeptTree>) {
    {
        let mut sessions = state.sessions.lock().await;
        let Some(worktree) = sessions
            .get_mut(session_id)
            .and_then(|entry| entry.worktree.as_mut())
        else {
            return;
        };
        if worktree.kept == kept {
            return;
        }
        worktree.kept.clone_from(&kept);
        crate::session_file::record_worktree_kept(state, session_id, kept).await;
    }
    crate::session_view::publish_session_changed(state, &session_id.to_owned()).await;
}

/// The ignored files the snapshot carries, or why the tree cannot be snapshotted.
async fn survey(worktree: &ManagedWorktree) -> Result<Vec<String>, Kept> {
    let tree = worktree.path.as_path();
    let fail = |what: &str| Kept::SnapshotFailed(format!("git could not list {what}"));
    let staged = nul_list(tree, &["ls-files", "-z", "-s"])
        .await
        .ok_or_else(|| fail("the index"))?;
    if let Some(gitlink) = staged.iter().find_map(|line| line.strip_prefix("160000 ")) {
        let path = gitlink.split_once('\t').map_or(gitlink, |(_, path)| path);
        return Err(Kept::Submodule(path.to_owned()));
    }
    if let Some(nested) = nested_worktree(worktree)
        .await
        .ok_or_else(|| fail("the worktrees"))?
    {
        return Err(Kept::NestedWorktree(nested));
    }
    let per_worktree = nul_list(
        tree,
        &[
            "for-each-ref",
            "--format=%(refname)%00",
            "refs/worktree/",
            "refs/bisect/",
            "refs/rewritten/",
        ],
    )
    .await
    .ok_or_else(|| fail("per-worktree refs"))?;
    if let Some(name) = per_worktree
        .into_iter()
        .map(|name| name.trim().to_owned())
        .find(|name| !name.is_empty())
    {
        return Err(Kept::PerWorktreeRef(name));
    }
    let untracked = nul_list(tree, &["ls-files", "-z", "-o", "--exclude-standard"])
        .await
        .ok_or_else(|| fail("untracked files"))?;
    for path in &untracked {
        if let Some(dir) = path.strip_suffix('/') {
            return Err(repository_at(tree, dir));
        }
        check_size(tree, path)?;
    }
    let ignored = nul_list(
        tree,
        &[
            "ls-files",
            "-z",
            "-o",
            "-i",
            "--exclude-standard",
            "--directory",
        ],
    )
    .await
    .ok_or_else(|| fail("ignored files"))?;
    let rebuildable = Arc::new(Rebuildable::of(tree).await);
    let included = crate::worktree_include::listed(tree, tree)
        .await
        .ok_or_else(|| fail("the files .worktreeinclude lists"))?;
    let copied_back =
        crate::worktree_include::copied_back(tree, &worktree.main_checkout, &included).await;
    let tree_owned = tree.to_path_buf();
    let walker = Arc::clone(&rebuildable);
    let entries = tokio::task::spawn_blocking(move || expand(&tree_owned, &ignored, &walker))
        .await
        .map_err(|error| Kept::SnapshotFailed(error.to_string()))??;
    let mut carried: Vec<String> = entries
        .into_iter()
        .filter(|path| !rebuildable.matches(path) && !included.contains(OsStr::new(path)))
        .collect();
    // A listed file is judged by its bytes, rebuildable or not. A repository shows as `dir/`.
    for path in included.difference(&copied_back) {
        if !path.as_bytes().ends_with(b"/") {
            carried.push(exact_name(path)?);
        }
    }
    for path in &carried {
        check_size(tree, path)?;
    }
    Ok(carried)
}

/// A lossy name can be another file's, so one that is not UTF-8 keeps the tree.
fn exact_name(path: &OsStr) -> Result<String, Kept> {
    path.to_str().map(str::to_owned).ok_or_else(|| {
        let shown = path.to_string_lossy();
        Kept::SnapshotFailed(format!("{shown} is not a UTF-8 name"))
    })
}

fn check_size(tree: &Path, path: &str) -> Result<(), Kept> {
    let bytes = std::fs::symlink_metadata(tree.join(path)).map_or(0, |meta| meta.len());
    if bytes > CARRIED_FILE_CAP {
        return Err(Kept::OverCap {
            path: path.to_owned(),
            bytes,
        });
    }
    Ok(())
}

/// A `.git` file marks a linked worktree, a `.git` directory a repository.
fn repository_at(tree: &Path, dir: &str) -> Kept {
    if tree.join(dir).join(".git").is_file() {
        Kept::NestedWorktree(dir.to_owned())
    } else {
        Kept::EmbeddedRepository(dir.to_owned())
    }
}

/// Every file under the ignored entries git listed, directories walked without
/// following links, as paths relative to `tree`. A repository inside one keeps the
/// tree, removal would delete it, unless the directory is rebuildable: a dependency
/// checkout under `.build` is fetched again, and the snapshot carries none of it.
fn expand(tree: &Path, ignored: &[String], rebuildable: &Rebuildable) -> Result<Vec<String>, Kept> {
    let mut files = Vec::new();
    let mut pending: Vec<String> = ignored.to_vec();
    while let Some(path) = pending.pop() {
        let Some(dir) = path.strip_suffix('/') else {
            files.push(path);
            continue;
        };
        if rebuildable.matches(&path) {
            continue;
        }
        if std::fs::symlink_metadata(tree.join(dir).join(".git")).is_ok() {
            return Err(repository_at(tree, dir));
        }
        let read = std::fs::read_dir(tree.join(dir))
            .map_err(|error| Kept::SnapshotFailed(format!("reading {dir}: {error}")))?;
        for child in read {
            let child = child.map_err(|error| Kept::SnapshotFailed(error.to_string()))?;
            let name = child.file_name().to_string_lossy().into_owned();
            let is_dir = child.file_type().is_ok_and(|kind| kind.is_dir());
            pending.push(if is_dir {
                format!("{dir}/{name}/")
            } else {
                format!("{dir}/{name}")
            });
        }
    }
    Ok(files)
}

/// A linked worktree of the same repository registered inside this one, or `None`
/// when the worktrees could not be listed.
async fn nested_worktree(worktree: &ManagedWorktree) -> Option<Option<String>> {
    let tree = tokio::fs::canonicalize(&worktree.path).await.ok()?;
    let listed = git_lines(
        &worktree.main_checkout,
        &["worktree", "list", "--porcelain"],
    )
    .await?;
    let nested = listed
        .iter()
        .filter_map(|line| line.strip_prefix("worktree "))
        .map(PathBuf::from)
        .find(|path| path != &tree && path.starts_with(&tree))
        .and_then(|path| {
            path.strip_prefix(&tree)
                .ok()
                .map(|inner| inner.to_string_lossy().into_owned())
        });
    Some(nested)
}

struct Rebuildable(Vec<Regex>);

impl Rebuildable {
    /// The default set and the repository's `session-clean.rebuildable` patterns.
    /// A pattern that does not compile is skipped, so its files are carried.
    async fn of(tree: &Path) -> Self {
        let own = git_lines(tree, &["config", "--get-all", "session-clean.rebuildable"])
            .await
            .unwrap_or_default();
        let patterns = std::iter::once(REBUILDABLE.to_owned()).chain(own);
        Self(
            patterns
                .filter_map(|pattern| match Regex::new(&pattern) {
                    Ok(regex) => Some(regex),
                    Err(error) => {
                        tracing::warn!(%pattern, %error, "a session-clean.rebuildable pattern does not compile");
                        None
                    }
                })
                .collect(),
        )
    }

    fn matches(&self, path: &str) -> bool {
        self.0.iter().any(|regex| regex.is_match(path))
    }
}

async fn nul_list(dir: &Path, args: &[&str]) -> Option<Vec<String>> {
    let paths = nul_paths(dir, args).await?;
    Some(
        paths
            .iter()
            .map(|path| path.to_string_lossy().into_owned())
            .collect(),
    )
}

/// The NUL-terminated paths git printed, byte for byte.
pub(crate) fn paths_in(printed: &[u8]) -> Vec<OsString> {
    printed
        .split(|&byte| byte == 0)
        .filter(|path| !path.is_empty())
        .map(|path| OsStr::from_bytes(path).to_owned())
        .collect()
}

pub(crate) async fn nul_paths(dir: &Path, args: &[&str]) -> Option<Vec<OsString>> {
    let output = uniji_server::repo::detached_git()
        .arg("-C")
        .arg(dir)
        .args(args)
        .stderr(Stdio::null())
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    Some(paths_in(&output.stdout))
}

/// A process other than the daemon in `tree` that keeps it: one working there (it holds
/// a file there open or listens on a socket, as a server between requests does), or one
/// only sitting there while `idle_until` (unix ms) is still ahead. Past that, a process
/// whose working directory is all it has there loses nothing when the tree goes, and
/// keeps running.
async fn process_in(tree: &Path, hosts_dir: &Path, idle_until: u64) -> Result<Option<Kept>, Kept> {
    let tree = tokio::fs::canonicalize(tree)
        .await
        .unwrap_or_else(|_| tree.to_path_buf());
    let own = std::process::id();
    let table = processes().await.map_err(Kept::ProcessesUnreadable)?;
    let sitting: Vec<&Process> = table
        .iter()
        .filter(|process| process.pid != own && process.cwd.starts_with(&tree))
        .collect();
    let Some(first) = sitting.first() else {
        return Ok(None);
    };
    let pids: Vec<u32> = sitting.iter().map(|process| process.pid).collect();
    let held = held(&pids).await.map_err(Kept::ProcessesUnreadable)?;
    let working = sitting.iter().find(|process| {
        held.listening.contains(&process.pid)
            || held
                .files
                .iter()
                .any(|(pid, path)| *pid == process.pid && path.starts_with(&tree))
    });
    let (keeper, idle) = match working {
        Some(working) => (working, false),
        None if uniji_server::time::now_ms() < idle_until => (first, true),
        None => return Ok(None),
    };
    let agent = agent_above(&table, keeper.pid, &host_adapters(hosts_dir).await);
    let (pid, name) = (keeper.pid, keeper.name.clone());
    Ok(Some(if idle {
        Kept::IdleProcess { pid, name, agent }
    } else {
        Kept::Process { pid, name, agent }
    }))
}

/// The adapter whose host `pid` runs under, if any; a host itself names none.
fn agent_above(table: &[Process], pid: u32, hosts: &HashMap<u32, String>) -> Option<String> {
    let parents: HashMap<u32, u32> = table
        .iter()
        .map(|process| (process.pid, process.parent))
        .collect();
    let mut seen = HashSet::new();
    let mut at = parents.get(&pid).copied();
    while let Some(parent) = at.filter(|parent| *parent > 1 && seen.insert(*parent)) {
        if let Some(adapter) = hosts.get(&parent) {
            return Some(adapter.clone());
        }
        at = parents.get(&parent).copied();
    }
    None
}

/// Each host's serving pid and its adapter, read off `<adapter>.<generation>.sock.pid`
/// ([`uniji_adapter_host::pid_path`], [`uniji_adapter_host::hosted::host_paths`]).
async fn host_adapters(hosts_dir: &Path) -> HashMap<u32, String> {
    let Ok(mut entries) = tokio::fs::read_dir(hosts_dir).await else {
        return HashMap::new();
    };
    let mut hosts = HashMap::new();
    while let Ok(Some(entry)) = entries.next_entry().await {
        let file_name = entry.file_name();
        let Some((adapter, _generation)) = file_name
            .to_str()
            .and_then(|name| name.strip_suffix(".sock.pid"))
            .and_then(|stem| stem.rsplit_once('.'))
        else {
            continue;
        };
        if let Ok(text) = tokio::fs::read_to_string(entry.path()).await
            && let Ok(pid) = text.trim().parse()
        {
            hosts.insert(pid, unescape_host_name(adapter));
        }
    }
    hosts
}

/// Reverses [`uniji_adapter_host::hosted::host_paths`], which writes a byte outside `[A-Za-z0-9-]`
/// as `_` and two hex digits.
fn unescape_host_name(escaped: &str) -> String {
    let mut bytes = Vec::with_capacity(escaped.len());
    let mut rest = escaped.as_bytes();
    while let Some((&byte, tail)) = rest.split_first() {
        let decoded = (byte == b'_')
            .then(|| tail.get(..2))
            .flatten()
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        if let Some(decoded) = decoded {
            bytes.push(decoded);
            rest = &tail[2..];
        } else {
            bytes.push(byte);
            rest = tail;
        }
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

struct Process {
    pid: u32,
    parent: u32,
    name: Option<String>,
    cwd: PathBuf,
}

/// `lsof -F` prints one field per line, each led by its letter: `p` pid, `R` parent pid,
/// `c` command, `f` descriptor, `n` name. `man lsof` § OUTPUT FOR OTHER PROGRAMS.
#[cfg(target_os = "macos")]
async fn lsof(args: &[&str]) -> Result<String, String> {
    let listed = tokio::process::Command::new("lsof")
        .args(["-n", "-P", "-w"])
        .args(args)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .output();
    let output = tokio::time::timeout(Duration::from_secs(30), listed)
        .await
        .map_err(|_| "lsof took over 30s".to_owned())?
        .map_err(|error| format!("running lsof: {error}"))?;
    let text = String::from_utf8_lossy(&output.stdout).into_owned();
    if text.is_empty() && !output.status.success() {
        return Err(format!("lsof exited with {}", output.status));
    }
    Ok(text)
}

#[cfg(target_os = "macos")]
async fn processes() -> Result<Vec<Process>, String> {
    let mut found = Vec::new();
    let (mut pid, mut parent, mut name) = (None, 0, None);
    for line in lsof(&["-d", "cwd", "-F", "pRcn"]).await?.lines() {
        let (field, value) = line.split_at(line.len().min(1));
        match field {
            "p" => {
                pid = value.parse().ok();
                parent = 0;
                name = None;
            }
            "R" => parent = value.parse().unwrap_or(0),
            "c" => name = Some(value.to_owned()),
            "n" => {
                if let Some(pid) = pid {
                    found.push(Process {
                        pid,
                        parent,
                        name: name.clone(),
                        cwd: PathBuf::from(value),
                    });
                }
            }
            _ => {}
        }
    }
    Ok(found)
}

/// What a process holds that says it is working: open files, and whether it listens.
#[derive(Default)]
struct Held {
    files: Vec<(u32, PathBuf)>,
    listening: HashSet<u32>,
}

/// Every file `pids` hold, the executable and mapped files included but not their
/// working directory, and which of them listen on a TCP socket (`TST=LISTEN`).
#[cfg(target_os = "macos")]
async fn held(pids: &[u32]) -> Result<Held, String> {
    let pids = pids
        .iter()
        .map(u32::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let mut held = Held::default();
    let (mut pid, mut descriptor) = (None, String::new());
    for line in lsof(&["-a", "-p", &pids, "-F", "pfnT"]).await?.lines() {
        let (field, value) = line.split_at(line.len().min(1));
        match (field, pid) {
            ("p", _) => pid = value.parse().ok(),
            ("f", _) => value.clone_into(&mut descriptor),
            ("n", Some(pid)) if descriptor != "cwd" => held.files.push((pid, PathBuf::from(value))),
            ("T", Some(pid)) if value == "ST=LISTEN" => {
                held.listening.insert(pid);
            }
            _ => {}
        }
    }
    Ok(held)
}

/// A process whose parent cannot be read stays listed, with none.
#[cfg(target_os = "linux")]
async fn processes() -> Result<Vec<Process>, String> {
    tokio::task::spawn_blocking(|| {
        let read = std::fs::read_dir("/proc").map_err(|error| format!("reading /proc: {error}"))?;
        Ok(read
            .flatten()
            .filter_map(|entry| {
                let pid: u32 = entry.file_name().to_str()?.parse().ok()?;
                let cwd = std::fs::read_link(entry.path().join("cwd")).ok()?;
                let name = std::fs::read_to_string(entry.path().join("comm"))
                    .ok()
                    .map(|name| name.trim().to_owned());
                let parent = std::fs::read(entry.path().join("stat"))
                    .ok()
                    .and_then(|stat| parent_in_stat(&stat))
                    .unwrap_or(0);
                Some(Process {
                    pid,
                    parent,
                    name,
                    cwd,
                })
            })
            .collect())
    })
    .await
    .map_err(|error| error.to_string())?
}

/// Every file `pids` hold, the executable and mapped files included, read off
/// `/proc/<pid>/fd`, `exe` and `maps`, and which of them hold a socket their
/// `/proc/<pid>/net/tcp` lists as listening. A process that has exited is skipped; one
/// still running that cannot be read is an error, so its tree is kept.
#[cfg(target_os = "linux")]
async fn held(pids: &[u32]) -> Result<Held, String> {
    let pids = pids.to_vec();
    tokio::task::spawn_blocking(move || {
        let mut held = Held::default();
        for pid in pids {
            match held_by(pid) {
                Ok(Some((files, listening))) => {
                    held.files.extend(files.into_iter().map(|path| (pid, path)));
                    if listening {
                        held.listening.insert(pid);
                    }
                }
                Err(error) if PathBuf::from(format!("/proc/{pid}")).exists() => {
                    return Err(format!("reading process {pid}: {error}"));
                }
                Ok(None) | Err(_) => {}
            }
        }
        Ok(held)
    })
    .await
    .map_err(|error| error.to_string())?
}

/// The files one process holds and whether it listens; `None` when it has exited.
#[cfg(target_os = "linux")]
fn held_by(pid: u32) -> std::io::Result<Option<(Vec<PathBuf>, bool)>> {
    use std::os::unix::ffi::OsStrExt as _;
    let proc_dir = PathBuf::from(format!("/proc/{pid}"));
    if !proc_dir.exists() {
        return Ok(None);
    }
    let listening_sockets = listening_socket_inodes(&proc_dir)?;
    let mut files = vec![std::fs::read_link(proc_dir.join("exe"))?];
    let maps = std::fs::read(proc_dir.join("maps"))?;
    files.extend(maps.split(|byte| *byte == b'\n').filter_map(mapped_path));
    let mut listening = false;
    for entry in std::fs::read_dir(proc_dir.join("fd"))? {
        let Ok(target) = std::fs::read_link(entry?.path()) else {
            continue;
        };
        let socket = target
            .as_os_str()
            .as_bytes()
            .strip_prefix(b"socket:[")
            .and_then(|inode| inode.strip_suffix(b"]"));
        match socket {
            Some(inode) => listening |= listening_sockets.contains(inode),
            None => files.push(target),
        }
    }
    Ok(Some((files, listening)))
}

/// The inodes of TCP sockets in `LISTEN` in the process's own network namespace, state
/// `0A` in `net/tcp`'s fourth column; the inode is the tenth.
/// <https://docs.kernel.org/networking/proc_net_tcp.html>
#[cfg(target_os = "linux")]
fn listening_socket_inodes(proc_dir: &Path) -> std::io::Result<HashSet<Vec<u8>>> {
    let mut inodes = HashSet::new();
    for table in ["net/tcp", "net/tcp6"] {
        let table = match std::fs::read(proc_dir.join(table)) {
            Ok(table) => table,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        inodes.extend(listening_rows(&table));
    }
    Ok(inodes)
}

#[cfg(target_os = "linux")]
fn listening_rows(table: &[u8]) -> Vec<Vec<u8>> {
    table
        .split(|byte| *byte == b'\n')
        .skip(1)
        .filter_map(|row| {
            let fields: Vec<&[u8]> = row
                .split(u8::is_ascii_whitespace)
                .filter(|field| !field.is_empty())
                .collect();
            (fields.get(3) == Some(&&b"0A"[..]))
                .then(|| fields.get(9).map(|inode| inode.to_vec()))
                .flatten()
        })
        .collect()
}

/// `/proc/<pid>/stat` puts the parent pid two fields after the command's closing paren,
/// and the command is bytes, not text.
#[cfg(any(target_os = "linux", test))]
fn parent_in_stat(stat: &[u8]) -> Option<u32> {
    let after = &stat[stat.iter().rposition(|byte| *byte == b')')? + 1..];
    let field = after
        .split(u8::is_ascii_whitespace)
        .filter(|field| !field.is_empty())
        .nth(1)?;
    std::str::from_utf8(field).ok()?.parse().ok()
}

/// A `/proc/<pid>/maps` line's pathname, its sixth field, when it names a file: an
/// anonymous mapping's `[label]` does not, whatever it holds. Read as bytes, since a
/// path need not be UTF-8.
#[cfg(any(target_os = "linux", test))]
fn mapped_path(line: &[u8]) -> Option<PathBuf> {
    use std::os::unix::ffi::OsStrExt as _;
    let mut rest = line;
    for _ in 0..5 {
        let start = rest.iter().position(|byte| !byte.is_ascii_whitespace())?;
        rest = &rest[start..];
        let end = rest.iter().position(u8::is_ascii_whitespace)?;
        rest = &rest[end..];
    }
    let start = rest.iter().position(|byte| !byte.is_ascii_whitespace())?;
    let path = &rest[start..];
    path.starts_with(b"/")
        .then(|| PathBuf::from(std::ffi::OsStr::from_bytes(path)))
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
async fn processes() -> Result<Vec<Process>, String> {
    Err("this platform has no reader for process working directories".to_owned())
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
async fn held(_pids: &[u32]) -> Result<Held, String> {
    Err("this platform has no reader for open files".to_owned())
}

#[cfg(test)]
mod tests {
    use std::os::unix::ffi::OsStrExt as _;
    use std::path::Path;

    #[test]
    fn a_name_that_is_not_utf8_is_never_carried_under_another() {
        let name = std::ffi::OsStr::from_bytes(b"env.\xff");
        assert!(super::exact_name(name).is_err());
    }

    #[tokio::test]
    async fn worktrees_that_cannot_be_listed_keep_the_tree() {
        let dir = tempfile::tempdir().expect("temp dir");
        let tree = dir.path().join("tree");
        std::fs::create_dir(&tree).expect("the tree");
        let status = crate::testing::fixture_git(&tree)
            .args(["init", "-q"])
            .status()
            .expect("git runs");
        assert!(status.success());
        let worktree = crate::worktree::ManagedWorktree {
            path: tree,
            branch: "main".to_owned(),
            main_checkout: dir.path().join("gone"),
            released: false,
            last_seen_branch: None,
            kept: None,
        };

        let surveyed = super::survey(&worktree).await;

        assert!(
            matches!(&surveyed, Err(super::Kept::SnapshotFailed(why)) if why.contains("the worktrees")),
            "{surveyed:?}"
        );
    }

    #[test]
    fn a_process_or_an_open_session_passes_and_what_the_tree_holds_does_not() {
        use super::Kept;
        let text = String::new;
        for kept in [
            Kept::OpenSession,
            Kept::RelayedSession("desk".into()),
            Kept::RelayedUnlisted("desk".into()),
            Kept::Process {
                pid: 1,
                name: None,
                agent: None,
            },
            Kept::IdleProcess {
                pid: 1,
                name: None,
                agent: None,
            },
            Kept::ProcessesUnreadable(text()),
            Kept::Reopened,
            Kept::ChangedAfterSnapshot,
            Kept::RecheckTimedOut,
        ] {
            assert!(kept.passes(), "{kept}");
        }
        for kept in [
            Kept::Submodule(text()),
            Kept::EmbeddedRepository(text()),
            Kept::NestedWorktree(text()),
            Kept::PerWorktreeRef(text()),
            Kept::OverCap {
                path: text(),
                bytes: 0,
            },
            Kept::SnapshotFailed(text()),
            Kept::UnappliedSnapshot(text()),
            Kept::RemovalFailed(text()),
        ] {
            assert!(!kept.passes(), "{kept}");
        }
    }

    #[test]
    fn a_stat_line_gives_its_parent_whatever_the_command_holds() {
        assert_eq!(
            super::parent_in_stat(b"42 (node_repl) S 7 42 42 0"),
            Some(7)
        );
        assert_eq!(super::parent_in_stat(b"42 (a) b\xff) S 9 42"), Some(9));
        assert_eq!(super::parent_in_stat(b"42 (cut"), None);
    }

    #[test]
    fn a_maps_line_names_its_file_and_an_anonymous_label_names_none() {
        let mapped = super::mapped_path(b"7f00-7f10 r--p 00000000 fd:01 1234      /tree/a b.so");
        assert_eq!(mapped.as_deref(), Some(Path::new("/tree/a b.so")));
        assert_eq!(
            super::mapped_path(b"7f00-7f10 rw-p 00000000 00:00 0      [anon:/tree/cache]"),
            None
        );
        assert_eq!(super::mapped_path(b"7f00-7f10 rw-p 00000000 00:00 0"), None);
        let raw = b"7f00-7f10 r--p 00000000 fd:01 1234 /tree/\xff";
        assert_eq!(
            super::mapped_path(raw).as_deref(),
            Some(Path::new(std::ffi::OsStr::from_bytes(b"/tree/\xff")))
        );
    }

    #[test]
    fn a_host_name_reads_back_as_the_adapter_it_escaped() {
        let socket =
            uniji_adapter_host::hosted::host_paths(std::path::Path::new("/h"), "claude.dev", 4)
                .socket;
        let stem = socket
            .file_name()
            .and_then(|name| name.to_str())
            .expect("a name");
        let escaped = stem
            .strip_suffix(".4.sock")
            .expect("the generation and suffix");
        assert_eq!(super::unescape_host_name(escaped), "claude.dev");
        assert_eq!(super::unescape_host_name("codex-acp"), "codex-acp");
        assert_eq!(super::unescape_host_name("a_zz_"), "a_zz_");
    }
}
