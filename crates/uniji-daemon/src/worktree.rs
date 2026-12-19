//! The worktree a session asked for with `session/new`'s `worktree: {}`.

use std::path::{Path, PathBuf};
use std::process::Stdio;

use serde::{Deserialize, Serialize};
use uniji_protocol::session::{Checkout, WorktreeKind};

/// A linked worktree the daemon made for one session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ManagedWorktree {
    /// The tree's directory.
    pub path: PathBuf,
    pub(crate) branch: String,
    /// The repository's main checkout, which the worktree was added to.
    pub main_checkout: PathBuf,
    /// A person took the tree over by removing the daemon's lock, so the daemon
    /// neither relocks nor removes it. Persisted as `Record::WorktreeReleased`.
    #[serde(skip)]
    pub released: bool,
    /// The branch the tree had checked out at the last turn end, which a session can
    /// rename away from `branch`. Persisted as `Record::WorktreeBranch`.
    #[serde(skip)]
    pub(crate) last_seen_branch: Option<String>,
    /// Why archiving left the tree on disk. Persisted as `Record::WorktreeKept`.
    #[serde(skip)]
    pub(crate) kept: Option<String>,
}

impl ManagedWorktree {
    #[must_use]
    pub(crate) fn released_if(self, released: bool) -> Self {
        Self { released, ..self }
    }

    #[must_use]
    pub(crate) fn last_seen_as(self, last_seen_branch: Option<String>) -> Self {
        Self {
            last_seen_branch,
            ..self
        }
    }

    #[must_use]
    pub(crate) fn kept_as(self, kept: Option<String>) -> Self {
        Self { kept, ..self }
    }

    #[must_use]
    pub(crate) fn checkout(&self) -> Checkout {
        Checkout {
            is_git: true,
            repo: None,
            branch: Some(self.branch.clone()),
            dirty: None,
            worktree: Some(WorktreeKind::Managed),
            main_checkout: Some(self.main_checkout.to_string_lossy().into_owned()),
            base: None,
            upstream: None,
            kept: self.kept.clone(),
        }
    }
}

/// The managed worktree a fork was made in, recorded on the fork as a reference:
/// removal and the lock stay with `owner`, the session that made it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct SourceWorktree {
    /// The session that made the tree.
    pub owner: String,
    /// The tree itself.
    pub worktree: ManagedWorktree,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) last_seen_branch: Option<String>,
}

impl SourceWorktree {
    #[must_use]
    pub(crate) fn of(
        owner: uniji_protocol::session::SessionId,
        worktree: &ManagedWorktree,
    ) -> Self {
        Self {
            owner,
            last_seen_branch: worktree.last_seen_branch.clone(),
            worktree: worktree.clone(),
        }
    }

    /// The tree to rebuild once its owner is gone: unlocked, since no session is
    /// left to release a lock naming the owner.
    fn orphaned(self) -> ManagedWorktree {
        self.worktree
            .last_seen_as(self.last_seen_branch)
            .released_if(true)
    }
}

#[derive(Debug)]
pub(crate) enum CreateError {
    NotARepository(PathBuf),
    NoCommits(PathBuf),
    Git(String),
    /// What an earlier removal left could not be deleted, so the session must not run
    /// in it: a later retry would delete what it writes there.
    RemovalUnfinished(String),
}

impl std::fmt::Display for CreateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotARepository(cwd) => write!(
                f,
                "{} is not in a git repository, so it has no worktree to make",
                cwd.display()
            ),
            Self::NoCommits(cwd) => write!(
                f,
                "the repository holding {} has no commit to cut a worktree from",
                cwd.display()
            ),
            Self::Git(message) => write!(f, "git could not make the worktree: {message}"),
            Self::RemovalUnfinished(why) => write!(
                f,
                "an earlier removal left the worktree half deleted, and it could not be finished: {why}"
            ),
        }
    }
}

/// Held from creation until the daemon removes the tree, so lock-respecting removers
/// leave it alone.
const LOCK_PREFIX: &str = "uniji-daemon: session ";

/// The reason a tree carries between `git worktree add` and the session id existing.
const PENDING_LOCK_REASON: &str = "uniji-daemon: session starting";

#[must_use]
pub(crate) fn lock_reason(session_id: &str) -> String {
    format!("{LOCK_PREFIX}{session_id}")
}

/// Adds a worktree under `root` on a new branch cut from the `HEAD` of the
/// checkout holding `cwd`.
///
/// # Errors
///
/// [`CreateError::NotARepository`] when `cwd` is in no git checkout,
/// [`CreateError::NoCommits`] when its `HEAD` names no commit, and
/// [`CreateError::Git`] when git refuses the worktree.
pub(crate) async fn create(
    cwd: &Path,
    root: &Path,
    excluded_from_backups: bool,
) -> Result<ManagedWorktree, CreateError> {
    let main_checkout = main_checkout(cwd)
        .await
        .ok_or_else(|| CreateError::NotARepository(cwd.to_path_buf()))?;
    if git_lines(cwd, &["rev-parse", "--verify", "-q", "HEAD"])
        .await
        .is_none()
    {
        return Err(CreateError::NoCommits(cwd.to_path_buf()));
    }
    let branch = uniji_server::worktree::new_branch();
    let hex = uniji_server::worktree::branch_suffix(&branch);
    let repo_root = main_checkout
        .file_name()
        .map_or_else(|| root.to_path_buf(), |repo| root.join(repo));
    let path = repo_root.join(hex);
    tokio::fs::create_dir_all(&repo_root)
        .await
        .map_err(|error| CreateError::Git(format!("creating {}: {error}", repo_root.display())))?;
    keep_out_of_spotlight(root);
    apply_backup_choice(root, excluded_from_backups);
    let output = uniji_server::repo::detached_git()
        .arg("-C")
        .arg(cwd)
        .args([
            "worktree",
            "add",
            "-q",
            "--lock",
            "--reason",
            PENDING_LOCK_REASON,
        ])
        .args(["-b", &branch])
        .arg(&path)
        .arg("HEAD")
        .stdout(Stdio::null())
        .output()
        .await
        .map_err(|error| CreateError::Git(error.to_string()))?;
    if !output.status.success() {
        return Err(CreateError::Git(crate::redact::child_stderr(
            &output.stderr,
        )));
    }
    Ok(ManagedWorktree {
        path,
        branch,
        main_checkout,
        released: false,
        last_seen_branch: None,
        kept: None,
    })
}

/// Keeps Spotlight from indexing a worktree root.
#[cfg(target_os = "macos")]
fn keep_out_of_spotlight(root: &Path) {
    if let Err(error) = std::fs::write(root.join(".metadata_never_index"), "") {
        tracing::warn!(root = %root.display(), %error, "worktrees stay indexed by Spotlight");
    }
}

#[cfg(not(target_os = "macos"))]
fn keep_out_of_spotlight(_root: &Path) {}

/// Applies `worktrees.exclude-from-backups` to `root`, without waiting: `tmutil` can
/// stall during a backup. A choice turned off removes a marker set earlier.
#[cfg(target_os = "macos")]
pub(crate) fn apply_backup_choice(root: &Path, excluded: bool) {
    let root = root.to_path_buf();
    tokio::spawn(async move { set_backup_exclusion(&root, excluded).await });
}

#[cfg(not(target_os = "macos"))]
pub(crate) fn apply_backup_choice(_root: &Path, _excluded: bool) {}

#[cfg(target_os = "macos")]
fn exclusion_verb(excluded: bool) -> &'static str {
    if excluded {
        "addexclusion"
    } else {
        "removeexclusion"
    }
}

#[cfg(target_os = "macos")]
async fn set_backup_exclusion(root: &Path, excluded: bool) {
    let verb = exclusion_verb(excluded);
    let applied = tokio::process::Command::new("tmutil")
        .arg(verb)
        .arg(root)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .status();
    match tokio::time::timeout(std::time::Duration::from_secs(60), applied).await {
        Ok(Ok(status)) if status.success() => {}
        outcome => {
            tracing::warn!(root = %root.display(), verb, ?outcome, "the worktree backup choice was not applied");
        }
    }
}

/// A submodule's common dir sits under the superproject's `.git/modules`, so its
/// parent is not the checkout: the checkout is `core.worktree`, relative to it.
/// `git worktree list` names the common dir there too (git 2.56).
pub(crate) async fn main_checkout(cwd: &Path) -> Option<PathBuf> {
    let read = git_lines(
        cwd,
        &[
            "rev-parse",
            "--path-format=absolute",
            "--git-dir",
            "--git-common-dir",
            "--show-toplevel",
        ],
    )
    .await?;
    let [git_dir, common_dir, toplevel] = read.as_slice() else {
        return None;
    };
    if git_dir == common_dir {
        return Some(PathBuf::from(toplevel));
    }
    let common_dir = PathBuf::from(common_dir);
    match git_lines(cwd, &["config", "--get", "core.worktree"]).await {
        Some(set) if !set.is_empty() => {
            tokio::fs::canonicalize(common_dir.join(&set[0])).await.ok()
        }
        _ => common_dir.parent().map(Path::to_path_buf),
    }
}

pub(crate) async fn git_lines(cwd: &Path, args: &[&str]) -> Option<Vec<String>> {
    let output = uniji_server::repo::detached_git()
        .arg("-C")
        .arg(cwd)
        .args(args)
        .stderr(Stdio::null())
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    Some(
        String::from_utf8(output.stdout)
            .ok()?
            .lines()
            .map(str::to_owned)
            .collect(),
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Restored {
    AlreadyThere,
    Recreated,
    /// The branch was gone too, so a new one of the same name was cut from the
    /// main checkout's `HEAD`: the session's own commits, if it had any, are not
    /// on it.
    Recut,
    /// The tree is there, but a person took it over: it was left unlocked.
    Released,
    /// Rebuilt, but the archive snapshot was not applied.
    Unrestored(Unapplied),
}

/// An archive snapshot a rebuild could not apply.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Unapplied {
    /// Why it was not applied.
    pub why: String,
    /// The ref its changes stay on.
    pub kept_on: String,
}

/// An agent refuses to load a session whose `cwd` does not exist, so a session
/// whose worktree directory is gone gets it back, on the branch it last had checked
/// out, else the one the daemon minted, when either survived, else one cut from the
/// archive snapshot's base, whose work is then applied. A worktree that is still there
/// keeps the lock it holds, see [`hold`], unless its removal began: what is left of it
/// is deleted and it is rebuilt.
pub(crate) async fn recreate(
    worktree: &ManagedWorktree,
    session_id: &str,
    scratch: &Path,
) -> Result<Restored, CreateError> {
    let _one_rebuild = crate::worktree_removal::hold_off_removal().await;
    rebuild(worktree, session_id, scratch).await
}

/// [`recreate`], for a caller holding [`crate::worktree_removal::hold_off_removal`].
async fn rebuild(
    worktree: &ManagedWorktree,
    session_id: &str,
    scratch: &Path,
) -> Result<Restored, CreateError> {
    let removing =
        crate::worktree_removal::removal_begun(&worktree.main_checkout, session_id).await;
    if tokio::fs::try_exists(&worktree.path).await.unwrap_or(false) {
        if !removing {
            return Ok(match hold(worktree, session_id).await {
                Hold::Held => Restored::AlreadyThere,
                Hold::Released => Restored::Released,
            });
        }
        crate::worktree_removal::finish_removal(worktree, session_id)
            .await
            .map_err(CreateError::RemovalUnfinished)?;
    }
    crate::worktree_removal::forget_removal(&worktree.main_checkout, session_id)
        .await
        .map_err(CreateError::Git)?;
    let surviving = surviving_branch(worktree).await;
    let snapshot = crate::worktree_removal::snapshot_of(&worktree.main_checkout, session_id).await;
    // git refuses a path still registered to a removed worktree and never prunes a locked one,
    // and a released tree can still hold the daemon's lock.
    unlock(worktree, session_id).await;
    let _ = git_lines(&worktree.main_checkout, &["worktree", "prune"]).await;
    let mut add = uniji_server::repo::detached_git();
    add.arg("-C")
        .arg(&worktree.main_checkout)
        .args(["worktree", "add", "-q"]);
    if !worktree.released {
        add.args(["--lock", "--reason", &lock_reason(session_id)]);
    }
    match surviving {
        Some(branch) => add.arg(&worktree.path).arg(branch),
        None => add
            .args(["-b", &worktree.branch])
            .arg(&worktree.path)
            .arg(snapshot.as_ref().map_or("HEAD", |(_, base)| base.as_str())),
    };
    let output = add
        .stdout(Stdio::null())
        .output()
        .await
        .map_err(|error| CreateError::Git(error.to_string()))?;
    if !output.status.success() {
        return Err(CreateError::Git(crate::redact::child_stderr(
            &output.stderr,
        )));
    }
    if snapshot.is_some() {
        match crate::worktree_removal::apply_snapshot(&worktree.path, scratch, session_id).await {
            Ok(_) => {
                tracing::info!(%session_id, path = %worktree.path.display(), "applied the archive snapshot to the rebuilt worktree");
            }
            Err(error) => {
                tracing::warn!(%session_id, path = %worktree.path.display(), %error, "the archive snapshot was not applied; its ref stays");
                return Ok(Restored::Unrestored(Unapplied {
                    why: error,
                    kept_on: crate::worktree_removal::archive_ref(session_id),
                }));
            }
        }
    }
    Ok(if surviving.is_some() || snapshot.is_some() {
        Restored::Recreated
    } else {
        Restored::Recut
    })
}

async fn surviving_branch(worktree: &ManagedWorktree) -> Option<&str> {
    for branch in worktree
        .last_seen_branch
        .iter()
        .chain(std::iter::once(&worktree.branch))
    {
        let branch_ref = format!("refs/heads/{branch}");
        if git_lines(
            &worktree.main_checkout,
            &["rev-parse", "--verify", "--quiet", &branch_ref],
        )
        .await
        .is_some()
        {
            return Some(branch);
        }
    }
    None
}

/// The branch checked out in `path`, or `None` on a detached `HEAD` or no tree.
pub(crate) async fn checked_out_branch(path: &Path) -> Option<String> {
    git_lines(path, &["symbolic-ref", "-q", "HEAD"])
        .await?
        .into_iter()
        .next()
        .and_then(|full| full.strip_prefix("refs/heads/").map(str::to_owned))
}

/// Records the branch checked out in the managed tree `session_id` runs in, when it
/// changed: on the session that made it, and on every fork's reference to it, which
/// an orphaned fork rebuilds from.
pub(crate) async fn observe_branch(state: &crate::state::SharedState, session_id: &str) {
    let Some(path) = ({
        let sessions = state.sessions.lock().await;
        sessions.get(session_id).and_then(|entry| {
            let cwd = entry.cwd.as_deref()?;
            holding(&sessions, cwd)
                .map(|(_, worktree)| worktree.path)
                .or_else(|| {
                    let source = entry.source_worktree.as_ref()?;
                    cwd.starts_with(&source.worktree.path)
                        .then(|| source.worktree.path.clone())
                })
        })
    }) else {
        return;
    };
    let Some(branch) = checked_out_branch(&path).await else {
        return;
    };
    let mut sessions = state.sessions.lock().await;
    let mut owner = None;
    let mut references = Vec::new();
    for (id, entry) in sessions.iter_mut() {
        if let Some(worktree) = entry.worktree.as_mut().filter(|w| w.path == path)
            && worktree
                .last_seen_branch
                .as_ref()
                .unwrap_or(&worktree.branch)
                != &branch
        {
            worktree.last_seen_branch = Some(branch.clone());
            owner = Some(id.clone());
        }
        if let Some(source) = entry
            .source_worktree
            .as_mut()
            .filter(|source| source.worktree.path == path)
            && source
                .last_seen_branch
                .as_ref()
                .unwrap_or(&source.worktree.branch)
                != &branch
        {
            source.last_seen_branch = Some(branch.clone());
            references.push((id.clone(), source.clone()));
        }
    }
    if let Some(owner) = owner {
        crate::session_file::record_worktree_branch(state, &owner, branch).await;
    }
    for (id, source) in references {
        crate::session_file::record_worktree_source(state, &id, source).await;
    }
}

/// The managed worktree holding `cwd`, and the session that made it. A fork runs in
/// its source's worktree and owns none, so the sessions sharing a tree are found
/// by where they run.
pub(crate) fn holding(
    sessions: &std::collections::HashMap<
        uniji_protocol::session::SessionId,
        crate::state::SessionEntry,
    >,
    cwd: &Path,
) -> Option<(uniji_protocol::session::SessionId, ManagedWorktree)> {
    sessions.iter().find_map(|(id, entry)| {
        entry
            .worktree
            .as_ref()
            .filter(|worktree| cwd.starts_with(&worktree.path))
            .map(|worktree| (id.clone(), worktree.clone()))
    })
}

/// The tree a fork made in `cwd` records as its source's: the live owner's record,
/// else the reference the source itself carries when it is a fork too.
pub(crate) fn source_of(
    sessions: &std::collections::HashMap<
        uniji_protocol::session::SessionId,
        crate::state::SessionEntry,
    >,
    source_id: &str,
    cwd: &Path,
) -> Option<SourceWorktree> {
    holding(sessions, cwd)
        .map(|(owner, worktree)| SourceWorktree::of(owner, &worktree))
        .or_else(|| {
            sessions
                .get(source_id)?
                .source_worktree
                .clone()
                .filter(|source| cwd.starts_with(&source.worktree.path))
        })
}

/// A fork or sharer owns no tree of its own, so before it binds, this rebuilds the
/// managed tree its `cwd` is in when archiving removed it: through the owner while it
/// is listed, else from the reference a fork recorded.
///
/// # Errors
///
/// [`CreateError::RemovalUnfinished`]; any other failure is logged and the bind goes on.
pub(crate) async fn restore_shared(
    state: &crate::state::SharedState,
    session_id: &str,
) -> Result<(), CreateError> {
    let found = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(session_id)
            .filter(|entry| entry.worktree.is_none())
            .and_then(|entry| {
                let cwd = entry.cwd.as_deref()?;
                holding(&sessions, cwd).or_else(|| {
                    entry
                        .source_worktree
                        .clone()
                        .filter(|source| cwd.starts_with(&source.worktree.path))
                        .map(|source| (source.owner.clone(), source.orphaned()))
                })
            })
    };
    let Some((owner, worktree)) = found else {
        return Ok(());
    };
    let _one_rebuild = crate::worktree_removal::hold_off_removal().await;
    if worktree.path.exists()
        && !crate::worktree_removal::removal_begun(&worktree.main_checkout, &owner).await
    {
        return Ok(());
    }
    let scratch = crate::checkpoint::scratch_dir(&state.sessions_dir);
    match rebuild(&worktree, &owner, &scratch).await {
        Ok(Restored::Released) => mark_released(state, &owner).await,
        Ok(Restored::Unrestored(unapplied)) => {
            if let Some(entry) = state.sessions.lock().await.get_mut(session_id) {
                entry.pending_worktree_unrestored = Some(unapplied);
            }
        }
        Ok(restored) => {
            tracing::info!(%session_id, %owner, path = %worktree.path.display(), ?restored, "rebuilt the worktree a resuming session shares");
        }
        Err(error @ CreateError::RemovalUnfinished(_)) => return Err(error),
        Err(error) => {
            tracing::warn!(%session_id, %owner, path = %worktree.path.display(), %error, "could not rebuild the worktree a resuming session shares");
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Hold {
    Held,
    /// Unlocked, or locked by someone else: no longer the daemon's tree.
    Released,
}

/// Whether the daemon still holds `worktree` for `session_id`, the session that made
/// it. Its own lock is renamed for the session when it is not yet. A tree gone from
/// disk and from git, as archiving leaves it, is still the daemon's to rebuild;
/// anything else means a person took the tree over, and it is left as found. So is a
/// tree whose removal began, which git may have left half deleted and unregistered.
pub(crate) async fn hold(worktree: &ManagedWorktree, session_id: &str) -> Hold {
    if worktree.released {
        return Hold::Released;
    }
    if crate::worktree_removal::removal_begun(&worktree.main_checkout, session_id).await {
        return Hold::Held;
    }
    match lock_of(worktree).await {
        Some(Lock::Locked(reason)) if reason == lock_reason(session_id) => Hold::Held,
        Some(Lock::Locked(reason)) if reason == PENDING_LOCK_REASON => {
            name_lock(worktree, session_id).await;
            Hold::Held
        }
        None if !worktree.path.exists() => Hold::Held,
        _ => Hold::Released,
    }
}

/// Renames the daemon's pending lock for the session that now owns the tree, and
/// leaves any other lock, or none, as a person left it. git has no verb for it; the
/// reason is the `locked` file in the tree's administrative directory,
/// `git help worktree` § DETAILS. Best-effort: [`hold`] retries.
pub(crate) async fn name_lock(worktree: &ManagedWorktree, session_id: &str) {
    if lock_of(worktree).await != Some(Lock::Locked(PENDING_LOCK_REASON.to_owned())) {
        return;
    }
    let Some(admin) = git_lines(&worktree.path, &["rev-parse", "--absolute-git-dir"])
        .await
        .and_then(|lines| lines.into_iter().next())
    else {
        return;
    };
    let locked = Path::new(&admin).join("locked");
    if let Err(error) = tokio::fs::write(&locked, lock_reason(session_id)).await {
        tracing::warn!(path = %locked.display(), %error, "the worktree lock still reads as pending");
    }
}

/// Gives up the daemon's own lock on a deleted session's tree. A lock someone else
/// set, or none, is left as it is. Best-effort.
pub(crate) async fn unlock(worktree: &ManagedWorktree, session_id: &str) {
    let own = matches!(
        lock_of(worktree).await,
        Some(Lock::Locked(reason)) if reason == lock_reason(session_id) || reason == PENDING_LOCK_REASON
    );
    if own {
        let _ = git_lines(
            &worktree.main_checkout,
            &["worktree", "unlock", &worktree.path.to_string_lossy()],
        )
        .await;
    }
}

/// Records that a person took over the worktree `session_id` made, so it is never
/// relocked or removed again.
pub(crate) async fn mark_released(state: &crate::state::SharedState, session_id: &str) {
    let mut sessions = state.sessions.lock().await;
    let Some(worktree) = sessions
        .get_mut(session_id)
        .and_then(|entry| entry.worktree.as_mut())
        .filter(|worktree| !worktree.released)
    else {
        return;
    };
    worktree.released = true;
    tracing::info!(%session_id, path = %worktree.path.display(), "a person unlocked the session's worktree; it is no longer managed");
    crate::session_file::record_worktree_released(state, session_id).await;
}

/// git lists a worktree by its canonical path, and a removed tree's own path no
/// longer resolves, so its parent is resolved instead.
async fn canonical_even_if_gone(path: &Path) -> PathBuf {
    if let Ok(path) = tokio::fs::canonicalize(path).await {
        return path;
    }
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => tokio::fs::canonicalize(parent)
            .await
            .map_or_else(|_| path.to_path_buf(), |parent| parent.join(name)),
        _ => path.to_path_buf(),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Lock {
    Unlocked,
    Locked(String),
}

/// The tree's lock as `git worktree list --porcelain` reports it, or `None` when
/// git lists no worktree at that path.
async fn lock_of(worktree: &ManagedWorktree) -> Option<Lock> {
    let attributes = listing_of(worktree).await?;
    Some(
        attributes
            .iter()
            .find_map(|line| line.strip_prefix("locked"))
            .map_or(Lock::Unlocked, |reason| {
                Lock::Locked(reason.trim_start().to_owned())
            }),
    )
}

/// The branch git records the tree as having checked out, read from the main checkout,
/// so it answers for a tree whose own files are half deleted.
pub(crate) async fn registered_branch(worktree: &ManagedWorktree) -> Option<String> {
    listing_of(worktree)
        .await?
        .iter()
        .find_map(|line| line.strip_prefix("branch refs/heads/"))
        .map(str::to_owned)
}

/// The lines `git worktree list --porcelain` gives the tree after its `worktree` line,
/// or `None` when git lists no worktree at that path.
async fn listing_of(worktree: &ManagedWorktree) -> Option<Vec<String>> {
    let listed = git_lines(
        &worktree.main_checkout,
        &["worktree", "list", "--porcelain"],
    )
    .await?;
    let path = canonical_even_if_gone(&worktree.path).await;
    let mut lines = listed.into_iter();
    while let Some(line) = lines.next() {
        let Some(listed_path) = line.strip_prefix("worktree ") else {
            continue;
        };
        if Path::new(listed_path) != path && Path::new(listed_path) != worktree.path {
            continue;
        }
        return Some(lines.take_while(|line| !line.is_empty()).collect());
    }
    None
}

/// Undoes [`create`] for a session that was never made. Best-effort: a failure
/// leaves a worktree behind, which `git worktree prune` and `git branch -D` clear.
pub(crate) async fn remove(worktree: &ManagedWorktree) {
    if worktree.released {
        return;
    }
    if let Err(failure) = try_remove(worktree).await {
        tracing::warn!(path = %worktree.path.display(), branch = %worktree.branch, %failure, "an unused worktree was left behind");
    }
}

/// Removes the linked worktree at `path` and the branch it has checked out, for a
/// start whose session was deleted before anyone used it.
///
/// # Errors
///
/// When `path` is not a linked worktree on a branch, or a removal step fails.
pub async fn remove_unused(path: &Path) -> Result<(), String> {
    let branch = git_lines(path, &["symbolic-ref", "--short", "HEAD"])
        .await
        .and_then(|lines| lines.into_iter().next());
    let main = main_checkout(path).await;
    let (Some(branch), Some(main_checkout)) = (branch, main) else {
        return Err(format!("{} is not a worktree on a branch", path.display()));
    };
    if canonical_even_if_gone(&main_checkout).await == canonical_even_if_gone(path).await {
        return Err(format!("{} is a main checkout", path.display()));
    }
    try_remove(&ManagedWorktree {
        path: path.to_path_buf(),
        branch,
        main_checkout,
        released: false,
        last_seen_branch: None,
        kept: None,
    })
    .await
}

/// Every failed step, each with git's own message and the worktree path: `git worktree
/// remove` names only the worktree root, and stops at the first entry it cannot delete.
async fn try_remove(worktree: &ManagedWorktree) -> Result<(), String> {
    let removed = uniji_server::repo::detached_git()
        .arg("-C")
        .arg(&worktree.main_checkout)
        // git removes a locked worktree only when forced twice.
        .args(["worktree", "remove", "--force", "--force"])
        .arg(&worktree.path)
        .stdout(Stdio::null())
        .output()
        .await;
    let deleted = uniji_server::repo::detached_git()
        .arg("-C")
        .arg(&worktree.main_checkout)
        .args(["branch", "-D", &worktree.branch])
        .stdout(Stdio::null())
        .output()
        .await;
    let failures: Vec<String> = [
        failure_of("worktree remove", &worktree.path, removed),
        failure_of("branch -D", &worktree.path, deleted),
    ]
    .into_iter()
    .flatten()
    .collect();
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; "))
    }
}

pub(crate) fn failure_of(
    step: &str,
    path: &Path,
    ran: std::io::Result<std::process::Output>,
) -> Option<String> {
    let said = match ran {
        Ok(output) if output.status.success() => return None,
        Ok(output) => crate::redact::child_stderr(&output.stderr),
        Err(error) => error.to_string(),
    };
    Some(format!("git {step} at {}: {said}", path.display()))
}

#[cfg(test)]
#[cfg(target_os = "macos")]
mod tests {
    use super::*;

    fn carries_the_marker(root: &Path) -> bool {
        std::process::Command::new("xattr")
            .args(["-p", "com.apple.metadata:com_apple_backup_excludeItem"])
            .arg(root)
            .output()
            .unwrap()
            .status
            .success()
    }

    #[test]
    fn a_choice_names_the_verb_that_applies_it() {
        assert_eq!(exclusion_verb(true), "addexclusion");
        assert_eq!(exclusion_verb(false), "removeexclusion");
    }

    #[tokio::test]
    #[ignore = "two real tmutil calls, ~11s each on macOS"]
    async fn the_backup_choice_sets_and_then_removes_the_marker() {
        let root = tempfile::tempdir().unwrap();

        set_backup_exclusion(root.path(), true).await;
        assert!(carries_the_marker(root.path()));

        set_backup_exclusion(root.path(), false).await;
        assert!(!carries_the_marker(root.path()));
    }
}

#[cfg(test)]
#[cfg(unix)]
mod removal_tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn git(dir: &Path, args: &[&str]) {
        let status = crate::testing::fixture_git(dir)
            .args(args)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?}");
    }

    fn set_mode(path: &Path, mode: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    #[tokio::test]
    async fn a_removal_that_fails_part_way_is_reported_with_the_worktree_path() {
        let tmp = tempfile::tempdir().unwrap();
        let main_checkout = tmp.path().join("main");
        std::fs::create_dir_all(main_checkout.join("sub")).unwrap();
        std::fs::write(main_checkout.join("sub/stuck.txt"), "x").unwrap();
        std::fs::write(main_checkout.join("top.txt"), "x").unwrap();
        git(&main_checkout, &["init", "-q"]);
        git(&main_checkout, &["add", "-A"]);
        git(&main_checkout, &["commit", "-q", "-m", "files"]);
        let path = tmp.path().join("tree");
        git(
            &main_checkout,
            &[
                "worktree",
                "add",
                "-q",
                "--lock",
                "-b",
                "wip",
                path.to_str().unwrap(),
            ],
        );
        set_mode(&path.join("sub"), 0o555);
        let worktree = ManagedWorktree {
            path: path.clone(),
            branch: "wip".to_owned(),
            main_checkout,
            released: false,
            last_seen_branch: None,
            kept: None,
        };

        let outcome = try_remove(&worktree).await;

        set_mode(&path.join("sub"), 0o755);
        match outcome {
            Ok(()) => assert!(
                !path.exists(),
                "removal reported success over a surviving tree"
            ),
            Err(failure) => {
                assert!(failure.contains(&path.display().to_string()), "{failure}");
                assert!(path.join("sub/stuck.txt").exists(), "{failure}");
            }
        }
    }

    #[tokio::test]
    async fn an_unused_tree_is_never_read_as_a_main_checkout() {
        let tmp = tempfile::tempdir().unwrap();
        let main_checkout = tmp.path().join("main");
        std::fs::create_dir_all(&main_checkout).unwrap();
        git(&main_checkout, &["init", "-q", "-b", "main"]);
        git(
            &main_checkout,
            &["commit", "-q", "--allow-empty", "-m", "first"],
        );

        let refused = remove_unused(&main_checkout).await;

        assert!(refused.is_err_and(|why| why.contains("main checkout")));
        assert!(main_checkout.join(".git").exists());
    }

    #[tokio::test]
    async fn a_tree_a_person_took_over_is_not_removed() {
        let tmp = tempfile::tempdir().unwrap();
        let main_checkout = tmp.path().join("main");
        std::fs::create_dir_all(&main_checkout).unwrap();
        git(&main_checkout, &["init", "-q"]);
        git(
            &main_checkout,
            &["commit", "-q", "--allow-empty", "-m", "c"],
        );
        let path = tmp.path().join("tree");
        git(
            &main_checkout,
            &["worktree", "add", "-q", "-b", "wip", path.to_str().unwrap()],
        );
        let worktree = ManagedWorktree {
            path: path.clone(),
            branch: "wip".to_owned(),
            main_checkout,
            released: true,
            last_seen_branch: None,
            kept: None,
        };

        remove(&worktree).await;

        assert!(path.exists(), "the person's tree stays");
    }

    fn repository(tmp: &Path) -> PathBuf {
        let main_checkout = tmp.join("main");
        std::fs::create_dir_all(&main_checkout).unwrap();
        git(&main_checkout, &["init", "-q"]);
        git(
            &main_checkout,
            &["commit", "-q", "--allow-empty", "-m", "c"],
        );
        main_checkout
    }

    #[tokio::test]
    async fn naming_the_lock_keeps_a_takeover_made_while_the_session_started() {
        let tmp = tempfile::tempdir().unwrap();
        let worktree = create(&repository(tmp.path()), &tmp.path().join("trees"), false)
            .await
            .unwrap();
        let path = worktree.path.to_str().unwrap();
        git(&worktree.main_checkout, &["worktree", "unlock", path]);
        git(
            &worktree.main_checkout,
            &["worktree", "lock", "--reason", "mine", path],
        );

        name_lock(&worktree, "s").await;

        assert_eq!(
            lock_of(&worktree).await,
            Some(Lock::Locked("mine".to_owned()))
        );
    }

    #[tokio::test]
    async fn a_released_tree_that_went_missing_comes_back_unlocked() {
        let tmp = tempfile::tempdir().unwrap();
        let worktree = create(&repository(tmp.path()), &tmp.path().join("trees"), false)
            .await
            .unwrap()
            .released_if(true);
        let path = worktree.path.to_str().unwrap();
        git(&worktree.main_checkout, &["worktree", "unlock", path]);
        git(&worktree.main_checkout, &["worktree", "remove", path]);

        let restored = recreate(&worktree, "s", &tmp.path().join("scratch"))
            .await
            .unwrap();

        assert_eq!(restored, Restored::Recreated);
        assert_eq!(lock_of(&worktree).await, Some(Lock::Unlocked));
    }

    #[tokio::test]
    async fn a_missing_tree_comes_back_on_the_branch_the_session_renamed_it_to() {
        let tmp = tempfile::tempdir().unwrap();
        let made = create(&repository(tmp.path()), &tmp.path().join("trees"), false)
            .await
            .unwrap();
        name_lock(&made, "s").await;
        git(
            &made.path,
            &["commit", "-q", "--allow-empty", "-m", "session work"],
        );
        git(&made.path, &["branch", "-m", "feat/x"]);
        let seen = checked_out_branch(&made.path).await;
        let path = made.path.to_str().unwrap();
        git(&made.main_checkout, &["worktree", "unlock", path]);
        git(&made.main_checkout, &["worktree", "remove", path]);
        let worktree = made.last_seen_as(seen);

        let restored = recreate(&worktree, "s", &tmp.path().join("scratch"))
            .await
            .unwrap();

        assert_eq!(restored, Restored::Recreated);
        assert_eq!(
            checked_out_branch(&worktree.path).await.as_deref(),
            Some("feat/x")
        );
        let subject = git_lines(&worktree.path, &["log", "-1", "--format=%s"]).await;
        assert_eq!(subject, Some(vec!["session work".to_owned()]));
        assert_eq!(
            lock_of(&worktree).await,
            Some(Lock::Locked(lock_reason("s")))
        );
    }

    #[tokio::test]
    async fn a_snapshot_the_rebuilt_tree_cannot_take_is_reported_with_the_tree() {
        let tmp = tempfile::tempdir().unwrap();
        let made = create(&repository(tmp.path()), &tmp.path().join("trees"), false)
            .await
            .unwrap();
        name_lock(&made, "s").await;
        let main = &made.main_checkout;
        let tree = git_lines(main, &["rev-parse", "HEAD^{tree}"])
            .await
            .and_then(|lines| lines.into_iter().next())
            .unwrap();
        let commit = |args: &[&str]| {
            let mut full = vec!["commit-tree", tree.as_str(), "-m", "x"];
            full.extend_from_slice(args);
            let lines = crate::testing::fixture_git(main)
                .args(full)
                .output()
                .unwrap()
                .stdout;
            String::from_utf8(lines).unwrap().trim().to_owned()
        };
        let unrelated_base = commit(&[]);
        let snapshot = commit(&["-p", &unrelated_base]);
        git(
            main,
            &[
                "update-ref",
                &crate::worktree_removal::archive_ref("s"),
                &snapshot,
            ],
        );
        let path = made.path.to_str().unwrap();
        git(main, &["worktree", "unlock", path]);
        git(main, &["worktree", "remove", path]);

        let restored = recreate(&made, "s", &tmp.path().join("scratch"))
            .await
            .unwrap();

        assert!(
            matches!(&restored, Restored::Unrestored(unapplied) if unapplied.why.contains(&unrelated_base)),
            "{restored:?}"
        );
        assert!(made.path.exists(), "the tree is rebuilt all the same");
    }

    #[tokio::test]
    async fn a_missing_tree_is_recut_only_when_no_branch_it_had_survives() {
        let tmp = tempfile::tempdir().unwrap();
        let made = create(&repository(tmp.path()), &tmp.path().join("trees"), false)
            .await
            .unwrap();
        name_lock(&made, "s").await;
        git(&made.path, &["branch", "-m", "feat/x"]);
        let path = made.path.to_str().unwrap();
        git(&made.main_checkout, &["worktree", "unlock", path]);
        git(&made.main_checkout, &["worktree", "remove", path]);
        git(&made.main_checkout, &["branch", "-D", "feat/x"]);
        let worktree = made.last_seen_as(Some("feat/x".to_owned()));

        let restored = recreate(&worktree, "s", &tmp.path().join("scratch"))
            .await
            .unwrap();

        assert_eq!(restored, Restored::Recut);
        assert_eq!(
            checked_out_branch(&worktree.path).await.as_deref(),
            Some(worktree.branch.as_str())
        );
    }
}
