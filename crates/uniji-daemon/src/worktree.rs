//! The worktree a session asked for with `session/new`'s `worktree: {}`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError, Weak};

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
    pub(crate) kept: Option<KeptTree>,
}

/// A tree an archive left on disk: why, in the words a client reads, and whether a later sweep
/// may find the reason gone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeptTree {
    pub(crate) why: String,
    pub(crate) passes: bool,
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
    pub(crate) fn kept_as(self, kept: Option<KeptTree>) -> Self {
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
            kept: self.kept.as_ref().map(|kept| kept.why.clone()),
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
    #[cfg(test)]
    pub(crate) fn sample() -> Self {
        Self {
            owner: "claude:1:acp-1".to_string(),
            worktree: ManagedWorktree {
                path: "/tmp/worktrees/x".into(),
                branch: "uniji/x".to_string(),
                main_checkout: "/tmp/project".into(),
                released: false,
                last_seen_branch: None,
                kept: None,
            },
            last_seen_branch: Some("feat/x".to_string()),
        }
    }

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
    /// git made the tree and then failed, as it does when the repository's `post-checkout`
    /// hook fails. The tree was removed.
    MadeThenFailed(String),
    /// What an earlier removal left could not be deleted, so the session must not run
    /// in it: a later retry would delete what it writes there.
    RemovalUnfinished(String),
    /// A `PostWorktreeCreate` hook refused the tree. The text says where its removal failed.
    Refused(String),
}

impl CreateError {
    /// Whether the session must not start, rather than go on without its tree.
    pub(crate) fn holds_the_session(&self) -> bool {
        matches!(
            self,
            Self::MadeThenFailed(_) | Self::RemovalUnfinished(_) | Self::Refused(_)
        )
    }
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
            Self::MadeThenFailed(message) => write!(
                f,
                "git made the worktree and then failed, as when a post-checkout hook fails: {message}"
            ),
            Self::RemovalUnfinished(why) => write!(
                f,
                "an earlier removal left the worktree half deleted, and it could not be finished: {why}"
            ),
            Self::Refused(why) => write!(f, "the worktree was refused: {why}"),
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
/// [`CreateError::Git`] or [`CreateError::MadeThenFailed`] when git fails.
pub(crate) async fn create(
    cwd: &Path,
    root: &Path,
    excluded_from_backups: bool,
) -> Result<ManagedWorktree, CreateError> {
    let main_checkout = main_checkout(cwd)
        .await
        .ok_or_else(|| CreateError::NotARepository(cwd.to_path_buf()))?;
    let cut_from = git_lines(cwd, &["rev-parse", "--verify", "-q", "HEAD"])
        .await
        .and_then(|lines| lines.into_iter().next())
        .ok_or_else(|| CreateError::NoCommits(cwd.to_path_buf()))?;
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
    let made = ManagedWorktree {
        path,
        branch,
        main_checkout,
        released: false,
        last_seen_branch: None,
        kept: None,
    };
    let mut add = uniji_server::repo::detached_git();
    add.arg("-C")
        .arg(cwd)
        .args([
            "worktree",
            "add",
            "-q",
            "--lock",
            "--reason",
            PENDING_LOCK_REASON,
        ])
        .args(["-b", &made.branch])
        .arg(&made.path)
        .arg("HEAD");
    match add_tree(&mut add, &made).await {
        Ok(()) => Ok(made),
        Err(CreateError::MadeThenFailed(why)) => {
            let deleted = crate::worktree_removal::delete_directory(&made.path).await;
            if let Some(failure) = unregister(&made).await {
                tracing::warn!(path = %made.path.display(), %failure, "an unused worktree was left registered");
            }
            drop_cut_branch(&made, &cut_from).await;
            Err(CreateError::MadeThenFailed(refusal(why, deleted)))
        }
        Err(error) => {
            drop_cut_branch(&made, &cut_from).await;
            Err(error)
        }
    }
}

/// Runs `add`, the `git worktree add` that makes `worktree`.
///
/// # Errors
///
/// [`CreateError::MadeThenFailed`] when git registered the tree all the same, which the caller
/// removes, else [`CreateError::Git`]: a directory at its path is then not one git made.
async fn add_tree(
    add: &mut tokio::process::Command,
    worktree: &ManagedWorktree,
) -> Result<(), CreateError> {
    let failure = match add.stdout(Stdio::null()).output().await {
        Ok(output) if output.status.success() => return Ok(()),
        Ok(output) if output.stderr.is_empty() => output.status.to_string(),
        Ok(output) => crate::redact::child_stderr(&output.stderr),
        Err(error) => error.to_string(),
    };
    if listing_of(worktree).await.is_some() {
        Err(CreateError::MadeThenFailed(failure))
    } else {
        Err(CreateError::Git(failure))
    }
}

/// Deletes the branch a failed `git worktree add -b` may have cut for `worktree`, only while it is
/// still on `cut_from` and checked out nowhere: the add also fails on a branch it did not cut.
async fn drop_cut_branch(worktree: &ManagedWorktree, cut_from: &str) {
    let branch_ref = format!("refs/heads/{}", worktree.branch);
    let checked_out = format!("branch {branch_ref}");
    let listed = git_lines(
        &worktree.main_checkout,
        &["worktree", "list", "--porcelain"],
    )
    .await;
    if listed.is_some_and(|lines| !lines.contains(&checked_out)) {
        let _ = git_lines(
            &worktree.main_checkout,
            &["update-ref", "-d", &branch_ref, cut_from],
        )
        .await;
    }
}

/// [`create`], then the files `.worktreeinclude` lists and the `PostWorktreeCreate` hooks.
///
/// # Errors
///
/// As [`create`], and [`CreateError::Refused`] when a hook refused the tree.
pub(crate) async fn create_prepared(
    cwd: &Path,
    root: &Path,
    excluded_from_backups: bool,
    preparing: Preparing<'_>,
) -> Result<ManagedWorktree, CreateError> {
    let made = create(cwd, root, excluded_from_backups).await?;
    if let Err(why) = preparing.prepare(&made, false).await {
        // git stops at a directory a hook left unwritable.
        let deleted = crate::worktree_removal::delete_directory(&made.path).await;
        remove(&made).await;
        return Err(CreateError::Refused(refusal(why, deleted)));
    }
    Ok(made)
}

/// `why` a tree was refused, and what kept it on disk when it could not be deleted.
fn refusal(why: String, deleted: Result<(), String>) -> String {
    match deleted {
        Ok(()) => why,
        Err(left) => format!("{why}; the worktree was left behind: {left}"),
    }
}

/// What a tree gets between git making it and an agent starting in it.
#[derive(Clone, Copy)]
pub(crate) struct Preparing<'a> {
    pub(crate) hooks: &'a crate::hooks::Hooks,
    /// The agent about to start.
    pub(crate) agent: &'a str,
}

impl Preparing<'_> {
    async fn prepare(self, worktree: &ManagedWorktree, recreated: bool) -> Result<(), String> {
        crate::worktree_include::copy(worktree).await;
        self.hooks
            .worktree_made(self.agent, worktree, recreated)
            .await
    }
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

/// A tree `rebuild` made, not yet prepared.
struct Rebuilt {
    restored: Restored,
    /// The commit its branch was cut from with it, none of the session's having survived.
    cut_from: Option<String>,
    /// The commit its removal ref is on: the snapshot's, or the one it was cut from.
    commit: String,
    snapshot_applied: bool,
}

/// The rebuilds under way, by tree. A second session of the tree waits here for the first to
/// be done, and one of another tree does not.
static REBUILDING: Mutex<Option<HashMap<PathBuf, Weak<tokio::sync::Mutex<()>>>>> = Mutex::new(None);

async fn one_rebuild_of(path: &Path) -> tokio::sync::OwnedMutexGuard<()> {
    let turn = {
        let mut held = REBUILDING.lock().unwrap_or_else(PoisonError::into_inner);
        let held = held.get_or_insert_default();
        held.retain(|_, turn| turn.strong_count() > 0);
        let standing = held.get(path).and_then(Weak::upgrade);
        standing.unwrap_or_else(|| {
            let turn = Arc::default();
            held.insert(path.to_path_buf(), Arc::downgrade(&turn));
            turn
        })
    };
    turn.lock_owned().await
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
    preparing: Preparing<'_>,
) -> Result<Restored, CreateError> {
    let _one_rebuild = one_rebuild_of(&worktree.path).await;
    recreate_alone(worktree, session_id, scratch, preparing).await
}

/// [`recreate`], for a caller holding [`one_rebuild_of`].
async fn recreate_alone(
    worktree: &ManagedWorktree,
    session_id: &str,
    scratch: &Path,
    preparing: Preparing<'_>,
) -> Result<Restored, CreateError> {
    let rebuilt = {
        let _no_removal = crate::worktree_removal::hold_off_removal().await;
        if let Some(standing) = standing(worktree, session_id).await? {
            return Ok(standing);
        }
        rebuild(worktree, session_id, scratch).await?
    };
    let prepared = preparing.prepare(worktree, true).await;
    let _no_removal = crate::worktree_removal::hold_off_removal().await;
    match prepared {
        Ok(()) => keep(worktree, session_id, rebuilt).await,
        Err(why) => {
            let discarded = discard(worktree, session_id, rebuilt.cut_from.as_deref()).await;
            Err(CreateError::Refused(refusal(why, discarded)))
        }
    }
}

/// The tree as it is when it is still there, deleting it when its removal began.
async fn standing(
    worktree: &ManagedWorktree,
    session_id: &str,
) -> Result<Option<Restored>, CreateError> {
    if !tokio::fs::try_exists(&worktree.path).await.unwrap_or(false) {
        return Ok(None);
    }
    if crate::worktree_removal::removal_begun(&worktree.main_checkout, session_id).await {
        crate::worktree_removal::finish_removal(worktree, session_id)
            .await
            .map_err(CreateError::RemovalUnfinished)?;
        return Ok(None);
    }
    Ok(Some(match hold(worktree, session_id).await {
        Hold::Held => Restored::AlreadyThere,
        Hold::Released => Restored::Released,
    }))
}

/// Makes a tree that is gone again. Until [`keep`], its removal ref stands and a snapshot it is
/// rebuilt from keeps its own, so a restart before then starts over.
async fn rebuild(
    worktree: &ManagedWorktree,
    session_id: &str,
    scratch: &Path,
) -> Result<Rebuilt, CreateError> {
    crate::worktree_removal::forget_removal(&worktree.main_checkout, session_id)
        .await
        .map_err(CreateError::Git)?;
    let surviving = surviving_branch(worktree).await;
    let snapshot = crate::worktree_removal::snapshot_of(&worktree.main_checkout, session_id).await;
    // git refuses a path still registered to a removed worktree and never prunes a locked one,
    // and a released tree can still hold the daemon's lock.
    unlock(worktree, session_id).await;
    let _ = git_lines(&worktree.main_checkout, &["worktree", "prune"]).await;
    let commit = if let Some((commit, _)) = &snapshot {
        commit.clone()
    } else {
        let cut_from = surviving.map_or("HEAD".to_owned(), |name| format!("refs/heads/{name}"));
        let rev = format!("{cut_from}^{{commit}}");
        git_lines(
            &worktree.main_checkout,
            &["rev-parse", "--verify", "-q", &rev],
        )
        .await
        .and_then(|lines| lines.into_iter().next())
        .ok_or_else(|| CreateError::NoCommits(worktree.main_checkout.clone()))?
    };
    crate::worktree_removal::begin_rebuild(&worktree.main_checkout, session_id, &commit)
        .await
        .map_err(CreateError::Git)?;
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
    let cut_from = surviving.is_none().then(|| {
        snapshot
            .as_ref()
            .map_or_else(|| commit.clone(), |(_, base)| base.clone())
    });
    match add_tree(&mut add, worktree).await {
        Ok(()) => {}
        Err(CreateError::MadeThenFailed(why)) => {
            let discarded = discard(worktree, session_id, cut_from.as_deref()).await;
            return Err(CreateError::MadeThenFailed(refusal(why, discarded)));
        }
        Err(error) => {
            if let Some(cut_from) = &cut_from {
                drop_cut_branch(worktree, cut_from).await;
            }
            // The session goes on without its tree, and whatever comes to stand there is its own.
            crate::worktree_removal::forget_removal(&worktree.main_checkout, session_id)
                .await
                .map_err(CreateError::RemovalUnfinished)?;
            return Err(error);
        }
    }
    let mut restored = if surviving.is_some() || snapshot.is_some() {
        Restored::Recreated
    } else {
        Restored::Recut
    };
    let mut snapshot_applied = false;
    if let Some((commit, base)) = &snapshot {
        let applied =
            crate::worktree_removal::apply_snapshot(&worktree.path, scratch, (commit, base)).await;
        snapshot_applied = applied.is_ok();
        if let Err(error) = applied {
            tracing::warn!(%session_id, path = %worktree.path.display(), %error, "the archive snapshot was not applied; its ref stays");
            restored = Restored::Unrestored(Unapplied {
                why: error,
                kept_on: crate::worktree_removal::archive_ref(session_id),
            });
        }
    }
    Ok(Rebuilt {
        restored,
        cut_from,
        commit,
        snapshot_applied,
    })
}

/// Hands a prepared tree to its session. For a caller holding
/// [`crate::worktree_removal::hold_off_removal`], as [`discard`] is.
async fn keep(
    worktree: &ManagedWorktree,
    session_id: &str,
    rebuilt: Rebuilt,
) -> Result<Restored, CreateError> {
    crate::worktree_removal::keep_rebuilt(
        &worktree.main_checkout,
        session_id,
        &rebuilt.commit,
        rebuilt.snapshot_applied,
    )
    .await
    .map_err(CreateError::RemovalUnfinished)?;
    if rebuilt.snapshot_applied {
        tracing::info!(%session_id, path = %worktree.path.display(), "applied the archive snapshot to the rebuilt worktree");
    }
    Ok(rebuilt.restored)
}

/// Undoes [`rebuild`] for a tree git or a hook failed. The snapshot stays for the next one.
///
/// # Errors
///
/// Why the tree is still there. Its removal ref is too, so the next resume deletes it.
async fn discard(
    worktree: &ManagedWorktree,
    session_id: &str,
    cut_from: Option<&str>,
) -> Result<(), String> {
    crate::worktree_removal::finish_removal(worktree, session_id).await?;
    if let Some(cut_from) = cut_from {
        drop_cut_branch(worktree, cut_from).await;
    }
    Ok(())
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
/// One that [`CreateError::holds_the_session`]; any other failure is logged and the bind goes on.
pub(crate) async fn restore_shared(
    state: &std::sync::Arc<crate::state::SharedState>,
    session_id: &str,
) -> Result<(), CreateError> {
    let found = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(session_id)
            .filter(|entry| entry.worktree.is_none())
            .and_then(|entry| {
                let cwd = entry.cwd.as_deref()?;
                let (owner, tree) = holding(&sessions, cwd).or_else(|| {
                    entry
                        .source_worktree
                        .clone()
                        .filter(|source| cwd.starts_with(&source.worktree.path))
                        .map(|source| (source.owner.clone(), source.orphaned()))
                })?;
                Some((owner, tree, entry.adapter.clone()))
            })
    };
    let Some((owner, worktree, agent)) = found else {
        return Ok(());
    };
    let _one_rebuild = one_rebuild_of(&worktree.path).await;
    let stands = {
        let _no_removal = crate::worktree_removal::hold_off_removal().await;
        worktree.path.exists()
            && !crate::worktree_removal::removal_begun(&worktree.main_checkout, &owner).await
    };
    if stands {
        return Ok(());
    }
    let scratch = crate::checkpoint::scratch_dir(&state.sessions_dir);
    let preparing = Preparing {
        hooks: &state.hooks,
        agent: &agent,
    };
    match recreate_alone(&worktree, &owner, &scratch, preparing).await {
        Ok(Restored::Released) => mark_released(state, &owner).await,
        Ok(Restored::Unrestored(unapplied)) => {
            if let Some(entry) = state.sessions.lock().await.get_mut(session_id) {
                entry.pending_worktree_unrestored = Some(unapplied);
            }
        }
        Ok(restored) => {
            tracing::info!(%session_id, %owner, path = %worktree.path.display(), ?restored, "rebuilt the worktree a resuming session shares");
        }
        Err(error) if error.holds_the_session() => return Err(error),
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
/// relocked or removed again, and nothing is left to say why an archive kept it.
pub(crate) async fn mark_released(
    state: &std::sync::Arc<crate::state::SharedState>,
    session_id: &str,
) {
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
    drop(sessions);
    crate::worktree_removal::set_kept(state, session_id, None).await;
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
    let left = unregister(worktree).await;
    let deleted = uniji_server::repo::detached_git()
        .arg("-C")
        .arg(&worktree.main_checkout)
        .args(["branch", "-D", &worktree.branch])
        .stdout(Stdio::null())
        .output()
        .await;
    let failures: Vec<String> = [left, failure_of("branch -D", &worktree.path, deleted)]
        .into_iter()
        .flatten()
        .collect();
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; "))
    }
}

/// Has git remove the tree and its registration, answering why it could not.
async fn unregister(worktree: &ManagedWorktree) -> Option<String> {
    let removed = uniji_server::repo::detached_git()
        .arg("-C")
        .arg(&worktree.main_checkout)
        // git removes a locked worktree only when forced twice.
        .args(["worktree", "remove", "--force", "--force"])
        .arg(&worktree.path)
        .stdout(Stdio::null())
        .output()
        .await;
    failure_of("worktree remove", &worktree.path, removed)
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

    fn unhooked() -> Preparing<'static> {
        static NONE: std::sync::LazyLock<crate::hooks::Hooks> =
            std::sync::LazyLock::new(crate::hooks::Hooks::default);
        Preparing {
            hooks: &NONE,
            agent: "a",
        }
    }

    #[tokio::test]
    async fn a_rebuild_cut_short_with_no_snapshot_starts_over() {
        let tmp = tempfile::tempdir().unwrap();
        let made = create(&repository(tmp.path()), &tmp.path().join("trees"), false)
            .await
            .unwrap();
        name_lock(&made, "s").await;
        let path = made.path.to_str().unwrap();
        git(&made.main_checkout, &["worktree", "unlock", path]);
        git(&made.main_checkout, &["worktree", "remove", path]);
        let stalling: uniji_config::Hook = serde_json::from_value(serde_json::json!({
            "event": "PostWorktreeCreate",
            "command": "sh -c 'touch started; sleep 60'",
        }))
        .unwrap();
        let hooks = crate::hooks::Hooks::new(vec![stalling], None);
        let stalled = Preparing {
            hooks: &hooks,
            agent: "a",
        };
        let scratch = tmp.path().join("scratch");
        let started = async {
            while !made.path.join("started").exists() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        };
        tokio::select! {
            ended = recreate(&made, "s", &scratch, stalled) => panic!("{ended:?}"),
            () = started => {}
        }

        let restored = recreate(&made, "s", &scratch, unhooked()).await.unwrap();

        assert_eq!(restored, Restored::Recreated);
        assert!(!made.path.join("started").exists(), "the tree is made anew");
        let again = recreate(&made, "s", &scratch, unhooked()).await.unwrap();
        assert_eq!(again, Restored::AlreadyThere, "and then kept");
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

        let restored = recreate(&worktree, "s", &tmp.path().join("scratch"), unhooked())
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

        let restored = recreate(&worktree, "s", &tmp.path().join("scratch"), unhooked())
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

        let restored = recreate(&made, "s", &tmp.path().join("scratch"), unhooked())
            .await
            .unwrap();

        assert!(
            matches!(&restored, Restored::Unrestored(unapplied) if unapplied.why.contains(&unrelated_base)),
            "{restored:?}"
        );
        assert!(made.path.exists(), "the tree is rebuilt all the same");
    }

    #[tokio::test]
    async fn a_rebuild_git_refuses_outright_leaves_no_tree_marked_for_removal() {
        let tmp = tempfile::tempdir().unwrap();
        let made = create(&repository(tmp.path()), &tmp.path().join("trees"), false)
            .await
            .unwrap();
        name_lock(&made, "s").await;
        let main = &made.main_checkout;
        let path = made.path.to_str().unwrap();
        git(main, &["worktree", "unlock", path]);
        git(main, &["worktree", "remove", path]);
        git(main, &["checkout", "-q", &made.branch]);

        let refused = recreate(&made, "s", &tmp.path().join("scratch"), unhooked())
            .await
            .unwrap_err();

        assert!(matches!(refused, CreateError::Git(_)), "{refused:?}");
        assert!(!made.path.exists());
        assert!(!crate::worktree_removal::removal_begun(main, "s").await);
    }

    #[tokio::test]
    async fn a_directory_git_refuses_to_use_is_not_read_as_a_tree_it_made() {
        let tmp = tempfile::tempdir().unwrap();
        let main_checkout = repository(tmp.path());
        let path = tmp.path().join("theirs");
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join("notes"), "theirs").unwrap();
        let theirs = ManagedWorktree {
            path: path.clone(),
            branch: "b".to_owned(),
            main_checkout: main_checkout.clone(),
            released: false,
            last_seen_branch: None,
            kept: None,
        };
        let mut add = uniji_server::repo::detached_git();
        add.arg("-C")
            .arg(&main_checkout)
            .args(["worktree", "add", "-q", "-b", "b"])
            .arg(&path);

        let refused = add_tree(&mut add, &theirs).await.unwrap_err();

        assert!(matches!(refused, CreateError::Git(_)), "{refused:?}");
    }

    #[tokio::test]
    async fn a_rebuild_git_cannot_make_leaves_no_branch_to_read_as_the_sessions() {
        let tmp = tempfile::tempdir().unwrap();
        let made = create(&repository(tmp.path()), &tmp.path().join("trees"), false)
            .await
            .unwrap();
        name_lock(&made, "s").await;
        let main = &made.main_checkout;
        let path = made.path.to_str().unwrap();
        git(main, &["worktree", "unlock", path]);
        git(main, &["worktree", "remove", path]);
        git(main, &["branch", "-D", &made.branch]);
        let trees = made.path.parent().unwrap();
        set_mode(trees, 0o500);

        let refused = recreate(&made, "s", &tmp.path().join("scratch"), unhooked()).await;

        set_mode(trees, 0o700);
        assert!(matches!(refused, Err(CreateError::Git(_))), "{refused:?}");
        assert_eq!(surviving_branch(&made).await, None);
    }

    #[tokio::test]
    async fn a_branch_that_appears_before_the_tree_is_made_keeps_its_commits() {
        let tmp = tempfile::tempdir().unwrap();
        let made = create(&repository(tmp.path()), &tmp.path().join("trees"), false)
            .await
            .unwrap();
        name_lock(&made, "s").await;
        git(
            &made.path,
            &["commit", "-q", "--allow-empty", "-m", "session work"],
        );
        let main = &made.main_checkout;
        let branch_ref = format!("refs/heads/{}", made.branch);
        let work = git_lines(main, &["rev-parse", &branch_ref]).await.unwrap();
        let path = made.path.to_str().unwrap();
        git(main, &["worktree", "unlock", path]);
        git(main, &["worktree", "remove", path]);
        git(main, &["branch", "-D", &made.branch]);
        // Runs as the rebuild writes its removal ref, after it found no branch.
        let hooks = tmp.path().join("hooks");
        std::fs::create_dir(&hooks).unwrap();
        let hook = hooks.join("reference-transaction");
        let script = format!(
            "#!/bin/sh\n[ \"$1\" = committed ] || exit 0\nwhile read -r _ new name; do\n\
             case \"$new $name\" in 0000*) ;; *' refs/uniji/removing/'*) \
             git update-ref {branch_ref} {} ;; esac\ndone\n",
            work[0]
        );
        std::fs::write(&hook, script).unwrap();
        set_mode(&hook, 0o755);
        git(main, &["config", "core.hooksPath", hooks.to_str().unwrap()]);

        let refused = recreate(&made, "s", &tmp.path().join("scratch"), unhooked()).await;

        let Err(CreateError::Git(said)) = refused else {
            panic!("{refused:?}");
        };
        assert!(said.contains("already exists"), "{said}");
        let kept = git_lines(main, &["rev-parse", "--verify", "-q", &branch_ref]).await;
        assert_eq!(kept, Some(work));
    }

    #[tokio::test]
    async fn a_cut_branch_is_deleted_only_unmoved_and_checked_out_nowhere() {
        let tmp = tempfile::tempdir().unwrap();
        let made = create(&repository(tmp.path()), &tmp.path().join("trees"), false)
            .await
            .unwrap();
        let main = &made.main_checkout;
        let head = git_lines(main, &["rev-parse", "HEAD"]).await.unwrap();

        drop_cut_branch(&made, &head[0]).await;
        assert!(surviving_branch(&made).await.is_some(), "checked out");

        assert_eq!(unregister(&made).await, None);
        drop_cut_branch(&made, &head[0]).await;
        assert_eq!(surviving_branch(&made).await, None);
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

        let restored = recreate(&worktree, "s", &tmp.path().join("scratch"), unhooked())
            .await
            .unwrap();

        assert_eq!(restored, Restored::Recut);
        assert_eq!(
            checked_out_branch(&worktree.path).await.as_deref(),
            Some(worktree.branch.as_str())
        );
    }
}
