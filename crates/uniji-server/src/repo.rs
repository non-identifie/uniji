//! Which git repository a session's directory belongs to.
//!
//! A session list of more than a few rows needs a short name for *where* each
//! session is working, and `cwd`'s last component is the obvious candidate. It
//! is wrong exactly when an agent is working in a git worktree: the directory
//! is then named after the branch, so every row reports a task slug and none
//! reports a project.
//!
//! The daemon answers it rather than the client because only the daemon can.
//! A client holds a path and nothing else, so the best it could do is pattern-
//! match a directory layout — which hardcodes one tool's convention and still
//! misses `git worktree add ../anywhere`. The daemon is on the host, so it can
//! ask git, which is the only thing that actually knows.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use tokio::process::Command;

/// The name of the repository `cwd` sits in, or `None` when there is no answer.
///
/// `None` is returned for a directory outside any repository, and whenever git
/// is unavailable or fails. It means "the daemon has nothing better than the
/// path", and a client falls back to the path's own last component — the same
/// answer it would have given if this field had never been added.
pub async fn resolve(cwd: Option<&Path>) -> Option<String> {
    let root = repo_root(cwd?).await?;
    root.file_name()?.to_str().map(str::to_owned)
}

/// The repositories of one restore's headers that predate the persisted repo,
/// asking git once per directory.
#[derive(Debug, Default)]
pub struct RestoredRepos {
    by_directory: HashMap<PathBuf, Option<String>>,
    lookups: usize,
}

impl RestoredRepos {
    /// A removed worktree's `cwd` is gone, so git is asked from its nearest
    /// surviving ancestor.
    pub async fn resolve(&mut self, cwd: Option<&Path>) -> Option<String> {
        let nearest_existing = cwd?.ancestors().find(|dir| dir.is_dir())?;
        if let Some(known) = self.by_directory.get(nearest_existing) {
            return known.clone();
        }
        self.lookups += 1;
        let repo = resolve(Some(nearest_existing)).await;
        self.by_directory
            .insert(nearest_existing.to_path_buf(), repo.clone());
        repo
    }

    /// How many times git was asked.
    #[must_use]
    pub fn lookups(&self) -> usize {
        self.lookups
    }
}

/// The main worktree's root, whichever worktree `cwd` is in.
///
/// `--git-common-dir` is the whole trick. A linked worktree has a *git dir* of
/// its own under `<repo>/.git/worktrees/<name>`, which is what makes the naive
/// answer wrong, but its **common** dir is the shared `<repo>/.git` — the same
/// value the main worktree reports. So one question answers both cases, and it
/// answers them for a worktree placed anywhere on disk rather than only for the
/// layout some particular tool happens to create.
///
/// `--path-format=absolute` because the default is relative to `cwd` for the
/// main worktree and absolute for a linked one, and a value whose meaning
/// depends on which case you are in is the bug this function exists to avoid.
async fn repo_root(cwd: &Path) -> Option<PathBuf> {
    let output = detached_git()
        .arg("-C")
        .arg(cwd)
        .args(["rev-parse", "--path-format=absolute", "--git-common-dir"])
        // git reports "not a git repository" on stderr and the daemon has
        // nothing to do with it: an ordinary directory is not an error here.
        .stderr(std::process::Stdio::null())
        .output()
        .await
        .ok()?;

    if !output.status.success() {
        return None;
    }

    let git_dir = PathBuf::from(String::from_utf8(output.stdout).ok()?.trim());
    // A bare repository has no worktree, so this names whatever directory holds it.
    git_dir.parent().map(Path::to_path_buf)
}

/// `git`, with any inherited repository context stripped off.
///
/// `-C <dir>` is *not* enough on its own. `GIT_DIR` and friends outrank it, and
/// a process can inherit them without ever asking to: git exports them to every
/// hook it runs, so anything spawned under a `pre-commit` or `pre-push` — a
/// test suite, or a daemon started from one — would silently resolve the hook's
/// repository instead of the directory it was handed. That is not theoretical
/// here: this module's own tests wrote a commit into the working repository
/// before this existed.
pub fn detached_git() -> Command {
    let mut git = Command::new("git");
    for var in GIT_ENV_VARS {
        git.env_remove(var);
    }
    git
}

/// `git rev-parse --local-env-vars` plus the two it does not classify as local
/// but which still retarget a call. Pinned against git by `tests::the_scrub_list_matches_git`.
pub const GIT_ENV_VARS: [&str; 17] = [
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_CEILING_DIRECTORIES",
    "GIT_COMMON_DIR",
    "GIT_CONFIG",
    "GIT_CONFIG_COUNT",
    "GIT_CONFIG_PARAMETERS",
    "GIT_DIR",
    "GIT_GRAFT_FILE",
    "GIT_IMPLICIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_NAMESPACE",
    "GIT_NO_REPLACE_OBJECTS",
    "GIT_OBJECT_DIRECTORY",
    "GIT_PREFIX",
    "GIT_REPLACE_REF_BASE",
    "GIT_SHALLOW_FILE",
    "GIT_WORK_TREE",
];

#[cfg(test)]
mod tests {
    use std::process::Stdio;

    use tempfile::TempDir;

    use super::*;

    async fn git(dir: &Path, args: &[&str]) {
        let status = detached_git()
            .arg("-C")
            .arg(dir)
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await
            .expect("git runs");
        assert!(status.success(), "git {args:?} failed in {}", dir.display());
    }

    /// A repository with one commit, because `git worktree add` refuses to
    /// branch from a repository that has no commits at all.
    async fn repo(name: &str) -> (TempDir, PathBuf) {
        let tmp = TempDir::new().expect("a temp dir");
        let root = tmp.path().join(name);
        std::fs::create_dir(&root).expect("the repo dir");
        git(&root, &["init", "-q"]).await;
        git(&root, &["config", "user.email", "t@example.com"]).await;
        git(&root, &["config", "user.name", "t"]).await;
        std::fs::write(root.join("f"), "x").expect("a file");
        git(&root, &["add", "f"]).await;
        git(&root, &["commit", "-qm", "c"]).await;
        (tmp, root)
    }

    #[tokio::test]
    async fn a_plain_checkout_is_named_by_its_root() {
        let (_tmp, root) = repo("project").await;
        assert_eq!(resolve(Some(&root)).await.as_deref(), Some("project"));
    }

    #[tokio::test]
    async fn a_subdirectory_still_names_the_repo() {
        let (_tmp, root) = repo("project").await;
        let deep = root.join("crates/server");
        std::fs::create_dir_all(&deep).expect("a nested dir");
        assert_eq!(resolve(Some(&deep)).await.as_deref(), Some("project"));
    }

    /// The reported bug: a session in a worktree named the branch, not the
    /// project.
    #[tokio::test]
    async fn a_worktree_names_the_repo_not_the_branch() {
        let (_tmp, root) = repo("project").await;
        let tree = root.join(".claude/worktrees/some-long-branch-slug-9d841c");
        git(
            &root,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "wip",
                tree.to_str().expect("utf-8"),
            ],
        )
        .await;
        assert_eq!(resolve(Some(&tree)).await.as_deref(), Some("project"));
    }

    /// The case a client-side path rule could never have covered: a worktree
    /// is wherever `git worktree add` was told to put it, including outside
    /// the repository entirely.
    #[tokio::test]
    async fn a_worktree_outside_the_repository_still_names_the_repo() {
        let (tmp, root) = repo("project").await;
        let tree = tmp.path().join("somewhere-else");
        git(
            &root,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "wip",
                tree.to_str().expect("utf-8"),
            ],
        )
        .await;
        assert_eq!(resolve(Some(&tree)).await.as_deref(), Some("project"));
    }

    #[tokio::test]
    async fn a_directory_outside_any_repository_has_no_repo() {
        let tmp = TempDir::new().expect("a temp dir");
        // Not merely untracked — a directory git will refuse outright, which
        // is the case a client has to fall back on the path for.
        assert_eq!(resolve(Some(tmp.path())).await, None);
    }

    async fn restored(cwd: &Path) -> Option<String> {
        RestoredRepos::default().resolve(Some(cwd)).await
    }

    #[tokio::test]
    async fn a_removed_worktree_under_the_repository_restores_its_name() {
        let (_tmp, root) = repo("project").await;
        let tree = root.join(".claude/worktrees/some-long-branch-slug-9d841c");
        let tree_arg = tree.to_str().expect("utf-8");
        git(&root, &["worktree", "add", "-q", "-b", "wip", tree_arg]).await;
        git(&root, &["worktree", "remove", tree_arg]).await;
        assert!(!tree.exists());
        assert_eq!(resolve(Some(&tree)).await, None);
        assert_eq!(restored(&tree).await.as_deref(), Some("project"));
    }

    #[tokio::test]
    async fn a_removed_worktree_outside_the_repository_has_no_repo() {
        let (tmp, root) = repo("project").await;
        let tree = tmp.path().join("somewhere-else");
        let tree_arg = tree.to_str().expect("utf-8");
        git(&root, &["worktree", "add", "-q", "-b", "wip", tree_arg]).await;
        git(&root, &["worktree", "remove", tree_arg]).await;
        assert_eq!(restored(&tree).await, None);
    }

    #[tokio::test]
    async fn an_existing_cwd_restores_as_resolve_does() {
        let (_tmp, root) = repo("project").await;
        assert_eq!(restored(&root).await.as_deref(), Some("project"));
    }

    #[tokio::test]
    async fn a_restore_asks_git_once_per_directory() {
        let (tmp, root) = repo("project").await;
        let mut repos = RestoredRepos::default();
        for gone in ["a", "b/c"] {
            let name = repos.resolve(Some(&root.join(gone))).await;
            assert_eq!(name.as_deref(), Some("project"));
        }
        assert_eq!(repos.lookups(), 1);
        for _ in 0..2 {
            assert_eq!(repos.resolve(Some(tmp.path())).await, None);
        }
        assert_eq!(repos.lookups(), 2, "no repository is an answer too");
    }

    #[tokio::test]
    async fn a_restored_session_without_a_cwd_asks_git_nothing() {
        let mut repos = RestoredRepos::default();
        assert_eq!(repos.resolve(None).await, None);
        assert_eq!(repos.lookups(), 0);
    }

    #[tokio::test]
    async fn no_cwd_has_no_repo() {
        assert_eq!(resolve(None).await, None);
    }

    #[tokio::test]
    async fn the_scrub_list_matches_git() {
        let out = detached_git()
            .args(["rev-parse", "--local-env-vars"])
            .output()
            .await
            .expect("git runs");
        assert!(
            out.status.success(),
            "git rev-parse --local-env-vars failed"
        );
        let stdout = String::from_utf8(out.stdout).expect("utf-8");
        let local: Vec<&str> = stdout.lines().collect();
        assert!(!local.is_empty(), "git reported no local env vars");
        for var in local {
            assert!(GIT_ENV_VARS.contains(&var), "{var} is not scrubbed");
        }
        for var in ["GIT_NAMESPACE", "GIT_CEILING_DIRECTORIES"] {
            assert!(GIT_ENV_VARS.contains(&var), "{var} is not scrubbed");
        }
    }
}
