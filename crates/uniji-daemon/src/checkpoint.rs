//! The working-tree checkpoints a `files` rewind restores, one per prompt sent
//! on a session in a managed worktree.

use std::collections::HashSet;
use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use data_encoding::HEXLOWER;

use uniji_server::repo::detached_git;

const NAMESPACE: &str = "refs/uniji/checkpoints";

fn namespace(session_id: &str) -> String {
    format!("{NAMESPACE}/{}/", ref_component(session_id))
}

fn ref_name(session_id: &str, message_id: &str) -> String {
    format!("{}{message_id}", namespace(session_id))
}

/// Where the temporary indexes go: the data directory, beside `sessions_dir`,
/// never a `/tmp` another local account can plant a symlink in.
#[must_use]
pub(crate) fn scratch_dir(sessions_dir: &Path) -> PathBuf {
    sessions_dir.with_file_name("checkpoints")
}

/// Snapshots `worktree` under the prompt `message_id` names.
///
/// # Errors
///
/// What git said when it refused a step.
pub(crate) async fn take(
    worktree: &Path,
    scratch: &Path,
    session_id: &str,
    message_id: &str,
) -> Result<(), String> {
    let commit = snapshot(worktree, scratch).await?;
    git(
        worktree,
        &["update-ref", &ref_name(session_id, message_id), &commit],
        None,
    )
    .await
    .map(drop)
}

/// The checkpoint taken before the prompt `message_id` names, if one was.
pub(crate) async fn find(worktree: &Path, session_id: &str, message_id: &str) -> Option<String> {
    let rev = format!("{}^{{commit}}", ref_name(session_id, message_id));
    git(worktree, &["rev-parse", "--verify", "--quiet", &rev], None)
        .await
        .ok()
}

/// A commit of the tree as it stands, every file `.gitignore` does not exclude
/// included, built in a temporary index so the person's index and `HEAD` stay.
///
/// # Errors
///
/// What git said when it refused a step.
pub(crate) async fn snapshot(worktree: &Path, scratch: &Path) -> Result<String, String> {
    let tree = tree_of(worktree, scratch, &[]).await?;
    commit(worktree, &tree, None, "uniji checkpoint").await
}

/// The tree [`snapshot`] commits, plus the ignored files `carried` names, relative to
/// `worktree`.
///
/// # Errors
///
/// What git or the file system said when a step failed.
pub(crate) async fn tree_of(
    worktree: &Path,
    scratch: &Path,
    carried: &[String],
) -> Result<String, String> {
    let index = TempIndex::new(scratch)?;
    let own = git(
        worktree,
        &["rev-parse", "--path-format=absolute", "--git-path", "index"],
        None,
    )
    .await?;
    if let Err(error) = tokio::fs::copy(&own, index.path()).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        return Err(format!("copying the index: {error}"));
    }
    unflag(worktree, index.path()).await?;
    git(worktree, &["add", "-A", "--sparse"], Some(index.path())).await?;
    if !carried.is_empty() {
        let list = index.path().with_file_name("carried");
        let mut nul_separated = carried.join("\0");
        nul_separated.push('\0');
        tokio::fs::write(&list, nul_separated)
            .await
            .map_err(|error| format!("writing the carried list: {error}"))?;
        let from = format!("--pathspec-from-file={}", list.display());
        git(
            worktree,
            &[
                "--literal-pathspecs",
                "add",
                "-f",
                &from,
                "--pathspec-file-nul",
            ],
            Some(index.path()),
        )
        .await?;
    }
    git(worktree, &["write-tree"], Some(index.path())).await
}

/// Clears the bits that keep `git add -A` from staging a tracked file's change:
/// `assume-unchanged` on every entry, so a deletion is seen, and `skip-worktree` on
/// entries whose file is on disk. A sparse checkout's absent entries keep theirs, so
/// the tree holds them as committed rather than deleted.
async fn unflag(worktree: &Path, index: &Path) -> Result<(), String> {
    let listed = git_bytes(worktree, &["ls-files", "-v", "-z"], Some(index), None).await?;
    let mut assumed = Vec::new();
    let mut skipped = Vec::new();
    for entry in listed.split(|&byte| byte == 0) {
        let Some((&tag, path)) = entry.split_first() else {
            continue;
        };
        let path = path.strip_prefix(b" ").unwrap_or(path);
        let list = |into: &mut Vec<u8>| {
            into.extend_from_slice(path);
            into.push(0);
        };
        if tag.is_ascii_lowercase() {
            list(&mut assumed);
        }
        if tag.eq_ignore_ascii_case(&b's')
            && tokio::fs::symlink_metadata(worktree.join(OsStr::from_bytes(path)))
                .await
                .is_ok()
        {
            list(&mut skipped);
        }
    }
    // `update-index --stdin` applies only the last mark flag given (git 2.56.1).
    for (flag, paths) in [
        ("--no-assume-unchanged", assumed),
        ("--no-skip-worktree", skipped),
    ] {
        if !paths.is_empty() {
            let args = ["update-index", flag, "-z", "--stdin"];
            git_bytes(worktree, &args, Some(index), Some(&paths)).await?;
        }
    }
    Ok(())
}

/// # Errors
///
/// What git said when it refused.
pub(crate) async fn commit(
    worktree: &Path,
    tree: &str,
    parent: Option<&str>,
    message: &str,
) -> Result<String, String> {
    let mut args = vec!["commit-tree", tree];
    if let Some(parent) = parent {
        args.extend(["-p", parent]);
    }
    args.extend(["-m", message]);
    git(worktree, &args, None).await
}

/// A session id as a ref name component: it carries `:`, which no ref name may.
#[must_use]
pub(crate) fn ref_component(session_id: &str) -> String {
    HEXLOWER.encode(session_id.as_bytes())
}

/// Puts the tree of `commit` over `worktree`, removing the files it lacks that
/// `.gitignore` does not exclude. `HEAD` and the person's index stay.
///
/// # Errors
///
/// What git or the file system said when a step failed; the tree may then be
/// part restored.
pub(crate) async fn restore(worktree: &Path, scratch: &Path, commit: &str) -> Result<(), String> {
    let index = TempIndex::new(scratch)?;
    git(worktree, &["read-tree", commit], Some(index.path())).await?;
    let names = git_bytes(
        worktree,
        &["ls-tree", "-r", "-z", "--name-only", commit],
        None,
        None,
    )
    .await?;
    let kept: HashSet<&[u8]> = names.split(|&byte| byte == 0).collect();
    let present = git_bytes(
        worktree,
        &[
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
        ],
        None,
        None,
    )
    .await?;
    for path in present
        .split(|&byte| byte == 0)
        .filter(|path| !path.is_empty() && !kept.contains(path))
    {
        remove(worktree, Path::new(OsStr::from_bytes(path))).await?;
    }
    git(
        worktree,
        &["checkout-index", "--all", "--force"],
        Some(index.path()),
    )
    .await
    .map(drop)
}

/// A files restore that puts the tree back when it fails part-way, so a
/// refused rewind changes nothing.
#[derive(Debug)]
pub struct Restore {
    pub(crate) worktree: PathBuf,
    /// [`scratch_dir`]
    pub(crate) scratch: PathBuf,
    pub(crate) checkpoint: String,
    /// The tree as it stood when the rewind began, put back if the restore fails.
    pub(crate) backup: String,
}

impl Restore {
    /// # Errors
    ///
    /// Why the restore failed, after the backup was put back.
    pub(crate) async fn apply(&self) -> Result<(), String> {
        let Err(error) = restore(&self.worktree, &self.scratch, &self.checkpoint).await else {
            return Ok(());
        };
        match restore(&self.worktree, &self.scratch, &self.backup).await {
            Ok(()) => Err(error),
            Err(undo) => {
                tracing::error!(worktree = %self.worktree.display(), backup = %self.backup, %error, %undo, "a failed files rewind could not put the tree back");
                Err(format!(
                    "{error}; the tree could not be put back either ({undo}), so {} may hold part of the rewind",
                    self.worktree.display()
                ))
            }
        }
    }

    /// Puts back the tree as it stood before an applied restore.
    ///
    /// # Errors
    ///
    /// Why the tree could not be put back.
    pub(crate) async fn undo(&self) -> Result<(), String> {
        restore(&self.worktree, &self.scratch, &self.backup).await
    }
}

/// Why a rewind whose record did not land is refused, once its files are put back.
pub(crate) async fn unrecorded_rewind(files: Option<&Restore>, session_id: &str) -> String {
    let unrecorded = "the rewind could not be recorded in the session's file";
    if let Some(files) = files
        && let Err(undo) = files.undo().await
    {
        tracing::error!(%session_id, %undo, "an unrecorded rewind's files could not be put back");
        return format!("{unrecorded}; its files could not be put back either ({undo})");
    }
    unrecorded.to_owned()
}

/// The prompts of the session with a checkpoint, by `messageId`; none when git cannot say.
pub(crate) async fn kept(worktree: &Path, session_id: &str) -> HashSet<String> {
    let namespace = namespace(session_id);
    git(
        worktree,
        &["for-each-ref", "--format=%(refname)", &namespace],
        None,
    )
    .await
    .unwrap_or_default()
    .lines()
    .filter_map(|name| name.strip_prefix(&namespace))
    .map(str::to_owned)
    .collect()
}

/// Best-effort: a ref left behind only keeps its objects from `gc`.
pub(crate) async fn forget(repository: &Path, session_id: &str) {
    let Ok(listed) = git(
        repository,
        &[
            "for-each-ref",
            "--format=%(refname)",
            &namespace(session_id),
        ],
        None,
    )
    .await
    else {
        return;
    };
    for name in listed.lines() {
        if let Err(error) = git(repository, &["update-ref", "-d", name], None).await {
            tracing::warn!(%session_id, %name, %error, "a checkpoint ref was left behind");
        }
    }
}

/// A path under a symlinked directory is left alone: unlinking it would remove a
/// file outside the worktree, and `checkout-index` replaces the link anyway.
async fn remove(worktree: &Path, path: &Path) -> Result<(), String> {
    if passes_through_symlink(worktree, path).await {
        return Ok(());
    }
    match tokio::fs::remove_file(worktree.join(path)).await {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(format!("removing {}: {error}", path.display())),
    }
    for parent in path
        .ancestors()
        .skip(1)
        .filter(|dir| !dir.as_os_str().is_empty())
    {
        if tokio::fs::remove_dir(worktree.join(parent)).await.is_err() {
            break;
        }
    }
    Ok(())
}

async fn passes_through_symlink(worktree: &Path, path: &Path) -> bool {
    for parent in path
        .ancestors()
        .skip(1)
        .filter(|dir| !dir.as_os_str().is_empty())
    {
        if tokio::fs::symlink_metadata(worktree.join(parent))
            .await
            .is_ok_and(|meta| meta.file_type().is_symlink())
        {
            return true;
        }
    }
    false
}

async fn git(dir: &Path, args: &[&str], index: Option<&Path>) -> Result<String, String> {
    let stdout = git_bytes(dir, args, index, None).await?;
    Ok(String::from_utf8_lossy(&stdout)
        .trim_end_matches('\n')
        .to_owned())
}

async fn git_bytes(
    dir: &Path,
    args: &[&str],
    index: Option<&Path>,
    input: Option<&[u8]>,
) -> Result<Vec<u8>, String> {
    let mut command = detached_git();
    command
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "uniji")
        .env("GIT_AUTHOR_EMAIL", "uniji@localhost")
        .env("GIT_COMMITTER_NAME", "uniji")
        .env("GIT_COMMITTER_EMAIL", "uniji@localhost")
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(index) = index {
        command.env("GIT_INDEX_FILE", index);
    }
    let mut child = command
        .spawn()
        .map_err(|error| format!("running git: {error}"))?;
    if let (Some(input), Some(mut stdin)) = (input, child.stdin.take()) {
        tokio::io::AsyncWriteExt::write_all(&mut stdin, input)
            .await
            .map_err(|error| format!("writing to git: {error}"))?;
    }
    let output = child
        .wait_with_output()
        .await
        .map_err(|error| format!("running git: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "git {}: {}",
            args.first().copied().unwrap_or_default(),
            crate::redact::child_stderr(&output.stderr)
        ));
    }
    Ok(output.stdout)
}

/// A directory created exclusively under a random name and private to the
/// daemon's user, so nothing can be planted at the index path inside it.
struct TempIndex {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

impl TempIndex {
    fn new(scratch: &Path) -> Result<Self, String> {
        uniji_config::create_private_dir(scratch)
            .map_err(|error| format!("creating {}: {error}", scratch.display()))?;
        let dir = tempfile::Builder::new()
            .prefix("checkpoint-")
            .tempdir_in(scratch)
            .map_err(|error| {
                format!(
                    "creating a temporary index in {}: {error}",
                    scratch.display()
                )
            })?;
        let path = dir.path().join("index");
        Ok(Self { _dir: dir, path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn set_mode(path: &Path, mode: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    #[tokio::test]
    async fn a_rewind_that_fails_part_way_names_the_path_and_leaves_no_silent_loss() {
        let tree = tempfile::tempdir().unwrap();
        let root = tree.path();
        let run = |args: &[&str]| {
            let status = crate::testing::fixture_git(root)
                .args(args)
                .status()
                .unwrap();
            assert!(status.success(), "git {args:?}");
        };
        run(&["init", "-q"]);
        let scratch = tempfile::tempdir().unwrap();
        let scratch = scratch.path();
        std::fs::write(root.join("a.txt"), "a").unwrap();
        let checkpoint = snapshot(root, scratch).await.unwrap();
        std::fs::create_dir(root.join("sub")).unwrap();
        std::fs::write(root.join("0-extra.txt"), "extra").unwrap();
        std::fs::write(root.join("sub/stuck.txt"), "stuck").unwrap();
        let backup = snapshot(root, scratch).await.unwrap();
        set_mode(&root.join("sub"), 0o555);
        let rewind = Restore {
            worktree: root.to_path_buf(),
            scratch: scratch.to_path_buf(),
            checkpoint,
            backup,
        };

        let outcome = rewind.apply().await;

        set_mode(&root.join("sub"), 0o755);
        let error = outcome.expect_err("the rewind cannot remove sub/stuck.txt");
        assert!(error.contains("sub/stuck.txt"), "{error}");
        let whole = root.join("0-extra.txt").exists() && root.join("sub/stuck.txt").exists();
        assert!(
            whole || error.contains(&root.display().to_string()),
            "files went missing without the error naming the worktree: {error}"
        );
    }

    #[tokio::test]
    async fn a_rewind_never_unlinks_through_a_symlinked_directory() {
        let tree = tempfile::tempdir().unwrap();
        let root = tree.path();
        let outside = tempfile::tempdir().unwrap();
        let victim = outside.path().join("f");
        std::fs::write(&victim, "kept").unwrap();
        let run = |args: &[&str]| {
            let status = crate::testing::fixture_git(root)
                .args(args)
                .status()
                .unwrap();
            assert!(status.success(), "git {args:?}");
        };
        run(&["init", "-q"]);
        let scratch = tempfile::tempdir().unwrap();
        let scratch = scratch.path();
        std::fs::create_dir(root.join("d")).unwrap();
        std::fs::write(root.join("d/g"), "g").unwrap();
        let checkpoint = snapshot(root, scratch).await.unwrap();
        std::fs::write(root.join("d/f"), "added").unwrap();
        run(&["add", "d/f"]);
        std::fs::remove_dir_all(root.join("d")).unwrap();
        std::os::unix::fs::symlink(outside.path(), root.join("d")).unwrap();
        std::fs::write(root.join(".gitignore"), "/d\n").unwrap();

        eprintln!(
            "before {:?} {:?}",
            std::fs::read_to_string(&victim),
            std::fs::read_dir(root)
                .unwrap()
                .map(|e| e.unwrap().file_name())
                .collect::<Vec<_>>()
        );
        restore(root, scratch, &checkpoint).await.unwrap();
        eprintln!(
            "after {:?} {:?} {:?}",
            std::fs::read_to_string(&victim),
            std::fs::symlink_metadata(root.join("d")).map(|m| m.file_type()),
            std::fs::read_dir(outside.path())
                .unwrap()
                .map(|e| e.unwrap().file_name())
                .collect::<Vec<_>>()
        );

        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "kept");
        assert_eq!(std::fs::read_to_string(root.join("d/g")).unwrap(), "g");
    }

    #[tokio::test]
    async fn a_snapshot_leaves_a_symlink_at_the_old_predictable_index_name_untouched() {
        let tree = tempfile::tempdir().unwrap();
        let root = tree.path();
        let status = crate::testing::fixture_git(root)
            .args(["init", "-q"])
            .status()
            .unwrap();
        assert!(status.success());
        std::fs::write(root.join("a.txt"), "a").unwrap();
        let victim_dir = tempfile::tempdir().unwrap();
        let victim = victim_dir.path().join("victim");
        std::fs::write(&victim, "untouched").unwrap();
        let planted: Vec<PathBuf> = (0..32)
            .map(|n| {
                std::env::temp_dir()
                    .join(format!("uniji-checkpoint-{}-{n}.index", std::process::id()))
            })
            .collect();
        for name in &planted {
            let _ = std::fs::remove_file(name);
            std::os::unix::fs::symlink(&victim, name).unwrap();
        }
        let scratch = tempfile::tempdir().unwrap();

        let outcome = snapshot(root, scratch.path()).await;

        let still_symlinks = planted.iter().all(|name| {
            std::fs::symlink_metadata(name).is_ok_and(|meta| meta.file_type().is_symlink())
        });
        for name in &planted {
            let _ = std::fs::remove_file(name);
        }
        outcome.unwrap();
        assert!(still_symlinks, "a planted symlink was replaced or removed");
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "untouched");
        assert_eq!(std::fs::read_dir(scratch.path()).unwrap().count(), 0);
    }
}
