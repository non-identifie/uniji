//! `.worktreeinclude`: the ignored files a worktree gets from the main checkout. The
//! repository names them, so nothing is read or written outside the two trees.

use std::collections::HashSet;
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, BufRead as _, BufReader};
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;

use tokio::io::AsyncWriteExt as _;

use crate::worktree::ManagedWorktree;
use crate::worktree_removal::{nul_paths, paths_in};

/// The untracked files of `checkout` that `tree`'s root `.worktreeinclude` lists. A link is no
/// list, since it may lead out of the tree. `None` when git could not list them.
pub(crate) async fn listed(tree: &Path, checkout: &Path) -> Option<HashSet<OsString>> {
    let include = tree.join(".worktreeinclude");
    if !include.symlink_metadata().is_ok_and(|meta| meta.is_file()) {
        return Some(HashSet::new());
    }
    let from = format!("--exclude-from={}", include.display());
    nul_paths(checkout, &["ls-files", "-z", "-o", "-i", &from])
        .await
        .map(|paths| paths.into_iter().collect())
}

/// The `files` of `tree` that [`copy`] would bring back from `checkout` with the same bytes.
/// Any doubt leaves a file out.
pub(crate) async fn copied_back(
    tree: &Path,
    checkout: &Path,
    files: &HashSet<OsString>,
) -> HashSet<OsString> {
    let Some(mut theirs) = listed(tree, checkout).await else {
        return HashSet::new();
    };
    // A rebuild copies nothing without the list, so the list cannot wait for that copy.
    theirs.retain(|path| files.contains(path) && path != ".worktreeinclude");
    if theirs.is_empty() {
        return theirs;
    }
    let Ok(ignored) = ignored_among(checkout, &theirs).await else {
        return HashSet::new();
    };
    let (tree, checkout) = (tree.to_path_buf(), checkout.to_path_buf());
    tokio::task::spawn_blocking(move || {
        let Ok(checkout) = checkout.canonicalize() else {
            return HashSet::new();
        };
        ignored
            .into_iter()
            .filter(|path| {
                source_in(&checkout, path)
                    .and_then(|source| same_file(&source, &tree.join(path)))
                    .unwrap_or(false)
            })
            .map(PathBuf::into_os_string)
            .collect()
    })
    .await
    .unwrap_or_default()
}

/// Whether `ours` is a regular file, not a link, holding the bytes of `source`.
fn same_file(source: &Path, ours: &Path) -> io::Result<bool> {
    let meta = ours.symlink_metadata()?;
    if !meta.is_file() || meta.len() != source.metadata()?.len() {
        return Ok(false);
    }
    let mut source = BufReader::new(File::open(source)?);
    let mut ours = BufReader::new(File::open(ours)?);
    loop {
        let (left, right) = (source.fill_buf()?, ours.fill_buf()?);
        let shared = left.len().min(right.len());
        if shared == 0 {
            return Ok(left.len() == right.len());
        }
        if left[..shared] != right[..shared] {
            return Ok(false);
        }
        source.consume(shared);
        ours.consume(shared);
    }
}

/// Copies the ignored files `worktree`'s `.worktreeinclude` lists from the main checkout,
/// leaving any file the tree already has. One that cannot be copied is logged and skipped.
pub(crate) async fn copy(worktree: &ManagedWorktree) {
    let checkout = &worktree.main_checkout;
    let listed = listed(&worktree.path, checkout).await.unwrap_or_default();
    if listed.is_empty() {
        return;
    }
    let ignored = match ignored_among(checkout, &listed).await {
        Ok(ignored) => ignored,
        Err(error) => {
            tracing::warn!(checkout = %checkout.display(), %error, "the files .worktreeinclude lists were not copied");
            return;
        }
    };
    let (from, to) = (checkout.clone(), worktree.path.clone());
    let copied = tokio::task::spawn_blocking(move || copy_all(&from, &to, &ignored)).await;
    if let Err(error) = copied {
        tracing::warn!(checkout = %checkout.display(), %error, "copying what .worktreeinclude lists stopped");
    }
}

async fn ignored_among(checkout: &Path, listed: &HashSet<OsString>) -> io::Result<Vec<PathBuf>> {
    let mut child = uniji_server::repo::detached_git()
        .arg("-C")
        .arg(checkout)
        .args(["check-ignore", "-z", "--stdin"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut asked = Vec::new();
    for path in listed {
        // git reads a leading `:` as pathspec magic, and refuses the whole list over it.
        asked.extend_from_slice(b"./");
        asked.extend_from_slice(path.as_bytes());
        asked.push(0);
    }
    let stdin = child.stdin.take();
    let feed = async move {
        match stdin {
            Some(mut stdin) => stdin.write_all(&asked).await,
            None => Ok(()),
        }
    };
    let (written, output) = tokio::join!(feed, child.wait_with_output());
    let output = output?;
    // `git check-ignore` exits 1 when none of the paths is ignored.
    if !matches!(output.status.code(), Some(0 | 1)) {
        return Err(io::Error::other(crate::redact::child_stderr(
            &output.stderr,
        )));
    }
    written?;
    Ok(paths_in(&output.stdout)
        .iter()
        .filter_map(|path| Path::new(path).strip_prefix(".").ok())
        .map(Path::to_path_buf)
        .collect())
}

fn copy_all(from: &Path, to: &Path, paths: &[PathBuf]) {
    let roots = from
        .canonicalize()
        .and_then(|from| Ok((from, to.canonicalize()?)));
    let (from, to) = match roots {
        Ok(roots) => roots,
        Err(error) => {
            tracing::warn!(from = %from.display(), to = %to.display(), %error, "a tree of a .worktreeinclude copy is gone");
            return;
        }
    };
    for path in paths {
        if let Err(error) = copy_one(&from, &to, path) {
            tracing::warn!(path = %path.display(), checkout = %from.display(), %error, "a file .worktreeinclude lists was not copied");
        }
    }
}

/// `from` and `to` are canonical, so a link leading out of either resolves outside it.
fn copy_one(from: &Path, to: &Path, path: &Path) -> io::Result<()> {
    if !path
        .components()
        .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(io::Error::other("it is not a path inside the checkout"));
    }
    let source = source_in(from, path)?;
    let target = to.join(path);
    if target.symlink_metadata().is_ok() {
        return Ok(());
    }
    let standing = nearest_standing(&target).canonicalize()?;
    if !standing.starts_with(to) {
        return Err(io::Error::other(
            "its directory links outside the new worktree",
        ));
    }
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::copy(source, target).map(drop)
}

/// The file `path` leads to, when that is inside the canonical `checkout`.
fn source_in(checkout: &Path, path: &Path) -> io::Result<PathBuf> {
    let source = checkout.join(path).canonicalize()?;
    if !source.starts_with(checkout) {
        return Err(io::Error::other("it links outside the main checkout"));
    }
    if !source.is_file() {
        return Err(io::Error::other("it is not a file"));
    }
    Ok(source)
}

/// The closest directory over `target` that is there, a dangling link included.
fn nearest_standing(target: &Path) -> PathBuf {
    target
        .ancestors()
        .skip(1)
        .find(|dir| dir.symlink_metadata().is_ok())
        .unwrap_or(target)
        .to_path_buf()
}
