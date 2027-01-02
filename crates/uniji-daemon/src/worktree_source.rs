//! What a worktree is about to be cut from, read from the checkout at the caller's directory.

use std::path::Path;

use uniji_protocol::daemon::WorktreeSource;
use uniji_protocol::session::Tracking;

use crate::worktree::{git_line, git_lines};

/// Reads the checkout holding `cwd`, its upstream as last fetched. `None` when git reads no
/// commit there.
pub(crate) async fn read(cwd: &Path) -> Option<WorktreeSource> {
    let status = git_lines(
        cwd,
        &[
            "--no-optional-locks",
            "status",
            "--porcelain=v2",
            "--branch",
            "--ahead-behind",
            "--untracked-files=normal",
        ],
    )
    .await?;
    let header = |name: &str| {
        status.iter().find_map(|line| {
            line.strip_prefix("# ")?
                .strip_prefix(name)?
                .strip_prefix(' ')
        })
    };
    let commit = git_line(cwd, &["rev-parse", "--short", header("branch.oid")?]).await?;
    let (ahead, behind) = header("branch.ab").and_then(counts).unzip();
    Some(WorktreeSource {
        commit,
        branch: header("branch.head")
            .filter(|branch| *branch != "(detached)")
            .map(str::to_owned),
        dirty: status.iter().any(|line| !line.starts_with("# ")),
        upstream: header("branch.upstream").map(|upstream| Tracking {
            reference: upstream.to_owned(),
            ahead,
            behind,
        }),
    })
}

/// The counts of a `+<ahead> -<behind>` header.
fn counts(header: &str) -> Option<(u64, u64)> {
    let (ahead, behind) = header.split_once(' ')?;
    Some((
        ahead.strip_prefix('+')?.parse().ok()?,
        behind.strip_prefix('-')?.parse().ok()?,
    ))
}
