//! `_sh.uniji/session/diff` from Paseo's `checkout.diff.get`.

use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::{
    ChangedFile, ChangedFileStatus, Compared, ComparedKind, DiffComparison, HeldBack,
    SessionDiffRequest, SessionDiffResponse,
};
use uniji_server::backend::{Reply, encoded};
use uniji_server::session_diff::{self, WholeDiff, is_lock_file};

use crate::hub::Hub;
use crate::upstream::Refused;
use crate::wire::{
    CheckoutDiff, CheckoutError, CheckoutStatus, DiffFile, DiffFileStatus, DiffHunk, DiffLineKind,
};

const DIFF: &str = "checkout.diff.get.request";

impl Hub {
    pub(crate) async fn diff(&self, params: SessionDiffRequest) -> Reply {
        let answer = self.read_diff(&params).await?;
        encoded(&answer)
    }

    async fn read_diff(
        &self,
        params: &SessionDiffRequest,
    ) -> Result<SessionDiffResponse, RpcError> {
        let cwd = self.known(&params.session_id).await?.cwd;

        let status: CheckoutStatus = self
            .checkout("checkout_status_request", json!({ "cwd": cwd }))
            .await?;
        match &status.error {
            Some(error) if !is_not_git(error) => return Err(failed(&error.message)),
            _ if status.is_git == Some(false) => return self.outside_git(&cwd).await,
            _ => {}
        }
        let Some(root) = status.repo_root.clone() else {
            return Err(failed("Paseo names no repository"));
        };

        let compared = compared(&status);
        // Paseo answers `all` with no file and no error where it finds no base.
        let mode = match compared.kind {
            ComparedKind::Base => "all",
            _ => "uncommitted",
        };
        let request = json!({ "cwd": cwd, "compare": { "mode": mode } });
        let read: CheckoutDiff = self.checkout(DIFF, request).await?;
        if read.diff_too_large {
            return Err(failed("it is too large for Paseo to send"));
        }
        match read.error {
            Some(error) if is_not_git(&error) => return self.outside_git(&cwd).await,
            Some(error) => return Err(failed(&error.message)),
            None => {}
        }
        session_diff::answer(
            params,
            WholeDiff {
                offers: vec![DiffComparison::Base],
                compared,
                root: root.into(),
                files: read.files.into_iter().map(changed_file).collect(),
            },
        )
    }

    async fn checkout<T: DeserializeOwned>(
        &self,
        kind: &'static str,
        fields: Value,
    ) -> Result<T, RpcError> {
        let payload = self
            .upstream
            .request(kind, fields)
            .await
            .map_err(|error| failed(&format!("{error:#}")))?;
        serde_json::from_value(payload).map_err(|error| failed(&format!("{kind}: {error}")))
    }

    /// Paseo's status reads as outside git where the directory is gone, and where git failed.
    async fn outside_git(&self, cwd: &str) -> Result<SessionDiffResponse, RpcError> {
        let listing = json!({ "cwd": cwd, "mode": "list" });
        if let Err(error) = self
            .upstream
            .request("file_explorer_request", listing)
            .await
        {
            return Err(match error.downcast_ref::<Refused>() {
                Some(refused) => RpcError::cwd_unavailable(
                    cwd,
                    format!("{cwd} cannot be read"),
                    Some(&refused.message),
                ),
                None => failed(&format!("{error:#}")),
            });
        }
        let request = json!({ "cwd": cwd, "compare": { "mode": "uncommitted" } });
        let read: CheckoutDiff = self.checkout(DIFF, request).await?;
        match read.error {
            Some(error) if is_not_git(&error) => Ok(SessionDiffResponse::default()),
            Some(error) => Err(failed(&error.message)),
            None => Err(failed("Paseo could not say which repository it is in")),
        }
    }
}

/// Paseo 0.17.6 names it by its message alone, under `UNKNOWN`.
fn is_not_git(error: &CheckoutError) -> bool {
    error.code == "NOT_GIT_REPO" || error.message == "Not a git repository"
}

fn failed(why: &str) -> RpcError {
    RpcError::internal_error(format!("reading the diff: {why}"))
}

/// Paseo says nothing of what it compared with, so it is read off the checkout.
fn compared(status: &CheckoutStatus) -> Compared {
    let base = status.base_ref.as_deref();
    let on_base = base.is_some() && status.current_branch.as_deref() == base;
    // Until 0.20, Paseo gives the base branch itself no `comparisonBaseRef`, and compares it
    // with `origin`'s copy.
    let origins = base.map(|base| format!("refs/remotes/origin/{base}"));
    let tracked = status
        .upstream_ref
        .as_deref()
        .filter(|upstream| on_base && origins.as_deref() == Some(upstream));
    let against = status.comparison_base_ref.as_deref().or(tracked);
    let name = match (base, against) {
        (Some(base), Some(against)) if on_base => match against.strip_prefix("refs/remotes/") {
            Some(upstream) => Some(upstream),
            None if against.starts_with("refs/heads/") => None,
            None => Some(base),
        },
        (Some(base), Some(_)) => Some(base),
        _ => None,
    };
    Compared {
        kind: if name.is_some() {
            ComparedKind::Base
        } else {
            ComparedKind::Uncommitted
        },
        name: name.map(str::to_owned),
        commit: None,
    }
}

fn changed_file(read: DiffFile) -> ChangedFile {
    let status = if read.is_new {
        ChangedFileStatus::Added
    } else if read.is_deleted {
        ChangedFileStatus::Deleted
    } else if read.old_path.is_some() {
        ChangedFileStatus::Renamed
    } else {
        ChangedFileStatus::Modified
    };
    let mut file = ChangedFile::new(read.path, status);
    file.generated = is_lock_file(&file.path);
    file.previous_path = read.old_path;
    if read.status == DiffFileStatus::Binary {
        file.binary = true;
        return file;
    }
    let counted = read.additions > 0 || read.deletions > 0;
    let left_out = read.status == DiffFileStatus::LeftOut;
    // Paseo counts no line of an untracked file it leaves out, and sends zeros.
    if counted || !left_out {
        file.additions = Some(read.additions);
        file.deletions = Some(read.deletions);
    }
    if left_out || (counted && read.hunks.is_empty()) {
        file.held_back = Some(HeldBack::Unavailable);
    } else {
        file.patch = Some(patch(&read.hunks));
    }
    file
}

fn patch(hunks: &[DiffHunk]) -> String {
    let mut patch = String::new();
    for line in hunks.iter().flat_map(|hunk| &hunk.lines) {
        match line.kind {
            DiffLineKind::Header => {}
            DiffLineKind::Add => patch.push('+'),
            DiffLineKind::Remove => patch.push('-'),
            DiffLineKind::Context => patch.push(' '),
        }
        patch.push_str(&line.content);
        patch.push('\n');
    }
    patch
}
