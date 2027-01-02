//! What `_sh.uniji/session/diff` answers by the same rule whichever backend computes it: how much
//! of a diff is sent, and which files a tool wrote. The protocol specification's *Session diff*
//! page states the limits.

use std::path::PathBuf;

use sha2::{Digest as _, Sha256};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::{
    ChangedFile, Compared, DiffComparison, HeldBack, SessionDiffRequest, SessionDiffResponse,
};

/// The longest patch sent before a client asks for its file alone, in bytes.
pub const MAX_PATCH: usize = 256 * 1024;

/// The most changed lines sent before a client asks for their file alone.
pub const MAX_CHANGED_LINES: u64 = 3_000;

/// The most patch bytes one answer carries, and the longest patch of a file asked for alone.
pub const MAX_PATCHES: usize = 8 * 1024 * 1024;

/// The most files one answer lists.
pub const MAX_FILES: usize = 5_000;

const LOCK_FILES: &[&str] = &[
    ".terraform.lock.hcl",
    "Cargo.lock",
    "Cartfile.resolved",
    "Chart.lock",
    "Gemfile.lock",
    "MODULE.bazel.lock",
    "Package.resolved",
    "Pipfile.lock",
    "Podfile.lock",
    "bun.lock",
    "bun.lockb",
    "composer.lock",
    "deno.lock",
    "flake.lock",
    "go.sum",
    "gradle.lockfile",
    "mix.lock",
    "npm-shrinkwrap.json",
    "package-lock.json",
    "packages.lock.json",
    "pdm.lock",
    "pixi.lock",
    "pnpm-lock.yaml",
    "poetry.lock",
    "pubspec.lock",
    "uv.lock",
    "yarn.lock",
];

/// Whether the file at `path`, with `/` between its components, is one a package manager writes.
#[must_use]
pub fn is_lock_file(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    LOCK_FILES.contains(&name)
}

/// A session's diff as a backend that reads it in one go has it: every file, each `patch` whole.
#[derive(Debug, Clone)]
#[expect(
    clippy::exhaustive_structs,
    reason = "a translator builds it, and a member it does not fill must not compile"
)]
pub struct WholeDiff {
    /// The comparisons the session can be asked for.
    pub offers: Vec<DiffComparison>,
    /// What the files were compared with.
    pub compared: Compared,
    /// The absolute path every file's `path` is relative to.
    pub root: PathBuf,
    /// Every file that changed, in any order.
    pub files: Vec<ChangedFile>,
}

/// Answers `params` from `read`: the files in order and held to the limits, the one it names, or
/// whether an earlier answer is out of date.
///
/// # Errors
///
/// When the diff cannot be written as JSON.
pub fn answer(
    params: &SessionDiffRequest,
    read: WholeDiff,
) -> Result<SessionDiffResponse, RpcError> {
    let WholeDiff {
        offers,
        compared,
        root,
        mut files,
    } = read;
    files.sort_by(|a, b| a.path.cmp(&b.path));
    let revision = revision(&compared, &files)
        .map_err(|error| RpcError::internal_error(format!("reading the diff: {error}")))?;

    let mut answer = SessionDiffResponse::default();
    answer.offers = offers;
    answer.compared = Some(compared);
    answer.root = Some(root);
    if let Some(held) = &params.check {
        answer.outdated = Some(*held != revision);
    } else {
        if let Some(path) = &params.path {
            files.retain(|file| file.path == *path);
        }
        answer.truncated = files.len() > MAX_FILES;
        files.truncate(MAX_FILES);
        hold_back(&mut files, params.path.is_some());
        answer.files = Some(files);
    }
    answer.revision = Some(revision);
    Ok(answer)
}

fn revision(compared: &Compared, files: &[ChangedFile]) -> serde_json::Result<String> {
    let read = serde_json::to_vec(&(compared, files))?;
    Ok(data_encoding::HEXLOWER.encode(&Sha256::digest(read)))
}

fn hold_back(files: &mut [ChangedFile], alone: bool) {
    let (longest, reason) = if alone {
        (MAX_PATCHES, HeldBack::Unavailable)
    } else {
        (MAX_PATCH, HeldBack::OnRequest)
    };
    let mut sent = 0;
    for file in files {
        let Some(length) = file.patch.as_ref().map(String::len) else {
            continue;
        };
        let changed = file
            .additions
            .unwrap_or(0)
            .saturating_add(file.deletions.unwrap_or(0));
        let long = !alone && changed > MAX_CHANGED_LINES;
        if long || length > longest || sent + length > MAX_PATCHES {
            file.patch = None;
            file.held_back = Some(reason.clone());
        } else {
            sent += length;
        }
    }
}

#[cfg(test)]
mod tests {
    use uniji_protocol::session::{ChangedFileStatus, ComparedKind};

    use super::*;

    fn edited(path: &str, changes: &str) -> ChangedFile {
        let mut file = ChangedFile::new(path, ChangedFileStatus::Modified);
        file.additions = Some(1);
        file.deletions = Some(0);
        file.patch = Some(changes.to_owned());
        file
    }

    fn whole(files: Vec<ChangedFile>) -> WholeDiff {
        WholeDiff {
            offers: vec![DiffComparison::Base],
            compared: Compared {
                kind: ComparedKind::Base,
                name: Some("main".into()),
                commit: None,
            },
            root: "/work/app".into(),
            files,
        }
    }

    fn all(files: Vec<ChangedFile>) -> SessionDiffResponse {
        answer(&SessionDiffRequest::new("s1"), whole(files)).expect("answers")
    }

    fn alone(path: &str, files: Vec<ChangedFile>) -> Vec<ChangedFile> {
        let mut params = SessionDiffRequest::new("s1");
        params.path = Some(path.into());
        let answered = answer(&params, whole(files)).expect("answers");
        answered.files.expect("files")
    }

    fn checked(revision: Option<String>, files: Vec<ChangedFile>) -> SessionDiffResponse {
        let mut params = SessionDiffRequest::new("s1");
        params.check = revision;
        params.path = Some("a".into());
        answer(&params, whole(files)).expect("answers")
    }

    fn held(files: &[ChangedFile]) -> Vec<Option<HeldBack>> {
        for file in files {
            assert_ne!(file.patch.is_some(), file.held_back.is_some());
        }
        files.iter().map(|file| file.held_back.clone()).collect()
    }

    #[test]
    fn a_whole_diff_is_answered_in_the_order_of_its_paths() {
        let answered = all(vec![
            edited("b", "+b\n"),
            edited("B", "+B\n"),
            edited("a", "+a\n"),
        ]);
        let paths: Vec<_> = answered
            .files
            .expect("files")
            .into_iter()
            .map(|file| file.path)
            .collect();
        assert_eq!(paths, ["B", "a", "b"]);
        assert!(!answered.truncated);
        assert_eq!(answered.outdated, None);
    }

    #[test]
    fn a_long_file_of_a_whole_diff_is_sent_only_when_asked_for() {
        let mut lines = edited("lines", "+a\n");
        lines.additions = Some(MAX_CHANGED_LINES);
        lines.deletions = Some(1);
        let bytes = edited("bytes", &"a".repeat(MAX_PATCH + 1));
        let fits = edited("fits", &"a".repeat(MAX_PATCH));
        let files = vec![bytes, fits, lines];

        let answered = all(files.clone()).files.expect("files");
        let on_request = Some(HeldBack::OnRequest);
        assert_eq!(held(&answered), [on_request.clone(), None, on_request]);
        assert_eq!(answered[2].additions, Some(MAX_CHANGED_LINES));

        for path in ["lines", "bytes"] {
            assert_eq!(held(&alone(path, files.clone())), [None], "{path}");
        }
        assert_eq!(alone("gone", files), []);
    }

    #[test]
    fn a_file_of_a_whole_diff_too_long_to_send_alone_is_unavailable() {
        let files = vec![edited("a", &"a".repeat(MAX_PATCHES + 1))];
        assert_eq!(held(&alone("a", files)), [Some(HeldBack::Unavailable)]);
    }

    #[test]
    fn the_patches_of_a_whole_diff_stay_under_the_most_one_answer_carries() {
        let fitting = MAX_PATCHES / MAX_PATCH;
        let files = (0..=fitting)
            .map(|at| edited(&format!("{at:03}"), &"a".repeat(MAX_PATCH)))
            .collect();
        let held = held(&all(files).files.expect("files"));
        assert!(held[..fitting].iter().all(Option::is_none));
        assert_eq!(held[fitting], Some(HeldBack::OnRequest));
    }

    #[test]
    fn a_whole_diff_of_too_many_files_says_it_is_cut() {
        let files: Vec<_> = (0..=MAX_FILES)
            .map(|at| edited(&format!("{at:05}"), ""))
            .collect();
        let answered = all(files.clone());
        assert_eq!(answered.files.map(|files| files.len()), Some(MAX_FILES));
        assert!(answered.truncated);

        let last = format!("{MAX_FILES:05}");
        assert_eq!(alone(&last, files).len(), 1);
    }

    #[test]
    fn a_check_of_a_whole_diff_says_whether_it_changed_and_sends_no_file() {
        let (a, b) = (edited("a", "+a\n"), edited("b", "+b\n"));
        let first = all(vec![a.clone(), b.clone()]).revision;
        assert!(first.is_some());

        let same = checked(first.clone(), vec![b, a.clone()]);
        assert_eq!((same.outdated, same.files), (Some(false), None));
        assert_eq!(same.revision, first);

        let changed = checked(first.clone(), vec![a, edited("b", "+c\n")]);
        assert_eq!((changed.outdated, changed.files), (Some(true), None));
        assert_ne!(changed.revision, first);
    }

    #[test]
    fn a_lock_file_is_known_by_its_whole_name_in_any_folder() {
        for path in ["Cargo.lock", "web/app/package-lock.json", "a/go.sum"] {
            assert!(is_lock_file(path), "{path}");
        }
        for path in ["src/lock.rs", "my-Cargo.lock", "Cargo.lock/notes.md", ""] {
            assert!(!is_lock_file(path), "{path}");
        }
    }
}
