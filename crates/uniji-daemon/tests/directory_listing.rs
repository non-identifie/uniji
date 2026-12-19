//! Browsing the operator's declared directories, driven through the verb.
//!
//! The containment rules are unit-tested where they live, in `browse`. What
//! this file asserts is the part only the served verb can show: that a refusal
//! reaches the wire as one error code carrying one message, whatever it was
//! refused for. A daemon whose `browse` module is faultless and whose verb
//! reports "no such directory" for one path and "outside the root" for another
//! has still handed a caller the tool to map the host — so the message itself
//! is the assertion, not an implementation detail behind it.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{fixture_git, harness_rooted};
use uniji_protocol::{
    RpcError,
    directory::{DirectoryListing, ListDirectoryRequest},
    error_code,
    request::ClientRequest,
};

/// A root with something to find, and an escape of each kind out of it.
///
/// ```text
/// tmp/
///   root/
///     project/
///     README.md
///     escape -> tmp/outside
///   outside/
///     private/
/// ```
fn fixture() -> (tempfile::TempDir, PathBuf) {
    let tmp = tempfile::tempdir().expect("temp dir");
    let root = tmp.path().join("root");
    std::fs::create_dir(&root).expect("root");
    std::fs::create_dir(root.join("project")).expect("project");
    std::fs::write(root.join("README.md"), b"# hi").expect("readme");
    let outside = tmp.path().join("outside");
    std::fs::create_dir(&outside).expect("outside");
    std::fs::create_dir(outside.join("private")).expect("private");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, root.join("escape")).expect("symlink");
    (tmp, root)
}

fn daemon(roots: &[PathBuf]) -> Arc<SharedState> {
    let (state, _events) = harness_rooted(roots);
    state
}

async fn list(state: &Arc<SharedState>, path: Option<&Path>) -> Result<DirectoryListing, RpcError> {
    let result = handle_request(
        ClientRequest::ListDirectory(ListDirectoryRequest {
            agent: None,
            path: path.map(Path::to_path_buf),
        }),
        state,
    )
    .await?;
    Ok(serde_json::from_value(result).expect("a listing decodes"))
}

#[tokio::test]
async fn a_directory_under_a_root_returns_its_subdirectories() {
    let (_tmp, root) = fixture();
    let state = daemon(std::slice::from_ref(&root));

    let listing = list(&state, Some(&root)).await.expect("lists");

    let dirs: Vec<&str> = listing
        .entries
        .iter()
        .filter(|e| e.browsable)
        .map(|e| e.name.as_str())
        .collect();
    assert_eq!(dirs, ["project"]);
    assert_eq!(
        listing.path,
        Some(std::fs::canonicalize(&root).expect("canonical")),
        "the listing says which directory it is, canonically"
    );
}

/// A `.git` directory or file marks a repository root; a folder without one is not.
#[tokio::test]
async fn a_listing_marks_which_children_are_repository_roots() {
    let (_tmp, root) = fixture();
    std::fs::create_dir(root.join("project").join(".git")).expect("checkout");
    std::fs::create_dir(root.join("worktree")).expect("worktree");
    std::fs::write(root.join("worktree").join(".git"), b"gitdir: /elsewhere\n").expect("file");
    std::fs::create_dir(root.join("plain")).expect("plain");
    let state = daemon(std::slice::from_ref(&root));

    let listing = list(&state, Some(&root)).await.expect("lists");

    let marks: Vec<(&str, Option<bool>)> = listing
        .entries
        .iter()
        .filter(|e| e.browsable)
        .map(|e| (e.name.as_str(), e.is_repo_root))
        .collect();
    assert_eq!(
        marks,
        [
            ("plain", Some(false)),
            ("project", Some(true)),
            ("worktree", Some(true))
        ]
    );
}

/// A row has to be openable by sending its own `path` straight back — that is
/// the whole navigation loop, and the picker has nothing else to build on.
#[tokio::test]
async fn a_listed_directory_can_be_opened_by_its_own_path() {
    let (_tmp, root) = fixture();
    let state = daemon(std::slice::from_ref(&root));

    let listing = list(&state, Some(&root)).await.expect("lists");
    let project = listing
        .entries
        .iter()
        .find(|e| e.name == "project")
        .expect("project row");

    let opened = list(&state, Some(&project.path)).await.expect("opens");
    assert_eq!(
        opened.parent,
        Some(std::fs::canonicalize(&root).expect("canonical")),
        "and it can go back up to where it came from"
    );
}

#[tokio::test]
async fn a_bare_call_answers_with_the_roots() {
    let (tmp, root) = fixture();
    let second = tmp.path().join("second");
    std::fs::create_dir(&second).expect("second root");
    let state = daemon(&[root.clone(), second.clone()]);

    let listing = list(&state, None).await.expect("lists");

    assert_eq!(listing.path, None);
    assert_eq!(
        listing.entries.len(),
        2,
        "both roots: {:?}",
        listing.entries
    );
    // The entry point has to be openable the same way every other row is, or
    // the picker's first tap is a special case.
    assert!(list(&state, Some(&listing.entries[0].path)).await.is_ok());
}

/// The same bare call against a **single** root answers one screen further in.
///
/// The no-config default is exactly this shape, so it is the entry screen most
/// operators meet: a root set of one would be a tap with a single possible
/// answer. A client tells the two apart by `path`, which is why both this and
/// the two-root case assert it.
#[tokio::test]
async fn a_bare_call_against_one_root_answers_with_its_contents() {
    let (_tmp, root) = fixture();
    let state = daemon(std::slice::from_ref(&root));

    let listing = list(&state, None).await.expect("lists");

    assert_eq!(
        listing.path,
        Some(std::fs::canonicalize(&root).expect("canonical")),
        "the collapsed screen names the directory it is showing"
    );
    assert!(
        listing.entries.iter().any(|entry| entry.browsable),
        "the root's own children, not the root itself: {:?}",
        listing.entries
    );
    assert!(
        !listing
            .entries
            .iter()
            .any(|entry| entry.path == std::fs::canonicalize(&root).expect("canonical")),
        "the root must not appear as a row inside its own listing"
    );
}

/// Acceptance 2 and 4 together: both escapes refuse, and neither refusal says
/// anything a caller could use to learn what is out there.
#[tokio::test]
async fn every_escape_is_refused_and_none_of_them_says_why() {
    let (tmp, root) = fixture();
    let state = daemon(std::slice::from_ref(&root));

    let climbed = root.join("..").join("outside").join("private");
    let absent_outside = tmp.path().join("outside").join("no-such-thing");
    let absent_inside = root.join("no-such-thing");
    let a_file = root.join("README.md");

    let mut refusals = vec![
        ("`..` out of the root", climbed),
        ("a directory that exists outside the root", {
            tmp.path().join("outside").join("private")
        }),
        (
            "a path that does not exist outside the root",
            absent_outside,
        ),
        ("a path that does not exist inside the root", absent_inside),
        ("a file rather than a directory", a_file),
    ];
    #[cfg(unix)]
    refusals.push((
        "a symlink inside the root pointing outside it",
        root.join("escape").join("private"),
    ));

    for (what, path) in &refusals {
        let err = list(&state, Some(path)).await.expect_err(what);
        assert_eq!(err.code, error_code::PATH_NOT_BROWSABLE, "{what}");
        assert_eq!(
            err.message,
            format!("not a browsable directory: {}", path.display()),
            "{what}: the message must be the path and nothing else"
        );
    }

    // Two refusals differ only in the path sent: neither says whether the target existed, was
    // a directory, or was readable, so there is nothing to probe the host with.
    let outside_and_real = list(&state, Some(&tmp.path().join("outside")))
        .await
        .expect_err("refused");
    let outside_and_absent = list(&state, Some(&tmp.path().join("nowhere-at-all")))
        .await
        .expect_err("refused");
    assert_eq!(outside_and_real.code, outside_and_absent.code);
    assert_eq!(
        outside_and_real
            .message
            .replace("outside", "nowhere-at-all"),
        outside_and_absent.message,
        "the two messages differ only in the path the caller itself sent"
    );
}

/// Acceptance 3: no configuration is a real root, not an open host.
#[tokio::test]
async fn with_no_roots_configured_only_the_daemon_s_own_directory_lists() {
    let (tmp, _root) = fixture();
    let state = daemon(&[]);

    let cwd = std::fs::canonicalize(std::env::current_dir().expect("cwd")).expect("canonical");
    let listing = list(&state, Some(&cwd)).await.expect("its own directory");
    assert_eq!(listing.path, Some(cwd));

    for outside in [tmp.path(), Path::new("/")] {
        assert!(
            list(&state, Some(outside)).await.is_err(),
            "nothing outside the daemon's own directory lists: {}",
            outside.display()
        );
    }
}

#[tokio::test]
async fn a_relative_path_is_invalid_params_not_a_browse_refusal() {
    let state = daemon(&[]);

    let err = list(&state, Some(Path::new(".")))
        .await
        .expect_err("a relative path is refused");

    assert_eq!(err.code, error_code::INVALID_PARAMS);
    assert_eq!(err.message, "path must be absolute: .");
}

fn git_init(dir: &Path) {
    let status = fixture_git(dir).args(["init", "-q"]).status();
    assert!(status.expect("git runs").success());
}

#[tokio::test]
async fn a_listing_says_whether_its_directory_is_in_a_git_repository() {
    let (_tmp, root) = fixture();
    let project = root.join("project");
    let nested = project.join("src");
    std::fs::create_dir(&nested).expect("nested");
    git_init(&project);
    let state = daemon(std::slice::from_ref(&root));

    let is_git = async |path: &Path| list(&state, Some(path)).await.expect("lists").is_git;

    assert_eq!(is_git(&project).await, Some(true));
    assert_eq!(is_git(&nested).await, Some(true));
    assert_eq!(is_git(&root).await, Some(false));
}

#[tokio::test]
async fn the_set_of_roots_says_nothing_of_git() {
    let (tmp, root) = fixture();
    let state = daemon(&[root, tmp.path().join("outside")]);

    assert_eq!(list(&state, None).await.expect("lists").is_git, None);
}
