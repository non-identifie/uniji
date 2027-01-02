//! `_sh.uniji/session/diff` against real repositories: what is compared, what each file is
//! answered as, and what a reading leaves alone. The protocol's *Session diff* page states the
//! rules.

use crate::calls::{git, settled, start};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    ForkLog, Gate, PromptLog, SteerAnswer, SteerLog, cut_reader_packages, forking_stub_runner,
    relay_silent, steering_stub_runner,
};
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ArchiveSessionRequest, ChangedFile, ChangedFileStatus, Compared, ComparedKind, DiffComparison,
    ForkSessionRequest, ForkSessionResponse, HeldBack, NewSessionRequest, NewWorktree,
    SessionDiffRequest, SessionDiffResponse, SessionId,
};
use uniji_protocol::{RpcError, error_code};

const SOON: Duration = Duration::from_secs(10);

struct Fixture {
    tmp: tempfile::TempDir,
    root: PathBuf,
    state: Arc<SharedState>,
    steers: SteerLog,
    gate: Gate,
}

/// A repository on `main`, one commit in, with no remote.
fn local() -> Fixture {
    let fixture = bare_directory();
    let root = &fixture.root;
    git(root, &["init", "-q", "-b", "main"]);
    write(root, "kept", "one\ntwo\nthree\n");
    write(root, ".gitignore", "build/\n");
    commit(root, "first");
    fixture
}

/// [`local`], pushed to an `origin` whose default branch is `main`.
fn cloned() -> Fixture {
    let fixture = local();
    let origin = fixture.tmp.path().join("origin.git");
    let named = origin.to_str().expect("utf-8");
    git(&fixture.root, &["clone", "-q", "--bare", ".", named]);
    git(&fixture.root, &["remote", "add", "origin", named]);
    git(&fixture.root, &["fetch", "-q", "origin"]);
    git(&fixture.root, &["remote", "set-head", "origin", "main"]);
    fixture
}

fn bare_directory() -> Fixture {
    let tmp = tempfile::tempdir().expect("temp dir");
    let root = std::fs::canonicalize(tmp.path())
        .expect("resolves")
        .join("project");
    std::fs::create_dir(&root).expect("the project dir");
    let steers = SteerLog::answering(SteerAnswer::Injected);
    let gate = Gate::closed();
    let (state, _events) = uniji_daemon::testing::harness_at(
        tmp.path().join("data/sessions"),
        vec![
            (
                "agent".to_string(),
                forking_stub_runner("acp", cut_reader_packages()[0].clone(), ForkLog::new()),
            ),
            (
                "steering".to_string(),
                steering_stub_runner("st", Some(gate.clone()), steers.clone(), PromptLog::new()),
            ),
        ],
    );
    Fixture {
        tmp,
        root,
        state,
        steers,
        gate,
    }
}

fn write(dir: &Path, path: &str, text: impl AsRef<[u8]>) {
    let path = dir.join(path);
    std::fs::create_dir_all(path.parent().expect("a parent")).expect("the parent dir");
    std::fs::write(path, text).expect("written");
}

fn commit(dir: &Path, message: &str) -> String {
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "--allow-empty", "-m", message]);
    git(dir, &["rev-parse", "HEAD"])
}

impl Fixture {
    async fn session_in(&self, cwd: &Path) -> SessionId {
        self.started(cwd, "agent", false).await
    }

    async fn started(&self, cwd: &Path, adapter: &str, worktree: bool) -> SessionId {
        let mut request = NewSessionRequest {
            cwd: Some(cwd.to_path_buf()),
            ..NewSessionRequest::default()
        }
        .with_adapter(adapter.to_string());
        if worktree {
            request = request.with_worktree(NewWorktree {});
        }
        start(&self.state, request).await
    }

    async fn cwd(&self, session: &str) -> PathBuf {
        let sessions = self.state.sessions.lock().await;
        let entry = sessions.get(session).expect("held");
        entry.cwd.clone().expect("a cwd")
    }

    async fn asked(&self, request: SessionDiffRequest) -> Result<SessionDiffResponse, RpcError> {
        let answer = handle_request(ClientRequest::Diff(request), &self.state).await?;
        Ok(serde_json::from_value(answer).expect("decodes"))
    }

    async fn diff(&self, session: &str) -> SessionDiffResponse {
        self.asked(SessionDiffRequest::new(session))
            .await
            .expect("answers")
    }

    async fn last_turn(&self, session: &str) -> SessionDiffResponse {
        self.asked(SessionDiffRequest {
            comparison: Some(DiffComparison::LastTurn),
            ..SessionDiffRequest::new(session)
        })
        .await
        .expect("answers")
    }

    async fn file(&self, session: &str, path: &str) -> SessionDiffResponse {
        self.asked(SessionDiffRequest {
            path: Some(path.to_string()),
            ..SessionDiffRequest::new(session)
        })
        .await
        .expect("answers")
    }

    async fn check(&self, session: &str, revision: &str) -> SessionDiffResponse {
        self.asked(SessionDiffRequest {
            check: Some(revision.to_string()),
            ..SessionDiffRequest::new(session)
        })
        .await
        .expect("answers")
    }

    async fn send(&self, request: PromptRequest) {
        handle_request(ClientRequest::Prompt(request), &self.state)
            .await
            .expect("the prompt is accepted");
    }

    async fn prompt(&self, session: &str) {
        self.send(PromptRequest::text(session.to_string(), "go".to_string()))
            .await;
        settled(&self.state, session).await;
    }
}

fn numbered(prefix: &str, count: usize) -> String {
    let lines: Vec<String> = (0..count).map(|line| format!("{prefix}{line}\n")).collect();
    lines.concat()
}

fn files(answer: &SessionDiffResponse) -> &[ChangedFile] {
    answer.files.as_deref().expect("the files are sent")
}

fn paths(answer: &SessionDiffResponse) -> Vec<&str> {
    files(answer)
        .iter()
        .map(|file| file.path.as_str())
        .collect()
}

fn named<'a>(answer: &'a SessionDiffResponse, path: &str) -> &'a ChangedFile {
    files(answer)
        .iter()
        .find(|file| file.path == path)
        .unwrap_or_else(|| panic!("{path} is not in {:?}", paths(answer)))
}

fn since(name: &str, commit: &str) -> Compared {
    Compared {
        kind: ComparedKind::Base,
        name: Some(name.to_string()),
        commit: Some(commit.to_string()),
    }
}

fn uncommitted(commit: Option<String>) -> Compared {
    Compared {
        kind: ComparedKind::Uncommitted,
        name: None,
        commit,
    }
}

#[tokio::test]
async fn a_branch_is_compared_from_where_it_left_the_default_one() {
    let fixture = cloned();
    let root = &fixture.root;
    let parted = git(root, &["rev-parse", "HEAD"]);
    git(root, &["switch", "-qc", "work"]);
    write(root, "committed", "a\n");
    commit(root, "work");
    write(root, "kept", "one\n2\nthree\n");
    write(root, "sub/untracked", "b\n");
    write(root, "build/ignored", "c\n");
    let session = fixture.session_in(root).await;

    let answer = fixture.diff(&session).await;

    assert_eq!(answer.compared, Some(since("main", &parted)));
    assert_eq!(answer.root.as_deref(), Some(root.as_path()));
    assert_eq!(answer.offers, [DiffComparison::Base]);
    assert_eq!(paths(&answer), ["committed", "kept", "sub/untracked"]);
    let kept = named(&answer, "kept");
    assert_eq!(kept.status, ChangedFileStatus::Modified);
    assert_eq!((kept.additions, kept.deletions), (Some(1), Some(1)));
    assert_eq!(
        kept.patch.as_deref(),
        Some("@@ -1,3 +1,3 @@\n one\n-two\n+2\n three\n")
    );
    assert_eq!(
        named(&answer, "sub/untracked").status,
        ChangedFileStatus::Added
    );
    assert!(!answer.truncated && answer.outdated.is_none());
}

#[tokio::test]
async fn a_session_in_a_subdirectory_is_answered_for_the_whole_repository() {
    let fixture = local();
    write(&fixture.root, "sub/a", "a\n");
    write(&fixture.root, "top", "b\n");
    let session = fixture.session_in(&fixture.root.join("sub")).await;

    let answer = fixture.diff(&session).await;

    assert_eq!(answer.root.as_deref(), Some(fixture.root.as_path()));
    assert_eq!(paths(&answer), ["sub/a", "top"]);
}

/// The branch takes `main`'s second commit in, which one copy of the default branch has and the
/// other does not.
async fn parted_from(stale: &str) -> (Fixture, SessionId, String) {
    let fixture = cloned();
    let root = &fixture.root;
    let first = git(root, &["rev-parse", "HEAD"]);
    write(root, "others", "merged\n");
    let second = commit(root, "others' work");
    git(root, &["update-ref", "refs/remotes/origin/main", &second]);
    git(root, &["switch", "-qc", "work"]);
    write(root, "own", "mine\n");
    git(root, &["update-ref", stale, &first]);
    let session = fixture.session_in(root).await;
    (fixture, session, second)
}

#[tokio::test]
async fn the_later_parting_of_the_default_branch_wins() {
    for stale in ["refs/heads/main", "refs/remotes/origin/main"] {
        let (fixture, session, second) = parted_from(stale).await;

        let answer = fixture.diff(&session).await;

        assert_eq!(answer.compared, Some(since("main", &second)), "{stale}");
        assert_eq!(paths(&answer), ["own"], "{stale} is behind");
    }
}

#[tokio::test]
async fn the_default_branch_is_compared_with_its_upstream() {
    let fixture = cloned();
    let root = &fixture.root;
    let pushed = git(root, &["rev-parse", "HEAD"]);
    git(root, &["branch", "-q", "-u", "origin/main"]);
    write(root, "unpushed", "a\n");
    let unpushed = commit(root, "unpushed");
    let session = fixture.session_in(root).await;

    let answer = fixture.diff(&session).await;
    assert_eq!(answer.compared, Some(since("origin/main", &pushed)));
    assert_eq!(paths(&answer), ["unpushed"]);

    git(root, &["push", "-q", "origin", "main"]);
    let answer = fixture.diff(&session).await;
    assert_eq!(answer.compared, Some(since("origin/main", &unpushed)));
    assert_eq!(files(&answer), []);
}

#[tokio::test]
async fn with_no_base_to_find_only_what_is_not_committed_is_answered() {
    let without_a_default = local();
    let without_an_upstream = cloned();
    for fixture in [without_a_default, without_an_upstream] {
        let root = &fixture.root;
        write(root, "committed", "a\n");
        let head = commit(root, "second");
        write(root, "loose", "b\n");
        let session = fixture.session_in(root).await;

        let answer = fixture.diff(&session).await;

        assert_eq!(answer.compared, Some(uncommitted(Some(head))));
        assert_eq!(paths(&answer), ["loose"]);
    }
}

#[tokio::test]
async fn a_repository_with_no_commit_is_compared_with_nothing() {
    let fixture = bare_directory();
    git(&fixture.root, &["init", "-q"]);
    write(&fixture.root, "new", "a\n");
    let session = fixture.session_in(&fixture.root).await;

    let answer = fixture.diff(&session).await;

    assert_eq!(answer.compared, Some(uncommitted(None)));
    assert_eq!(paths(&answer), ["new"]);
}

#[tokio::test]
async fn histories_that_share_nothing_have_no_base() {
    let fixture = cloned();
    let root = &fixture.root;
    git(root, &["checkout", "-q", "--orphan", "apart"]);
    let head = commit(root, "apart");
    let session = fixture.session_in(root).await;

    let answer = fixture.diff(&session).await;

    assert_eq!(answer.compared, Some(uncommitted(Some(head))));
    assert_eq!(files(&answer), []);
}

#[tokio::test]
async fn nothing_is_fetched_to_answer() {
    let fixture = cloned();
    let root = &fixture.root;
    let other = fixture.tmp.path().join("other");
    let origin = fixture.tmp.path().join("origin.git");
    git(
        fixture.tmp.path(),
        &[
            "clone",
            "-q",
            origin.to_str().expect("utf-8"),
            other.to_str().expect("utf-8"),
        ],
    );
    write(&other, "elsewhere", "a\n");
    commit(&other, "elsewhere");
    git(&other, &["push", "-q", "origin", "main"]);
    git(root, &["switch", "-qc", "work"]);
    let known = git(root, &["for-each-ref"]);
    let session = fixture.session_in(root).await;

    fixture.diff(&session).await;

    assert_eq!(git(root, &["for-each-ref"]), known);
    let _ = std::fs::remove_file(root.join(".git/FETCH_HEAD"));
    fixture.diff(&session).await;
    assert!(!root.join(".git/FETCH_HEAD").exists());
}

#[tokio::test]
async fn a_rename_a_deletion_and_a_binary_file_say_what_they_are() {
    let fixture = local();
    let root = &fixture.root;
    let long = numbered("line ", 40);
    write(root, "old name", &long);
    write(root, "gone", "a\nb\n");
    write(root, "gone.bin", [0u8; 7]);
    write(root, "script", "echo\n");
    commit(root, "second");
    std::fs::remove_file(root.join("old name")).expect("removed");
    write(
        root,
        "sub/new\tname",
        long.replace("line 20\n", "changed\n"),
    );
    std::fs::remove_file(root.join("gone")).expect("removed");
    std::fs::remove_file(root.join("gone.bin")).expect("removed");
    write(root, "image.bin", [0u8, 1, 2]);
    let script = root.join("script");
    std::fs::set_permissions(&script, std::os::unix::fs::PermissionsExt::from_mode(0o755))
        .expect("made executable");
    let session = fixture.session_in(root).await;

    let answer = fixture.diff(&session).await;

    let renamed = named(&answer, "sub/new\tname");
    assert_eq!(renamed.status, ChangedFileStatus::Renamed);
    assert_eq!(renamed.previous_path.as_deref(), Some("old name"));
    let patch = renamed.patch.as_deref().expect("a patch");
    assert!(patch.starts_with("@@ ") && patch.contains("\n-line 20\n+changed\n"));

    let gone = named(&answer, "gone");
    assert_eq!(gone.status, ChangedFileStatus::Deleted);
    assert_eq!(gone.patch.as_deref(), Some("@@ -1,2 +0,0 @@\n-a\n-b\n"));

    for (path, status, size) in [
        ("gone.bin", ChangedFileStatus::Deleted, 7),
        ("image.bin", ChangedFileStatus::Added, 3),
    ] {
        let mut binary = ChangedFile::new(path, status);
        binary.binary = true;
        binary.size = Some(size);
        assert_eq!(*named(&answer, path), binary);
    }

    let script = named(&answer, "script");
    assert_eq!(script.status, ChangedFileStatus::Modified);
    assert_eq!(script.patch.as_deref(), Some(""));

    let alone = fixture.file(&session, "sub/new\tname").await;
    assert_eq!(files(&alone), std::slice::from_ref(renamed));
}

#[tokio::test]
async fn each_file_keeps_its_own_patch_beside_a_change_of_type() {
    let fixture = local();
    let root = &fixture.root;
    write(root, "a", "file\n");
    write(root, "b/inner", "inner\n");
    write(root, "z", "z\n");
    commit(root, "second");
    std::fs::remove_file(root.join("a")).expect("removed");
    std::os::unix::fs::symlink("kept", root.join("a")).expect("linked");
    std::fs::remove_dir_all(root.join("b")).expect("removed");
    write(root, "b", "diff --git a/x b/x\n@@ -1 +1 @@\n");
    write(root, "z", "Z\n");
    let session = fixture.session_in(root).await;

    let answer = fixture.diff(&session).await;

    assert_eq!(paths(&answer), ["a", "b", "b/inner", "z"]);
    let patch = |path| named(&answer, path).patch.as_deref();
    assert_eq!(
        patch("a"),
        Some("@@ -1 +0,0 @@\n-file\n@@ -0,0 +1 @@\n+kept\n\\ No newline at end of file\n")
    );
    assert_eq!(
        patch("b"),
        Some("@@ -0,0 +1,2 @@\n+diff --git a/x b/x\n+@@ -1 +1 @@\n")
    );
    assert_eq!(patch("z"), Some("@@ -1 +1 @@\n-z\n+Z\n"));
    let alone = fixture.file(&session, "b").await;
    assert_eq!(files(&alone), std::slice::from_ref(named(&answer, "b")));
}

#[tokio::test]
async fn the_persons_diff_settings_do_not_change_the_answer() {
    let fixture = local();
    let root = &fixture.root;
    write(root, "kept", "one\n\nthree\n");
    write(root, "blank", "a\n\nb\nc\n");
    for name in ["x", "y", "z"] {
        write(root, name, numbered(name, 10));
    }
    commit(root, "second");
    for name in ["x", "y", "z"] {
        std::fs::remove_file(root.join(name)).expect("removed");
        write(root, &format!("{name}-moved"), numbered(name, 9));
    }
    write(root, "blank", "a\n\nb\nC\n");
    let session = fixture.session_in(root).await;
    let plain = fixture.diff(&session).await;
    assert_eq!(named(&plain, "x-moved").status, ChangedFileStatus::Renamed);
    for (name, value) in [
        ("diff.suppressBlankEmpty", "true"),
        ("diff.noprefix", "true"),
        ("diff.context", "0"),
        ("diff.external", "false"),
        ("diff.renameLimit", "1"),
        ("color.ui", "always"),
        ("core.quotePath", "false"),
    ] {
        git(root, &["config", name, value]);
    }

    assert_eq!(fixture.diff(&session).await, plain);
    assert_eq!(
        named(&plain, "blank").patch.as_deref(),
        Some("@@ -1,4 +1,4 @@\n a\n \n b\n-c\n+C\n")
    );
}

#[tokio::test]
async fn a_long_file_is_held_back_until_it_is_asked_for() {
    let fixture = local();
    let root = &fixture.root;
    let many = numbered("", 3_001);
    write(root, "many", &many);
    write(root, "wide", "x".repeat(300 * 1024));
    write(root, "short", "a\n");
    let session = fixture.session_in(root).await;

    let answer = fixture.diff(&session).await;

    for (path, added) in [("many", 3_001), ("wide", 1)] {
        let held = named(&answer, path);
        assert_eq!(held.held_back, Some(HeldBack::OnRequest), "{path}");
        assert_eq!((held.additions, &held.patch), (Some(added), &None));
        let alone = fixture.file(&session, path).await;
        let [sent] = files(&alone) else {
            panic!("one file is answered: {:?}", paths(&alone));
        };
        assert_eq!(sent.held_back, None);
        assert!(
            sent.patch
                .as_deref()
                .is_some_and(|patch| patch.len() > 10_000)
        );
        assert_eq!(alone.revision, answer.revision);
    }
    assert!(named(&answer, "short").patch.is_some());
    assert_eq!(files(&fixture.file(&session, "unchanged").await), []);
}

#[tokio::test]
async fn a_file_too_long_to_send_alone_is_unavailable() {
    let fixture = local();
    write(&fixture.root, "huge", "x".repeat(9 * 1024 * 1024));
    let session = fixture.session_in(&fixture.root).await;

    let alone = fixture.file(&session, "huge").await;

    let [huge] = files(&alone) else {
        panic!("one file is answered");
    };
    assert_eq!(huge.held_back, Some(HeldBack::Unavailable));
    assert_eq!(huge.patch, None);
}

#[tokio::test]
async fn an_answer_holds_at_most_eight_mebibytes_of_patches() {
    let fixture = local();
    for at in 0..40 {
        write(&fixture.root, &format!("f{at:02}"), "x".repeat(250 * 1024));
    }
    let session = fixture.session_in(&fixture.root).await;

    let answer = fixture.diff(&session).await;

    let sent: usize = files(&answer)
        .iter()
        .filter_map(|file| Some(file.patch.as_ref()?.len()))
        .sum();
    assert!(sent > 7 * 1024 * 1024 && sent <= 8 * 1024 * 1024, "{sent}");
    let last = named(&answer, "f39");
    assert_eq!(last.held_back, Some(HeldBack::OnRequest));
    assert_eq!(last.additions, Some(1));
}

#[tokio::test]
async fn past_the_most_files_an_answer_says_it_is_cut() {
    let fixture = local();
    for at in 0..5_001 {
        std::fs::write(fixture.root.join(format!("f{at:04}")), "a\n").expect("written");
    }
    let session = fixture.session_in(&fixture.root).await;

    let answer = fixture.diff(&session).await;

    assert!(answer.truncated);
    assert_eq!(files(&answer).len(), 5_000);
    let beyond = fixture.file(&session, "f5000").await;
    assert_eq!(paths(&beyond), ["f5000"]);
}

#[tokio::test]
async fn a_generated_file_is_a_known_lock_file_or_what_the_repository_marks() {
    let fixture = local();
    let root = &fixture.root;
    write(
        root,
        ".gitattributes",
        "gen/** linguist-generated\n*.pb linguist-generated=true\nyarn.lock -linguist-generated\n",
    );
    for path in ["Cargo.lock", "a.pb", "gen/x", "own", "web/yarn.lock"] {
        write(root, path, "a\n");
    }
    let session = fixture.session_in(root).await;

    let answer = fixture.diff(&session).await;

    let generated: Vec<_> = files(&answer)
        .iter()
        .filter(|file| file.generated)
        .map(|file| file.path.as_str())
        .collect();
    assert_eq!(generated, ["Cargo.lock", "a.pb", "gen/x"]);
}

#[tokio::test]
async fn a_check_says_whether_the_answer_is_out_of_date_and_sends_no_file() {
    let fixture = local();
    write(&fixture.root, "loose", "a\n");
    let session = fixture.session_in(&fixture.root).await;
    let held = fixture.diff(&session).await.revision.expect("a revision");

    let same = fixture.check(&session, &held).await;
    assert_eq!((same.outdated, &same.files), (Some(false), &None));
    assert_eq!(same.revision.as_ref(), Some(&held));

    write(&fixture.root, "loose", "b\n");
    let moved = fixture.check(&session, &held).await;
    assert_eq!((moved.outdated, &moved.files), (Some(true), &None));
    assert_ne!(moved.revision, Some(held));
}

fn everything_under(dir: &Path) -> Vec<(PathBuf, Option<Vec<u8>>)> {
    let mut found = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(dir).expect("listed") {
            let path = entry.expect("read").path();
            if path.is_dir() {
                pending.push(path.clone());
            }
            let bytes = std::fs::read(&path).ok();
            found.push((path, bytes));
        }
    }
    found.sort();
    found
}

#[tokio::test]
async fn reading_a_diff_changes_nothing_in_the_repository() {
    let fixture = local();
    let root = &fixture.root;
    write(root, "staged", "a\n");
    git(root, &["add", "staged"]);
    write(root, "staged", "b\n");
    write(root, "loose", "c\n");
    let session = fixture.session_in(root).await;
    let before = everything_under(root);

    let answer = fixture.diff(&session).await;

    assert_eq!(paths(&answer), ["loose", "staged"]);
    assert!(everything_under(root) == before, "the repository changed");
    let scratch = fixture.tmp.path().join("data/checkpoints");
    assert_eq!(std::fs::read_dir(scratch).expect("listed").count(), 0);
}

#[tokio::test]
async fn a_session_outside_git_has_no_diff() {
    let fixture = bare_directory();
    let session = fixture.session_in(&fixture.root).await;

    assert_eq!(fixture.diff(&session).await, SessionDiffResponse::default());
}

#[tokio::test]
async fn a_session_that_is_unknown_or_whose_directory_is_gone_is_refused() {
    let fixture = local();
    let refused = fixture.asked(SessionDiffRequest::new("nobody")).await;
    assert_eq!(
        refused.expect_err("unknown").code,
        error_code::RESOURCE_NOT_FOUND
    );

    let session = fixture.session_in(&fixture.root).await;
    std::fs::remove_dir_all(&fixture.root).expect("removed");
    let refused = fixture.asked(SessionDiffRequest::new(&session)).await;
    let refused = refused.expect_err("its directory is gone");
    assert_eq!(refused.data.expect("data")["reason"], "cwdUnavailable");
}

const BOTH: [DiffComparison; 2] = [DiffComparison::Base, DiffComparison::LastTurn];

#[tokio::test]
async fn the_last_turn_is_what_changed_since_its_prompt() {
    let fixture = local();
    let session = fixture.started(&fixture.root, "agent", true).await;
    let tree = fixture.cwd(&session).await;
    assert_eq!(fixture.diff(&session).await.offers, [DiffComparison::Base]);

    write(&tree, "before", "a\n");
    fixture.prompt(&session).await;
    write(&tree, "after", "b\n");

    let turn = fixture.last_turn(&session).await;
    assert_eq!(turn.offers, BOTH);
    assert_eq!(
        turn.compared,
        Some(Compared {
            kind: ComparedKind::LastTurn,
            name: None,
            commit: None,
        })
    );
    assert_eq!(paths(&turn), ["after"]);
    assert_eq!(paths(&fixture.diff(&session).await), ["after", "before"]);

    fixture.prompt(&session).await;
    assert_eq!(files(&fixture.last_turn(&session).await), []);
}

#[tokio::test]
async fn a_steer_does_not_restart_the_last_turn() {
    let fixture = local();
    let session = fixture.started(&fixture.root, "steering", true).await;
    let tree = fixture.cwd(&session).await;
    fixture
        .send(PromptRequest::text(session.clone(), "go".to_string()))
        .await;
    tokio::time::timeout(SOON, async {
        while fixture.diff(&session).await.offers != BOTH {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the prompt has its checkpoint");
    write(&tree, "early", "a\n");
    fixture
        .send(PromptRequest::text(session.clone(), "also".to_string()).steering())
        .await;
    assert_eq!(fixture.steers.received().len(), 1);
    write(&tree, "late", "b\n");

    let turn = fixture.last_turn(&session).await;
    fixture.gate.open();

    assert_eq!(turn.offers, BOTH);
    assert_eq!(paths(&turn), ["early", "late"]);
}

#[tokio::test]
async fn the_last_turn_is_not_offered_outside_a_worktree_the_daemon_made() {
    let fixture = local();
    let session = fixture.session_in(&fixture.root).await;
    fixture.prompt(&session).await;
    write(&fixture.root, "loose", "a\n");

    let answer = fixture.last_turn(&session).await;

    assert_eq!(answer.offers, [DiffComparison::Base]);
    assert_eq!(
        answer.compared.as_ref().expect("a base").kind,
        ComparedKind::Uncommitted
    );
    assert_eq!(paths(&answer), ["loose"]);
}

#[tokio::test]
async fn the_last_turn_is_not_offered_while_a_relayed_server_has_not_listed_its_sessions() {
    let fixture = local();
    let session = fixture.started(&fixture.root, "agent", true).await;
    fixture.prompt(&session).await;
    assert_eq!(fixture.last_turn(&session).await.offers, BOTH);

    relay_silent(&fixture.state, "desk");

    let answer = fixture.last_turn(&session).await;
    assert_eq!(answer.offers, [DiffComparison::Base]);
}

#[tokio::test]
async fn a_fork_and_the_parent_it_shares_a_worktree_with_are_not_offered_the_last_turn() {
    let fixture = local();
    let parent = fixture.started(&fixture.root, "agent", true).await;
    fixture.prompt(&parent).await;
    assert_eq!(fixture.diff(&parent).await.offers, BOTH);

    let forked = handle_request(
        ClientRequest::Fork(ForkSessionRequest::new(parent.clone())),
        &fixture.state,
    )
    .await
    .expect("forks");
    let fork = serde_json::from_value::<ForkSessionResponse>(forked)
        .expect("decodes")
        .session_id
        .to_string();
    fixture.prompt(&fork).await;

    for session in [&parent, &fork] {
        assert_eq!(
            fixture.diff(session).await.offers,
            [DiffComparison::Base],
            "{session}"
        );
    }

    handle_request(
        ClientRequest::Archive(ArchiveSessionRequest::new(fork)),
        &fixture.state,
    )
    .await
    .expect("archived");
    assert_eq!(fixture.diff(&parent).await.offers, BOTH);
}

#[tokio::test]
async fn what_git_cannot_read_is_left_out_of_the_answer() {
    use std::os::unix::fs::PermissionsExt as _;

    let fixture = local();
    let root = &fixture.root;
    write(root, "readable", "a\n");
    write(root, "locked", "b\n");
    std::fs::set_permissions(root.join("locked"), std::fs::Permissions::from_mode(0o000))
        .expect("locked");
    write(root, "nested/scaffold", "c\n");
    git(&root.join("nested"), &["init", "-q"]);
    let session = fixture.session_in(root).await;

    assert_eq!(paths(&fixture.diff(&session).await), ["readable"]);
}

#[tokio::test]
async fn a_file_git_would_refuse_for_its_line_endings_is_in_the_answer() {
    let fixture = local();
    let root = &fixture.root;
    git(root, &["config", "core.autocrlf", "input"]);
    git(root, &["config", "core.safecrlf", "true"]);
    write(root, "dos", "a\r\n");
    let session = fixture.session_in(root).await;

    assert_eq!(paths(&fixture.diff(&session).await), ["dos"]);
}

#[tokio::test]
async fn a_repository_git_refuses_to_read_is_an_error_not_an_absent_diff() {
    let fixture = local();
    let session = fixture.session_in(&fixture.root).await;
    write(&fixture.root, ".git/config", "[broken\n");

    let refused = fixture.asked(SessionDiffRequest::new(session)).await;

    let error = refused.expect_err("git read nothing");
    assert!(error.message.contains("config"), "{error:?}");
}

#[tokio::test]
async fn a_reading_runs_none_of_the_repositorys_hooks_and_shares_no_index() {
    use std::os::unix::fs::PermissionsExt as _;

    let fixture = local();
    let root = &fixture.root;
    let ran = fixture.tmp.path().join("ran");
    let hook = root.join(".git/hooks/post-index-change");
    write(
        root,
        ".git/hooks/post-index-change",
        format!("#!/bin/sh\ntouch '{}'\n", ran.display()),
    );
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).expect("executable");
    git(root, &["config", "core.splitIndex", "true"]);
    write(root, "new", "a\n");
    let session = fixture.session_in(root).await;

    fixture.diff(&session).await;

    assert!(!ran.exists(), "the hook ran");
    let shared = std::fs::read_dir(root.join(".git"))
        .expect("listed")
        .flatten()
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("sharedindex")
        });
    assert_eq!(shared.count(), 0);
}

#[tokio::test]
async fn an_object_a_partial_clone_left_behind_is_not_fetched() {
    let fixture = local();
    let root = &fixture.root;
    git(root, &["config", "uploadpack.allowFilter", "true"]);
    git(root, &["switch", "-qc", "work"]);
    write(root, "kept", "one\n2\nthree\n");
    commit(root, "work");
    git(root, &["switch", "-q", "main"]);
    let partial = fixture.tmp.path().join("partial");
    let named = partial.to_str().expect("utf-8");
    let origin = format!("file://{}", root.display());
    let filter = "--filter=blob:none";
    git(root, &["clone", "-q", filter, "-b", "work", &origin, named]);
    let session = fixture.session_in(&partial).await;

    let refused = fixture.asked(SessionDiffRequest::new(session)).await;

    assert_eq!(
        refused.expect_err("an object is missing").code,
        error_code::INTERNAL_ERROR
    );
}

/// Has git run `clean` over `sub/new` when it stages it.
fn filtered(root: &Path, clean: &str) {
    write(root, "sub/new", "a\n");
    write(root, ".git/info/attributes", "sub/new filter=slow\n");
    git(root, &["config", "filter.slow.clean", clean]);
}

#[tokio::test]
async fn one_reading_of_a_repository_runs_at_a_time() {
    let fixture = local();
    let root = &fixture.root;
    let log = fixture.tmp.path().join("log");
    let at = log.display();
    let clean = format!("echo in >> '{at}'; sleep 0.2; echo out >> '{at}'; cat");
    filtered(root, &clean);
    let session = fixture.session_in(root).await;
    let beside = fixture.session_in(&root.join("sub")).await;

    tokio::join!(fixture.diff(&session), fixture.diff(&beside));

    let log = std::fs::read_to_string(&log).expect("the filter ran");
    let runs: Vec<&str> = log.lines().collect();
    assert!(runs.len() >= 4, "{runs:?}");
    assert!(runs.chunks(2).all(|run| run == ["in", "out"]), "{runs:?}");
}

#[tokio::test]
async fn a_reading_that_takes_too_long_is_given_up() {
    let fixture = local();
    filtered(&fixture.root, "sleep 3; cat");
    let session = fixture.session_in(&fixture.root).await;
    tokio::time::pause();

    let refused = fixture.asked(SessionDiffRequest::new(session)).await;

    let error = refused.expect_err("given up");
    assert!(error.message.contains("over 30 seconds"), "{error:?}");
}

#[tokio::test]
async fn a_patch_is_measured_as_it_is_sent() {
    let fixture = local();
    let mut latin = vec![0xe9; 100 * 1024];
    latin.push(b'\n');
    write(&fixture.root, "latin", latin);
    let session = fixture.session_in(&fixture.root).await;

    let answer = fixture.diff(&session).await;

    assert_eq!(named(&answer, "latin").held_back, Some(HeldBack::OnRequest));
}
