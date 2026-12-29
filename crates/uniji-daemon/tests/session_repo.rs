//! A session keeps naming its repository after the worktree it ran in is gone.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use tempfile::TempDir;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::restore::restore;
use uniji_daemon::session_file::{Record, SessionHeader, transcript_file_name};
use uniji_daemon::testing::{fixture_git, harness_at, stub_runner};
use uniji_protocol::{
    request::ClientRequest,
    session::{NewSessionRequest, NewSessionResponse},
};

fn git(dir: &Path, args: &[&str]) {
    let status = fixture_git(dir)
        .args(args)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .expect("git runs");
    assert!(status.success(), "git {args:?} failed in {}", dir.display());
}

fn repo_with_worktree() -> (TempDir, PathBuf, PathBuf) {
    let tmp = TempDir::new().expect("a temp dir");
    let root = tmp.path().join("fixture-repo");
    std::fs::create_dir(&root).expect("the repo dir");
    git(&root, &["init", "-q"]);
    std::fs::write(root.join("f"), "x").expect("a file");
    git(&root, &["add", "f"]);
    git(&root, &["commit", "-qm", "c"]);
    let tree = root.join(".claude/worktrees/task-slug-9d841c");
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
    );
    (tmp, root, tree)
}

fn remove_worktree(root: &Path, tree: &Path) {
    git(root, &["worktree", "remove", tree.to_str().expect("utf-8")]);
    assert!(!tree.exists());
}

#[tokio::test]
async fn a_restored_session_names_its_repo_after_its_worktree_is_removed() {
    let (_tmp, root, tree) = repo_with_worktree();
    let sessions = TempDir::new().expect("a sessions dir");
    let (state, _events) = harness_at(
        sessions.path().to_path_buf(),
        vec![(
            "claude".to_string(),
            stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
        )],
    );
    let created: NewSessionResponse = serde_json::from_value(
        handle_request(
            ClientRequest::NewSession(NewSessionRequest {
                cwd: Some(tree.clone()),
                ..NewSessionRequest::default()
            }),
            &state,
        )
        .await
        .expect("the adapter starts"),
    )
    .expect("decodes");

    remove_worktree(&root, &tree);
    let file = std::fs::read_to_string(
        sessions
            .path()
            .join(transcript_file_name(&created.session_id.0)),
    )
    .expect("the transcript was written");
    let Record::Header(header) =
        serde_json::from_str(file.lines().next().expect("a header line")).expect("decodes")
    else {
        panic!("the first line is the header");
    };
    assert_eq!(header.repo.as_deref(), Some("fixture-repo"));

    let restored = restore(sessions.path()).await;

    let session = restored
        .sessions
        .get(&*created.session_id.0)
        .expect("the session restores");
    assert_eq!(session.repo.as_deref(), Some("fixture-repo"));
}

#[tokio::test]
async fn a_header_without_a_repo_resolves_from_the_removed_worktrees_ancestor() {
    let (_tmp, root, tree) = repo_with_worktree();
    remove_worktree(&root, &tree);
    let sessions = TempDir::new().expect("a sessions dir");
    let header = serde_json::to_string(&Record::Header(SessionHeader {
        version: uniji_daemon::stored::FORMAT_VERSION,
        session_id: "claude:1:acp-1".to_string(),
        label: "Session 1".to_string(),
        label_n: 1,
        adapter: "claude".to_string(),
        generation: 1,
        created_at: 0,
        acp_session_id: Some("acp-1".to_string()),
        cwd: Some(tree),
        worktree: None,
        repo: None,
        notify: true,
        scripted: false,
        unattended: false,
        parent: None,
        origin: None,
        inherits_through: None,
        unfinished_turn: None,
        subagent: false,
    }))
    .expect("serializes");
    std::fs::write(
        sessions.path().join(transcript_file_name("claude:1:acp-1")),
        format!("{header}\n"),
    )
    .expect("writes");

    let restored = restore(sessions.path()).await;

    let session = restored
        .sessions
        .get("claude:1:acp-1")
        .expect("the session restores");
    assert_eq!(session.repo.as_deref(), Some("fixture-repo"));
}
