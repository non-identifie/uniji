//! `PostArchive` as the daemon runs it, read from inside the hook.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::support::command_hook;
use serde_json::Value;
use tokio::sync::broadcast;
use uniji_config::{Hook, HookEvent, TreeRemoval};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::lifecycle::Lifecycle;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    NewSessionLog, boot_restored_hooked, fixture_git, harness_hooked, logging_stub_runner,
};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ArchiveSessionRequest, CloseSessionRequest, DeleteSessionRequest, NewSessionRequest,
    NewWorktree, UnarchiveSessionRequest,
};

use crate::worktree_removal::{holding_a_file, sweep, undecided, until_removal_held};

pub(crate) fn hook(script: &str) -> Hook {
    command_hook(HookEvent::PostArchive, script)
}

/// Appends one line a run: whether the tree it was handed is on disk, where it ran, and what it
/// read.
fn recorder(log: &Path) -> Hook {
    hook(&format!(
        r#"read -r fed
tree=$(printf '%s' "$fed" | sed -n 's/.*"worktree":"\([^"]*\)".*/\1/p')
if [ -d "$tree" ]; then found=there; else found=gone; fi
printf '%s\t%s\t%s\n' "$found" "$(pwd -P)" "$fed" >> {}"#,
        shell_words::quote(&log.to_string_lossy())
    ))
}

pub(crate) struct Daemon {
    pub(crate) state: Arc<SharedState>,
    pub(crate) news: NewSessionLog,
    pub(crate) root: PathBuf,
    log: PathBuf,
    dir: tempfile::TempDir,
}

struct Run {
    found: String,
    ran_in: PathBuf,
    fed: Value,
}

pub(crate) fn git(dir: &Path, args: &[&str]) {
    let output = fixture_git(dir).args(args).output().expect("git runs");
    assert!(output.status.success(), "git {args:?}: {output:?}");
}

pub(crate) fn daemon(before: Vec<Hook>) -> Daemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let root = dir.path().join("project");
    std::fs::create_dir(&root).expect("the repo dir");
    git(&root, &["init", "-q", "-b", "main"]);
    std::fs::write(root.join("f"), "x").expect("a file");
    git(&root, &["add", "f"]);
    git(&root, &["commit", "-qm", "first"]);
    let sessions_dir = dir.path().join("data/sessions");
    std::fs::create_dir_all(&sessions_dir).expect("the sessions dir");
    let log = dir.path().join("ran");
    let news = NewSessionLog::new();
    let mut hooks = before;
    hooks.push(recorder(&log));
    let (state, _events) = harness_hooked(sessions_dir, adapters(&news), hooks);
    Daemon {
        state,
        news,
        root,
        log,
        dir,
    }
}

fn adapters(news: &NewSessionLog) -> Vec<(String, uniji_daemon::adapter::AdapterRunner)> {
    vec![(
        "claude".to_string(),
        logging_stub_runner("acp", None, news.clone()),
    )]
}

impl Daemon {
    pub(crate) async fn session(&self, request: NewSessionRequest) -> String {
        let request = NewSessionRequest {
            cwd: Some(self.root.clone()),
            ..request
        };
        let created = handle_request(ClientRequest::NewSession(request), &self.state)
            .await
            .expect("starts");
        created["sessionId"].as_str().expect("an id").to_owned()
    }

    pub(crate) async fn worktree_session(&self) -> (String, PathBuf) {
        let id = self
            .session(NewSessionRequest::default().with_worktree(NewWorktree {}))
            .await;
        let tree = self.news.cwds().pop().expect("a tree");
        (id, tree)
    }

    pub(crate) async fn archive(&self, id: &str) {
        handle_request(
            ClientRequest::Archive(ArchiveSessionRequest::new(id.to_owned())),
            &self.state,
        )
        .await
        .expect("archives");
    }

    /// A second session in `tree`, as a fork is, which keeps it until it archives.
    pub(crate) async fn sharer(&self, tree: &Path) -> String {
        let request = NewSessionRequest {
            cwd: Some(tree.to_path_buf()),
            ..NewSessionRequest::default()
        };
        let created = handle_request(ClientRequest::NewSession(request), &self.state)
            .await
            .expect("starts");
        created["sessionId"].as_str().expect("an id").to_owned()
    }

    async fn unarchive(&self, id: &str) {
        handle_request(
            ClientRequest::Unarchive(UnarchiveSessionRequest::new(id.to_owned())),
            &self.state,
        )
        .await
        .expect("unarchives");
    }

    fn runs(&self) -> Vec<Run> {
        let log = match std::fs::read_to_string(&self.log) {
            Ok(log) => log,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(error) => panic!("{}: {error}", self.log.display()),
        };
        log.split_inclusive('\n')
            // A row the hook is still writing has no newline yet.
            .filter_map(|line| line.strip_suffix('\n'))
            .map(|line| {
                let mut fields = line.splitn(3, '\t');
                let mut next = || fields.next().expect("three fields a row");
                Run {
                    found: next().to_owned(),
                    ran_in: PathBuf::from(next()),
                    fed: serde_json::from_str(next()).expect("JSON"),
                }
            })
            .collect()
    }

    /// The bound is a hang guard: the archive's own sweep alone may wait 30 s on `lsof`.
    async fn first_run(&self) -> Run {
        tokio::time::timeout(Duration::from_secs(300), async {
            loop {
                if let Some(run) = self.runs().into_iter().next() {
                    return run;
                }
                if undecided(&self.state).await {
                    sweep(&self.state).await;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the hook runs")
    }
}

/// What was raised for `session` since the last look: each removal and its reason. An archive
/// raises at once or from a sweep, so after a `sweep` nothing is still on its way.
fn raised(
    heard: &mut broadcast::Receiver<Lifecycle>,
    session: &str,
) -> Vec<(TreeRemoval, Option<String>)> {
    std::iter::from_fn(|| heard.try_recv().ok())
        .filter_map(|event| match event {
            Lifecycle::SessionArchived(ask) if ask.envelope.session_id == session => {
                Some((ask.removal, ask.kept_because))
            }
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_removed_tree_is_gone_when_the_hook_runs_in_the_main_checkout() {
    let daemon = daemon(Vec::new());
    let (id, tree) = daemon.worktree_session().await;

    daemon.archive(&id).await;

    let run = daemon.first_run().await;
    assert_eq!(run.found, "gone");
    assert_eq!(
        run.ran_in,
        daemon.root.canonicalize().expect("the checkout")
    );
    assert_eq!(run.fed["hook_event_name"], "PostArchive");
    assert_eq!(run.fed["session_id"], id.as_str());
    assert_eq!(run.fed["worktree"], tree.to_string_lossy().as_ref());
    assert_eq!(run.fed["removal"], "removed");
    assert_eq!(run.fed.get("kept_because"), None);
}

#[tokio::test]
async fn a_tree_kept_for_good_is_named_with_why() {
    let daemon = daemon(Vec::new());
    let (id, tree) = daemon.worktree_session().await;
    git(&tree, &["update-ref", "refs/worktree/mine", "HEAD"]);

    daemon.archive(&id).await;

    let run = daemon.first_run().await;
    assert_eq!(run.found, "there");
    assert_eq!(run.ran_in, tree.canonicalize().expect("the tree"));
    assert_eq!(run.fed["removal"], "kept");
    let why = run.fed["kept_because"].as_str().expect("a reason");
    assert!(why.contains("refs/worktree/mine"), "{why}");
}

#[tokio::test]
async fn a_tree_a_process_holds_raises_once_when_a_later_sweep_removes_it() {
    let daemon = daemon(Vec::new());
    let (id, tree) = daemon.worktree_session().await;
    let mut heard = daemon.state.lifecycle_tx.subscribe();
    let holder = holding_a_file(&tree);

    daemon.archive(&id).await;
    sweep(&daemon.state).await;
    assert_eq!(raised(&mut heard, &id), []);
    assert!(tree.exists(), "the process keeps it");

    drop(holder);
    sweep(&daemon.state).await;
    sweep(&daemon.state).await;
    assert_eq!(raised(&mut heard, &id), [(TreeRemoval::Removed, None)]);
}

#[tokio::test]
async fn an_open_session_in_the_tree_holds_the_hook_until_it_archives() {
    let daemon = daemon(Vec::new());
    let (id, tree) = daemon.worktree_session().await;
    let sharer = daemon.sharer(&tree).await;
    let mut heard = daemon.state.lifecycle_tx.subscribe();

    daemon.archive(&id).await;
    sweep(&daemon.state).await;
    assert_eq!(raised(&mut heard, &id), []);

    daemon.archive(&sharer).await;
    sweep(&daemon.state).await;
    assert_eq!(raised(&mut heard, &id), [(TreeRemoval::Removed, None)]);
}

#[tokio::test]
async fn a_reopen_ends_the_wait_and_a_later_archive_raises_its_own() {
    let daemon = daemon(Vec::new());
    let (id, tree) = daemon.worktree_session().await;
    let sharer = daemon.sharer(&tree).await;
    let mut heard = daemon.state.lifecycle_tx.subscribe();
    let reopened = (
        TreeRemoval::Kept,
        Some("the session was reopened".to_owned()),
    );

    daemon.archive(&id).await;
    daemon.unarchive(&id).await;
    sweep(&daemon.state).await;
    assert_eq!(raised(&mut heard, &id), std::slice::from_ref(&reopened));

    daemon.archive(&id).await;
    daemon.unarchive(&id).await;
    daemon.archive(&id).await;
    assert_eq!(raised(&mut heard, &id), [reopened]);

    daemon.archive(&sharer).await;
    sweep(&daemon.state).await;
    assert_eq!(raised(&mut heard, &id), [(TreeRemoval::Removed, None)]);
}

#[tokio::test]
async fn a_tree_a_person_took_over_is_kept_at_once() {
    let daemon = daemon(Vec::new());
    let (id, tree) = daemon.worktree_session().await;
    git(
        &daemon.root,
        &["worktree", "unlock", &tree.to_string_lossy()],
    );
    let mut heard = daemon.state.lifecycle_tx.subscribe();

    daemon.archive(&id).await;
    sweep(&daemon.state).await;
    sweep(&daemon.state).await;

    let taken = Some("a person took it over".to_owned());
    assert_eq!(raised(&mut heard, &id), [(TreeRemoval::Kept, taken)]);
}

#[tokio::test]
async fn a_restart_keeps_the_wait_of_a_tree_still_held() {
    let daemon = daemon(Vec::new());
    let (id, tree) = daemon.worktree_session().await;
    let sharer = daemon.sharer(&tree).await;
    daemon.archive(&id).await;
    sweep(&daemon.state).await;

    let sessions_dir = daemon.dir.path().join("data/sessions");
    let hooks = vec![recorder(&daemon.log)];
    let (state, _unsettled) =
        boot_restored_hooked(&sessions_dir, adapters(&daemon.news), hooks).await;
    let restarted = Daemon { state, ..daemon };
    let mut heard = restarted.state.lifecycle_tx.subscribe();

    sweep(&restarted.state).await;
    assert_eq!(raised(&mut heard, &id), []);
    restarted.archive(&sharer).await;
    sweep(&restarted.state).await;
    assert_eq!(raised(&mut heard, &id), [(TreeRemoval::Removed, None)]);
}

#[tokio::test]
async fn a_session_with_no_tree_reads_none() {
    let daemon = daemon(Vec::new());
    let id = daemon.session(NewSessionRequest::default()).await;

    daemon.archive(&id).await;

    let run = daemon.first_run().await;
    assert_eq!(run.fed["removal"], "none");
    assert_eq!(run.fed.get("worktree"), None);
    assert_eq!(run.fed.get("kept_because"), None);
}

#[tokio::test]
async fn a_close_runs_nothing_and_an_archive_runs_once() {
    let daemon = daemon(Vec::new());
    let id = daemon.session(NewSessionRequest::default()).await;
    let mut heard = daemon.state.lifecycle_tx.subscribe();

    handle_request(
        ClientRequest::Close(CloseSessionRequest::new(id.clone())),
        &daemon.state,
    )
    .await
    .expect("closes");
    sweep(&daemon.state).await;
    assert_eq!(raised(&mut heard, &id), []);

    daemon.archive(&id).await;
    daemon.archive(&id).await;
    sweep(&daemon.state).await;
    assert_eq!(raised(&mut heard, &id), [(TreeRemoval::NoTree, None)]);
    daemon.first_run().await;
    // Long enough for a second run to write its row.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(daemon.runs().len(), 1);
}

#[tokio::test]
async fn a_session_deleted_before_its_removal_settles_still_runs_the_hook() {
    let daemon = daemon(Vec::new());
    let (id, tree) = daemon.worktree_session().await;
    daemon.state.fixtures.removal_held.arm();
    daemon.archive(&id).await;
    until_removal_held(&daemon.state, &id).await;

    handle_request(
        ClientRequest::Delete(DeleteSessionRequest::new(id.clone())),
        &daemon.state,
    )
    .await
    .expect("deletes");
    daemon.state.fixtures.removal_held.release();

    let run = daemon.first_run().await;
    assert_eq!(run.found, "there");
    assert_eq!(run.fed["session_id"], id.as_str());
    assert_eq!(run.fed["worktree"], tree.to_string_lossy().as_ref());
    assert_eq!(run.fed["kept_because"], "the session was deleted");
}

#[tokio::test]
async fn a_tree_that_cannot_be_looked_up_is_not_read_as_removed() {
    use std::os::unix::fs::PermissionsExt as _;
    let daemon = daemon(Vec::new());
    let (id, tree) = daemon.worktree_session().await;
    let parent = tree.parent().expect("a parent");
    let mode = |mode| std::fs::set_permissions(parent, std::fs::Permissions::from_mode(mode));
    mode(0o000).expect("shuts");

    daemon.archive(&id).await;
    let fed = daemon.first_run().await.fed;
    mode(0o700).expect("opens");

    assert_eq!(fed["removal"], "kept");
    let why = fed["kept_because"].as_str().expect("a reason");
    assert!(why.contains("could not be looked up"), "{why}");
}

#[tokio::test]
async fn a_failing_hook_leaves_the_next_to_run() {
    let daemon = daemon(vec![hook("exit 2"), hook("exit 1")]);
    let id = daemon.session(NewSessionRequest::default()).await;

    daemon.archive(&id).await;

    assert_eq!(daemon.first_run().await.fed["removal"], "none");
}
