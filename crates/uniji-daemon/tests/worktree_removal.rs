//! Archiving removes a session's worktree behind a snapshot ref, or keeps it and
//! says why. The session worktrees design § Removal.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::calls::{self, git, start};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::session_home;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    Altered, NewSessionLog, boot_restored, fixture_git, harness_at, logging_stub_runner,
    relay_away, relay_daemons, relay_daemons_altered, relay_silent, relay_until_closed,
};
use uniji_daemon::worktree_removal::{
    CARRIED_FILE_CAP, archive_ref, expire, removal_ref, sweep as sweep_once,
};
#[cfg(target_os = "macos")]
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::{
    request::ClientRequest,
    session::{
        ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewWorktree, SessionInfo,
        UnarchiveSessionRequest,
    },
};

fn git_succeeds(dir: &Path, args: &[&str]) -> bool {
    fixture_git(dir)
        .args(args)
        .output()
        .expect("git runs")
        .status
        .success()
}

/// A repository ignoring build output, notes, a hand-edited `.env`, and a file
/// `.worktreeinclude` lists.
fn repository(tmp: &Path) -> PathBuf {
    let root = tmp.join("project");
    std::fs::create_dir(&root).expect("the repo dir");
    git(&root, &["init", "-q", "-b", "main"]);
    std::fs::write(root.join("f"), "x").expect("a file");
    std::fs::write(
        root.join(".gitignore"),
        "target/\nnotes/\n.env*\nincluded.txt\ngenerated/\n",
    )
    .expect("ignores");
    std::fs::write(root.join(".worktreeinclude"), "included.txt\n.env*\n").expect("includes");
    git(&root, &["add", "-A"]);
    git(&root, &["commit", "-qm", "first"]);
    root
}

struct Session {
    state: Arc<SharedState>,
    root: PathBuf,
    tree: PathBuf,
    id: String,
    tmp: tempfile::TempDir,
}

async fn worktree_session() -> Session {
    let tmp = tempfile::tempdir().expect("temp dir");
    let root = repository(tmp.path());
    let news = NewSessionLog::new();
    let sessions_dir = tmp.path().join("data/sessions");
    std::fs::create_dir_all(&sessions_dir).expect("the sessions dir");
    let (state, _events) = harness_at(
        sessions_dir,
        vec![(
            "claude".to_string(),
            logging_stub_runner("acp", None, news.clone()),
        )],
    );
    let created = handle_request(
        ClientRequest::NewSession(
            NewSessionRequest {
                cwd: Some(root.clone()),
                ..NewSessionRequest::default()
            }
            .with_worktree(NewWorktree {}),
        ),
        &state,
    )
    .await
    .expect("the session is made");
    let [tree] = news.cwds().try_into().expect("one session");
    Session {
        state,
        root,
        tree,
        id: created["sessionId"].as_str().expect("an id").to_owned(),
        tmp,
    }
}

async fn archive(state: &Arc<SharedState>, id: &str) {
    calls::archive(state, id).await;
    sweep(state).await;
}

/// Sweeps until the processes in every tree were read. The daemon gives `lsof` 30 s, then keeps
/// the tree for its next sweep, so on a busy machine one sweep decides nothing.
pub(crate) async fn sweep(state: &Arc<SharedState>) {
    for _ in 0..20 {
        sweep_once(state).await;
        if !undecided(state).await {
            return;
        }
    }
    panic!("no sweep of 20 could read the processes in every tree");
}

/// Whether the last sweep ran out of time on a tree, rather than finding a reason to keep it.
pub(crate) async fn undecided(state: &Arc<SharedState>) -> bool {
    listed(state)
        .await
        .into_iter()
        .filter_map(|session| session.uniji.checkout?.kept)
        .any(|kept| ran_out_of_time(&kept))
}

fn ran_out_of_time(kept: &str) -> bool {
    kept.starts_with("the processes working in it could not be read")
        || kept.starts_with("rechecking it before removal")
}

/// `checkout.kept` as `session/list` serves it.
async fn kept(state: &Arc<SharedState>, id: &str) -> Option<String> {
    listed(state)
        .await
        .into_iter()
        .find(|session| session.id == id)
        .expect("listed")
        .uniji
        .checkout
        .expect("a checkout")
        .kept
}

async fn listed(state: &Arc<SharedState>) -> Vec<SessionInfo> {
    let listed: ListSessionsResponse = serde_json::from_value(
        handle_request(
            ClientRequest::ListSessions(
                ListSessionsRequest::default()
                    .archived(uniji_protocol::session::SessionArchiveFilter::Include),
            ),
            state,
        )
        .await
        .expect("lists"),
    )
    .expect("decodes");
    listed.sessions
}

pub(crate) fn write(path: &Path, text: &str) {
    std::fs::create_dir_all(path.parent().expect("a parent")).expect("dirs");
    std::fs::write(path, text).expect("writes");
}

async fn assert_kept(session: &Session, reason: &str) {
    assert!(session.tree.exists(), "the tree stays");
    let kept = kept(&session.state, &session.id).await;
    assert!(
        kept.as_deref().is_some_and(|kept| kept.contains(reason)),
        "kept for {reason:?}, got {kept:?}"
    );
}

#[tokio::test]
async fn archiving_snapshots_the_work_on_head_and_removes_the_tree() {
    let session = worktree_session().await;
    let tree = &session.tree;
    git(
        &session.root,
        &[
            "config",
            "--add",
            "session-clean.rebuildable",
            "^generated/",
        ],
    );
    git(
        tree,
        &["commit", "-q", "--allow-empty", "-m", "session work"],
    );
    let head = git(tree, &["rev-parse", "HEAD"]);
    let branch = git(tree, &["branch", "--show-current"]);
    write(&tree.join("f"), "changed");
    write(&tree.join("new.txt"), "untracked");
    write(&tree.join(".env"), "TOKEN=edited");
    write(&tree.join("notes/plan.md"), "the plan");
    write(&tree.join("target/debug/out"), "build output");
    write(&tree.join("generated/code.rs"), "repo build output");
    write(
        &session.root.join("included.txt"),
        "copied from the main checkout",
    );
    write(&tree.join("included.txt"), "copied from the main checkout");

    archive(&session.state, &session.id).await;

    assert!(!tree.exists(), "the tree is removed");
    assert!(!git(&session.root, &["worktree", "list"]).contains(&*tree.to_string_lossy()));
    assert_eq!(kept(&session.state, &session.id).await, None);
    let snapshot = archive_ref(&session.id);
    let root = &session.root;
    assert_eq!(git(root, &["rev-parse", &format!("{snapshot}^")]), head);
    let show = |path: &str| git(root, &["show", &format!("{snapshot}:{path}")]);
    assert_eq!(show("f"), "changed");
    assert_eq!(show("new.txt"), "untracked");
    assert_eq!(show(".env"), "TOKEN=edited");
    assert_eq!(show("notes/plan.md"), "the plan");
    for left_out in ["target/debug/out", "generated/code.rs", "included.txt"] {
        assert!(
            !git_succeeds(root, &["cat-file", "-e", &format!("{snapshot}:{left_out}")]),
            "{left_out} is rebuilt, not carried"
        );
    }
    assert!(
        git_succeeds(root, &["rev-parse", "--verify", &branch]),
        "the branch stays"
    );
}

#[tokio::test]
async fn a_listed_file_the_main_checkout_cannot_give_back_survives_an_archive() {
    let session = worktree_session().await;
    let (root, tree) = (&session.root, &session.tree);
    write(&root.join(".env"), "TOKEN=main");
    write(&tree.join(".env"), "TOKEN=next");
    write(&tree.join(".env.staging"), "TOKEN=staging");
    write(&tree.join("build/.env"), "TOKEN=build");
    let outside = session.tmp.path().join("outside");
    write(&outside, "linked");
    std::os::unix::fs::symlink(&outside, root.join("included.txt")).expect("links");
    write(&tree.join("included.txt"), "linked");
    write(&root.join(".env.same"), "TOKEN=same");
    write(&tree.join(".env.same"), "TOKEN=same");

    archive(&session.state, &session.id).await;

    assert!(!tree.exists(), "the tree is removed");
    let same = format!("{}:.env.same", archive_ref(&session.id));
    assert!(!git_succeeds(root, &["cat-file", "-e", &same]));

    unarchive(&session.state, &session.id).await;
    prompt(&session.state, &session.id).await;

    for (path, left) in [
        (".env", "TOKEN=next"),
        (".env.staging", "TOKEN=staging"),
        ("build/.env", "TOKEN=build"),
        ("included.txt", "linked"),
        (".env.same", "TOKEN=same"),
    ] {
        assert_eq!(read(&tree.join(path)), left, "{path}");
    }
}

#[tokio::test]
async fn an_ignored_list_that_lists_itself_is_carried() {
    let session = worktree_session().await;
    let (root, tree) = (&session.root, &session.tree);
    git(root, &["rm", "-q", "--cached", ".worktreeinclude"]);
    git(root, &["commit", "-qm", "the list is each person's own"]);
    git(tree, &["reset", "-q", "--hard", "main"]);
    for side in [root, tree] {
        write(&side.join(".gitignore"), ".env\n.worktreeinclude\n");
        write(&side.join(".worktreeinclude"), ".worktreeinclude\n.env\n");
        write(&side.join(".env"), "TOKEN=main");
    }

    archive(&session.state, &session.id).await;
    assert!(!tree.exists(), "the tree is removed");
    unarchive(&session.state, &session.id).await;
    prompt(&session.state, &session.id).await;

    assert_eq!(read(&tree.join(".env")), "TOKEN=main");
}

#[tokio::test]
async fn an_open_session_in_the_tree_keeps_it_until_that_session_closes() {
    let session = worktree_session().await;
    let sharer = handle_request(
        ClientRequest::NewSession(NewSessionRequest {
            cwd: Some(session.tree.clone()),
            ..NewSessionRequest::default()
        }),
        &session.state,
    )
    .await
    .expect("a second session runs there, as a fork does");

    archive(&session.state, &session.id).await;
    assert_kept(&session, "another open session runs in it").await;

    archive(&session.state, sharer["sessionId"].as_str().expect("an id")).await;
    assert!(!session.tree.exists(), "removed on the next close");
    assert_eq!(kept(&session.state, &session.id).await, None);
}

/// A daemon with a session open in `cwd`, not relayed yet.
async fn other_daemon(session: &Session, cwd: &Path) -> (Arc<SharedState>, String) {
    let sessions_dir = session.tmp.path().join("relayed/sessions");
    std::fs::create_dir_all(&sessions_dir).expect("the sessions dir");
    std::fs::create_dir_all(cwd).expect("its directory");
    let runner = logging_stub_runner("acp", None, NewSessionLog::new());
    let (desk, _events) = harness_at(sessions_dir, vec![("claude".to_string(), runner)]);
    let sharer = handle_request(
        ClientRequest::NewSession(NewSessionRequest {
            cwd: Some(cwd.to_path_buf()),
            ..NewSessionRequest::default()
        }),
        &desk,
    )
    .await
    .expect("a session runs there on the relayed server");
    (
        desk,
        sharer["sessionId"].as_str().expect("an id").to_owned(),
    )
}

/// [`other_daemon`], relayed from `session`'s as `desk`, once it has listed.
async fn relayed_sharer(session: &Session, cwd: &Path) -> (Arc<SharedState>, String) {
    let (desk, sharer) = other_daemon(session, cwd).await;
    relay_daemons(
        &session.state,
        &[("desk", None, Arc::clone(&desk))],
        &session.tmp.path().join("relay-tokens.json"),
    );
    until_listed(session, |rows| rows == 1).await;
    (desk, sharer)
}

/// Waits until `holds` of how many unarchived rows the live relayed servers list.
async fn until_listed(session: &Session, holds: impl Fn(usize) -> bool) {
    let open = || {
        session_home::listed(&session.state)
            .iter()
            .filter(|row| row.uniji.archived_at.is_none())
            .count()
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while !holds(open()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the relayed list settles");
}

#[tokio::test]
async fn a_relayed_session_in_the_tree_keeps_it_until_that_session_is_archived() {
    let session = worktree_session().await;
    let (desk, sharer) = relayed_sharer(&session, &session.tree.join("deeper")).await;

    archive(&session.state, &session.id).await;
    assert_kept(
        &session,
        "a session open on the relayed server desk runs in it",
    )
    .await;

    archive(&desk, &sharer).await;
    until_listed(&session, |rows| rows == 0).await;
    sweep(&session.state).await;
    assert!(!session.tree.exists(), "removed by the next sweep");
    assert_eq!(kept(&session.state, &session.id).await, None);
}

#[tokio::test]
async fn a_relayed_session_last_known_in_the_tree_keeps_it() {
    let session = worktree_session().await;
    let (desk, _) = relayed_sharer(&session, &session.tree).await;
    desk.shutdown.trigger();
    until_listed(&session, |rows| rows == 0).await;

    archive(&session.state, &session.id).await;
    assert_kept(
        &session,
        "a session open on the relayed server desk runs in it",
    )
    .await;
}

#[tokio::test]
async fn a_relayed_session_elsewhere_leaves_the_tree_to_its_removal() {
    let session = worktree_session().await;
    let _desk = relayed_sharer(&session, &session.root).await;

    archive(&session.state, &session.id).await;
    assert!(!session.tree.exists(), "nothing runs in it");
}

#[tokio::test]
async fn a_relayed_server_that_has_not_listed_keeps_the_tree() {
    let session = worktree_session().await;
    relay_silent(&session.state, "desk");

    archive(&session.state, &session.id).await;
    assert_kept(
        &session,
        "the relayed server desk has not listed all its sessions",
    )
    .await;
}

#[tokio::test]
async fn a_relayed_server_that_listed_in_part_keeps_the_tree() {
    let session = worktree_session().await;
    let (desk, sharer) = other_daemon(&session, &session.tree).await;
    relay_daemons_altered(
        &session.state,
        &[("desk", None, desk)],
        &session.tmp.path().join("relay-tokens.json"),
        Altered::ListedInPart,
    );
    let server = session_home::server_of(&session.state, &sharer).await;
    assert_eq!(server.expect("it listed"), None, "the part leaves it out");

    archive(&session.state, &session.id).await;
    assert_kept(
        &session,
        "the relayed server desk has not listed all its sessions",
    )
    .await;
}

/// Sweeps until the tree is gone, since a sweep made while the server is dialled keeps it.
async fn until_removed(session: &Session) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while session.tree.exists() {
            sweep(&session.state).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the tree is removed");
}

#[tokio::test]
async fn a_relayed_server_whose_program_is_closed_leaves_the_tree_to_its_removal() {
    let session = worktree_session().await;
    relay_away(&session.state, "desk", true);

    archive(&session.state, &session.id).await;
    until_removed(&session).await;
    assert_eq!(kept(&session.state, &session.id).await, None);
}

#[tokio::test]
async fn a_relayed_server_that_could_not_be_looked_up_keeps_the_tree() {
    let session = worktree_session().await;
    relay_away(&session.state, "desk", false);
    archive(&session.state, &session.id).await;

    // Long enough for several dials to have failed.
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        sweep(&session.state).await;
        assert_kept(
            &session,
            "the relayed server desk has not listed all its sessions",
        )
        .await;
    }
}

#[tokio::test]
async fn a_session_a_closed_server_last_listed_in_the_tree_keeps_it() {
    let session = worktree_session().await;
    let (desk, _) = other_daemon(&session, &session.tree).await;
    relay_until_closed(&session.state, "desk", Arc::clone(&desk));
    until_listed(&session, |rows| rows == 1).await;
    desk.shutdown.trigger();
    until_listed(&session, |rows| rows == 0).await;
    archive(&session.state, &session.id).await;

    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        sweep(&session.state).await;
        assert_kept(
            &session,
            "a session open on the relayed server desk runs in it",
        )
        .await;
    }
}

/// A process group ended however the test ends, so no fixture outlives it.
pub(crate) struct Group(std::process::Child);

impl Drop for Group {
    fn drop(&mut self) {
        let _ = std::process::Command::new("kill")
            .args(["-KILL", "--", &format!("-{}", self.0.id())])
            .status();
        let _ = self.0.wait();
    }
}

/// Starts `command` in a group of its own and waits for its first line, which it
/// prints once it holds what the test needs.
fn ready(mut command: std::process::Command) -> Group {
    use std::io::BufRead as _;
    use std::os::unix::process::CommandExt as _;
    let mut group = Group(
        command
            .stdout(std::process::Stdio::piped())
            .process_group(0)
            .spawn()
            .expect("the fixture starts"),
    );
    let stdout = group.0.stdout.take().expect("piped");
    let mut line = String::new();
    std::io::BufReader::new(stdout)
        .read_line(&mut line)
        .expect("the fixture reports");
    assert_eq!(line.trim(), "ready");
    group
}

pub(crate) fn holding_a_file(tree: &Path) -> Group {
    let mut command = std::process::Command::new("sh");
    command
        .args(["-c", "exec 3<f; echo ready; exec sleep 60"])
        .current_dir(tree);
    ready(command)
}

/// Moves the session's archive back past the idle grace.
async fn archived_long_ago(session: &Session) {
    let mut sessions = session.state.sessions.lock().await;
    sessions
        .get_mut(&session.id)
        .expect("the session")
        .archived_at = Some(1);
}

#[tokio::test]
async fn a_process_holding_a_file_in_the_tree_keeps_it_until_it_leaves() {
    let session = worktree_session().await;
    let holder = holding_a_file(&session.tree);

    archive(&session.state, &session.id).await;
    assert_kept(&session, "a process works in it").await;

    drop(holder);
    sweep(&session.state).await;
    assert!(!session.tree.exists(), "removed on the retry");
}

#[tokio::test]
async fn a_kept_tree_a_person_takes_over_no_longer_says_why_it_was_kept() {
    let session = worktree_session().await;
    let _holder = holding_a_file(&session.tree);
    archive(&session.state, &session.id).await;
    assert_kept(&session, "a process works in it").await;

    let tree = session.tree.to_string_lossy();
    git(&session.root, &["worktree", "unlock", &tree]);
    sweep(&session.state).await;

    assert!(session.tree.exists(), "the person's tree stays");
    assert_eq!(kept(&session.state, &session.id).await, None);
}

#[tokio::test]
async fn a_restart_does_not_bring_back_why_a_tree_taken_over_was_kept() {
    let session = worktree_session().await;
    let _holder = holding_a_file(&session.tree);
    archive(&session.state, &session.id).await;
    assert_kept(&session, "a process works in it").await;
    let tree = session.tree.to_string_lossy();
    git(&session.root, &["worktree", "unlock", &tree]);
    sweep(&session.state).await;
    cut_the_last_record(&session.state.sessions_dir, "worktree_kept");

    let runner = logging_stub_runner("acp", None, NewSessionLog::new());
    let (restarted, _) = boot_restored(
        &session.state.sessions_dir,
        vec![("claude".to_string(), runner)],
    )
    .await;

    assert_eq!(kept(&restarted, &session.id).await, None);
}

/// Leaves the directory's one session file as a daemon stopped before its last write would.
fn cut_the_last_record(sessions_dir: &Path, kind: &str) {
    let file = std::fs::read_dir(sessions_dir)
        .expect("the sessions dir")
        .map(|entry| entry.expect("an entry").path())
        .find(|path| path.extension().is_some_and(|end| end == "jsonl"))
        .expect("a session file");
    let text = read(&file);
    let (before, last) = text.trim_end().rsplit_once('\n').expect("records");
    assert!(last.contains(kind), "the last record is {last}");
    write(&file, &format!("{before}\n"));
}

#[tokio::test]
async fn a_process_listening_from_the_tree_keeps_it() {
    let session = worktree_session().await;
    let mut command = std::process::Command::new("python3");
    command
        .args([
            "-c",
            "import socket, time\ns = socket.socket()\ns.bind(('127.0.0.1', 0))\ns.listen()\nprint('ready', flush=True)\ntime.sleep(60)",
        ])
        .current_dir(&session.tree);
    let _server = ready(command);

    archive(&session.state, &session.id).await;
    assert_kept(&session, "a process works in it").await;
}

#[tokio::test]
async fn a_process_only_sitting_in_the_tree_keeps_it_through_the_grace_then_runs_on() {
    let session = worktree_session().await;
    let mut command = std::process::Command::new("sh");
    command
        .args(["-c", "echo ready; exec sleep 60"])
        .current_dir(&session.tree);
    let mut sitter = ready(command);

    archive(&session.state, &session.id).await;
    assert_kept(&session, "a process sits in it").await;

    archived_long_ago(&session).await;
    sweep(&session.state).await;
    assert!(!session.tree.exists(), "removed under the process");
    assert!(sitter.0.try_wait().expect("polls").is_none(), "not stopped");
}

#[tokio::test]
async fn a_kept_tree_names_the_agent_whose_host_started_the_process() {
    let session = worktree_session().await;
    let hosts = session.tmp.path().join("data/hosts");
    std::fs::create_dir_all(&hosts).expect("the hosts dir");
    let mut command = std::process::Command::new("sh");
    command
        .args([
            "-c",
            r#"(cd "$1" && exec 3<f && echo ready && exec sleep 60) & wait"#,
            "host",
        ])
        .arg(&session.tree)
        .current_dir(session.tmp.path());
    let host = ready(command);
    std::fs::write(
        hosts.join("codex_2eacp.3.sock.pid"),
        host.0.id().to_string(),
    )
    .expect("pid file");

    archive(&session.state, &session.id).await;
    assert_kept(&session, "started under the codex.acp agent").await;
}

#[tokio::test]
async fn an_ignored_file_over_the_cap_keeps_the_tree() {
    let session = worktree_session().await;
    let big = session.tree.join("notes/big.bin");
    write(&big, "");
    std::fs::File::options()
        .write(true)
        .open(&big)
        .expect("opens")
        .set_len(CARRIED_FILE_CAP + 1)
        .expect("grows");

    archive(&session.state, &session.id).await;

    assert_kept(&session, "notes/big.bin").await;
}

#[tokio::test]
async fn a_submodule_keeps_the_tree() {
    let session = worktree_session().await;
    let other = session.root.with_file_name("other");
    std::fs::create_dir(&other).expect("dir");
    git(&other, &["init", "-q"]);
    git(&other, &["commit", "-q", "--allow-empty", "-m", "c"]);
    git(
        &session.tree,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "-q",
            &other.to_string_lossy(),
            "sub",
        ],
    );

    archive(&session.state, &session.id).await;

    assert_kept(&session, "a submodule at sub").await;
}

#[tokio::test]
async fn a_repository_in_an_ignored_directory_keeps_the_tree() {
    let session = worktree_session().await;
    let inner = session.tree.join("notes/inner");
    std::fs::create_dir_all(&inner).expect("dir");
    git(&inner, &["init", "-q"]);

    archive(&session.state, &session.id).await;

    assert_kept(&session, "a repository at notes/inner").await;
}

#[tokio::test]
async fn a_repository_in_rebuildable_output_does_not_keep_the_tree() {
    let session = worktree_session().await;
    let checkout = session.tree.join("apple/.build/checkouts/dep");
    std::fs::create_dir_all(&checkout).expect("dir");
    git(&checkout, &["init", "-q"]);
    write(&session.tree.join(".gitignore"), "target\n.build\n");

    archive(&session.state, &session.id).await;

    assert!(!session.tree.exists(), "removed");
    assert_eq!(kept(&session.state, &session.id).await, None);
}

#[tokio::test]
async fn a_nested_worktree_keeps_the_tree() {
    let session = worktree_session().await;
    git(
        &session.tree,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "nested",
            &session.tree.join("nested").to_string_lossy(),
        ],
    );

    archive(&session.state, &session.id).await;

    assert_kept(&session, "a worktree at nested").await;
}

#[tokio::test]
async fn a_failed_snapshot_keeps_the_tree() {
    let session = worktree_session().await;
    let scratch = session.state.sessions_dir.with_file_name("checkpoints");
    std::fs::write(&scratch, "not a directory").expect("blocks the scratch dir");

    archive(&session.state, &session.id).await;

    assert_kept(&session, "the snapshot failed").await;
}

#[tokio::test]
async fn a_tree_a_person_unlocked_is_not_removed() {
    let session = worktree_session().await;
    git(
        &session.root,
        &["worktree", "unlock", &session.tree.to_string_lossy()],
    );

    archive(&session.state, &session.id).await;

    assert!(session.tree.exists(), "the person's tree stays");
    assert_eq!(kept(&session.state, &session.id).await, None);
}

#[tokio::test]
async fn a_ref_only_this_worktree_holds_keeps_the_tree() {
    let session = worktree_session().await;
    git(
        &session.tree,
        &["commit", "-q", "--allow-empty", "-m", "aside"],
    );
    git(
        &session.tree,
        &["update-ref", "refs/worktree/saved", "HEAD"],
    );
    git(&session.tree, &["reset", "-q", "--hard", "HEAD~1"]);

    archive(&session.state, &session.id).await;

    assert_kept(&session, "refs/worktree/saved").await;
}

pub(crate) async fn unarchive(state: &Arc<SharedState>, id: &str) {
    handle_request(
        ClientRequest::Unarchive(UnarchiveSessionRequest::new(id.to_owned())),
        state,
    )
    .await
    .expect("unarchives");
}

pub(crate) async fn prompt(state: &Arc<SharedState>, id: &str) {
    calls::prompt(state, id, "go").await;
    calls::settled(state, id).await;
}

fn lock_reason(root: &Path, tree: &Path) -> Option<String> {
    let listed = format!(
        "worktree {}",
        tree.canonicalize().expect("the tree exists").display()
    );
    git(root, &["worktree", "list", "--porcelain"])
        .split("\n\n")
        .find(|block| block.lines().next() == Some(listed.as_str()))
        .expect("listed")
        .lines()
        .find_map(|line| line.strip_prefix("locked "))
        .map(str::to_owned)
}

#[tokio::test]
async fn a_resumed_session_prompted_gets_its_tree_back_locked_and_archiving_again_removes_it() {
    let session = worktree_session().await;
    archive(&session.state, &session.id).await;
    assert!(!session.tree.exists());

    unarchive(&session.state, &session.id).await;
    assert!(
        !session.tree.exists(),
        "an unarchive binds nothing, so builds no tree"
    );
    prompt(&session.state, &session.id).await;

    assert!(session.tree.exists(), "rebuilt at the bind");
    assert_eq!(
        lock_reason(&session.root, &session.tree),
        Some(format!("uniji-daemon: session {}", session.id)),
        "a tree archiving removed is still the daemon's, not a takeover"
    );
    archive(&session.state, &session.id).await;
    assert!(!session.tree.exists(), "removed again");
}

#[tokio::test]
async fn a_session_sharing_a_removed_tree_rebuilds_it_at_its_next_prompt() {
    let session = worktree_session().await;
    let sharer = start(
        &session.state,
        NewSessionRequest {
            cwd: Some(session.tree.clone()),
            ..NewSessionRequest::default()
        },
    )
    .await;
    archive(&session.state, &session.id).await;
    archive(&session.state, &sharer).await;
    assert!(!session.tree.exists());

    unarchive(&session.state, &sharer).await;
    prompt(&session.state, &sharer).await;

    assert!(session.tree.exists(), "the sharer's cwd is back");
    assert_eq!(
        lock_reason(&session.root, &session.tree),
        Some(format!("uniji-daemon: session {}", session.id)),
        "locked for the session that made it"
    );
}

#[tokio::test]
async fn a_session_sharing_a_tree_rebuilt_without_its_snapshot_is_told() {
    let session = worktree_session().await;
    git(
        &session.tree,
        &["commit", "-q", "--allow-empty", "-m", "session work"],
    );
    let sharer = start(
        &session.state,
        NewSessionRequest {
            cwd: Some(session.tree.clone()),
            ..NewSessionRequest::default()
        },
    )
    .await;
    archive(&session.state, &session.id).await;
    archive(&session.state, &sharer).await;
    assert!(!session.tree.exists());
    let empty_tree = git(&session.root, &["rev-parse", "HEAD^{tree}"]);
    let unrelated_base = git(&session.root, &["commit-tree", &empty_tree, "-m", "base"]);
    let snapshot = git(
        &session.root,
        &[
            "commit-tree",
            &empty_tree,
            "-p",
            &unrelated_base,
            "-m",
            "work",
        ],
    );
    let kept_on = archive_ref(&session.id);
    git(&session.root, &["update-ref", &kept_on, &snapshot]);

    unarchive(&session.state, &sharer).await;
    prompt(&session.state, &sharer).await;

    assert!(session.tree.exists(), "the sharer's cwd is back");
    let transcript = session.state.sessions.lock().await[&sharer]
        .transcript
        .clone();
    let told = transcript.lock().await.iter().any(|entry| {
        matches!(&entry.body, uniji_protocol::entry::EntryBody::Error(error)
            if error.code.as_deref() == Some(uniji_protocol::entry::WORKTREE_UNRESTORED)
                && error.message.contains(&kept_on))
    });
    assert!(
        told,
        "the sharer's turn names where the owner's changes are kept"
    );
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).expect("reads")
}

#[tokio::test]
async fn prompting_a_resumed_archived_session_applies_its_snapshot_and_drops_the_ref() {
    let session = worktree_session().await;
    let tree = &session.tree;
    write(&tree.join("doomed"), "committed");
    git(tree, &["add", "doomed"]);
    git(tree, &["commit", "-qm", "session work"]);
    let head = git(tree, &["rev-parse", "HEAD"]);
    std::fs::remove_file(tree.join("doomed")).expect("deletes");
    write(&tree.join("f"), "changed");
    write(&tree.join("new.txt"), "untracked");
    write(&tree.join(".env"), "TOKEN=edited");
    write(&tree.join("notes/plan.md"), "the plan");
    archive(&session.state, &session.id).await;
    assert!(!tree.exists());

    unarchive(&session.state, &session.id).await;
    prompt(&session.state, &session.id).await;

    assert_eq!(git(tree, &["rev-parse", "HEAD"]), head);
    assert_eq!(read(&tree.join("f")), "changed");
    assert_eq!(read(&tree.join("new.txt")), "untracked");
    assert_eq!(read(&tree.join(".env")), "TOKEN=edited");
    assert_eq!(read(&tree.join("notes/plan.md")), "the plan");
    assert!(!tree.join("doomed").exists(), "a deletion comes back too");
    assert_eq!(
        git(tree, &["status", "--porcelain", "--", "new.txt"]),
        "?? new.txt",
        "an untracked file stays untracked"
    );
    assert!(
        !git_succeeds(
            &session.root,
            &[
                "rev-parse",
                "--verify",
                "--quiet",
                &archive_ref(&session.id)
            ]
        ),
        "an applied snapshot's ref is deleted"
    );
}

#[tokio::test]
async fn a_skip_worktree_edit_survives_archiving() {
    let session = worktree_session().await;
    let tree = &session.tree;
    commit_in_tree(&session, "g");
    commit_in_tree(&session, "h");
    write(&tree.join("f"), "edited f");
    write(&tree.join("g"), "edited g");
    std::fs::remove_file(tree.join("h")).expect("deletes");
    git(tree, &["update-index", "--skip-worktree", "f"]);
    git(tree, &["update-index", "--assume-unchanged", "g", "h"]);
    archive(&session.state, &session.id).await;
    assert!(!tree.exists(), "the tree is removed");
    let snapshot = archive_ref(&session.id);
    for (path, edited) in [("f", "edited f"), ("g", "edited g")] {
        assert_eq!(
            git(&session.root, &["show", &format!("{snapshot}:{path}")]),
            edited
        );
    }

    unarchive(&session.state, &session.id).await;
    prompt(&session.state, &session.id).await;

    assert_eq!(read(&tree.join("f")), "edited f");
    assert_eq!(read(&tree.join("g")), "edited g");
    assert!(!tree.join("h").exists(), "the deletion comes back too");
}

#[tokio::test]
async fn a_sparse_checkouts_absent_files_are_neither_deleted_nor_keep_the_tree() {
    let session = worktree_session().await;
    let tree = &session.tree;
    commit_in_tree(&session, "out/y");
    commit_in_tree(&session, "out/z");
    git(
        tree,
        &["sparse-checkout", "set", "--no-cone", "/*", "!/out/"],
    );
    assert!(!tree.join("out/y").exists(), "the sparse checkout drops it");
    write(&tree.join("out/z"), "edited outside the sparse checkout");

    archive(&session.state, &session.id).await;

    assert!(!tree.exists(), "the tree is removed");
    let show = |path: &str| {
        git(
            &session.root,
            &["show", &format!("{}:{path}", archive_ref(&session.id))],
        )
    };
    assert_eq!(show("out/y"), "out/y", "an absent file stays as committed");
    assert_eq!(show("out/z"), "edited outside the sparse checkout");
}

#[tokio::test]
async fn unarchiving_keeps_the_snapshot_until_the_session_binds_again() {
    let session = worktree_session().await;
    let tree = &session.tree;
    let snapshot = archive_ref(&session.id);
    let snapshot_exists = || {
        git_succeeds(
            &session.root,
            &["rev-parse", "--verify", "--quiet", &snapshot],
        )
    };
    write(&tree.join("new.txt"), "untracked");
    archive(&session.state, &session.id).await;
    assert!(!tree.exists());

    handle_request(
        ClientRequest::Unarchive(UnarchiveSessionRequest::new(session.id.clone())),
        &session.state,
    )
    .await
    .expect("unarchives");
    sweep(&session.state).await;

    assert!(
        !tree.exists(),
        "an unarchive binds nothing, so builds no tree"
    );
    assert!(snapshot_exists(), "the snapshot waits for the next bind");
    assert_eq!(kept(&session.state, &session.id).await, None);

    unarchive(&session.state, &session.id).await;
    prompt(&session.state, &session.id).await;

    assert_eq!(read(&tree.join("new.txt")), "untracked");
    assert!(!snapshot_exists(), "an applied snapshot's ref is deleted");
}

#[tokio::test]
async fn a_session_whose_branch_is_gone_resumes_on_the_snapshots_commit() {
    let session = worktree_session().await;
    let branch = commit_in_tree(&session, "work.txt");
    write(&session.tree.join("new.txt"), "untracked");
    archive(&session.state, &session.id).await;
    git(&session.root, &["branch", "-D", &branch]);

    unarchive(&session.state, &session.id).await;
    prompt(&session.state, &session.id).await;

    let tree = &session.tree;
    assert_eq!(git(tree, &["log", "-1", "--format=%s"]), "work.txt");
    assert_eq!(git(tree, &["branch", "--show-current"]), branch);
    assert_eq!(read(&tree.join("new.txt")), "untracked");
}

#[tokio::test]
async fn a_snapshot_moved_past_by_its_branch_is_merged_onto_it() {
    let session = worktree_session().await;
    let branch = git(&session.tree, &["branch", "--show-current"]);
    write(&session.tree.join("f"), "changed");
    archive(&session.state, &session.id).await;
    git(&session.root, &["switch", "-q", &branch]);
    write(&session.root.join("later.txt"), "later");
    git(&session.root, &["add", "later.txt"]);
    git(&session.root, &["commit", "-qm", "later"]);
    git(&session.root, &["switch", "-q", "main"]);

    unarchive(&session.state, &session.id).await;
    prompt(&session.state, &session.id).await;

    let tree = &session.tree;
    assert_eq!(git(tree, &["log", "-1", "--format=%s"]), "later");
    assert_eq!(read(&tree.join("f")), "changed");
    assert_eq!(read(&tree.join("later.txt")), "later");
}

#[tokio::test]
async fn a_conflicting_snapshot_is_kept_and_holds_off_the_next_removal() {
    let session = worktree_session().await;
    let branch = git(&session.tree, &["branch", "--show-current"]);
    write(&session.tree.join("f"), "archived");
    archive(&session.state, &session.id).await;
    let snapshot = git(&session.root, &["rev-parse", &archive_ref(&session.id)]);
    git(&session.root, &["switch", "-q", &branch]);
    write(&session.root.join("f"), "moved on");
    git(&session.root, &["commit", "-qam", "conflicting"]);
    git(&session.root, &["switch", "-q", "main"]);

    unarchive(&session.state, &session.id).await;
    prompt(&session.state, &session.id).await;

    assert_eq!(
        read(&session.tree.join("f")),
        "moved on",
        "no conflict markers"
    );
    archive(&session.state, &session.id).await;
    assert_kept(&session, "never applied").await;
    assert_eq!(
        git(&session.root, &["rev-parse", &archive_ref(&session.id)]),
        snapshot,
        "the unapplied snapshot is not overwritten"
    );
}

/// Archives the session with its removal held between the snapshot and the remove,
/// runs `meanwhile` on the tree there, then lets the removal go on. The waits are hang
/// guards only: every test's sweep queues on one process-wide lock.
async fn archive_interrupted(session: &Session, meanwhile: impl FnOnce(&Path)) {
    let state = &session.state;
    state.fixtures.removal_held.arm();
    calls::archive(state, &session.id).await;
    until_removal_held(state, &session.id).await;
    meanwhile(&session.tree);
    state.fixtures.removal_held.release();
}

/// Waits for a sweep to stop at the armed `removal_held`, sweeping again when one ran out of time.
pub(crate) async fn until_removal_held(state: &Arc<SharedState>, id: &str) {
    let mut retry: Option<tokio::task::JoinHandle<()>> = None;
    tokio::time::timeout(Duration::from_secs(300), async {
        while !state.fixtures.removal_held.reached() {
            if let Some(kept) = kept(state, id).await {
                assert!(ran_out_of_time(&kept), "kept before the removal: {kept}");
                if retry
                    .as_ref()
                    .is_none_or(tokio::task::JoinHandle::is_finished)
                {
                    let state = Arc::clone(state);
                    retry = Some(tokio::spawn(async move { sweep_once(&state).await }));
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the sweep reaches the removal");
}

async fn wait_until_kept(session: &Session) {
    tokio::time::timeout(std::time::Duration::from_secs(300), async {
        while kept(&session.state, &session.id)
            .await
            .is_none_or(|kept| ran_out_of_time(&kept))
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the sweep records why it kept the tree");
}

#[tokio::test]
async fn a_write_after_the_snapshot_keeps_the_tree_for_the_next_sweep() {
    let session = worktree_session().await;
    archive_interrupted(&session, |tree| {
        write(&tree.join("late.txt"), "written after the snapshot");
    })
    .await;
    wait_until_kept(&session).await;

    assert_kept(&session, "changed after its snapshot").await;
    assert_eq!(
        read(&session.tree.join("late.txt")),
        "written after the snapshot"
    );

    sweep(&session.state).await;
    assert!(!session.tree.exists(), "removed by the next sweep");
    assert_eq!(kept(&session.state, &session.id).await, None);
    assert_eq!(
        git(
            &session.root,
            &["show", &format!("{}:late.txt", archive_ref(&session.id))]
        ),
        "written after the snapshot"
    );
}

#[tokio::test]
async fn a_commit_after_the_snapshot_keeps_the_tree_for_the_next_sweep() {
    let session = worktree_session().await;
    git(&session.tree, &["switch", "-q", "--detach"]);
    archive_interrupted(&session, |tree| {
        git(tree, &["commit", "-q", "--allow-empty", "-m", "late"]);
    })
    .await;
    wait_until_kept(&session).await;

    assert_kept(&session, "changed after its snapshot").await;
    let late = git(&session.tree, &["rev-parse", "HEAD"]);

    sweep(&session.state).await;
    assert!(!session.tree.exists(), "removed by the next sweep");
    assert_eq!(
        git(
            &session.root,
            &["rev-parse", &format!("{}^", archive_ref(&session.id))]
        ),
        late,
        "the snapshot holds the late commit"
    );
}

#[tokio::test]
async fn a_tree_unlocked_after_the_snapshot_is_left_to_the_person() {
    let session = worktree_session().await;
    let root = session.root.clone();
    archive_interrupted(&session, |tree| {
        git(&root, &["worktree", "unlock", &tree.to_string_lossy()]);
    })
    .await;
    sweep(&session.state).await;

    assert!(session.tree.exists(), "the person's tree stays");
    assert_eq!(kept(&session.state, &session.id).await, None);
    assert!(
        !git_succeeds(
            &session.root,
            &["rev-parse", "--verify", &archive_ref(&session.id)]
        ),
        "no snapshot is left for a tree the daemon no longer manages"
    );
}

#[tokio::test]
async fn commits_made_on_a_detached_head_stay_in_the_kept_snapshot() {
    let session = worktree_session().await;
    let tree = &session.tree;
    git(tree, &["switch", "-q", "--detach"]);
    git(
        tree,
        &["commit", "-q", "--allow-empty", "-m", "detached work"],
    );
    let detached = git(tree, &["rev-parse", "HEAD"]);
    archive(&session.state, &session.id).await;

    unarchive(&session.state, &session.id).await;
    prompt(&session.state, &session.id).await;

    let snapshot = archive_ref(&session.id);
    assert_eq!(
        git(&session.root, &["rev-parse", &format!("{snapshot}^")]),
        detached,
        "the snapshot, and the commit it holds, stay"
    );
}

/// Rewrites `name` to a copy of its commit dated `days` ago.
fn backdate(root: &Path, name: &str, days: u64) {
    let tree = git(root, &["rev-parse", &format!("{name}^{{tree}}")]);
    let parent = git(root, &["rev-parse", &format!("{name}^")]);
    let seconds = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("after the epoch")
        .as_secs()
        - days * 24 * 60 * 60;
    let output = fixture_git(root)
        .env("GIT_COMMITTER_DATE", format!("@{seconds} +0000"))
        .args(["commit-tree", &tree, "-p", &parent, "-m", "uniji archive"])
        .output()
        .expect("git runs");
    assert!(output.status.success(), "{output:?}");
    let commit = String::from_utf8(output.stdout).expect("utf-8");
    git(root, &["update-ref", name, commit.trim()]);
}

fn checkpoint_ref(session_id: &str, message_id: &str) -> String {
    let archive = archive_ref(session_id);
    let component = archive.rsplit('/').next().expect("a component");
    format!("refs/uniji/checkpoints/{component}/{message_id}")
}

#[tokio::test]
async fn snapshots_expire_after_30_days_with_their_checkpoints() {
    let old = worktree_session().await;
    let fresh = start(
        &old.state,
        NewSessionRequest {
            cwd: Some(old.root.clone()),
            ..NewSessionRequest::default()
        }
        .with_worktree(NewWorktree {}),
    )
    .await;
    let root = &old.root;
    let head = git(root, &["rev-parse", "HEAD"]);
    for id in [&old.id, &fresh] {
        archive(&old.state, id).await;
        git(root, &["update-ref", &checkpoint_ref(id, "m1"), &head]);
    }
    backdate(root, &archive_ref(&old.id), 31);
    backdate(root, &archive_ref(&fresh), 29);

    expire(&old.state).await;

    let exists = |name: &str| git_succeeds(root, &["rev-parse", "--verify", "--quiet", name]);
    assert!(!exists(&archive_ref(&old.id)), "the old snapshot expires");
    assert!(
        !exists(&checkpoint_ref(&old.id, "m1")),
        "its checkpoints go with it"
    );
    assert!(exists(&archive_ref(&fresh)), "a younger snapshot stays");
    assert!(exists(&checkpoint_ref(&fresh, "m1")));
}

/// Gives the repository a bare `origin` that names `main` as its default branch.
fn add_origin(session: &Session) -> PathBuf {
    let tmp = session.tmp.path();
    git(tmp, &["init", "-q", "--bare", "-b", "main", "origin.git"]);
    let origin = tmp.join("origin.git");
    let root = &session.root;
    git(
        root,
        &["remote", "add", "origin", &origin.to_string_lossy()],
    );
    git(root, &["push", "-q", "origin", "main"]);
    git(root, &["fetch", "-q", "origin"]);
    git(root, &["remote", "set-head", "origin", "main"]);
    origin
}

fn commit_in_tree(session: &Session, file: &str) -> String {
    write(&session.tree.join(file), file);
    git(&session.tree, &["add", file]);
    git(&session.tree, &["commit", "-qm", file]);
    git(&session.tree, &["branch", "--show-current"])
}

fn branch_exists(session: &Session, branch: &str) -> bool {
    git_succeeds(
        &session.root,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("refs/heads/{branch}"),
        ],
    )
}

#[tokio::test]
async fn archiving_deletes_a_branch_merged_into_the_default_branch() {
    let session = worktree_session().await;
    add_origin(&session);
    let branch = commit_in_tree(&session, "work.txt");
    git(&session.tree, &["push", "-q", "origin", "HEAD:main"]);

    archive(&session.state, &session.id).await;

    assert!(!session.tree.exists(), "the tree is removed");
    assert!(
        !branch_exists(&session, &branch),
        "the landed branch is deleted"
    );
}

#[tokio::test]
async fn archiving_deletes_a_branch_whose_commits_landed_as_equivalent_patches() {
    let session = worktree_session().await;
    add_origin(&session);
    let branch = commit_in_tree(&session, "work.txt");
    let root = &session.root;
    git(
        root,
        &["commit", "-q", "--allow-empty", "-m", "someone else's"],
    );
    git(root, &["cherry-pick", &branch]);
    git(root, &["push", "-q", "origin", "main"]);

    archive(&session.state, &session.id).await;

    assert!(
        !branch_exists(&session, &branch),
        "the landed branch is deleted"
    );
}

#[tokio::test]
async fn archiving_keeps_a_branch_whose_merge_commit_has_not_landed() {
    let session = worktree_session().await;
    add_origin(&session);
    let root = &session.root;
    git(root, &["checkout", "-q", "-b", "side"]);
    write(&root.join("side.txt"), "side");
    git(root, &["add", "side.txt"]);
    git(root, &["commit", "-qm", "side"]);
    git(root, &["checkout", "-q", "main"]);
    let branch = commit_in_tree(&session, "work.txt");
    git(
        &session.tree,
        &["merge", "-q", "--no-ff", "-m", "merge side", "side"],
    );
    git(root, &["cherry-pick", &format!("{branch}^1")]);
    git(root, &["cherry-pick", "side"]);
    git(root, &["push", "-q", "origin", "main"]);

    archive(&session.state, &session.id).await;

    assert!(
        branch_exists(&session, &branch),
        "a branch holding an unlanded merge stays"
    );
}

#[tokio::test]
async fn archiving_keeps_a_branch_that_has_not_landed() {
    let session = worktree_session().await;
    add_origin(&session);
    let branch = commit_in_tree(&session, "work.txt");

    archive(&session.state, &session.id).await;

    assert!(!session.tree.exists(), "the tree is removed");
    assert!(
        branch_exists(&session, &branch),
        "the unlanded branch stays"
    );
}

#[tokio::test]
async fn a_failed_fetch_keeps_a_landed_branch() {
    let session = worktree_session().await;
    let origin = add_origin(&session);
    let branch = commit_in_tree(&session, "work.txt");
    git(&session.tree, &["push", "-q", "origin", "HEAD:main"]);
    git(&session.root, &["fetch", "-q", "origin"]);
    std::fs::remove_dir_all(&origin).expect("origin goes away");

    archive(&session.state, &session.id).await;

    assert!(!session.tree.exists(), "the tree is removed");
    assert!(
        branch_exists(&session, &branch),
        "a branch read against a stale ref stays"
    );
}

fn ref_exists(root: &Path, name: &str) -> bool {
    git_succeeds(root, &["rev-parse", "--verify", "--quiet", name])
}

async fn released(state: &Arc<SharedState>, id: &str) -> bool {
    state
        .sessions
        .lock()
        .await
        .get(id)
        .and_then(|entry| entry.worktree.as_ref())
        .expect("a worktree")
        .released
}

#[tokio::test]
async fn a_removal_a_restart_cut_short_is_finished_without_a_second_snapshot() {
    let session = worktree_session().await;
    add_origin(&session);
    let branch = commit_in_tree(&session, "work.txt");
    git(&session.tree, &["push", "-q", "origin", "HEAD:main"]);
    write(&session.tree.join("target/debug/out"), "build output");
    session
        .state
        .fixtures
        .removal_cut_short
        .store(true, std::sync::atomic::Ordering::SeqCst);
    archive(&session.state, &session.id).await;
    let snapshot = git(&session.root, &["rev-parse", &archive_ref(&session.id)]);
    for tracked in ["f", "work.txt", ".gitignore"] {
        std::fs::remove_file(session.tree.join(tracked)).expect("git got this far");
    }

    let (restarted, _) = boot_restored(
        &session.state.sessions_dir,
        vec![(
            "claude".to_string(),
            logging_stub_runner("acp", None, NewSessionLog::new()),
        )],
    )
    .await;
    sweep(&restarted).await;

    assert!(!session.tree.exists(), "the removal is finished");
    assert!(!git(&session.root, &["worktree", "list"]).contains(&*session.tree.to_string_lossy()));
    assert!(
        !branch_exists(&session, &branch),
        "the landed branch is deleted"
    );
    assert_eq!(
        git(&session.root, &["rev-parse", &archive_ref(&session.id)]),
        snapshot,
        "no second snapshot of the half-deleted tree"
    );
    assert!(!ref_exists(&session.root, &removal_ref(&session.id)));
    assert_eq!(kept(&restarted, &session.id).await, None);
}

/// Every file of a tree whose `locked/` directory nobody may write into.
fn work_behind_a_read_only_directory(session: &Session) -> [(&'static str, &'static str); 4] {
    let files = [
        ("locked/committed.txt", "committed"),
        ("locked/untracked.txt", "untracked"),
        ("f", "changed"),
        ("notes/plan.md", "the plan"),
    ];
    write(&session.tree.join(files[0].0), files[0].1);
    git(&session.tree, &["add", "locked"]);
    git(&session.tree, &["commit", "-qm", "locked"]);
    for (path, text) in &files[1..] {
        write(&session.tree.join(path), text);
    }
    set_mode(&session.tree.join("locked"), 0o555);
    files
}

fn set_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("chmod");
}

#[tokio::test]
async fn a_removal_git_stops_part_way_is_finished_and_a_resume_restores_every_file() {
    let session = worktree_session().await;
    let files = work_behind_a_read_only_directory(&session);

    archive(&session.state, &session.id).await;

    assert!(!session.tree.exists(), "the daemon finishes what git left");
    assert_eq!(kept(&session.state, &session.id).await, None);
    assert!(!released(&session.state, &session.id).await);
    unarchive(&session.state, &session.id).await;
    prompt(&session.state, &session.id).await;
    for (path, text) in files {
        assert_eq!(read(&session.tree.join(path)), text, "{path}");
    }
}

/// Clears the immutable flag however the test ends, so the temp dir can go.
#[cfg(target_os = "macos")]
struct Immutable(PathBuf);

#[cfg(target_os = "macos")]
impl Immutable {
    fn set(path: PathBuf) -> Self {
        let status = std::process::Command::new("chflags")
            .args(["uchg"])
            .arg(&path)
            .status()
            .expect("chflags runs");
        assert!(status.success());
        Self(path)
    }
}

#[cfg(target_os = "macos")]
impl Drop for Immutable {
    fn drop(&mut self) {
        let _ = std::process::Command::new("chflags")
            .args(["nouchg"])
            .arg(&self.0)
            .status();
    }
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn a_tree_left_half_deleted_and_unregistered_stays_managed_until_a_resume_rebuilds_it() {
    let session = worktree_session().await;
    let files = work_behind_a_read_only_directory(&session);
    set_mode(&session.tree.join("locked"), 0o755);
    let stuck = Immutable::set(session.tree.join("locked/committed.txt"));

    archive(&session.state, &session.id).await;
    let snapshot = git(&session.root, &["rev-parse", &archive_ref(&session.id)]);
    sweep(&session.state).await;

    assert_kept(&session, "git could not remove it").await;
    assert!(
        !git(&session.root, &["worktree", "list"]).contains(&*session.tree.to_string_lossy()),
        "git unregistered the tree it could not delete"
    );
    assert!(
        !released(&session.state, &session.id).await,
        "not a takeover"
    );
    assert_eq!(
        git(&session.root, &["rev-parse", &archive_ref(&session.id)]),
        snapshot,
        "no second snapshot of the half-deleted tree"
    );
    unarchive(&session.state, &session.id).await;
    let refused = handle_request(
        ClientRequest::Prompt(PromptRequest::text(session.id.clone(), "go".to_owned())),
        &session.state,
    )
    .await;
    assert!(refused.is_err(), "no turn runs in a half-deleted tree");
    assert!(ref_exists(&session.root, &removal_ref(&session.id)));

    drop(stuck);
    prompt(&session.state, &session.id).await;
    for (path, text) in files {
        assert_eq!(read(&session.tree.join(path)), text, "{path}");
    }
    assert!(
        !ref_exists(&session.root, &archive_ref(&session.id)),
        "applied"
    );
    assert!(!ref_exists(&session.root, &removal_ref(&session.id)));
}

#[tokio::test]
async fn a_snapshot_a_resume_could_not_apply_never_expires_while_its_tree_stands() {
    let session = worktree_session().await;
    let branch = git(&session.tree, &["branch", "--show-current"]);
    write(&session.tree.join("f"), "archived");
    archive(&session.state, &session.id).await;
    git(&session.root, &["switch", "-q", &branch]);
    write(&session.root.join("f"), "moved on");
    git(&session.root, &["commit", "-qam", "conflicting"]);
    git(&session.root, &["switch", "-q", "main"]);
    unarchive(&session.state, &session.id).await;
    prompt(&session.state, &session.id).await;
    let snapshot = archive_ref(&session.id);

    backdate(&session.root, &snapshot, 31);
    expire(&session.state).await;
    assert!(ref_exists(&session.root, &snapshot), "kept while resumed");

    archive(&session.state, &session.id).await;
    assert_kept(&session, "never applied").await;
    backdate(&session.root, &snapshot, 31);
    expire(&session.state).await;
    assert!(
        ref_exists(&session.root, &snapshot),
        "kept while its tree stands"
    );
}
