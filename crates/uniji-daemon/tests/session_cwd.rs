//! Where a session runs, driven end to end against an in-process ACP adapter.
//!
//! The claim is not visible in `new_session`'s answer, which is a session id
//! whatever directory it was minted in. It is visible on the far side: the
//! `cwd` the agent's own `session/new` carried. Asserting the persisted value
//! instead would pass for a daemon that recorded the client's choice and still
//! started the session in its own directory — the exact bug this verb exists
//! to remove.
//!
//! The refusals assert a second thing each: that the adapter was never asked
//! for. Validation runs before dispatch, so a bad path costs no agent process.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::restore::restore;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    NewSessionLog, fixture_git, harness, harness_at, logging_stub_runner, stub_runner,
};
use uniji_protocol::{
    RpcError, error_code,
    request::ClientRequest,
    session::{
        ArchiveSessionRequest, CloseSessionRequest, DeleteSessionRequest, ListSessionsRequest,
        ListSessionsResponse, NewSessionRequest, NewWorktree, UnarchiveSessionRequest,
        WorktreeKind,
    },
};

/// A daemon whose adapter records the directory each session was started in.
fn daemon() -> (Arc<SharedState>, NewSessionLog) {
    let news = NewSessionLog::new();
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        logging_stub_runner("acp", None, news.clone()),
    )]);
    (state, news)
}

/// A daemon that counts adapter starts, for the refusals: a path rejected
/// before dispatch must not have brought an agent up.
fn counting_daemon() -> (Arc<SharedState>, Arc<AtomicUsize>) {
    let spawns = Arc::new(AtomicUsize::new(0));
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        stub_runner("acp", None, TraceLog::new(), spawns.clone()),
    )]);
    (state, spawns)
}

async fn new_session_in(
    state: &Arc<SharedState>,
    cwd: Option<PathBuf>,
) -> Result<serde_json::Value, RpcError> {
    handle_request(
        ClientRequest::NewSession(NewSessionRequest {
            cwd,
            ..NewSessionRequest::default()
        }),
        state,
    )
    .await
}

#[tokio::test]
async fn an_explicit_cwd_is_where_the_session_runs() {
    let dir = tempfile::tempdir().expect("temp dir");
    let chosen = dir.path().to_path_buf();
    let (state, news) = daemon();

    new_session_in(&state, Some(chosen.clone()))
        .await
        .expect("the adapter starts");

    assert_eq!(
        news.cwds(),
        [chosen],
        "the agent must be asked for the directory the client named"
    );
}

/// The behaviour every session had before the field existed, and the reason it
/// is optional rather than required: absent already means something.
#[tokio::test]
async fn an_absent_cwd_lands_in_the_daemons_own_directory() {
    let (state, news) = daemon();

    new_session_in(&state, None)
        .await
        .expect("the adapter starts");

    assert_eq!(
        news.cwds(),
        [std::env::current_dir().expect("a working directory")],
        "a client naming no directory must land where the daemon runs"
    );
}

/// ACP requires an absolute `cwd`, and a relative one has no meaning across a
/// socket: it would resolve against the daemon's directory, not the caller's.
#[tokio::test]
async fn a_relative_cwd_is_refused() {
    let (state, spawns) = counting_daemon();

    let error = new_session_in(&state, Some(PathBuf::from("work/here")))
        .await
        .expect_err("a relative path is not a legal cwd");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(error.reason(), Some("cwdUnavailable"));
    assert!(
        error.message.contains("work/here"),
        "the refusal must name the path it refused; got {:?}",
        error.message
    );
    assert_eq!(
        spawns.load(Ordering::SeqCst),
        0,
        "a path refused before dispatch must not start an adapter"
    );
}

fn git(dir: &Path, args: &[&str]) -> String {
    let output = fixture_git(dir).args(args).output().expect("git runs");
    assert!(output.status.success(), "git {args:?}: {output:?}");
    String::from_utf8(output.stdout)
        .expect("utf-8")
        .trim()
        .to_owned()
}

/// A repository whose checked-out `topic` branch is one commit ahead of `main`,
/// so a worktree cut from the default branch and one cut from `HEAD` differ.
fn repository(tmp: &Path) -> PathBuf {
    let root = tmp.join("project");
    std::fs::create_dir(&root).expect("the repo dir");
    git(&root, &["init", "-q", "-b", "main"]);
    std::fs::write(root.join("f"), "x").expect("a file");
    git(&root, &["add", "f"]);
    git(&root, &["commit", "-qm", "first"]);
    git(&root, &["switch", "-qc", "topic"]);
    git(&root, &["commit", "-q", "--allow-empty", "-m", "second"]);
    root
}

async fn new_session_in_a_worktree(
    state: &Arc<SharedState>,
    cwd: PathBuf,
) -> Result<serde_json::Value, RpcError> {
    handle_request(
        ClientRequest::NewSession(
            NewSessionRequest {
                cwd: Some(cwd),
                ..NewSessionRequest::default()
            }
            .with_worktree(NewWorktree {}),
        ),
        state,
    )
    .await
}

#[tokio::test]
async fn a_worktree_session_runs_in_a_new_worktree_cut_from_head() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let root = repository(tmp.path());
    let news = NewSessionLog::new();
    let (state, _events) = harness_at(
        tmp.path().join("data/sessions"),
        vec![(
            "claude".to_string(),
            logging_stub_runner("acp", None, news.clone()),
        )],
    );

    new_session_in_a_worktree(&state, root.clone())
        .await
        .expect("the session is made");

    let [ran_in] = news.cwds().try_into().expect("one session");
    assert_ne!(ran_in, root, "the session must leave the checkout it named");
    assert!(ran_in.starts_with(tmp.path().join("data/worktrees")));
    #[cfg(target_os = "macos")]
    assert!(
        tmp.path()
            .join("data/worktrees/.metadata_never_index")
            .exists()
    );
    let branch = git(&ran_in, &["branch", "--show-current"]);
    assert!(
        branch.starts_with("uniji-"),
        "a daemon-named branch: {branch}"
    );
    assert_eq!(
        git(&ran_in, &["rev-parse", "HEAD"]),
        git(&root, &["rev-parse", "topic"]),
        "cut from the checkout's HEAD"
    );
    let common = git(
        &ran_in,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    );
    assert_eq!(
        PathBuf::from(common).canonicalize().expect("exists"),
        root.join(".git").canonicalize().expect("exists"),
        "a linked worktree of the repository holding cwd"
    );
}

/// The worktree's lock reason, or `None` when it is unlocked.
fn lock_of(main_checkout: &Path, worktree: &Path) -> Option<String> {
    let worktree = worktree.canonicalize().expect("the worktree exists");
    git(main_checkout, &["worktree", "list", "--porcelain"])
        .split("\n\n")
        .find(|block| {
            block
                .lines()
                .next()
                .and_then(|line| line.strip_prefix("worktree "))
                .is_some_and(|path| Path::new(path) == worktree)
        })
        .expect("the worktree is listed")
        .lines()
        .find_map(|line| line.strip_prefix("locked"))
        .map(|reason| reason.trim_start().to_owned())
}

fn is_locked(main_checkout: &Path, worktree: &Path) -> bool {
    lock_of(main_checkout, worktree).is_some()
}

fn id(created: &serde_json::Value) -> String {
    created["sessionId"]
        .as_str()
        .expect("a session id")
        .to_string()
}

#[tokio::test]
async fn a_worktree_is_locked_in_its_sessions_name_while_the_session_exists() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let root = repository(tmp.path());
    let news = NewSessionLog::new();
    let (state, _events) = harness_at(
        tmp.path().join("data/sessions"),
        vec![(
            "claude".to_string(),
            logging_stub_runner("acp", None, news.clone()),
        )],
    );

    let created = new_session_in_a_worktree(&state, root.clone())
        .await
        .expect("the session is made");
    let [ran_in] = news.cwds().try_into().expect("one session");
    let session_id = id(&created);
    assert_eq!(
        lock_of(&root, &ran_in),
        Some(format!("uniji-daemon: session {session_id}")),
        "a sweep must not reap a live session's worktree, and a person can tell whose it is"
    );

    handle_request(
        ClientRequest::Delete(DeleteSessionRequest::new(session_id)),
        &state,
    )
    .await
    .expect("deletes");
    assert!(
        !is_locked(&root, &ran_in),
        "a deleted session's worktree is the sweep's again"
    );
}

#[tokio::test]
async fn closing_a_session_keeps_its_worktree_locked() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let root = repository(tmp.path());
    let news = NewSessionLog::new();
    let (state, _events) = harness_at(
        tmp.path().join("data/sessions"),
        vec![(
            "claude".to_string(),
            logging_stub_runner("acp", None, news.clone()),
        )],
    );
    let created = new_session_in_a_worktree(&state, root.clone())
        .await
        .expect("the session is made");
    let [ran_in] = news.cwds().try_into().expect("one session");
    let session_id = id(&created);

    handle_request(
        ClientRequest::Close(CloseSessionRequest::new(session_id.clone())),
        &state,
    )
    .await
    .expect("closes");
    assert_eq!(
        lock_of(&root, &ran_in),
        Some(format!("uniji-daemon: session {session_id}")),
        "a closed session's worktree stays the daemon's"
    );
}

#[tokio::test]
async fn a_sharer_leaving_a_worktree_keeps_the_owners_lock() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let root = repository(tmp.path());
    let news = NewSessionLog::new();
    let (state, _events) = harness_at(
        tmp.path().join("data/sessions"),
        vec![(
            "claude".to_string(),
            logging_stub_runner("acp", None, news.clone()),
        )],
    );
    let owner = new_session_in_a_worktree(&state, root.clone())
        .await
        .expect("the session is made");
    let [ran_in] = news.cwds().try_into().expect("one session");
    let sharer = new_session_in(&state, Some(ran_in.clone()))
        .await
        .expect("a second session runs there, as a fork does");

    handle_request(
        ClientRequest::Archive(ArchiveSessionRequest::new(id(&sharer))),
        &state,
    )
    .await
    .expect("archives the sharer");
    handle_request(
        ClientRequest::Delete(DeleteSessionRequest::new(id(&sharer))),
        &state,
    )
    .await
    .expect("deletes the sharer");

    assert_eq!(
        lock_of(&root, &ran_in),
        Some(format!("uniji-daemon: session {}", id(&owner))),
        "the lock names the session that made the tree, whoever else ran there"
    );
}

#[tokio::test]
async fn a_worktree_a_person_unlocked_is_never_relocked() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let root = repository(tmp.path());
    let sessions_dir = tmp.path().join("data/sessions");
    std::fs::create_dir_all(&sessions_dir).expect("the sessions dir");
    let news = NewSessionLog::new();
    let (state, _events) = harness_at(
        sessions_dir.clone(),
        vec![(
            "claude".to_string(),
            logging_stub_runner("acp", None, news.clone()),
        )],
    );
    let created = new_session_in_a_worktree(&state, root.clone())
        .await
        .expect("the session is made");
    let [ran_in] = news.cwds().try_into().expect("one session");
    let session_id = id(&created);
    git(
        &root,
        &["worktree", "unlock", ran_in.to_str().expect("utf-8")],
    );
    handle_request(
        ClientRequest::Archive(ArchiveSessionRequest::new(session_id.clone())),
        &state,
    )
    .await
    .expect("archives");
    handle_request(
        ClientRequest::Unarchive(UnarchiveSessionRequest::new(session_id.clone())),
        &state,
    )
    .await
    .expect("unarchives");

    assert!(
        !is_locked(&root, &ran_in),
        "the person's tree is left as they left it"
    );
    let released = |worktree: Option<&uniji_daemon::worktree::ManagedWorktree>| {
        worktree.expect("a managed worktree").released
    };
    assert!(
        released(state.sessions.lock().await[&session_id].worktree.as_ref()),
        "the daemon stops managing the tree"
    );
    let restored = restore(&sessions_dir).await;
    assert!(
        released(restored.sessions[&session_id].worktree.as_ref()),
        "a restart remembers the tree is not the daemon's"
    );

    git(
        &root,
        &[
            "worktree",
            "lock",
            "--reason",
            "mine",
            ran_in.to_str().expect("utf-8"),
        ],
    );
    handle_request(
        ClientRequest::Delete(DeleteSessionRequest::new(session_id)),
        &state,
    )
    .await
    .expect("deletes");
    assert_eq!(
        lock_of(&root, &ran_in).as_deref(),
        Some("mine"),
        "the daemon unlocks only a lock it set"
    );
}

#[tokio::test]
async fn deleting_a_session_keeps_the_lock_while_another_runs_in_its_worktree() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let root = repository(tmp.path());
    let news = NewSessionLog::new();
    let (state, _events) = harness_at(
        tmp.path().join("data/sessions"),
        vec![(
            "claude".to_string(),
            logging_stub_runner("acp", None, news.clone()),
        )],
    );
    let owner = new_session_in_a_worktree(&state, root.clone())
        .await
        .expect("the session is made");
    let [ran_in] = news.cwds().try_into().expect("one session");
    new_session_in(&state, Some(ran_in.clone()))
        .await
        .expect("a second session runs there, as a fork does");

    let session_id = owner["sessionId"]
        .as_str()
        .expect("a session id")
        .to_string();
    handle_request(
        ClientRequest::Delete(DeleteSessionRequest::new(session_id)),
        &state,
    )
    .await
    .expect("deletes");
    assert!(
        is_locked(&root, &ran_in),
        "another open session still runs in the worktree"
    );
}

#[tokio::test]
async fn a_worktree_session_reads_managed_in_its_summary() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let root = repository(tmp.path());
    let (state, _events) = harness_at(
        tmp.path().join("data/sessions"),
        vec![(
            "claude".to_string(),
            logging_stub_runner("acp", None, NewSessionLog::new()),
        )],
    );

    new_session_in_a_worktree(&state, root.clone())
        .await
        .expect("the session is made");
    let listed: ListSessionsResponse = serde_json::from_value(
        handle_request(
            ClientRequest::ListSessions(ListSessionsRequest::default()),
            &state,
        )
        .await
        .expect("lists"),
    )
    .expect("decodes");

    let [session] = listed.sessions.try_into().expect("one session");
    let checkout = session.uniji.checkout.expect("a checkout");
    assert!(checkout.is_git);
    assert_eq!(checkout.worktree, Some(WorktreeKind::Managed));
    assert!(
        checkout
            .branch
            .is_some_and(|branch| branch.starts_with("uniji-"))
    );
    assert_eq!(
        checkout.main_checkout.map(PathBuf::from),
        Some(root.canonicalize().expect("exists")),
        "the checkout a client offers instead of the worktree"
    );
}

#[tokio::test]
async fn a_restored_worktree_session_still_reads_managed() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let root = repository(tmp.path());
    let sessions_dir = tmp.path().join("data/sessions");
    std::fs::create_dir_all(&sessions_dir).expect("the sessions dir");
    let (state, _events) = harness_at(
        sessions_dir.clone(),
        vec![(
            "claude".to_string(),
            logging_stub_runner("acp", None, NewSessionLog::new()),
        )],
    );
    new_session_in_a_worktree(&state, root.clone())
        .await
        .expect("the session is made");
    let made = state
        .sessions
        .lock()
        .await
        .values()
        .find_map(|entry| entry.worktree.clone())
        .expect("a managed worktree");

    let restored = restore(&sessions_dir).await;

    let [entry] = restored
        .sessions
        .into_values()
        .collect::<Vec<_>>()
        .try_into()
        .expect("one session");
    assert_eq!(entry.worktree, Some(made));
}

/// A submodule's common dir sits under the superproject's `.git/modules`, so
/// its parent is no checkout a client could offer.
#[tokio::test]
async fn a_submodule_worktree_names_the_submodule_as_its_main_checkout() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let library = repository(tmp.path());
    let superproject = tmp.path().join("super");
    std::fs::create_dir(&superproject).expect("the superproject dir");
    git(&superproject, &["init", "-q", "-b", "main"]);
    git(
        &superproject,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "-q",
            library.to_str().expect("utf-8"),
            "lib",
        ],
    );
    let submodule = superproject.join("lib");
    let (state, _events) = harness_at(
        tmp.path().join("data/sessions"),
        vec![(
            "claude".to_string(),
            logging_stub_runner("acp", None, NewSessionLog::new()),
        )],
    );

    new_session_in_a_worktree(&state, submodule.clone())
        .await
        .expect("the session is made");

    let main_checkout = state
        .sessions
        .lock()
        .await
        .values()
        .find_map(|entry| entry.worktree.clone())
        .expect("a managed worktree")
        .main_checkout;
    assert_eq!(
        main_checkout.canonicalize().expect("exists"),
        submodule.canonicalize().expect("exists")
    );
}

#[tokio::test]
async fn a_worktree_outside_a_repository_is_refused_before_an_adapter_starts() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (state, spawns) = counting_daemon();

    let error = new_session_in_a_worktree(&state, dir.path().to_path_buf())
        .await
        .expect_err("running it in cwd instead is the collision it asks to avoid");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert!(
        error.message.contains("git repository"),
        "{:?}",
        error.message
    );
    assert_eq!(spawns.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_worktree_of_a_repository_with_no_commit_is_refused_before_an_adapter_starts() {
    let dir = tempfile::tempdir().expect("temp dir");
    git(dir.path(), &["init", "-q"]);
    let (state, spawns) = counting_daemon();

    let error = new_session_in_a_worktree(&state, dir.path().to_path_buf())
        .await
        .expect_err("there is no HEAD to cut from");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(error.reason(), Some("noCommits"));
    assert_eq!(spawns.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_worktree_that_cannot_be_made_is_refused_with_the_reason() {
    let dir = tempfile::tempdir().expect("temp dir");
    let root = repository(dir.path());
    let (state, spawns) = counting_daemon();

    let error = new_session_in_a_worktree(&state, root)
        .await
        .expect_err("the daemon's data directory cannot be made");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(error.reason(), Some("worktreeFailed"));
    let data = error.data.as_ref().expect("members");
    assert!(data["detail"].is_string(), "{data}");
    assert_eq!(spawns.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_missing_cwd_is_refused() {
    let dir = tempfile::tempdir().expect("temp dir");
    let absent = dir.path().join("not-here");
    let (state, spawns) = counting_daemon();

    let error = new_session_in(&state, Some(absent.clone()))
        .await
        .expect_err("a directory that does not exist is not a legal cwd");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert!(
        error.message.contains(&absent.display().to_string()),
        "the refusal must name the path it refused; got {:?}",
        error.message
    );
    assert_eq!(spawns.load(Ordering::SeqCst), 0);
}

/// A file is the near miss a path-picker produces, and the one an existence
/// check alone would wave through.
#[tokio::test]
async fn a_cwd_that_is_not_a_directory_is_refused() {
    let dir = tempfile::tempdir().expect("temp dir");
    let file = dir.path().join("a-file");
    std::fs::write(&file, b"not a directory").expect("writes");
    let (state, spawns) = counting_daemon();

    let error = new_session_in(&state, Some(file.clone()))
        .await
        .expect_err("a file is not a legal cwd");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert!(
        error.message.contains(&file.display().to_string()),
        "the refusal must name the path it refused; got {:?}",
        error.message
    );
    assert_eq!(spawns.load(Ordering::SeqCst), 0);
}
