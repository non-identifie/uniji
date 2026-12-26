//! The shipped daemon's `_sh.uniji/session/rewind` in `files` and `both` modes, served
//! from the git checkpoint it takes before each prompt on a session in a
//! managed worktree, driven against a temporary repository.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{ForkLog, cut_reader_packages, fixture_git, forking_stub_runner, said};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::{
    RpcError, error_code,
    event::Event,
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        DeleteSessionRequest, ListSessionsRequest, ListSessionsResponse, NewSessionRequest,
        NewSessionResponse, NewWorktree, OpenSessionRequest, OpenSessionResponse, RewindCapability,
        RewindMode, RewindRequest, SessionId,
    },
};

const SOON: Duration = Duration::from_secs(5);

struct Fixture {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    state: Arc<SharedState>,
    events: Receiver<SequencedEvent>,
    log: ForkLog,
}

fn fixture_with(log: ForkLog) -> Fixture {
    let tmp = tempfile::tempdir().expect("temp dir");
    let root = tmp.path().join("project");
    std::fs::create_dir(&root).expect("the repo dir");
    git(&root, &["init", "-q", "-b", "main"]);
    std::fs::write(root.join("f"), "x").expect("a file");
    std::fs::write(root.join(".gitignore"), "build/\n").expect("an ignore file");
    git(&root, &["add", "f", ".gitignore"]);
    git(&root, &["commit", "-qm", "first"]);
    let (state, events) = uniji_daemon::testing::harness_at(
        tmp.path().join("data/sessions"),
        vec![(
            "agent".to_string(),
            forking_stub_runner("acp", cut_reader_packages()[0].clone(), log.clone()),
        )],
    );
    Fixture {
        _tmp: tmp,
        root,
        state,
        events,
        log,
    }
}

fn fixture() -> Fixture {
    fixture_with(ForkLog::new())
}

fn git(dir: &Path, args: &[&str]) -> String {
    let output = fixture_git(dir).args(args).output().expect("git runs");
    assert!(output.status.success(), "git {args:?}: {output:?}");
    String::from_utf8(output.stdout)
        .expect("utf-8")
        .trim()
        .to_owned()
}

fn checkpoints(dir: &Path) -> Vec<String> {
    git(
        dir,
        &[
            "for-each-ref",
            "--format=%(refname)",
            "refs/uniji/checkpoints/",
        ],
    )
    .lines()
    .map(str::to_owned)
    .collect()
}

fn checkpoint_of(dir: &Path, message_id: &str) -> String {
    checkpoints(dir)
        .into_iter()
        .find(|name| name.ends_with(&format!("/{message_id}")))
        .expect("a checkpoint for the prompt")
}

fn write(dir: &Path, path: &str, text: &str) {
    let path = dir.join(path);
    std::fs::create_dir_all(path.parent().expect("a parent")).expect("the parent dir");
    std::fs::write(path, text).expect("written");
}

fn read(dir: &Path, path: &str) -> Option<String> {
    std::fs::read_to_string(dir.join(path)).ok()
}

async fn new_session(fixture: &Fixture, worktree: bool) -> (SessionId, PathBuf) {
    let result = handle_request(
        ClientRequest::NewSession({
            let params = NewSessionRequest {
                cwd: Some(fixture.root.clone()),
                ..NewSessionRequest::default()
            }
            .with_adapter("agent".to_string());
            if worktree {
                params.with_worktree(NewWorktree {})
            } else {
                params
            }
        }),
        &fixture.state,
    )
    .await
    .expect("the session is made");
    let session_id = serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string();
    let cwd = fixture
        .state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .and_then(|entry| entry.cwd.clone())
        .expect("a cwd");
    (session_id, cwd)
}

async fn granted(state: &Arc<SharedState>, session_id: &str) -> Option<RewindCapability> {
    let result = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        state,
    )
    .await
    .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(result)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|session| session.id == session_id)
        .and_then(|session| session.uniji.capabilities.rewind)
}

async fn settled(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        loop {
            let turn = state
                .sessions
                .lock()
                .await
                .get(session_id)
                .and_then(|entry| entry.turn.clone());
            if !turn.as_ref().is_some_and(TurnControl::is_running) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn ends");
}

async fn prompt(state: &Arc<SharedState>, session_id: &str, text: &str) -> String {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            text.to_string(),
        )),
        state,
    )
    .await
    .expect("the prompt is accepted");
    settled(state, session_id).await;
    prompt_ids(state, session_id)
        .await
        .pop()
        .expect("the prompt is recorded")
}

async fn opened(state: &Arc<SharedState>, session_id: &str) -> OpenSessionResponse {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("the session is in the session list");
    serde_json::from_value(result).expect("decodes")
}

async fn prompt_ids(state: &Arc<SharedState>, session_id: &str) -> Vec<String> {
    opened(state, session_id)
        .await
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(m) => Some(m.message_id.to_string()),
            _ => None,
        })
        .collect()
}

async fn prompts(state: &Arc<SharedState>, session_id: &str) -> Vec<String> {
    opened(state, session_id)
        .await
        .transcript
        .iter()
        .filter_map(|entry| match said(entry) {
            Some(("user_message", text)) => Some(text),
            _ => None,
        })
        .collect()
}

async fn acp_session_id(state: &Arc<SharedState>, session_id: &str) -> Option<String> {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.acp_session_id.clone())
}

async fn rewind(
    state: &Arc<SharedState>,
    session_id: &str,
    message_id: &str,
    mode: RewindMode,
) -> Result<serde_json::Value, RpcError> {
    handle_request(
        ClientRequest::Rewind(RewindRequest {
            session_id: session_id.to_string(),
            message_id: message_id.to_string(),
            mode,
        }),
        state,
    )
    .await
}

fn replaced(events: &mut Receiver<SequencedEvent>, session_id: &str) -> bool {
    while let Ok(event) = events.try_recv() {
        if matches!(&event.event, Event::TranscriptReplaced(params) if params.session_id == session_id)
        {
            return true;
        }
    }
    false
}

#[tokio::test]
async fn a_session_in_a_managed_worktree_is_granted_every_mode() {
    let fixture = fixture();
    let (managed, _) = new_session(&fixture, true).await;
    let (shared, _) = new_session(&fixture, false).await;

    assert_eq!(
        granted(&fixture.state, &managed).await,
        Some(RewindCapability {
            modes: vec![
                RewindMode::Conversation,
                RewindMode::Files,
                RewindMode::Both
            ],
            during_turn: uniji_protocol::session::RewindDuringTurn::Stop,
        })
    );
    assert_eq!(
        granted(&fixture.state, &shared).await,
        Some(RewindCapability {
            modes: vec![RewindMode::Conversation],
            during_turn: uniji_protocol::session::RewindDuringTurn::Stop,
        })
    );
}

#[tokio::test]
async fn each_prompt_leaves_a_checkpoint_without_touching_the_index_or_head() {
    let fixture = fixture();
    let (session, tree) = new_session(&fixture, true).await;
    let head = git(&tree, &["rev-parse", "HEAD"]);
    write(&tree, "a", "one");

    let first = prompt(&fixture.state, &session, "one").await;
    let second = prompt(&fixture.state, &session, "two").await;

    let checkpoint = checkpoint_of(&tree, &first);
    assert_eq!(git(&tree, &["show", &format!("{checkpoint}:a")]), "one");
    checkpoint_of(&tree, &second);
    assert_eq!(git(&tree, &["rev-parse", "HEAD"]), head);
    assert_eq!(git(&tree, &["diff", "--cached", "--name-only"]), "");
    assert_eq!(git(&tree, &["status", "--porcelain"]), "?? a");
}

#[tokio::test]
async fn a_session_in_a_shared_checkout_takes_no_checkpoint() {
    let fixture = fixture();
    let (session, _) = new_session(&fixture, false).await;

    prompt(&fixture.state, &session, "one").await;

    assert_eq!(checkpoints(&fixture.root), Vec::<String>::new());
}

#[tokio::test]
async fn a_files_rewind_restores_the_tree_from_before_its_prompt() {
    let mut fixture = fixture();
    let (session, tree) = new_session(&fixture, true).await;
    write(&tree, "a", "one");
    let first = prompt(&fixture.state, &session, "one").await;
    write(&tree, "a", "two");
    write(&tree, "dir/added", "new");
    write(&tree, "f", "edited");
    git(&tree, &["commit", "-qam", "the agent's commit"]);
    write(&tree, "build/out", "ignored");
    let head = git(&tree, &["rev-parse", "HEAD"]);
    let source = acp_session_id(&fixture.state, &session).await;
    replaced(&mut fixture.events, &session);

    rewind(&fixture.state, &session, &first, RewindMode::Files)
        .await
        .expect("rewinds");

    assert_eq!(read(&tree, "a").as_deref(), Some("one"));
    assert_eq!(read(&tree, "f").as_deref(), Some("x"));
    assert_eq!(read(&tree, "dir/added"), None);
    assert!(!tree.join("dir").exists(), "an emptied directory goes too");
    assert_eq!(read(&tree, "build/out").as_deref(), Some("ignored"));
    assert_eq!(git(&tree, &["rev-parse", "HEAD"]), head);
    assert!(!replaced(&mut fixture.events, &session));
    assert_eq!(prompts(&fixture.state, &session).await, ["one"]);
    assert_eq!(acp_session_id(&fixture.state, &session).await, source);
    assert_eq!(fixture.log.forks().len(), 0);
}

#[tokio::test]
async fn a_files_rewind_to_a_prompt_with_no_checkpoint_is_refused() {
    let fixture = fixture();
    let (session, tree) = new_session(&fixture, true).await;
    let first = prompt(&fixture.state, &session, "one").await;
    git(&tree, &["update-ref", "-d", &checkpoint_of(&tree, &first)]);
    write(&tree, "a", "after");

    let error = rewind(&fixture.state, &session, &first, RewindMode::Files)
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(read(&tree, "a").as_deref(), Some("after"));
}

#[tokio::test]
async fn a_both_rewind_forks_and_restores_the_files() {
    let mut fixture = fixture();
    let (session, tree) = new_session(&fixture, true).await;
    prompt(&fixture.state, &session, "one").await;
    write(&tree, "a", "before two");
    let second = prompt(&fixture.state, &session, "two").await;
    write(&tree, "a", "after two");
    write(&tree, "b", "after two");

    rewind(&fixture.state, &session, &second, RewindMode::Both)
        .await
        .expect("rewinds");

    assert!(replaced(&mut fixture.events, &session));
    assert_eq!(fixture.log.forks().len(), 1);
    assert_eq!(prompts(&fixture.state, &session).await, ["one"]);
    assert_eq!(read(&tree, "a").as_deref(), Some("before two"));
    assert_eq!(read(&tree, "b"), None);
}

#[tokio::test]
async fn a_both_rewind_whose_record_does_not_land_puts_the_files_back() {
    use std::os::unix::fs::PermissionsExt as _;

    let mut fixture = fixture();
    let sessions_dir = fixture.state.sessions_dir.clone();
    std::fs::create_dir_all(&sessions_dir).expect("the sessions dir");
    let (session, tree) = new_session(&fixture, true).await;
    prompt(&fixture.state, &session, "one").await;
    write(&tree, "a", "before two");
    let second = prompt(&fixture.state, &session, "two").await;
    write(&tree, "a", "after two");
    let file = sessions_dir.join(uniji_daemon::session_file::transcript_file_name(&session));
    let mode = std::fs::metadata(&file).expect("persisted").permissions();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o400)).expect("chmod");

    let refused = rewind(&fixture.state, &session, &second, RewindMode::Both).await;

    std::fs::set_permissions(&file, mode).expect("chmod back");
    refused.expect_err("an unrecorded rewind is refused");
    assert!(!replaced(&mut fixture.events, &session));
    assert_eq!(prompts(&fixture.state, &session).await, ["one", "two"]);
    assert_eq!(read(&tree, "a").as_deref(), Some("after two"));
}

#[tokio::test]
async fn a_both_rewind_with_no_checkpoint_is_refused_before_forking() {
    let fixture = fixture();
    let (session, tree) = new_session(&fixture, true).await;
    prompt(&fixture.state, &session, "one").await;
    let second = prompt(&fixture.state, &session, "two").await;
    git(&tree, &["update-ref", "-d", &checkpoint_of(&tree, &second)]);

    let error = rewind(&fixture.state, &session, &second, RewindMode::Both)
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(fixture.log.forks().len(), 0);
    assert_eq!(prompts(&fixture.state, &session).await, ["one", "two"]);
}

#[tokio::test]
async fn a_both_rewind_the_agent_refuses_leaves_the_files_alone() {
    let fixture = fixture_with(ForkLog::refusing());
    let (session, tree) = new_session(&fixture, true).await;
    prompt(&fixture.state, &session, "one").await;
    let second = prompt(&fixture.state, &session, "two").await;
    write(&tree, "a", "after two");

    rewind(&fixture.state, &session, &second, RewindMode::Both)
        .await
        .expect_err("refused");

    assert_eq!(read(&tree, "a").as_deref(), Some("after two"));
    assert_eq!(prompts(&fixture.state, &session).await, ["one", "two"]);
}

#[tokio::test]
async fn a_both_rewind_whose_files_fail_closes_the_fork_and_puts_the_tree_back() {
    let mut fixture = fixture();
    let (session, tree) = new_session(&fixture, true).await;
    prompt(&fixture.state, &session, "one").await;
    write(&tree, "a", "only in the checkpoint");
    let second = prompt(&fixture.state, &session, "two").await;
    write(&tree, "a", "after two");
    write(&tree, "b", "after two");
    lose_blob(&fixture, &tree, &second, "a");
    let source = acp_session_id(&fixture.state, &session).await;
    replaced(&mut fixture.events, &session);

    rewind(&fixture.state, &session, &second, RewindMode::Both)
        .await
        .expect_err("refused");

    assert_eq!(fixture.log.forks().len(), 1, "the fork was opened");
    assert_eq!(fixture.log.closed(), ["acp-2"], "and closed again");
    assert_eq!(read(&tree, "a").as_deref(), Some("after two"));
    assert_eq!(read(&tree, "b").as_deref(), Some("after two"));
    assert!(!replaced(&mut fixture.events, &session));
    assert_eq!(acp_session_id(&fixture.state, &session).await, source);
    assert_eq!(prompts(&fixture.state, &session).await, ["one", "two"]);
}

#[tokio::test]
async fn deleting_the_session_deletes_its_checkpoints() {
    let fixture = fixture();
    let (session, tree) = new_session(&fixture, true).await;
    let (other, _) = new_session(&fixture, true).await;
    prompt(&fixture.state, &session, "one").await;
    prompt(&fixture.state, &other, "one").await;
    assert_eq!(checkpoints(&tree).len(), 2);

    handle_request(
        ClientRequest::Delete(DeleteSessionRequest::new(session.clone())),
        &fixture.state,
    )
    .await
    .expect("deleted");

    let left = checkpoints(&fixture.root);
    assert_eq!(left.len(), 1);
    assert_eq!(left, checkpoints(&tree), "refs are the repository's");
}

fn lose_blob(fixture: &Fixture, tree: &Path, message_id: &str, path: &str) {
    let blob = git(
        tree,
        &[
            "rev-parse",
            &format!("{}:{path}", checkpoint_of(tree, message_id)),
        ],
    );
    std::fs::remove_file(
        fixture
            .root
            .join(".git/objects")
            .join(&blob[..2])
            .join(&blob[2..]),
    )
    .expect("the checkpoint's blob is loose");
}

#[tokio::test]
async fn a_files_rewind_that_fails_puts_the_tree_back() {
    let fixture = fixture();
    let (session, tree) = new_session(&fixture, true).await;
    write(&tree, "a", "only in the checkpoint");
    let first = prompt(&fixture.state, &session, "one").await;
    write(&tree, "a", "after one");
    write(&tree, "b", "after one");
    lose_blob(&fixture, &tree, &first, "a");

    rewind(&fixture.state, &session, &first, RewindMode::Files)
        .await
        .expect_err("refused");

    assert_eq!(read(&tree, "a").as_deref(), Some("after one"));
    assert_eq!(read(&tree, "b").as_deref(), Some("after one"));
}

#[tokio::test]
async fn a_files_rewind_to_a_prompt_a_conversation_rewind_dropped_is_refused() {
    let fixture = fixture();
    let (session, tree) = new_session(&fixture, true).await;
    prompt(&fixture.state, &session, "one").await;
    write(&tree, "a", "before two");
    let second = prompt(&fixture.state, &session, "two").await;
    rewind(&fixture.state, &session, &second, RewindMode::Conversation)
        .await
        .expect("rewinds");
    write(&tree, "a", "after the rewind");

    let error = rewind(&fixture.state, &session, &second, RewindMode::Files)
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(read(&tree, "a").as_deref(), Some("after the rewind"));
}

#[tokio::test]
async fn a_rewind_of_both_forks_even_at_an_agent_cursor() {
    let log = ForkLog::with_cursors();
    let fixture = fixture_with(log.clone());
    let (session, dir) = new_session(&fixture, true).await;
    prompt(&fixture.state, &session, "one").await;
    let second = prompt(&fixture.state, &session, "two").await;
    write(&dir, "late.txt", "late");

    let cursors = opened(&fixture.state, &session).await.cursors;
    assert_eq!(
        cursors[1],
        uniji_protocol::session::prompt_cursor(
            &second,
            true,
            &[
                RewindMode::Conversation,
                RewindMode::Files,
                RewindMode::Both
            ]
        ),
        "a prompt with a checkpoint takes its files back too"
    );

    rewind(&fixture.state, &session, &second, RewindMode::Both)
        .await
        .expect("rewinds");

    assert_eq!(log.forked_at(), []);
    assert_eq!(log.forks().len(), 1);
    assert_eq!(read(&dir, "late.txt"), None);
}
