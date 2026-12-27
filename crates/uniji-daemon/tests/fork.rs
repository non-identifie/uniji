//! The shipped daemon's `session/fork`, served verbatim through an adapter
//! that advertises `session/fork` and reads the AIR cut point.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::lifecycle::Lifecycle;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::session_file::transcript_file_name;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{
    ForkLog, boot_restored, cut_reader_packages, fixture_git, forking_stub_runner, said,
};
use uniji_protocol::daemon::DaemonRequest;
use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
use uniji_protocol::{
    RpcError, error_code,
    file::UploadFileRequest,
    prompt::{ContentBlock, ImageContent, PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        DeleteSessionRequest, ForkHistory, ForkSessionRequest, ForkSessionResponse,
        ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewSessionResponse,
        NewWorktree, OpenSessionRequest, OpenSessionResponse, SessionId, SessionInfo,
        SessionOrigin, fork_history,
    },
};

const SOON: Duration = Duration::from_secs(5);

fn cut_reader(index: usize) -> String {
    cut_reader_packages()[index].clone()
}

fn air_cut(message_id: &str) -> serde_json::Map<String, serde_json::Value> {
    json!({"jetbrains": {"air": {"fork": {"version": 1, "messageId": message_id}}}})
        .as_object()
        .cloned()
        .expect("an object")
}

fn daemon(agent_name: String) -> (Arc<SharedState>, Receiver<SequencedEvent>, ForkLog) {
    let log = ForkLog::new();
    let (state, events) = uniji_daemon::testing::harness(vec![(
        "agent".to_string(),
        forking_stub_runner("acp", agent_name, log.clone()),
    )]);
    (state, events, log)
}

fn persisting_daemon(sessions_dir: &std::path::Path) -> (Arc<SharedState>, ForkLog) {
    let log = ForkLog::new();
    let (state, _events) = uniji_daemon::testing::harness_at(
        sessions_dir.to_path_buf(),
        vec![(
            "agent".to_string(),
            forking_stub_runner("acp", cut_reader(1), log.clone()),
        )],
    );
    (state, log)
}

async fn new_session(state: &Arc<SharedState>) -> SessionId {
    let result = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default().with_adapter("agent".to_string())),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn transcript(state: &Arc<SharedState>, session_id: &str) -> Vec<TranscriptEntry> {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("the session is in the session list");
    serde_json::from_value::<OpenSessionResponse>(result)
        .expect("decodes")
        .transcript
}

async fn listed(state: &Arc<SharedState>) -> Vec<SessionInfo> {
    let result = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        state,
    )
    .await
    .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(result)
        .expect("decodes")
        .sessions
}

async fn summary(state: &Arc<SharedState>, session_id: &str) -> Option<SessionInfo> {
    listed(state)
        .await
        .into_iter()
        .find(|session| session.id == session_id)
}

async fn settled(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        loop {
            let running = state
                .sessions
                .lock()
                .await
                .get(session_id)
                .and_then(|entry| entry.turn.as_ref())
                .is_some_and(TurnControl::is_running);
            if !running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn ends");
}

/// The branch a turn left checked out is recorded after the turn's end.
async fn branch_is_recorded(sessions_dir: &Path, session_id: &str, branch: &str) {
    let file = sessions_dir.join(transcript_file_name(session_id));
    tokio::time::timeout(SOON, async {
        while !std::fs::read_to_string(&file).is_ok_and(|held| held.contains(branch)) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the branch is recorded");
}

async fn prompted(state: &Arc<SharedState>, session_id: &str, texts: &[&str]) -> Vec<String> {
    for text in texts {
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                session_id.to_string(),
                (*text).to_string(),
            )),
            state,
        )
        .await
        .expect("the prompt is accepted");
        settled(state, session_id).await;
    }
    transcript(state, session_id)
        .await
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(m) => Some(m.message_id.to_string()),
            _ => None,
        })
        .collect()
}

async fn prompts(state: &Arc<SharedState>, session_id: &str) -> Vec<String> {
    transcript(state, session_id)
        .await
        .iter()
        .filter_map(|entry| match said(entry) {
            Some(("user_message", text)) => Some(text),
            _ => None,
        })
        .collect()
}

async fn fork(
    state: &Arc<SharedState>,
    session_id: &str,
    message_id: Option<&str>,
    prompt: Option<&str>,
) -> Result<SessionId, RpcError> {
    let mut params = ForkSessionRequest::new(session_id.to_string());
    if let Some(id) = message_id {
        params = params.with_message_id(id);
    }
    if let Some(text) = prompt {
        params = params.with_prompt(vec![ContentBlock::from(text.to_string())]);
    }
    let result = handle_request(ClientRequest::Fork(params), state).await?;
    let forked = serde_json::from_value::<ForkSessionResponse>(result).expect("decodes");
    assert_eq!(fork_history(&forked), Some(ForkHistory::Verbatim));
    Ok(forked.session_id.to_string())
}

async fn acp_session_id(state: &Arc<SharedState>, session_id: &str) -> String {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.acp_session_id.clone())
        .expect("bound")
}

async fn insert(state: &Arc<SharedState>, session_id: &str, at: usize, body: EntryBody) {
    let sessions = state.sessions.lock().await;
    let mut held = sessions
        .get(session_id)
        .expect("listed")
        .transcript
        .lock()
        .await;
    let turn = held[at - 1].turn;
    held.insert(
        at,
        TranscriptEntry {
            id: 1000 + at as u64,
            turn,
            recorded_at: 0,
            updated_at: 0,
            body,
        },
    );
}

fn persisted_entries(state: &SharedState, session_id: &str) -> usize {
    let path = state.sessions_dir.join(transcript_file_name(session_id));
    std::fs::read_to_string(path)
        .expect("the fork has a transcript file")
        .lines()
        .filter(|line| line.contains(r#""kind":"entry""#))
        .count()
}

fn created(hooks: &mut tokio::sync::broadcast::Receiver<Lifecycle>, session_id: &str) -> bool {
    while let Ok(hook) = hooks.try_recv() {
        if matches!(&hook, Lifecycle::SessionStarted(started) if started.envelope.session_id.as_deref() == Some(session_id))
        {
            return true;
        }
    }
    false
}

#[tokio::test]
async fn a_cut_point_reader_is_granted_a_verbatim_fork() {
    let (state, _events, _log) = daemon(cut_reader(0));
    let source = new_session(&state).await;

    let granted = summary(&state, &source)
        .await
        .and_then(|session| session.uniji.capabilities.fork)
        .map(|fork| fork.history);

    assert_eq!(granted, Some(vec![ForkHistory::Verbatim]));
}

#[tokio::test]
async fn a_fork_from_now_copies_the_whole_transcript_through_the_adapter() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, log) = persisting_daemon(dir.path());
    let source = new_session(&state).await;
    prompted(&state, &source, &["one", "two"]).await;
    let mut hooks = state.lifecycle_tx.subscribe();

    let forked = fork(&state, &source, None, None).await.expect("forks");

    assert_eq!(
        log.forks(),
        [(acp_session_id(&state, &source).await, Some(air_cut("am-2")))]
    );
    assert_eq!(acp_session_id(&state, &forked).await, "acp-2");
    assert!(created(&mut hooks, &forked), "session.start for the fork");
    let copied = transcript(&state, &source).await;
    assert_eq!(transcript(&state, &forked).await, copied);
    assert_eq!(persisted_entries(&state, &forked), copied.len());
}

#[tokio::test]
async fn a_fork_before_a_later_prompt_cuts_after_the_agent_message_before_it() {
    let (state, _events, log) = daemon(cut_reader(0));
    let source = new_session(&state).await;
    let ids = prompted(&state, &source, &["one", "two"]).await;

    let forked = fork(&state, &source, Some(&ids[1]), Some("three"))
        .await
        .expect("forks");
    settled(&state, &forked).await;

    let (_, meta) = log.forks().pop().expect("the adapter forked");
    assert_eq!(meta, Some(air_cut("am-1")));
    assert_eq!(prompts(&state, &forked).await, ["one", "three"]);
    assert_eq!(prompts(&state, &source).await, ["one", "two"]);
}

#[tokio::test]
async fn a_fork_before_the_first_prompt_is_an_empty_session_where_the_source_runs() {
    let (state, _events, log) = daemon(cut_reader(0));
    let source = new_session(&state).await;
    let ids = prompted(&state, &source, &["one"]).await;

    let forked = fork(&state, &source, Some(&ids[0]), None)
        .await
        .expect("forks");

    assert!(log.forks().is_empty(), "nothing to cut, so no session/fork");
    assert_eq!(
        transcript(&state, &forked).await,
        Vec::<TranscriptEntry>::new()
    );
    let cwd = |id: SessionId| {
        let state = state.clone();
        async move { summary(&state, &id).await.expect("listed").cwd }
    };
    assert_eq!(cwd(forked).await, cwd(source).await);
}

async fn placed_under(state: &Arc<SharedState>, fork: &str, source: &str) {
    let row = summary(state, fork).await.expect("listed").uniji;
    assert_eq!(row.parent.as_deref(), Some(source));
    assert_eq!(row.origin, Some(Box::new(SessionOrigin::forked(source))));
}

#[tokio::test]
async fn a_fork_starts_under_its_source() {
    let (state, _events, _log) = daemon(cut_reader(0));
    let source = new_session(&state).await;
    let ids = prompted(&state, &source, &["one", "two"]).await;

    for before in [None, Some(&ids[1]), Some(&ids[0])] {
        let forked = fork(&state, &source, before.map(String::as_str), None)
            .await
            .expect("forks");

        placed_under(&state, &forked, &source).await;
    }
    let row = summary(&state, &source).await.expect("listed").uniji;
    assert_eq!((row.parent, row.origin), (None, None), "made from nothing");
}

#[tokio::test]
async fn a_fork_of_a_fork_starts_under_the_fork() {
    let (state, _events, _log) = daemon(cut_reader(0));
    let source = new_session(&state).await;
    prompted(&state, &source, &["one"]).await;
    let first = fork(&state, &source, None, None).await.expect("forks");

    let second = fork(&state, &first, None, None).await.expect("forks");

    placed_under(&state, &second, &first).await;
}

#[tokio::test]
async fn a_fork_keeps_its_place_across_a_restart_and_its_sources_deletion() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, log) = persisting_daemon(dir.path());
    let source = new_session(&state).await;
    prompted(&state, &source, &["one"]).await;
    let forked = fork(&state, &source, None, None).await.expect("forks");
    handle_request(
        ClientRequest::Delete(DeleteSessionRequest::new(source.clone())),
        &state,
    )
    .await
    .expect("deletes");
    placed_under(&state, &forked, &source).await;
    drop(state);

    let (state, _unsettled) = boot_restored(
        dir.path(),
        vec![(
            "agent".to_string(),
            forking_stub_runner("acp", cut_reader(1), log),
        )],
    )
    .await;

    placed_under(&state, &forked, &source).await;
}

async fn refused(state: &Arc<SharedState>, log: &ForkLog, source: &str, before: &str) {
    let count = listed(state).await.len();

    let error = fork(state, source, Some(before), None)
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS, "{}", error.message);
    assert_eq!(listed(state).await.len(), count, "no session was made");
    assert!(log.forks().is_empty(), "nothing reached the adapter");
}

#[tokio::test]
async fn a_fork_from_now_of_an_unfinished_turn_is_refused() {
    let (state, _events, log) = daemon(cut_reader(0));
    let source = new_session(&state).await;
    prompted(&state, &source, &["one"]).await;
    let end = transcript(&state, &source).await.len();
    insert(
        &state,
        &source,
        end,
        EntryBody::UserMessage(v2::UserMessage::new("running")),
    )
    .await;
    let count = listed(&state).await.len();

    let error = fork(&state, &source, None, None)
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS, "{}", error.message);
    assert_eq!(listed(&state).await.len(), count, "no session was made");
    assert_eq!(log.forks(), Vec::new());
}

#[tokio::test]
async fn a_fork_whose_prompt_the_adapter_cannot_take_makes_no_session() {
    let (state, _events, log) = daemon(cut_reader(0));
    let source = new_session(&state).await;
    prompted(&state, &source, &["one"]).await;
    let count = listed(&state).await.len();
    let params = ForkSessionRequest::new(source.clone()).with_prompt(vec![ContentBlock::Image(
        ImageContent::new("UklGRg==", "image/webp"),
    )]);

    let error = handle_request(ClientRequest::Fork(params), &state)
        .await
        .expect_err("the adapter declares no images");

    assert_eq!(error.code, error_code::INVALID_PARAMS, "{}", error.message);
    assert_eq!(listed(&state).await.len(), count, "no session was made");
    assert_eq!(log.forks(), Vec::new());
}

#[tokio::test]
async fn a_forks_prompt_carries_its_sources_upload_and_no_other_sessions() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _log) = persisting_daemon(&dir.path().join("sessions"));
    let source = new_session(&state).await;
    let other = new_session(&state).await;
    prompted(&state, &source, &["one"]).await;
    let upload_to = async |session_id: &str, data: &str| {
        let answer = handle_request(
            ClientRequest::UploadFile(UploadFileRequest {
                session_id: session_id.to_string(),
                name: "a.txt".to_string(),
                mime_type: "text/plain".to_string(),
                data: data.to_string(),
            }),
            &state,
        )
        .await
        .expect("uploaded");
        serde_json::from_value::<ContentBlock>(answer).expect("a content block")
    };
    let own = upload_to(&source, "b3du").await;
    let foreign = upload_to(&other, "b3RoZXI=").await;
    let fork_with = |block| {
        ClientRequest::Fork(ForkSessionRequest::new(source.clone()).with_prompt(vec![block]))
    };
    let count = listed(&state).await.len();

    let error = handle_request(fork_with(foreign), &state)
        .await
        .expect_err("another session's upload");
    assert_eq!(error.reason(), Some("uploadGone"));
    assert_eq!(listed(&state).await.len(), count, "no session was made");

    handle_request(fork_with(own), &state)
        .await
        .expect("the source's upload goes with the fork");
}

#[tokio::test]
async fn a_fork_from_an_unknown_prompt_is_refused() {
    let (state, _events, log) = daemon(cut_reader(0));
    let source = new_session(&state).await;
    prompted(&state, &source, &["one"]).await;

    refused(&state, &log, &source, "no-such-prompt").await;
}

#[tokio::test]
async fn a_fork_before_a_steered_prompt_is_refused() {
    let (state, _events, log) = daemon(cut_reader(0));
    let source = new_session(&state).await;
    prompted(&state, &source, &["one", "two"]).await;
    insert(
        &state,
        &source,
        4,
        EntryBody::UserMessage(v2::UserMessage::new("steered")),
    )
    .await;

    refused(&state, &log, &source, "steered").await;
}

#[tokio::test]
async fn a_fork_after_a_turn_ending_in_tool_calls_is_refused() {
    let (state, _events, log) = daemon(cut_reader(0));
    let source = new_session(&state).await;
    let ids = prompted(&state, &source, &["one", "two"]).await;
    insert(
        &state,
        &source,
        2,
        EntryBody::ToolCallUpdate(v2::ToolCallUpdate::new("call-1")),
    )
    .await;

    refused(&state, &log, &source, &ids[1]).await;
}

#[tokio::test]
async fn a_fork_after_an_agent_message_the_adapter_never_stamped_is_refused() {
    let (state, _events, log) = daemon(cut_reader(0));
    let source = new_session(&state).await;
    let ids = prompted(&state, &source, &["one", "two"]).await;
    insert(
        &state,
        &source,
        2,
        EntryBody::AgentMessage(v2::AgentMessage::new("msg-1002")),
    )
    .await;

    refused(&state, &log, &source, &ids[1]).await;
}

#[tokio::test]
async fn an_adapter_not_read_for_the_cut_point_is_granted_no_fork() {
    let (state, _events, log) = daemon("some-other-acp".to_string());
    let source = new_session(&state).await;
    prompted(&state, &source, &["one"]).await;

    let granted = summary(&state, &source)
        .await
        .and_then(|session| session.uniji.capabilities.fork);
    let error = fork(&state, &source, None, None)
        .await
        .expect_err("refused");

    assert_eq!(granted, None);
    assert!(error.is_fork_unsupported(), "{error:?}");
    assert_eq!(log.forks(), Vec::new());
}

async fn last_entry_id(state: &Arc<SharedState>, session_id: &str) -> u64 {
    transcript(state, session_id)
        .await
        .last()
        .map_or(0, |entry| entry.id)
}

#[tokio::test]
async fn a_fork_tells_the_extensions_where_it_cut() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _events) = uniji_daemon::testing::harness_at(
        dir.path().join("sessions"),
        vec![(
            "agent".to_string(),
            forking_stub_runner("acp", cut_reader(1), ForkLog::new()),
        )],
    );
    let stub = Arc::new(uniji_daemon::extension::stub::StubExtension::default());
    state.extensions.link(vec![stub.clone()]);
    let source = new_session(&state).await;
    prompted(&state, &source, &["one"]).await;
    let kept = last_entry_id(&state, &source).await;
    let prompts = prompted(&state, &source, &["two"]).await;
    let reached = last_entry_id(&state, &source).await;

    let forked = fork(&state, &source, Some(&prompts[1]), None)
        .await
        .expect("forks");

    let cuts: Vec<u64> = stub
        .calls()
        .iter()
        .filter_map(|call| {
            call.strip_prefix(&format!("forked {source} {forked} "))?
                .parse()
                .ok()
        })
        .collect();
    let [cut] = cuts[..] else {
        panic!("one fork call, not {:?}", stub.calls());
    };
    assert!(kept < cut && cut <= reached, "{kept} < {cut} <= {reached}");
}

fn git(dir: &Path, args: &[&str]) -> String {
    let output = fixture_git(dir).args(args).output().expect("git runs");
    assert!(output.status.success(), "git {args:?}: {output:?}");
    String::from_utf8(output.stdout)
        .expect("utf-8")
        .trim()
        .to_owned()
}

fn lock_reason(repo: &Path, tree: &Path) -> Option<String> {
    let tree = std::fs::canonicalize(tree).expect("the tree is there");
    git(repo, &["worktree", "list", "--porcelain"])
        .split("\n\n")
        .find(|block| {
            block
                .lines()
                .next()
                .and_then(|line| line.strip_prefix("worktree "))
                .is_some_and(|path| Path::new(path) == tree)
        })?
        .lines()
        .find_map(|line| line.strip_prefix("locked "))
        .map(str::to_owned)
}

#[tokio::test]
async fn a_fork_resumed_after_its_source_and_tree_are_gone_rebuilds_the_tree() {
    let tmp = tempfile::tempdir().expect("a temp dir");
    let sessions_dir = tmp.path().join("data/sessions");
    std::fs::create_dir_all(&sessions_dir).expect("the sessions dir");
    let repo = tmp.path().join("project");
    std::fs::create_dir(&repo).expect("the repo dir");
    git(&repo, &["init", "-q", "-b", "main"]);
    git(&repo, &["commit", "-q", "--allow-empty", "-m", "first"]);
    let (state, _log) = persisting_daemon(&sessions_dir);
    let created = handle_request(
        ClientRequest::NewSession(
            NewSessionRequest {
                cwd: Some(repo.clone()),
                ..NewSessionRequest::default()
            }
            .with_adapter("agent".to_string())
            .with_worktree(NewWorktree {}),
        ),
        &state,
    )
    .await
    .expect("the session is made");
    let source = serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string();
    let tree = state.sessions.lock().await[&source]
        .worktree
        .clone()
        .expect("a managed worktree");

    let forked = fork(&state, &source, None, None).await.expect("forks");

    {
        let sessions = state.sessions.lock().await;
        let fork = &sessions[&forked];
        assert!(fork.worktree.is_none(), "the fork owns no tree");
        let recorded = fork
            .source_worktree
            .clone()
            .expect("the fork records the tree");
        assert_eq!(recorded.owner, source);
        assert_eq!(recorded.worktree.path, tree.path);
    }
    assert_eq!(
        lock_reason(&repo, &tree.path),
        Some(format!("uniji-daemon: session {source}")),
        "the lock stays the source's"
    );
    git(&tree.path, &["switch", "-qc", "feat/renamed"]);
    prompted(&state, &forked, &["rename"]).await;
    branch_is_recorded(&sessions_dir, &forked, "feat/renamed").await;

    handle_request(
        ClientRequest::Delete(DeleteSessionRequest::new(source.clone())),
        &state,
    )
    .await
    .expect("deletes the source");
    std::fs::remove_dir_all(&tree.path)
        .expect("the tree's directory goes, its locked registration stays");
    drop(state);

    let (state, _unsettled) = boot_restored(
        &sessions_dir,
        vec![(
            "agent".to_string(),
            forking_stub_runner("acp", cut_reader(1), ForkLog::new()),
        )],
    )
    .await;
    assert!(
        !state.sessions.lock().await.contains_key(&source),
        "the source is gone"
    );
    prompted(&state, &forked, &["again"]).await;

    assert!(tree.path.exists(), "the fork's tree is rebuilt");
    assert_eq!(
        git(&tree.path, &["branch", "--show-current"]),
        "feat/renamed",
        "on the branch the tree last had checked out"
    );
    assert_eq!(
        lock_reason(&repo, &tree.path),
        None,
        "no listed session is left to release a lock"
    );
}

#[tokio::test]
async fn a_session_forking_itself_mid_turn_carries_its_finished_turns() {
    let (state, _events, _log) = daemon(cut_reader(0));
    let source = new_session(&state).await;
    prompted(&state, &source, &["one"]).await;
    {
        let sessions = state.sessions.lock().await;
        let mut held = sessions
            .get(&source)
            .expect("listed")
            .transcript
            .lock()
            .await;
        let turn = held.last().expect("a finished turn").turn + 1;
        let id = held.last().expect("an entry").id + 1;
        held.push(TranscriptEntry {
            id,
            turn,
            recorded_at: 0,
            updated_at: 0,
            body: EntryBody::UserMessage(uniji_protocol::entry::v2::UserMessage::new(
                "in-flight".to_string(),
            )),
        });
    }
    let tokens = state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    tokens.bind(&token, source.clone());

    let forked = uniji_daemon::ipc::handle_daemon_request(
        DaemonRequest::ForkSelf(uniji_protocol::daemon::ForkSelfRequest { token, title: None }),
        &state,
    )
    .await
    .expect("a session forks itself during its own turn");

    let fork = serde_json::from_value::<ForkSessionResponse>(forked)
        .expect("decodes")
        .session_id
        .to_string();
    placed_under(&state, &fork, &source).await;
    let copied: Vec<_> = transcript(&state, &fork)
        .await
        .iter()
        .filter_map(|entry| said(entry))
        .collect();
    assert!(copied.iter().any(|(_, text)| text == "one"), "{copied:?}");
    assert!(
        !copied.iter().any(|(_, text)| text.is_empty()),
        "{copied:?}"
    );
}

fn instructed_daemon(
    system_prompts: &uniji_daemon::testing::SystemPromptLog,
) -> (Arc<SharedState>, ForkLog) {
    let log = ForkLog::with_system_prompts(system_prompts.clone());
    let (state, _events) = uniji_daemon::testing::harness(vec![(
        "agent".to_string(),
        forking_stub_runner("acp", cut_reader(0), log.clone()),
    )]);
    (state, log)
}

fn instructions(text: &str) -> serde_json::Value {
    json!({"mode": "append", "content": [{"type": "text", "text": text}]})
}

fn forking_with(source: &str, system_prompt: &serde_json::Value) -> ForkSessionRequest {
    serde_json::from_value(json!({"sessionId": source, "systemPrompt": system_prompt}))
        .expect("decodes")
}

#[tokio::test]
async fn a_fork_carries_its_system_prompt_or_else_its_sources_to_the_agent() {
    let prompts = uniji_daemon::testing::SystemPromptLog::appending();
    let (state, _log) = instructed_daemon(&prompts);
    let held = instructions("be brief");
    let named = instructions("be thorough");
    let params = serde_json::from_value::<NewSessionRequest>(json!({"systemPrompt": held}))
        .expect("decodes")
        .with_adapter("agent".to_string());
    let created = handle_request(ClientRequest::NewSession(params), &state)
        .await
        .expect("created");
    let source = serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string();
    prompted(&state, &source, &["one"]).await;

    handle_request(ClientRequest::Fork(forking_with(&source, &named)), &state)
        .await
        .expect("forks");
    handle_request(
        ClientRequest::Fork(ForkSessionRequest::new(source.clone())),
        &state,
    )
    .await
    .expect("forks");

    assert_eq!(
        prompts.sent(),
        [
            ("session/new", Some(held.clone())),
            ("session/fork", Some(named)),
            ("session/fork", Some(held))
        ]
    );
}

#[tokio::test]
async fn a_fork_whose_system_prompt_the_adapter_cannot_take_makes_no_session() {
    for (offered, mode) in [
        (uniji_daemon::testing::SystemPromptLog::default(), "append"),
        (
            uniji_daemon::testing::SystemPromptLog::appending(),
            "override",
        ),
    ] {
        let (state, log) = instructed_daemon(&offered);
        let source = new_session(&state).await;
        prompted(&state, &source, &["one"]).await;
        let count = listed(&state).await.len();
        let asked = json!({"mode": mode, "content": [{"type": "text", "text": "be brief"}]});

        let error = handle_request(ClientRequest::Fork(forking_with(&source, &asked)), &state)
            .await
            .expect_err("the adapter cannot apply it");

        assert_eq!(error.code, error_code::INVALID_PARAMS, "{}", error.message);
        assert_eq!(error.reason(), Some("systemPromptUnsupported"));
        assert_eq!(listed(&state).await.len(), count, "no session was made");
        assert_eq!(log.forks(), Vec::new());
    }
}

#[tokio::test]
async fn a_fork_with_a_null_system_prompt_is_served_as_if_absent() {
    let offered = uniji_daemon::testing::SystemPromptLog::default();
    let (state, log) = instructed_daemon(&offered);
    let source = new_session(&state).await;
    prompted(&state, &source, &["one"]).await;

    handle_request(
        ClientRequest::Fork(forking_with(&source, &serde_json::Value::Null)),
        &state,
    )
    .await
    .expect("forks");

    assert_eq!(log.forks().len(), 1);
    assert_eq!(offered.sent().last(), Some(&("session/fork", None)));
}

fn first_title(
    events: &mut Receiver<SequencedEvent>,
    hooks: &mut tokio::sync::broadcast::Receiver<Lifecycle>,
    session_id: &str,
) -> (Option<String>, Option<String>) {
    let mut changed = None;
    while let Ok(sequenced) = events.try_recv() {
        if let uniji_protocol::event::Event::SessionChanged(event) = sequenced.event
            && event.session.id == session_id
        {
            changed = Some(event.session.title);
            break;
        }
    }
    let mut hooked = None;
    while let Ok(hook) = hooks.try_recv() {
        if let Lifecycle::SessionStarted(started) = hook
            && let Some(session) = started.session
            && session.id == session_id
        {
            hooked = Some(session.title);
            break;
        }
    }
    (changed, hooked)
}

#[tokio::test]
async fn a_titled_self_fork_is_published_with_its_title() {
    let (state, mut events, _log) = daemon(cut_reader(0));
    let source = new_session(&state).await;
    prompted(&state, &source, &["one"]).await;
    let tokens = state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    tokens.bind(&token, source.clone());
    while events.try_recv().is_ok() {}
    let mut hooks = state.lifecycle_tx.subscribe();

    let forked = uniji_daemon::ipc::handle_daemon_request(
        DaemonRequest::ForkSelf(uniji_protocol::daemon::ForkSelfRequest {
            token,
            title: Some("Try the other parser".to_string()),
        }),
        &state,
    )
    .await
    .expect("forks");

    let fork = serde_json::from_value::<ForkSessionResponse>(forked)
        .expect("decodes")
        .session_id
        .to_string();
    let title = Some("Try the other parser".to_string());
    assert_eq!(
        first_title(&mut events, &mut hooks, &fork),
        (title.clone(), title)
    );
}
