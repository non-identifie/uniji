//! The shipped daemon's `_sh.uniji/session/rewind` in `conversation` mode: a fork before
//! the target prompt, rebound under the same Uniji session.

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::permission::{AskScope, RequestedPermission};
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::session_file::transcript_file_name;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{ForkLog, cut_reader_packages, forking_stub_runner, said};
use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
use uniji_protocol::{
    RpcError, error_code,
    event::Event,
    prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewSessionResponse,
        OpenSessionRequest, OpenSessionResponse, RewindCapability, RewindMode, RewindRequest,
        SessionId,
    },
};

const SOON: Duration = Duration::from_secs(5);

fn cut_reader() -> String {
    cut_reader_packages()[0].clone()
}

fn air_cut(message_id: &str) -> serde_json::Map<String, serde_json::Value> {
    json!({"jetbrains": {"air": {"fork": {"version": 1, "messageId": message_id}}}})
        .as_object()
        .cloned()
        .expect("an object")
}

fn daemon(agent_name: String) -> (Arc<SharedState>, Receiver<SequencedEvent>, ForkLog) {
    daemon_with(agent_name, ForkLog::new())
}

fn daemon_with(
    agent_name: String,
    log: ForkLog,
) -> (Arc<SharedState>, Receiver<SequencedEvent>, ForkLog) {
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
            forking_stub_runner("acp", cut_reader(), log.clone()),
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

fn running(state: &SharedState, session_id: &str) -> bool {
    state
        .sessions
        .try_lock()
        .ok()
        .and_then(|sessions| {
            sessions
                .get(session_id)
                .and_then(|entry| entry.turn.clone())
        })
        .is_some_and(|turn| turn.is_running())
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

async fn send(state: &Arc<SharedState>, session_id: &str, text: &str) {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            text.to_string(),
        )),
        state,
    )
    .await
    .expect("the prompt is accepted");
}

async fn prompted(state: &Arc<SharedState>, session_id: &str, texts: &[&str]) -> Vec<String> {
    for text in texts {
        send(state, session_id, text).await;
        settled(state, session_id).await;
    }
    prompt_ids(state, session_id).await
}

async fn prompt_ids(state: &Arc<SharedState>, session_id: &str) -> Vec<String> {
    transcript(state, session_id)
        .await
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(m) => Some(m.message_id.to_string()),
            _ => None,
        })
        .collect()
}

fn prompts_in(entries: &[TranscriptEntry]) -> Vec<String> {
    entries
        .iter()
        .filter_map(|entry| match said(entry) {
            Some(("user_message", text)) => Some(text),
            _ => None,
        })
        .collect()
}

async fn prompts(state: &Arc<SharedState>, session_id: &str) -> Vec<String> {
    prompts_in(&transcript(state, session_id).await)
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

async fn acp_session_id(state: &Arc<SharedState>, session_id: &str) -> Option<String> {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.acp_session_id.clone())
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
async fn a_verbatim_forker_is_granted_a_conversation_rewind() {
    let (state, _events, _log) = daemon(cut_reader());
    let session = new_session(&state).await;

    assert_eq!(
        granted(&state, &session).await,
        Some(RewindCapability {
            modes: vec![RewindMode::Conversation],
            during_turn: uniji_protocol::session::RewindDuringTurn::Stop,
        })
    );
}

#[tokio::test]
async fn an_adapter_granted_no_fork_is_granted_no_rewind() {
    let (state, _events, log) = daemon("some-other-acp".to_string());
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one", "two"]).await;

    let error = rewind(&state, &session, &ids[1], RewindMode::Conversation)
        .await
        .expect_err("refused");

    assert_eq!(granted(&state, &session).await, None);
    assert!(error.is_rewind_unsupported(), "{error:?}");
    assert_eq!(log.forks(), Vec::new());
}

#[tokio::test]
async fn a_rewind_touching_files_is_refused_with_nothing_sent() {
    let (state, _events, log) = daemon(cut_reader());
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one", "two"]).await;

    for mode in [RewindMode::Files, RewindMode::Both] {
        let error = rewind(&state, &session, &ids[1], mode)
            .await
            .expect_err("refused");
        assert!(error.is_rewind_unsupported(), "{error:?}");
    }

    assert_eq!(log.forks(), Vec::new());
    assert_eq!(prompts(&state, &session).await, ["one", "two"]);
}

#[tokio::test]
async fn a_rewind_forks_before_its_prompt_and_rebinds_the_session_to_the_fork() {
    let (state, mut events, log) = daemon(cut_reader());
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one", "two"]).await;
    let source = acp_session_id(&state, &session).await.expect("bound");

    rewind(&state, &session, &ids[1], RewindMode::Conversation)
        .await
        .expect("rewinds");

    assert!(replaced(&mut events, &session), "pushed before the reply");
    assert_eq!(log.forks(), [(source.clone(), Some(air_cut("am-1")))]);
    assert_eq!(
        acp_session_id(&state, &session).await.as_deref(),
        Some("acp-2")
    );
    assert_eq!(prompts(&state, &session).await, ["one"]);
    tokio::time::timeout(SOON, async {
        while log.closed().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the old agent session is closed");
    assert_eq!(log.closed(), [source]);

    prompted(&state, &session, &["three"]).await;
    assert_eq!(prompts(&state, &session).await, ["one", "three"]);
}

#[tokio::test]
async fn a_rewind_to_the_first_prompt_starts_a_fresh_agent_session() {
    let (state, mut events, log) = daemon(cut_reader());
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one"]).await;

    rewind(&state, &session, &ids[0], RewindMode::Conversation)
        .await
        .expect("rewinds");

    assert!(replaced(&mut events, &session));
    assert!(log.forks().is_empty(), "nothing to cut, so no session/fork");
    assert_eq!(log.created(), 2);
    assert_eq!(transcript(&state, &session).await, Vec::new());
    assert_eq!(
        acp_session_id(&state, &session).await.as_deref(),
        Some("acp-2")
    );
}

#[tokio::test]
async fn a_rewind_stops_a_running_turn_before_forking() {
    let (state, _events, log) = daemon(cut_reader());
    let session = new_session(&state).await;
    prompted(&state, &session, &["one"]).await;
    send(&state, &session, "hold").await;
    let held = prompt_ids(&state, &session).await[1].clone();
    assert!(running(&state, &session));

    rewind(&state, &session, &held, RewindMode::Conversation)
        .await
        .expect("rewinds");

    assert_eq!(log.forks().len(), 1);
    assert_eq!(log.forks()[0].1, Some(air_cut("am-1")));
    assert!(!running(&state, &session));
    assert_eq!(prompts(&state, &session).await, ["one"]);
}

#[tokio::test]
async fn a_prompt_sent_during_a_rewind_lands_on_the_fork() {
    let (state, _events, log) = daemon(cut_reader());
    let session = new_session(&state).await;
    prompted(&state, &session, &["one"]).await;
    send(&state, &session, "hold until released").await;
    let held = prompt_ids(&state, &session).await[1].clone();
    let admission = {
        let sessions = state.sessions.lock().await;
        sessions.get(&session).expect("listed").admission.clone()
    };

    let rewinding = {
        let state = state.clone();
        let session = session.clone();
        tokio::spawn(async move { rewind(&state, &session, &held, RewindMode::Conversation).await })
    };
    tokio::time::timeout(SOON, async {
        while admission.try_read().is_ok() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the rewind holds the admission while the turn will not end");
    let late = {
        let state = state.clone();
        let session = session.clone();
        tokio::spawn(async move { send(&state, &session, "late").await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    log.release_held();
    rewinding.await.expect("joins").expect("rewinds");
    late.await.expect("joins");
    settled(&state, &session).await;

    assert_eq!(prompts(&state, &session).await, ["one", "late"]);
    assert_eq!(
        acp_session_id(&state, &session).await.as_deref(),
        Some("acp-2")
    );
}

#[tokio::test]
async fn a_fork_the_adapter_refuses_leaves_the_session_as_it_was() {
    let (state, mut events, log) = daemon_with(cut_reader(), ForkLog::refusing());
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one", "two"]).await;
    let entries = transcript(&state, &session).await;
    while events.try_recv().is_ok() {}

    let error = rewind(&state, &session, &ids[1], RewindMode::Conversation)
        .await
        .expect_err("the adapter refused the fork");

    assert_eq!(
        error.code,
        error_code::AGENT_UNAVAILABLE,
        "{}",
        error.message
    );
    assert!(!replaced(&mut events, &session), "nothing was published");
    assert_eq!(transcript(&state, &session).await, entries);
    assert_eq!(
        acp_session_id(&state, &session).await.as_deref(),
        Some("acp-1")
    );
    prompted(&state, &session, &["three"]).await;
    assert_eq!(prompts(&state, &session).await, ["one", "two", "three"]);
    assert_eq!(log.created(), 1, "the session stayed bound");
}

async fn refused(
    state: &Arc<SharedState>,
    log: &ForkLog,
    session: &str,
    before: &str,
    events: &mut Receiver<SequencedEvent>,
) {
    let entries = transcript(state, session).await;
    let bound = acp_session_id(state, session).await;
    while events.try_recv().is_ok() {}

    let error = rewind(state, session, before, RewindMode::Conversation)
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS, "{}", error.message);
    assert!(log.forks().is_empty(), "nothing reached the adapter");
    assert_eq!(log.closed(), Vec::<String>::new());
    assert!(!replaced(events, session), "nothing was published");
    assert_eq!(transcript(state, session).await, entries);
    assert_eq!(acp_session_id(state, session).await, bound);
}

#[tokio::test]
async fn a_rewind_to_an_unknown_prompt_is_refused() {
    let (state, mut events, log) = daemon(cut_reader());
    let session = new_session(&state).await;
    prompted(&state, &session, &["one"]).await;

    refused(&state, &log, &session, "no-such-prompt", &mut events).await;
    prompted(&state, &session, &["two"]).await;
    assert_eq!(prompts(&state, &session).await, ["one", "two"]);
}

#[tokio::test]
async fn a_rewind_before_a_steered_prompt_is_refused() {
    let (state, mut events, log) = daemon(cut_reader());
    let session = new_session(&state).await;
    prompted(&state, &session, &["one", "two"]).await;
    insert(
        &state,
        &session,
        4,
        EntryBody::UserMessage(v2::UserMessage::new("steered")),
    )
    .await;

    refused(&state, &log, &session, "steered", &mut events).await;
}

#[tokio::test]
async fn a_rewind_after_a_turn_ending_in_tool_calls_is_refused() {
    let (state, mut events, log) = daemon(cut_reader());
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one", "two"]).await;
    insert(
        &state,
        &session,
        2,
        EntryBody::ToolCallUpdate(v2::ToolCallUpdate::new("call-1")),
    )
    .await;

    refused(&state, &log, &session, &ids[1], &mut events).await;
}

#[tokio::test]
async fn a_rewind_after_an_agent_message_the_adapter_never_stamped_is_refused() {
    let (state, mut events, log) = daemon(cut_reader());
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one", "two"]).await;
    insert(
        &state,
        &session,
        2,
        EntryBody::AgentMessage(v2::AgentMessage::new("msg-1002")),
    )
    .await;

    refused(&state, &log, &session, &ids[1], &mut events).await;
}

#[tokio::test]
async fn a_refused_rewind_leaves_a_running_turn_running() {
    let (state, mut events, log) = daemon(cut_reader());
    let session = new_session(&state).await;
    prompted(&state, &session, &["one"]).await;
    send(&state, &session, "hold").await;

    refused(&state, &log, &session, "no-such-prompt", &mut events).await;

    assert!(running(&state, &session), "nothing was stopped");
}

#[tokio::test]
async fn a_restart_replays_the_rewind() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _log) = persisting_daemon(dir.path());
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one", "two"]).await;
    rewind(&state, &session, &ids[1], RewindMode::Conversation)
        .await
        .expect("rewinds");
    let rewound = acp_session_id(&state, &session).await;

    let restored = uniji_daemon::restore::restore(dir.path()).await;
    let entry = restored.sessions.get(&session).expect("restores");

    assert_eq!(prompts_in(&entry.transcript.lock().await), ["one"]);
    assert_eq!(entry.acp_session_id, rewound);
}

#[tokio::test]
async fn a_torn_rewind_record_leaves_neither_half() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _log) = persisting_daemon(dir.path());
    let session = new_session(&state).await;
    prompted(&state, &session, &["one", "two"]).await;
    let source = acp_session_id(&state, &session).await;
    let path = dir.path().join(transcript_file_name(&session));
    let mut contents = std::fs::read_to_string(&path).expect("persisted");
    contents.push_str(r#"{"kind":"rewound","acpSessionId":"acp-9","from":3"#);
    std::fs::write(&path, contents).expect("tears the file");

    let restored = uniji_daemon::restore::restore(dir.path()).await;
    let entry = restored.sessions.get(&session).expect("restores");

    assert_eq!(prompts_in(&entry.transcript.lock().await), ["one", "two"]);
    assert_eq!(entry.acp_session_id, source);
}

#[tokio::test]
async fn a_rewind_whose_record_does_not_land_is_refused_and_cuts_nothing() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, mut events) = uniji_daemon::testing::harness_at(
        dir.path().to_path_buf(),
        vec![(
            "agent".to_string(),
            forking_stub_runner("acp", cut_reader(), ForkLog::new()),
        )],
    );
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one", "two"]).await;
    let source = acp_session_id(&state, &session).await;
    let path = dir.path().join(transcript_file_name(&session));
    let mode = std::fs::metadata(&path).expect("persisted").permissions();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).expect("chmod");

    let refused = rewind(&state, &session, &ids[1], RewindMode::Conversation).await;

    std::fs::set_permissions(&path, mode).expect("chmod back");
    refused.expect_err("an unrecorded rewind would undo itself on the next start");
    assert!(!replaced(&mut events, &session));
    assert_eq!(prompts(&state, &session).await, ["one", "two"]);
    assert_eq!(acp_session_id(&state, &session).await, source);
}

#[tokio::test]
async fn a_rewind_drops_the_prompt_suggestion_of_the_turns_it_cut() {
    let (state, _events, _log) = daemon(cut_reader());
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one", "two"]).await;
    if let Some(entry) = state.sessions.lock().await.get_mut(&session) {
        entry.prompt_suggestions = uniji_daemon::air_suggestions::Predicted::held_and_shown(vec![
            uniji_protocol::prompt::PromptSuggestion::new(vec!["three".into()]),
        ]);
    }

    rewind(&state, &session, &ids[1], RewindMode::Conversation)
        .await
        .expect("rewinds");

    let opened = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session.clone(),
            limit: None,
        }),
        &state,
    )
    .await
    .expect("opens");
    let opened: OpenSessionResponse = serde_json::from_value(opened).expect("decodes");
    assert_eq!(opened.prompt_suggestions, []);
}

#[tokio::test]
async fn a_rewind_that_stops_a_turn_discards_what_waited_on_it() {
    let (state, mut events, _log) = daemon(cut_reader());
    let session = new_session(&state).await;
    prompted(&state, &session, &["one"]).await;
    send(&state, &session, "hold").await;
    let held = prompt_ids(&state, &session).await[1].clone();
    let queued = {
        let state = state.clone();
        let prompt = PromptRequest::text(session.clone(), "queued".to_string());
        tokio::spawn(async move { handle_request(ClientRequest::Prompt(prompt), &state).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(&session).expect("listed");
        entry.archive_armed = true;
        entry.needs_user = Some("review the plan".to_string());
    }
    while events.try_recv().is_ok() {}

    rewind(&state, &session, &held, RewindMode::Conversation)
        .await
        .expect("rewinds");

    let withdrawn = queued.await.expect("joins").expect_err("withdrawn");
    assert_eq!(withdrawn.code, error_code::REQUEST_CANCELLED);
    assert_eq!(prompts(&state, &session).await, ["one"]);
    let sessions = state.sessions.lock().await;
    let entry = sessions.get(&session).expect("listed");
    assert!(!entry.archive_armed);
    assert_eq!(entry.needs_user, None);
    drop(sessions);
    let mut ends = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let Event::StateUpdate(update) = event.event {
            ends.extend(update.stop_reason);
        }
    }
    assert_eq!(ends, ["cancelled"], "the queued prompt opened no turn");
}

/// docs/protocol/rewind.md § A running turn
#[tokio::test]
async fn a_rewind_that_stops_a_turn_leaves_background_works_asks_pending() {
    let (state, _events, _log) = daemon(cut_reader());
    let session = new_session(&state).await;
    prompted(&state, &session, &["one"]).await;
    send(&state, &session, "hold").await;
    let held = prompt_ids(&state, &session).await[1].clone();
    let ask = |title: &str, scope| {
        state.permissions.register(
            None,
            session.clone(),
            RequestedPermission {
                title: title.to_string(),
                ..RequestedPermission::default()
            },
            scope,
            |_| Ok(()),
        )
    };
    let (background, _background_answer) = ask("background", AskScope::Background);
    let (_turns, _turn_answer) = ask("the turn's", AskScope::Turn);

    rewind(&state, &session, &held, RewindMode::Conversation)
        .await
        .expect("rewinds");

    let pending: Vec<_> = state
        .permissions
        .pending_for(&session)
        .into_iter()
        .map(|asked| asked.permission_id)
        .collect();
    assert_eq!(pending, [background.permission_id]);
}

#[tokio::test]
async fn a_rewind_at_an_agent_cursor_keeps_the_agent_session() {
    let (state, mut events, log) = daemon_with(cut_reader(), ForkLog::with_cursors());
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one", "two", "three"]).await;
    let source = acp_session_id(&state, &session).await.expect("bound");
    while events.try_recv().is_ok() {}

    rewind(&state, &session, &ids[1], RewindMode::Conversation)
        .await
        .expect("rewinds");

    assert!(replaced(&mut events, &session), "pushed before the reply");
    assert_eq!(log.rewinds(), [(source.clone(), "c-1".to_string())]);
    assert_eq!(log.forks(), Vec::new());
    assert_eq!(acp_session_id(&state, &session).await, Some(source));
    assert_eq!(prompts(&state, &session).await, ["one"]);
    prompted(&state, &session, &["four"]).await;
    assert_eq!(prompts(&state, &session).await, ["one", "four"]);
    assert_eq!(log.closed(), Vec::<String>::new());
}

#[tokio::test]
async fn a_rewind_after_a_turn_stopped_mid_tool_lands_at_the_agents_cursor() {
    let (state, _events, log) = daemon_with(cut_reader(), ForkLog::with_cursors());
    let session = new_session(&state).await;
    prompted(&state, &session, &["one"]).await;
    send(&state, &session, "hold in a tool").await;
    uniji_daemon::ipc::cancel_session(CancelSessionNotification::new(session.clone()), &state)
        .await
        .expect("cancels");
    settled(&state, &session).await;
    let ids = prompted(&state, &session, &["three"]).await;

    rewind(&state, &session, &ids[2], RewindMode::Conversation)
        .await
        .expect("the agent can cut after its tool call");

    assert_eq!(log.rewinds().len(), 1);
    assert_eq!(prompts(&state, &session).await, ["one", "hold in a tool"]);
}

#[tokio::test]
async fn an_agent_refusing_the_rewind_leaves_the_session_whole() {
    let (state, mut events, log) = daemon_with(cut_reader(), ForkLog::refusing_rewinds());
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one", "two"]).await;
    let entries = transcript(&state, &session).await;
    while events.try_recv().is_ok() {}

    let error = rewind(&state, &session, &ids[1], RewindMode::Conversation)
        .await
        .expect_err("the agent refused");

    assert_eq!(error.reason(), Some("agentFailed"), "{}", error.message);
    assert_eq!(log.rewinds().len(), 1);
    assert_eq!(log.forks(), Vec::new());
    assert!(!replaced(&mut events, &session));
    assert_eq!(transcript(&state, &session).await, entries);
}

#[tokio::test]
async fn a_rewind_in_place_survives_a_restart() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let log = ForkLog::with_cursors();
    let (state, _events) = uniji_daemon::testing::harness_at(
        dir.path().to_path_buf(),
        vec![(
            "agent".to_string(),
            forking_stub_runner("acp", cut_reader(), log.clone()),
        )],
    );
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one", "two"]).await;
    let source = acp_session_id(&state, &session).await;
    rewind(&state, &session, &ids[1], RewindMode::Conversation)
        .await
        .expect("rewinds");

    let restored = uniji_daemon::restore::restore(dir.path()).await;
    let entry = restored.sessions.get(&session).expect("restores");
    assert_eq!(log.rewinds().len(), 1);
    assert_eq!(prompts_in(&entry.transcript.lock().await), ["one"]);
    assert_eq!(entry.acp_session_id, source);
}

#[tokio::test]
async fn a_rewind_in_place_the_file_cannot_record_is_answered_unanswered() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, mut events) = uniji_daemon::testing::harness_at(
        dir.path().to_path_buf(),
        vec![(
            "agent".to_string(),
            forking_stub_runner("acp", cut_reader(), ForkLog::with_cursors()),
        )],
    );
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one", "two"]).await;
    let path = dir.path().join(transcript_file_name(&session));
    let mode = std::fs::metadata(&path).expect("persisted").permissions();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).expect("chmod");

    let answered = rewind(&state, &session, &ids[1], RewindMode::Conversation).await;

    std::fs::set_permissions(&path, mode).expect("chmod back");
    let error = answered.expect_err("the agent has cut, and the file does not say so");
    assert_eq!(error.reason(), Some("unanswered"), "{}", error.message);
    assert!(replaced(&mut events, &session));
    assert_eq!(prompts(&state, &session).await, ["one"]);
}
