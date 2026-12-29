//! A side chat a person asks for: `session/fork` with `sideChat`, whose transcript starts empty
//! over an agent holding the source's history.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{
    ForkLog, boot_restored, cut_reader_packages, forking_stub_runner, said,
};
use uniji_protocol::entry::v2;
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::event::Event;
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_protocol::prompt::{
    CancelSessionNotification, ContentBlock, PromptRequest, PromptRequestExt,
};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ForkSessionRequest, ForkSessionResponse, ListSessionsRequest, ListSessionsResponse,
    NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse, RewindMode,
    RewindRequest, SessionId, SessionInfo, SessionOrigin, SideChatRequest,
};
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigKind, SessionConfigOptionValue,
    SetSessionConfigOptionRequest,
};
use uniji_protocol::{RpcError, error_code};

const SOON: Duration = Duration::from_secs(5);

fn runners(log: &ForkLog) -> Vec<(String, uniji_daemon::adapter::AdapterRunner)> {
    let name = cut_reader_packages()[0].clone();
    vec![(
        "agent".to_string(),
        forking_stub_runner("acp", name, log.clone()),
    )]
}

fn daemon(log: &ForkLog) -> Arc<SharedState> {
    uniji_daemon::testing::harness(runners(log)).0
}

fn daemon_at(sessions_dir: &Path, log: &ForkLog) -> Arc<SharedState> {
    uniji_daemon::testing::harness_at(sessions_dir.to_path_buf(), runners(log)).0
}

async fn asked(state: &Arc<SharedState>, request: ClientRequest) -> serde_json::Value {
    handle_request(request, state).await.expect("served")
}

async fn new_session(state: &Arc<SharedState>) -> SessionId {
    let request = NewSessionRequest::default().with_adapter("agent".to_string());
    let made = asked(state, ClientRequest::NewSession(request)).await;
    serde_json::from_value::<NewSessionResponse>(made)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn transcript(state: &Arc<SharedState>, session_id: &str) -> Vec<TranscriptEntry> {
    let request = OpenSessionRequest {
        session_id: session_id.to_string(),
        limit: None,
    };
    let opened = asked(state, ClientRequest::OpenSession(request)).await;
    serde_json::from_value::<OpenSessionResponse>(opened)
        .expect("decodes")
        .transcript
}

async fn listed(state: &Arc<SharedState>) -> Vec<SessionInfo> {
    let request = ClientRequest::ListSessions(ListSessionsRequest::default());
    serde_json::from_value::<ListSessionsResponse>(asked(state, request).await)
        .expect("decodes")
        .sessions
}

async fn row(state: &Arc<SharedState>, session_id: &str) -> SessionInfo {
    listed(state)
        .await
        .into_iter()
        .find(|session| session.id == session_id)
        .expect("listed")
}

async fn settled(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        while state
            .sessions
            .lock()
            .await
            .get(session_id)
            .and_then(|entry| entry.turn.as_ref())
            .is_some_and(TurnControl::is_running)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn ends");
}

async fn prompt(state: &Arc<SharedState>, session_id: &str, text: &str) {
    let request = PromptRequest::text(session_id.to_string(), text.to_string());
    asked(state, ClientRequest::Prompt(request)).await;
}

/// A session whose agent answered each of `texts` with `am-1`, `am-2` and so on.
async fn source_with(state: &Arc<SharedState>, texts: &[&str]) -> SessionId {
    let source = new_session(state).await;
    for text in texts {
        prompt(state, &source, text).await;
        settled(state, &source).await;
    }
    source
}

/// The texts of the messages the transcript holds, a person's and the agent's.
async fn messages(state: &Arc<SharedState>, session_id: &str) -> Vec<String> {
    transcript(state, session_id)
        .await
        .iter()
        .filter_map(said)
        .map(|(_, text)| text)
        .collect()
}

fn asking(source: &str, about: SideChatRequest, text: &str) -> ForkSessionRequest {
    ForkSessionRequest::new(source.to_string())
        .with_side_chat(about)
        .with_prompt(vec![ContentBlock::from(text)])
}

fn about(message_id: &str) -> SideChatRequest {
    SideChatRequest {
        message_id: Some(message_id.to_string()),
        selection: None,
    }
}

async fn fork(state: &Arc<SharedState>, request: ForkSessionRequest) -> Result<String, RpcError> {
    let forked = handle_request(ClientRequest::Fork(request), state).await?;
    let forked = serde_json::from_value::<ForkSessionResponse>(forked).expect("decodes");
    Ok(forked.session_id.to_string())
}

async fn side_chat(
    state: &Arc<SharedState>,
    source: &str,
    about: SideChatRequest,
    text: &str,
) -> SessionId {
    let made = fork(state, asking(source, about, text))
        .await
        .expect("a side chat");
    settled(state, &made).await;
    made
}

/// The agent message each fork was cut after.
fn cuts(log: &ForkLog) -> Vec<String> {
    log.forks()
        .into_iter()
        .map(|(_, meta)| {
            let meta = serde_json::to_value(meta).expect("encodes");
            meta["jetbrains"]["air"]["fork"]["messageId"]
                .as_str()
                .expect("a cut")
                .to_string()
        })
        .collect()
}

async fn refused(state: &Arc<SharedState>, log: &ForkLog, request: ForkSessionRequest) -> RpcError {
    let (count, forks) = (listed(state).await.len(), log.forks().len());
    let error = fork(state, request).await.expect_err("refused");
    assert_eq!(error.code, error_code::INVALID_PARAMS, "{}", error.message);
    assert_eq!(listed(state).await.len(), count, "no session was made");
    assert_eq!(log.forks().len(), forks, "nothing reached the adapter");
    error
}

#[tokio::test]
async fn a_side_chat_starts_at_its_prompt_over_the_parents_history_and_after_a_restart() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let log = ForkLog::new();
    let state = daemon_at(dir.path(), &log);
    let source = source_with(&state, &["one", "two"]).await;
    let before = transcript(&state, &source).await;

    let made = side_chat(&state, &source, SideChatRequest::default(), "why?").await;

    assert_eq!(cuts(&log), ["am-2"]);
    assert_eq!(messages(&state, &made).await, ["why?", "answered"]);
    assert_eq!(transcript(&state, &source).await, before);
    let held = transcript(&state, &made).await;
    drop(state);

    let (state, _unsettled) = boot_restored(dir.path(), runners(&log)).await;

    assert_eq!(transcript(&state, &made).await, held);
}

#[tokio::test]
async fn a_side_chat_about_a_message_holds_the_history_through_its_turn() {
    let log = ForkLog::new();
    let state = daemon(&log);
    let source = source_with(&state, &["one", "two"]).await;
    let first_prompt = transcript(&state, &source)
        .await
        .iter()
        .find_map(|entry| entry.body.prompt_message_id().map(ToString::to_string))
        .expect("a prompt");

    for message in [first_prompt.as_str(), "am-1"] {
        side_chat(&state, &source, about(message), "why?").await;
    }

    assert_eq!(cuts(&log), ["am-1", "am-1"]);
}

#[tokio::test]
async fn a_side_chat_about_a_finished_turn_is_made_while_another_runs() {
    let log = ForkLog::new();
    let state = daemon(&log);
    let source = source_with(&state, &["one"]).await;
    prompt(&state, &source, "hold").await;

    side_chat(&state, &source, about("am-1"), "why?").await;

    assert_eq!(cuts(&log), ["am-1"]);
    assert_eq!(sent_last(&log), ["why?"], "the running turn is not its own");
}

/// The text blocks of the newest prompt an agent took.
fn sent_last(log: &ForkLog) -> Vec<String> {
    log.prompts().pop().expect("a prompt").1
}

/// The running turn a `hold` prompt opened, as a side chat's agent is told of it.
const HOLDING: &str = "The turn still running when this question was asked, so far:\n\nUser: hold";

#[tokio::test]
async fn a_side_chat_of_a_running_turn_forks_before_it_and_is_told_it_so_far() {
    let log = ForkLog::new();
    let state = daemon(&log);
    let source = source_with(&state, &["one"]).await;
    prompt(&state, &source, "hold").await;
    let running = transcript(&state, &source)
        .await
        .iter()
        .filter_map(|entry| entry.body.prompt_message_id().map(ToString::to_string))
        .next_back()
        .expect("a prompt");
    let mut selected = about(&running);
    selected.selection = Some("old".to_string());

    for asked in [SideChatRequest::default(), about(&running)] {
        let made = side_chat(&state, &source, asked, "why?").await;
        assert_eq!(sent_last(&log), [HOLDING, "why?"]);
        assert_eq!(messages(&state, &made).await, ["why?", "answered"]);
        prompt(&state, &made, "and then?").await;
        settled(&state, &made).await;
        assert_eq!(sent_last(&log), ["and then?"]);
    }
    side_chat(&state, &source, selected, "why?").await;

    let quote = "This question is about this part of the conversation:\n\n> old";
    assert_eq!(sent_last(&log), [HOLDING, quote, "why?"]);
    assert_eq!(cuts(&log), ["am-1", "am-1", "am-1"]);
}

#[tokio::test]
async fn a_side_chat_of_a_first_turn_still_running_is_a_new_session_like_its_parent() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let cwd = dir.path().canonicalize().expect("a real path");
    let log = ForkLog::with_models();
    let state = daemon(&log);
    let request = NewSessionRequest {
        cwd: Some(cwd.clone()),
        ..NewSessionRequest::default()
    }
    .with_adapter("agent".to_string());
    let made = asked(&state, ClientRequest::NewSession(request)).await;
    let source = serde_json::from_value::<NewSessionResponse>(made)
        .expect("decodes")
        .session_id
        .to_string();
    let large = SetSessionConfigOptionRequest::new(
        source.clone(),
        "model",
        SessionConfigOptionValue::Id {
            value: "large".into(),
        },
    );
    asked(&state, ClientRequest::SetConfigOption(large)).await;
    prompt(&state, &source, "hold").await;

    let request = asking(&source, SideChatRequest::default(), "why?");
    let forked = asked(&state, ClientRequest::Fork(request)).await;
    let forked = serde_json::from_value::<ForkSessionResponse>(forked).expect("decodes");
    let made = forked.session_id.to_string();
    settled(&state, &made).await;

    assert_eq!(cuts(&log), Vec::<String>::new());
    assert_eq!(sent_last(&log), [HOLDING, "why?"]);
    assert_eq!(messages(&state, &made).await, ["why?", "answered"]);
    let sessions = state.sessions.lock().await;
    assert_eq!(sessions[&made].cwd.as_ref(), Some(&cwd));
    let model = forked
        .config_options
        .iter()
        .find_map(|option| match &option.kind {
            SessionConfigKind::Select(select) if *option.config_id.0 == *"model" => {
                Some(select.current_value.0.to_string())
            }
            _ => None,
        });
    assert_eq!(model.as_deref(), Some("large"));
}

#[tokio::test]
async fn a_running_turn_and_its_queue_go_on_as_they_were_beside_a_side_chat() {
    let log = ForkLog::new();
    let state = daemon(&log);
    let source = source_with(&state, &["one"]).await;
    prompt(&state, &source, "hold").await;
    let queued = tokio::spawn({
        let (state, source) = (state.clone(), source.clone());
        async move { prompt(&state, &source, "next").await }
    });
    let waiting = async || {
        let sessions = state.sessions.lock().await;
        let turn = sessions[&source].turn.as_ref().expect("a turn");
        turn.accepted_turns()
    };
    tokio::time::timeout(SOON, async {
        while waiting().await < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the prompt queues");
    let before = (transcript(&state, &source).await, waiting().await);

    side_chat(&state, &source, SideChatRequest::default(), "why?").await;

    assert_eq!((transcript(&state, &source).await, waiting().await), before);
    assert!(!queued.is_finished());
    uniji_daemon::ipc::cancel_session(CancelSessionNotification::new(source.clone()), &state)
        .await
        .expect("cancels");
    queued.await.expect("the queued prompt is taken");
    settled(&state, &source).await;
    assert_eq!(
        messages(&state, &source).await,
        ["one", "answered", "hold", "next", "answered"]
    );
}

#[tokio::test]
async fn an_ordinary_fork_from_now_is_refused_while_a_turn_runs() {
    let log = ForkLog::new();
    let state = daemon(&log);
    let source = source_with(&state, &["one"]).await;
    prompt(&state, &source, "hold").await;

    let from_now = ForkSessionRequest::new(source).with_prompt(vec![ContentBlock::from("go")]);
    let error = refused(&state, &log, from_now).await;

    assert_eq!(error.reason(), Some("noForkPoint"));
}

#[tokio::test]
async fn a_side_chat_of_a_turn_running_after_one_stopped_in_a_tool_is_refused() {
    let log = ForkLog::new();
    let state = daemon(&log);
    let source = source_with(&state, &["one"]).await;
    prompt(&state, &source, "hold in a tool").await;
    uniji_daemon::ipc::cancel_session(CancelSessionNotification::new(source.clone()), &state)
        .await
        .expect("cancels");
    settled(&state, &source).await;
    prompt(&state, &source, "hold until released").await;

    let from_now = asking(&source, SideChatRequest::default(), "why?");
    let error = refused(&state, &log, from_now).await;

    assert_eq!(error.reason(), Some("noForkPoint"));
}

#[tokio::test]
async fn a_side_chat_rewound_after_a_restart_is_told_the_running_turn_again() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let log = ForkLog::new();
    let state = daemon_at(dir.path(), &log);
    let source = source_with(&state, &["one"]).await;
    prompt(&state, &source, "hold").await;
    let made = side_chat(&state, &source, SideChatRequest::default(), "why?").await;
    drop(state);

    let (state, _unsettled) = boot_restored(dir.path(), runners(&log)).await;
    prompt(&state, &made, "still there?").await;
    settled(&state, &made).await;
    assert_eq!(sent_last(&log), ["still there?"]);
    let message_id = transcript(&state, &made).await[0]
        .body
        .prompt_message_id()
        .expect("a prompt")
        .to_string();
    let rewind = RewindRequest {
        session_id: made.clone(),
        message_id,
        mode: RewindMode::Conversation,
    };
    asked(&state, ClientRequest::Rewind(rewind)).await;
    prompt(&state, &made, "how?").await;
    settled(&state, &made).await;

    assert_eq!(sent_last(&log), [HOLDING, "how?"]);
    assert_eq!(messages(&state, &made).await, ["how?", "answered"]);
}

#[tokio::test]
async fn a_side_chat_of_an_empty_session_is_a_new_session_of_that_origin() {
    let log = ForkLog::new();
    let state = daemon(&log);
    let source = new_session(&state).await;

    let made = side_chat(&state, &source, SideChatRequest::default(), "why?").await;

    assert_eq!(cuts(&log), Vec::<String>::new());
    assert_eq!(messages(&state, &made).await, ["why?", "answered"]);
    assert_eq!(
        row(&state, &made).await.uniji.origin,
        Some(Box::new(SessionOrigin::side_chat(
            source,
            SideChatRequest::default()
        )))
    );
}

#[tokio::test]
async fn a_selection_is_quoted_to_the_agent_ahead_of_the_first_prompt_alone() {
    let log = ForkLog::new();
    let state = daemon(&log);
    let source = source_with(&state, &["one"]).await;
    let selected = SideChatRequest {
        message_id: Some("am-1".to_string()),
        selection: Some("use a queue\nor a lock".to_string()),
    };

    let made = side_chat(&state, &source, selected, "why?").await;
    prompt(&state, &made, "and then?").await;
    settled(&state, &made).await;

    let sent: Vec<Vec<String>> = log
        .prompts()
        .into_iter()
        .skip(1)
        .map(|(_, texts)| texts)
        .collect();
    let quote = "This question is about this part of the conversation:\n\n\
                 > use a queue\n> or a lock";
    assert_eq!(sent, [vec![quote, "why?"], vec!["and then?"]]);
    assert_eq!(
        messages(&state, &made).await,
        ["why?", "answered", "and then?", "answered"]
    );
}

#[tokio::test]
async fn a_side_chat_with_no_prompt_or_with_a_prompt_to_cut_before_is_refused() {
    let log = ForkLog::new();
    let state = daemon(&log);
    let source = source_with(&state, &["one"]).await;
    let bare = ForkSessionRequest::new(source.clone()).with_side_chat(SideChatRequest::default());

    let error = refused(&state, &log, bare).await;
    assert_eq!(error.reason(), Some("forkUnsupported"));

    let both = asking(&source, SideChatRequest::default(), "why?").with_message_id("m");
    refused(&state, &log, both).await;

    let unknown = asking(&source, about("nobody-said-it"), "why?");
    let error = refused(&state, &log, unknown).await;
    assert_eq!(error.reason(), Some("noForkPoint"));
}

#[tokio::test]
async fn a_side_chat_serves_none_of_its_own() {
    let log = ForkLog::new();
    let state = daemon(&log);
    let source = source_with(&state, &["one"]).await;
    let made = side_chat(&state, &source, SideChatRequest::default(), "why?").await;
    let serves = async |id: &str| {
        let fork = row(&state, id).await.uniji.capabilities.fork;
        fork.expect("forks").side_chat
    };

    assert!(serves(&source).await);
    assert!(!serves(&made).await);
    let nested = asking(&made, SideChatRequest::default(), "why?");
    let error = refused(&state, &log, nested).await;
    assert_eq!(error.reason(), Some("forkUnsupported"));
}

const MODES: &[&str] = &["default", "plan", "bypassPermissions"];

#[tokio::test]
async fn a_side_chat_starts_in_the_agents_safest_mode() {
    for (modes, safest) in [
        (MODES, "plan"),
        (
            &["bypassPermissions", "acceptEdits", "default"][..],
            "default",
        ),
    ] {
        let log = ForkLog::with_modes("bypassPermissions", modes);
        let state = daemon(&log);
        let source = source_with(&state, &["one"]).await;

        side_chat(&state, &source, SideChatRequest::default(), "why?").await;

        assert_eq!(log.modes_set(), [("acp-2".to_string(), safest.to_string())]);
    }
}

#[tokio::test]
async fn a_side_chat_runs_in_the_mode_its_request_names() {
    let log = ForkLog::with_modes("bypassPermissions", MODES);
    let state = daemon(&log);
    let source = source_with(&state, &["one"]).await;
    let mut request = asking(&source, SideChatRequest::default(), "why?");
    request.config_options = vec![InitialSessionConfigOption::new(
        "mode",
        SessionConfigOptionValue::Id {
            value: "default".into(),
        },
    )];

    fork(&state, request).await.expect("a side chat");

    assert_eq!(
        log.modes_set().last(),
        Some(&("acp-2".to_string(), "default".to_string()))
    );
}

#[tokio::test]
async fn a_side_chat_whose_agent_refuses_the_safest_mode_is_not_kept() {
    let log = ForkLog::with_modes("bypassPermissions", MODES).refusing_modes();
    let state = daemon(&log);
    let source = source_with(&state, &["one"]).await;

    let request = asking(&source, SideChatRequest::default(), "why?");
    let error = fork(&state, request).await.expect_err("refused");

    assert_eq!(error.reason(), Some("agentFailed"));
    assert_eq!(listed(&state).await.len(), 1, "only the source is listed");
    assert_eq!(log.prompts().len(), 1, "the question was not sent");
}

#[tokio::test]
async fn a_side_chats_permission_request_reaches_a_client() {
    let log = ForkLog::new();
    let (state, mut events) = uniji_daemon::testing::harness(runners(&log));
    let source = source_with(&state, &["one"]).await;

    let made = fork(
        &state,
        asking(&source, SideChatRequest::default(), "ask first"),
    )
    .await
    .expect("a side chat");
    let requested = tokio::time::timeout(SOON, async {
        loop {
            let heard = events.recv().await.expect("the bus is open");
            if let Event::PermissionRequested(requested) = heard.event {
                return requested;
            }
        }
    })
    .await
    .expect("the request reaches the bus");

    assert_eq!(requested.session_id, made);
    let answer = RespondPermissionRequest {
        permission_id: requested.permission_id,
        outcome: v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new(
            "allow",
        )),
    };
    asked(&state, ClientRequest::RespondPermission(answer)).await;
    settled(&state, &made).await;
}

#[tokio::test]
async fn a_side_chats_origin_says_what_it_was_asked_about_and_survives_a_restart() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let log = ForkLog::new();
    let state = daemon_at(dir.path(), &log);
    let source = source_with(&state, &["one"]).await;
    let selected = SideChatRequest {
        message_id: Some("am-1".to_string()),
        selection: Some("a queue".to_string()),
    };
    let made = side_chat(&state, &source, selected.clone(), "why?").await;
    let origin = Some(Box::new(SessionOrigin::side_chat(source.clone(), selected)));
    let read = row(&state, &made).await.uniji;
    assert_eq!(
        (read.origin, read.parent),
        (origin.clone(), Some(source.clone()))
    );
    drop(state);

    let (state, _unsettled) = boot_restored(dir.path(), runners(&log)).await;

    let read = row(&state, &made).await.uniji;
    assert_eq!((read.origin, read.parent), (origin, Some(source)));
}

#[tokio::test]
async fn before_its_first_prompt_a_side_chat_and_its_forks_keep_the_parents_history() {
    let log = ForkLog::new();
    let state = daemon(&log);
    let source = source_with(&state, &["one", "two"]).await;
    let made = side_chat(&state, &source, about("am-1"), "why?").await;
    let forked = fork(&state, ForkSessionRequest::new(made.clone()))
        .await
        .expect("forks");
    let first = async |id: &str| {
        let held = transcript(&state, id).await;
        let EntryBody::UserMessage(prompt) = &held[0].body else {
            panic!("the transcript starts at the prompt");
        };
        prompt.message_id.to_string()
    };
    let created = log.created();

    for id in [&made, &forked] {
        let message_id = first(id).await;
        let before = ForkSessionRequest::new(id.clone()).with_message_id(message_id.clone());
        fork(&state, before).await.expect("forks");
        let rewind = RewindRequest {
            session_id: id.clone(),
            message_id,
            mode: RewindMode::Conversation,
        };
        asked(&state, ClientRequest::Rewind(rewind)).await;
        assert_eq!(messages(&state, id).await, Vec::<String>::new());
    }

    assert_eq!(cuts(&log)[2..], ["am-1", "am-1", "am-1", "am-1"]);
    assert_eq!(log.created(), created, "no agent session was started empty");
}

#[tokio::test]
async fn a_side_chat_whose_caller_hangs_up_is_made_whole() {
    let log = ForkLog::with_modes("bypassPermissions", MODES);
    let state = daemon(&log);
    let source = source_with(&state, &["one"]).await;

    let request = asking(&source, SideChatRequest::default(), "why?");
    let forking = async {
        while log.forks().is_empty() {
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        biased;
        () = forking => {}
        _ = fork(&state, request) => panic!("answered before the caller hung up"),
    }

    tokio::time::timeout(SOON, async {
        while log.prompts().len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the question is sent");
    assert_eq!(log.modes_set(), [("acp-2".to_string(), "plan".to_string())]);
}

#[tokio::test]
async fn a_start_hooks_prompt_leaves_the_selection_to_the_persons() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let log = ForkLog::new();
    let warm_up = crate::support::command_hook(
        uniji_config::HookEvent::SessionStart,
        r#"grep -q '"source":"fork"' && echo '{"decision":"continue","reason":"warm up"}'; true"#,
    );
    let (state, _events) = uniji_daemon::testing::harness_hooked(
        dir.path().to_path_buf(),
        runners(&log),
        vec![warm_up],
    );
    let source = source_with(&state, &["one"]).await;
    let selected = SideChatRequest {
        message_id: None,
        selection: Some("a queue".to_string()),
    };

    side_chat(&state, &source, selected, "why?").await;

    let sent: Vec<Vec<String>> = log
        .prompts()
        .into_iter()
        .skip(1)
        .map(|(_, texts)| texts)
        .collect();
    let quote = "This question is about this part of the conversation:\n\n> a queue";
    assert_eq!(sent, [vec!["warm up"], vec![quote, "why?"]]);
}

#[tokio::test]
async fn a_side_chat_restarted_on_a_fresh_agent_session_inherits_nothing() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let log = ForkLog::new();
    let state = daemon_at(dir.path(), &log);
    let source = source_with(&state, &["one"]).await;
    let made = side_chat(&state, &source, SideChatRequest::default(), "why?").await;
    drop(state);

    let inherits = async |state: &Arc<SharedState>| {
        state.sessions.lock().await[&made].inherits_through.clone()
    };
    let (state, _unsettled) = boot_restored(dir.path(), runners(&log)).await;
    assert_eq!(inherits(&state).await.as_deref(), Some("am-1"));
    prompt(&state, &made, "and now?").await;
    settled(&state, &made).await;
    assert_eq!(inherits(&state).await, None);
    drop(state);

    let (state, _unsettled) = boot_restored(dir.path(), runners(&log)).await;
    assert_eq!(inherits(&state).await, None);
}
