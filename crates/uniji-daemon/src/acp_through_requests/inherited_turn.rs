use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use uniji_protocol::{request::ClientRequest, session::NewSessionRequest};

use std::sync::Arc;

use agent_client_protocol::v1::schema::{ContentBlock, StopReason};
use futures::future::BoxFuture;
use tokio::sync::mpsc;
use uniji_protocol::entry::{self, v2};
use uniji_protocol::session::SessionId;
use uniji_server::own_turn::UNPROMPTED_QUIET;

use crate::acp::{
    DriverStart, Inbox, drive_turns, next_prompt, raise_elicitation, raise_permission,
    transcript_of,
};
use crate::asks::AskScope;
use crate::channel::{CancelHandle, SessionChannel, TurnUpdate};
use crate::elicitation_lease::Asked;
use crate::permission::RequestedPermission;
use crate::proxy::TraceLog;
use crate::session_file::{Transcript, record_entry};
use crate::state::{HandedPrompt, InheritedTurn, SharedState, TurnControl};
use crate::testing::{harness, stub_runner};

/// What a host hands over, fed one update at a time; silent in between.
struct Fed(
    tokio::sync::mpsc::UnboundedReceiver<TurnUpdate>,
    CancelHandle,
);

impl SessionChannel for Fed {
    fn send_prompt(
        &mut self,
        _prompt: Vec<ContentBlock>,
    ) -> Result<(), agent_client_protocol::Error> {
        Ok(())
    }

    fn read_update(&mut self) -> BoxFuture<'_, Result<TurnUpdate, agent_client_protocol::Error>> {
        Box::pin(async move {
            match self.0.recv().await {
                Some(update) => Ok(update),
                None => std::future::pending().await,
            }
        })
    }

    fn cancel_handle(&self) -> CancelHandle {
        self.1.clone()
    }
}

struct Inherited {
    state: Arc<SharedState>,
    session_id: SessionId,
    transcript: Arc<Transcript>,
    turns: TurnControl,
    feed: tokio::sync::mpsc::UnboundedSender<TurnUpdate>,
    _prompts: mpsc::UnboundedSender<HandedPrompt>,
}

async fn inherit() -> Inherited {
    let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    let (state, _events) = harness(vec![("stub".to_string(), runner)]);
    inherit_from(state, NewSessionRequest::default(), InheritedTurn::Prompted).await
}

/// Borrows a live session's turn control, since only a real connection
/// can make one, and drives `next_prompt` over a fed channel instead.
async fn inherit_from(
    state: Arc<SharedState>,
    request: NewSessionRequest,
    kind: InheritedTurn,
) -> Inherited {
    let created = crate::ipc::handle_request(ClientRequest::NewSession(request), &state)
        .await
        .expect("the adapter starts");
    let session_id: SessionId =
        serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
    let (turns, transcript) = {
        let sessions = state.sessions.lock().await;
        let entry = sessions.get(&session_id).expect("listed");
        (entry.turn.clone().expect("bound"), entry.transcript.clone())
    };
    turns.agent_started_alone();
    let (feed, handed) = tokio::sync::mpsc::unbounded_channel();
    let (prompts, prompt_rx) = mpsc::unbounded_channel();
    let mut inbox = Inbox::new(prompt_rx, mpsc::unbounded_channel().1);
    {
        let (transcript, turns) = (transcript.clone(), turns.clone());
        let (state, session_id) = (state.clone(), session_id.clone());
        tokio::spawn(async move {
            let mut session = Fed(handed, turns.cancel_handle());
            next_prompt(
                &session_id,
                &mut inbox,
                &mut session,
                &transcript,
                &state,
                &turns,
                Some(kind),
            )
            .await
        });
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    Inherited {
        state,
        session_id,
        transcript,
        turns,
        feed,
        _prompts: prompts,
    }
}

#[tokio::test]
async fn an_inherited_turn_runs_before_its_driver_does() {
    let Inherited {
        state,
        session_id,
        transcript,
        turns,
        ..
    } = inherit().await;
    let (_feed, handed) = tokio::sync::mpsc::unbounded_channel();

    let driver = drive_turns(
        session_id,
        Box::new(Fed(handed, turns.cancel_handle())),
        transcript,
        state,
        DriverStart {
            acks: None,
            inherited_turn: Some(InheritedTurn::Prompted),
        },
    );

    assert!(driver.turn.is_running());
}

async fn last_turn_end(transcript: &Transcript) -> Option<String> {
    transcript
        .lock()
        .await
        .last()
        .and_then(|entry| match &entry.body {
            entry::EntryBody::TurnEnd(end) => Some(end.stop_reason.clone()),
            _ => None,
        })
}

#[tokio::test]
async fn an_inherited_turn_reads_running_and_ends_on_turn_ended() {
    let inherited = inherit().await;
    assert!(inherited.turns.is_running(), "the turn is open");
    assert_eq!(last_turn_end(&inherited.transcript).await, None);

    inherited
        .feed
        .send(TurnUpdate::HandedOver(Ok(StopReason::MaxTokens)))
        .expect("fed");
    tokio::time::timeout(Duration::from_secs(5), async {
        while last_turn_end(&inherited.transcript).await.is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn ends");
    assert_eq!(
        last_turn_end(&inherited.transcript).await.as_deref(),
        Some("max_tokens")
    );
    // The count drops once the end is recorded.
    tokio::time::timeout(Duration::from_secs(5), async {
        while inherited.turns.is_running() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn stops counting");
}

#[tokio::test]
async fn an_inherited_prompted_turn_ends_on_its_answer_not_an_idle_state() {
    let inherited = inherit().await;
    inherited
        .feed
        .send(TurnUpdate::Unknown(serde_json::json!(
            {"sessionUpdate": "state_update", "state": "idle", "stopReason": "end_turn"}
        )))
        .expect("fed");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        inherited.turns.is_running(),
        "the prompt's answer is still owed"
    );

    inherited
        .feed
        .send(TurnUpdate::HandedOver(Ok(StopReason::MaxTokens)))
        .expect("fed");
    tokio::time::timeout(Duration::from_secs(5), async {
        while last_turn_end(&inherited.transcript).await.is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn ends");
    assert_eq!(
        last_turn_end(&inherited.transcript).await.as_deref(),
        Some("max_tokens")
    );
}

fn run_git(dir: &std::path::Path, args: &[&str]) {
    let status = crate::testing::fixture_git(dir)
        .args(args)
        .status()
        .expect("git runs");
    assert!(status.success(), "git {args:?}");
}

async fn last_seen_branch(inherited: &Inherited) -> Option<String> {
    inherited.state.sessions.lock().await[&inherited.session_id]
        .worktree
        .as_ref()
        .expect("a managed worktree")
        .last_seen_branch
        .clone()
}

#[tokio::test]
async fn an_inherited_turn_ending_records_the_branch_the_session_renamed_to() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let root = tmp.path().join("project");
    std::fs::create_dir(&root).expect("the repo dir");
    run_git(&root, &["init", "-q"]);
    run_git(&root, &["commit", "-q", "--allow-empty", "-m", "c"]);
    let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    let (state, _events) = crate::testing::harness_at(
        tmp.path().join("data/sessions"),
        vec![("stub".to_string(), runner)],
    );
    let request = NewSessionRequest {
        cwd: Some(root),
        ..NewSessionRequest::default()
    }
    .with_worktree(uniji_protocol::session::NewWorktree {});
    let inherited = inherit_from(state, request, InheritedTurn::Prompted).await;
    let tree = inherited.state.sessions.lock().await[&inherited.session_id]
        .worktree
        .as_ref()
        .expect("a managed worktree")
        .path
        .clone();
    run_git(&tree, &["branch", "-m", "feat/x"]);

    inherited
        .feed
        .send(TurnUpdate::HandedOver(Ok(StopReason::EndTurn)))
        .expect("fed");

    tokio::time::timeout(Duration::from_secs(5), async {
        while last_seen_branch(&inherited).await.is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn end records the branch");
    assert_eq!(
        last_seen_branch(&inherited).await.as_deref(),
        Some("feat/x")
    );
}

fn asked(decided_at: Option<u64>) -> entry::PermissionBody {
    entry::PermissionBody {
        permission_id: "p".to_string(),
        title: "Run it".to_string(),
        description: None,
        subject: None,
        options: Vec::new(),
        meta: None,
        outcome: decided_at.map(|_| {
            v2::RequestPermissionOutcome::Cancelled(v2::CancelledPermissionOutcome::new())
        }),
        requested_at: 1,
        decided_at,
    }
}

async fn session(state: &Arc<SharedState>) -> (String, Arc<Transcript>) {
    let created = crate::ipc::handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("the adapter starts");
    let session_id = serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string();
    let transcript = transcript_of(state, &session_id)
        .await
        .expect("a transcript");
    (session_id, transcript)
}

/// The id of each permission entry once `again` is asked over `earlier`.
async fn permissions_after(
    earlier: Vec<entry::PermissionBody>,
    again: entry::PermissionBody,
) -> Vec<String> {
    let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    let (state, _events) = harness(vec![("stub".to_string(), runner)]);
    let (session_id, transcript) = session(&state).await;
    for body in earlier {
        record_entry(&state, &session_id, &transcript, move |_| {
            entry::EntryBody::Permission(body)
        })
        .await;
    }
    let requested = RequestedPermission {
        title: again.title,
        description: again.description,
        subject: again.subject,
        options: again.options,
        meta: again.meta,
    };
    let (params, _answer, _recorded) =
        raise_permission(&state, session_id, AskScope::Background, requested, |_| {
            Ok(())
        })
        .await;
    let ids: Vec<String> = transcript
        .lock()
        .await
        .iter()
        .filter_map(|entry| match &entry.body {
            entry::EntryBody::Permission(body) => Some(body.permission_id.clone()),
            _ => None,
        })
        .collect();
    assert!(ids.contains(&params.permission_id));
    ids
}

#[tokio::test]
async fn an_ask_re_sent_after_a_restart_takes_back_its_entry_and_its_id() {
    assert_eq!(
        permissions_after(vec![asked(None)], asked(None)).await,
        ["p"]
    );
}

#[tokio::test]
async fn an_ask_re_sent_behind_another_takes_back_its_own_entry() {
    let asked_as = |id: &str, title: &str| entry::PermissionBody {
        permission_id: id.to_string(),
        title: title.to_string(),
        ..asked(None)
    };
    let earlier = vec![asked_as("a", "A"), asked_as("b", "B")];
    assert_eq!(
        permissions_after(earlier, asked_as("", "A")).await,
        ["a", "b"]
    );
}

#[tokio::test]
async fn an_ask_a_person_already_decided_is_not_taken_back() {
    let ids = permissions_after(vec![asked(Some(2))], asked(None)).await;
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[1], "p");
}

#[tokio::test]
async fn an_elicitation_re_sent_after_a_restart_takes_back_its_entry_and_its_id() {
    let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    let (state, _events) = harness(vec![("stub".to_string(), runner)]);
    let (session_id, transcript) = session(&state).await;
    let ask = || Asked {
        tool_call_id: Some("call".to_string()),
        message: "Which?".to_string(),
        requested_schema: uniji_protocol::elicitation::ElicitationSchema::new(),
        url: None,
        deadline_at: None,
        meta: None,
    };
    let (first, _answer, _recorded) = raise_elicitation(
        &state,
        session_id.clone(),
        ask(),
        AskScope::Turn,
        |_| Ok(()),
        |_| {},
    )
    .await;
    // A restart: the registry forgets the elicitation, its entry stays pending.
    state
        .asks
        .elicitations
        .withdraw(&first.elicitation_id.0, |_| {});

    let (again, _answer, _recorded) = raise_elicitation(
        &state,
        session_id.clone(),
        ask(),
        AskScope::Turn,
        |_| Ok(()),
        |_| {},
    )
    .await;

    assert_eq!(again.elicitation_id, first.elicitation_id);
    let asked: Vec<_> = transcript
        .lock()
        .await
        .iter()
        .filter_map(|entry| match &entry.body {
            entry::EntryBody::Elicitation(body) => Some(body.elicitation_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(asked, [first.elicitation_id]);
}

#[tokio::test(start_paused = true)]
async fn an_inherited_turn_outlives_the_quiet_window() {
    let inherited = inherit().await;
    tokio::time::sleep(UNPROMPTED_QUIET * 3).await;
    assert!(inherited.turns.is_running(), "still running");
    assert_eq!(last_turn_end(&inherited.transcript).await, None);
}

#[tokio::test(start_paused = true)]
async fn a_turn_its_adapters_exit_ended_does_not_end_again_once_quiet() {
    let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    let (state, _events) = harness(vec![("stub".to_string(), runner)]);
    let inherited = inherit_from(
        state,
        NewSessionRequest::default(),
        InheritedTurn::Unprompted,
    )
    .await;
    assert!(inherited.turns.abandoned(), "the agent held the turn");
    tokio::time::sleep(UNPROMPTED_QUIET * 2).await;
    assert_eq!(last_turn_end(&inherited.transcript).await, None);
}

#[tokio::test(start_paused = true)]
async fn an_inherited_turn_the_agent_started_closes_once_quiet() {
    let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    let (state, _events) = harness(vec![("stub".to_string(), runner)]);
    let inherited = inherit_from(
        state,
        NewSessionRequest::default(),
        InheritedTurn::Unprompted,
    )
    .await;
    assert!(inherited.turns.is_running(), "the turn is open");
    tokio::time::sleep(UNPROMPTED_QUIET * 2).await;
    assert_eq!(
        last_turn_end(&inherited.transcript).await.as_deref(),
        Some("end_turn")
    );
    assert!(!inherited.turns.is_running());
}
