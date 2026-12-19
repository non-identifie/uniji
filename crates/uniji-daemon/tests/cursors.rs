//! The session cursors the daemon announces before the prompts it can cut at.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::{cancel_session, handle_request};
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{ForkLog, cut_reader_packages, forking_stub_runner};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::{
    RpcError, error_code,
    event::Event,
    prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        CursorUpdate, NewSessionRequest, NewSessionResponse, OpenSessionRequest,
        OpenSessionResponse, PageRequest, PageResponse, RewindMode, RewindSessionRequest,
        SessionId, prompt_cursor,
    },
};

const SOON: Duration = Duration::from_secs(5);

fn daemon(name: &str, log: ForkLog) -> (Arc<SharedState>, Receiver<SequencedEvent>) {
    uniji_daemon::testing::harness(vec![(
        "agent".to_string(),
        forking_stub_runner("acp", name.to_string(), log),
    )])
}

fn cutting(log: ForkLog) -> (Arc<SharedState>, Receiver<SequencedEvent>) {
    daemon(&cut_reader_packages()[0], log)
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

async fn opened(
    state: &Arc<SharedState>,
    session: &str,
    limit: Option<u32>,
) -> OpenSessionResponse {
    let open = OpenSessionRequest {
        session_id: session.to_string(),
        limit,
    };
    let result = handle_request(ClientRequest::OpenSession(open), state)
        .await
        .expect("opens");
    serde_json::from_value(result).expect("decodes")
}

async fn cursors(state: &Arc<SharedState>, session: &str) -> Vec<CursorUpdate> {
    opened(state, session, None).await.cursors
}

async fn send(state: &Arc<SharedState>, session: &str, text: &str) {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(session.to_string(), text.to_string())),
        state,
    )
    .await
    .expect("the prompt is accepted");
}

async fn settled(state: &Arc<SharedState>, session: &str) {
    tokio::time::timeout(SOON, async {
        loop {
            let turn = state
                .sessions
                .lock()
                .await
                .get(session)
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

async fn prompted(state: &Arc<SharedState>, session: &str, texts: &[&str]) -> Vec<String> {
    for text in texts {
        send(state, session, text).await;
        settled(state, session).await;
    }
    opened(state, session, None)
        .await
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
            _ => None,
        })
        .collect()
}

async fn rewind_to(
    state: &Arc<SharedState>,
    session: &str,
    cursor: &CursorUpdate,
) -> Result<Value, RpcError> {
    let rewind = RewindSessionRequest::new(session, cursor.cursor_id.clone());
    handle_request(ClientRequest::RewindSession(rewind), state).await
}

fn cut_at(message_id: &str) -> CursorUpdate {
    prompt_cursor(message_id, true, &[RewindMode::Conversation])
}

#[tokio::test]
async fn an_open_and_a_page_name_a_cursor_before_each_prompt_they_hold() {
    let (state, _events) = cutting(ForkLog::new());
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one", "two"]).await;

    assert_eq!(
        cursors(&state, &session).await,
        [cut_at(&ids[0]), cut_at(&ids[1])]
    );

    let newest = opened(&state, &session, Some(3)).await;
    assert_eq!(newest.cursors, [cut_at(&ids[1])]);
    let page = PageRequest {
        session_id: session.clone(),
        before: newest.earlier.expect("an earlier page"),
        limit: 10,
    };
    let page = handle_request(ClientRequest::Page(page), &state)
        .await
        .expect("pages");
    let page: PageResponse = serde_json::from_value(page).expect("decodes");
    assert_eq!(page.cursors, [cut_at(&ids[0])]);
}

#[tokio::test]
async fn a_session_that_cannot_fork_names_no_cursor() {
    let (state, _events) = daemon("some-other-acp", ForkLog::new());
    let session = new_session(&state).await;
    prompted(&state, &session, &["one", "two"]).await;
    assert_eq!(cursors(&state, &session).await, []);
}

#[tokio::test]
async fn a_prompt_after_a_turn_stopped_mid_tool_gets_a_cursor_only_from_the_agent() {
    for (log, expected) in [
        (ForkLog::new(), None),
        (ForkLog::with_cursors(), Some(&[RewindMode::Conversation])),
    ] {
        let (state, _events) = cutting(log);
        let session = new_session(&state).await;
        prompted(&state, &session, &["one"]).await;
        send(&state, &session, "hold in a tool").await;
        cancel_session(CancelSessionNotification::new(session.clone()), &state)
            .await
            .expect("cancels");
        settled(&state, &session).await;
        let ids = prompted(&state, &session, &["three"]).await;

        let announced = cursors(&state, &session).await;
        let last = announced
            .iter()
            .find(|cursor| **cursor == prompt_cursor(&ids[2], false, &[RewindMode::Conversation]));
        assert_eq!(announced.len(), 2 + usize::from(expected.is_some()));
        assert_eq!(last.is_some(), expected.is_some(), "a rewind, and no fork");
    }
}

#[tokio::test]
async fn a_new_prompts_cursor_is_pushed_after_its_entry() {
    let (state, mut events) = cutting(ForkLog::new());
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one"]).await;

    let mut heard = Vec::new();
    while let Ok(event) = events.try_recv() {
        match event.event {
            Event::TranscriptEntry(entry)
                if matches!(entry.entry.body, EntryBody::UserMessage(_)) =>
            {
                heard.push(json!("prompt"));
            }
            Event::CursorUpdate(update) => {
                heard.push(serde_json::to_value(update.cursor).expect("serializes"));
            }
            _ => {}
        }
    }
    let cursor = serde_json::to_value(cut_at(&ids[0])).expect("serializes");
    assert_eq!(heard, [json!("prompt"), cursor]);
}

#[tokio::test]
async fn a_rewind_says_where_it_cut_before_the_transcript_is_replaced() {
    for log in [ForkLog::new(), ForkLog::with_cursors()] {
        let (state, mut events) = cutting(log);
        let session = new_session(&state).await;
        prompted(&state, &session, &["one", "two"]).await;
        let target = cursors(&state, &session).await[1].clone();
        while events.try_recv().is_ok() {}

        rewind_to(&state, &session, &target).await.expect("rewinds");

        let mut heard = Vec::new();
        while let Ok(event) = events.try_recv() {
            match event.event {
                Event::SessionRewound(rewound) => heard.push(rewound.rewound.cursor_id.to_string()),
                Event::TranscriptReplaced(_) => heard.push("replaced".to_string()),
                _ => {}
            }
        }
        assert_eq!(
            heard,
            [target.cursor_id.to_string(), "replaced".to_string()]
        );
        assert_eq!(cursors(&state, &session).await.len(), 1);

        let refused = rewind_to(&state, &session, &target)
            .await
            .expect_err("the rewind took its own cursor with it");
        assert_eq!(refused.code, error_code::INVALID_PARAMS);
        assert_eq!(refused.reason(), Some("noForkPoint"));
        assert_eq!(
            cursors(&state, &session).await.len(),
            1,
            "nothing more was cut"
        );
    }
}

#[tokio::test]
async fn a_replay_names_the_cursors_before_it_completes() {
    let (state, _events) = cutting(ForkLog::new());
    let session = new_session(&state).await;
    let ids = prompted(&state, &session, &["one"]).await;

    let replayed = uniji_daemon::testing::replayed(&state, &session)
        .await
        .expect("replays");

    let cursor = replayed
        .iter()
        .position(|event| matches!(event, Event::CursorUpdate(update) if update.cursor == cut_at(&ids[0])))
        .expect("the cursor is replayed");
    let complete = replayed
        .iter()
        .position(|event| matches!(event, Event::ReplayComplete(_)))
        .expect("the replay completes");
    assert!(cursor < complete);
}

fn last_heard(events: &mut Receiver<SequencedEvent>, message_id: &str) -> Option<CursorUpdate> {
    let cursor_id = cut_at(message_id).cursor_id;
    let mut last = None;
    while let Ok(event) = events.try_recv() {
        if let Event::CursorUpdate(update) = event.event
            && update.cursor.cursor_id == cursor_id
        {
            last = Some(update.cursor);
        }
    }
    last
}

#[tokio::test]
async fn a_prompt_whose_agent_takes_its_cursor_back_is_cleared_for_clients() {
    let (state, mut events) = cutting(ForkLog::revoking());
    let session = new_session(&state).await;
    send(&state, &session, "hold in a tool").await;
    cancel_session(CancelSessionNotification::new(session.clone()), &state)
        .await
        .expect("cancels");
    settled(&state, &session).await;
    let ids = prompted(&state, &session, &["two"]).await;
    assert_eq!(
        last_heard(&mut events, &ids[1]),
        Some(prompt_cursor(&ids[1], false, &[RewindMode::Conversation]))
    );

    prompted(&state, &session, &["three"]).await;

    let cleared = last_heard(&mut events, &ids[1]).expect("the client is told");
    assert_eq!(
        serde_json::to_value(cleared).expect("serializes"),
        json!({"cursorId": cut_at(&ids[1]).cursor_id, "capabilities": null})
    );
}

#[tokio::test]
async fn a_rebind_clears_the_cursors_only_the_old_agent_session_served() {
    let (state, mut events) = cutting(ForkLog::with_cursors());
    let session = new_session(&state).await;
    send(&state, &session, "hold in a tool").await;
    cancel_session(CancelSessionNotification::new(session.clone()), &state)
        .await
        .expect("cancels");
    settled(&state, &session).await;
    let ids = prompted(&state, &session, &["two", "no cursor"]).await;
    while events.try_recv().is_ok() {}

    handle_request(
        ClientRequest::RewindSession(RewindSessionRequest::new(
            session.clone(),
            cut_at(&ids[2]).cursor_id,
        )),
        &state,
    )
    .await
    .expect("rewinds by forking");

    let cleared = last_heard(&mut events, &ids[1]).expect("the client is told");
    assert!(cleared.capabilities.is_null(), "{cleared:?}");
}

#[tokio::test]
async fn a_prompt_that_never_had_a_cursor_is_sent_none() {
    for (name, log) in [
        (cut_reader_packages()[0].as_str(), ForkLog::new()),
        ("some-other-acp", ForkLog::with_cursors()),
    ] {
        let (state, mut events) = daemon(name, log);
        let session = new_session(&state).await;
        send(&state, &session, "hold in a tool").await;
        cancel_session(CancelSessionNotification::new(session.clone()), &state)
            .await
            .expect("cancels");
        settled(&state, &session).await;
        let ids = prompted(&state, &session, &["two"]).await;
        assert_eq!(last_heard(&mut events, &ids[1]), None, "{name}");
    }
}
