//! Forking a session and rewinding it before one of its prompts, through `POST …/fork` and the
//! `revert` routes.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_opencode::Hub;
use uniji_opencode::testing::FakeOpenCode;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::envelope::error_code;
use uniji_protocol::event::Event;
use uniji_protocol::file::UploadFileRequest;
use uniji_protocol::prompt::{ContentBlock, PromptRequest, PromptRequestExt};
use uniji_protocol::session::{
    ForkHistory, ForkSessionRequest, ListSessionsRequest, ListSessionsResponse,
    OpenSessionResponse, RewindMode, RewindRequest, SessionOrigin,
};

use crate::common::{SESSION, connected, opened, streaming, until_running};

fn user(id: &str, text: &str) -> Value {
    json!({"id": id, "type": "user", "text": text, "time": {"created": 1}})
}

fn assistant(id: &str, text: &str) -> Value {
    json!({"id": id, "type": "assistant", "time": {"created": 2},
           "content": [{"type": "text", "text": text}]})
}

fn idle(id: &str) -> Value {
    json!({"id": id, "type": "idle", "outcome": "succeeded", "time": {"created": 3}})
}

fn two_turns() -> Vec<Value> {
    vec![
        user("msg_1", "first"),
        assistant("msg_2", "one"),
        idle("msg_3"),
        user("msg_4", "second"),
        assistant("msg_5", "two"),
        idle("msg_6"),
    ]
}

fn prompts(opened: &OpenSessionResponse) -> Vec<(String, String)> {
    opened
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(user) => Some((
                user.message_id.to_string(),
                EntryBody::UserMessage(user.clone())
                    .text()
                    .unwrap_or_default(),
            )),
            _ => None,
        })
        .collect()
}

fn texts(opened: &OpenSessionResponse) -> Vec<String> {
    opened
        .transcript
        .iter()
        .filter(|entry| {
            matches!(
                entry.body,
                EntryBody::UserMessage(_) | EntryBody::AgentMessage(_)
            )
        })
        .filter_map(|entry| entry.body.text())
        .collect()
}

async fn held() -> (FakeOpenCode, Arc<Hub>, OpenSessionResponse) {
    let (fake, hub) = connected().await;
    hub.set_reconnect_delay(Duration::from_millis(20));
    fake.set_messages(SESSION, two_turns());
    let opened = opened(&hub, SESSION).await;
    streaming(&fake).await;
    (fake, hub, opened)
}

fn rewind(message_id: &str, mode: RewindMode) -> RewindRequest {
    RewindRequest {
        session_id: SESSION.into(),
        message_id: message_id.into(),
        mode,
    }
}

fn fork(message_id: Option<&str>) -> ForkSessionRequest {
    let fork = ForkSessionRequest::new(SESSION);
    match message_id {
        Some(id) => fork.with_message_id(id),
        None => fork,
    }
}

fn new_session_id(reply: &Value) -> String {
    reply["sessionId"].as_str().expect("a session id").into()
}

#[tokio::test]
async fn a_listed_session_grants_verbatim_forks_and_conversation_and_both_rewinds() {
    let (_fake, hub) = connected().await;

    let reply = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("listed");
    let listed: ListSessionsResponse = serde_json::from_value(reply).expect("sessions");

    let capabilities = &listed.sessions[0].uniji.capabilities;
    assert_eq!(
        capabilities.fork.as_ref().map(|fork| fork.history.clone()),
        Some(vec![ForkHistory::Verbatim])
    );
    assert_eq!(
        capabilities
            .rewind
            .as_ref()
            .map(|rewind| rewind.modes.clone()),
        Some(vec![RewindMode::Conversation, RewindMode::Both])
    );
}

#[tokio::test]
async fn a_fork_before_a_prompt_sends_that_prompts_opencode_id() {
    let (fake, hub, opened) = held().await;
    let second = &prompts(&opened)[1].0;

    let reply = hub.fork(fork(Some(second))).await.expect("forked");

    assert_eq!(
        fake.forks(),
        [(SESSION.to_string(), json!({"before": "msg_4"}))]
    );
    let forked = self::opened(&hub, &new_session_id(&reply)).await;
    assert_eq!(texts(&forked), ["first", "one"]);
}

#[tokio::test]
async fn a_fork_without_a_prompt_id_copies_everything() {
    let (fake, hub, _) = held().await;

    let reply = hub.fork(fork(None)).await.expect("forked");

    assert_eq!(fake.forks(), [(SESSION.to_string(), json!({}))]);
    let forked = self::opened(&hub, &new_session_id(&reply)).await;
    assert_eq!(texts(&forked), ["first", "one", "second", "two"]);
}

#[tokio::test]
async fn a_fork_is_listed_under_its_source() {
    let (_fake, hub, _) = held().await;

    let reply = hub.fork(fork(None)).await.expect("forked");

    let id = new_session_id(&reply);
    let reply = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("listed");
    let listed: ListSessionsResponse = serde_json::from_value(reply).expect("sessions");
    let row = listed.sessions.iter().find(|row| row.id == id);
    let forked = &row.expect("the fork").uniji;
    assert_eq!(forked.parent.as_deref(), Some(SESSION));
    assert_eq!(
        forked.origin,
        Some(Box::new(SessionOrigin::forked(SESSION)))
    );
}

#[tokio::test]
async fn a_fork_leaves_its_source_unchanged() {
    let (_fake, hub, before) = held().await;
    let second = &prompts(&before)[1].0;

    hub.fork(fork(Some(second))).await.expect("forked");

    assert_eq!(texts(&opened(&hub, SESSION).await), texts(&before));
}

#[tokio::test]
async fn a_fork_from_a_prompt_the_transcript_lacks_makes_no_session() {
    let (fake, hub, _) = held().await;

    let error = hub.fork(fork(Some("msg-999"))).await.expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(fake.forks().len(), 0);
}

#[tokio::test]
async fn a_fork_naming_a_directory_is_refused_before_anything_is_sent() {
    let (fake, hub, _) = held().await;

    let error = hub
        .fork(ForkSessionRequest {
            cwd: Some("/tmp".into()),
            ..fork(None)
        })
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(fake.forks().len(), 0);
}

#[tokio::test]
async fn a_fork_with_a_prompt_starts_its_first_turn_on_it() {
    let (fake, hub, opened) = held().await;
    let second = &prompts(&opened)[1].0;

    let reply = hub
        .fork(fork(Some(second)).with_prompt(PromptRequest::text(SESSION, "try a queue").prompt))
        .await
        .expect("forked");

    let forked = new_session_id(&reply);
    assert_eq!(fake.prompts(), [(forked, json!({"text": "try a queue"}))]);
}

#[tokio::test]
async fn a_fork_that_cannot_be_cleaned_up_is_named_in_the_refusal() {
    let (fake, hub, _) = held().await;
    fake.refuse_prompts(500);
    fake.refuse_deletions(500);

    let error = hub
        .fork(fork(None).with_prompt(PromptRequest::text(SESSION, "try a queue").prompt))
        .await
        .expect_err("the first prompt is refused");

    let listed = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    let listed: ListSessionsResponse = serde_json::from_value(listed).expect("a list");
    let forked = listed
        .sessions
        .iter()
        .map(|row| row.id.as_str())
        .find(|id| *id != SESSION && error.message.contains(&format!("the fork {id} it made")));
    assert!(forked.is_some(), "{}", error.message);
}

#[tokio::test]
async fn a_conversation_rewind_cuts_without_touching_files() {
    let (fake, hub, opened) = held().await;
    let second = &prompts(&opened)[1].0;

    hub.rewind(rewind(second, RewindMode::Conversation))
        .await
        .expect("rewound");

    assert_eq!(
        fake.reverts(),
        [
            (
                SESSION.to_string(),
                "stage".to_string(),
                json!({"messageID": "msg_4", "files": false})
            ),
            (SESSION.to_string(), "commit".to_string(), json!({})),
        ]
    );
    assert_eq!(texts(&self::opened(&hub, SESSION).await), ["first", "one"]);
}

#[tokio::test]
async fn a_both_rewind_stages_with_the_files_restored() {
    let (fake, hub, opened) = held().await;
    let first = &prompts(&opened)[0].0;

    hub.rewind(rewind(first, RewindMode::Both))
        .await
        .expect("rewound");

    assert_eq!(
        fake.reverts()[0],
        (
            SESSION.to_string(),
            "stage".to_string(),
            json!({"messageID": "msg_1"})
        )
    );
    assert_eq!(texts(&self::opened(&hub, SESSION).await).len(), 0);
}

#[tokio::test]
async fn a_files_rewind_is_refused_before_anything_is_sent() {
    let (fake, hub, opened) = held().await;
    let second = &prompts(&opened)[1].0;

    let error = hub
        .rewind(rewind(second, RewindMode::Files))
        .await
        .expect_err("refused");

    assert!(error.is_rewind_unsupported(), "{error:?}");
    assert_eq!(fake.reverts().len(), 0);
}

#[tokio::test]
async fn a_rewind_to_a_prompt_the_transcript_lacks_sends_nothing() {
    let (fake, hub, _) = held().await;

    let error = hub
        .rewind(rewind("msg-999", RewindMode::Conversation))
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(fake.reverts().len(), 0);
}

#[tokio::test]
async fn a_rewind_during_a_running_turn_is_refused() {
    let (fake, hub, opened) = held().await;
    let second = &prompts(&opened)[1].0;
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    until_running(&hub, SESSION).await;

    let error = hub
        .rewind(rewind(second, RewindMode::Conversation))
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::TURN_RUNNING);
    assert_eq!(error.reason(), None);
    assert_eq!(fake.reverts().len(), 0);
}

#[tokio::test]
async fn a_rewind_the_server_finds_busy_is_refused_and_changes_nothing() {
    let (fake, hub, opened) = held().await;
    let second = &prompts(&opened)[1].0;
    fake.set_busy(true);

    let error = hub
        .rewind(rewind(second, RewindMode::Conversation))
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::TURN_RUNNING);
    assert_eq!(texts(&self::opened(&hub, SESSION).await), texts(&opened));
}

#[tokio::test]
async fn a_rewind_tells_clients_to_reread_before_it_replies() {
    let (_fake, hub, opened) = held().await;
    let second = &prompts(&opened)[1].0;
    let mut events = hub.events();

    hub.rewind(rewind(second, RewindMode::Conversation))
        .await
        .expect("rewound");

    let mut replaced = 0;
    while let Ok((event, _)) = events.try_recv() {
        if matches!(event, Event::TranscriptReplaced(ref params) if params.session_id == SESSION) {
            replaced += 1;
        }
    }
    assert_eq!(replaced, 1);
}

#[tokio::test]
async fn the_commit_event_of_our_own_rewind_replaces_nothing_again() {
    let (fake, hub, opened) = held().await;
    let second = &prompts(&opened)[1].0;
    let mut events = hub.events();
    hub.rewind(rewind(second, RewindMode::Conversation))
        .await
        .expect("rewound");

    fake.emit(
        "session.revert.committed",
        json!({"sessionID": SESSION, "to": "msg_4"}),
    );
    tokio::time::sleep(Duration::from_millis(300)).await;

    let mut replaced = 0;
    while let Ok((event, _)) = events.try_recv() {
        replaced += usize::from(matches!(event, Event::TranscriptReplaced(_)));
    }
    assert_eq!(replaced, 1);
}

#[tokio::test]
async fn another_clients_commit_replaces_the_open_transcript() {
    let (fake, hub, _) = held().await;
    let mut events = hub.events();
    fake.set_messages(SESSION, two_turns()[..3].to_vec());

    fake.emit(
        "session.revert.committed",
        json!({"sessionID": SESSION, "to": "msg_4"}),
    );

    let replaced = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok((Event::TranscriptReplaced(params), _)) = events.recv().await {
                return params.session_id;
            }
        }
    })
    .await
    .expect("a replaced notice");
    assert_eq!(replaced, SESSION);
    assert_eq!(texts(&opened(&hub, SESSION).await), ["first", "one"]);
}

#[tokio::test]
async fn a_fork_prompt_may_carry_an_upload_made_for_its_source() {
    let (fake, hub, opened) = held().await;
    let second = &prompts(&opened)[1].0;
    let link = hub
        .upload(UploadFileRequest {
            session_id: SESSION.into(),
            name: "notes.txt".into(),
            mime_type: "text/plain".into(),
            data: "aGVsbG8=".into(),
        })
        .expect("uploaded");
    let prompt: ContentBlock = serde_json::from_value(link).expect("a link");

    let reply = hub
        .fork(fork(Some(second)).with_prompt(vec![prompt]))
        .await
        .expect("forked");

    let sent = fake.prompts();
    assert_eq!(sent[0].0, new_session_id(&reply));
    assert_eq!(sent[0].1["files"][0]["name"], "notes.txt");
}

#[tokio::test]
async fn a_stage_whose_answer_was_lost_is_cleared() {
    let (fake, hub, opened) = held().await;
    let second = &prompts(&opened)[1].0;
    fake.lose_revert_answer(Some("stage"));

    let error = hub
        .rewind(rewind(second, RewindMode::Both))
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::AGENT_UNAVAILABLE);
    let actions: Vec<String> = fake
        .reverts()
        .into_iter()
        .map(|(_, action, _)| action)
        .collect();
    assert_eq!(actions, ["stage", "clear"]);
    assert_eq!(texts(&self::opened(&hub, SESSION).await), texts(&opened));
}

#[tokio::test]
async fn a_commit_whose_answer_was_lost_is_read_as_done() {
    let (fake, hub, opened) = held().await;
    let second = &prompts(&opened)[1].0;
    fake.lose_revert_answer(Some("commit"));
    let mut events = hub.events();

    let error = hub
        .rewind(rewind(second, RewindMode::Conversation))
        .await
        .expect_err("answered with an error");

    assert_eq!(error.code, error_code::AGENT_UNAVAILABLE);
    let mut replaced = 0;
    while let Ok((event, _)) = events.try_recv() {
        replaced += usize::from(matches!(event, Event::TranscriptReplaced(_)));
    }
    assert_eq!(replaced, 1);
    assert_eq!(texts(&self::opened(&hub, SESSION).await), ["first", "one"]);
}

#[tokio::test]
async fn a_revert_committed_while_the_stream_was_down_is_found_on_reconnect() {
    let (fake, hub, _) = held().await;
    let mut events = hub.events();
    fake.set_messages(SESSION, two_turns()[..3].to_vec());

    fake.drop_event_streams();

    let replaced = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok((Event::TranscriptReplaced(params), _)) = events.recv().await {
                return params.session_id;
            }
        }
    })
    .await
    .expect("a replaced notice");
    assert_eq!(replaced, SESSION);
    assert_eq!(texts(&opened(&hub, SESSION).await), ["first", "one"]);
}
