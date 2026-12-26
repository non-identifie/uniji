//! A prompt delivered as a steer through the translator, against the recorded tape.

use crate::common;

use serde_json::{Value, json};
use uniji_protocol::envelope::error_code;
use uniji_protocol::prompt::{ContentBlock, PromptDelivery, ResourceLink};
use uniji_server::backend::{Backend, Withdrawal};

use common::{
    connected, opened, prompt, prompt_and_finish, sent, steer_with, until_tool_call,
    until_turn_end, user_messages,
};

const STEER: &str = "Also include the word steered.";

/// A session at its second recorded turn: a shell call running, and the steer next.
async fn running() -> (
    uniji_hermes::testing::FakeHermes,
    std::sync::Arc<uniji_hermes::Hub>,
) {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    prompt_and_finish(&hub, "ready").await;
    (fake, hub)
}

async fn steered(hub: &uniji_hermes::Hub) -> Value {
    let mut events = hub.events();
    prompt(hub, "run a shell call").await;
    until_tool_call(&mut events).await;
    let reply = hub.steer(steer_with(STEER), Withdrawal::never()).await;
    let reply = reply.expect("steered");
    until_turn_end(&mut events).await;
    reply
}

#[tokio::test]
async fn a_steer_hermes_queues_is_recorded_in_the_running_turn() {
    let (_fake, hub) = running().await;

    let reply = steered(&hub).await;

    let entries = opened(&hub).await.transcript;
    let messages = user_messages(&entries);
    let [.., prompted, steer] = messages.as_slice() else {
        panic!("expected a prompt and a steer");
    };
    let uniji_protocol::entry::EntryBody::UserMessage(recorded) = &steer.body else {
        panic!("a user message");
    };
    assert_eq!(reply, json!({"messageId": recorded.message_id}));
    assert_eq!(steer.body.text().as_deref(), Some(STEER));
    assert_eq!(steer.turn, prompted.turn);
}

#[tokio::test]
async fn a_steer_is_sent_with_the_runtime_id() {
    let (fake, hub) = running().await;
    steered(&hub).await;

    let sent: Vec<Value> = fake
        .requests()
        .into_iter()
        .filter(|request| request["method"] == "session.steer")
        .collect();

    let [steer] = sent.as_slice() else {
        panic!("expected one steer, got {sent:?}");
    };
    assert_ne!(steer["params"]["session_id"], json!(common::session()));
    assert_eq!(steer["params"]["text"], STEER);
}

#[tokio::test]
async fn a_steer_s_link_reaches_hermes_in_its_text() {
    let (fake, hub) = running().await;
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;
    let mut steer = steer_with(STEER);
    steer
        .prompt
        .push(ContentBlock::ResourceLink(ResourceLink::new(
            "spec",
            "https://example.com/spec",
        )));

    hub.steer(steer, Withdrawal::never())
        .await
        .expect("steered");
    until_turn_end(&mut events).await;

    let requests = fake.requests();
    let sent = requests
        .iter()
        .find(|request| request["method"] == "session.steer")
        .expect("a steer");
    assert_eq!(
        sent["params"]["text"],
        format!("{STEER}\n\nspec: https://example.com/spec")
    );
    let entries = opened(&hub).await.transcript;
    let messages = user_messages(&entries);
    let recorded = &messages.last().expect("the steer").body;
    assert_eq!(common::content(recorded), common::text_and_spec(STEER));
}

fn submitted(fake: &uniji_hermes::testing::FakeHermes) -> Vec<Value> {
    fake.requests()
        .into_iter()
        .filter(|request| request["method"] == "prompt.submit")
        .map(|request| request["params"]["text"].clone())
        .collect()
}

#[tokio::test]
async fn a_steer_hermes_rejects_is_submitted_once_as_a_prompt() {
    let (fake, hub) = running().await;
    fake.answer_next(
        "session.steer",
        Ok(json!({"status": "rejected", "text": STEER})),
    );
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;
    let before = submitted(&fake).len();
    fake.answer_next("prompt.submit", Ok(json!({"status": "streaming"})));

    let (_withdraw, _queued, withdrawal) = Withdrawal::new();
    let steering = tokio::spawn({
        let hub = std::sync::Arc::clone(&hub);
        async move { hub.steer(steer_with(STEER), withdrawal).await }
    });
    common::seen(&fake, "prompt.submit", before + 1).await;

    assert_eq!(submitted(&fake)[before..], [json!(STEER)]);
    steering.abort();
}

#[tokio::test]
async fn a_redirected_steer_is_unanswered_and_records_nothing() {
    let (fake, hub) = running().await;
    fake.answer_next(
        "session.steer",
        Ok(json!({"status": "redirected", "text": STEER})),
    );
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;
    let before = user_messages(&opened(&hub).await.transcript).len();
    let sent = submitted(&fake).len();

    let error = hub
        .steer(steer_with(STEER), Withdrawal::never())
        .await
        .expect_err("Hermes may have it");

    assert_eq!(error.reason(), Some("unanswered"));
    assert_eq!(user_messages(&opened(&hub).await.transcript).len(), before);
    assert_eq!(submitted(&fake).len(), sent, "nothing is sent again");
}

#[tokio::test]
async fn a_steer_while_the_agent_builds_is_agent_unavailable() {
    let (fake, hub) = running().await;
    fake.answer_next("session.steer", Err((4010, "the agent is still building")));
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;

    let error = hub
        .steer(steer_with(STEER), Withdrawal::never())
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::AGENT_UNAVAILABLE);
}

#[tokio::test]
async fn a_steer_with_no_turn_running_is_a_prompt() {
    let (fake, hub) = running().await;
    let mut events = hub.events();

    hub.steer(steer_with("run a shell call"), Withdrawal::never())
        .await
        .expect("accepted");
    until_tool_call(&mut events).await;

    assert_eq!(submitted(&fake).last(), Some(&json!("run a shell call")));
    assert_eq!(sent(&fake, "session.steer").len(), 0);
}

#[tokio::test]
async fn a_steer_waiting_on_its_answer_holds_up_no_teardown() {
    let (fake, hub) = running().await;
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;
    fake.delay("session.steer");
    let steering = tokio::spawn({
        let hub = std::sync::Arc::clone(&hub);
        async move { hub.steer(steer_with(STEER), Withdrawal::never()).await }
    });
    common::seen(&fake, "session.steer", 1).await;
    for method in ["session.archive", "session.interrupt", "session.close"] {
        fake.answer_next(method, Ok(json!({})));
    }

    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        hub.archive(uniji_protocol::session::ArchiveSessionRequest::new(
            common::session(),
        )),
    )
    .await
    .expect("closed while the steer waits")
    .expect("closed");

    assert!(!steering.is_finished(), "the steer was answered");
    while events.try_recv().is_ok() {}
    fake.release("session.steer");
    let late = steering.await.expect("joined");

    assert_eq!(
        late.expect_err("the session is gone").code,
        error_code::AGENT_UNAVAILABLE
    );
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    while let Ok((event, _)) = events.try_recv() {
        assert!(
            !matches!(event, uniji_protocol::event::Event::TranscriptEntry(_)),
            "recorded after the close: {event:?}"
        );
    }
}

#[tokio::test]
async fn the_backend_trait_reaches_the_same_steer() {
    let (_fake, hub) = running().await;
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;

    let reply = Backend::prompt(
        hub.as_ref(),
        steer_with(STEER),
        Some(PromptDelivery::Steer),
        Withdrawal::never(),
    )
    .await;

    assert!(reply.expect("steered")["messageId"].is_string());
}

#[tokio::test]
async fn a_steer_carrying_an_upload_is_refused_before_hermes_is_asked() {
    let (fake, hub) = running().await;
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;
    let link: uniji_protocol::prompt::ContentBlock = serde_json::from_value(
        hub.upload(uniji_protocol::file::UploadFileRequest {
            session_id: common::session(),
            name: "notes.txt".into(),
            mime_type: "text/plain".into(),
            data: "aGVsbG8K".into(),
        })
        .expect("uploaded"),
    )
    .expect("a resource_link");
    let mut steer = steer_with(STEER);
    steer.prompt.push(link);

    let refused = hub
        .steer(steer, Withdrawal::never())
        .await
        .expect_err("refused");

    assert_eq!(refused.reason(), Some("unsupportedContent"));
    assert_eq!(sent(&fake, "session.steer").len(), 0);
}

#[tokio::test]
async fn a_relayed_steer_carries_the_generation_the_resume_named() {
    let (fake, hub) = common::connected_to(&common::relayed(common::TAPE, 7)).await;
    opened(&hub).await;
    prompt_and_finish(&hub, "ready").await;

    steered(&hub).await;

    assert_eq!(
        sent(&fake, "session.steer")[0]["execution_generation"],
        json!(7)
    );
}

#[tokio::test]
async fn an_in_process_steer_names_no_generation() {
    let (fake, hub) = running().await;

    steered(&hub).await;

    assert_eq!(
        sent(&fake, "session.steer")[0].get("execution_generation"),
        None
    );
}

#[tokio::test]
async fn a_steer_refused_as_stale_is_submitted_once_as_a_prompt() {
    let (fake, hub) = common::connected_to(&common::relayed(common::TAPE, 7)).await;
    opened(&hub).await;
    prompt_and_finish(&hub, "ready").await;
    fake.answer_next_error(
        "session.steer",
        json!({"code": 4001, "message": "stale_generation", "data": {"reason": "stale_generation"}}),
    );
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;
    let before = submitted(&fake).len();
    fake.answer_next("prompt.submit", Ok(json!({"status": "streaming"})));

    let steering = tokio::spawn({
        let hub = std::sync::Arc::clone(&hub);
        async move { hub.steer(steer_with(STEER), Withdrawal::never()).await }
    });
    common::seen(&fake, "prompt.submit", before + 1).await;

    assert_eq!(submitted(&fake)[before..], [json!(STEER)]);
    steering.abort();
}
