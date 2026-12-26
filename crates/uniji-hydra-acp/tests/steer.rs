//! A prompt delivered as a steer through the translator, under each of hydra's
//! `_session/steering` outcomes.

use crate::common;
use uniji_server::backend::Withdrawal;
use uniji_server::snapshot::SnapshotHold;

use std::sync::Arc;
use std::time::Duration;

use common::{call, handshaken, resumed};
use serde_json::{Value, json};
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::entry::v2;
use uniji_protocol::envelope::error_code;
use uniji_protocol::file::UploadFileRequest;
use uniji_protocol::prompt::{
    CancelSessionNotification, PromptRequest, PromptRequestExt, PromptResponse,
};
use uniji_protocol::session::{OpenSessionRequest, OpenSessionResponse};

const TOKEN: &str = "secret";
const SESSION: &str = "hydra_session_1";

async fn connected() -> (FakeHydra, Arc<Hub>) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.stall_turns(SESSION);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

async fn running(hub: &Hub) {
    hub.prompt(PromptRequest::text(SESSION, "go"))
        .await
        .expect("started");
}

async fn steer(hub: &Arc<Hub>, text: &str) -> Value {
    let mut client = handshaken(Arc::clone(hub)).await;
    resumed(&mut client, 100, SESSION).await;
    call(
        &mut client,
        1,
        "session/prompt",
        serde_json::to_value(PromptRequest::text(SESSION, text).steering()).expect("encodes"),
    )
    .await
}

fn message_id(reply: &Value) -> String {
    serde_json::from_value::<PromptResponse>(reply["result"].clone())
        .unwrap_or_else(|error| panic!("{reply}: {error}"))
        .message_id
        .to_string()
}

async fn open(hub: &Hub) -> OpenSessionResponse {
    let opened = hub
        .open_session(
            OpenSessionRequest {
                session_id: SESSION.to_string(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opens");
    serde_json::from_value(opened).expect("a session/open result")
}

/// Each user message's text, in transcript order.
async fn said(hub: &Hub) -> Vec<String> {
    open(hub)
        .await
        .transcript
        .iter()
        .filter(|entry| entry.body.session_update() == "user_message")
        .map(|entry| {
            let body = serde_json::to_value(&entry.body).expect("serialises");
            body["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|block| block["text"].as_str())
                .collect::<String>()
        })
        .collect()
}

async fn until_said(hub: &Hub, expected: &[&str]) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while said(hub).await != expected {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("never said {expected:?}"));
}

#[tokio::test]
async fn an_injected_steer_is_recorded_once_in_the_running_turn() {
    let (hydra, hub) = connected().await;
    running(&hub).await;

    let reply = steer(&hub, "also this").await;

    assert_eq!(hydra.steerings().len(), 1);
    assert_eq!(said(&hub).await, ["go", "also this"]);
    assert_eq!(message_ids(&hub).await[1], message_id(&reply));
}

fn handed_back() -> Value {
    json!({"outcome": "promptRequired", "reason": "noRunningTurn"})
}

async fn cancel(hub: &Arc<Hub>) {
    let _ = hub.cancel(CancelSessionNotification::new(SESSION)).await;
}

#[tokio::test]
async fn a_steer_hydra_hands_back_is_sent_once_as_a_prompt() {
    let (hydra, hub) = connected().await;
    running(&hub).await;
    hydra.steer_with(SESSION, handed_back());
    let (_withdraw, queued, withdrawal) = Withdrawal::new();
    let steering = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.steer(
                PromptRequest::text(SESSION, "also this").steering(),
                withdrawal,
            )
            .await
        }
    });
    queued.await.expect("hydra queues it");
    assert_eq!(said(&hub).await, ["go"]);

    cancel(&hub).await;

    let accepted: PromptResponse =
        serde_json::from_value(steering.await.expect("joins").expect("it opens a turn"))
            .expect("a prompt result");
    assert_eq!(said(&hub).await, ["go", "also this"]);
    assert_eq!(message_ids(&hub).await[1], accepted.message_id.to_string());
    assert_eq!(hydra.steerings().len(), 1);
}

#[tokio::test]
async fn a_steer_hydra_hands_back_can_be_withdrawn_while_it_waits() {
    let (hydra, hub) = connected().await;
    running(&hub).await;
    hydra.steer_with(SESSION, handed_back());
    let (withdraw, queued, withdrawal) = Withdrawal::new();
    let steering = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.steer(
                PromptRequest::text(SESSION, "also this").steering(),
                withdrawal,
            )
            .await
        }
    });
    queued.await.expect("hydra queues it");

    withdraw.send(()).expect("still waiting");

    let error = steering.await.expect("joins").expect_err("withdrawn");
    assert_eq!(error.code, error_code::REQUEST_CANCELLED);
    assert_eq!(said(&hub).await, ["go"]);
}

#[tokio::test]
async fn an_amended_steer_can_be_withdrawn_while_it_waits() {
    let (hydra, hub) = connected().await;
    running(&hub).await;
    hydra.hold_prompts(SESSION);
    hydra.steer_with(
        SESSION,
        json!({"outcome": "startedNewTurn", "enqueue": true}),
    );
    let (withdraw, queued, withdrawal) = Withdrawal::new();
    let steering = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.steer(
                PromptRequest::text(SESSION, "instead this").steering(),
                withdrawal,
            )
            .await
        }
    });
    queued.await.expect("hydra queues it");

    withdraw.send(()).expect("still waiting");

    let error = tokio::time::timeout(Duration::from_secs(5), steering)
        .await
        .expect("the withdrawal answers")
        .expect("joins")
        .expect_err("withdrawn");
    assert_eq!(error.code, error_code::REQUEST_CANCELLED);
    assert_eq!(hydra.prompt_cancels().len(), 1);
}

#[tokio::test]
async fn a_detached_new_turn_records_the_message() {
    let (hydra, hub) = connected().await;
    running(&hub).await;
    hydra.steer_with(
        SESSION,
        json!({"outcome": "startedNewTurn", "detached": true}),
    );

    let reply = steer(&hub, "also this").await;

    assert_eq!(said(&hub).await, ["go", "also this"]);
    assert_eq!(message_ids(&hub).await[1], message_id(&reply));
}

#[tokio::test]
async fn an_amended_new_turn_is_answered_with_the_message_that_opens_it() {
    let (hydra, hub) = connected().await;
    running(&hub).await;
    hydra.steer_with(
        SESSION,
        json!({"outcome": "startedNewTurn", "enqueue": true}),
    );

    let reply = steer(&hub, "instead this").await;

    assert_eq!(said(&hub).await, ["go", "instead this"]);
    assert_eq!(message_ids(&hub).await[1], message_id(&reply));
    assert_eq!(
        open(&hub).await.state,
        uniji_protocol::session::SessionState::Running
    );
}

#[tokio::test]
async fn a_failed_steer_is_agent_unavailable() {
    let (hydra, hub) = connected().await;
    running(&hub).await;
    hydra.steer_with(SESSION, json!({"outcome": "failed"}));

    let reply = steer(&hub, "also this").await;

    assert_eq!(
        reply["error"]["code"],
        error_code::AGENT_UNAVAILABLE,
        "{reply}"
    );
}

#[tokio::test]
async fn a_steer_with_no_turn_running_is_a_prompt() {
    let (hydra, hub) = connected().await;
    open(&hub).await;

    let reply = steer(&hub, "also this").await;

    assert_eq!(said(&hub).await, ["also this"]);
    assert_eq!(message_ids(&hub).await[0], message_id(&reply));
    assert_eq!(hydra.steerings(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_steer_does_not_take_a_queued_prompts_name() {
    let (hydra, hub) = connected().await;
    running(&hub).await;
    hydra.steer_with(
        SESSION,
        json!({"outcome": "startedNewTurn", "enqueue": true}),
    );

    let steered = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.steer(
                PromptRequest::text(SESSION, "instead this").steering(),
                Withdrawal::never(),
            )
            .await
        }
    });
    let queued = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { hub.prompt(PromptRequest::text(SESSION, "after")).await }
    });
    steered.await.expect("joins").expect("steered");
    until_said(&hub, &["go", "instead this"]).await;

    cancel(&hub).await;
    queued
        .await
        .expect("joins")
        .expect("the queued prompt starts");

    until_said(&hub, &["go", "instead this", "after"]).await;
}

#[tokio::test]
async fn a_steer_and_a_prompt_of_the_same_text_keep_their_own_names() {
    let (hydra, hub) = connected().await;
    running(&hub).await;
    hydra.steer_with(
        SESSION,
        json!({"outcome": "startedNewTurn", "enqueue": true, "park": true}),
    );

    let steered = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.steer(
                PromptRequest::text(SESSION, "same").steering(),
                Withdrawal::never(),
            )
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while hydra.steerings().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("hydra holds the steer");
    let queued = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { hub.prompt(PromptRequest::text(SESSION, "same")).await }
    });
    steered.await.expect("joins").expect("steered");
    until_said(&hub, &["go", "same"]).await;

    cancel(&hub).await;
    let accepted: PromptResponse = serde_json::from_value(
        tokio::time::timeout(Duration::from_secs(5), queued)
            .await
            .expect("the queued prompt starts")
            .expect("joins")
            .expect("accepted"),
    )
    .expect("a session/prompt result");

    until_said(&hub, &["go", "same", "same"]).await;
    let ids = message_ids(&hub).await;
    assert_eq!(accepted.message_id.to_string(), ids[2]);
    assert_ne!(ids[1], ids[2]);
}

#[tokio::test]
async fn output_after_an_injected_steer_follows_it() {
    let (hydra, hub) = connected().await;
    hydra.reply_with(
        SESSION,
        vec![json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "a"}})],
    );
    running(&hub).await;

    message_id(&steer(&hub, "also this").await);
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "b"}}),
    );

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let kinds: Vec<&str> = open(&hub)
                .await
                .transcript
                .iter()
                .map(|entry| entry.body.session_update())
                .collect();
            if kinds
                == [
                    "user_message",
                    "agent_message",
                    "user_message",
                    "agent_message",
                ]
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the reply after the steer is an entry of its own, below it");
}

async fn message_ids(hub: &Hub) -> Vec<String> {
    open(hub)
        .await
        .transcript
        .iter()
        .filter(|entry| entry.body.session_update() == "user_message")
        .map(|entry| {
            serde_json::to_value(&entry.body).expect("serialises")["messageId"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

fn upload(hub: &Hub) -> v2::ContentBlock {
    let answered = hub
        .upload(UploadFileRequest {
            session_id: SESSION.to_string(),
            name: "a.png".to_string(),
            mime_type: "image/png".to_string(),
            data: "iVBORw==".to_string(),
        })
        .expect("uploaded");
    serde_json::from_value(answered).expect("a content block")
}

fn image() -> Value {
    json!({"type": "image", "data": "iVBORw==", "mimeType": "image/png"})
}

/// Each user message's block types, in transcript order.
async fn block_types(hub: &Hub) -> Vec<Vec<String>> {
    open(hub)
        .await
        .transcript
        .iter()
        .filter(|entry| entry.body.session_update() == "user_message")
        .map(|entry| {
            let body = serde_json::to_value(&entry.body).expect("serialises");
            body["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|block| block["type"].as_str().map(ToString::to_string))
                .collect()
        })
        .collect()
}

async fn steer_upload(hub: &Hub, text: &str) -> Result<Value, uniji_protocol::envelope::RpcError> {
    let link = upload(hub);
    let text = PromptRequest::text(SESSION, text).prompt[0].clone();
    hub.steer(
        PromptRequest::new(SESSION, vec![text, link]).steering(),
        Withdrawal::never(),
    )
    .await
}

#[tokio::test]
async fn an_injected_steer_sends_its_upload_inline_and_records_the_link() {
    let (hydra, hub) = connected().await;
    running(&hub).await;

    steer_upload(&hub, "also this").await.expect("steered");

    assert_eq!(hydra.steerings()[0]["prompt"][1], image());
    until_said(&hub, &["go", "also this"]).await;
    assert_eq!(block_types(&hub).await[1], ["text", "resource_link"]);
}

#[tokio::test]
async fn an_amended_steer_records_the_link_not_the_image() {
    let (hydra, hub) = connected().await;
    running(&hub).await;
    hydra.steer_with(
        SESSION,
        json!({"outcome": "startedNewTurn", "enqueue": true}),
    );

    steer_upload(&hub, "instead this").await.expect("steered");

    until_said(&hub, &["go", "instead this"]).await;
    assert_eq!(block_types(&hub).await[1], ["text", "resource_link"]);
}

#[tokio::test]
async fn a_prompt_with_an_upload_queued_under_a_steer_keeps_its_own_name() {
    let (hydra, hub) = connected().await;
    running(&hub).await;
    hydra.steer_with(
        SESSION,
        json!({"outcome": "injected", "park": true, "late": true}),
    );
    let link = upload(&hub);

    let steered = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.steer(
                PromptRequest::text(SESSION, "steer").steering(),
                Withdrawal::never(),
            )
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while hydra.steerings().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("hydra holds the steer");
    let queued = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { hub.prompt(PromptRequest::new(SESSION, vec![link])).await }
    });
    steered.await.expect("joins").expect("steered");

    cancel(&hub).await;
    let accepted: PromptResponse = serde_json::from_value(
        tokio::time::timeout(Duration::from_secs(5), queued)
            .await
            .expect("the queued prompt starts")
            .expect("joins")
            .expect("accepted"),
    )
    .expect("a session/prompt result");

    let ids = message_ids(&hub).await;
    assert_eq!(ids.last(), Some(&accepted.message_id.to_string()));
    assert_eq!(
        block_types(&hub).await.last().map(Vec::as_slice),
        Some(&["resource_link".to_string()][..])
    );
}

#[tokio::test]
async fn a_steer_hydra_hands_back_keeps_its_upload() {
    let (hydra, hub) = connected().await;
    running(&hub).await;
    hydra.steer_with(SESSION, handed_back());
    let steering = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { steer_upload(&hub, "also this").await }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while hydra.steerings().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("hydra hears the steer");
    tokio::time::sleep(Duration::from_millis(50)).await;

    cancel(&hub).await;

    steering.await.expect("joins").expect("it opens a turn");
    assert_eq!(block_types(&hub).await[1], ["text", "resource_link"]);
}
