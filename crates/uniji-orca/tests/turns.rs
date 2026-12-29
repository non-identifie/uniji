//! Writes to a session: a prompt by `agentSession.send`, its images uploaded first; a cancel; a
//! new session by `agentSession.create`.

use std::sync::Arc;
use std::time::Duration;

use uniji_orca::testing::{FakeOrca, STORE_ROOT};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{
    CancelSessionNotification, ContentBlock, ImageContent, PromptDelivery, PromptRequest,
    PromptResponse, ResourceLink,
};
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse};
use uniji_protocol::session_options::SessionOptionsRequest;
use uniji_server::backend::{Backend as _, Withdrawal};
use uniji_server::features::Advertises as _;

use crate::common::{connected, eventually, heard, message, opened, session_id, turn, until_read};

const PNG: &str = "iVBORw0KGgo=";

async fn prompted(hub: &uniji_orca::Hub, prompt: Vec<ContentBlock>) -> PromptResponse {
    let reply = hub
        .prompt(
            PromptRequest::new(session_id(), prompt),
            None,
            Withdrawal::never(),
        )
        .await
        .expect("sent");
    serde_json::from_value(reply).expect("a prompt response")
}

#[tokio::test]
async fn a_prompt_goes_out_by_send_with_its_image_uploaded() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Earlier")]);
    fake.echo_sends();
    let hub = connected(&fake).await;
    opened(&hub).await;

    let answered = prompted(
        &hub,
        vec![
            ContentBlock::from("What is this?"),
            ContentBlock::Image(ImageContent::new(PNG, "image/png")),
        ],
    )
    .await;

    let [start] = fake
        .requests("agentSessionAttachment.uploadStart")
        .try_into()
        .unwrap();
    assert_eq!(start["sessionId"], session_id());
    assert_eq!(start["name"], "image.png");
    assert_eq!(start["byteLength"], 8);
    let [chunk] = fake
        .requests("agentSessionAttachment.uploadAppend")
        .try_into()
        .unwrap();
    assert_eq!(chunk["offset"], 0);
    assert_eq!(chunk["contentBase64"], PNG);
    assert_eq!(
        fake.requests("agentSessionAttachment.uploadCommit").len(),
        1
    );
    let [send] = fake.requests("agentSession.send").try_into().unwrap();
    assert_eq!(
        send["body"],
        serde_json::json!({"kind": "message", "role": "user", "blocks": [
            {"type": "text", "text": "What is this?"},
            {"type": "image-ref", "path": format!(
                "{STORE_ROOT}/00000000-0000-4000-8000-000000000001/image.png")},
        ]})
    );
    assert_eq!(send["delivery"], "queue-if-active");
    let envelope = &send["envelope"];
    assert_eq!(envelope["sessionId"], session_id());
    assert_eq!(envelope["expectedRuntimeFence"], 1);
    assert_eq!(envelope["payloadFingerprint"].as_str().unwrap().len(), 64);
    assert_eq!(
        answered.message_id.to_string(),
        format!("orca:{}", envelope["clientOperationId"].as_str().unwrap())
    );
    let read = until_read(
        &hub,
        &[
            ("user_message", "Earlier"),
            ("user_message", "What is this?"),
        ],
    )
    .await;
    let echoed = serde_json::to_value(&read.transcript[1].body).unwrap();
    assert_eq!(
        echoed["messageId"],
        answered.message_id.to_string(),
        "the answer names the entry the message is recorded as"
    );
}

#[tokio::test]
async fn a_running_turn_is_cancelled_by_cancel() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Earlier")]);
    fake.echo_sends();
    let hub = connected(&fake).await;
    opened(&hub).await;

    let refused = hub
        .cancel(CancelSessionNotification::new(session_id()))
        .await
        .expect_err("no turn runs yet");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::RpcError::no_turn_running("s").code
    );

    prompted(&hub, vec![ContentBlock::from("Go")]).await;
    let operation = fake.requests("agentSession.send")[0]["envelope"]["clientOperationId"]
        .as_str()
        .unwrap()
        .to_string();
    eventually(
        async || {
            hub.cancel(CancelSessionNotification::new(session_id()))
                .await
        },
        Result::is_ok,
    )
    .await
    .unwrap();

    let [cancel] = fake.requests("agentSession.cancel").try_into().unwrap();
    assert_eq!(cancel["turnId"], format!("t-{operation}"));
    assert_eq!(cancel["envelope"]["expectedRuntimeFence"], 1);
}

#[tokio::test]
async fn a_new_session_is_created_in_the_chosen_workspace() {
    let fake = FakeOrca::start().await;
    let hub = connected(&fake).await;
    let workspace = std::env::temp_dir().canonicalize().unwrap();

    let reply = hub
        .new_session(
            NewSessionRequest {
                cwd: Some(workspace.clone()),
                ..NewSessionRequest::default()
            }
            .with_adapter(Some("codex".to_string())),
        )
        .await
        .expect("created");

    let created: NewSessionResponse = serde_json::from_value(reply).unwrap();
    let [create] = fake.requests("agentSession.create").try_into().unwrap();
    assert_eq!(create["worktree"], format!("path:{}", workspace.display()));
    assert_eq!(create["agent"], "codex");
    assert_eq!(
        create["envelope"]["expectedRuntimeFence"],
        serde_json::Value::Null
    );
    assert_eq!(
        create["envelope"]["sessionId"],
        created.session_id.to_string()
    );
    hub.known_session(&created.session_id.to_string())
        .await
        .expect("the new session is known before the list names it");
}

#[tokio::test]
async fn a_new_session_needs_a_workspace() {
    let fake = FakeOrca::start().await;
    let hub = connected(&fake).await;

    let refused = hub
        .new_session(NewSessionRequest::default())
        .await
        .expect_err("no cwd");

    assert!(refused.message.contains("cwd"), "{refused:?}");
    assert_eq!(
        fake.requests("agentSession.create"),
        Vec::<serde_json::Value>::new()
    );
}

fn steering(mode: &str) -> serde_json::Value {
    serde_json::json!({"models": [], "current": {}, "steering": mode})
}

/// A hub following a chat whose options answer `mode`, its first turn running.
async fn running_turn(mode: &str) -> (FakeOrca, Arc<uniji_orca::Hub>) {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Earlier")]);
    fake.options(&session_id(), steering(mode));
    let hub = connected(&fake).await;
    opened(&hub).await;
    fake.write(
        &session_id(),
        vec![message("u1", "user", "Go"), turn("t0", "running")],
    );
    until_read(&hub, &[("user_message", "Earlier"), ("user_message", "Go")]).await;
    (fake, hub)
}

async fn steer(hub: &uniji_orca::Hub, text: &str) -> uniji_server::backend::Reply {
    hub.prompt(
        PromptRequest::new(session_id(), vec![ContentBlock::from(text)]),
        Some(PromptDelivery::Steer),
        Withdrawal::never(),
    )
    .await
}

async fn offers_steer(hub: &uniji_orca::Hub) -> bool {
    let listed = hub.sessions().await.expect("lists").sessions;
    listed
        .iter()
        .find(|row| row.id == session_id())
        .expect("listed")
        .uniji
        .capabilities
        .steer
        .is_some()
}

fn image_only() -> Vec<ContentBlock> {
    vec![ContentBlock::Image(ImageContent::new(PNG, "image/png"))]
}

#[tokio::test]
async fn an_image_only_prompt_sent_idle_is_answered_once_journaled() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Earlier")]);
    fake.echo_sends();
    let hub = connected(&fake).await;
    opened(&hub).await;

    let answered = tokio::time::timeout(Duration::from_secs(5), prompted(&hub, image_only()))
        .await
        .expect("answered without waiting out the record wait");

    let read = until_read(&hub, &[("user_message", "Earlier"), ("user_message", "")]).await;
    let recorded = serde_json::to_value(&read.transcript[1].body).unwrap();
    assert_eq!(recorded["messageId"], answered.message_id.to_string());
}

#[tokio::test]
async fn an_image_only_prompt_sent_during_a_turn_is_answered_once_journaled() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Earlier")]);
    fake.queue_sends();
    let hub = connected(&fake).await;
    opened(&hub).await;
    let (_withdraw, queued, withdrawal) = Withdrawal::new();
    let answer = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.prompt(
                PromptRequest::new(session_id(), image_only()),
                None,
                withdrawal,
            )
            .await
        }
    });
    queued.await.expect("Orca queued it");

    fake.dispatch_queued(&session_id());

    tokio::time::timeout(Duration::from_secs(5), answer)
        .await
        .expect("answered in time")
        .unwrap()
        .expect("inserted");
}

#[tokio::test]
async fn a_link_reaches_the_agent_as_its_name_and_address() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Earlier")]);
    fake.echo_sends();
    let hub = connected(&fake).await;
    opened(&hub).await;

    prompted(
        &hub,
        vec![
            ContentBlock::from("Read this"),
            ContentBlock::ResourceLink(ResourceLink::new("spec", "https://example.com/spec")),
        ],
    )
    .await;

    let [send] = fake.requests("agentSession.send").try_into().unwrap();
    assert_eq!(
        send["body"]["blocks"],
        serde_json::json!([{"type": "text",
            "text": "Read this\n\nspec: https://example.com/spec"}])
    );
}

/// A prompt sent while Orca queues sends, answered on its own task, and the signal that it queued.
fn queued_prompt(
    hub: &Arc<uniji_orca::Hub>,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
    tokio::task::JoinHandle<uniji_server::backend::Reply>,
) {
    let (withdraw, queued, withdrawal) = Withdrawal::new();
    let hub = Arc::clone(hub);
    let answer = tokio::spawn(async move {
        hub.prompt(
            PromptRequest::new(session_id(), vec![ContentBlock::from("Next")]),
            None,
            withdrawal,
        )
        .await
    });
    (withdraw, queued, answer)
}

#[tokio::test]
async fn a_queued_prompt_is_answered_once_its_message_is_journaled() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Earlier")]);
    fake.queue_sends();
    let hub = connected(&fake).await;
    opened(&hub).await;

    let (_withdraw, queued, answer) = queued_prompt(&hub);
    queued.await.expect("Orca queued it");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!answer.is_finished(), "answered before it was inserted");

    fake.dispatch_queued(&session_id());
    let answered: PromptResponse = serde_json::from_value(
        tokio::time::timeout(Duration::from_secs(5), answer)
            .await
            .expect("answered in time")
            .unwrap()
            .expect("inserted"),
    )
    .unwrap();
    let operation = fake.requests("agentSession.send")[0]["envelope"]["clientOperationId"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        answered.message_id.to_string(),
        format!("orca:sent-{operation}")
    );
}

#[tokio::test]
async fn a_withdrawn_queued_prompt_deletes_its_card() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Earlier")]);
    fake.queue_sends();
    let hub = connected(&fake).await;
    opened(&hub).await;

    let (withdraw, queued, answer) = queued_prompt(&hub);
    queued.await.expect("Orca queued it");
    withdraw.send(()).unwrap();

    let refused = answer.await.unwrap().expect_err("withdrawn");
    assert_eq!(refused.code, RpcError::request_cancelled("").code);
    let operation = fake.requests("agentSession.send")[0]["envelope"]["clientOperationId"].clone();
    let [delete] = fake
        .requests("agentSession.queuedMessageDelete")
        .try_into()
        .unwrap();
    assert_eq!(delete["messageId"], operation);
}

#[tokio::test]
async fn a_cancel_with_no_turn_running_withdraws_the_first_queued_prompt() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Earlier")]);
    fake.queue_sends();
    let hub = connected(&fake).await;
    opened(&hub).await;

    let (_withdraw, queued, answer) = queued_prompt(&hub);
    queued.await.expect("Orca queued it");
    hub.cancel(CancelSessionNotification::new(session_id()))
        .await
        .expect("withdraws the queued prompt");

    let refused = answer.await.unwrap().expect_err("withdrawn");
    assert_eq!(refused.code, RpcError::request_cancelled("").code);
    assert_eq!(
        fake.requests("agentSession.cancel"),
        Vec::<serde_json::Value>::new()
    );
}

#[tokio::test]
async fn a_steer_into_a_running_turn_is_refused_where_the_chat_queues() {
    let (fake, hub) = running_turn("queue").await;
    assert!(!offers_steer(&hub).await);

    let refused = steer(&hub, "Also this")
        .await
        .expect_err("this chat queues");

    assert_eq!(refused.reason(), Some("steeringUnsupported"));
    assert_eq!(
        fake.requests("agentSession.send"),
        Vec::<serde_json::Value>::new()
    );
}

#[tokio::test]
async fn a_steer_orca_queues_on_a_chat_that_cannot_take_it_is_refused() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Earlier")]);
    fake.options(&session_id(), steering("queue"));
    fake.queue_sends();
    let hub = connected(&fake).await;
    opened(&hub).await;

    let refused = steer(&hub, "Also this")
        .await
        .expect_err("a turn this has not read yet");

    assert_eq!(refused.reason(), Some("steeringUnsupported"));
    assert_eq!(
        fake.requests("agentSession.queuedMessageSend"),
        Vec::<serde_json::Value>::new()
    );
    assert_eq!(fake.requests("agentSession.queuedMessageDelete").len(), 1);
    assert_eq!(fake.queued(&session_id()), 0);
}

#[tokio::test]
async fn a_steer_into_the_turn_is_never_reported_queued() {
    let (fake, hub) = running_turn("inject").await;
    fake.queue_sends();
    let (_withdraw, queued, withdrawal) = Withdrawal::new();

    hub.prompt(
        PromptRequest::new(session_id(), vec![ContentBlock::from("Also this")]),
        Some(PromptDelivery::Steer),
        withdrawal,
    )
    .await
    .expect("steered");

    assert!(queued.await.is_err(), "the session's next request waited");
}

#[tokio::test]
async fn a_row_offers_steer_where_its_chat_injects() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Earlier")]);
    fake.options(&session_id(), steering("inject"));
    let hub = connected(&fake).await;
    assert!(!offers_steer(&hub).await, "nothing has read its options");
    let mut events = hub.greet().await;

    opened(&hub).await;

    heard(&mut events, |event| {
        matches!(event, Event::SessionChanged(changed)
            if changed.session.uniji.capabilities.steer.is_some())
    })
    .await;
    assert!(offers_steer(&hub).await);

    fake.options(&session_id(), steering("queue"));
    hub.session_options(SessionOptionsRequest {
        session_id: Some(session_id()),
        ..SessionOptionsRequest::default()
    })
    .await
    .expect("read again");
    assert!(!offers_steer(&hub).await);
}

#[tokio::test]
async fn a_steer_reaches_the_running_turn() {
    let (fake, hub) = running_turn("inject").await;
    fake.queue_sends();

    let reply = steer(&hub, "Also this").await.expect("steered");

    let answered: PromptResponse = serde_json::from_value(reply).unwrap();
    let [steered] = fake
        .requests("agentSession.queuedMessageSend")
        .try_into()
        .unwrap();
    let card = &fake.requests("agentSession.send")[0]["envelope"]["clientOperationId"];
    assert_eq!(&steered["messageId"], card);
    assert_eq!(
        answered.message_id.to_string(),
        format!(
            "orca:{}",
            steered["envelope"]["clientOperationId"].as_str().unwrap()
        )
    );
    let read = until_read(
        &hub,
        &[
            ("user_message", "Earlier"),
            ("user_message", "Go"),
            ("user_message", "Also this"),
        ],
    )
    .await;
    let recorded = serde_json::to_value(&read.transcript[2].body).unwrap();
    assert_eq!(recorded["messageId"], answered.message_id.to_string());
    assert_eq!(fake.queued(&session_id()), 0);
}

#[tokio::test]
async fn a_refused_steer_deletes_its_card_and_answers_the_refusal() {
    let (fake, hub) = running_turn("inject").await;
    fake.queue_sends();
    fake.refuse_queued_sends("Answer the pending request before sending this message.");

    let refused = steer(&hub, "Also this").await.expect_err("refused");

    assert_eq!(refused.reason(), Some("agentFailed"));
    assert!(
        refused.message.contains("Answer the pending request"),
        "{refused:?}"
    );
    let [delete] = fake
        .requests("agentSession.queuedMessageDelete")
        .try_into()
        .unwrap();
    assert_eq!(
        delete["messageId"],
        fake.requests("agentSession.send")[0]["envelope"]["clientOperationId"]
    );
    assert_eq!(fake.queued(&session_id()), 0);
}

#[tokio::test]
async fn a_turn_ending_between_the_two_writes_of_a_steer_runs_it_next() {
    let (fake, hub) = running_turn("inject").await;
    fake.queue_sends();
    fake.end_turn_before_queued_send(vec![turn("t0", "completed")]);

    let reply = steer(&hub, "Also this").await.expect("sent once");

    let answered: PromptResponse = serde_json::from_value(reply).unwrap();
    let card = fake.requests("agentSession.send")[0]["envelope"]["clientOperationId"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(answered.message_id.to_string(), format!("orca:sent-{card}"));
    until_read(
        &hub,
        &[
            ("user_message", "Earlier"),
            ("user_message", "Go"),
            ("_sh.uniji/turn_end", "end_turn"),
            ("user_message", "Also this"),
        ],
    )
    .await;
    assert_eq!(
        fake.requests("agentSession.queuedMessageDelete"),
        Vec::<serde_json::Value>::new()
    );
}

#[tokio::test]
async fn a_queued_prompt_still_runs_after_the_turn_before_it_is_stopped() {
    let (fake, hub) = running_turn("queue").await;
    fake.queue_sends();
    let (_withdraw, queued, answer) = queued_prompt(&hub);
    queued.await.expect("Orca queued it");

    hub.cancel(CancelSessionNotification::new(session_id()))
        .await
        .expect("stopped");

    let answered: PromptResponse = serde_json::from_value(
        tokio::time::timeout(Duration::from_secs(5), answer)
            .await
            .expect("the paused queue is resumed")
            .unwrap()
            .expect("inserted"),
    )
    .unwrap();
    assert_eq!(fake.requests("agentSession.queuedMessagesResume").len(), 1);
    let card = fake.requests("agentSession.send")[0]["envelope"]["clientOperationId"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(answered.message_id.to_string(), format!("orca:sent-{card}"));
}

#[tokio::test]
async fn a_queue_paused_while_the_socket_was_down_is_resumed() {
    let (fake, hub) = running_turn("queue").await;
    fake.queue_sends();
    let (_withdraw, queued, answer) = queued_prompt(&hub);
    queued.await.expect("Orca queued it");

    fake.drop_connections();
    fake.pause_queue(&session_id());

    tokio::time::timeout(Duration::from_secs(10), answer)
        .await
        .expect("resumed after the resubscribe")
        .unwrap()
        .expect("inserted");
}
