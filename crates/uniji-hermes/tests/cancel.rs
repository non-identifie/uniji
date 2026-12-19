//! `session/cancel` and `$/cancel_request` through the translator, against the recorded tape.

use crate::common;

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_server::backend::Withdrawal;

use common::{
    TAPE, cancel_params, connected, interruptible, opened, prompt, prompt_and_finish, session,
    tape_without, until, until_tool_call, until_turn_end,
};

#[tokio::test]
async fn cancel_sends_interrupt_and_the_turn_ends_cancelled() {
    let (fake, hub) = interruptible(TAPE).await;
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;

    hub.cancel(cancel_params()).await.expect("accepted");
    let ended = until(&mut events, |event| event.turn_end()?.stop_reason.clone()).await;

    assert_eq!(ended, "cancelled");
    let interrupt = fake
        .requests()
        .into_iter()
        .find(|request| request["method"] == "session.interrupt")
        .expect("an interrupt");
    assert_ne!(interrupt["params"]["session_id"], json!(common::session()));
}

#[tokio::test]
async fn a_call_still_running_when_interrupted_is_cancelled() {
    let (_fake, hub) = interruptible(&tape_without("tool.complete")).await;
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;

    hub.cancel(cancel_params()).await.expect("accepted");
    until_turn_end(&mut events).await;

    let entries = opened(&hub).await.transcript;
    let status = entries.iter().find_map(|entry| match &entry.body {
        EntryBody::ToolCallUpdate(call) => call.status.value().cloned(),
        _ => None,
    });
    assert_eq!(status, Some(v2::ToolCallStatus::Cancelled));
}

#[tokio::test]
async fn an_interrupt_hermes_declines_changes_nothing() {
    let (fake, hub) = interruptible(TAPE).await;
    fake.answer_next(
        "session.interrupt",
        Ok(json!({"status": "not_interrupted"})),
    );
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;

    hub.cancel(cancel_params()).await.expect("accepted");

    let ended = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        until_turn_end(&mut events),
    )
    .await;
    assert!(ended.is_err(), "the turn ended");
    assert_eq!(
        opened(&hub).await.state,
        uniji_protocol::session::SessionState::Running
    );
}

#[tokio::test]
async fn cancel_on_an_idle_session_is_refused_and_not_sent() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    prompt_and_finish(&hub, "ready").await;

    let error = hub.cancel(cancel_params()).await.expect_err("refused");

    assert_eq!(error.code, error_code::NO_TURN_RUNNING);
    assert!(
        fake.requests()
            .iter()
            .all(|request| request["method"] != "session.interrupt")
    );
}

#[tokio::test]
async fn a_prompt_hermes_drops_with_the_interrupted_turn_is_answered_cancelled() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.hold_events();
    hub.prompt(PromptRequest::text(session(), "first"), Withdrawal::never())
        .await
        .expect("accepted");
    let (_withdraw, queued, withdrawal) = Withdrawal::new();
    let second = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            hub.prompt(PromptRequest::text(session(), "second"), withdrawal)
                .await
        })
    };
    queued.await.expect("queued behind the first");
    tokio::time::sleep(Duration::from_millis(50)).await;
    fake.answer_next("session.interrupt", Ok(json!({"status": "interrupted"})));

    hub.cancel(cancel_params()).await.expect("accepted");

    let dropped = tokio::time::timeout(Duration::from_secs(5), second)
        .await
        .expect("the dropped prompt is answered")
        .expect("joined")
        .expect_err("Hermes dropped it");
    assert_eq!(dropped.code, error_code::REQUEST_CANCELLED);
}

#[tokio::test]
async fn a_cancel_request_on_a_queued_prompt_sends_nothing_and_the_prompt_stays_queued() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.hold_events();
    hub.prompt(PromptRequest::text(session(), "first"), Withdrawal::never())
        .await
        .expect("accepted");
    let (withdraw, queued, withdrawal) = Withdrawal::new();
    let second = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            hub.prompt(PromptRequest::text(session(), "second"), withdrawal)
                .await
        })
    };
    queued.await.expect("queued behind the first");
    let sent = fake.requests().len();

    let _ = withdraw.send(());
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert!(!second.is_finished(), "the queued prompt was answered");
    assert_eq!(fake.requests().len(), sent, "a call went to Hermes");
    second.abort();
}

fn interrupts(fake: &uniji_hermes::testing::FakeHermes) -> Vec<serde_json::Value> {
    fake.requests()
        .into_iter()
        .filter(|request| request["method"] == "session.interrupt")
        .map(|request| request["params"].clone())
        .collect()
}

async fn cancelled_mid_call(hub: &uniji_hermes::Hub) -> Result<serde_json::Value, RpcError> {
    let mut events = hub.events();
    prompt(hub, "run a shell call").await;
    until_tool_call(&mut events).await;
    hub.cancel(cancel_params()).await
}

#[tokio::test]
async fn a_relayed_cancel_carries_the_generation_the_resume_named() {
    let (fake, hub) = interruptible(&common::relayed(TAPE, 7)).await;

    cancelled_mid_call(&hub).await.expect("accepted");

    assert_eq!(interrupts(&fake)[0]["execution_generation"], json!(7));
}

#[tokio::test]
async fn a_cancel_carries_the_generation_hermes_last_announced() {
    let (fake, hub) = interruptible(&common::relayed(TAPE, 7)).await;
    fake.push(common::event_frame(
        "session.info",
        &json!({"execution_generation": 8, "running": false}),
        1,
    ));

    cancelled_mid_call(&hub).await.expect("accepted");

    assert_eq!(interrupts(&fake)[0]["execution_generation"], json!(8));
}

#[tokio::test]
async fn an_in_process_cancel_names_no_generation() {
    let (fake, hub) = interruptible(TAPE).await;

    cancelled_mid_call(&hub).await.expect("accepted");

    assert_eq!(interrupts(&fake)[0].get("execution_generation"), None);
}

#[tokio::test]
async fn an_interrupt_refused_for_another_reason_is_not_a_session_gone() {
    let (fake, hub) = interruptible(&common::relayed(TAPE, 7)).await;
    fake.answer_next_error(
        "session.interrupt",
        json!({"code": 4001, "message": "stale_generation", "data": {"reason": "stale_generation"}}),
    );

    let error = cancelled_mid_call(&hub).await.expect_err("refused");

    assert_ne!(error, RpcError::unknown_session(&common::session()));
    assert_eq!(
        opened(&hub).await.state,
        uniji_protocol::session::SessionState::Running
    );
}

#[tokio::test]
async fn an_interrupt_refused_as_not_found_is_a_session_gone() {
    for error in [
        json!({"code": 4001, "message": "session not found"}),
        json!({"code": 4001, "message": "not_found", "data": {"reason": "not_found"}}),
    ] {
        let (fake, hub) = interruptible(TAPE).await;
        fake.answer_next_error("session.interrupt", error.clone());

        let refused = cancelled_mid_call(&hub).await.expect_err("refused");

        assert_eq!(
            refused,
            RpcError::unknown_session(&common::session()),
            "{error}"
        );
    }
}

#[tokio::test]
async fn a_cancel_carries_the_generation_stamped_on_a_turns_frame() {
    let (fake, hub) = interruptible(&common::relayed(TAPE, 7)).await;
    let mut stamped = common::event_frame("status.update", &json!({"kind": "status"}), 1);
    stamped["params"]["execution_generation"] = json!(9);
    stamped["params"]
        .as_object_mut()
        .expect("params")
        .remove("seq");
    fake.push(stamped);

    cancelled_mid_call(&hub).await.expect("accepted");

    assert_eq!(interrupts(&fake)[0]["execution_generation"], json!(9));
}

#[tokio::test]
async fn an_older_generation_heard_late_does_not_replace_a_newer_one() {
    let (fake, hub) = interruptible(&common::relayed(TAPE, 7)).await;
    fake.push(common::event_frame(
        "session.info",
        &json!({"execution_generation": 5, "running": false}),
        1,
    ));

    cancelled_mid_call(&hub).await.expect("accepted");

    assert_eq!(interrupts(&fake)[0]["execution_generation"], json!(7));
}
