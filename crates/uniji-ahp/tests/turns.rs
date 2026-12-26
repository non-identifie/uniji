//! A prompt starts a turn on the host, a steer reaches a running one, a cancel stops it.

use std::sync::Arc;

use serde_json::{Value, json};
use tokio::task::JoinHandle;
use uniji_ahp::Hub;
use uniji_ahp::testing::FakeHost;
use uniji_protocol::prompt::{CancelSessionNotification, PromptDelivery, PromptRequest};
use uniji_server::backend::{Backend, Reply, Withdrawal};

use crate::common::{CHAT, SESSION, chat_state, host_with_chat, message, open, opened, said};

fn running() -> Value {
    json!({
        "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Work"),
        "responseParts": []
    })
}

fn prompt(text: &str) -> PromptRequest {
    serde_json::from_value(json!({
        "sessionId": SESSION,
        "prompt": [{ "type": "text", "text": text }],
    }))
    .expect("a prompt")
}

fn steer(hub: &Arc<Hub>) -> JoinHandle<Reply> {
    let hub = Arc::clone(hub);
    tokio::spawn(async move {
        Backend::prompt(
            hub.as_ref(),
            prompt("Also this"),
            Some(PromptDelivery::Steer),
            Withdrawal::never(),
        )
        .await
    })
}

async fn echo(host: &FakeHost, seq: u64, action: Value) {
    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": seq, "action": action }),
    )
    .await;
}

#[tokio::test]
async fn a_prompt_starts_a_turn_and_is_answered_once_the_host_records_its_message() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null));
    let hub = opened(&host).await;

    let prompting = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            Backend::prompt(hub.as_ref(), prompt("Hello"), None, Withdrawal::never()).await
        })
    };
    let started = host
        .dispatched("chat/turnStarted")
        .await
        .expect("a turn started");
    assert_eq!(started["channel"], CHAT);
    assert_eq!(started["action"]["message"]["text"], "Hello");
    echo(&host, 1, started["action"].clone()).await;

    let answered = prompting.await.expect("joined").expect("answered");
    assert!(answered["messageId"].is_string(), "{answered:#}");
    let now = open(&hub).await;
    assert_eq!(said(&now, "user_message"), ["Hello"]);
    assert_eq!(now["state"], "running");

    let turn = started["action"]["turnId"].clone();
    echo(
        &host,
        2,
        json!({ "type": "chat/turnComplete", "turnId": turn, "duration": 5 }),
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(open(&hub).await["state"], "idle");
}

#[tokio::test]
async fn a_steer_joins_the_running_turn() {
    let host = host_with_chat(chat_state(&json!([]), &running()));
    let hub = opened(&host).await;

    let steering = steer(&hub);
    let set = host
        .dispatched("chat/pendingMessageSet")
        .await
        .expect("a steer");
    assert_eq!(set["action"]["kind"], "steering");
    assert_eq!(set["action"]["message"]["text"], "Also this");
    echo(&host, 1, set["action"].clone()).await;

    steering.await.expect("joined").expect("answered");
    assert_eq!(
        said(&open(&hub).await, "user_message"),
        ["Work", "Also this"]
    );
}

#[tokio::test]
async fn a_prompt_while_a_turn_runs_queues_on_the_host_and_is_answered_when_its_turn_starts() {
    let host = host_with_chat(chat_state(&json!([]), &running()));
    let hub = opened(&host).await;
    let (_withdraw, signal, withdrawal) = Withdrawal::new();

    let prompting = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            Backend::prompt(hub.as_ref(), prompt("Next"), None, withdrawal).await
        })
    };
    let set = host
        .dispatched("chat/pendingMessageSet")
        .await
        .expect("a queued message");
    assert_eq!(set["action"]["kind"], "queued");
    assert_eq!(set["action"]["message"]["text"], "Next");
    tokio::time::timeout(std::time::Duration::from_secs(2), signal)
        .await
        .expect("signalled in time")
        .expect("signalled queued");
    echo(&host, 1, set["action"].clone()).await;
    echo(
        &host,
        2,
        json!({ "type": "chat/turnComplete", "turnId": "t1", "duration": 5 }),
    )
    .await;
    echo(
        &host,
        3,
        json!({
            "type": "chat/turnStarted", "turnId": "t2", "startedAt": "2026-12-11T10:01:00Z",
            "message": message("Next"), "queuedMessageId": set["action"]["id"]
        }),
    )
    .await;

    let answered = tokio::time::timeout(std::time::Duration::from_secs(2), prompting)
        .await
        .expect("answered in time")
        .expect("joined");
    assert!(answered.is_ok(), "{answered:?}");
    assert_eq!(said(&open(&hub).await, "user_message"), ["Work", "Next"]);
}

#[tokio::test]
async fn a_withdrawn_queued_prompt_is_removed_from_the_host_and_answered_cancelled() {
    let host = host_with_chat(chat_state(&json!([]), &running()));
    let hub = opened(&host).await;
    let (withdraw, _signal, withdrawal) = Withdrawal::new();

    let prompting = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            Backend::prompt(hub.as_ref(), prompt("Next"), None, withdrawal).await
        })
    };
    let set = host
        .dispatched("chat/pendingMessageSet")
        .await
        .expect("a queued message");
    let _ = withdraw.send(());

    let answered = tokio::time::timeout(std::time::Duration::from_secs(2), prompting)
        .await
        .expect("answered in time")
        .expect("joined");
    assert_eq!(
        answered.expect_err("cancelled").code,
        uniji_protocol::envelope::error_code::REQUEST_CANCELLED
    );
    let removed = host
        .dispatched("chat/pendingMessageRemoved")
        .await
        .expect("removed");
    assert_eq!(removed["action"]["kind"], "queued");
    assert_eq!(removed["action"]["id"], set["action"]["id"]);
}

#[tokio::test]
async fn a_cancel_with_no_turn_running_withdraws_the_prompt_queued_first() {
    let host = host_with_chat(chat_state(&json!([]), &running()));
    let hub = opened(&host).await;

    let prompting = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            Backend::prompt(hub.as_ref(), prompt("Next"), None, Withdrawal::never()).await
        })
    };
    let set = host
        .dispatched("chat/pendingMessageSet")
        .await
        .expect("a queued message");
    echo(&host, 1, set["action"].clone()).await;
    echo(
        &host,
        2,
        json!({ "type": "chat/turnCancelled", "turnId": "t1", "duration": 5 }),
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    Backend::cancel(
        hub.as_ref(),
        CancelSessionNotification::new(SESSION.to_string()),
    )
    .await
    .expect("cancelled");

    let answered = tokio::time::timeout(std::time::Duration::from_secs(2), prompting)
        .await
        .expect("answered in time")
        .expect("joined");
    assert_eq!(
        answered.expect_err("cancelled").code,
        uniji_protocol::envelope::error_code::REQUEST_CANCELLED
    );
    let removed = host
        .dispatched("chat/pendingMessageRemoved")
        .await
        .expect("removed");
    assert_eq!(removed["action"]["id"], set["action"]["id"]);
}

#[tokio::test]
async fn cancel_dispatches_turn_cancelled_for_the_running_turn() {
    let host = host_with_chat(chat_state(&json!([]), &running()));
    let hub = opened(&host).await;

    Backend::cancel(
        hub.as_ref(),
        CancelSessionNotification::new(SESSION.to_string()),
    )
    .await
    .expect("cancelled");

    let cancelled = host
        .dispatched("chat/turnCancelled")
        .await
        .expect("a cancel");
    assert_eq!(cancelled["action"]["turnId"], "t1");
}

#[tokio::test]
async fn an_echoed_cancel_ends_the_running_turn() {
    let host = host_with_chat(chat_state(&json!([]), &running()));
    let hub = opened(&host).await;

    echo(
        &host,
        1,
        json!({ "type": "chat/turnCancelled", "turnId": "t1", "duration": 5 }),
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(open(&hub).await["state"], "idle");
}

#[tokio::test]
async fn a_steer_the_host_runs_as_the_next_turn_is_answered() {
    let host = host_with_chat(chat_state(&json!([]), &running()));
    let hub = opened(&host).await;
    let steering = steer(&hub);
    let set = host
        .dispatched("chat/pendingMessageSet")
        .await
        .expect("a steer");
    let key = set["action"]["id"].clone();

    echo(
        &host,
        1,
        json!({ "type": "chat/turnComplete", "turnId": "t1", "duration": 5 }),
    )
    .await;
    echo(&host, 2, set["action"].clone()).await;
    echo(
        &host,
        3,
        json!({
            "type": "chat/turnStarted", "turnId": "t2", "startedAt": "2026-12-11T10:01:00Z",
            "message": message("Also this"), "queuedMessageId": key
        }),
    )
    .await;

    let answered = tokio::time::timeout(std::time::Duration::from_secs(2), steering)
        .await
        .expect("answered in time")
        .expect("joined");
    assert!(answered.is_ok(), "{answered:?}");
}

#[tokio::test]
async fn a_prompt_the_host_rejects_is_refused_and_not_shown() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null))
        .rejecting("chat/turnStarted", "the agent is busy");
    let hub = opened(&host).await;

    let refused = Backend::prompt(hub.as_ref(), prompt("Hello"), None, Withdrawal::never())
        .await
        .expect_err("refused");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
    assert_eq!(
        said(&open(&hub).await, "user_message"),
        Vec::<String>::new()
    );
}

#[tokio::test]
async fn a_steer_shown_in_its_turn_and_then_run_as_the_next_is_said_once() {
    let host = host_with_chat(chat_state(&json!([]), &running()));
    let hub = opened(&host).await;
    let steering = steer(&hub);
    let set = host
        .dispatched("chat/pendingMessageSet")
        .await
        .expect("a steer");
    let key = set["action"]["id"].clone();

    echo(&host, 1, set["action"].clone()).await;
    steering.await.expect("joined").expect("answered");
    echo(
        &host,
        2,
        json!({ "type": "chat/turnComplete", "turnId": "t1", "duration": 5 }),
    )
    .await;
    echo(
        &host,
        3,
        json!({
            "type": "chat/turnStarted", "turnId": "t2", "startedAt": "2026-12-11T10:01:00Z",
            "message": message("Also this"), "queuedMessageId": key
        }),
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    assert_eq!(
        said(&open(&hub).await, "user_message"),
        ["Work", "Also this"]
    );
}
