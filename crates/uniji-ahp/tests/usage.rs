//! A session's context reading from its `copilot.usageInfo` meta, and its cost from `chat/usage`.

use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast::Receiver;
use uniji_protocol::event::Event;
use uniji_protocol::session::ListSessionsRequest;
use uniji_server::backend::{Backend, Emitted};
use uniji_server::testing::ServedClient;

use crate::common::{CHAT, SESSION, chat_state, host_with_chat, hub, open, session_state};

fn reading(tokens: u64) -> Value {
    json!({ "copilot.usageInfo": { "currentTokens": tokens, "tokenLimit": 200_000, "messagesLength": 1 } })
}

async fn usage(events: &mut Receiver<Emitted>) -> Value {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok((Event::SessionUsageChanged(changed), _)) = events.recv().await {
                assert_eq!(changed.session_id, SESSION);
                return serde_json::to_value(&changed.usage).expect("a reading");
            }
        }
    })
    .await
    .expect("a reading in time")
}

fn metered_host() -> uniji_ahp::testing::FakeHost {
    let mut session = session_state();
    session["_meta"] = reading(1_200);
    host_with_chat(chat_state(&json!([]), &Value::Null)).with_snapshot(SESSION, session)
}

#[tokio::test]
async fn an_open_sessions_context_reading_is_announced_and_shown_on_its_row() {
    let host = metered_host();
    let hub = hub(&host).await;
    let mut events = hub.events();

    open(&hub).await;

    let announced = usage(&mut events).await;
    assert_eq!(announced["used"], 1_200);
    assert_eq!(announced["size"], 200_000);
    let listed = Backend::list_sessions(
        hub.as_ref(),
        serde_json::from_value::<ListSessionsRequest>(json!({})).expect("a request"),
    )
    .await
    .expect("listed");
    assert_eq!(
        listed["sessions"][0]["_meta"]["sh.uniji/session"]["usage"]["used"], 1_200,
        "{listed:#}"
    );
}

#[tokio::test]
async fn a_meta_change_on_the_session_is_a_new_reading() {
    let host = metered_host();
    let hub = hub(&host).await;
    open(&hub).await;
    let mut events = hub.events();

    host.push(
        "action",
        json!({ "channel": SESSION, "serverSeq": 1, "action": { "type": "session/metaChanged", "_meta": reading(5_000) } }),
    )
    .await;

    assert_eq!(usage(&mut events).await["used"], 5_000);
}

#[tokio::test]
async fn a_turns_reported_cost_rides_on_the_reading() {
    let host = metered_host();
    let hub = hub(&host).await;
    open(&hub).await;
    let mut events = hub.events();

    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": 1, "action": {
            "type": "chat/usage", "turnId": "t1",
            "usage": { "_meta": { "cost": { "amount": 0.25, "currency": "USD" } } },
        } }),
    )
    .await;

    let announced = usage(&mut events).await;
    assert_eq!(announced["used"], 1_200);
    assert_eq!(announced["cost"]["amount"], 0.25);
    assert_eq!(announced["cost"]["currency"], "USD");
}

#[tokio::test]
async fn a_resume_sends_the_reading_before_it_answers() {
    let host = metered_host();
    let hub = hub(&host).await;
    open(&hub).await;
    let mut client = ServedClient::greeted(hub).await;

    client.resume(SESSION).await;

    let before_the_answer = client.take_passed_over();
    assert!(
        before_the_answer
            .iter()
            .any(|frame| frame["params"]["update"]["sessionUpdate"] == "usage_update"),
        "{before_the_answer:?}"
    );
}
