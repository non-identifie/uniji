//! A rewind truncates the chat on the host after the turn before the rewound prompt.

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_ahp::Hub;
use uniji_ahp::testing::FakeHost;
use uniji_protocol::envelope::error_code;
use uniji_protocol::session::RewindRequest;
use uniji_server::backend::Backend;

use crate::common::{CHAT, SESSION, chat_state, host_with_chat, hub, message, open, said};

fn turns() -> Value {
    json!([
        { "id": "t0", "message": message("First"), "responseParts": [], "state": "complete" },
        { "id": "t1", "message": message("Second"), "responseParts": [], "state": "complete" },
    ])
}

async fn opened() -> (FakeHost, Arc<Hub>, Vec<String>) {
    opened_on(host_with_chat(chat_state(&turns(), &Value::Null)).confirming()).await
}

async fn opened_on(host: FakeHost) -> (FakeHost, Arc<Hub>, Vec<String>) {
    let hub = hub(&host).await;
    let prompts = open(&hub).await["transcript"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entry| entry["body"]["sessionUpdate"] == "user_message")
        .filter_map(|entry| entry["body"]["messageId"].as_str().map(String::from))
        .collect();
    (host, hub, prompts)
}

fn rewind(message_id: &str, mode: &str) -> RewindRequest {
    serde_json::from_value(json!({ "sessionId": SESSION, "messageId": message_id, "mode": mode }))
        .expect("a rewind")
}

async fn rewound(host: &FakeHost, hub: &Arc<Hub>, message_id: &str) -> Value {
    let rewinding = {
        let hub = Arc::clone(hub);
        let request = rewind(message_id, "conversation");
        tokio::spawn(async move { Backend::rewind(hub.as_ref(), request).await })
    };
    let truncated = host
        .dispatched("chat/truncated")
        .await
        .expect("a truncation");
    assert_eq!(truncated["channel"], CHAT);
    rewinding.await.expect("the rewind ran").expect("rewound");
    truncated["action"].clone()
}

#[tokio::test]
async fn a_rewind_keeps_the_turns_before_its_prompt() {
    let (host, hub, prompts) = opened().await;

    let truncated = rewound(&host, &hub, &prompts[1]).await;

    assert_eq!(truncated["turnId"], "t0");
    assert_eq!(said(&open(&hub).await, "user_message"), ["First"]);
}

#[tokio::test]
async fn rewinding_the_first_prompt_clears_every_turn() {
    let (host, hub, prompts) = opened().await;

    let truncated = rewound(&host, &hub, &prompts[0]).await;

    assert!(truncated.get("turnId").is_none(), "{truncated}");
    assert_eq!(
        said(&open(&hub).await, "user_message"),
        Vec::<String>::new()
    );
}

#[tokio::test]
async fn a_rewind_to_a_prompt_the_session_lacks_is_refused() {
    let (_host, hub, _) = opened().await;

    let refused = Backend::rewind(hub.as_ref(), rewind("msg-404", "conversation"))
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(refused.reason(), Some("noForkPoint"));
}

#[tokio::test]
async fn a_rewind_of_the_files_is_refused() {
    let (_host, hub, prompts) = opened().await;

    let refused = Backend::rewind(hub.as_ref(), rewind(&prompts[1], "files"))
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(refused.reason(), Some("rewindUnsupported"));
}

#[tokio::test]
async fn a_rewind_the_host_rejects_is_refused_and_keeps_the_turns() {
    let (_host, hub, prompts) = opened_on(
        host_with_chat(chat_state(&turns(), &Value::Null))
            .rejecting("chat/truncated", "a turn is running"),
    )
    .await;

    let refused = Backend::rewind(hub.as_ref(), rewind(&prompts[1], "conversation"))
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(said(&open(&hub).await, "user_message"), ["First", "Second"]);
}

#[tokio::test]
async fn another_clients_truncation_does_not_end_a_rewind() {
    let (host, hub, prompts) = opened_on(host_with_chat(chat_state(&turns(), &Value::Null))).await;
    let rewinding = {
        let hub = Arc::clone(&hub);
        let request = rewind(&prompts[1], "conversation");
        tokio::spawn(async move { Backend::rewind(hub.as_ref(), request).await })
    };
    host.dispatched("chat/truncated")
        .await
        .expect("a truncation");

    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": 1,
                "action": { "type": "chat/truncated", "turnId": "t1" } }),
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    assert!(!rewinding.is_finished());
    rewinding.abort();
}

#[tokio::test]
async fn a_rewind_publishes_its_rebuilt_transcript_as_one_replacement() {
    let (host, hub, prompts) = opened().await;
    let mut events = hub.events();

    rewound(&host, &hub, &prompts[1]).await;

    let mut heard = Vec::new();
    while let Ok(Ok((event, _))) =
        tokio::time::timeout(std::time::Duration::from_millis(100), events.recv()).await
    {
        heard.push(event);
    }
    assert!(
        heard
            .iter()
            .any(|event| matches!(event, uniji_protocol::event::Event::TranscriptReplaced(_))),
        "{heard:?}"
    );
    assert!(
        !heard.iter().any(|event| matches!(
            event,
            uniji_protocol::event::Event::TranscriptEntry(_)
                | uniji_protocol::event::Event::TranscriptAppend(_)
                | uniji_protocol::event::Event::TranscriptUpdate(_)
        )),
        "{heard:?}"
    );
}
