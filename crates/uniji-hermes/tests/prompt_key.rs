//! A keyed `session/prompt` retried after the session's transcript was read again.
//! <https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#retrying-a-prompt>

use crate::common;

use serde_json::{Value, json};
use std::sync::Arc;
use uniji_hermes::Hub;
use uniji_hermes::testing::FakeHermes;
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::session::{ArchiveSessionRequest, RewindMode, RewindRequest};

use common::{
    Client, answer_turn, call, connected, handshaken, opened, resumed, session, user_messages,
};

const KEY: &str = "0c4ab1f2-the-key";

fn message_ids(entries: &[TranscriptEntry]) -> Vec<String> {
    user_messages(entries)
        .into_iter()
        .map(|entry| match &entry.body {
            EntryBody::UserMessage(message) => message.message_id.to_string(),
            other => panic!("not a prompt: {other:?}"),
        })
        .collect()
}

fn submits(fake: &FakeHermes) -> usize {
    fake.requests()
        .iter()
        .filter(|request| request["method"] == "prompt.submit")
        .count()
}

/// Sends the prompt `key` names, its turn answered `row`, and waits for the turn's end.
async fn keyed_turn(
    fake: &FakeHermes,
    hub: &Hub,
    client: &mut Client,
    id: u64,
    key: &str,
    row: u64,
) -> Value {
    let mut events = hub.events();
    answer_turn(fake, json!({"status": "streaming", "user_row_id": row}));
    let before = submits(fake);
    let answer = call(
        client,
        id,
        "session/prompt",
        json!({
            "sessionId": session(),
            "prompt": [{"type": "text", "text": key}],
            "idempotencyKey": key,
        }),
    )
    .await;
    if submits(fake) > before {
        common::until_turn_end(&mut events).await;
    }
    answer
}

fn message_id(answer: &Value) -> String {
    answer["result"]["messageId"]
        .as_str()
        .unwrap_or_else(|| panic!("inserted: {answer}"))
        .to_string()
}

async fn held() -> (FakeHermes, Arc<Hub>, Client) {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.skip("prompt.submit", 1);
    let mut client = handshaken(Arc::clone(&hub)).await;
    resumed(&mut client, 100, &session()).await;
    (fake, hub, client)
}

#[tokio::test]
async fn a_retry_after_the_session_is_held_again_names_a_message_of_its_transcript() {
    let (fake, hub, mut client) = held().await;
    message_id(&keyed_turn(&fake, &hub, &mut client, 1, KEY, 2233).await);
    fake.answer_next("session.archive", Ok(json!({"archived": true})));
    fake.answer_next("session.close", Ok(json!({"closed": true})));
    hub.archive(ArchiveSessionRequest::new(session()))
        .await
        .expect("closed");
    opened(&hub).await;
    let asked = submits(&fake);

    let retried = message_id(&keyed_turn(&fake, &hub, &mut client, 2, KEY, 2240).await);

    let reopened = message_ids(&opened(&hub).await.transcript);
    assert!(
        reopened.contains(&retried),
        "{retried} is not in {reopened:?}"
    );
    assert_eq!(submits(&fake), asked + 1, "the retry is a new prompt");
}

#[tokio::test]
async fn a_retry_of_a_rewound_prompt_names_a_kept_message_other_than_the_next_prompts() {
    let (fake, hub, mut client) = held().await;
    let first = message_id(&keyed_turn(&fake, &hub, &mut client, 1, KEY, 2233).await);
    let rewound = call(
        &mut client,
        2,
        "_sh.uniji/session/rewind",
        serde_json::to_value(RewindRequest {
            session_id: session(),
            message_id: first,
            mode: RewindMode::Conversation,
        })
        .expect("encodes"),
    )
    .await;
    assert!(rewound.get("result").is_some(), "{rewound}");
    let second = message_id(&keyed_turn(&fake, &hub, &mut client, 3, "another", 2300).await);

    let retried = message_id(&keyed_turn(&fake, &hub, &mut client, 4, KEY, 2301).await);

    assert_ne!(retried, second);
    let kept = message_ids(&opened(&hub).await.transcript);
    assert!(kept.contains(&retried), "{retried} is not in {kept:?}");
}

#[tokio::test]
async fn a_rewind_keeps_the_keys_of_the_prompts_before_its_cut() {
    let (fake, hub, mut client) = held().await;
    let kept = message_id(&keyed_turn(&fake, &hub, &mut client, 1, KEY, 2233).await);
    let dropped = message_id(&keyed_turn(&fake, &hub, &mut client, 2, "dropped", 2234).await);
    let rewound = call(
        &mut client,
        3,
        "_sh.uniji/session/rewind",
        serde_json::to_value(RewindRequest {
            session_id: session(),
            message_id: dropped,
            mode: RewindMode::Conversation,
        })
        .expect("encodes"),
    )
    .await;
    assert!(rewound.get("result").is_some(), "{rewound}");
    let asked = submits(&fake);

    let retried = message_id(&keyed_turn(&fake, &hub, &mut client, 4, KEY, 2300).await);

    assert_eq!(retried, kept);
    assert_eq!(submits(&fake), asked, "the retry is answered, not sent");
}
