//! A keyed `session/prompt` retried after the session's transcript was read again.
//! <https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#retrying-a-prompt>

use std::sync::Arc;

use serde_json::json;
use uniji_opencode::Hub;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::session::{ArchiveSessionRequest, ResumeSessionRequest};
use uniji_server::testing::ServedClient;

use crate::common::{SESSION, followed, opened};

const KEY: &str = "0c4ab1f2-the-key";

async fn prompted(client: &mut ServedClient, key: &str) -> String {
    let params = json!({
        "sessionId": SESSION,
        "prompt": [{"type": "text", "text": "go"}],
        "idempotencyKey": key,
    });
    let answer = client.result("session/prompt", params).await;
    answer["messageId"]
        .as_str()
        .unwrap_or_else(|| panic!("inserted: {answer}"))
        .to_string()
}

async fn message_ids(hub: &Hub) -> Vec<String> {
    opened(hub, SESSION)
        .await
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_retry_after_the_session_is_read_again_names_a_message_of_its_transcript() {
    let (fake, hub) = followed().await;
    let mut client = ServedClient::greeted(Arc::clone(&hub)).await;
    client.resume(SESSION).await;
    prompted(&mut client, KEY).await;
    for stored in [
        json!({"id": "msg_sent_1", "type": "user", "text": "go", "time": {"created": 1}}),
        json!({"id": "msg_done_1", "type": "idle", "outcome": "succeeded", "time": {"created": 2}}),
    ] {
        fake.push_message(SESSION, stored);
    }
    hub.archive(ArchiveSessionRequest::new(SESSION))
        .await
        .expect("closed");
    hub.resume(ResumeSessionRequest {
        system_prompt: None,
        mcp_servers: None,
        additional_directories: None,
        session_id: SESSION.into(),
        replay_from: None,
        config_options: Vec::new(),
    })
    .await
    .expect("reopened");

    let retried = prompted(&mut client, KEY).await;

    let reopened = message_ids(&hub).await;
    assert!(
        reopened.contains(&retried),
        "{retried} is not in {reopened:?}"
    );
    assert_eq!(fake.prompts().len(), 2, "the retry is a new prompt");
}
