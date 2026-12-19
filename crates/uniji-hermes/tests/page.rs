//! `docs/protocol/session-setup.md` § Paging a transcript, served from a long resumed history.

use crate::common;

use serde_json::{Value, json};
use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::TranscriptEntry;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::method;
use uniji_protocol::session::{OpenSessionResponse, PageResponse};

use common::{Client, call, connected, handshaken, session};

const MESSAGES: u32 = 1_200;
const LIMIT: u32 = 200;

fn long_history() -> Value {
    let messages: Vec<Value> = (0..MESSAGES)
        .map(|at| {
            let role = if at % 2 == 0 { "user" } else { "assistant" };
            json!({"role": role, "text": format!("message {at}"), "row_id": at + 1,
                   "timestamp": 1_794_000_000.0 + f64::from(at)})
        })
        .collect();
    json!({"session_id": "rt-long", "messages": messages, "running": false, "status": "idle"})
}

async fn long_session() -> (uniji_hermes::testing::FakeHermes, Client) {
    let (fake, hub) = connected().await;
    fake.answer_next("session.resume", Ok(long_history()));
    let client = handshaken(hub).await;
    (fake, client)
}

fn result<T: serde::de::DeserializeOwned>(reply: &Value) -> T {
    serde_json::from_value(reply["result"].clone()).unwrap_or_else(|_| panic!("{reply}"))
}

fn ids(entries: &[TranscriptEntry]) -> Vec<EntryId> {
    entries.iter().map(|entry| entry.id).collect()
}

async fn open(client: &mut Client, id: u64, limit: Option<u32>) -> OpenSessionResponse {
    let mut params = json!({"sessionId": session()});
    if let Some(limit) = limit {
        params["limit"] = json!(limit);
    }
    result(&call(client, id, method::OPEN_SESSION, params).await)
}

#[tokio::test]
async fn pages_walk_back_from_the_open_to_the_transcripts_head() {
    let (_fake, mut client) = long_session().await;

    let opened = open(&mut client, 1, Some(LIMIT)).await;
    assert_eq!(opened.transcript.len(), LIMIT as usize);
    assert_eq!(
        opened.earlier,
        opened.transcript.first().map(|entry| entry.id)
    );
    let mut read = ids(&opened.transcript);
    let mut earlier = opened.earlier;
    let mut id = 2;
    while let Some(before) = earlier {
        let page: PageResponse = result(
            &call(
                &mut client,
                id,
                method::PAGE,
                json!({"sessionId": session(), "before": before, "limit": LIMIT}),
            )
            .await,
        );
        assert!(page.transcript.len() <= LIMIT as usize);
        assert!(page.seq >= opened.seq);
        read.splice(0..0, ids(&page.transcript));
        earlier = page.earlier;
        id += 1;
    }

    let whole = open(&mut client, id, None).await;
    assert!(
        whole.transcript.len() >= 1_000,
        "{}",
        whole.transcript.len()
    );
    assert_eq!(whole.earlier, None);
    assert_eq!(read, ids(&whole.transcript));
}

#[tokio::test]
async fn an_open_whose_limit_covers_the_transcript_has_nothing_earlier() {
    let (_fake, mut client) = long_session().await;

    let opened = open(&mut client, 1, Some(MESSAGES * 4)).await;

    assert_eq!(opened.earlier, None);
    assert!(opened.transcript.len() >= 1_000);
}

#[tokio::test]
async fn a_zero_limit_is_refused() {
    let (_fake, mut client) = long_session().await;

    let opened = call(
        &mut client,
        1,
        method::OPEN_SESSION,
        json!({"sessionId": session(), "limit": 0}),
    )
    .await;
    let paged = call(
        &mut client,
        2,
        method::PAGE,
        json!({"sessionId": session(), "before": 10, "limit": 0}),
    )
    .await;

    assert_eq!(
        opened["error"]["code"],
        error_code::INVALID_PARAMS,
        "{opened}"
    );
    assert_eq!(
        paged["error"]["code"],
        error_code::INVALID_PARAMS,
        "{paged}"
    );
}

#[tokio::test]
async fn a_page_of_a_session_hermes_does_not_know_is_unknown() {
    let (fake, hub) = connected().await;
    fake.answer_next("session.resume", Err((4007, "session not found")));
    let mut client = handshaken(hub).await;

    let paged = call(
        &mut client,
        1,
        method::PAGE,
        json!({"sessionId": "nobody", "before": 10, "limit": 5}),
    )
    .await;

    assert_eq!(
        paged["error"],
        json!(RpcError::unknown_session("nobody")),
        "{paged}"
    );
}
