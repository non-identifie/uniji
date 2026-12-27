//! A long history read from its newest page back, on a Hermes that serves `session.transcript`.

use crate::common;

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_hermes::Hub;
use uniji_hermes::testing::FakeHermes;
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::method;
use uniji_protocol::session::{OpenSessionResponse, PageResponse};

use common::{connected, session};
use uniji_server::testing::ServedClient;

const RUNTIME: &str = "rt-long";
const TURNS: u64 = 6;

/// Turn `at`: a prompt, a call and a reply, ten seconds after the turn before.
fn turn(at: u64) -> Vec<Value> {
    let stamp = 1_794_000_000 + at * 10;
    vec![
        json!({"row_kind": "message", "role": "user", "text": format!("prompt {at}"),
               "row_id": at * 10 + 1, "timestamp": stamp}),
        json!({"row_kind": "message", "role": "tool", "name": "terminal",
               "tool_call_id": format!("call-{at}"), "timestamp": stamp + 1}),
        json!({"row_kind": "message", "role": "assistant", "text": format!("reply {at}"),
               "row_id": at * 10 + 3, "timestamp": stamp + 2}),
    ]
}

fn turns(range: std::ops::Range<u64>) -> Vec<Value> {
    range.flat_map(turn).collect()
}

fn resumed_without_rows() -> Value {
    json!({"session_id": RUNTIME, "messages": [], "messages_omitted": true, "running": false,
           "execution_generation": 1, "last_sequence": 5, "subscription_id": "sub-1"})
}

fn page(rows: &[Value], next: Option<&str>) -> Value {
    json!({"session_id": session(), "rows": rows, "next_cursor": next, "reset": false})
}

/// A Hermes whose newest page starts inside turn 3, which the page before it opens.
async fn paging() -> (FakeHermes, Arc<Hub>) {
    let (fake, hub) = connected().await;
    serves_pages(&fake);
    answer_newest(&fake);
    (fake, hub)
}

fn serves_pages(fake: &FakeHermes) {
    fake.answer_next("session.transcript", Err((-32602, "invalid params")));
}

fn answer_newest(fake: &FakeHermes) {
    let mut newest = turns(3..TURNS);
    newest.remove(0);
    newest.insert(
        0,
        json!({"row_kind": "compaction", "role": "system", "text": "a summary", "row_id": 7}),
    );
    fake.answer_next("session.resume", Ok(resumed_without_rows()));
    fake.answer_next("session.transcript", Ok(page(&newest, Some("older-1"))));
}

/// The page before the newest, down to turn 1, then the head.
fn answer_older(fake: &FakeHermes) {
    let mut older = turns(1..3);
    older.push(turn(3).remove(0));
    fake.answer_next("session.transcript", Ok(page(&older, Some("older-2"))));
    fake.answer_next("session.transcript", Ok(page(&turns(0..1), None)));
}

fn result<T: serde::de::DeserializeOwned>(reply: &Value) -> T {
    serde_json::from_value(reply["result"].clone()).unwrap_or_else(|_| panic!("{reply}"))
}

fn prompts(entries: &[TranscriptEntry]) -> Vec<String> {
    entries
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::UserMessage(_)))
        .filter_map(|entry| entry.body.text())
        .collect()
}

fn named(range: std::ops::Range<u64>) -> Vec<String> {
    range.map(|at| format!("prompt {at}")).collect()
}

async fn open(client: &mut ServedClient, limit: Option<u32>) -> OpenSessionResponse {
    let params = json!({"sessionId": session(), "limit": limit});
    result(&client.call(method::OPEN_SESSION, params).await)
}

async fn page_before(client: &mut ServedClient, before: u64) -> PageResponse {
    let params = json!({"sessionId": session(), "before": before, "limit": 200});
    result(&client.call(method::PAGE, params).await)
}

fn asked(fake: &FakeHermes, method: &str) -> Vec<Value> {
    fake.requests()
        .into_iter()
        .filter(|request| request["method"] == method)
        .map(|request| request["params"].clone())
        .collect()
}

#[tokio::test]
async fn an_open_reads_the_newest_page_alone_from_a_turns_start() {
    let (fake, hub) = paging().await;
    let mut client = ServedClient::greeted(hub).await;

    let opened = open(&mut client, Some(200)).await;

    assert_eq!(prompts(&opened.transcript), named(4..TURNS));
    assert_eq!(opened.earlier, Some(opened.transcript[0].id));
    let resumes = asked(&fake, "session.resume");
    assert_eq!(resumes.len(), 1, "{resumes:?}");
    assert_eq!(resumes[0]["omit_messages"], true);
    assert_eq!(asked(&fake, "session.transcript").len(), 2);
}

#[tokio::test]
async fn pages_read_on_to_the_head_and_join_a_turn_cut_across_two() {
    let (fake, hub) = paging().await;
    answer_older(&fake);
    let mut client = ServedClient::greeted(hub).await;

    let opened = open(&mut client, Some(200)).await;
    let middle = page_before(&mut client, opened.earlier.expect("older")).await;
    let head = page_before(&mut client, middle.earlier.expect("older")).await;

    assert_eq!(prompts(&middle.transcript), named(1..4));
    assert_eq!(prompts(&head.transcript), named(0..1));
    assert_eq!(head.earlier, None);
    let whole = open(&mut client, None).await;
    let read = [head.transcript, middle.transcript, opened.transcript].concat();
    assert_eq!(read, whole.transcript);
    assert!(read.is_sorted_by(|a, b| a.id < b.id && a.turn <= b.turn));
    assert_eq!(read.chunk_by(|a, b| a.turn == b.turn).count(), 6);
    assert_eq!(
        read.len(),
        6 * 4,
        "a prompt, a call, a reply and an end each"
    );
}

#[tokio::test]
async fn an_open_without_a_limit_reads_every_page() {
    let (fake, hub) = paging().await;
    answer_older(&fake);
    let mut client = ServedClient::greeted(hub).await;

    let whole = open(&mut client, None).await;

    assert_eq!(prompts(&whole.transcript), named(0..TURNS));
    assert_eq!(whole.earlier, None);
}

#[tokio::test]
async fn a_paged_history_reads_as_the_whole_resume_does() {
    let (fake, hub) = paging().await;
    answer_older(&fake);
    let mut paged = ServedClient::greeted(hub).await;
    let (whole_fake, hub) = connected().await;
    whole_fake.answer_next(
        "session.resume",
        Ok(json!({"session_id": RUNTIME, "messages": turns(0..TURNS), "running": false})),
    );
    let mut whole = ServedClient::greeted(hub).await;

    let bodies = |opened: OpenSessionResponse| -> Vec<(u64, String)> {
        opened
            .transcript
            .iter()
            .map(|entry| (entry.recorded_at, format!("{:?}", entry.body.text())))
            .collect()
    };

    assert_eq!(
        bodies(open(&mut paged, None).await),
        bodies(open(&mut whole, None).await)
    );
}

#[tokio::test]
async fn a_row_stored_while_the_page_was_read_resumes_the_whole_history() {
    let (fake, hub) = connected().await;
    serves_pages(&fake);
    fake.answer_next("session.resume", Ok(resumed_without_rows()));
    let mut stored = common::event_frame("message.complete", &json!({"text": "reply 5"}), 6);
    stored["params"]["session_id"] = json!(RUNTIME);
    fake.answer_next_behind(
        "session.transcript",
        vec![stored],
        Ok(page(&turns(4..6), None)),
    );
    let mut whole = resumed_without_rows();
    whole["messages"] = json!(turns(0..TURNS));
    whole["messages_omitted"] = json!(false);
    whole["last_sequence"] = json!(6);
    fake.answer_next("session.resume", Ok(whole));
    let mut client = ServedClient::greeted(hub).await;

    let opened = open(&mut client, Some(200)).await;

    assert_eq!(prompts(&opened.transcript), named(0..TURNS));
    let replies = opened
        .transcript
        .iter()
        .filter(|entry| entry.body.text().as_deref() == Some("reply 5"))
        .count();
    assert_eq!(replies, 1);
}

#[tokio::test]
async fn a_page_hermes_cannot_answer_resumes_the_whole_history() {
    let (fake, hub) = connected().await;
    serves_pages(&fake);
    fake.answer_next("session.resume", Ok(resumed_without_rows()));
    fake.answer_next("session.transcript", Err((-32000, "busy")));
    fake.answer_next(
        "session.resume",
        Ok(json!({"session_id": RUNTIME, "messages": turns(0..TURNS), "running": false})),
    );
    let mut client = ServedClient::greeted(hub).await;

    let opened = open(&mut client, Some(200)).await;

    assert_eq!(prompts(&opened.transcript), named(0..TURNS));
    assert_eq!(opened.earlier, None);
}

#[tokio::test]
async fn a_hermes_without_the_method_is_asked_for_it_once_and_resumes_whole() {
    let (fake, hub) = connected().await;
    fake.answer_next("session.transcript", Err((-32601, "unknown method")));
    let mut client = ServedClient::greeted(hub).await;

    open(&mut client, Some(200)).await;

    assert_eq!(asked(&fake, "session.transcript").len(), 1);
    let resumes = asked(&fake, "session.resume");
    assert_eq!(resumes.len(), 1, "{resumes:?}");
    assert_eq!(resumes[0].get("omit_messages"), None);
}

#[tokio::test]
async fn a_cursor_hermes_started_again_replaces_the_transcript() {
    let (fake, hub) = paging().await;
    fake.answer_next(
        "session.transcript",
        Ok(json!({"rows": turns(5..6), "next_cursor": null, "reset": true})),
    );
    fake.answer_next("session.transcript", Ok(page(&turns(5..6), None)));
    let mut events = hub.events();
    let mut client = ServedClient::greeted(hub).await;
    let opened = open(&mut client, Some(200)).await;

    let head = page_before(&mut client, opened.earlier.expect("older")).await;

    assert_eq!(head.transcript.len(), 0);
    common::until(&mut events, |event| {
        matches!(event, uniji_protocol::event::Event::TranscriptReplaced(_)).then_some(())
    })
    .await;
    let again = open(&mut client, Some(200)).await;
    assert_eq!(prompts(&again.transcript), named(5..6));
    assert_eq!(again.earlier, None);
}

#[tokio::test]
async fn a_rewind_to_a_prompt_not_read_yet_reads_back_to_it() {
    let (fake, hub) = paging().await;
    answer_older(&fake);
    let mut client = ServedClient::greeted(Arc::clone(&hub)).await;
    let whole = open(&mut client, None).await;
    let target = whole
        .transcript
        .iter()
        .find_map(|entry| match &entry.body {
            EntryBody::UserMessage(message) if entry.body.text()? == "prompt 2" => {
                Some(message.message_id.to_string())
            }
            _ => None,
        })
        .expect("prompt 2");

    let (fake, hub) = paging().await;
    answer_older(&fake);
    let mut client = ServedClient::greeted(hub).await;
    client.resume(&session()).await;
    let rewound = client
        .call(
            method::REWIND,
            json!({"sessionId": session(), "messageId": target, "mode": "conversation"}),
        )
        .await;

    assert!(rewound.get("result").is_some(), "{rewound}");
    let left = open(&mut client, Some(200)).await;
    assert_eq!(prompts(&left.transcript), named(1..2));
    assert!(left.earlier.is_some());
}
