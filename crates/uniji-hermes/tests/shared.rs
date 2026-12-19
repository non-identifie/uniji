//! A session another Hermes client prompts while Uniji holds it open.

use crate::common;

use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::session::OpenSessionRequest;
use uniji_server::backend::{Emitted, Withdrawal};
use uniji_server::snapshot::SnapshotHold;

use common::{connected, event_frame, opened, seen, session, until, user_messages};

fn stored_prompt(row: u64, text: &str) -> Value {
    json!({"id": row, "role": "user", "content": text, "active": 1,
           "display_kind": null, "display_metadata": null})
}

const OTHER: &str = "20261029_other";
const OTHER_RUNTIME: &str = "rt-other";

fn spawn_prompt(
    hub: &Arc<uniji_hermes::Hub>,
    text: &str,
) -> tokio::task::JoinHandle<Result<Value, uniji_protocol::envelope::RpcError>> {
    let hub = Arc::clone(hub);
    let text = text.to_string();
    tokio::spawn(async move {
        hub.prompt(PromptRequest::text(session(), text), Withdrawal::never())
            .await
    })
}

async fn read_made(fake: &uniji_hermes::testing::FakeHermes, count: usize) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while fake.reads().len() < count {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the read is made");
}

fn prompt_texts(entries: &[uniji_protocol::entry::TranscriptEntry]) -> Vec<String> {
    user_messages(entries)
        .iter()
        .filter_map(|entry| entry.body.text())
        .collect()
}

async fn next_user_message(events: &mut broadcast::Receiver<Emitted>) -> String {
    until(events, |event| match event {
        Event::TranscriptEntry(entry) if matches!(entry.entry.body, EntryBody::UserMessage(_)) => {
            entry.entry.body.text()
        }
        _ => None,
    })
    .await
}

#[tokio::test]
async fn a_turn_another_client_starts_shows_the_prompt_hermes_stored() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let mut events = hub.events();
    fake.store(vec![
        stored_prompt(9001, "from hermex"),
        json!({"id": 9000, "role": "assistant", "content": "earlier", "active": 1}),
    ]);

    fake.push(event_frame("message.start", &json!({}), 1));

    assert_eq!(next_user_message(&mut events).await, "from hermex");
    assert!(
        fake.reads()
            .iter()
            .all(|read| read.starts_with(&format!("/api/sessions/{}/messages?", session())))
    );
}

#[tokio::test]
async fn a_turn_whose_stored_prompt_is_synthetic_or_already_shown_records_none() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let before = user_messages(&opened(&hub).await.transcript).len();
    let mut events = hub.events();
    fake.store(vec![
        json!({"id": 9002, "role": "user", "content": "Resuming", "active": 1,
               "display_kind": "auto_continue"}),
        json!({"id": 9003, "role": "user", "content": "later", "active": 1,
               "display_metadata": "{\"_queued_prompt\": true}"}),
        stored_prompt(1, "older than the transcript"),
    ]);

    fake.push(event_frame("message.start", &json!({}), 1));
    fake.push(event_frame(
        "session.usage",
        &json!({"usage": {"context_used": 10, "context_max": 100}}),
        2,
    ));
    until(&mut events, |event| {
        matches!(event, Event::SessionUsageChanged(_)).then_some(())
    })
    .await;

    assert_eq!(user_messages(&opened(&hub).await.transcript).len(), before);
}

#[tokio::test]
async fn a_queued_prompt_waits_through_another_clients_turn_for_its_own() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next("prompt.submit", Ok(json!({"status": "streaming"})));
    fake.answer_next("prompt.submit", Ok(json!({"status": "queued"})));
    common::prompt(&hub, "first").await;
    let mut events = hub.events();
    fake.push(event_frame("message.start", &json!({}), 1));
    let queued = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            hub.prompt(
                PromptRequest::text(session(), "second"),
                Withdrawal::never(),
            )
            .await
        })
    };
    seen(&fake, "prompt.submit", 2).await;
    fake.push(event_frame(
        "message.complete",
        &json!({"status": "complete"}),
        2,
    ));

    fake.store(vec![stored_prompt(9001, "from hermex")]);
    fake.push(event_frame("message.start", &json!({}), 3));
    assert_eq!(next_user_message(&mut events).await, "from hermex");
    assert!(!queued.is_finished());

    fake.push(event_frame(
        "message.complete",
        &json!({"status": "complete"}),
        4,
    ));
    fake.store(vec![stored_prompt(9003, "second")]);
    fake.push(event_frame("message.start", &json!({}), 5));
    queued.await.expect("joined").expect("accepted");

    let entries = opened(&hub).await.transcript;
    let prompts: Vec<_> = user_messages(&entries)
        .iter()
        .filter_map(|entry| entry.body.text())
        .collect();
    assert_eq!(
        prompts[prompts.len() - 3..],
        ["first", "from hermex", "second"]
    );
}

#[tokio::test]
async fn a_prompt_hermes_queues_behind_a_turn_the_client_has_not_heard_waits_for_its_turn() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let before = user_messages(&opened(&hub).await.transcript).len();
    fake.answer_next("prompt.submit", Ok(json!({"status": "queued"})));
    let prompt = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            hub.prompt(PromptRequest::text(session(), "mine"), Withdrawal::never())
                .await
        })
    };
    seen(&fake, "prompt.submit", 1).await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!prompt.is_finished());
    assert_eq!(user_messages(&opened(&hub).await.transcript).len(), before);

    fake.store(vec![stored_prompt(9001, "mine")]);
    fake.push(event_frame("message.start", &json!({}), 1));
    prompt.await.expect("joined").expect("accepted");

    let entries = opened(&hub).await.transcript;
    assert_eq!(
        entries
            .last()
            .and_then(|entry| entry.body.text())
            .as_deref(),
        Some("mine")
    );
}

#[tokio::test]
async fn a_turn_hermes_starts_itself_leaves_a_queued_prompt_waiting() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next("prompt.submit", Ok(json!({"status": "queued"})));
    let prompt = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            hub.prompt(PromptRequest::text(session(), "mine"), Withdrawal::never())
                .await
        })
    };
    seen(&fake, "prompt.submit", 1).await;
    let mut events = hub.events();
    fake.store(vec![
        json!({"id": 9001, "role": "user", "content": "Resuming",
                           "active": 1, "display_kind": "auto_continue"}),
    ]);

    fake.push(event_frame("message.start", &json!({}), 1));
    fake.push(event_frame(
        "session.usage",
        &json!({"usage": {"context_used": 10, "context_max": 100}}),
        2,
    ));
    until(&mut events, |event| {
        matches!(event, Event::SessionUsageChanged(_)).then_some(())
    })
    .await;
    assert!(!prompt.is_finished());

    fake.push(event_frame(
        "message.complete",
        &json!({"status": "complete"}),
        3,
    ));
    fake.store(vec![stored_prompt(9002, "mine")]);
    fake.push(event_frame("message.start", &json!({}), 4));
    prompt.await.expect("joined").expect("accepted");
}

#[tokio::test]
async fn a_slow_read_of_a_foreign_prompt_holds_up_no_other_session() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next(
        "session.resume",
        Ok(json!({"session_id": OTHER_RUNTIME, "messages": [], "running": false})),
    );
    hub.open_session(
        OpenSessionRequest {
            session_id: OTHER.into(),
            limit: None,
        },
        &SnapshotHold::none(),
    )
    .await
    .expect("opens");
    let mut events = hub.events();
    fake.store(vec![stored_prompt(9001, "from hermex")]);
    fake.hold_reads();

    fake.push(event_frame("message.start", &json!({}), 1));
    read_made(&fake, 1).await;
    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "session.usage", "session_id": OTHER_RUNTIME, "seq": 1,
        "payload": {"usage": {"context_used": 10, "context_max": 100}}
    }}));

    let usage_of = until(&mut events, |event| match event {
        Event::SessionUsageChanged(usage) => Some(usage.session_id.clone()),
        Event::TranscriptEntry(entry) if matches!(entry.entry.body, EntryBody::UserMessage(_)) => {
            Some(String::from("the held read answered first"))
        }
        _ => None,
    })
    .await;
    assert_eq!(usage_of, OTHER);

    fake.release_reads();
    assert_eq!(next_user_message(&mut events).await, "from hermex");
}

#[tokio::test]
async fn a_turn_another_client_starts_while_the_clients_prompt_awaits_its_answer_keeps_its_prompt()
{
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let mut events = hub.events();
    fake.store(vec![stored_prompt(9001, "from hermex")]);
    fake.answer_next_behind(
        "prompt.submit",
        vec![event_frame("message.start", &json!({}), 1)],
        Ok(json!({"status": "queued"})),
    );

    let prompt = spawn_prompt(&hub, "mine");
    assert_eq!(next_user_message(&mut events).await, "from hermex");
    assert!(!prompt.is_finished());

    fake.push(event_frame(
        "message.complete",
        &json!({"status": "complete"}),
        2,
    ));
    fake.store(vec![
        stored_prompt(9002, "mine"),
        stored_prompt(9001, "from hermex"),
    ]);
    fake.push(event_frame("message.start", &json!({}), 3));
    prompt.await.expect("joined").expect("accepted");

    let prompts = prompt_texts(&opened(&hub).await.transcript);
    assert_eq!(prompts[prompts.len() - 2..], ["from hermex", "mine"]);
}

#[tokio::test]
async fn the_clients_turn_starting_ahead_of_its_answer_is_the_clients_without_a_read() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let before = prompt_texts(&opened(&hub).await.transcript).len();
    fake.store(vec![stored_prompt(9001, "from hermex")]);
    fake.answer_next_behind(
        "prompt.submit",
        vec![event_frame("message.start", &json!({}), 1)],
        Ok(json!({"status": "streaming", "user_row_id": 9002})),
    );

    common::prompt(&hub, "mine").await;
    let mut events = hub.events();
    fake.push(event_frame(
        "session.usage",
        &json!({"usage": {"context_used": 10, "context_max": 100}}),
        2,
    ));
    until(&mut events, |event| {
        matches!(event, Event::SessionUsageChanged(_)).then_some(())
    })
    .await;

    let prompts = prompt_texts(&opened(&hub).await.transcript);
    assert_eq!(prompts[before..], ["mine"]);
    assert!(fake.reads().is_empty(), "{:?}", fake.reads());
}

#[tokio::test]
async fn a_foreign_turn_heard_while_the_store_is_unreadable_leaves_the_clients_prompt_queued() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let before = prompt_texts(&opened(&hub).await.transcript).len();
    fake.answer_next("prompt.submit", Ok(json!({"status": "queued"})));
    let prompt = spawn_prompt(&hub, "mine");
    seen(&fake, "prompt.submit", 1).await;
    let mut events = hub.events();

    fake.push(event_frame("message.start", &json!({}), 1));
    fake.push(event_frame(
        "session.usage",
        &json!({"usage": {"context_used": 10, "context_max": 100}}),
        2,
    ));
    until(&mut events, |event| {
        matches!(event, Event::SessionUsageChanged(_)).then_some(())
    })
    .await;
    assert_eq!(fake.reads().len(), 1);
    assert!(!prompt.is_finished());
    assert_eq!(prompt_texts(&opened(&hub).await.transcript).len(), before);

    fake.push(event_frame(
        "message.complete",
        &json!({"status": "complete"}),
        3,
    ));
    fake.store(vec![stored_prompt(9002, "mine")]);
    fake.push(event_frame("message.start", &json!({}), 4));
    prompt.await.expect("joined").expect("accepted");
    assert_eq!(
        prompt_texts(&opened(&hub).await.transcript)[before..],
        ["mine"]
    );
}

#[tokio::test]
async fn a_queued_prompt_takes_its_turn_wherever_it_waits() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next("prompt.submit", Ok(json!({"status": "queued"})));
    fake.answer_next("prompt.submit", Ok(json!({"status": "queued"})));
    let first = spawn_prompt(&hub, "first");
    seen(&fake, "prompt.submit", 1).await;
    let second = spawn_prompt(&hub, "second");
    seen(&fake, "prompt.submit", 2).await;

    fake.store(vec![stored_prompt(9001, "second")]);
    fake.push(event_frame("message.start", &json!({}), 1));
    second.await.expect("joined").expect("accepted");
    assert!(!first.is_finished());

    fake.push(event_frame(
        "message.complete",
        &json!({"status": "complete"}),
        2,
    ));
    fake.store(vec![stored_prompt(9002, "first")]);
    fake.push(event_frame("message.start", &json!({}), 3));
    first.await.expect("joined").expect("accepted");
}

#[tokio::test]
async fn a_queued_prompt_fails_rather_than_waits_when_the_socket_drops() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next("prompt.submit", Ok(json!({"status": "queued"})));
    let prompt = spawn_prompt(&hub, "mine");
    seen(&fake, "prompt.submit", 1).await;

    fake.drop_connections();

    let answered = tokio::time::timeout(std::time::Duration::from_secs(5), prompt)
        .await
        .expect("the prompt is answered")
        .expect("joined");
    assert!(answered.is_err(), "{answered:?}");
}

#[tokio::test]
async fn an_open_and_a_page_read_their_snapshot_under_the_hold() {
    let (_fake, hub) = connected().await;
    let (hold, _holds) = SnapshotHold::new();
    let request = OpenSessionRequest {
        session_id: common::session(),
        limit: None,
    };
    hub.open_session(request, &hold).await.expect("opens");
    assert!(hold.is_held());

    hold.release();
    let request = uniji_protocol::session::PageRequest {
        session_id: common::session(),
        before: 1,
        limit: 1,
    };
    hub.page(request, &hold).await.expect("pages");
    assert!(hold.is_held());
}
