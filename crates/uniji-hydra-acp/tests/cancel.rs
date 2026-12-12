//! Cancelling a hydra turn through the translator: the turn ends with the
//! stop reason hydra gives it.

use crate::common;

use std::sync::Arc;
use std::time::Duration;

use common::{call, handshaken, resumed};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::envelope::error_code;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt};
use uniji_protocol::session::{OpenSessionRequest, OpenSessionResponse};
use uniji_server::backend::Emitted;
use uniji_server::snapshot::SnapshotHold;

const TOKEN: &str = "secret";
const SESSION: &str = "hydra_session_1";

async fn connected() -> (FakeHydra, Arc<Hub>) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.stall_turns(SESSION);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

async fn open(hub: &Hub) -> OpenSessionResponse {
    let opened = hub
        .open_session(
            OpenSessionRequest {
                session_id: SESSION.to_string(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opens");
    serde_json::from_value(opened).expect("a session/open result")
}

async fn turn_end(events: &mut broadcast::Receiver<Emitted>) -> String {
    loop {
        let (event, _) = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("an event")
            .expect("received");
        if let Some(ended) = event.turn_end() {
            return ended.stop_reason.clone().expect("a stop reason");
        }
    }
}

/// What the translator does with a `session/cancel` notification, as a reply frame would read.
async fn cancel(hub: &Arc<Hub>) -> Value {
    match hub.cancel(CancelSessionNotification::new(SESSION)).await {
        Ok(result) => json!({"result": result}),
        Err(error) => json!({"error": error}),
    }
}

#[tokio::test]
async fn cancel_ends_our_running_turn_with_hydras_stop_reason() {
    let (hydra, hub) = connected().await;
    hub.prompt(PromptRequest::text(SESSION, "go"))
        .await
        .expect("started");
    let mut events = hub.events();

    let reply = cancel(&hub).await;

    assert_eq!(reply["result"], json!({}), "{reply}");
    assert_eq!(hydra.cancels().len(), 1);
    assert_eq!(turn_end(&mut events).await, "cancelled");
    let opened = open(&hub).await;
    assert_eq!(opened.state, uniji_protocol::session::SessionState::Idle);
    let Some(EntryBody::TurnEnd(ended)) = opened.transcript.last().map(|entry| &entry.body) else {
        panic!("the transcript ends on a turn end");
    };
    assert_eq!(ended.stop_reason, "cancelled");
}

#[tokio::test]
async fn cancel_ends_another_clients_turn() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    let mut events = hub.events();
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "prompt_received", "sentBy": {"clientId": "cli_other"}}),
    );
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "user_message_chunk", "content": {"type": "text", "text": "go"}, "messageId": "msg_other"}),
    );
    while !open(&hub).await.state.has_turn() {
        tokio::task::yield_now().await;
    }

    let reply = cancel(&hub).await;

    assert_eq!(reply["result"], json!({}), "{reply}");
    assert_eq!(turn_end(&mut events).await, "cancelled");
}

#[tokio::test]
async fn cancel_resolves_a_pending_permission_as_cancelled() {
    let (hydra, hub) = connected().await;
    hub.prompt(PromptRequest::text(SESSION, "go"))
        .await
        .expect("started");
    let mut events = hub.events();
    let request = hydra.ask_permission(SESSION, "call_1");
    let asked = loop {
        let (event, _) = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("an event")
            .expect("received");
        if let Event::PermissionRequested(asked) = event {
            break asked.permission_id;
        }
    };

    cancel(&hub).await;

    let resolved = loop {
        let (event, _) = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("an event")
            .expect("received");
        if let Event::PermissionResolved(resolved) = event {
            break resolved;
        }
    };
    assert_eq!(resolved.permission_id, asked);
    assert_eq!(
        serde_json::to_value(&resolved.outcome).expect("serialises"),
        json!({"outcome": "cancelled"})
    );
    let answer = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(answer) = hydra
                .answers()
                .into_iter()
                .find(|answer| answer["id"] == json!(request))
            {
                return answer;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("hydra's request is answered");
    assert_eq!(
        answer["result"],
        json!({"outcome": {"outcome": "cancelled"}})
    );
    assert_eq!(open(&hub).await.pending_permissions.len(), 0);
}

#[tokio::test]
async fn cancel_on_a_closed_session_is_refused_without_waking_it() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.put_row(json!({
        "sessionId": SESSION,
        "agentId": "claude-acp",
        "title": "one",
        "status": "cold",
        "updatedAt": "2026-10-16T18:01:23.000Z",
    }));
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");

    let reply = cancel(&hub).await;

    assert_eq!(
        reply["error"]["code"],
        error_code::NO_TURN_RUNNING,
        "{reply}"
    );
    assert_eq!(hydra.attaches(), Vec::<Value>::new());
}

#[tokio::test]
async fn cancel_on_an_idle_session_is_refused_and_not_sent() {
    let (hydra, hub) = connected().await;
    open(&hub).await;

    let reply = cancel(&hub).await;

    assert_eq!(
        reply["error"]["code"],
        error_code::NO_TURN_RUNNING,
        "{reply}"
    );
    assert_eq!(hydra.cancels(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_call_still_running_when_the_turn_ends_is_cancelled() {
    let (hydra, hub) = connected().await;
    hub.prompt(PromptRequest::text(SESSION, "go"))
        .await
        .expect("started");
    let mut events = hub.events();
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "tool_call", "toolCallId": "call_1", "title": "ls", "status": "in_progress"}),
    );
    while !open(&hub)
        .await
        .transcript
        .iter()
        .any(|entry| matches!(entry.body, EntryBody::ToolCallUpdate(_)))
    {
        tokio::task::yield_now().await;
    }

    cancel(&hub).await;
    turn_end(&mut events).await;

    let opened = open(&hub).await;
    let call = opened
        .transcript
        .iter()
        .find_map(|entry| match &entry.body {
            EntryBody::ToolCallUpdate(call) => Some(call.clone()),
            _ => None,
        })
        .expect("the call is held");
    assert_eq!(
        call.status.value(),
        Some(&uniji_protocol::entry::v2::ToolCallStatus::Cancelled)
    );
}

async fn send(client: &mut common::Client, frame: Value) {
    use futures::SinkExt;
    use tokio_tungstenite::tungstenite::Message;

    client
        .send(Message::text(frame.to_string()))
        .await
        .expect("sent");
}

async fn notify(client: &mut common::Client, method: &str, params: Value) {
    send(
        client,
        json!({"jsonrpc": "2.0", "method": method, "params": params}),
    )
    .await;
}

/// Every response up to and including the one to `id`.
async fn answers_through(client: &mut common::Client, id: u64) -> Vec<Value> {
    use futures::StreamExt;
    use tokio_tungstenite::tungstenite::Message;

    let mut answers = Vec::new();
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), client.next())
            .await
            .expect("an answer")
            .expect("open")
            .expect("read");
        let Message::Text(text) = frame else { continue };
        let frame: Value = serde_json::from_str(&text).expect("json");
        if frame.get("method").is_some() {
            continue;
        }
        let last = frame["id"] == id;
        answers.push(frame);
        if last {
            return answers;
        }
    }
}

fn prompt(id: u64, text: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "session/prompt", "params": {
        "sessionId": SESSION, "prompt": [{"type": "text", "text": text}],
    }})
}

fn open_request(id: u64) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "_sh.uniji/session/open", "params": {"sessionId": SESSION}})
}

async fn prompts_heard(hydra: &FakeHydra, count: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while hydra.prompts().len() < count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("hydra heard the prompts");
}

/// A client whose first prompt is running and whose second is queued in hydra.
async fn queued_behind_a_turn() -> (FakeHydra, Arc<Hub>, common::Client) {
    let (hydra, hub) = connected().await;
    let mut client = handshaken(Arc::clone(&hub)).await;
    resumed(&mut client, 100, SESSION).await;
    send(&mut client, prompt(1, "go")).await;
    let started = answers_through(&mut client, 1).await;
    assert!(started[0]["result"]["messageId"].is_string(), "{started:?}");
    send(&mut client, prompt(2, "next")).await;
    prompts_heard(&hydra, 2).await;
    (hydra, hub, client)
}

#[tokio::test]
async fn a_cancel_notification_ends_our_turn_unanswered() {
    let (hydra, hub) = connected().await;
    hub.prompt(PromptRequest::text(SESSION, "go"))
        .await
        .expect("started");
    let mut events = hub.events();
    let mut client = handshaken(Arc::clone(&hub)).await;
    resumed(&mut client, 100, SESSION).await;

    notify(&mut client, "session/cancel", json!({"sessionId": SESSION})).await;
    send(&mut client, open_request(2)).await;

    let answers = answers_through(&mut client, 2).await;
    assert_eq!(answers.len(), 1, "{answers:?}");
    assert_eq!(hydra.cancels().len(), 1);
    assert_eq!(turn_end(&mut events).await, "cancelled");
}

#[tokio::test]
async fn a_refused_cancel_notification_sends_nothing() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    let mut client = handshaken(Arc::clone(&hub)).await;
    resumed(&mut client, 100, SESSION).await;

    notify(&mut client, "session/cancel", json!({"sessionId": SESSION})).await;
    send(&mut client, open_request(2)).await;

    let answers = answers_through(&mut client, 2).await;
    assert_eq!(answers.len(), 1, "{answers:?}");
    assert_eq!(hydra.cancels(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_cancel_request_withdraws_a_queued_prompt() {
    let (hydra, _hub, mut client) = queued_behind_a_turn().await;

    notify(&mut client, "$/cancel_request", json!({"requestId": 1})).await;
    notify(&mut client, "$/cancel_request", json!({"requestId": 2})).await;

    let answers = answers_through(&mut client, 2).await;
    assert_eq!(
        answers.last().expect("answered")["error"]["code"],
        error_code::REQUEST_CANCELLED,
        "{answers:?}"
    );
    assert_eq!(hydra.prompt_cancels().len(), 1);
    assert_eq!(hydra.cancels(), Vec::<Value>::new());
    // hydra answers the withdrawn prompt's request just after; give it time to land.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let opened = call(
        &mut client,
        3,
        "_sh.uniji/session/open",
        json!({"sessionId": SESSION}),
    )
    .await;
    assert_eq!(opened["result"]["state"], json!("running"), "{opened}");
}

#[tokio::test]
async fn a_cancel_request_withdraws_a_prompt_queued_behind_a_queued_one() {
    let (hydra, _hub, mut client) = queued_behind_a_turn().await;
    send(&mut client, prompt(3, "later")).await;
    prompts_heard(&hydra, 3).await;

    notify(&mut client, "$/cancel_request", json!({"requestId": 3})).await;

    let answers = answers_through(&mut client, 3).await;
    assert_eq!(
        answers.last().expect("answered")["error"]["code"],
        error_code::REQUEST_CANCELLED,
        "{answers:?}"
    );
    assert_eq!(hydra.prompt_cancels().len(), 1);
}

#[tokio::test]
async fn requests_behind_a_queued_prompt_are_served_and_it_can_still_be_withdrawn() {
    let (hydra, _hub, mut client) = queued_behind_a_turn().await;
    for id in 10..30 {
        send(&mut client, open_request(id)).await;
    }

    let answers = answers_through(&mut client, 29).await;
    assert_eq!(
        answers.len(),
        20,
        "the queued prompt is still unanswered: {answers:?}"
    );
    notify(&mut client, "$/cancel_request", json!({"requestId": 2})).await;
    let withdrawn = answers_through(&mut client, 2).await;
    assert_eq!(
        withdrawn.last().expect("answered")["error"]["code"],
        error_code::REQUEST_CANCELLED,
        "{withdrawn:?}"
    );
    assert_eq!(hydra.prompt_cancels().len(), 1);
}

#[tokio::test]
async fn a_cancel_request_naming_any_other_request_changes_nothing() {
    let (hydra, hub) = connected().await;
    let mut client = handshaken(Arc::clone(&hub)).await;
    resumed(&mut client, 100, SESSION).await;
    send(&mut client, prompt(1, "go")).await;
    answers_through(&mut client, 1).await;

    notify(&mut client, "$/cancel_request", json!({"requestId": 1})).await;
    notify(&mut client, "$/cancel_request", json!({"requestId": 99})).await;
    let opened = call(
        &mut client,
        2,
        "_sh.uniji/session/open",
        json!({"sessionId": SESSION}),
    )
    .await;

    assert_eq!(opened["result"]["state"], json!("running"), "{opened}");
    assert_eq!(hydra.prompt_cancels(), Vec::<Value>::new());
    assert_eq!(hydra.cancels(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_cancel_before_hydra_starts_a_prompt_withdraws_it() {
    let (hydra, hub) = connected().await;
    let before = open(&hub).await.transcript;
    hydra.hold_prompts(SESSION);
    let mut client = handshaken(Arc::clone(&hub)).await;
    resumed(&mut client, 100, SESSION).await;
    send(&mut client, prompt(1, "never run")).await;
    prompts_heard(&hydra, 1).await;

    let reply = cancel(&hub).await;

    assert_eq!(reply["result"], json!({}), "{reply}");
    let answers = answers_through(&mut client, 1).await;
    assert_eq!(
        answers.last().expect("answered")["error"]["code"],
        error_code::REQUEST_CANCELLED,
        "{answers:?}"
    );
    assert_eq!(hydra.prompt_cancels().len(), 1);
    assert_eq!(hydra.cancels(), Vec::<Value>::new());
    assert_eq!(open(&hub).await.transcript, before);
}
