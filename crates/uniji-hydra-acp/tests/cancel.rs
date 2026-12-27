//! Cancelling a hydra turn through the translator: the turn ends with the
//! stop reason hydra gives it.

use std::sync::Arc;
use std::time::Duration;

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
use uniji_server::testing::ServedClient;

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

fn prompt(client: &mut ServedClient, text: &str) -> u64 {
    let params = json!({"sessionId": SESSION, "prompt": [{"type": "text", "text": text}]});
    client.send("session/prompt", params)
}

fn withdraw(client: &ServedClient, request: u64) {
    client.notify("$/cancel_request", json!({"requestId": request}));
}

/// The responses heard since the last look that no wait asked for.
fn answers_passed_over(client: &mut ServedClient) -> Vec<Value> {
    let mut heard = client.take_passed_over();
    heard.retain(|frame| frame.get("id").is_some());
    heard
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

/// The request ids of two prompts.
struct Prompts {
    running: u64,
    queued: u64,
}

/// A client whose first prompt is running and whose second is queued in hydra.
async fn queued_behind_a_turn() -> (FakeHydra, ServedClient, Prompts) {
    let (hydra, hub) = connected().await;
    let mut client = ServedClient::greeted(Arc::clone(&hub)).await;
    client.resume(SESSION).await;
    let running = prompt(&mut client, "go");
    let started = client.answer(running).await;
    assert!(started["result"]["messageId"].is_string(), "{started}");
    let queued = prompt(&mut client, "next");
    prompts_heard(&hydra, 2).await;
    (hydra, client, Prompts { running, queued })
}

#[tokio::test]
async fn a_cancel_notification_ends_our_turn_unanswered() {
    let (hydra, hub) = connected().await;
    hub.prompt(PromptRequest::text(SESSION, "go"))
        .await
        .expect("started");
    let mut events = hub.events();
    let mut client = ServedClient::greeted(Arc::clone(&hub)).await;
    client.resume(SESSION).await;

    client.notify("session/cancel", json!({"sessionId": SESSION}));
    client.open(SESSION).await;

    assert_eq!(answers_passed_over(&mut client), Vec::<Value>::new());
    assert_eq!(hydra.cancels().len(), 1);
    assert_eq!(turn_end(&mut events).await, "cancelled");
}

#[tokio::test]
async fn a_refused_cancel_notification_sends_nothing() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    let mut client = ServedClient::greeted(Arc::clone(&hub)).await;
    client.resume(SESSION).await;

    client.notify("session/cancel", json!({"sessionId": SESSION}));
    client.open(SESSION).await;

    assert_eq!(answers_passed_over(&mut client), Vec::<Value>::new());
    assert_eq!(hydra.cancels(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_cancel_request_withdraws_a_queued_prompt() {
    let (hydra, mut client, prompts) = queued_behind_a_turn().await;

    withdraw(&client, prompts.running);
    withdraw(&client, prompts.queued);

    let answer = client.answer(prompts.queued).await;
    assert_eq!(
        answer["error"]["code"],
        error_code::REQUEST_CANCELLED,
        "{answer}"
    );
    assert_eq!(hydra.prompt_cancels().len(), 1);
    assert_eq!(hydra.cancels(), Vec::<Value>::new());
    // hydra answers the withdrawn prompt's request just after; give it time to land.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let opened = client.open(SESSION).await;
    assert_eq!(opened["state"], json!("running"), "{opened}");
}

#[tokio::test]
async fn a_cancel_request_withdraws_a_prompt_queued_behind_a_queued_one() {
    let (hydra, mut client, _) = queued_behind_a_turn().await;
    let later = prompt(&mut client, "later");
    prompts_heard(&hydra, 3).await;

    withdraw(&client, later);

    let answer = client.answer(later).await;
    assert_eq!(
        answer["error"]["code"],
        error_code::REQUEST_CANCELLED,
        "{answer}"
    );
    assert_eq!(hydra.prompt_cancels().len(), 1);
}

#[tokio::test]
async fn requests_behind_a_queued_prompt_are_served_and_it_can_still_be_withdrawn() {
    let (hydra, mut client, prompts) = queued_behind_a_turn().await;
    let opens: Vec<u64> = (0..20)
        .map(|_| client.send("_sh.uniji/session/open", json!({"sessionId": SESSION})))
        .collect();

    for open in opens {
        client.answer(open).await;
    }
    assert_eq!(
        answers_passed_over(&mut client),
        Vec::<Value>::new(),
        "the queued prompt is still unanswered"
    );
    withdraw(&client, prompts.queued);
    let withdrawn = client.answer(prompts.queued).await;
    assert_eq!(
        withdrawn["error"]["code"],
        error_code::REQUEST_CANCELLED,
        "{withdrawn}"
    );
    assert_eq!(hydra.prompt_cancels().len(), 1);
}

#[tokio::test]
async fn a_cancel_request_naming_any_other_request_changes_nothing() {
    let (hydra, hub) = connected().await;
    let mut client = ServedClient::greeted(Arc::clone(&hub)).await;
    client.resume(SESSION).await;
    let answered = prompt(&mut client, "go");
    client.answer(answered).await;

    withdraw(&client, answered);
    withdraw(&client, 99);
    let opened = client.open(SESSION).await;

    assert_eq!(opened["state"], json!("running"), "{opened}");
    assert_eq!(hydra.prompt_cancels(), Vec::<Value>::new());
    assert_eq!(hydra.cancels(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_cancel_before_hydra_starts_a_prompt_withdraws_it() {
    let (hydra, hub) = connected().await;
    let before = open(&hub).await.transcript;
    hydra.hold_prompts(SESSION);
    let mut client = ServedClient::greeted(Arc::clone(&hub)).await;
    client.resume(SESSION).await;
    let asked = prompt(&mut client, "never run");
    prompts_heard(&hydra, 1).await;

    let reply = cancel(&hub).await;

    assert_eq!(reply["result"], json!({}), "{reply}");
    let answer = client.answer(asked).await;
    assert_eq!(
        answer["error"]["code"],
        error_code::REQUEST_CANCELLED,
        "{answer}"
    );
    assert_eq!(hydra.prompt_cancels().len(), 1);
    assert_eq!(hydra.cancels(), Vec::<Value>::new());
    assert_eq!(open(&hub).await.transcript, before);
}
