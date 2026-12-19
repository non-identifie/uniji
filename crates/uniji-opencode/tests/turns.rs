//! Opening, prompting and cancelling a session, and following its turns over `/api/event`.

use std::sync::Arc;
use std::time::Duration;

use insta::assert_json_snapshot;
use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_opencode::Hub;
use uniji_opencode::testing::FakeOpenCode;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt};
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, OpenSessionRequest, OpenSessionResponse,
    SessionState,
};
use uniji_server::backend::{Emitted, Withdrawal};
use uniji_server::snapshot::SnapshotHold;

use crate::common::{connected, snapshots};

const SESSION: &str = "ses_1";

async fn opened(hub: &Hub) -> OpenSessionResponse {
    let reply = hub
        .open_session(
            OpenSessionRequest {
                session_id: SESSION.into(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opened");
    serde_json::from_value(reply).expect("an opened session")
}

async fn entries(hub: &Hub) -> Vec<EntryBody> {
    opened(hub)
        .await
        .transcript
        .into_iter()
        .map(|entry| entry.body)
        .collect()
}

fn texts(bodies: &[EntryBody], pick: fn(&EntryBody) -> bool) -> Vec<String> {
    bodies
        .iter()
        .filter(|body| pick(body))
        .filter_map(EntryBody::text)
        .collect()
}

fn is_agent_message(body: &EntryBody) -> bool {
    matches!(body, EntryBody::AgentMessage(_))
}

fn is_user_message(body: &EntryBody) -> bool {
    matches!(body, EntryBody::UserMessage(_))
}

fn turn_ends(bodies: &[EntryBody]) -> usize {
    bodies
        .iter()
        .filter(|body| matches!(body, EntryBody::TurnEnd(_)))
        .count()
}

fn user(id: &str, text: &str) -> Value {
    json!({"id": id, "type": "user", "text": text, "time": {"created": 1}})
}

fn assistant(id: &str, content: Vec<Value>) -> Value {
    let mut message = json!({"id": id, "type": "assistant", "time": {"created": 2}});
    message["content"] = Value::Array(content);
    message
}

fn text_part(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

fn idle(id: &str) -> Value {
    json!({"id": id, "type": "idle", "outcome": "succeeded", "time": {"created": 3}})
}

fn part(message: &str, ordinal: u64) -> Value {
    json!({"sessionID": SESSION, "assistantMessageID": message, "ordinal": ordinal})
}

fn with(mut base: Value, extra: Value) -> Value {
    if let Value::Object(fields) = extra {
        for (key, value) in fields {
            base[key] = value;
        }
    }
    base
}

async fn until<F: Fn() -> bool>(what: &str, ready: F) {
    for _ in 0..200 {
        if ready() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

async fn until_entries(
    hub: &Hub,
    what: &str,
    ready: impl Fn(&[EntryBody]) -> bool,
) -> Vec<EntryBody> {
    for _ in 0..200 {
        let held = entries(hub).await;
        if ready(&held) {
            return held;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

async fn followed() -> (FakeOpenCode, Arc<Hub>) {
    let (fake, hub) = connected().await;
    hub.set_reconnect_delay(Duration::from_millis(20));
    fake.set_messages(SESSION, Vec::new());
    opened(&hub).await;
    until("the event stream", || fake.event_streams() == 1).await;
    (fake, hub)
}

#[tokio::test]
async fn opening_a_session_folds_its_stored_turns() {
    let (fake, hub) = connected().await;
    fake.set_messages(
        SESSION,
        vec![
            user("msg_1", "Fix the parser"),
            assistant(
                "msg_2",
                vec![
                    json!({"type": "reasoning", "text": "Looking"}),
                    text_part("Done."),
                    json!({"type": "tool", "id": "call_1", "name": "shell", "state": {
                        "status": "completed", "input": {"command": "ls"},
                        "content": [{"type": "text", "text": "a.rs"}]}}),
                ],
            ),
            idle("msg_3"),
        ],
    );

    let held = opened(&hub).await;

    let bodies: Vec<_> = held.transcript.iter().map(|entry| &entry.body).collect();
    assert!(matches!(bodies[0], EntryBody::UserMessage(_)));
    assert!(matches!(bodies[1], EntryBody::AgentThought(_)));
    assert!(matches!(bodies[2], EntryBody::AgentMessage(_)));
    assert!(matches!(bodies[3], EntryBody::ToolCallUpdate(_)));
    assert!(matches!(bodies[4], EntryBody::TurnEnd(_)));
    assert_eq!(bodies[2].text().as_deref(), Some("Done."));
    assert_eq!(held.state, uniji_protocol::session::SessionState::Idle);
}

#[tokio::test]
async fn an_unknown_session_does_not_open() {
    let (_fake, hub) = connected().await;

    let error = hub
        .open_session(
            OpenSessionRequest {
                session_id: "ses_none".into(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect_err("unknown");

    assert_eq!(error, RpcError::unknown_session("ses_none"));
}

#[tokio::test]
async fn a_prompt_streams_its_turn_and_shows_once() {
    let (fake, hub) = followed().await;

    let accepted = hub
        .prompt(PromptRequest::text(SESSION, "hello"), Withdrawal::never())
        .await
        .expect("accepted");
    fake.emit(
        "session.inbox.enqueued",
        json!({"sessionID": SESSION, "inboxID": "msg_sent_1",
               "item": {"type": "user", "payload": {"text": "hello"}, "delivery": "steer"}}),
    );
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    fake.emit("session.text.started", part("msg_a", 0));
    fake.emit(
        "session.text.delta",
        with(part("msg_a", 0), json!({"delta": "Hel"})),
    );
    fake.emit(
        "session.text.delta",
        with(part("msg_a", 0), json!({"delta": "lo"})),
    );
    fake.emit(
        "session.text.ended",
        with(part("msg_a", 0), json!({"text": "Hello"})),
    );
    fake.emit("session.execution.succeeded", json!({"sessionID": SESSION}));

    let held = until_entries(&hub, "the turn's end", |held| turn_ends(held) == 1).await;
    assert_eq!(texts(&held, is_user_message), ["hello"]);
    assert_eq!(texts(&held, is_agent_message), ["Hello"]);
    assert_eq!(
        fake.prompts(),
        [(SESSION.to_string(), json!({"text": "hello"}))]
    );
    assert!(accepted["messageId"].is_string());
    assert_eq!(
        opened(&hub).await.state,
        uniji_protocol::session::SessionState::Idle
    );
}

#[tokio::test]
async fn a_tool_call_follows_its_events_to_completion() {
    let (fake, hub) = followed().await;

    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    let call = json!({"sessionID": SESSION, "assistantMessageID": "msg_a", "id": "call_1"});
    fake.emit(
        "session.tool.input.started",
        with(call.clone(), json!({"name": "shell"})),
    );
    fake.emit(
        "session.tool.called",
        with(call.clone(), json!({"input": {"command": "ls"}})),
    );
    fake.emit(
        "session.tool.success",
        with(call, json!({"content": [{"type": "text", "text": "a.rs"}]})),
    );
    fake.emit("session.execution.succeeded", json!({"sessionID": SESSION}));

    let held = until_entries(&hub, "the call and the turn's end", |held| {
        turn_ends(held) == 1
    })
    .await;
    let calls: Vec<_> = held
        .iter()
        .filter(|body| matches!(body, EntryBody::ToolCallUpdate(_)))
        .collect();
    assert_eq!(calls.len(), 1);
    let EntryBody::ToolCallUpdate(call) = calls[0] else {
        unreachable!()
    };
    assert_eq!(
        call.status.value(),
        Some(&uniji_protocol::entry::v2::ToolCallStatus::Completed)
    );
}

#[tokio::test]
async fn cancelling_a_running_turn_interrupts_the_session() {
    let (fake, hub) = followed().await;
    fake.emit(
        "session.inbox.enqueued",
        json!({"sessionID": SESSION, "inboxID": "msg_1",
               "item": {"type": "user", "payload": {"text": "go"}, "delivery": "steer"}}),
    );
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    for _ in 0..200 {
        if opened(&hub).await.state.has_turn() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    hub.cancel(CancelSessionNotification::new(SESSION))
        .await
        .expect("cancelled");

    assert_eq!(fake.interrupts(), [SESSION]);
    fake.emit(
        "session.execution.interrupted",
        json!({"sessionID": SESSION, "reason": "user"}),
    );
    let held = until_entries(&hub, "the turn's end", |held| turn_ends(held) == 1).await;
    let Some(EntryBody::TurnEnd(end)) = held.last() else {
        panic!("expected the turn's end last");
    };
    assert_eq!(end.stop_reason, "cancelled");
}

#[tokio::test]
async fn cancelling_an_idle_session_is_refused() {
    let (fake, hub) = followed().await;

    let error = hub
        .cancel(CancelSessionNotification::new(SESSION))
        .await
        .expect_err("idle");

    assert_eq!(error.code, error_code::NO_TURN_RUNNING);
    assert_eq!(fake.interrupts(), Vec::<String>::new());
}

#[tokio::test]
async fn a_dropped_stream_loses_and_repeats_no_message() {
    let (fake, hub) = followed().await;
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    fake.emit(
        "session.inbox.enqueued",
        json!({"sessionID": SESSION, "inboxID": "msg_1",
               "item": {"type": "user", "payload": {"text": "go"}, "delivery": "steer"}}),
    );
    fake.emit("session.text.started", part("msg_a", 0));
    fake.emit(
        "session.text.delta",
        with(part("msg_a", 0), json!({"delta": "Hel"})),
    );
    until_entries(&hub, "the first delta", |held| {
        texts(held, is_agent_message) == ["Hel"]
    })
    .await;

    fake.drop_event_streams();
    fake.set_messages(
        SESSION,
        vec![
            user("msg_1", "go"),
            assistant("msg_a", vec![text_part("Hello world")]),
            idle("msg_z"),
        ],
    );
    until("the reconnect", || fake.event_streams() == 2).await;

    let held = until_entries(&hub, "the turn's end", |held| turn_ends(held) == 1).await;
    assert_eq!(texts(&held, is_user_message), ["go"]);
    assert_eq!(texts(&held, is_agent_message), ["Hello world"]);
}

/// A followed session whose event stream fails after `silence` with nothing on it.
async fn followed_within(silence: Duration) -> (FakeOpenCode, Arc<Hub>) {
    let (fake, hub) = followed().await;
    hub.set_stream_silence(silence);
    fake.drop_event_streams();
    until("a stream under the new silence", || {
        fake.event_streams() == 2
    })
    .await;
    (fake, hub)
}

#[tokio::test]
async fn a_stream_gone_silent_is_reconnected_and_the_turn_it_missed_is_read() {
    let (fake, hub) = followed_within(Duration::from_millis(200)).await;
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    for _ in 0..200 {
        if opened(&hub).await.state.has_turn() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        opened(&hub).await.state,
        uniji_protocol::session::SessionState::Running,
        "the turn's start was heard"
    );

    fake.stall_event_streams();
    fake.set_messages(
        SESSION,
        vec![
            user("msg_1", "go"),
            assistant("msg_a", vec![text_part("Done.")]),
            idle("msg_z"),
        ],
    );
    fake.emit("session.execution.succeeded", json!({"sessionID": SESSION}));
    until("the reconnect", || fake.event_streams() == 3).await;

    let held = until_entries(&hub, "the turn's end", |held| turn_ends(held) == 1).await;
    assert_eq!(texts(&held, is_agent_message), ["Done."]);
    assert_eq!(
        opened(&hub).await.state,
        uniji_protocol::session::SessionState::Idle
    );
}

#[tokio::test]
async fn heartbeats_keep_a_quiet_stream_open() {
    let (fake, _hub) = followed_within(Duration::from_millis(300)).await;

    for _ in 0..12 {
        fake.heartbeat();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert_eq!(fake.event_streams(), 2);
}

#[tokio::test]
async fn deltas_after_a_reconnect_wait_for_the_parts_ended_text() {
    let (fake, hub) = followed().await;
    fake.emit("session.text.started", part("msg_a", 0));
    fake.emit(
        "session.text.delta",
        with(part("msg_a", 0), json!({"delta": "Hel"})),
    );
    until_entries(&hub, "the first delta", |held| {
        texts(held, is_agent_message) == ["Hel"]
    })
    .await;

    fake.drop_event_streams();
    until("the reconnect", || fake.event_streams() == 2).await;
    fake.emit(
        "session.text.delta",
        with(part("msg_a", 0), json!({"delta": "wor"})),
    );
    fake.emit(
        "session.text.ended",
        with(part("msg_a", 0), json!({"text": "Hello world"})),
    );

    let held = until_entries(&hub, "the ended text", |held| {
        texts(held, is_agent_message) == ["Hello world"]
    })
    .await;
    assert_eq!(texts(&held, is_agent_message), ["Hello world"]);
}

#[tokio::test]
async fn a_message_from_another_client_reaches_an_open_session_live() {
    let (fake, hub) = followed().await;

    fake.emit(
        "session.inbox.enqueued",
        json!({"sessionID": SESSION, "inboxID": "msg_tui",
               "item": {"type": "user", "payload": {"text": "from the TUI"}, "delivery": "steer"}}),
    );
    fake.emit("session.text.started", part("msg_b", 0));
    fake.emit(
        "session.text.ended",
        with(part("msg_b", 0), json!({"text": "Answer"})),
    );

    let held = until_entries(&hub, "the other client's turn", |held| {
        texts(held, is_agent_message) == ["Answer"]
    })
    .await;
    assert_eq!(texts(&held, is_user_message), ["from the TUI"]);
}

async fn opened_mid_stream_then_finished(running_text: &str) -> Vec<EntryBody> {
    let (fake, hub) = connected().await;
    fake.set_messages(
        SESSION,
        vec![
            user("msg_1", "hello"),
            assistant("msg_a", vec![text_part(running_text)]),
        ],
    );
    opened(&hub).await;
    until("the event stream", || fake.event_streams() == 1).await;
    fake.emit("session.text.started", part("msg_a", 0));
    fake.emit(
        "session.text.delta",
        with(part("msg_a", 0), json!({"delta": "Hel"})),
    );
    fake.emit(
        "session.text.delta",
        with(part("msg_a", 0), json!({"delta": "lo wor"})),
    );
    fake.emit(
        "session.text.delta",
        with(part("msg_a", 0), json!({"delta": "ld"})),
    );
    fake.emit(
        "session.text.ended",
        with(part("msg_a", 0), json!({"text": "Hello world"})),
    );
    until_entries(&hub, "the ended text", |held| {
        texts(held, is_agent_message) == ["Hello world"]
    })
    .await
}

#[tokio::test]
async fn a_session_read_mid_stream_finishes_the_partly_filled_part() {
    let held = opened_mid_stream_then_finished("Hel").await;
    assert_eq!(texts(&held, is_agent_message), ["Hello world"]);
}

#[tokio::test]
async fn a_session_read_mid_stream_finishes_the_empty_part() {
    let held = opened_mid_stream_then_finished("").await;
    assert_eq!(texts(&held, is_agent_message), ["Hello world"]);
}

#[tokio::test]
async fn a_partly_filled_part_read_on_reconnect_waits_for_its_ended_text() {
    let (fake, hub) = followed().await;
    fake.emit("session.text.started", part("msg_a", 0));
    fake.emit(
        "session.text.delta",
        with(part("msg_a", 0), json!({"delta": "Hel"})),
    );
    until_entries(&hub, "the first delta", |held| {
        texts(held, is_agent_message) == ["Hel"]
    })
    .await;

    fake.set_messages(
        SESSION,
        vec![assistant("msg_a", vec![text_part("Hello wo")])],
    );
    fake.drop_event_streams();
    until("the reconnect", || fake.event_streams() == 2).await;
    until_entries(&hub, "the read's text", |held| {
        texts(held, is_agent_message) == ["Hello wo"]
    })
    .await;
    fake.emit(
        "session.text.delta",
        with(part("msg_a", 0), json!({"delta": "lo wo"})),
    );
    fake.emit(
        "session.text.ended",
        with(part("msg_a", 0), json!({"text": "Hello world"})),
    );

    let held = until_entries(&hub, "the ended text", |held| {
        texts(held, is_agent_message) != ["Hello wo"]
    })
    .await;
    assert_eq!(texts(&held, is_agent_message), ["Hello world"]);
}

#[tokio::test]
async fn a_stored_placeholder_does_not_finish_a_part_still_streaming() {
    let (fake, hub) = followed().await;
    fake.emit("session.text.started", part("msg_a", 0));
    fake.emit(
        "session.text.delta",
        with(part("msg_a", 0), json!({"delta": "Hel"})),
    );
    until_entries(&hub, "the first delta", |held| {
        texts(held, is_agent_message) == ["Hel"]
    })
    .await;

    fake.set_messages(SESSION, vec![assistant("msg_a", vec![text_part("")])]);
    fake.drop_event_streams();
    until("the reconnect", || fake.event_streams() == 2).await;
    fake.emit(
        "session.text.ended",
        with(part("msg_a", 0), json!({"text": "Hello"})),
    );

    let held = until_entries(&hub, "the ended text", |held| {
        texts(held, is_agent_message) == ["Hello"]
    })
    .await;
    assert_eq!(texts(&held, is_agent_message), ["Hello"]);
}

#[tokio::test]
async fn re_reading_an_earlier_turns_end_does_not_close_the_running_one() {
    let (fake, hub) = connected().await;
    hub.set_reconnect_delay(Duration::from_millis(20));
    let messages = vec![
        user("msg_1", "first"),
        assistant("msg_2", vec![text_part("one")]),
        idle("msg_3"),
        user("msg_4", "second"),
    ];
    fake.set_messages(SESSION, messages.clone());
    opened(&hub).await;
    until("the event stream", || fake.event_streams() == 1).await;
    assert_eq!(
        opened(&hub).await.state,
        uniji_protocol::session::SessionState::Running
    );

    let mut grown = messages;
    grown.push(assistant("msg_5", vec![text_part("two")]));
    fake.set_messages(SESSION, grown);
    fake.drop_event_streams();
    until("the reconnect", || fake.event_streams() == 2).await;

    let held = until_entries(&hub, "the second turn's reply", |held| {
        texts(held, is_agent_message) == ["one", "two"]
    })
    .await;
    assert_eq!(turn_ends(&held), 1);
    assert_eq!(
        opened(&hub).await.state,
        uniji_protocol::session::SessionState::Running
    );
}

#[tokio::test]
async fn a_turn_that_ends_before_the_prompt_is_answered_stays_ended() {
    let (fake, hub) = followed().await;
    fake.emit(
        "session.inbox.enqueued",
        json!({"sessionID": SESSION, "inboxID": "msg_sent_1",
               "item": {"type": "user", "payload": {"text": "hi"}, "delivery": "steer"}}),
    );
    fake.emit("session.execution.succeeded", json!({"sessionID": SESSION}));
    until_entries(&hub, "the turn's end", |held| turn_ends(held) == 1).await;

    hub.prompt(PromptRequest::text(SESSION, "hi"), Withdrawal::never())
        .await
        .expect("accepted");

    assert_eq!(
        opened(&hub).await.state,
        uniji_protocol::session::SessionState::Idle
    );
}

#[tokio::test]
async fn a_history_longer_than_a_page_opens_whole() {
    let (fake, hub) = connected().await;
    fake.set_message_page_size(1);
    fake.set_messages(
        SESSION,
        vec![
            user("msg_1", "first"),
            assistant("msg_2", vec![text_part("reply")]),
            idle("msg_3"),
            user("msg_4", "second"),
        ],
    );

    let bodies = entries(&hub).await;

    assert_eq!(texts(&bodies, is_user_message), ["first", "second"]);
    assert_eq!(texts(&bodies, is_agent_message), ["reply"]);
    assert_eq!(turn_ends(&bodies), 1);
}

fn is_agent_thought(body: &EntryBody) -> bool {
    matches!(body, EntryBody::AgentThought(_))
}

/// The server counts text and reasoning parts apart, so one message's first reasoning
/// part and first text part are both ordinal 0.
fn stream_reasoning_then_text(fake: &FakeOpenCode) {
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    fake.emit("session.reasoning.started", part("msg_a", 0));
    fake.emit(
        "session.reasoning.delta",
        with(part("msg_a", 0), json!({"delta": "Looking"})),
    );
    fake.emit(
        "session.reasoning.ended",
        with(part("msg_a", 0), json!({"text": "Looking"})),
    );
    fake.emit("session.text.started", part("msg_a", 0));
    fake.emit(
        "session.text.delta",
        with(part("msg_a", 0), json!({"delta": "Do"})),
    );
    fake.emit(
        "session.text.delta",
        with(part("msg_a", 0), json!({"delta": "ne."})),
    );
    fake.emit(
        "session.text.ended",
        with(part("msg_a", 0), json!({"text": "Done."})),
    );
}

#[tokio::test]
async fn a_text_after_reasoning_in_one_message_streams_beside_it() {
    let (fake, hub) = followed().await;

    stream_reasoning_then_text(&fake);
    fake.emit("session.execution.succeeded", json!({"sessionID": SESSION}));

    let held = until_entries(&hub, "the turn's end", |held| turn_ends(held) == 1).await;
    assert_eq!(texts(&held, is_agent_thought), ["Looking"]);
    assert_eq!(texts(&held, is_agent_message), ["Done."]);
}

#[tokio::test]
async fn re_reading_a_streamed_reasoning_and_text_shows_each_once() {
    let (fake, hub) = followed().await;
    stream_reasoning_then_text(&fake);
    until_entries(&hub, "the streamed text", |held| {
        texts(held, is_agent_message) == ["Done."]
    })
    .await;

    fake.drop_event_streams();
    fake.set_messages(
        SESSION,
        vec![
            assistant(
                "msg_a",
                vec![
                    json!({"type": "reasoning", "text": "Looking"}),
                    text_part("Done."),
                ],
            ),
            idle("msg_z"),
        ],
    );
    until("the reconnect", || fake.event_streams() == 2).await;

    let held = until_entries(&hub, "the turn's end", |held| turn_ends(held) == 1).await;
    assert_eq!(texts(&held, is_agent_thought), ["Looking"]);
    assert_eq!(texts(&held, is_agent_message), ["Done."]);
}

fn role_of(bodies: &[EntryBody], call_id: &str) -> Option<Value> {
    bodies.iter().find_map(|body| match body {
        EntryBody::ToolCallUpdate(call) if call.tool_call_id.to_string() == call_id => call
            .meta
            .value()?
            .get("sh.uniji/toolCall")?
            .get("role")
            .cloned(),
        _ => None,
    })
}

fn colour_question(multiple: bool) -> Value {
    json!({"questions": [{
        "question": "Which colour do you prefer?",
        "header": "Colour preference",
        "options": [
            {"label": "Red", "description": "Warm and bold"},
            {"label": "Blue", "description": "Cool and steady"}
        ],
        "multiple": multiple
    }]})
}

#[tokio::test]
async fn a_question_call_carries_what_was_asked_and_answered() {
    let (fake, hub) = followed().await;

    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    let call = json!({"sessionID": SESSION, "assistantMessageID": "msg_a", "id": "call_q"});
    fake.emit(
        "session.tool.input.started",
        with(call.clone(), json!({"name": "question"})),
    );
    fake.emit(
        "session.tool.called",
        with(call.clone(), json!({"input": colour_question(false)})),
    );
    fake.emit(
        "session.tool.success",
        with(
            call,
            json!({"content": [{"type": "text", "text": "User has answered your questions"}],
                   "metadata": {"answers": [["Blue"]]}}),
        ),
    );
    fake.emit("session.execution.succeeded", json!({"sessionID": SESSION}));

    let held = until_entries(&hub, "the turn's end", |held| turn_ends(held) == 1).await;
    let _snapshots = snapshots().bind_to_scope();
    assert_json_snapshot!(role_of(&held, "call_q"));
}

#[tokio::test]
async fn a_stored_question_joins_its_picks_as_the_server_does() {
    let (fake, hub) = connected().await;
    fake.set_messages(
        SESSION,
        vec![
            assistant(
                "msg_a",
                vec![
                    json!({"type": "tool", "id": "call_q", "name": "question", "state": {
                    "status": "completed", "input": colour_question(true),
                    "content": [{"type": "text", "text": "User has answered your questions"}],
                    "metadata": {"answers": [["Red", "Cyan"]]}}}),
                ],
            ),
            idle("msg_z"),
        ],
    );

    let held = entries(&hub).await;

    let role = role_of(&held, "call_q").expect("a role");
    assert_eq!(role["questions"][0]["multiSelect"], json!(true));
    assert_eq!(role["questions"][0]["answer"], json!("Red, Cyan"));
}

#[tokio::test]
async fn another_tool_carries_no_role() {
    let (fake, hub) = connected().await;
    fake.set_messages(
        SESSION,
        vec![assistant(
            "msg_a",
            vec![
                json!({"type": "tool", "id": "call_1", "name": "shell", "state": {
                "status": "completed", "input": {"command": "ls"},
                "content": [{"type": "text", "text": "a.rs"}]}}),
            ],
        )],
    );

    assert_eq!(role_of(&entries(&hub).await, "call_1"), None);
}

async fn next_changed(events: &mut broadcast::Receiver<Emitted>) -> Emitted {
    loop {
        let emitted = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("an event within 5s")
            .expect("an open channel");
        if matches!(emitted.0, Event::SessionChanged(_)) {
            return emitted;
        }
    }
}

async fn turn_running(fake: &FakeOpenCode, hub: &Hub) {
    fake.emit("session.inbox.enqueued", enqueued("msg_0", "go", "steer"));
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    for _ in 0..200 {
        if opened(hub).await.state.has_turn() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for the turn to run");
}

fn enqueued(id: &str, text: &str, delivery: &str) -> Value {
    json!({"sessionID": SESSION, "inboxID": id,
           "item": {"type": "user", "payload": {"text": text}, "delivery": delivery}})
}

fn inbox_ref(id: &str) -> Value {
    json!({"sessionID": SESSION, "inboxID": id})
}

const INBOX_CANCEL_ROUTE: &str = "DELETE /api/session/ses_1/inbox/msg_sent_1";

fn cancelled_item() -> (String, String) {
    (SESSION.into(), "msg_sent_1".into())
}

fn last_message_id(held: &[EntryBody]) -> String {
    match held.last() {
        Some(EntryBody::UserMessage(message)) => message.message_id.to_string(),
        other => panic!("not a user message: {other:?}"),
    }
}

fn steer_params(text: &str) -> PromptRequest {
    PromptRequest::text(SESSION, text).steering()
}

fn message_id(reply: &Value) -> &str {
    reply["messageId"].as_str().expect("a prompt result")
}

#[tokio::test]
async fn a_prompt_to_an_idle_session_names_no_delivery() {
    let (fake, hub) = followed().await;

    hub.prompt(PromptRequest::text(SESSION, "hello"), Withdrawal::never())
        .await
        .expect("accepted");

    assert!(fake.prompts()[0].1.get("delivery").is_none());
}

#[tokio::test]
async fn a_prompt_mid_turn_queues_and_waits_to_be_handed_over() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    let (_withdraw, queued, withdrawal) = Withdrawal::new();
    let sending = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.prompt(PromptRequest::text(SESSION, "next"), withdrawal)
                .await
        }
    });

    queued.await.expect("the prompt queued");
    assert_eq!(fake.prompts()[0].1["delivery"], "queue");
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_sent_1", "next", "queue"),
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!sending.is_finished());
    assert_eq!(
        texts(&entries(&hub).await, is_user_message),
        ["go"],
        "a queued prompt joins no turn before it is handed over"
    );

    fake.emit("session.execution.succeeded", json!({"sessionID": SESSION}));
    fake.emit("session.inbox.delivered", inbox_ref("msg_sent_1"));
    sending.await.expect("joined").expect("answered");

    let held = entries(&hub).await;
    assert_eq!(texts(&held, is_user_message), ["go", "next"]);
    assert!(matches!(held.last(), Some(EntryBody::UserMessage(_))));
}

#[tokio::test]
async fn a_queued_prompt_the_server_cancels_is_answered_cancelled() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    let (_withdraw, queued, withdrawal) = Withdrawal::new();
    let sending = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.prompt(PromptRequest::text(SESSION, "next"), withdrawal)
                .await
        }
    });

    queued.await.expect("the prompt queued");
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_sent_1", "next", "queue"),
    );
    fake.emit("session.inbox.cancelled", inbox_ref("msg_sent_1"));

    let error = sending.await.expect("joined").expect_err("cancelled");
    assert_eq!(error.code, error_code::REQUEST_CANCELLED);
    assert_eq!(texts(&entries(&hub).await, is_user_message), ["go"]);
}

#[tokio::test]
async fn a_withdrawn_queued_prompt_is_cancelled_in_the_inbox() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    let (withdraw, queued, withdrawal) = Withdrawal::new();
    let sending = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.prompt(PromptRequest::text(SESSION, "next"), withdrawal)
                .await
        }
    });
    queued.await.expect("accepted");
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_sent_1", "next", "queue"),
    );

    withdraw.send(()).expect("still waiting");
    until("the cancel", || fake.inbox_cancels() == [cancelled_item()]).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !sending.is_finished(),
        "the event says what the item came to"
    );
    fake.emit("session.inbox.cancelled", inbox_ref("msg_sent_1"));

    let error = sending.await.expect("joined").expect_err("cancelled");
    assert_eq!(error.code, error_code::REQUEST_CANCELLED);
    assert_eq!(texts(&entries(&hub).await, is_user_message), ["go"]);
}

#[tokio::test]
async fn a_withdrawn_steer_is_cancelled_in_the_inbox() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    let (withdraw, accepted, withdrawal) = Withdrawal::new();
    let steering = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { hub.steer(steer_params("never mind"), withdrawal).await }
    });
    accepted.await.expect("accepted");
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_sent_1", "never mind", "steer"),
    );

    withdraw.send(()).expect("still waiting");
    until("the cancel", || fake.inbox_cancels() == [cancelled_item()]).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !steering.is_finished(),
        "the event says what the item came to"
    );
    fake.emit("session.inbox.cancelled", inbox_ref("msg_sent_1"));

    let error = steering.await.expect("joined").expect_err("cancelled");
    assert_eq!(error.code, error_code::REQUEST_CANCELLED);
    assert_eq!(texts(&entries(&hub).await, is_user_message), ["go"]);
}

/// `OpenCode` answers the cancel of a delivered item as any other, so only the stream says which
/// came first (`session.inbox.cancel`, read 2026-11-25 in 2.2.6).
#[tokio::test]
async fn a_withdrawal_that_loses_to_the_delivery_is_answered_with_its_message_id() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    fake.hold(INBOX_CANCEL_ROUTE);
    let (withdraw, queued, withdrawal) = Withdrawal::new();
    let sending = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.prompt(PromptRequest::text(SESSION, "next"), withdrawal)
                .await
        }
    });
    queued.await.expect("accepted");
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_sent_1", "next", "queue"),
    );

    withdraw.send(()).expect("still waiting");
    until("the cancel", || fake.parked(INBOX_CANCEL_ROUTE) == 1).await;
    fake.emit("session.execution.succeeded", json!({"sessionID": SESSION}));
    fake.emit("session.inbox.delivered", inbox_ref("msg_sent_1"));

    let reply = tokio::time::timeout(Duration::from_secs(5), sending)
        .await
        .expect("answered before the cancel is")
        .expect("joined")
        .expect("answered");
    let held = entries(&hub).await;
    assert_eq!(texts(&held, is_user_message), ["go", "next"]);
    assert_eq!(last_message_id(&held), message_id(&reply));
    fake.release(INBOX_CANCEL_ROUTE);
}

#[tokio::test]
async fn a_withdrawn_steer_that_loses_to_the_delivery_joins_the_turn() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    let (withdraw, accepted, withdrawal) = Withdrawal::new();
    let steering = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { hub.steer(steer_params("and the tests"), withdrawal).await }
    });
    accepted.await.expect("accepted");
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_sent_1", "and the tests", "steer"),
    );

    withdraw.send(()).expect("still waiting");
    until("the cancel", || fake.inbox_cancels() == [cancelled_item()]).await;
    fake.emit("session.inbox.delivered", inbox_ref("msg_sent_1"));

    let reply = steering.await.expect("joined").expect("answered");
    let held = entries(&hub).await;
    assert_eq!(texts(&held, is_user_message), ["go", "and the tests"]);
    assert_eq!(last_message_id(&held), message_id(&reply));
}

#[tokio::test]
async fn a_withdrawal_the_server_refuses_leaves_the_prompt_queued() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    fake.refuse_inbox_cancels(500);
    let (withdraw, queued, withdrawal) = Withdrawal::new();
    let sending = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.prompt(PromptRequest::text(SESSION, "next"), withdrawal)
                .await
        }
    });
    queued.await.expect("accepted");
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_sent_1", "next", "queue"),
    );

    withdraw.send(()).expect("still waiting");
    until("the cancel", || fake.inbox_cancels() == [cancelled_item()]).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !sending.is_finished(),
        "the event says what the item came to"
    );
    fake.emit("session.execution.succeeded", json!({"sessionID": SESSION}));
    fake.emit("session.inbox.delivered", inbox_ref("msg_sent_1"));

    let reply = sending.await.expect("joined").expect("answered");
    let held = entries(&hub).await;
    assert_eq!(texts(&held, is_user_message), ["go", "next"]);
    assert_eq!(last_message_id(&held), message_id(&reply));
}

/// The server can end the turn before it admits a steer, and the stream can say both after the
/// withdrawal went out.
#[tokio::test]
async fn a_steer_withdrawn_as_its_turn_ends_is_not_recorded() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    let (withdraw, accepted, withdrawal) = Withdrawal::new();
    let steering = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { hub.steer(steer_params("never mind"), withdrawal).await }
    });
    accepted.await.expect("accepted");

    withdraw.send(()).expect("still waiting");
    until("the cancel", || fake.inbox_cancels() == [cancelled_item()]).await;
    fake.emit("session.execution.succeeded", json!({"sessionID": SESSION}));
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_sent_1", "never mind", "steer"),
    );
    fake.emit("session.inbox.cancelled", inbox_ref("msg_sent_1"));

    let error = steering.await.expect("joined").expect_err("cancelled");
    assert_eq!(error.code, error_code::REQUEST_CANCELLED);
    assert_eq!(texts(&entries(&hub).await, is_user_message), ["go"]);
}

/// The item would otherwise still run, though the request cannot be told what became of it.
#[tokio::test]
async fn a_withdrawal_received_before_the_stream_drops_is_still_sent() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    fake.hold(PROMPT_ROUTE);
    let (withdraw, _queued, withdrawal) = Withdrawal::new();
    let sending = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.prompt(PromptRequest::text(SESSION, "next"), withdrawal)
                .await
        }
    });
    until("the prompt", || fake.parked(PROMPT_ROUTE) == 1).await;

    withdraw.send(()).expect("still waiting");
    fake.drop_event_streams();
    until("the reconnect", || fake.event_streams() == 2).await;
    fake.release(PROMPT_ROUTE);

    let error = sending.await.expect("joined").expect_err("lost");
    assert_eq!(error.code, error_code::AGENT_UNAVAILABLE);
    assert_eq!(fake.inbox_cancels(), [cancelled_item()]);
}

/// Without it a client that did not start the turn never learns one runs, so it
/// offers neither steer nor stop. The protocol specification's *Session state* page, §
/// `_sh.uniji/session/changed`.
#[tokio::test]
async fn a_started_turn_is_published_as_a_running_row() {
    let (fake, hub) = followed().await;
    let mut events = hub.events();

    turn_running(&fake, &hub).await;

    let (event, _) = next_changed(&mut events).await;
    let Event::SessionChanged(changed) = event else {
        panic!("not a changed row");
    };
    assert_eq!(*changed.session.status(), SessionState::Running);
}

#[tokio::test]
async fn a_steer_with_no_turn_running_is_a_prompt() {
    let (fake, hub) = followed().await;

    let reply = hub
        .steer(steer_params("and the tests"), Withdrawal::never())
        .await
        .expect("accepted");

    assert!(fake.prompts()[0].1.get("delivery").is_none());
    let held = entries(&hub).await;
    assert_eq!(texts(&held, is_user_message), ["and the tests"]);
    assert_ne!(message_id(&reply), "");
}

#[tokio::test]
async fn a_steer_delivered_before_the_turn_ends_joins_it() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    let steering = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.steer(steer_params("and the tests"), Withdrawal::never())
                .await
        }
    });

    until("the steer", || !fake.prompts().is_empty()).await;
    assert_eq!(fake.prompts()[0].1["delivery"], "steer");
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_sent_1", "and the tests", "steer"),
    );
    fake.emit("session.inbox.delivered", inbox_ref("msg_sent_1"));

    let reply = steering.await.expect("joined").expect("answered");
    let held = entries(&hub).await;
    assert!(
        matches!(held.last(), Some(EntryBody::UserMessage(message))
            if message.message_id.to_string() == message_id(&reply)),
        "{held:?}"
    );
    assert_eq!(texts(&held, is_user_message), ["go", "and the tests"]);
    assert_eq!(turn_ends(&held), 0);
}

/// `OpenCode` holds a steer until the turn's next step boundary, so the requests behind it
/// are served once it is accepted. `docs/protocol/transports.md` § Ordering
#[tokio::test]
async fn an_accepted_steer_says_so_before_it_is_delivered() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    let (_withdraw, accepted, withdrawal) = Withdrawal::new();
    let steering = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { hub.steer(steer_params("and the tests"), withdrawal).await }
    });

    tokio::time::timeout(Duration::from_secs(5), accepted)
        .await
        .expect("accepted before delivery")
        .expect("signalled");
    assert!(!steering.is_finished());
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_sent_1", "and the tests", "steer"),
    );
    fake.emit("session.inbox.delivered", inbox_ref("msg_sent_1"));

    let reply = steering.await.expect("joined").expect("answered");
    assert_ne!(message_id(&reply), "");
}

/// `OpenCode` promotes every steer ahead of what it queued (`SessionInbox.nextPromotable`, read
/// 2026-11-25 in 2.2.6).
#[tokio::test]
async fn a_steer_whose_turn_ends_first_passes_the_queued_prompt() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    let queued = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.prompt(PromptRequest::text(SESSION, "queued"), Withdrawal::never())
                .await
        }
    });
    until("the queued prompt", || fake.prompts().len() == 1).await;
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_sent_1", "queued", "queue"),
    );
    let steering = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.steer(steer_params("instead"), Withdrawal::never())
                .await
        }
    });
    until("the steer", || fake.prompts().len() == 2).await;
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_sent_2", "instead", "steer"),
    );

    fake.emit(
        "session.execution.interrupted",
        json!({"sessionID": SESSION, "reason": "user"}),
    );
    fake.emit("session.inbox.delivered", inbox_ref("msg_sent_2"));
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    steering.await.expect("joined").expect("answered");
    assert!(!queued.is_finished());
    fake.emit("session.execution.succeeded", json!({"sessionID": SESSION}));
    fake.emit("session.inbox.delivered", inbox_ref("msg_sent_1"));
    queued.await.expect("joined").expect("answered");

    let held = entries(&hub).await;
    assert_eq!(texts(&held, is_user_message), ["go", "instead", "queued"]);
    assert_eq!(turn_ends(&held), 2);
    assert_eq!(fake.prompts().len(), 2, "neither is sent twice");
}

#[tokio::test]
async fn a_listed_session_can_be_steered() {
    let (fake, hub) = connected().await;
    fake.set_pages(vec![vec![json!({
        "id": SESSION, "time": {"created": 1}, "location": {"directory": "/tmp"},
    })]]);

    let listed = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("listed");

    let sessions: ListSessionsResponse = serde_json::from_value(listed).expect("sessions");
    assert!(sessions.sessions[0].uniji.capabilities.steer.is_some());
}

#[tokio::test]
async fn a_steer_the_server_cancels_is_not_recorded() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    let steering = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.steer(steer_params("never mind"), Withdrawal::never())
                .await
        }
    });

    until("the steer", || !fake.prompts().is_empty()).await;
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_sent_1", "never mind", "steer"),
    );
    fake.emit("session.inbox.cancelled", inbox_ref("msg_sent_1"));

    let error = steering.await.expect("joined").expect_err("cancelled");
    assert_eq!(error.code, error_code::REQUEST_CANCELLED);
    assert_eq!(texts(&entries(&hub).await, is_user_message), ["go"]);
}

#[tokio::test]
async fn a_queued_prompt_is_answered_unreachable_when_the_stream_drops() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    let (_withdraw, queued, withdrawal) = Withdrawal::new();
    let sending = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.prompt(PromptRequest::text(SESSION, "next"), withdrawal)
                .await
        }
    });

    queued.await.expect("the prompt queued");
    fake.drop_event_streams();

    let error = sending.await.expect("joined").expect_err("lost");
    assert_eq!(error.code, error_code::AGENT_UNAVAILABLE);
}

const SENDER: &str = "ses_01JCAAAAAAAAAAAAAAAAAAAAAA";

/// Each prompt's sending session, `None` for a person's.
fn senders(bodies: &[EntryBody]) -> Vec<Option<String>> {
    bodies
        .iter()
        .filter_map(|body| match body {
            EntryBody::UserMessage(_) => Some(None),
            EntryBody::SessionMessage(message) => {
                Some(message.sender_session_id.value().map(ToString::to_string))
            }
            _ => None,
        })
        .collect()
}

fn naming(sender: &str) -> PromptRequest {
    let mut request = PromptRequest::text(SESSION, "from another session");
    uniji_protocol::prompt::name_sender(&mut request.meta, sender.into());
    request
}

#[tokio::test]
async fn a_prompt_naming_a_sender_sends_it_as_metadata_and_folds_its_session_message() {
    let (fake, hub) = followed().await;

    hub.prompt(naming(SENDER), Withdrawal::never())
        .await
        .expect("accepted");

    assert_eq!(
        fake.prompts()[0].1["metadata"],
        json!({"sh.uniji/message": {"sender": {"sessionId": SENDER, "title": "Fix the parser"}}})
    );
    assert_eq!(senders(&entries(&hub).await), [Some(SENDER.to_string())]);
}

#[tokio::test]
async fn a_stored_message_carrying_a_sender_reads_back_as_its_session_message() {
    let (fake, hub) = connected().await;
    fake.set_messages(
        SESSION,
        vec![
            with(
                user("msg_1", "from another session"),
                json!({"metadata": {"sh.uniji/message": {"sender": {"sessionId": SENDER, "title": "Fix the parser"}}}}),
            ),
            user("msg_2", "typed"),
        ],
    );

    let held = opened(&hub).await;

    let bodies: Vec<_> = held
        .transcript
        .into_iter()
        .map(|entry| entry.body)
        .collect();
    assert_eq!(senders(&bodies), [Some(SENDER.to_string()), None]);
}

#[tokio::test]
async fn a_prompt_naming_an_unlisted_sender_is_refused_unsent() {
    let (fake, hub) = followed().await;

    let error = hub
        .prompt(naming("ses_gone"), Withdrawal::never())
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(fake.prompts(), Vec::new());
}

#[tokio::test]
async fn a_steer_naming_a_sender_records_it() {
    let (fake, hub) = followed().await;
    turn_running(&fake, &hub).await;
    let mut steer = steer_params("and the tests");
    uniji_protocol::prompt::name_sender(&mut steer.meta, SENDER.into());
    let steering = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { hub.steer(steer, Withdrawal::never()).await }
    });

    until("the steer", || !fake.prompts().is_empty()).await;
    let sent = fake.prompts()[0].1.clone();
    assert_eq!(
        sent["metadata"]["sh.uniji/message"]["sender"]["title"],
        "Fix the parser"
    );
    let mut echoed = enqueued("msg_sent_1", "and the tests", "steer");
    echoed["item"]["payload"]["metadata"] = sent["metadata"].clone();
    fake.emit("session.inbox.enqueued", echoed);
    fake.emit("session.inbox.delivered", inbox_ref("msg_sent_1"));

    steering.await.expect("joined").expect("answered");
    assert_eq!(
        senders(&entries(&hub).await),
        [None, Some(SENDER.to_string())]
    );
}

#[tokio::test]
async fn an_open_reads_its_snapshot_under_the_hold() {
    let (fake, hub) = connected().await;
    fake.set_messages(SESSION, Vec::new());
    let (hold, _holds) = SnapshotHold::new();
    let request = OpenSessionRequest {
        session_id: SESSION.into(),
        limit: None,
    };
    hub.open_session(request, &hold).await.expect("opened");
    assert!(hold.is_held());
}

const PROMPT_ROUTE: &str = "POST /api/session/ses_1/prompt";

#[tokio::test]
async fn a_cancel_while_opencode_takes_a_prompt_stops_the_turn_it_opens() {
    let (fake, hub) = followed().await;
    fake.hold(PROMPT_ROUTE);
    let sending = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.prompt(PromptRequest::text(SESSION, "go"), Withdrawal::never())
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while fake.parked(PROMPT_ROUTE) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("OpenCode heard the prompt");

    hub.cancel(CancelSessionNotification::new(SESSION))
        .await
        .expect("an accepted prompt is cancellable");
    assert_eq!(fake.interrupts(), Vec::<String>::new());
    fake.release(PROMPT_ROUTE);

    sending.await.expect("joined").expect("handed over");
    assert_eq!(fake.interrupts(), [SESSION]);
}
