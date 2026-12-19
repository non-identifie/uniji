//! `OpenCode`'s commands: offered from `GET /api/command`, refreshed on `command.updated`, and run
//! through `POST /api/session/{id}/command`.

use std::path::PathBuf;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_opencode::Hub;
use uniji_opencode::testing::FakeOpenCode;
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::envelope::error_code;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::session::{
    NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse,
};
use uniji_protocol::session_options::SessionOptionsRequest;
use uniji_server::backend::{Emitted, Withdrawal};
use uniji_server::snapshot::SnapshotHold;

use crate::common::connected;

const SESSION: &str = "ses_cmd";

fn review_and_goal() -> Vec<Value> {
    vec![
        json!({"name": "review", "description": "Review the diff"}),
        json!({"name": "goal"}),
    ]
}

fn names(commands: &[v2::AvailableCommand]) -> Vec<String> {
    commands
        .iter()
        .map(|command| {
            serde_json::to_value(command).expect("serialises")["name"]
                .as_str()
                .expect("a name")
                .to_string()
        })
        .collect()
}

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

async fn held() -> (FakeOpenCode, std::sync::Arc<Hub>) {
    let (fake, hub) = connected().await;
    fake.set_messages(SESSION, Vec::new());
    fake.set_commands(review_and_goal());
    (fake, hub)
}

fn users(opened: &OpenSessionResponse) -> Vec<String> {
    opened
        .transcript
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::UserMessage(_)))
        .filter_map(|entry| entry.body.text())
        .collect()
}

fn enqueued(id: &str, text: &str) -> Value {
    json!({"sessionID": SESSION, "inboxID": id,
           "item": {"type": "user", "payload": {"text": text}, "delivery": "steer"}})
}

async fn until_commands_changed(events: &mut broadcast::Receiver<Emitted>) -> Vec<String> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let (Event::SessionCommandsChanged(changed), _) = events.recv().await.expect("open")
            {
                assert_eq!(changed.session_id, SESSION);
                return names(&changed.update.available_commands);
            }
        }
    })
    .await
    .expect("a commands change")
}

async fn until_users(hub: &Hub, ready: impl Fn(&[String]) -> bool) -> Vec<String> {
    for _ in 0..200 {
        let held = users(&opened(hub).await);
        if ready(&held) {
            return held;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!(
        "timed out waiting for the user messages: {:?}",
        users(&opened(hub).await)
    );
}

async fn until_streams(fake: &FakeOpenCode, count: usize) {
    for _ in 0..200 {
        if fake.event_streams() >= count {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for event stream {count}");
}

async fn until_parked(fake: &FakeOpenCode, route: &str) {
    for _ in 0..200 {
        if fake.parked(route) > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {route}");
}

async fn until_reads(fake: &FakeOpenCode, count: usize) {
    for _ in 0..200 {
        if fake.commands_read() >= count {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for command read {count}");
}

/// The session's turn started, so every event emitted before that one has been folded.
async fn until_running(hub: &Hub) {
    for _ in 0..200 {
        if opened(hub).await.state.has_turn() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for the turn to start");
}

#[tokio::test]
async fn an_opened_session_offers_the_commands_of_its_location() {
    let (_fake, hub) = held().await;

    assert_eq!(
        names(&opened(&hub).await.available_commands),
        ["review", "goal"]
    );
}

#[tokio::test]
async fn a_location_with_no_commands_offers_none() {
    let (fake, hub) = connected().await;
    fake.set_messages(SESSION, Vec::new());

    assert_eq!(
        names(&opened(&hub).await.available_commands),
        [] as [String; 0]
    );
}

#[tokio::test]
async fn a_new_session_and_a_previewed_one_offer_the_commands() {
    let (_server, hub) = held().await;
    let params = NewSessionRequest {
        cwd: Some(PathBuf::from("/Users/demo/Code/app")),
        ..NewSessionRequest::default()
    };

    let created: NewSessionResponse =
        serde_json::from_value(hub.new_session(params).await.expect("created")).expect("result");
    let previewed = hub
        .session_options(SessionOptionsRequest {
            cwd: Some(PathBuf::from("/Users/demo/Code/app")),
            ..SessionOptionsRequest::default()
        })
        .await
        .expect("previewed");

    assert_eq!(names(&created.available_commands), ["review", "goal"]);
    assert_eq!(previewed["availableCommands"][0]["name"], "review");
}

#[tokio::test]
async fn a_changed_set_is_pushed_to_the_held_session() {
    let (fake, hub) = held().await;
    opened(&hub).await;
    let mut events = hub.events();
    fake.set_commands(vec![json!({"name": "ship", "description": "Ship it"})]);

    fake.emit("command.updated", json!({}));

    assert_eq!(until_commands_changed(&mut events).await, ["ship"]);
    assert_eq!(names(&opened(&hub).await.available_commands), ["ship"]);
}

#[tokio::test]
async fn an_unchanged_set_pushes_nothing() {
    let (fake, hub) = held().await;
    opened(&hub).await;
    let reads = fake.commands_read();
    let mut events = hub.events();

    fake.emit("command.updated", json!({}));
    for _ in 0..200 {
        if fake.commands_read() > reads {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert!(fake.commands_read() > reads, "the list was read again");
    while let Ok((event, _)) = events.try_recv() {
        assert!(
            !matches!(event, Event::SessionCommandsChanged(_)),
            "pushed an unchanged set"
        );
    }
}

#[tokio::test]
async fn a_set_changed_while_the_stream_was_down_is_pushed_after_the_reconnect() {
    let (fake, hub) = held().await;
    hub.set_reconnect_delay(Duration::from_millis(10));
    until_streams(&fake, 1).await;
    opened(&hub).await;
    let mut events = hub.events();

    fake.set_commands(vec![json!({"name": "ship", "description": "Ship it"})]);
    fake.drop_event_streams();

    assert_eq!(until_commands_changed(&mut events).await, ["ship"]);
    assert_eq!(names(&opened(&hub).await.available_commands), ["ship"]);
}

#[tokio::test]
async fn a_list_that_cannot_be_read_on_the_reconnect_leaves_the_held_one() {
    let (fake, hub) = held().await;
    hub.set_reconnect_delay(Duration::from_millis(10));
    until_streams(&fake, 1).await;
    opened(&hub).await;
    let reads = fake.commands_read();
    let streams = fake.event_streams();
    let mut events = hub.events();

    fake.fail_command_reads(usize::MAX);
    fake.drop_event_streams();
    until_streams(&fake, streams + 1).await;
    until_reads(&fake, reads + 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert_eq!(
        names(&opened(&hub).await.available_commands),
        ["review", "goal"]
    );
    while let Ok((event, _)) = events.try_recv() {
        assert!(
            !matches!(event, Event::SessionCommandsChanged(_)),
            "pushed a set that could not be read"
        );
    }
}

#[tokio::test]
async fn a_list_that_cannot_be_read_on_a_change_leaves_the_held_one() {
    let (fake, hub) = held().await;
    until_streams(&fake, 1).await;
    opened(&hub).await;
    let reads = fake.commands_read();

    fake.fail_command_reads(usize::MAX);
    fake.emit("command.updated", json!({}));
    until_reads(&fake, reads + 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert_eq!(
        names(&opened(&hub).await.available_commands),
        ["review", "goal"]
    );
}

#[tokio::test]
async fn a_set_changed_while_a_session_opens_reaches_it() {
    let (fake, hub) = held().await;
    until_streams(&fake, 1).await;
    let history = format!("GET /api/session/{SESSION}/message");
    fake.hold(&history);
    let mut events = hub.events();
    let opening = tokio::spawn({
        let hub = std::sync::Arc::clone(&hub);
        async move { opened(&hub).await }
    });
    until_parked(&fake, &history).await;

    fake.set_commands(vec![json!({"name": "ship", "description": "Ship it"})]);
    fake.emit("command.updated", json!({}));
    tokio::time::sleep(Duration::from_millis(100)).await;
    fake.release(&history);
    opening.await.expect("opened");

    assert_eq!(until_commands_changed(&mut events).await, ["ship"]);
}

#[tokio::test]
async fn a_picked_command_runs_on_its_route_and_folds_one_user_message() {
    let (fake, hub) = held().await;
    opened(&hub).await;

    hub.prompt(
        PromptRequest::text(SESSION, "/review src/lib.rs"),
        Withdrawal::never(),
    )
    .await
    .expect("accepted");
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_1", "Review src/lib.rs against the plan."),
    );
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));

    assert_eq!(
        fake.command_runs(),
        [(
            SESSION.to_string(),
            json!({"name": "review", "text": "src/lib.rs"})
        )]
    );
    assert!(fake.prompts().is_empty(), "nothing went to /prompt");
    until_running(&hub).await;
    assert_eq!(users(&opened(&hub).await), ["/review src/lib.rs"]);
}

#[tokio::test]
async fn text_naming_no_listed_command_is_an_ordinary_prompt() {
    let (fake, hub) = held().await;
    opened(&hub).await;

    hub.prompt(
        PromptRequest::text(SESSION, "/compact now"),
        Withdrawal::never(),
    )
    .await
    .expect("accepted");

    assert_eq!(fake.command_runs(), Vec::<(String, Value)>::new());
    assert_eq!(fake.prompts()[0].1["text"], "/compact now");
}

#[tokio::test]
async fn a_command_that_admitted_nothing_swallows_no_later_message() {
    let (fake, hub) = held().await;
    opened(&hub).await;
    hub.prompt(PromptRequest::text(SESSION, "/goal"), Withdrawal::never())
        .await
        .expect("accepted");

    hub.prompt(PromptRequest::text(SESSION, "hello"), Withdrawal::never())
        .await
        .expect("accepted");
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_other", "from elsewhere"),
    );
    fake.emit(
        "session.inbox.delivered",
        json!({"sessionID": SESSION, "inboxID": "msg_other"}),
    );

    let held = until_users(&hub, |users| users.len() == 3).await;
    assert_eq!(held, ["/goal", "hello", "from elsewhere"]);
}

#[tokio::test]
async fn a_command_is_refused_while_a_turn_runs() {
    let (fake, hub) = held().await;
    opened(&hub).await;
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    until_running(&hub).await;

    let refused = hub
        .prompt(PromptRequest::text(SESSION, "/goal"), Withdrawal::never())
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::TURN_RUNNING);
    assert_eq!(fake.command_runs(), Vec::<(String, Value)>::new());
}

#[tokio::test]
async fn a_cancel_while_opencode_takes_a_command_stops_the_turn_it_opens() {
    const COMMAND: &str = "POST /api/session/ses_cmd/command";
    let (fake, hub) = held().await;
    opened(&hub).await;
    fake.hold(COMMAND);
    let sending = tokio::spawn({
        let hub = std::sync::Arc::clone(&hub);
        async move {
            hub.prompt(PromptRequest::text(SESSION, "/goal"), Withdrawal::never())
                .await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while fake.parked(COMMAND) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("OpenCode heard the command");

    hub.cancel(uniji_protocol::prompt::CancelSessionNotification::new(
        SESSION,
    ))
    .await
    .expect("an accepted command is cancellable");
    fake.release(COMMAND);

    sending.await.expect("joined").expect("handed over");
    assert_eq!(fake.interrupts(), [SESSION]);
}

#[tokio::test]
async fn a_command_gone_from_opencode_is_a_backend_failure() {
    let (fake, hub) = held().await;
    opened(&hub).await;
    fake.set_commands(Vec::new());

    let refused = hub
        .prompt(PromptRequest::text(SESSION, "/goal"), Withdrawal::never())
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::AGENT_UNAVAILABLE);
    assert_eq!(users(&opened(&hub).await), [] as [String; 0]);
}

#[tokio::test]
async fn commands_posted_before_their_items_arrive_each_fold_their_own() {
    let (fake, hub) = held().await;
    opened(&hub).await;
    for typed in ["/review a", "/goal b"] {
        hub.prompt(PromptRequest::text(SESSION, typed), Withdrawal::never())
            .await
            .expect("accepted");
    }

    fake.emit("session.inbox.enqueued", enqueued("msg_1", "Review a."));
    fake.emit("session.inbox.enqueued", enqueued("msg_2", "Goal: b."));
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    until_running(&hub).await;

    assert_eq!(users(&opened(&hub).await), ["/review a", "/goal b"]);
}

#[tokio::test]
async fn an_item_missed_while_the_stream_was_down_folds_onto_its_command() {
    let (fake, hub) = held().await;
    opened(&hub).await;
    hub.prompt(
        PromptRequest::text(SESSION, "/review a"),
        Withdrawal::never(),
    )
    .await
    .expect("accepted");
    let streams = fake.event_streams();

    fake.push_message(
        SESSION,
        json!({"id": "msg_1", "type": "user", "text": "Review a.", "time": {"created": 1}}),
    );
    fake.drop_event_streams();
    for _ in 0..200 {
        if fake.event_streams() > streams {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    fake.emit(
        "session.inbox.enqueued",
        enqueued("msg_other", "from elsewhere"),
    );
    fake.emit(
        "session.inbox.delivered",
        json!({"sessionID": SESSION, "inboxID": "msg_other"}),
    );

    let held = until_users(&hub, |users| users.len() == 2).await;
    assert_eq!(held, ["/review a", "from elsewhere"]);
}
