//! A dashboard socket that drops, against the recorded tape.

use crate::common;

use std::time::Duration;

use serde_json::{Value, json};
use uniji_protocol::backend::BackendLink;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::event::Event;
use uniji_protocol::session::ListSessionsRequest;
use uniji_server::backend::Backend;

use common::{HANG_GUARD, TAPE, interruptible, opened, prompt, session, until, until_tool_call};

async fn status_of(hub: &uniji_hermes::Hub) -> Option<Value> {
    let listed = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    listed["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .find(|row| row["sessionId"] == json!(session()))
        .map(|row| row["_meta"]["sh.uniji/session"]["state"].clone())
}

/// The `idle` with no stop reason a drop sends, once it has let go of a running turn.
fn let_go(event: &Event) -> bool {
    matches!(event, Event::StateUpdate(update)
        if update.state == uniji_protocol::prompt::TurnState::Idle && update.stop_reason.is_none())
}

#[tokio::test]
async fn a_drop_mid_turn_lets_go_of_the_turn_without_ending_it() {
    let (fake, hub) = interruptible(TAPE).await;
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;

    fake.drop_connections();
    let ended = until(&mut events, |event| {
        if let Event::TranscriptEntry(entry) = event
            && matches!(entry.entry.body, EntryBody::TurnEnd(_))
        {
            return Some(true);
        }
        (event.turn_end().is_some() || let_go(event)).then(|| event.turn_end().is_some())
    })
    .await;

    assert!(
        !ended,
        "a drop records no end for a turn Hermes may still run"
    );
    assert_eq!(status_of(&hub).await, Some(json!("_sh.uniji/asleep")));
}

#[tokio::test]
async fn a_session_a_drop_let_go_of_is_replaced_and_reads_hermes_turn_still_running() {
    let (fake, hub) = interruptible(TAPE).await;
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;

    fake.answer_next(
        "session.resume",
        Ok(json!({"session_id": common::runtime(), "messages": [], "running": true})),
    );
    fake.drop_connections();

    until(&mut events, |event| match event {
        Event::TranscriptReplaced(replaced) if replaced.session_id == session() => Some(()),
        _ => None,
    })
    .await;
    assert!(fake.tickets() >= 2, "replaced only once logged in again");
    let reread = opened(&hub).await;

    assert_eq!(reread.state, uniji_protocol::session::SessionState::Running);
}

#[tokio::test]
async fn a_drop_logs_in_again_before_any_call() {
    let (fake, hub) = interruptible(TAPE).await;
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;

    fake.drop_connections();

    tokio::time::timeout(Duration::from_secs(5), async {
        while fake.tickets() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("logged in again");
}

#[tokio::test]
async fn a_drop_under_an_idle_session_reads_asleep() {
    let (fake, hub) = common::connected().await;
    opened(&hub).await;
    status_of(&hub).await;
    let mut events = hub.events();

    fake.drop_connections();
    let status = until(&mut events, |event| match event {
        Event::SessionChanged(changed) if changed.session.id == session() => {
            Some(changed.session.status().clone())
        }
        _ => None,
    })
    .await;

    assert_eq!(
        serde_json::to_value(status).expect("json"),
        json!("_sh.uniji/asleep")
    );
}

#[tokio::test]
async fn a_row_renamed_across_a_drop_reaches_clients_without_a_call() {
    let (fake, hub) = common::connected().await;
    status_of(&hub).await;
    let mut events = hub.events();
    let mut listed = common::taped_rows();
    let renamed = listed
        .iter_mut()
        .find(|row| row["id"] == json!(session()))
        .expect("the taped session");
    renamed["title"] = json!("Renamed while away");
    fake.answer_next("session.list", Ok(json!({"sessions": listed})));

    fake.drop_connections();
    let title = until(&mut events, |event| match event {
        Event::SessionChanged(changed) if changed.session.title == "Renamed while away" => {
            Some(changed.session.id.clone())
        }
        _ => None,
    })
    .await;

    assert_eq!(title, session());
}

#[tokio::test]
async fn a_dropped_session_is_resumed_on_its_next_open() {
    let (fake, hub) = interruptible(TAPE).await;
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;
    fake.drop_connections();
    until(&mut events, |event| let_go(event).then_some(())).await;

    let reopened = opened(&hub).await;

    let resumes = fake
        .requests()
        .iter()
        .filter(|request| request["method"] == "session.resume")
        .count();
    assert_eq!(resumes, 2);
    assert_eq!(reopened.state, uniji_protocol::session::SessionState::Idle);
    assert_eq!(status_of(&hub).await, Some(json!("idle")));
}

#[tokio::test]
async fn a_drop_settles_a_waiting_approval_as_cancelled() {
    let (fake, hub) = common::connected().await;
    let fake = std::sync::Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    let asking = std::sync::Arc::clone(&fake);
    let _unanswered = tokio::spawn(async move {
        asking
            .ask(
                "srq-1",
                "approval",
                json!({"session_id": common::runtime(), "request_id": "req-1",
                       "command": "ls", "description": "List", "choices": ["once", "deny"]}),
            )
            .await
    });
    until(&mut events, |event| {
        matches!(event, Event::PermissionRequested(_)).then_some(())
    })
    .await;

    fake.drop_connections();
    let outcome = until(&mut events, |event| match event {
        Event::PermissionResolved(resolved) => Some(resolved.outcome.clone()),
        _ => None,
    })
    .await;

    assert_eq!(
        serde_json::to_value(outcome).expect("json")["outcome"],
        "cancelled"
    );
}

#[tokio::test]
async fn a_return_to_the_foreground_keeps_a_socket_hermes_still_answers_on() {
    let (fake, hub) = common::connected().await;
    let tickets = fake.tickets();

    hub.resumed().await;

    assert_eq!(fake.tickets(), tickets, "no second login");
    hub.list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
}

#[tokio::test]
async fn a_return_to_the_foreground_dials_again_past_a_socket_gone_silent() {
    let (fake, hub) = common::connected().await;
    let tickets = fake.tickets();
    fake.silence();

    tokio::time::timeout(Duration::from_secs(10), hub.resumed())
        .await
        .expect("resumed well before the gateway's own silence bound");

    assert!(fake.tickets() > tickets, "logged in again");
    tokio::time::timeout(
        Duration::from_secs(5),
        hub.list_sessions(ListSessionsRequest::default()),
    )
    .await
    .expect("answered on the new socket")
    .expect("lists");
}

#[tokio::test]
async fn a_session_opened_once_the_probe_holds_the_link_opens_on_the_new_socket() {
    let (fake, hub) = common::connected().await;
    fake.silence();
    let (held, holding) = tokio::sync::oneshot::channel();
    let resuming = tokio::spawn({
        let hub = std::sync::Arc::clone(&hub);
        async move { hub.resumed_once_held(held).await }
    });
    holding.await.expect("the probe took the link");

    let reopened = tokio::time::timeout(Duration::from_secs(10), opened(&hub))
        .await
        .expect("opened once the probe gave the socket up");

    assert_eq!(reopened.state, uniji_protocol::session::SessionState::Idle);
    resuming.await.expect("resumed");
}

#[tokio::test]
async fn the_upstream_link_is_lost_when_hermes_stops_and_live_when_it_returns() {
    let (fake, hub) = interruptible(TAPE).await;
    let mut link = hub.upstream_link().expect("a link to report");
    assert_eq!(link.borrow_and_update().link, BackendLink::Live);

    fake.set_down(true);
    tokio::time::timeout(
        HANG_GUARD,
        link.wait_for(|now| now.link != BackendLink::Live),
    )
    .await
    .expect("the loss is reported")
    .expect("the hub holds its gauge");
    assert_eq!(link.borrow().link, BackendLink::Reconnecting);
    assert!(link.borrow().reason.is_some());

    fake.set_down(false);
    tokio::time::timeout(
        HANG_GUARD,
        link.wait_for(|now| now.link == BackendLink::Live),
    )
    .await
    .expect("the return is reported")
    .expect("the hub holds its gauge");
}
