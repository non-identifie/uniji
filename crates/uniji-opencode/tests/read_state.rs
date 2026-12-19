//! A turn end's unread mark and `session/mark_read`, against the fake server's `/view` route.

use std::time::Duration;

use serde_json::Value;
use tokio::sync::broadcast;
use uniji_opencode::Hub;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::event::Event;
use uniji_protocol::session::{ListSessionsRequest, ListSessionsResponse, MarkReadRequest};
use uniji_server::backend::Emitted;

use crate::common::connected;

const SESSION: &str = "ses_01JCAAAAAAAAAAAAAAAAAAAAAA";
const TURN_END: u64 = 1_762_600_500_000;

async fn unread_since(hub: &Hub) -> Option<u64> {
    let reply: Value = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("listed");
    serde_json::from_value::<ListSessionsResponse>(reply)
        .expect("a sessions result")
        .sessions
        .into_iter()
        .find(|session| session.id == SESSION)
        .expect("listed")
        .uniji
        .unread_since
}

fn mark_read(id: &str) -> MarkReadRequest {
    MarkReadRequest {
        session_id: id.into(),
    }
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

#[tokio::test]
async fn a_turn_end_nobody_viewed_lists_unread_at_that_end() {
    let (_fake, hub) = connected().await;

    assert_eq!(unread_since(&hub).await, Some(TURN_END));
}

#[tokio::test]
async fn marking_read_sends_the_turn_end_and_clears_the_unread_mark() {
    let (fake, hub) = connected().await;
    let mut events = hub.events();

    hub.mark_read(mark_read(SESSION)).await.expect("marked");

    assert_eq!(
        fake.views(),
        [(SESSION.to_string(), serde_json::json!({"idle": TURN_END}))]
    );
    assert_eq!(unread_since(&hub).await, None);
    let (event, _) = next_changed(&mut events).await;
    let Event::SessionChanged(changed) = event else {
        panic!("not a changed row");
    };
    assert_eq!(changed.session.uniji.unread_since, None);
}

#[tokio::test]
async fn a_turn_that_ends_after_the_view_stays_unread() {
    let (fake, hub) = connected().await;
    hub.mark_read(mark_read(SESSION)).await.expect("marked");

    fake.end_turn(SESSION, TURN_END + 1_000);

    assert_eq!(unread_since(&hub).await, Some(TURN_END + 1_000));
}

#[tokio::test]
async fn marking_a_read_session_read_sends_nothing() {
    let (fake, hub) = connected().await;
    hub.mark_read(mark_read(SESSION)).await.expect("marked");

    hub.mark_read(mark_read(SESSION))
        .await
        .expect("marked again");

    assert_eq!(fake.views().len(), 1);
}

#[tokio::test]
async fn marking_an_unknown_session_read_is_refused() {
    let (_fake, hub) = connected().await;

    let error = hub
        .mark_read(mark_read("ses_none"))
        .await
        .expect_err("unknown");

    assert_eq!(error, RpcError::unknown_session("ses_none"));
}
