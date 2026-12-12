//! What the translator writes to a hydra session's row: its title and its
//! read state, through hydra's REST surface.

use crate::common;

use std::sync::Arc;
use std::time::Duration;

use common::{call, handshaken};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::method;
use uniji_protocol::session::{ListSessionsRequest, ListSessionsResponse, SessionInfo};
use uniji_server::backend::Emitted;
use uniji_server::snapshot::SnapshotHold;

const TOKEN: &str = "secret";
const SESSION: &str = "hydra_session_1";
const TURN_ENDED: u64 = 1_760_000_000_500;

fn row(extra: Value) -> Value {
    let mut row = json!({
        "sessionId": SESSION,
        "agentId": "claude-acp",
        "title": "one",
        "status": "warm",
        "busy": false,
        "awaitingInput": false,
        "updatedAt": "2026-10-16T18:01:23.000Z",
    });
    if let (Some(row), Value::Object(extra)) = (row.as_object_mut(), extra) {
        row.extend(extra);
    }
    row
}

async fn connected(extra: Value) -> (FakeHydra, Arc<Hub>) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.put_row(row(extra));
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

async fn listed(hub: &Hub) -> SessionInfo {
    let listed = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    let listed: ListSessionsResponse =
        serde_json::from_value(listed).expect("a session/list result");
    listed
        .sessions
        .into_iter()
        .find(|row| row.id == SESSION)
        .expect("the session is listed")
}

async fn changed(events: &mut broadcast::Receiver<Emitted>) -> SessionInfo {
    loop {
        let (event, _) = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("an event")
            .expect("received");
        if let Event::SessionChanged(changed) = event {
            return changed.session;
        }
    }
}

#[tokio::test]
async fn rename_patches_the_title_and_the_row_changes() {
    let (hydra, hub) = connected(json!({})).await;
    let mut events = hub.events();
    let mut client = handshaken(Arc::clone(&hub)).await;
    let reply = call(
        &mut client,
        1,
        "session/set_title",
        json!({"sessionId": SESSION, "title": "two"}),
    )
    .await;
    assert_eq!(reply["result"], json!({"title": "two"}), "{reply}");
    assert_eq!(
        hydra.patches(),
        vec![(format!("/v1/sessions/{SESSION}"), json!({"title": "two"}))]
    );
    assert_eq!(changed(&mut events).await.title, "two");
}

#[tokio::test]
async fn a_generated_title_leaves_a_persons_title() {
    let (hydra, hub) = connected(json!({})).await;
    let mut client = handshaken(hub).await;
    call(
        &mut client,
        1,
        "session/set_title",
        json!({"sessionId": SESSION, "title": "mine"}),
    )
    .await;
    let reply = call(
        &mut client,
        2,
        "session/set_title",
        json!({"sessionId": SESSION, "title": "generated",
               "_meta": {"sh.uniji/sessionSetTitle": {"generated": true}}}),
    )
    .await;
    assert_eq!(reply["result"], json!({"title": "mine"}), "{reply}");
    assert_eq!(
        hydra.patches(),
        vec![(format!("/v1/sessions/{SESSION}"), json!({"title": "mine"}))]
    );
}

#[tokio::test]
async fn an_empty_title_is_refused_before_hydra_hears_it() {
    let (hydra, hub) = connected(json!({})).await;
    let mut client = handshaken(hub).await;
    let reply = call(
        &mut client,
        1,
        "session/set_title",
        json!({"sessionId": SESSION, "title": "  "}),
    )
    .await;
    assert_eq!(
        reply["error"]["code"],
        error_code::INVALID_PARAMS,
        "{reply}"
    );
    assert_eq!(hydra.patches(), Vec::<(String, Value)>::new());
}

#[tokio::test]
async fn an_unread_row_carries_its_last_turn_end() {
    let (_hydra, hub) = connected(json!({"unread": true, "lastTurnEndedAt": TURN_ENDED})).await;
    assert_eq!(listed(&hub).await.uniji.unread_since, Some(TURN_ENDED));
}

#[tokio::test]
async fn a_read_row_carries_no_unread() {
    let (_hydra, hub) = connected(json!({"unread": false, "lastTurnEndedAt": TURN_ENDED})).await;
    assert_eq!(listed(&hub).await.uniji.unread_since, None);
}

#[tokio::test]
async fn mark_read_patches_read_and_clears_unread() {
    let (hydra, hub) = connected(json!({"unread": true, "lastTurnEndedAt": TURN_ENDED})).await;
    let mut events = hub.events();
    let mut client = handshaken(Arc::clone(&hub)).await;
    let reply = call(
        &mut client,
        1,
        "_sh.uniji/session/mark_read",
        json!({"sessionId": SESSION}),
    )
    .await;
    assert_eq!(reply["result"], json!({}), "{reply}");
    assert_eq!(hydra.patches()[0].1, json!({"read": true}));
    assert_eq!(changed(&mut events).await.uniji.unread_since, None);
}

#[tokio::test]
async fn rename_or_mark_read_of_an_unknown_session_is_unknown_session() {
    let (_hydra, hub) = connected(json!({})).await;
    let mut client = handshaken(hub).await;
    let renamed = call(
        &mut client,
        1,
        "session/set_title",
        json!({"sessionId": "nope", "title": "two"}),
    )
    .await;
    let unknown = json!(RpcError::unknown_session("nope"));
    assert_eq!(renamed["error"], unknown, "{renamed}");
    let read = call(
        &mut client,
        2,
        "_sh.uniji/session/mark_read",
        json!({"sessionId": "nope"}),
    )
    .await;
    assert_eq!(read["error"], unknown, "{read}");
}

async fn refused(hub: &Hub, session_id: &str) -> Vec<RpcError> {
    let mut refusals = Vec::new();
    for (verb, mut params) in [
        (method::TOOL_CALL_CANCEL, json!({"toolCallId": "call"})),
        (method::TERMINAL_CANCEL, json!({"terminalId": "term"})),
        (method::SESSION_OPTIONS, json!({})),
    ] {
        params["sessionId"] = json!(session_id);
        let reply = uniji_server::serve::dispatch(hub, &(), verb, params).await;
        refusals.push(reply.expect_err(verb));
    }
    refusals
}

#[tokio::test]
async fn a_cancel_or_options_naming_an_unlisted_session_is_unknown_session() {
    let (_hydra, hub) = connected(json!({})).await;

    assert_eq!(
        refused(&hub, "nope").await,
        vec![RpcError::unknown_session("nope"); 3]
    );
}

#[tokio::test]
async fn a_cancel_or_options_naming_a_listed_session_is_invalid_params() {
    let (_hydra, hub) = connected(json!({})).await;

    for error in refused(&hub, SESSION).await {
        assert_eq!(error.code, error_code::INVALID_PARAMS, "{error:?}");
    }
}

#[tokio::test]
async fn a_session_made_since_the_last_poll_is_not_unknown() {
    let (hydra, hub) = connected(json!({})).await;
    hydra.put_row(row(json!({"sessionId": "hydra_session_2"})));

    for error in refused(&hub, "hydra_session_2").await {
        assert_eq!(error.code, error_code::INVALID_PARAMS, "{error:?}");
    }
}

#[tokio::test]
async fn a_mark_is_refused_as_an_unserved_verb() {
    let (_hydra, hub) = connected(json!({})).await;
    let mut client = handshaken(hub).await;
    let reply = call(
        &mut client,
        1,
        "_sh.uniji/session/set_mark",
        json!({"sessionId": SESSION, "mark": "pinned"}),
    )
    .await;
    assert_eq!(
        reply["error"]["code"],
        error_code::METHOD_NOT_FOUND,
        "{reply}"
    );
}

#[tokio::test]
async fn rows_advertise_cancel_and_steer() {
    let (_hydra, hub) = connected(json!({})).await;
    let capabilities = listed(&hub).await.uniji.capabilities;
    assert!(capabilities.cancel.is_some());
    assert!(capabilities.steer.is_some());
}

#[tokio::test]
async fn an_opened_sessions_row_carries_its_headline() {
    let (hydra, hub) = connected(json!({})).await;
    hub.open_session(
        uniji_protocol::session::OpenSessionRequest {
            session_id: SESSION.to_string(),
            limit: None,
        },
        &SnapshotHold::none(),
    )
    .await
    .expect("opens");
    let mut events = hub.events();

    hydra.record(
        SESSION,
        json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Reading the logs"}}),
    );

    let row = loop {
        let row = changed(&mut events).await;
        if row.uniji.headline.is_some() {
            break row;
        }
    };
    assert_eq!(row.uniji.headline.as_deref(), Some("Reading the logs"));
    assert_eq!(
        listed(&hub).await.uniji.headline.as_deref(),
        Some("Reading the logs")
    );
}
