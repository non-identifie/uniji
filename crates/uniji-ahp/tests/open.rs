//! Opening a session: its main chat's turns as a transcript, kept current by the host's actions.

use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast::error::TryRecvError;
use uniji_protocol::event::Event;
use uniji_protocol::initialize::{Implementation, InitializeRequest, InitializeRequestExt as _};
use uniji_protocol::method;
use uniji_server::pipe::{Delivery, Pipe};

use crate::common::{
    CHAT, SESSION, chat_state, host_with_chat, hub, message, open, said, try_open,
};

#[tokio::test]
async fn opening_a_session_reads_its_main_chat_as_the_transcript() {
    let finished = json!([{
        "id": "t1", "message": message("List the files."), "state": "complete",
        "responseParts": [{ "kind": "markdown", "id": "m1", "content": "Done." }]
    }]);
    let host = host_with_chat(chat_state(&finished, &Value::Null));
    let hub = hub(&host).await;

    let opened = open(&hub).await;

    assert_eq!(said(&opened, "user_message"), ["List the files."]);
    assert_eq!(said(&opened, "agent_message"), ["Done."]);
    assert_eq!(opened["state"], "idle", "{opened:#}");
}

#[tokio::test]
async fn a_delta_from_the_host_extends_the_open_reply() {
    let active = json!({
        "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Hi"),
        "responsePartIds": [],
        "responseParts": [{ "kind": "markdown", "id": "m1", "content": "Hel" }]
    });
    let host = host_with_chat(chat_state(&json!([]), &active));
    let hub = hub(&host).await;
    let opened = open(&hub).await;
    assert_eq!(opened["state"], "running", "{opened:#}");
    let mut events = hub.events();

    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": 1,
                "action": { "type": "chat/delta", "turnId": "t1", "partId": "m1", "content": "lo" } }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), events.recv())
        .await
        .expect("an event in time")
        .expect("an event");

    assert_eq!(said(&open(&hub).await, "agent_message"), ["Hello"]);
}

#[tokio::test]
async fn a_session_named_by_its_providers_scheme_opens() {
    let session = "claude-acp:/session_x";
    let host = uniji_ahp::testing::FakeHost::speaking("1.1.0")
        .with_session_pages(vec![vec![crate::common::summary(
            session,
            "Work",
            "2026-12-11T10:00:00Z",
        )]])
        .with_snapshot(session, crate::common::session_state())
        .with_snapshot(CHAT, chat_state(&json!([]), &Value::Null));
    let hub = hub(&host).await;

    let opened = try_open(&hub, session, None).await;

    assert!(opened.is_ok(), "{opened:?}");
}

#[tokio::test]
async fn an_action_sent_right_after_the_snapshot_is_not_lost() {
    let active = json!({
        "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Hi"),
        "responseParts": [{ "kind": "markdown", "id": "m1", "content": "Hel" }]
    });
    let host = host_with_chat(chat_state(&json!([]), &active)).acting_after_subscribe(
        CHAT,
        json!({ "channel": CHAT, "serverSeq": 1, "action": {
            "type": "chat/delta", "turnId": "t1", "partId": "m1", "content": "lo"
        } }),
    );
    let hub = hub(&host).await;

    open(&hub).await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert_eq!(said(&open(&hub).await, "agent_message"), ["Hello"]);
}

#[tokio::test]
async fn actions_sent_while_a_chat_opens_apply_in_order() {
    let active = json!({
        "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Hi"),
        "responseParts": [{ "kind": "markdown", "id": "m1", "content": "" }]
    });
    let mut host = host_with_chat(chat_state(&json!([]), &active));
    for seq in 1..=200 {
        host = host.acting_after_subscribe(
            CHAT,
            json!({ "channel": CHAT, "serverSeq": seq, "action": {
                "type": "chat/delta", "turnId": "t1", "partId": "m1", "content": "x"
            } }),
        );
    }
    let hub = hub(&host).await;

    open(&hub).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert_eq!(said(&open(&hub).await, "agent_message"), ["x".repeat(200)]);
}

/// More turns than the 1024 events a connection's channel holds: each folds into two entries.
fn long_history() -> Value {
    let turns: Vec<Value> = (0..800)
        .map(|turn| {
            json!({
                "id": format!("t{turn}"), "message": message("Again"), "state": "complete",
                "responseParts": [{ "kind": "markdown", "id": format!("m{turn}"), "content": "Done." }]
            })
        })
        .collect();
    chat_state(&json!(turns), &Value::Null)
}

/// The reply to `method`, or a panic when the connection closes first.
async fn call(pipe: &mut Pipe, id: u64, method: &str, params: Value) -> Value {
    let request = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
    pipe.send(request.to_string()).expect("sends");
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            match pipe.next().await {
                Delivery::Frame(text) => {
                    let frame: Value = serde_json::from_str(&text).expect("json");
                    if frame["id"] == id && frame.get("method").is_none() {
                        assert!(frame.get("result").is_some(), "{method}: {frame}");
                        return frame["result"].clone();
                    }
                }
                Delivery::Closed(reason) => panic!("{method}: the pipe closed: {reason:?}"),
            }
        }
    })
    .await
    .expect("answered in time")
}

#[tokio::test]
async fn a_resumed_session_with_a_long_history_opens_whole() {
    let host = host_with_chat(long_history());
    let mut pipe = uniji_server::pipe::serve(hub(&host).await);
    let initialize = InitializeRequest::uniji_client(Implementation::new("ahp-test", "0.0.0"));
    let initialize = serde_json::to_value(initialize).expect("params");
    call(&mut pipe, 1, method::INITIALIZE, initialize).await;

    call(
        &mut pipe,
        2,
        method::RESUME,
        json!({ "sessionId": SESSION }),
    )
    .await;
    let opened = call(
        &mut pipe,
        3,
        method::OPEN_SESSION,
        json!({ "sessionId": SESSION }),
    )
    .await;

    assert_eq!(said(&opened, "user_message").len(), 800);
    assert_eq!(said(&opened, "agent_message").len(), 800);
}

#[tokio::test]
async fn a_first_history_is_said_to_no_one() {
    let host = host_with_chat(long_history());
    let hub = hub(&host).await;
    let mut events = hub.events();

    open(&hub).await;

    let ended = loop {
        match events.try_recv() {
            Ok((event, _)) => {
                assert!(matches!(event, Event::SessionChanged(_)), "{event:?}");
            }
            Err(error) => break error,
        }
    };
    assert_eq!(ended, TryRecvError::Empty);
}

async fn open_refused(hub: &uniji_ahp::Hub) -> Option<String> {
    try_open(hub, SESSION, None)
        .await
        .expect_err("not opened")
        .reason()
        .map(str::to_string)
}

#[tokio::test]
async fn opening_a_session_while_the_host_is_down_says_it_is_unreachable() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null));
    let hub = hub(&host).await;
    host.drop_connection();

    assert_eq!(open_refused(&hub).await.as_deref(), Some("unreachable"));
}

#[tokio::test]
async fn opening_a_session_the_host_refuses_says_it_is_unknown() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null));
    host.drop_snapshot(SESSION);
    let hub = hub(&host).await;

    let error = try_open(&hub, SESSION, None).await.expect_err("refused");

    assert_eq!(
        error.code,
        uniji_protocol::envelope::RpcError::unknown_session(SESSION).code,
        "{error:?}"
    );
}
