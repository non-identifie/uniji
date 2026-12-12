//! The translator served in-process, as the Apple app embeds it.

use std::sync::Arc;
use std::time::Duration;
use uniji_protocol::initialize::InitializeRequestExt;

use serde_json::{Value, json};
use uniji_hydra_acp::testing::FakeHydra;
use uniji_hydra_acp::{Delivery, Hub, OpenError, Pipe, open_pipe};
use uniji_protocol::initialize::{Implementation, InitializeRequest};

const TOKEN: &str = "secret";

async fn call(pipe: &mut Pipe, id: u64, method: &str, params: Value) -> Value {
    let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
    pipe.send(request.to_string()).expect("open");
    loop {
        let delivery = tokio::time::timeout(Duration::from_secs(5), pipe.next())
            .await
            .expect("an answer");
        let Delivery::Frame(text) = delivery else {
            panic!("closed before answering: {delivery:?}")
        };
        let reply: Value = serde_json::from_str(&text).expect("json");
        if reply["id"] == id {
            return reply;
        }
    }
}

#[tokio::test]
async fn a_pipe_lists_hydras_sessions() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.put_row(json!({
        "sessionId": "s1",
        "agentId": "claude-acp",
        "cwd": "/work",
        "title": "one",
        "status": "warm",
        "busy": false,
        "awaitingInput": false,
        "attachedClients": 0,
        "updatedAt": "2026-10-16T18:01:23.000Z",
    }));
    let mut pipe = open_pipe(&hydra.url, TOKEN).await.expect("opens");
    let initialized = call(
        &mut pipe,
        1,
        "initialize",
        serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
            "uniji-test",
            "0.0.0",
        )))
        .expect("serialises"),
    )
    .await;
    assert!(initialized["result"].is_object(), "{initialized}");
    let listed = call(&mut pipe, 2, "session/list", json!({})).await;
    let sessions = listed["result"]["sessions"].as_array().expect("sessions");
    assert_eq!(sessions.len(), 1, "{listed}");
    assert_eq!(sessions[0]["sessionId"], "s1");
}

#[tokio::test]
async fn a_translator_dropped_while_hydra_is_down_stops_reconnecting() {
    let hydra = FakeHydra::start(TOKEN).await;
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    let held = Arc::downgrade(&hub);
    hydra.drop_connections();
    drop(hydra);
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(hub);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        held.upgrade().is_none(),
        "the reconnect loop still holds the hub"
    );
}

#[tokio::test]
async fn a_hydra_below_the_floor_is_refused_as_too_old() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.set_version("0.1.100");
    let refused = open_pipe(&hydra.url, TOKEN).await.expect_err("refused");
    let OpenError::TooOld(too_old) = refused else {
        panic!("expected TooOld, got {refused}");
    };
    assert_eq!(
        too_old,
        uniji_server::pipe::TooOld {
            backend: "hydra".into(),
            found: "0.1.100".into(),
            minimum: uniji_hydra_acp::version::MINIMUM_VERSION.into(),
        }
    );
}

#[tokio::test]
async fn a_hydra_at_the_floor_opens() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.set_version(uniji_hydra_acp::version::MINIMUM_VERSION);
    open_pipe(&hydra.url, TOKEN).await.expect("opens");
}

#[tokio::test]
async fn a_wrong_token_is_refused() {
    let hydra = FakeHydra::start(TOKEN).await;
    let refused = open_pipe(&hydra.url, "wrong").await.expect_err("refused");
    assert!(matches!(refused, OpenError::Refused(_)), "{refused}");
}
