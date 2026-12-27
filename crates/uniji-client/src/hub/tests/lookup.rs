//! A request for a session no list on the connection has named.

use super::*;

const NOWHERE: &str = "nowhere";

fn whose(session: &str) -> Value {
    json!({"sessionId": session})
}

async fn opened(hub: &mut Hubbed, id: i64, session: &str) -> Value {
    call(hub, id, method::OPEN_SESSION, whose(session)).await.0
}

fn asks(hub: &Hubbed, server: &str) -> [usize; 2] {
    [method::LIST_SESSIONS, method::OPEN_SESSION].map(|method| sent(hub, server, method).len())
}

#[tokio::test]
async fn a_relayed_session_opens_on_a_connection_that_never_listed() {
    let mut hub = Hubbed::serving(&["own"], &[("beta", &["beta-1"])])
        .greeted()
        .await;

    let answer = opened(&mut hub, 1, "beta-1").await;

    assert!(answer.get("result").is_some(), "{answer}");
    assert_eq!(asks(&hub, "beta"), [1, 1]);
    assert_eq!(asks(&hub, CORE), [1, 0]);
    assert_eq!(
        sent(&hub, "beta", method::LIST_SESSIONS)[0]["params"]["archived"],
        "include"
    );
}

#[tokio::test]
async fn an_id_nobody_lists_goes_to_the_core_and_is_looked_up_once() {
    let mut hub = Hubbed::serving(&["own"], &[("beta", &["beta-1"])])
        .greeted()
        .await;

    opened(&mut hub, 1, NOWHERE).await;
    opened(&mut hub, 2, NOWHERE).await;

    assert_eq!(asks(&hub, "beta"), [1, 0]);
    assert_eq!(asks(&hub, CORE), [1, 2]);
}

#[tokio::test]
async fn a_row_naming_an_id_nobody_listed_sets_its_route() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]).greeted().await;
    opened(&mut hub, 1, "beta-new").await;

    call(&mut hub, 2, method::NEW_SESSION, new_session("beta/claude")).await;
    opened(&mut hub, 3, "beta-new").await;

    assert_eq!(asks(&hub, "beta"), [1, 1]);
    assert_eq!(asks(&hub, CORE), [1, 1]);
}

#[tokio::test(start_paused = true)]
async fn what_follows_a_held_request_for_its_session_waits_behind_it() {
    let mut hub = Hubbed::serving(&[], &[(SLOW, &["slow-1"])]).greeted().await;
    for (id, method) in [(1, method::RESUME), (2, method::PROMPT)] {
        hub.send(&json!({"jsonrpc": "2.0", "id": id, "method": method,
            "params": whose("slow-1")}))
            .await;
    }
    hub.send(&json!({"jsonrpc": "2.0", "method": notification::CANCEL,
        "params": whose("slow-1")}))
        .await;
    tokio::time::sleep(SLOW_BY).await;
    call(&mut hub, 3, method::CLOSE, whose("slow-1")).await;

    let methods: Vec<Value> = hub.received[SLOW].lock().unwrap()[1..]
        .iter()
        .map(|frame| frame["method"].clone())
        .collect();
    assert_eq!(
        methods,
        [
            method::LIST_SESSIONS,
            method::RESUME,
            method::PROMPT,
            notification::CANCEL,
            method::CLOSE
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_held_request_the_client_withdraws_reaches_no_server() {
    let mut hub = Hubbed::serving(&[], &[(SLOW, &["slow-1"])]).greeted().await;
    hub.send(&json!({"jsonrpc": "2.0", "id": 1, "method": method::PROMPT,
        "params": whose("slow-1")}))
        .await;
    hub.send(&json!({"jsonrpc": "2.0", "method": CANCEL_REQUEST, "params": {"requestId": 1}}))
        .await;

    let withdrawn = hub.next().await;
    tokio::time::sleep(SLOW_BY).await;
    opened(&mut hub, 2, "slow-1").await;

    assert_eq!(withdrawn["id"], 1, "{withdrawn}");
    assert_eq!(withdrawn["error"]["code"], -32800, "{withdrawn}");
    assert_eq!(sent(&hub, SLOW, method::PROMPT), Vec::<Value>::new());
}

#[tokio::test(start_paused = true)]
async fn a_client_that_closes_its_input_is_still_answered_what_was_held() {
    let mut hub = Hubbed::serving(&[], &[(SLOW, &["slow-1"])]).greeted().await;
    hub.send(&json!({"jsonrpc": "2.0", "id": 1, "method": method::RESUME,
        "params": whose("slow-1")}))
        .await;
    hub.sink = Box::new(ChannelLink::pair().0).split().0;

    tokio::time::sleep(SLOW_BY).await;
    let answer = hub.next().await;

    assert!(answer.get("result").is_some(), "{answer}");
}

#[tokio::test(start_paused = true)]
async fn a_silent_server_holds_a_request_no_longer_than_a_lists_wait() {
    let mut hub = Hubbed::serving(&["own"], &[(SILENT_LIST, &[])])
        .greeted()
        .await;
    let asked = tokio::time::Instant::now();
    hub.send(
        &json!({"jsonrpc": "2.0", "id": 1, "method": method::OPEN_SESSION,
        "params": whose("own-side-chat")}),
    )
    .await;
    tokio::time::sleep(WITHIN).await;
    hub.next().await;
    assert!(asked.elapsed() < WITHIN * 2);

    opened(&mut hub, 2, "own-side-chat").await;

    assert_eq!(
        asks(&hub, CORE),
        [1, 2],
        "the core holds it, so it is not looked up again"
    );
}

#[tokio::test]
async fn a_lookup_a_server_failed_is_made_again_once_the_core_refuses_the_session() {
    let mut hub = Hubbed::serving_as(HOLDS_NONE, &[], &[(BROKEN, &[])])
        .greeted()
        .await;

    for id in 1..=2 {
        let refused = opened(&mut hub, id, NOWHERE).await;
        assert_eq!(refused["error"]["code"], -32002, "{refused}");
    }

    assert_eq!(asks(&hub, CORE), [2, 2]);
}
