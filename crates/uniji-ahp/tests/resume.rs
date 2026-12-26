//! A dropped socket is dialled again and resumed: a contiguous replay continues the
//! transcript, and a hole or a snapshot replaces it with what the host holds now.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast::Receiver;
use uniji_ahp::Hub;
use uniji_ahp::testing::{FakeHost, redialing};
use uniji_protocol::event::Event;
use uniji_protocol::session::NewSessionRequest;
use uniji_server::backend::{Backend, Emitted, Withdrawal};

use crate::common::{
    CHAT, SESSION, chat_state, host_with_chat, message, open, open_id, rows, said, session_state,
    summary,
};

fn finished(id: &str, asked: &str, reply: &str) -> Value {
    json!({
        "id": id, "message": message(asked), "state": "complete",
        "responseParts": [{ "kind": "markdown", "id": format!("{id}-m"), "content": reply }]
    })
}

fn running() -> Value {
    json!({
        "id": "t9", "startedAt": "2026-12-11T10:00:00Z", "message": message("Long job"),
        "responseParts": []
    })
}

async fn listed(hub: &Hub) -> Vec<String> {
    rows(hub)
        .await
        .iter()
        .filter_map(|row| row["sessionId"].as_str().map(str::to_string))
        .collect()
}

async fn made(hub: &Hub) -> String {
    let request: NewSessionRequest =
        serde_json::from_value(json!({ "cwd": "/tmp/work", "mcpServers": [] })).expect("a request");
    let reply = Backend::new_session(hub, request).await.expect("started");
    reply["sessionId"].as_str().expect("an id").to_string()
}

async fn action(host: &FakeHost, seq: u64, action: Value) {
    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": seq, "action": action }),
    )
    .await;
}

async fn until<F: Fn() -> bool>(what: &str, done: F) {
    for _ in 0..200 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never: {what}");
}

#[tokio::test]
async fn a_snapshot_after_a_reconnect_overrides_an_echoed_cancel() {
    let host = host_with_chat(chat_state(&json!([]), &running())).with_reconnect(json!({
        "type": "snapshot",
        "snapshots": [{ "resource": CHAT, "state": chat_state(&json!([]), &running()), "fromSeq": 4 }]
    }));
    let hub = redialing(&host).await.expect("the hub connects");
    open(&hub).await;
    action(
        &host,
        1,
        json!({ "type": "chat/turnCancelled", "turnId": "t9", "duration": 5 }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(open(&hub).await["state"], "idle");

    host.drop_connection();

    until("a reconnect", || !host.requests("reconnect").is_empty()).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(open(&hub).await["state"], "running");
}

#[tokio::test]
async fn a_dropped_socket_is_dialled_again_and_resumed_from_the_last_seq() {
    let host = host_with_chat(chat_state(
        &json!([]),
        &json!({
            "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Hi"),
            "responseParts": [{ "kind": "markdown", "id": "m1", "content": "Hel" }]
        }),
    ))
    .with_reconnect(json!({ "type": "replay", "missing": [], "actions": [
        { "channel": CHAT, "serverSeq": 2,
          "action": { "type": "chat/delta", "turnId": "t1", "partId": "m1", "content": "lo" } }
    ] }));
    let hub: Arc<Hub> = redialing(&host).await.expect("the hub connects");
    open(&hub).await;
    action(
        &host,
        1,
        json!({ "type": "chat/activityChanged", "activity": "typing" }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    host.drop_connection();

    until("a reconnect", || !host.requests("reconnect").is_empty()).await;
    assert_eq!(host.requests("reconnect")[0]["lastSeenServerSeq"], 1);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(said(&open(&hub).await, "agent_message"), ["Hello"]);
}

#[tokio::test]
async fn a_resume_after_an_open_continues_from_the_chats_snapshot() {
    let host = host_with_chat(chat_state(
        &json!([]),
        &json!({
            "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Hi"),
            "responseParts": [{ "kind": "markdown", "id": "m1", "content": "Hel" }]
        }),
    ))
    .with_snapshot_seq(4)
    .with_reconnect(json!({ "type": "replay", "missing": [], "actions": [
        { "channel": CHAT, "serverSeq": 5,
          "action": { "type": "chat/delta", "turnId": "t1", "partId": "m1", "content": "lo" } }
    ] }));
    let hub = redialing(&host).await.expect("the hub connects");
    open(&hub).await;

    host.drop_connection();

    until("a reconnect", || !host.requests("reconnect").is_empty()).await;
    assert_eq!(host.requests("reconnect")[0]["lastSeenServerSeq"], 4);
    for _ in 0..200 {
        if said(&open(&hub).await, "agent_message") == ["Hello"] {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let chat_reads = host
        .requests("subscribe")
        .iter()
        .filter(|params| params["channel"] == CHAT)
        .count();
    assert_eq!(chat_reads, 1, "the chat is not read again");
    assert_eq!(said(&open(&hub).await, "agent_message"), ["Hello"]);
}

#[tokio::test]
async fn a_replay_that_skips_ahead_resubscribes() {
    let host = host_with_chat(chat_state(
        &json!([finished("t1", "One", "First.")]),
        &Value::Null,
    ))
    .with_reconnect(json!({ "type": "replay", "missing": [], "actions": [
            { "channel": CHAT, "serverSeq": 7,
              "action": { "type": "chat/activityChanged", "activity": "x" } }
        ] }));
    let hub = redialing(&host).await.expect("the hub connects");
    open(&hub).await;
    host.set_snapshot(
        CHAT,
        chat_state(
            &json!([
                finished("t1", "One", "First."),
                finished("t2", "Two", "Second.")
            ]),
            &Value::Null,
        ),
    );

    host.drop_connection();

    until("a resubscribe after the replay", || {
        host.requests("subscribe")
            .iter()
            .filter(|params| params["channel"] == CHAT)
            .count()
            == 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(said(&open(&hub).await, "user_message"), ["One", "Two"]);
}

#[tokio::test]
async fn a_redial_the_host_refuses_ends_the_connection() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null));
    let hub = redialing(&host).await.expect("the hub connects");

    host.refuse_upgrades();
    host.drop_connection();

    tokio::time::timeout(Duration::from_secs(2), Backend::stopping(hub.as_ref()))
        .await
        .expect("the connection ends once the host refuses");
}

#[tokio::test]
async fn a_prompt_on_a_chat_the_host_no_longer_serves_ends() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null))
        .with_reconnect(json!({ "type": "snapshot", "snapshots": [] }));
    let hub = redialing(&host).await.expect("the hub connects");
    open(&hub).await;
    let prompting = {
        let hub = std::sync::Arc::clone(&hub);
        tokio::spawn(async move {
            let prompt = serde_json::from_value(json!({
                "sessionId": SESSION, "prompt": [{ "type": "text", "text": "Hello" }],
            }))
            .expect("a prompt");
            Backend::prompt(hub.as_ref(), prompt, None, Withdrawal::never()).await
        })
    };
    until("a turn started", || {
        !host.requests("dispatchAction").is_empty()
    })
    .await;

    host.drop_snapshot(CHAT);
    host.drop_connection();

    let answered = tokio::time::timeout(Duration::from_secs(2), prompting)
        .await
        .expect("answered once the chat is gone")
        .expect("joined");
    assert!(answered.is_err(), "{answered:?}");
}

#[tokio::test]
async fn a_redial_whose_token_the_host_refuses_ends_the_connection() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null));
    let hub = redialing(&host).await.expect("the hub connects");

    host.refuse_logins();
    host.drop_connection();

    tokio::time::timeout(Duration::from_secs(2), Backend::stopping(hub.as_ref()))
        .await
        .expect("the connection ends once the host refuses the token");
}

fn reconnecting_without_the_new_session() -> FakeHost {
    host_with_chat(chat_state(&json!([]), &Value::Null))
        .with_agents(json!([
            { "provider": "copilot", "displayName": "Copilot", "description": "", "models": [] }
        ]))
        .with_reconnect(json!({ "type": "replay", "missing": [], "actions": [] }))
}

const RELISTED: &str = "ahp-session:/relisted";

/// The next `SessionChanged` for `session_id`, with the ids deleted ahead of it.
async fn changed(events: &mut Receiver<Emitted>, session_id: &str) -> (Value, Vec<String>) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut deleted = Vec::new();
        loop {
            match events.recv().await {
                Ok((Event::SessionDeleted(gone), _)) => deleted.push(gone.session_id),
                Ok((Event::SessionChanged(changed), _)) => {
                    let row = serde_json::to_value(&changed.session).expect("a row");
                    if row["sessionId"] == session_id {
                        deleted.sort();
                        return (row, deleted);
                    }
                }
                _ => {}
            }
        }
    })
    .await
    .expect("the row announced")
}

/// The ids deleted by a reconnect whose listing holds `RELISTED` alone, announced after them.
async fn deleted_by_the_relist(host: &FakeHost, hub: &Hub) -> Vec<String> {
    host.set_session_pages(vec![vec![summary(
        RELISTED,
        "Relisted",
        "2026-12-11T13:00:00Z",
    )]]);
    let mut events = hub.events();
    host.drop_connection();
    changed(&mut events, RELISTED).await.1
}

fn sorted(mut ids: Vec<String>) -> Vec<String> {
    ids.sort();
    ids
}

#[tokio::test]
async fn a_reconnect_keeps_a_new_session_the_host_does_not_list_yet() {
    let host = reconnecting_without_the_new_session();
    let hub = redialing(&host).await.expect("the hub connects");
    assert_eq!(listed(&hub).await, [SESSION]);
    let id = made(&hub).await;

    let deleted = deleted_by_the_relist(&host, &hub).await;

    assert_eq!(deleted, [SESSION]);
    assert_eq!(
        sorted(listed(&hub).await),
        sorted(vec![id, RELISTED.to_string()])
    );
}

#[tokio::test]
async fn a_reconnect_removes_a_new_session_the_host_listed_and_then_removed() {
    let host = reconnecting_without_the_new_session();
    let hub = redialing(&host).await.expect("the hub connects");
    assert_eq!(listed(&hub).await, [SESSION]);
    let id = made(&hub).await;
    let mut events = hub.events();
    host.push(
        "root/sessionAdded",
        json!({ "channel": "ahp-root://", "summary": summary(&id, "New", "2026-12-11T12:00:00Z") }),
    )
    .await;
    changed(&mut events, &id).await;

    let deleted = deleted_by_the_relist(&host, &hub).await;

    assert_eq!(deleted, sorted(vec![id, SESSION.to_string()]));
}

#[tokio::test]
async fn a_session_announced_before_its_start_is_answered_is_the_hosts_not_a_draft() {
    let host = reconnecting_without_the_new_session().announcing_sessions_first();
    let hub = redialing(&host).await.expect("the hub connects");
    assert_eq!(listed(&hub).await, [SESSION]);
    let mut events = hub.events();
    let id = made(&hub).await;
    assert_eq!(changed(&mut events, &id).await.0["title"], "New");

    let deleted = deleted_by_the_relist(&host, &hub).await;

    assert_eq!(deleted, sorted(vec![id, SESSION.to_string()]));
}

const PROVIDER_NAMED: &str = "claude-acp:/s";

/// The state of a session with one setting, `fast`, before and after a drop that metered it.
fn before_and_after_a_drop() -> (Value, Value) {
    let mut before = session_state();
    before["config"] = json!({
        "schema": { "type": "object", "properties": {
            "acp.fast": { "type": "string", "title": "Fast", "enum": ["off", "on"], "sessionMutable": true }
        } },
        "values": { "acp.fast": "off" }
    });
    let mut after = before.clone();
    after["config"]["values"]["acp.fast"] = json!("on");
    after["_meta"] = json!({
        "copilot.usageInfo": { "currentTokens": 1_200, "tokenLimit": 200_000, "messagesLength": 1 }
    });
    (before, after)
}

/// Drops the connection, then answers the tokens used and the `fast` setting announced after it.
async fn announced_after_a_drop(host: &FakeHost, hub: &Hub) -> (Value, Value) {
    let mut events = hub.events();
    host.drop_connection();
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut used, mut fast) = (None, None);
        loop {
            match events.recv().await {
                Ok((Event::SessionUsageChanged(changed), _)) => {
                    let usage = serde_json::to_value(&changed.usage).expect("a reading");
                    used = Some(usage["used"].clone());
                }
                Ok((Event::SessionConfigChanged(changed), _)) => {
                    let changed = serde_json::to_value(&changed).expect("the options");
                    fast = changed["configOptions"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|option| option["configId"] == "acp.fast")
                        .map(|option| option["currentValue"].clone())
                        .or(fast);
                }
                _ => {}
            }
            if let (Some(used), Some(fast)) = (&used, &fast) {
                return (used.clone(), fast.clone());
            }
        }
    })
    .await
    .expect("the session read again after the reconnect")
}

#[tokio::test]
async fn a_reconnect_reads_again_a_session_named_by_its_providers_scheme() {
    let (before, after) = before_and_after_a_drop();
    let host = host_with_chat(chat_state(&json!([]), &Value::Null))
        .with_snapshot(PROVIDER_NAMED, before)
        .with_reconnect(json!({ "type": "replay", "missing": [PROVIDER_NAMED], "actions": [] }));
    let hub = redialing(&host).await.expect("the hub connects");
    open_id(&hub, PROVIDER_NAMED).await;
    host.set_snapshot(PROVIDER_NAMED, after);

    let announced = announced_after_a_drop(&host, &hub).await;

    assert_eq!(announced, (json!(1_200), json!("on")));
}

#[tokio::test]
async fn a_reconnects_own_snapshot_of_a_provider_named_session_is_taken() {
    let (before, after) = before_and_after_a_drop();
    let host = host_with_chat(chat_state(&json!([]), &Value::Null))
        .with_snapshot(PROVIDER_NAMED, before)
        .with_reconnect(json!({
            "type": "snapshot",
            "snapshots": [{ "resource": PROVIDER_NAMED, "state": after, "fromSeq": 4 }]
        }));
    let hub = redialing(&host).await.expect("the hub connects");
    open_id(&hub, PROVIDER_NAMED).await;

    let announced = announced_after_a_drop(&host, &hub).await;

    assert_eq!(announced, (json!(1_200), json!("on")));
}

#[tokio::test]
async fn a_reconnect_restores_the_sessions_subscription_its_config_and_the_agents() {
    let mut session = session_state();
    session["config"] = json!({
        "schema": { "type": "object", "properties": {
            "acp.fast": { "type": "string", "title": "Fast", "enum": ["off", "on"], "sessionMutable": true }
        } },
        "values": { "acp.fast": "off" }
    });
    let mut later = session.clone();
    later["config"]["values"]["acp.fast"] = json!("on");
    let agents =
        json!([{ "provider": "codex", "displayName": "Codex", "description": "", "models": [] }]);
    let host = host_with_chat(chat_state(&json!([]), &Value::Null))
        .with_snapshot(SESSION, session)
        .with_reconnect(json!({
            "type": "snapshot",
            "snapshots": [
                { "resource": SESSION, "state": later, "fromSeq": 4 },
                { "resource": "ahp-root://", "state": { "agents": agents }, "fromSeq": 4 },
            ]
        }));
    let hub = redialing(&host).await.expect("the hub connects");
    open(&hub).await;

    host.drop_connection();
    until("a reconnect", || !host.requests("reconnect").is_empty()).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let asked = host.requests("reconnect");
    assert!(
        asked[0]["subscriptions"]
            .as_array()
            .is_some_and(|channels| channels.contains(&json!(SESSION))),
        "{asked:#?}"
    );
    let fast = open(&hub).await["configOptions"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|option| option["configId"] == "acp.fast")
        .map(|option| option["currentValue"].clone());
    assert_eq!(fast, Some(json!("on")));
    let adapters: Vec<String> = Backend::adapters(hub.as_ref())
        .await
        .into_iter()
        .map(|agent| agent.name)
        .collect();
    assert_eq!(adapters, ["codex"]);
}

#[tokio::test]
async fn a_snapshot_after_a_reconnect_loads_the_older_windows_again() {
    let turn = |id: &str, text: &str| json!({ "id": id, "message": message(text), "responseParts": [], "state": "complete" });
    let mut windowed = chat_state(&json!([turn("t3", "Third")]), &Value::Null);
    windowed["turnsNextCursor"] = json!("c2");
    let host = host_with_chat(windowed.clone())
        .with_older_turns(CHAT, "c2", &json!([turn("t2", "Second")]), Some("c1"))
        .with_older_turns(CHAT, "c1", &json!([turn("t1", "First")]), None)
        .with_reconnect(json!({
            "type": "snapshot",
            "snapshots": [{ "resource": CHAT, "state": windowed, "fromSeq": 4 }]
        }));
    let hub = redialing(&host).await.expect("the hub connects");
    assert_eq!(
        said(&open(&hub).await, "user_message"),
        ["First", "Second", "Third"]
    );

    host.drop_connection();
    until("a reconnect", || !host.requests("reconnect").is_empty()).await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    assert_eq!(
        said(&open(&hub).await, "user_message"),
        ["First", "Second", "Third"]
    );
}

#[tokio::test]
async fn a_prompt_the_host_never_took_before_a_drop_ends() {
    let host = host_with_chat(chat_state(&json!([]), &Value::Null)).with_reconnect(json!({
        "type": "snapshot",
        "snapshots": [{ "resource": CHAT, "state": chat_state(&json!([]), &Value::Null), "fromSeq": 4 }]
    }));
    let hub = redialing(&host).await.expect("the hub connects");
    open(&hub).await;
    let prompting = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            let prompt = serde_json::from_value(json!({
                "sessionId": SESSION, "prompt": [{ "type": "text", "text": "Hello" }],
            }))
            .expect("a prompt");
            Backend::prompt(hub.as_ref(), prompt, None, Withdrawal::never()).await
        })
    };
    until("a turn started", || {
        !host.requests("dispatchAction").is_empty()
    })
    .await;

    host.drop_connection();

    let answered = tokio::time::timeout(Duration::from_secs(2), prompting)
        .await
        .expect("answered once the connection is back")
        .expect("joined");
    assert!(answered.is_err(), "{answered:?}");
}

#[tokio::test]
async fn a_reconnect_reads_an_open_side_chats_config_again() {
    let side = "ahp-chat:/s/side";
    let configured = |value: &str| {
        let mut session = session_state();
        session["chats"] = json!([
            session_state()["chats"][0],
            { "resource": side, "title": "Aside", "status": 1,
              "modifiedAt": "2026-12-11T10:00:00Z",
              "origin": { "kind": "sideChat", "chat": CHAT, "turnId": "t0" } },
        ]);
        session["config"] = json!({
            "schema": { "type": "object", "properties": {
                "acp.fast": { "type": "string", "title": "Fast mode", "enum": ["off", "on"],
                              "sessionMutable": true }
            } },
            "values": { "acp.fast": value }
        });
        session
    };
    let mut side_state = chat_state(&json!([]), &Value::Null);
    side_state["resource"] = json!(side);
    let host = host_with_chat(chat_state(&json!([]), &Value::Null))
        .with_snapshot(SESSION, configured("off"))
        .with_snapshot(side, side_state)
        .with_reconnect(json!({
            "type": "snapshot",
            "snapshots": [{ "resource": SESSION, "state": configured("on"), "fromSeq": 4 }]
        }));
    let hub = redialing(&host).await.expect("the hub connects");
    open(&hub).await;
    assert_eq!(
        open_id(&hub, side).await["configOptions"][0]["currentValue"],
        "off"
    );

    host.drop_connection();

    until("a reconnect", || !host.requests("reconnect").is_empty()).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        open_id(&hub, side).await["configOptions"][0]["currentValue"],
        "on"
    );
}
