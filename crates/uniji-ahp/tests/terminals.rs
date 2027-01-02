//! A running call's terminal, followed on its own channel into a `terminal_update` entry.

use std::time::Duration;

use data_encoding::BASE64;
use serde_json::{Value, json};
use uniji_ahp::Hub;
use uniji_ahp::testing::{FakeHost, redialing};

use crate::common::{
    CHAT, SESSION, WORKER, chat_state, delegating, host_with_chat, hub, message, open, open_id,
    session_state,
};

const TERMINAL: &str = "ahp-terminal:/t1";

fn terminal_content(result: Option<Value>) -> Value {
    let mut content = json!({ "type": "terminal", "resource": TERMINAL, "title": "ls" });
    if let Some(result) = result {
        content["result"] = result;
    }
    content
}

fn running_call() -> Value {
    json!({
        "id": "t1", "startedAt": "2026-12-11T10:00:00Z", "message": message("List it"),
        "responseParts": [{ "kind": "toolCall", "toolCall": {
            "status": "running", "toolCallId": "c1", "toolName": "run_in_terminal",
            "displayName": "Terminal", "invocationMessage": "Running ls",
            "toolInput": "{\"command\": \"ls\"}", "confirmed": "not-needed",
            "content": [terminal_content(None)]
        } }]
    })
}

fn terminal_state(output: &str) -> Value {
    json!({
        "title": "ls",
        "content": [{ "type": "unclassified", "value": output }],
        "lifecycle": { "status": "running" },
        "claim": { "kind": "session", "session": SESSION, "chat": CHAT, "toolCallId": "c1" },
    })
}

fn host() -> FakeHost {
    host_with_chat(chat_state(&json!([]), &running_call()))
        .with_snapshot(TERMINAL, terminal_state("a.txt\n"))
}

async fn act(host: &FakeHost, channel: &str, seq: u64, action: Value) {
    host.push(
        "action",
        json!({ "channel": channel, "serverSeq": seq, "action": action }),
    )
    .await;
}

fn terminal_of(opened: &Value) -> Option<Value> {
    opened["transcript"]
        .as_array()?
        .iter()
        .map(|entry| &entry["body"])
        .find(|body| body["sessionUpdate"] == "terminal_update" && body["terminalId"] == TERMINAL)
        .cloned()
}

fn output_of(terminal: &Value) -> String {
    let bytes = BASE64
        .decode(
            terminal["output"]["data"]
                .as_str()
                .unwrap_or_default()
                .as_bytes(),
        )
        .expect("base64 output");
    String::from_utf8(bytes).expect("utf-8 output")
}

async fn terminal_once(hub: &Hub, done: impl Fn(&Value) -> bool) -> Value {
    terminal_once_in(hub, SESSION, done).await
}

async fn terminal_once_in(hub: &Hub, id: &str, done: impl Fn(&Value) -> bool) -> Value {
    for _ in 0..200 {
        if let Some(terminal) = terminal_of(&open_id(hub, id).await)
            && done(&terminal)
        {
            return terminal;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "the terminal of {id} never read as expected: {:#}",
        open_id(hub, id).await
    );
}

/// Whether the host was sent `method` for the terminal, waited for.
async fn asked_of_terminal(host: &FakeHost, method: &str) -> bool {
    for _ in 0..200 {
        if host
            .requests(method)
            .iter()
            .any(|params| params["channel"] == TERMINAL)
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

#[tokio::test]
async fn a_running_calls_terminal_reads_as_its_terminal_update_through_its_exit() {
    let host = host();
    let hub = hub(&host).await;

    let opened = open(&hub).await;
    assert!(
        asked_of_terminal(&host, "subscribe").await,
        "{:#?}",
        host.requests("subscribe")
    );
    let bodies: Vec<&Value> = opened["transcript"]
        .as_array()
        .expect("a transcript")
        .iter()
        .map(|entry| &entry["body"])
        .collect();
    let terminal_at = bodies
        .iter()
        .position(|body| body["sessionUpdate"] == "terminal_update")
        .expect("a terminal entry");
    let call_at = bodies
        .iter()
        .position(|body| body["sessionUpdate"] == "tool_call_update")
        .expect("a call entry");
    assert!(terminal_at < call_at, "{opened:#}");
    assert_eq!(
        bodies[call_at]["content"],
        json!([{ "type": "terminal", "terminalId": TERMINAL }]),
        "{opened:#}"
    );

    act(
        &host,
        TERMINAL,
        1,
        json!({ "type": "terminal/data", "data": "b.txt\n" }),
    )
    .await;
    act(
        &host,
        TERMINAL,
        2,
        json!({ "type": "terminal/exited", "exitCode": 3 }),
    )
    .await;

    let exited = terminal_once(&hub, |terminal| terminal["exitStatus"].is_object()).await;
    assert_eq!(output_of(&exited), "a.txt\nb.txt\n", "{exited:#}");
    assert_eq!(exited["exitStatus"]["exitCode"], 3, "{exited:#}");
}

#[tokio::test]
async fn a_terminal_is_left_once_its_call_completes() {
    let host = host();
    let hub = hub(&host).await;
    open(&hub).await;
    terminal_once(&hub, |terminal| terminal["output"].is_object()).await;

    act(
        &host,
        CHAT,
        1,
        json!({
            "type": "chat/toolCallComplete", "turnId": "t1", "toolCallId": "c1",
            "result": {
                "success": true, "pastTenseMessage": "Ran ls",
                "content": [terminal_content(Some(json!({ "exitCode": 0, "preview": "a.txt\n" })))]
            }
        }),
    )
    .await;

    assert!(
        asked_of_terminal(&host, "unsubscribe").await,
        "{:#?}",
        host.requests("unsubscribe")
    );
    let completed = terminal_once(&hub, |terminal| terminal["exitStatus"].is_object()).await;
    assert_eq!(completed["exitStatus"]["exitCode"], 0, "{completed:#}");
    assert_eq!(output_of(&completed), "a.txt\n", "{completed:#}");
}

#[tokio::test]
async fn a_terminal_is_left_when_its_session_closes() {
    let host = host();
    let hub = hub(&host).await;
    open(&hub).await;
    terminal_once(&hub, |terminal| terminal["output"].is_object()).await;

    host.push(
        "root/sessionRemoved",
        json!({ "channel": "ahp-root://", "session": SESSION }),
    )
    .await;

    assert!(
        asked_of_terminal(&host, "unsubscribe").await,
        "{:#?}",
        host.requests("unsubscribe")
    );
}

#[tokio::test]
async fn a_settled_calls_terminal_reads_its_result_without_following_it() {
    let finished = json!([{
        "id": "t1", "message": message("List it"), "state": "complete",
        "responseParts": [{ "kind": "toolCall", "toolCall": {
            "status": "completed", "toolCallId": "c1", "toolName": "run_in_terminal",
            "displayName": "Terminal", "invocationMessage": "Running ls",
            "pastTenseMessage": "Ran ls", "success": true, "confirmed": "not-needed",
            "content": [terminal_content(Some(json!({ "exitCode": 1, "preview": "no such file\n" })))]
        } }]
    }]);
    let host = host_with_chat(chat_state(&finished, &Value::Null));
    let hub = hub(&host).await;

    let terminal = terminal_of(&open(&hub).await).expect("a terminal entry");

    assert_eq!(output_of(&terminal), "no such file\n", "{terminal:#}");
    assert_eq!(terminal["exitStatus"]["exitCode"], 1, "{terminal:#}");
    assert!(
        !host
            .requests("subscribe")
            .iter()
            .any(|params| params["channel"] == TERMINAL),
        "{:#?}",
        host.requests("subscribe")
    );
}

const SIDE: &str = "ahp-chat:/s/side";

/// A chat holding a running terminal, and the session id it is opened by.
#[derive(Clone, Copy, Debug)]
struct Holder {
    chat: &'static str,
    session: &'static str,
}

const MAIN_CHAT: Holder = Holder {
    chat: CHAT,
    session: SESSION,
};
const SIDE_CHAT: Holder = Holder {
    chat: SIDE,
    session: SIDE,
};
const SUB_AGENT: Holder = Holder {
    chat: WORKER,
    session: WORKER,
};

fn chat_running(chat: &str, turns: &Value, active: &Value) -> Value {
    let mut state = chat_state(turns, active);
    state["resource"] = json!(chat);
    state
}

/// A host whose `holder` alone runs the terminal's call.
fn host_of(holder: Holder) -> FakeHost {
    let host = match holder.chat {
        SIDE => {
            let mut session = session_state();
            session["chats"] = json!([
                session_state()["chats"][0],
                { "resource": SIDE, "title": "Aside", "status": 1,
                  "modifiedAt": "2026-12-11T10:00:00Z",
                  "origin": { "kind": "sideChat", "chat": CHAT, "turnId": "t0" } },
            ]);
            host_with_chat(chat_state(&json!([]), &Value::Null)).with_snapshot(SESSION, session)
        }
        WORKER => host_with_chat(chat_state(&json!([]), &delegating())),
        _ => host_with_chat(Value::Null),
    };
    host.with_snapshot(
        holder.chat,
        chat_running(holder.chat, &json!([]), &running_call()),
    )
    .with_snapshot(TERMINAL, terminal_state("a.txt\n"))
}

async fn reading_the_terminal(host: &FakeHost, holder: Holder) -> std::sync::Arc<Hub> {
    let hub = redialing(host).await.expect("the hub connects");
    open(&hub).await;
    terminal_once_in(&hub, holder.session, |terminal| {
        terminal["output"].is_object()
    })
    .await;
    hub
}

fn subscriptions_to_terminal(host: &FakeHost) -> usize {
    host.requests("subscribe")
        .iter()
        .filter(|params| params["channel"] == TERMINAL)
        .count()
}

async fn reads_on_after_a_reconnect(holder: Holder) {
    let host =
        host_of(holder).with_reconnect(json!({ "type": "replay", "missing": [], "actions": [] }));
    let hub = reading_the_terminal(&host, holder).await;
    let before = subscriptions_to_terminal(&host);

    host.drop_connection();
    for _ in 0..200 {
        if subscriptions_to_terminal(&host) > before {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    act(
        &host,
        TERMINAL,
        9,
        json!({ "type": "terminal/data", "data": "b.txt\n" }),
    )
    .await;

    terminal_once_in(&hub, holder.session, |terminal| {
        output_of(terminal) == "a.txt\nb.txt\n"
    })
    .await;
}

fn completed_result() -> Value {
    json!({
        "success": true, "pastTenseMessage": "Ran ls",
        "content": [terminal_content(Some(json!({ "exitCode": 0, "preview": "b.txt\n" })))]
    })
}

fn replaying_the_calls_end(holder: Holder) -> Value {
    json!({ "type": "replay", "missing": [], "actions": [{
        "channel": holder.chat, "serverSeq": 1, "action": {
            "type": "chat/toolCallComplete", "turnId": "t1", "toolCallId": "c1",
            "result": completed_result(),
        }
    }] })
}

fn snapshot_of_the_ended_call(holder: Holder) -> Value {
    let mut call = completed_result();
    for (key, value) in [
        ("status", "completed"),
        ("toolCallId", "c1"),
        ("toolName", "run_in_terminal"),
        ("displayName", "Terminal"),
        ("invocationMessage", "Running ls"),
        ("confirmed", "not-needed"),
    ] {
        call[key] = json!(value);
    }
    let ended = json!([{
        "id": "t1", "message": message("List it"), "state": "complete",
        "responseParts": [{ "kind": "toolCall", "toolCall": call }]
    }]);
    json!({ "type": "snapshot", "snapshots": [{
        "resource": holder.chat, "fromSeq": 4,
        "state": chat_running(holder.chat, &ended, &Value::Null),
    }] })
}

async fn reads_whole_output_of_a_call_ended_while_down(holder: Holder, reconnect: Value) {
    let host = host_of(holder).with_reconnect(reconnect);
    let hub = reading_the_terminal(&host, holder).await;
    let mut ended = terminal_state("a.txt\nmissed.txt\nb.txt\n");
    ended["lifecycle"] = json!({ "status": "exited", "exitCode": 0 });
    host.set_snapshot(TERMINAL, ended);

    host.drop_connection();

    let terminal = terminal_once_in(&hub, holder.session, |terminal| {
        output_of(terminal) == "a.txt\nmissed.txt\nb.txt\n"
    })
    .await;
    assert_eq!(terminal["exitStatus"]["exitCode"], 0, "{terminal:#}");
}

#[tokio::test]
async fn a_main_chats_terminal_reads_on_after_a_reconnect() {
    reads_on_after_a_reconnect(MAIN_CHAT).await;
}

#[tokio::test]
async fn a_side_chats_terminal_reads_on_after_a_reconnect() {
    reads_on_after_a_reconnect(SIDE_CHAT).await;
}

#[tokio::test]
async fn a_sub_agents_terminal_reads_on_after_a_reconnect() {
    reads_on_after_a_reconnect(SUB_AGENT).await;
}

#[tokio::test]
async fn a_main_chats_call_ended_while_down_reads_its_whole_output() {
    for reconnect in [replaying_the_calls_end, snapshot_of_the_ended_call] {
        reads_whole_output_of_a_call_ended_while_down(MAIN_CHAT, reconnect(MAIN_CHAT)).await;
    }
}

#[tokio::test]
async fn a_side_chats_call_ended_while_down_reads_its_whole_output() {
    for reconnect in [replaying_the_calls_end, snapshot_of_the_ended_call] {
        reads_whole_output_of_a_call_ended_while_down(SIDE_CHAT, reconnect(SIDE_CHAT)).await;
    }
}

#[tokio::test]
async fn a_sub_agents_call_ended_while_down_reads_its_whole_output() {
    for reconnect in [replaying_the_calls_end, snapshot_of_the_ended_call] {
        reads_whole_output_of_a_call_ended_while_down(SUB_AGENT, reconnect(SUB_AGENT)).await;
    }
}
