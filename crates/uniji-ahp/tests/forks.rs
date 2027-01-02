//! A chat beside a session's main one is a session of its own under its parent, and a fork is
//! `createChat` with a `fork` or `sideChat` source.

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_ahp::Hub;
use uniji_ahp::testing::FakeHost;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::event::Event;
use uniji_protocol::file::UploadFileRequest;
use uniji_protocol::prompt::{ContentBlock, ResourceLink};
use uniji_protocol::session::{
    ForkCapability, ForkHistory, ForkSessionRequest, ForkSessionResponse,
};
use uniji_server::backend::Backend;

use crate::common::{
    CHAT, SESSION, chat_state, hub, message, open, open_id, rows, said, session_state, summary,
};

const SIDE: &str = "ahp-chat:/s/side";
const BRANCH: &str = "ahp-chat:/s/branch";

fn agents(multiple_chats: &Value) -> Value {
    json!([{
        "provider": "copilot", "displayName": "Copilot", "description": "", "models": [],
        "capabilities": { "multipleChats": multiple_chats },
    }])
}

fn turns() -> Value {
    json!([
        { "id": "t0", "message": message("First"), "responseParts": [], "state": "complete" },
        { "id": "t1", "message": message("Second"), "responseParts": [], "state": "complete" },
    ])
}

fn catalog_entry(chat: &str, origin: &Value) -> Value {
    json!({
        "resource": chat, "title": "Aside", "status": 1,
        "modifiedAt": "2026-12-11T10:00:00Z", "origin": origin,
    })
}

fn host(agents: Value, catalog: Vec<Value>) -> FakeHost {
    let mut session = session_state();
    let mut chats = vec![catalog_entry(CHAT, &Value::Null)];
    chats.extend(catalog);
    session["chats"] = Value::Array(chats);
    FakeHost::speaking("1.1.0")
        .with_agents(agents)
        .with_session_pages(vec![vec![summary(SESSION, "Work", "2026-12-11T10:00:00Z")]])
        .with_snapshot(SESSION, session)
        .with_snapshot(CHAT, chat_state(&turns(), &Value::Null))
        .confirming()
}

fn row<'a>(rows: &'a [Value], id: &str) -> &'a Value {
    rows.iter()
        .find(|row| row["sessionId"] == id)
        .unwrap_or_else(|| panic!("no row {id} in {rows:#?}"))
}

async fn listed_and_opened(host: &FakeHost) -> Arc<Hub> {
    let hub = hub(host).await;
    rows(&hub).await;
    open(&hub).await;
    hub
}

fn parent(rows: &[Value], id: &str) -> Value {
    row(rows, id)["_meta"]["sh.uniji/session"]["parent"].clone()
}

fn origin(rows: &[Value], id: &str) -> Value {
    row(rows, id)["_meta"]["sh.uniji/session"]["origin"].clone()
}

fn forked_from(id: &str) -> Value {
    json!({ "sessionId": id, "kind": "forked" })
}

async fn nested_chats(reversed: bool) {
    let side = json!({ "kind": "sideChat", "chat": CHAT, "turnId": "t0" });
    let branch = json!({ "kind": "fork", "chat": SIDE, "turnId": "t0" });
    let mut catalog = vec![catalog_entry(SIDE, &side), catalog_entry(BRANCH, &branch)];
    if reversed {
        catalog.reverse();
    }
    let host = host(agents(&json!({})), catalog)
        .with_snapshot(SIDE, side_chat_state(SIDE, &side))
        .with_snapshot(BRANCH, side_chat_state(BRANCH, &branch));

    let hub = listed_and_opened(&host).await;

    let rows = rows(&hub).await;
    assert_eq!(parent(&rows, SIDE), SESSION, "{rows:#?}");
    assert_eq!(parent(&rows, BRANCH), SIDE, "{rows:#?}");
    assert_eq!(origin(&rows, SIDE)["kind"], "side_chat", "{rows:#?}");
    assert_eq!(origin(&rows, SIDE)["sessionId"], SESSION, "{rows:#?}");
    assert_eq!(origin(&rows, BRANCH), forked_from(SIDE), "{rows:#?}");
    assert_eq!(row(&rows, SIDE)["title"], "Aside");
    assert_ne!(
        row(&rows, SIDE)["_meta"]["sh.uniji/session"]["subagent"],
        true,
        "a side chat is not a sub-agent"
    );
}

#[tokio::test]
async fn a_side_chat_in_the_catalog_is_a_session_under_its_parent() {
    nested_chats(false).await;
}

#[tokio::test]
async fn a_chat_listed_before_its_parent_chat_is_still_followed() {
    nested_chats(true).await;
}

fn side_chat_state(chat: &str, origin: &Value) -> Value {
    json!({ "resource": chat, "title": "Aside", "status": 1, "modifiedAt": "2026-12-11T10:00:00Z", "turns": [], "origin": origin })
}

async fn listed_with(hub: &Hub, chat: &str, present: bool) -> Vec<Value> {
    for _ in 0..200 {
        let found = rows(hub).await;
        if found.iter().any(|row| row["sessionId"] == chat) == present {
            return found;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("{chat} never became present={present}");
}

fn chat_added(summary: &Value) -> Value {
    json!({ "channel": SESSION, "serverSeq": 1, "action": { "type": "session/chatAdded", "summary": summary } })
}

#[tokio::test]
async fn a_chat_added_to_an_open_session_is_a_session_under_its_parent() {
    let side = json!({ "kind": "sideChat", "chat": CHAT, "turnId": "t0" });
    let branch = json!({ "kind": "fork", "chat": SIDE, "turnId": "t0" });
    let host = host(agents(&json!({})), vec![])
        .with_snapshot(SIDE, side_chat_state(SIDE, &side))
        .with_snapshot(BRANCH, side_chat_state(BRANCH, &branch));
    let hub = listed_and_opened(&host).await;
    assert!(rows(&hub).await.iter().all(|row| row["sessionId"] != SIDE));

    host.push("action", chat_added(&catalog_entry(SIDE, &side)))
        .await;
    host.push("action", chat_added(&catalog_entry(BRANCH, &branch)))
        .await;

    let rows = listed_with(&hub, BRANCH, true).await;
    assert_eq!(parent(&rows, SIDE), SESSION, "{rows:#?}");
    assert_eq!(parent(&rows, BRANCH), SIDE, "{rows:#?}");
}

#[tokio::test]
async fn a_hidden_chat_added_to_an_open_session_is_not_followed() {
    let visible = catalog_entry(BRANCH, &Value::Null);
    let host = host(agents(&json!({})), vec![])
        .with_snapshot(SIDE, side_chat_state(SIDE, &Value::Null))
        .with_snapshot(BRANCH, side_chat_state(BRANCH, &Value::Null));
    let hub = listed_and_opened(&host).await;
    let mut hidden = catalog_entry(SIDE, &Value::Null);
    hidden["interactivity"] = json!("hidden");

    host.push("action", chat_added(&hidden)).await;
    host.push("action", chat_added(&visible)).await;

    let rows = listed_with(&hub, BRANCH, true).await;
    assert_eq!(parent(&rows, BRANCH), SESSION, "{rows:#?}");
    assert_eq!(
        origin(&rows, BRANCH),
        Value::Null,
        "the host names no source"
    );
    assert!(rows.iter().all(|row| row["sessionId"] != SIDE));
    assert!(
        host.requests("subscribe")
            .iter()
            .all(|params| params["channel"] != SIDE)
    );
}

#[tokio::test]
async fn a_forks_chat_survives_the_removal_of_its_source_chat() {
    let side = json!({ "kind": "sideChat", "chat": CHAT, "turnId": "t0" });
    let branch = json!({ "kind": "fork", "chat": SIDE, "turnId": "t0" });
    let host = host(
        agents(&json!({})),
        vec![catalog_entry(SIDE, &side), catalog_entry(BRANCH, &branch)],
    )
    .with_snapshot(SIDE, side_chat_state(SIDE, &side))
    .with_snapshot(BRANCH, side_chat_state(BRANCH, &branch));
    let hub = listed_and_opened(&host).await;

    host.push(
        "action",
        json!({ "channel": SESSION, "serverSeq": 1, "action": {
            "type": "session/chatRemoved", "chat": SIDE,
        } }),
    )
    .await;

    let rows = listed_with(&hub, SIDE, false).await;
    assert_eq!(parent(&rows, BRANCH), SESSION, "{rows:#?}");
    assert_eq!(origin(&rows, BRANCH), forked_from(SIDE), "{rows:#?}");
}

#[tokio::test]
async fn a_chat_removed_from_an_open_session_has_its_row_deleted() {
    let side = json!({ "kind": "sideChat", "chat": CHAT, "turnId": "t0" });
    let host = host(agents(&json!({})), vec![catalog_entry(SIDE, &side)])
        .with_snapshot(SIDE, side_chat_state(SIDE, &side));
    let hub = listed_and_opened(&host).await;
    assert!(rows(&hub).await.iter().any(|row| row["sessionId"] == SIDE));

    host.push(
        "action",
        json!({ "channel": SESSION, "serverSeq": 1, "action": {
            "type": "session/chatRemoved", "chat": SIDE,
        } }),
    )
    .await;

    listed_with(&hub, SIDE, false).await;
}

#[tokio::test]
async fn a_chat_renamed_on_the_host_is_retitled_on_its_row() {
    let side = json!({ "kind": "sideChat", "chat": CHAT, "turnId": "t0" });
    let host = host(agents(&json!({})), vec![catalog_entry(SIDE, &side)])
        .with_snapshot(SIDE, side_chat_state(SIDE, &side));
    let hub = listed_and_opened(&host).await;
    let mut events = hub.events();
    assert_eq!(row(&rows(&hub).await, SIDE)["title"], "Aside");

    host.push(
        "action",
        json!({ "channel": SESSION, "serverSeq": 1, "action": {
            "type": "session/chatUpdated", "chat": SIDE, "changes": { "title": "Renamed" },
        } }),
    )
    .await;

    let changed = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Ok((Event::SessionChanged(changed), _)) = events.recv().await
                && changed.session.id == SIDE
            {
                return changed.session;
            }
        }
    })
    .await
    .expect("a row change in time");
    assert_eq!(changed.title, "Renamed");
    assert_eq!(row(&rows(&hub).await, SIDE)["title"], "Renamed");
    assert_eq!(parent(&rows(&hub).await, SIDE), SESSION);
}

fn fork_of(history: Option<ForkHistory>, message_id: Option<&str>) -> ForkSessionRequest {
    let mut request = ForkSessionRequest::new(SESSION);
    if let Some(message_id) = message_id {
        request = request.with_message_id(message_id);
    }
    if let Some(history) = history {
        request = request.with_history(history);
    }
    request
}

async fn forked(hub: &Hub, request: ForkSessionRequest) -> Result<ForkSessionResponse, RpcError> {
    let forked = Backend::fork(hub, request).await?;
    Ok(serde_json::from_value(forked).expect("a fork response"))
}

#[tokio::test]
async fn a_fork_on_an_agent_advertising_neither_capability_is_refused() {
    let host = host(agents(&json!({})), Vec::new());
    let hub = listed_and_opened(&host).await;

    let refused = forked(&hub, fork_of(None, None))
        .await
        .expect_err("refused");

    assert_eq!(refused.reason(), Some("forkUnsupported"));
    assert_eq!(host.requests("createChat").len(), 0);
}

#[tokio::test]
async fn a_verbatim_fork_is_a_chat_forked_after_the_turn_before_its_prompt() {
    let host = host(agents(&json!({ "fork": true })), Vec::new());
    let hub = listed_and_opened(&host).await;
    let opened = open(&hub).await;
    let second = opened["transcript"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entry| entry["body"]["sessionUpdate"] == "user_message")
        .filter_map(|entry| entry["body"]["messageId"].as_str())
        .nth(1)
        .expect("a second prompt")
        .to_string();

    let forked = forked(&hub, fork_of(None, Some(&second)))
        .await
        .expect("forked");

    let created = host.requests("createChat");
    assert_eq!(created.len(), 1, "{created:#?}");
    assert_eq!(created[0]["channel"], SESSION);
    assert_eq!(
        created[0]["source"],
        json!({ "kind": "fork", "chat": CHAT, "turnId": "t0" })
    );
    assert_eq!(
        uniji_protocol::session::fork_history(&forked),
        Some(ForkHistory::Verbatim)
    );
    let rows = rows(&hub).await;
    let id = forked.session_id.to_string();
    assert_eq!(parent(&rows, &id), SESSION);
    assert_eq!(origin(&rows, &id), forked_from(SESSION));
    let fork = open_id(&hub, &forked.session_id.to_string()).await;
    assert_eq!(said(&fork, "user_message"), ["First"]);
}

#[tokio::test]
async fn a_whole_fork_is_cut_after_the_newest_completed_turn() {
    let host = host(agents(&json!({ "fork": true })), Vec::new());
    let hub = listed_and_opened(&host).await;

    forked(&hub, fork_of(None, None)).await.expect("forked");

    assert_eq!(host.requests("createChat")[0]["source"]["turnId"], "t1");
}

#[tokio::test]
async fn a_context_fork_is_a_side_chat_started_by_its_prompt() {
    let host = host(
        agents(&json!({ "fork": true, "sideChat": true })),
        Vec::new(),
    );
    let hub = listed_and_opened(&host).await;
    let request = fork_of(Some(ForkHistory::Context), None)
        .with_prompt(vec![ContentBlock::from("What changed?")]);

    let forked = forked(&hub, request).await.expect("forked");

    let created = host.requests("createChat");
    assert_eq!(created[0]["source"]["kind"], "sideChat", "{created:#?}");
    assert_eq!(created[0]["initialMessage"]["text"], "What changed?");
    let side = open_id(&hub, &forked.session_id.to_string()).await;
    assert_eq!(said(&side, "user_message"), ["What changed?"]);
    assert_eq!(
        uniji_protocol::session::fork_history(&forked),
        Some(ForkHistory::Context)
    );
}

#[tokio::test]
async fn a_fork_with_no_completed_turn_before_its_prompt_is_refused() {
    let host = host(agents(&json!({ "fork": true })), Vec::new());
    let hub = listed_and_opened(&host).await;
    let first = open(&hub).await["transcript"]
        .as_array()
        .into_iter()
        .flatten()
        .find_map(|entry| entry["body"]["messageId"].as_str().map(String::from))
        .expect("a first prompt");

    let refused = forked(&hub, fork_of(None, Some(&first)))
        .await
        .expect_err("refused");

    assert_eq!(refused.reason(), Some("noForkPoint"));
    assert_eq!(host.requests("createChat").len(), 0);
}

#[tokio::test]
async fn a_turn_the_host_rejects_is_no_fork_point() {
    let host =
        host(agents(&json!({ "fork": true })), Vec::new()).refusing_chats(-32602, "unknown turn");
    let hub = listed_and_opened(&host).await;

    let refused = forked(&hub, fork_of(None, None))
        .await
        .expect_err("refused");

    assert_eq!(refused.reason(), Some("noForkPoint"));
}

#[tokio::test]
async fn the_grant_names_each_history_the_agent_advertises() {
    let host = host(
        agents(&json!({ "fork": true, "sideChat": true })),
        Vec::new(),
    );
    let hub = listed_and_opened(&host).await;

    let grant = Backend::fork_capability(hub.as_ref(), SESSION)
        .await
        .expect("a grant");

    assert_eq!(
        grant,
        Some(ForkCapability {
            side_chat: true,
            ..ForkCapability::carrying(vec![ForkHistory::Verbatim, ForkHistory::Context])
        })
    );
    let rows = rows(&hub).await;
    assert!(
        row(&rows, SESSION)["_meta"]["sh.uniji/session"]["capabilities"]["fork"].is_object(),
        "{rows:#?}"
    );
}

#[tokio::test]
async fn a_context_preference_without_a_prompt_falls_back_to_verbatim() {
    let host = host(
        agents(&json!({ "fork": true, "sideChat": true })),
        Vec::new(),
    );
    let hub = listed_and_opened(&host).await;

    let forked = forked(&hub, fork_of(Some(ForkHistory::Context), None))
        .await
        .expect("forked");

    assert_eq!(
        uniji_protocol::session::fork_history(&forked),
        Some(ForkHistory::Verbatim)
    );
    assert_eq!(host.requests("createChat")[0]["source"]["kind"], "fork");
}

fn prompted(request: ForkSessionRequest, text: &str) -> ForkSessionRequest {
    request.with_prompt(vec![ContentBlock::from(text)])
}

#[tokio::test]
async fn a_context_fork_of_a_running_chat_takes_the_running_turn() {
    let running = json!({
        "id": "t2", "startedAt": "2026-12-11T10:00:00Z", "message": message("Third"),
        "responseParts": [],
    });
    let host = host(agents(&json!({ "sideChat": true })), Vec::new())
        .with_snapshot(CHAT, chat_state(&turns(), &running));
    let hub = listed_and_opened(&host).await;

    forked(&hub, prompted(fork_of(None, None), "Why?"))
        .await
        .expect("forked");

    assert_eq!(host.requests("createChat")[0]["source"]["turnId"], "t2");
}

#[tokio::test]
async fn a_fork_elsewhere_than_its_source_is_refused() {
    let host = host(agents(&json!({ "fork": true })), Vec::new());
    let hub = listed_and_opened(&host).await;
    let mut request = fork_of(None, None);
    request.cwd = Some("/tmp".to_string());

    let refused = forked(&hub, request).await.expect_err("refused");

    assert!(
        refused.message.contains("where its source does"),
        "{refused:?}"
    );
    assert_eq!(host.requests("createChat").len(), 0);
    let mut request = fork_of(None, None);
    request.cwd = Some("/Users/someone/work".to_string());
    forked(&hub, request).await.expect("forked in place");
}

#[tokio::test]
async fn a_forks_starting_model_rides_its_first_message() {
    let agents = json!([{
        "provider": "copilot", "displayName": "Copilot", "description": "",
        "models": [
            { "id": "default", "provider": "copilot", "name": "Default" },
            { "id": "fast", "provider": "copilot", "name": "Fast" },
        ],
        "capabilities": { "multipleChats": { "fork": true } },
    }]);
    let host = host(agents, Vec::new());
    let hub = listed_and_opened(&host).await;
    let request: ForkSessionRequest = serde_json::from_value(json!({
        "sessionId": SESSION,
        "configOptions": [{ "configId": "model", "type": "id", "value": "fast" }],
        "_meta": { "sh.uniji/sessionFork": { "prompt": [{ "type": "text", "text": "Go" }] } },
    }))
    .expect("a fork");

    forked(&hub, request).await.expect("forked");

    let created = host.requests("createChat");
    assert_eq!(
        created[0]["initialMessage"]["model"]["id"], "fast",
        "{created:#?}"
    );
}

#[tokio::test]
async fn a_fork_whose_chat_cannot_be_opened_is_disposed() {
    let host = host(agents(&json!({ "fork": true })), Vec::new()).leaving_chats_unservable();
    let hub = listed_and_opened(&host).await;

    forked(&hub, fork_of(None, None))
        .await
        .expect_err("refused");

    let made = host.requests("createChat")[0]["chat"].clone();
    let disposed = host.requests("disposeChat");
    assert_eq!(disposed.len(), 1, "{disposed:#?}");
    assert_eq!(disposed[0]["channel"], made);
    assert!(row_of(&rows(&hub).await, made.as_str().unwrap_or_default()).is_none());
}

fn row_of<'a>(rows: &'a [Value], id: &str) -> Option<&'a Value> {
    rows.iter().find(|row| row["sessionId"] == id)
}

const HIDDEN: &str = "ahp-chat:/s/hidden";
const WATCHED: &str = "ahp-chat:/s/watched";

fn chat_snapshot(chat: &str) -> Value {
    json!({ "resource": chat, "title": "Aside", "status": 1, "modifiedAt": "2026-12-11T10:00:00Z", "turns": [] })
}

#[tokio::test]
async fn the_catalog_honours_each_chats_interactivity_and_agent() {
    let mut hidden = catalog_entry(HIDDEN, &Value::Null);
    hidden["interactivity"] = json!("hidden");
    let mut watched = catalog_entry(WATCHED, &Value::Null);
    watched["interactivity"] = json!("read-only");
    let mut side = catalog_entry(SIDE, &Value::Null);
    side["provider"] = json!("claude");
    let agents = json!([
        { "provider": "copilot", "displayName": "Copilot", "description": "", "models": [] },
        { "provider": "claude", "displayName": "Claude", "description": "", "models": [],
          "capabilities": { "multipleChats": { "fork": true } } },
    ]);
    let host = host(agents, vec![hidden, watched, side])
        .with_snapshot(HIDDEN, chat_snapshot(HIDDEN))
        .with_snapshot(WATCHED, chat_snapshot(WATCHED))
        .with_snapshot(SIDE, chat_snapshot(SIDE));
    let hub = listed_and_opened(&host).await;

    let rows = rows(&hub).await;
    assert!(row_of(&rows, HIDDEN).is_none(), "{rows:#?}");
    let side = &row(&rows, SIDE)["_meta"]["sh.uniji/session"];
    assert_eq!(side["agent"], "claude");
    assert!(side["capabilities"]["fork"].is_object(), "{side:#?}");
    assert!(
        row(&rows, SESSION)["_meta"]["sh.uniji/session"]["capabilities"]["fork"].is_null(),
        "the session's own agent grants no fork"
    );
    let watched = &row(&rows, WATCHED)["_meta"]["sh.uniji/session"];
    assert!(watched["capabilities"]["fork"].is_null(), "{watched:#?}");
    let refused = Backend::fork(hub.as_ref(), ForkSessionRequest::new(WATCHED))
        .await
        .expect_err("refused");
    assert!(refused.message.contains("read-only"), "{refused:?}");
}

#[tokio::test]
async fn a_deleted_session_deletes_its_chats_rows() {
    let side = json!({ "kind": "sideChat", "chat": CHAT, "turnId": "t0" });
    let host = host(agents(&json!({})), vec![catalog_entry(SIDE, &side)])
        .with_snapshot(SIDE, chat_snapshot(SIDE));
    let hub = listed_and_opened(&host).await;
    let mut events = hub.events();

    Backend::delete(
        hub.as_ref(),
        serde_json::from_value(json!({ "sessionId": SESSION })).expect("a delete"),
    )
    .await
    .expect("deleted");

    let deleted = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Ok((Event::SessionDeleted(deleted), _)) = events.recv().await
                && deleted.session_id == SIDE
            {
                return deleted;
            }
        }
    })
    .await;
    assert!(deleted.is_ok(), "no deletion of {SIDE}");
}

fn with_side_and_branch(host: FakeHost, side: &Value, branch: &Value) -> FakeHost {
    let running = json!({
        "id": "s1", "startedAt": "2026-12-11T10:00:00Z", "message": message("Aside?"),
        "responseParts": [],
    });
    let mut side_state = side_chat_state(SIDE, side);
    side_state["activeTurn"] = running;
    host.with_snapshot(SIDE, side_state)
        .with_snapshot(BRANCH, side_chat_state(BRANCH, branch))
}

async fn deleted_side_chat(host: &FakeHost) -> Vec<Value> {
    let hub = listed_and_opened(host).await;
    open_id(&hub, SIDE).await;

    Backend::delete(
        hub.as_ref(),
        serde_json::from_value(json!({ "sessionId": SIDE })).expect("a delete"),
    )
    .await
    .expect("deleted");

    rows(&hub).await
}

#[tokio::test]
async fn deleting_a_side_chat_disposes_the_chat_alone_once_its_turn_is_cancelled() {
    let side = json!({ "kind": "sideChat", "chat": CHAT, "turnId": "t0" });
    let branch = json!({ "kind": "fork", "chat": SIDE, "turnId": "t0" });
    let catalog = vec![catalog_entry(SIDE, &side), catalog_entry(BRANCH, &branch)];
    let host = with_side_and_branch(host(agents(&json!({})), catalog), &side, &branch);

    let rows = deleted_side_chat(&host).await;

    assert_eq!(host.requests("disposeChat")[0]["channel"], SIDE);
    assert_eq!(host.requests("disposeSession"), Vec::<Value>::new());
    let methods = host.methods();
    let cancelled = host
        .requests("dispatchAction")
        .iter()
        .position(|params| params["action"]["type"] == "chat/turnCancelled");
    assert!(cancelled.is_some(), "the running turn was not cancelled");
    let dispatched_before_dispose = methods
        .iter()
        .take_while(|method| *method != "disposeChat")
        .filter(|method| *method == "dispatchAction")
        .count();
    assert!(
        dispatched_before_dispose > cancelled.expect("cancelled"),
        "the turn was cancelled after the chat was disposed: {methods:?}"
    );
    assert!(row_of(&rows, SIDE).is_none(), "{rows:#?}");
    assert!(row_of(&rows, SESSION).is_some(), "{rows:#?}");
    assert_eq!(parent(&rows, BRANCH), SESSION, "{rows:#?}");
}

#[tokio::test]
async fn a_side_chat_the_host_no_longer_has_is_deleted() {
    let side = json!({ "kind": "sideChat", "chat": CHAT, "turnId": "t0" });
    let branch = json!({ "kind": "fork", "chat": SIDE, "turnId": "t0" });
    let host = with_side_and_branch(
        host(agents(&json!({})), vec![catalog_entry(SIDE, &side)]).forgetting_sessions(),
        &side,
        &branch,
    );

    let rows = deleted_side_chat(&host).await;

    assert!(row_of(&rows, SIDE).is_none(), "{rows:#?}");
}

#[tokio::test]
async fn resuming_a_side_chat_sends_its_config_to_the_session_that_owns_it() {
    let side = json!({ "kind": "sideChat", "chat": CHAT, "turnId": "t0" });
    let mut session = session_state();
    session["chats"] = json!([
        catalog_entry(CHAT, &Value::Null),
        catalog_entry(SIDE, &side),
    ]);
    session["config"] = json!({
        "schema": { "type": "object", "properties": {
            "acp.fast": {
                "type": "string", "title": "Fast mode", "enum": ["off", "on"],
                "sessionMutable": true
            }
        } },
        "values": { "acp.fast": "off" }
    });
    let host = host(agents(&json!({})), vec![])
        .with_snapshot(SESSION, session)
        .with_snapshot(SIDE, side_chat_state(SIDE, &side));
    let hub = listed_and_opened(&host).await;
    let request = serde_json::from_value(json!({
        "sessionId": SIDE, "cwd": "/tmp/work", "mcpServers": [],
        "configOptions": [{ "configId": "acp.fast", "type": "id", "value": "on" }],
    }))
    .expect("a resume");

    let answered = Backend::resume(hub.as_ref(), request)
        .await
        .expect("resumed");

    assert_eq!(
        answered["configOptions"][0]["currentValue"], "on",
        "{answered:#}"
    );
    let dispatched = host
        .dispatched("session/configChanged")
        .await
        .expect("a config change");
    assert_eq!(dispatched["channel"], SESSION);
}

async fn uploaded(hub: &Hub, session_id: &str) -> String {
    let upload = UploadFileRequest {
        session_id: session_id.to_string(),
        name: "dot.png".to_string(),
        mime_type: "image/png".to_string(),
        data: "iVBORw==".to_string(),
    };
    let link = Backend::upload(hub, upload).await.expect("uploaded");
    link["uri"].as_str().expect("a uri").to_string()
}

async fn assert_gone(hub: &Hub, uri: &str) {
    let fetch = serde_json::from_value(json!({ "uri": uri })).expect("a fetch");
    let refused = Backend::fetch(hub, fetch).await.expect_err("released");
    assert_eq!(refused, RpcError::resource_not_found(uri));
}

async fn delete_session(hub: &Hub) {
    let delete = serde_json::from_value(json!({ "sessionId": SESSION })).expect("a delete");
    Backend::delete(hub, delete).await.expect("deleted");
}

#[tokio::test]
async fn deleting_a_session_drops_the_uploads_of_a_fork_of_its_side_chat() {
    let side = json!({ "kind": "sideChat", "chat": CHAT, "turnId": "t0" });
    let branch = json!({ "kind": "fork", "chat": SIDE, "turnId": "t0" });
    let catalog = vec![catalog_entry(SIDE, &side), catalog_entry(BRANCH, &branch)];
    let host = host(agents(&json!({})), catalog)
        .with_snapshot(SIDE, side_chat_state(SIDE, &side))
        .with_snapshot(BRANCH, side_chat_state(BRANCH, &branch));
    let hub = listed_and_opened(&host).await;
    let uri = uploaded(&hub, BRANCH).await;

    delete_session(&hub).await;

    assert_gone(&hub, &uri).await;
}

#[tokio::test]
async fn deleting_a_closed_session_drops_its_side_chats_uploads() {
    let side = json!({ "kind": "sideChat", "chat": CHAT, "turnId": "t0" });
    let host = host(agents(&json!({})), vec![catalog_entry(SIDE, &side)])
        .with_snapshot(SIDE, side_chat_state(SIDE, &side));
    let hub = listed_and_opened(&host).await;
    let uri = uploaded(&hub, SIDE).await;
    let close = serde_json::from_value(json!({ "sessionId": SESSION })).expect("a close");
    Backend::close(hub.as_ref(), close).await.expect("closed");

    delete_session(&hub).await;

    assert_gone(&hub, &uri).await;
}

#[tokio::test]
async fn a_forks_first_prompt_carries_its_links() {
    let host = host(
        agents(&json!({ "fork": true, "sideChat": true })),
        Vec::new(),
    );
    let hub = listed_and_opened(&host).await;
    let request = fork_of(Some(ForkHistory::Context), None).with_prompt(vec![
        ContentBlock::from("What changed?"),
        ContentBlock::ResourceLink(ResourceLink::new("spec", "https://example.com/spec")),
    ]);

    forked(&hub, request).await.expect("forked");

    assert_eq!(
        host.requests("createChat")[0]["initialMessage"]["text"],
        "What changed?\n\nspec: https://example.com/spec"
    );
}
