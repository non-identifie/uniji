//! A side chat is `createChat` with a `sideChat` source, tied to its session until `moveChat`
//! makes it one of its own.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_ahp::Hub;
use uniji_ahp::testing::{FakeHost, MOVED_SESSION, redialing};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::ContentBlock;
use uniji_protocol::session::{
    DetachRequest, ForkHistory, ForkSessionRequest, ForkSessionResponse, ListSessionsRequest,
    SideChatRequest,
};
use uniji_server::backend::{Backend, Withdrawal};

use crate::common::{
    CHAT, SESSION, chat_state, hub, message, open, open_id, rows, said, session_state, summary,
};

const SIDE: &str = "ahp-chat:/s/side";
const UNDER: &str = "ahp-chat:/s/under";

fn reply(id: &str, text: &str) -> Value {
    json!([{ "kind": "markdown", "id": id, "content": text }])
}

fn turns() -> Value {
    json!([
        { "id": "t0", "message": message("First"), "responseParts": reply("r0", "One"), "state": "complete" },
        { "id": "t1", "message": message("Second"), "responseParts": reply("r1", "Two"), "state": "complete" },
    ])
}

fn running() -> Value {
    json!({
        "id": "t2", "startedAt": "2026-12-11T10:00:00Z", "message": message("Third"),
        "responseParts": reply("r2", "Three so far"),
    })
}

fn quoting(chat: &str, turn: &str) -> Value {
    json!({
        "kind": "sideChat", "chat": chat, "turnId": turn,
        "selection": { "text": "Two", "responsePartId": "r1" },
    })
}

fn asking(chat: &str, turn: &str) -> Value {
    json!({ "kind": "sideChat", "chat": chat, "turnId": turn })
}

fn entry(chat: &str, origin: &Value) -> Value {
    json!({
        "resource": chat, "title": "Aside", "status": 1,
        "modifiedAt": "2026-12-11T10:00:00Z", "origin": origin, "movable": true,
    })
}

fn state(chat: &str, origin: &Value, movable: bool) -> Value {
    let mut state = entry(chat, origin);
    state["movable"] = json!(movable);
    state["turns"] = json!([
        { "id": "s0", "message": message("Why?"), "responseParts": reply("sr0", "Because"), "state": "complete" },
    ]);
    state
}

/// A host whose agent serves side chats, its session's catalog holding `beside` its main chat.
fn host(active: &Value, beside: &[(&str, Value)]) -> FakeHost {
    let mut session = session_state();
    let mut chats = vec![entry(CHAT, &Value::Null)];
    chats.extend(beside.iter().map(|(chat, origin)| entry(chat, origin)));
    session["chats"] = Value::Array(chats);
    let host = FakeHost::speaking("1.1.0")
        .with_agents(json!([{
            "provider": "copilot", "displayName": "Copilot", "description": "", "models": [],
            "capabilities": { "multipleChats": { "fork": true, "sideChat": true } },
        }]))
        .with_session_pages(vec![vec![summary(SESSION, "Work", "2026-12-11T10:00:00Z")]])
        .with_snapshot(SESSION, session)
        .with_snapshot(CHAT, chat_state(&turns(), active))
        .confirming();
    beside.iter().fold(host, |host, (chat, origin)| {
        host.with_snapshot(chat, state(chat, origin, true))
    })
}

async fn opened(host: &FakeHost) -> Arc<Hub> {
    let hub = hub(host).await;
    rows(&hub).await;
    open(&hub).await;
    hub
}

fn meta(rows: &[Value], id: &str) -> Value {
    let row = rows.iter().find(|row| row["sessionId"] == id);
    row.unwrap_or_else(|| panic!("no row {id} in {rows:#?}"))["_meta"]["sh.uniji/session"].clone()
}

fn is_listed(rows: &[Value], id: &str) -> bool {
    rows.iter().any(|row| row["sessionId"] == id)
}

/// The id of the message of `kind` saying `text`.
async fn message_id(hub: &Hub, kind: &str, text: &str) -> String {
    let opened = open(hub).await;
    let entries = opened["transcript"].as_array().cloned().unwrap_or_default();
    entries
        .iter()
        .map(|entry| &entry["body"])
        .find(|body| body["sessionUpdate"] == kind && body["content"][0]["text"] == text)
        .and_then(|body| body["messageId"].as_str())
        .unwrap_or_else(|| panic!("no {kind} saying {text} in {opened:#}"))
        .to_string()
}

async fn asked(
    hub: &Hub,
    message_id: Option<&str>,
    selection: Option<&str>,
) -> Result<ForkSessionResponse, RpcError> {
    let request = ForkSessionRequest::new(SESSION)
        .with_side_chat(SideChatRequest {
            message_id: message_id.map(String::from),
            selection: selection.map(String::from),
        })
        .with_prompt(vec![ContentBlock::from("Why?")]);
    let made = Backend::fork(hub, request).await?;
    Ok(serde_json::from_value(made).expect("a fork response"))
}

async fn detached(hub: &Hub, id: &str) -> Result<String, RpcError> {
    let request = DetachRequest {
        session_id: id.to_string(),
    };
    let answered = Backend::detach(hub, request).await?;
    Ok(answered["sessionId"].as_str().expect("an id").to_string())
}

/// Waits until `id`'s row satisfies `reads`.
async fn row_reading(hub: &Hub, id: &str, reads: impl Fn(&Value) -> bool) -> Value {
    for _ in 0..200 {
        let found = rows(hub).await;
        if is_listed(&found, id) && reads(&meta(&found, id)) {
            return meta(&found, id);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{id} never read so: {:#?}", rows(hub).await);
}

#[tokio::test]
async fn a_side_chat_names_the_finished_turn_of_its_message_and_its_selection() {
    let host = host(&Value::Null, &[]);
    let hub = opened(&host).await;

    let made = asked(&hub, Some("r0"), Some("One")).await.expect("made");

    assert_eq!(
        host.requests("createChat")[0]["source"],
        json!({
            "kind": "sideChat", "chat": CHAT, "turnId": "t0",
            "selection": { "text": "One", "responsePartId": "r0" },
        })
    );
    assert_eq!(
        uniji_protocol::session::fork_history(&made),
        Some(ForkHistory::Context)
    );
    let id = made.session_id.to_string();
    assert_eq!(
        said(&open_id(&hub, &id).await, "user_message"),
        ["Why?"],
        "it starts at its own prompt"
    );
    let row = meta(&rows(&hub).await, &id);
    assert_eq!(
        row["origin"],
        json!({
            "sessionId": SESSION, "kind": "side_chat", "messageId": "r0", "selection": "One",
        })
    );
    assert_eq!(row["sideChat"], json!({ "detachable": false }));
    assert_eq!(row["parent"], SESSION);
}

#[tokio::test]
async fn a_side_chat_about_a_message_of_the_running_turn_names_that_turn() {
    let host = host(&running(), &[]);
    let hub = opened(&host).await;

    asked(&hub, Some("r2"), Some("so far")).await.expect("made");

    assert_eq!(
        host.requests("createChat")[0]["source"],
        json!({
            "kind": "sideChat", "chat": CHAT, "turnId": "t2",
            "selection": { "text": "so far", "responsePartId": "r2" },
        })
    );
    assert_eq!(host.requests("dispatchAction"), Vec::<Value>::new());
}

#[tokio::test]
async fn a_side_chat_about_a_prompt_names_the_prompts_own_turn() {
    let host = host(&running(), &[]);
    let hub = opened(&host).await;
    let second = message_id(&hub, "user_message", "Second").await;

    let made = asked(&hub, Some(&second), Some("  ")).await.expect("made");

    assert_eq!(
        host.requests("createChat")[0]["source"],
        json!({ "kind": "sideChat", "chat": CHAT, "turnId": "t1" }),
        "a blank selection is none"
    );
    let row = meta(&rows(&hub).await, &made.session_id.to_string());
    assert_eq!(row["origin"]["messageId"], second);
    assert_eq!(row["origin"]["selection"], Value::Null);
}

#[tokio::test]
async fn a_side_chat_about_no_message_takes_the_newest_turn() {
    for (active, turn) in [(Value::Null, "t1"), (running(), "t2")] {
        let host = host(&active, &[]);
        let hub = opened(&host).await;

        asked(&hub, None, None).await.expect("made");

        assert_eq!(host.requests("createChat")[0]["source"]["turnId"], turn);
    }
}

#[tokio::test]
async fn a_side_chat_about_an_unknown_message_is_refused() {
    let host = host(&Value::Null, &[]);
    let hub = opened(&host).await;

    let refused = asked(&hub, Some("nowhere"), None)
        .await
        .expect_err("refused");

    assert_eq!(refused.reason(), Some("noForkPoint"));
    assert_eq!(host.requests("createChat").len(), 0);
}

#[tokio::test]
async fn a_side_chat_made_elsewhere_names_its_message_its_selection_and_its_tie() {
    let host = host(
        &Value::Null,
        &[(SIDE, quoting(CHAT, "t1")), (UNDER, asking(SIDE, "s0"))],
    );
    let hub = opened(&host).await;

    let listed = rows(&hub).await;

    let side = meta(&listed, SIDE);
    assert_eq!(
        side["origin"],
        json!({
            "sessionId": SESSION, "kind": "side_chat", "messageId": "r1", "selection": "Two",
        })
    );
    assert_eq!(side["sideChat"], json!({ "detachable": true }));
    let under = meta(&listed, UNDER);
    let opened = open_id(&hub, SIDE).await;
    assert_eq!(under["origin"]["sessionId"], SIDE);
    assert_eq!(
        under["origin"]["messageId"], opened["transcript"][0]["body"]["messageId"],
        "with no selection, the prompt of its turn"
    );
    assert_eq!(meta(&listed, SESSION)["sideChat"], Value::Null);
}

#[tokio::test]
async fn a_side_chat_can_be_detached_while_its_chat_is_movable() {
    let origin = asking(CHAT, "t1");
    let host = host(&Value::Null, &[(SIDE, origin.clone())])
        .with_snapshot(SIDE, state(SIDE, &origin, false));
    let hub = opened(&host).await;
    assert_eq!(
        meta(&rows(&hub).await, SIDE)["sideChat"],
        json!({ "detachable": false })
    );
    let mut events = hub.events();

    for (seq, movable) in [(1, true), (2, false)] {
        host.push(
            "action",
            json!({ "channel": SIDE, "serverSeq": seq, "action": {
                "type": "chat/movableChanged", "movable": movable,
            } }),
        )
        .await;
        let announced = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Ok((Event::SessionChanged(changed), _)) = events.recv().await
                    && changed.session.id == SIDE
                {
                    return changed.session.uniji.side_chat;
                }
            }
        })
        .await
        .expect("a row change in time");
        assert_eq!(announced.map(|tie| tie.detachable), Some(movable));
    }

    let refused = detached(&hub, SIDE).await.expect_err("refused");
    assert_eq!(refused.reason(), Some("notDetachable"));
    assert_eq!(host.requests("moveChat").len(), 0);
}

#[tokio::test]
async fn a_side_chats_message_is_named_again_once_its_source_is_rewound() {
    let host = host(&Value::Null, &[(SIDE, asking(CHAT, "t0"))]);
    let hub = opened(&host).await;

    host.push(
        "action",
        json!({ "channel": CHAT, "serverSeq": 1, "action": { "type": "chat/truncated", "turnId": "t0" } }),
    )
    .await;

    for _ in 0..200 {
        if said(&open(&hub).await, "user_message") == ["First"] {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let first = message_id(&hub, "user_message", "First").await;
    row_reading(&hub, SIDE, |row| row["origin"]["messageId"] == first).await;
}

#[tokio::test]
async fn a_side_chat_is_archived_and_restored_with_its_session() {
    let archived = |status: u32| json!({ "channel": "ahp-root://", "session": SESSION, "changes": { "status": status } });
    let host = host(&Value::Null, &[(SIDE, asking(CHAT, "t1"))]);
    let hub = opened(&host).await;
    let mut events = hub.events();

    for (status, filed) in [(1 | 1 << 6, true), (1, false)] {
        host.push("root/sessionSummaryChanged", archived(status))
            .await;
        let announced = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Ok((Event::SessionChanged(changed), _)) = events.recv().await
                    && changed.session.id == SIDE
                {
                    return changed.session.archived;
                }
            }
        })
        .await
        .expect("a row change in time");
        assert_eq!(announced, Some(filed));
    }
}

#[tokio::test]
async fn unarchiving_a_side_chat_archived_with_its_session_restores_both() {
    let mut filed = summary(SESSION, "Work", "2026-12-11T10:00:00Z");
    filed["status"] = json!(1 | 1 << 6);
    let host =
        host(&Value::Null, &[(SIDE, asking(CHAT, "t1"))]).with_session_pages(vec![vec![filed]]);
    let hub = opened(&host).await;

    let refused = detached(&hub, SIDE).await.expect_err("refused");
    assert_eq!(refused.reason(), Some("sessionArchived"));
    let resume = serde_json::from_value(json!({ "sessionId": SIDE })).expect("a resume");
    let refused = Backend::resume(hub.as_ref(), resume)
        .await
        .expect_err("refused");
    assert_eq!(refused.reason(), Some("sessionArchived"));
    let unarchive = serde_json::from_value(json!({ "sessionId": SIDE })).expect("an unarchive");
    Backend::unarchive(hub.as_ref(), unarchive)
        .await
        .expect("unarchived");

    let restored = host.dispatched("session/isArchivedChanged").await;
    let restored = restored.expect("an unarchive");
    assert_eq!(restored["channel"], SESSION);
    assert_eq!(restored["action"]["isArchived"], false);
}

#[tokio::test]
async fn deleting_a_side_chat_deletes_the_side_chats_tied_to_it_first() {
    let host = host(
        &Value::Null,
        &[(SIDE, asking(CHAT, "t1")), (UNDER, asking(SIDE, "s0"))],
    );
    let hub = opened(&host).await;

    let delete = serde_json::from_value(json!({ "sessionId": SIDE })).expect("a delete");
    Backend::delete(hub.as_ref(), delete)
        .await
        .expect("deleted");

    let disposed = host.requests("disposeChat");
    let disposed: Vec<_> = disposed.iter().map(|sent| &sent["channel"]).collect();
    assert_eq!(disposed, [UNDER, SIDE]);
    let left = rows(&hub).await;
    assert!(!is_listed(&left, SIDE) && !is_listed(&left, UNDER));
}

#[tokio::test]
async fn a_side_chat_is_archived_and_restored_alone() {
    let host = host(&Value::Null, &[(SIDE, asking(CHAT, "t1"))]);
    let hub = opened(&host).await;
    let is_archived = async |id: &str| {
        let every = serde_json::from_value(json!({ "archived": "include" })).expect("a request");
        let listed = Backend::list_sessions(hub.as_ref(), every).await;
        let listed = listed.expect("listed")["sessions"].clone();
        let rows = listed.as_array().cloned().unwrap_or_default();
        let row = rows.iter().find(|row| row["sessionId"] == id);
        row.expect("a row")["archived"].clone()
    };

    let archive = serde_json::from_value(json!({ "sessionId": SIDE })).expect("an archive");
    Backend::archive(hub.as_ref(), archive)
        .await
        .expect("archived");

    let sent = host.dispatched("chat/isArchivedChanged").await;
    let sent = sent.expect("an archive");
    assert_eq!(sent["channel"], SIDE);
    assert_eq!(sent["action"]["isArchived"], true);
    assert_eq!(is_archived(SIDE).await, true);
    assert_eq!(is_archived(SESSION).await, false);
    let refused = detached(&hub, SIDE).await.expect_err("refused");
    assert_eq!(refused.reason(), Some("sessionArchived"));

    let unarchive = serde_json::from_value(json!({ "sessionId": SIDE })).expect("an unarchive");
    Backend::unarchive(hub.as_ref(), unarchive)
        .await
        .expect("unarchived");

    assert_eq!(is_archived(SIDE).await, false);
    assert!(
        host.requests("dispatchAction")
            .iter()
            .all(|sent| sent["action"]["type"] != "session/isArchivedChanged"),
        "its session was never archived"
    );
}

/// Every row change of `chat` announced since the last look, as `reads` has it.
async fn announced<T>(
    events: &mut tokio::sync::broadcast::Receiver<uniji_server::backend::Emitted>,
    chat: &str,
    reads: impl Fn(&uniji_protocol::session::SessionInfo) -> T,
) -> Vec<T> {
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut read = Vec::new();
    while let Ok((event, _)) = events.try_recv() {
        if let Event::SessionChanged(changed) = event
            && changed.session.id == chat
        {
            read.push(reads(&changed.session));
        }
    }
    read
}

#[tokio::test]
async fn a_side_chat_under_an_archived_one_is_archived_and_restored_with_it() {
    let host = with_one_under_the_other();
    let hub = opened(&host).await;
    let mut events = hub.events();
    let archive = serde_json::from_value(json!({ "sessionId": SIDE })).expect("an archive");
    Backend::archive(hub.as_ref(), archive)
        .await
        .expect("archived");
    let filed = announced(&mut events, UNDER, |row| row.archived).await;
    assert_eq!(filed.last(), Some(&Some(true)));

    let unarchive = serde_json::from_value(json!({ "sessionId": UNDER })).expect("an unarchive");
    Backend::unarchive(hub.as_ref(), unarchive)
        .await
        .expect("restored");

    let filed = announced(&mut events, UNDER, |row| row.archived).await;
    assert_eq!(filed.last(), Some(&Some(false)));
    detached(&hub, UNDER).await.expect("detached");
}

#[tokio::test]
async fn a_chat_whose_source_is_removed_is_announced_under_its_new_parent() {
    let host = with_one_under_the_other();
    let hub = opened(&host).await;
    let mut events = hub.events();

    host.push(
        "action",
        json!({ "channel": SESSION, "serverSeq": 901, "action": {
            "type": "session/chatRemoved", "chat": SIDE,
        } }),
    )
    .await;

    let parents = announced(&mut events, UNDER, |row| row.uniji.parent.clone()).await;
    assert_eq!(parents.last(), Some(&Some(SESSION.to_string())));
}

async fn detaching_moves_the_chat(host: FakeHost) {
    let hub = opened(&host).await;
    let transcript = |opened: &Value| {
        (
            said(opened, "user_message"),
            said(opened, "agent_message"),
            opened["transcript"].as_array().map(Vec::len),
        )
    };
    let before = transcript(&open_id(&hub, SIDE).await);
    let origin = meta(&rows(&hub).await, SIDE)["origin"].clone();
    let mut events = hub.events();

    let id = detached(&hub, SIDE).await.expect("detached");

    assert_eq!(id, MOVED_SESSION);
    let sent = host.requests("moveChat");
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["channel"], SIDE);
    assert_eq!(sent[0]["destination"], json!({ "kind": "newSession" }));
    let (mut listed, mut deleted) = (false, false);
    while let Ok((event, _)) = events.try_recv() {
        match event {
            Event::SessionChanged(changed) if changed.session.id == MOVED_SESSION => {
                listed |= changed.session.uniji.side_chat.is_none();
            }
            Event::SessionDeleted(gone) => deleted |= gone.session_id == SIDE,
            _ => {}
        }
    }
    assert!(listed && deleted, "listed: {listed}, deleted: {deleted}");
    tokio::time::sleep(Duration::from_millis(100)).await;
    let after = rows(&hub).await;
    assert!(!is_listed(&after, SIDE), "{after:#?}");
    let moved = meta(&after, MOVED_SESSION);
    assert_eq!(moved["sideChat"], Value::Null);
    assert_eq!(moved["origin"], origin);
    assert_eq!(moved["parent"], SESSION);
    assert_eq!(transcript(&open_id(&hub, MOVED_SESSION).await), before);
    let under = meta(&after, UNDER);
    assert_eq!(under["parent"], MOVED_SESSION, "it moved with its source");
    assert!(is_listed(&after, SESSION));
}

fn with_one_under_the_other() -> FakeHost {
    host(
        &Value::Null,
        &[(SIDE, quoting(CHAT, "t1")), (UNDER, asking(SIDE, "s0"))],
    )
}

#[tokio::test]
async fn a_detached_side_chat_is_listed_under_the_session_that_owns_it() {
    Box::pin(detaching_moves_the_chat(with_one_under_the_other())).await;
}

#[tokio::test]
async fn a_host_that_announces_the_move_before_answering_it_detaches_the_same_way() {
    let host = with_one_under_the_other().announcing_moves_first();
    Box::pin(detaching_moves_the_chat(host)).await;
}

#[tokio::test]
async fn a_move_the_host_refuses_changes_nothing() {
    let host = with_one_under_the_other().refusing_moves(-32602, "a turn is starting");
    let hub = opened(&host).await;
    let before = (rows(&hub).await, open_id(&hub, SIDE).await);
    let mut events = hub.events();

    let refused = detached(&hub, SIDE).await.expect_err("refused");

    assert_eq!(refused.reason(), Some("notDetachable"));
    assert!(
        refused.message.contains("a turn is starting"),
        "{refused:?}"
    );
    assert_eq!((rows(&hub).await, open_id(&hub, SIDE).await), before);
    assert!(events.try_recv().is_err(), "a refusal announces nothing");
}

#[tokio::test]
async fn only_a_side_chat_is_detached() {
    let fork = json!({ "kind": "fork", "chat": CHAT, "turnId": "t1" });
    let host = host(&Value::Null, &[(SIDE, fork)]);
    let hub = opened(&host).await;

    for id in [SESSION, SIDE] {
        let refused = detached(&hub, id).await.expect_err("refused");
        assert_eq!(refused.reason(), Some("notDetachable"), "{id}");
    }
    let unknown = detached(&hub, "ahp-chat:/s/nowhere")
        .await
        .expect_err("refused");
    assert_eq!(unknown, RpcError::unknown_session("ahp-chat:/s/nowhere"));
    assert_eq!(host.requests("moveChat").len(), 0);
}

#[tokio::test]
async fn side_chats_are_granted_only_where_the_agent_advertises_them() {
    for (advertised, granted) in [
        (json!({ "fork": true, "sideChat": true }), true),
        (json!({ "sideChat": true }), true),
        (json!({ "fork": true, "sideChat": false }), false),
        (json!({ "fork": true }), false),
    ] {
        let host = host(&Value::Null, &[]).with_agents(json!([{
            "provider": "copilot", "displayName": "Copilot", "description": "", "models": [],
            "capabilities": { "multipleChats": advertised },
        }]));
        let hub = opened(&host).await;

        let fork = &meta(&rows(&hub).await, SESSION)["capabilities"]["fork"];

        assert_eq!(fork["sideChat"] == true, granted, "{advertised}: {fork}");
        let made = asked(&hub, None, None).await;
        assert_eq!(made.is_ok(), granted, "{advertised}: {made:?}");
    }
}

#[tokio::test]
async fn a_chat_the_host_leaves_behind_stays_under_the_side_chats_parent() {
    let host = with_one_under_the_other().moving_chats_alone();
    let hub = opened(&host).await;

    detached(&hub, SIDE).await.expect("detached");

    let after = rows(&hub).await;
    assert!(!is_listed(&after, SIDE), "{after:#?}");
    assert_eq!(meta(&after, UNDER)["parent"], SESSION);
    assert_eq!(
        said(&open_id(&hub, UNDER).await, "user_message"),
        ["Why?"],
        "it is still followed"
    );
}

#[tokio::test]
async fn a_removal_heard_late_leaves_a_chat_that_has_moved() {
    let host = with_one_under_the_other();
    let hub = opened(&host).await;
    detached(&hub, SIDE).await.expect("detached");

    for (seq, chat) in [(901, SIDE), (902, UNDER)] {
        host.push(
            "action",
            json!({ "channel": SESSION, "serverSeq": seq, "action": {
                "type": "session/chatRemoved", "chat": chat,
            } }),
        )
        .await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    let after = rows(&hub).await;
    assert_eq!(meta(&after, UNDER)["parent"], MOVED_SESSION);
    assert!(is_listed(&after, MOVED_SESSION));
}

#[tokio::test]
async fn a_detached_side_chat_keeps_the_model_chosen_in_it() {
    for announced_first in [false, true] {
        let models = json!([
            { "id": "sonnet", "provider": "copilot", "name": "Sonnet" },
            { "id": "opus", "provider": "copilot", "name": "Opus" },
        ]);
        let mut host = host(&Value::Null, &[(SIDE, asking(CHAT, "t1"))]).with_agents(json!([{
            "provider": "copilot", "displayName": "Copilot", "description": "", "models": models,
            "capabilities": { "multipleChats": { "sideChat": true } },
        }]));
        if announced_first {
            host = host.announcing_moves_first();
        }
        let hub = opened(&host).await;
        let set = json!({ "sessionId": SIDE, "configId": "model", "type": "id", "value": "opus" });
        let set = serde_json::from_value(set).expect("a set");
        Backend::set_config_option(hub.as_ref(), set)
            .await
            .expect("set");

        let id = detached(&hub, SIDE).await.expect("detached");

        let options = open_id(&hub, &id).await["configOptions"].clone();
        let options = options.as_array().cloned().unwrap_or_default();
        let model = options.iter().find(|option| option["configId"] == "model");
        assert_eq!(model.expect("a model")["currentValue"], "opus");
    }
}

#[tokio::test]
async fn a_side_chat_with_a_prompt_queued_in_it_is_not_detached() {
    let origin = asking(CHAT, "t1");
    let mut side = state(SIDE, &origin, true);
    side["activeTurn"] = running();
    let host = host(&Value::Null, &[(SIDE, origin)]).with_snapshot(SIDE, side);
    let hub = opened(&host).await;
    let prompting = {
        let hub = Arc::clone(&hub);
        let prompt = json!({
            "sessionId": SIDE, "prompt": [{ "type": "text", "text": "And then?" }],
        });
        let prompt = serde_json::from_value(prompt).expect("a prompt");
        tokio::spawn(async move {
            Backend::prompt(hub.as_ref(), prompt, None, Withdrawal::never()).await
        })
    };
    host.dispatched("chat/pendingMessageSet")
        .await
        .expect("a queued prompt");

    let refused = detached(&hub, SIDE).await.expect_err("refused");

    assert_eq!(refused.reason(), Some("notDetachable"));
    assert_eq!(host.requests("moveChat").len(), 0);
    prompting.abort();
}

#[tokio::test]
async fn a_message_after_a_steer_is_still_named_by_its_own_turn() {
    let steered = json!({
        "type": "chat/pendingMessageSet", "kind": "steering", "id": "k1", "message": message("Also this"),
    });
    let after = json!({
        "type": "chat/turnStarted", "turnId": "t3", "startedAt": "2026-12-11T10:01:00Z",
        "message": message("Fourth"),
    });
    let ended = json!({ "type": "chat/turnComplete", "turnId": "t2", "duration": 5 });
    let host = host(&running(), &[]);
    let hub = opened(&host).await;
    for (seq, action) in [(901, steered), (902, ended), (903, after)] {
        host.push(
            "action",
            json!({ "channel": CHAT, "serverSeq": seq, "action": action }),
        )
        .await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    for (text, turn) in [("Also this", "t2"), ("Third", "t2"), ("Fourth", "t3")] {
        let id = message_id(&hub, "user_message", text).await;
        asked(&hub, Some(&id), None).await.expect("made");
        let created = host.requests("createChat");
        let last = created.last().expect("a chat");
        assert_eq!(last["source"]["turnId"], turn, "{text}");
    }
}

#[tokio::test]
async fn a_chat_moved_while_the_connection_was_down_leaves_its_old_session() {
    let mut left = session_state();
    left["chats"] = json!([entry(CHAT, &Value::Null)]);
    let host = host(&Value::Null, &[(SIDE, asking(CHAT, "t1"))]).with_reconnect(json!({
        "type": "snapshot",
        "snapshots": [{ "resource": SESSION, "state": left, "fromSeq": 4 }],
    }));
    let hub = redialing(&host).await.expect("the hub connects");
    rows(&hub).await;
    open(&hub).await;
    assert!(is_listed(&rows(&hub).await, SIDE));

    host.drop_connection();

    for _ in 0..200 {
        let request = ListSessionsRequest::new();
        if let Ok(listed) = Backend::list_sessions(hub.as_ref(), request).await {
            let listed = listed["sessions"].as_array().cloned().unwrap_or_default();
            if !is_listed(&listed, SIDE) {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the side chat stayed under the session it left");
}
