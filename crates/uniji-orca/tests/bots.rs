//! A bot's home chat drawn as a bot, from `bots.list` and the client events that change it.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_orca::Hub;
use uniji_orca::testing::FakeOrca;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::file::FetchFileRequest;
use uniji_protocol::method;
use uniji_protocol::session::{OpenSessionRequest, SessionInfo};
use uniji_server::backend::{Backend as _, LiveEvents, not_served};
use uniji_server::bot;
use uniji_server::snapshot::SnapshotHold;

use crate::common::{bodies, connected, heard, rows, until};

const PNG: &[u8] = b"\x89PNG\r\n\x1a\nface";

fn chat(id: &str, title: &str, home: bool) -> Value {
    json!({"sessionId": id, "workspaceId": "wt:1", "agent": "claude", "status": null,
        "latestPrompt": "", "conversationName": title, "keepRunningOnClose": home,
        "updatedAt": 1_797_505_000_000_u64})
}

fn scout(name: &str, avatar: &str, chat: &str) -> Value {
    json!({"id": "b1", "name": name, "avatar": avatar, "chatSessionId": chat})
}

fn roster(bots: &[Value]) -> Value {
    json!({"bots": bots, "botsEnabled": true})
}

/// A host with a home chat and a side chat, listing `bots`.
async fn host(bots: Value) -> FakeOrca {
    let fake = FakeOrca::start().await;
    fake.list_rows(json!([
        chat("home", "Home", true),
        chat("side", "Side", false),
        chat("fresh", "Fresh", true),
    ]));
    fake.bots(bots);
    fake
}

/// A connected hub, once it follows the host's client events.
async fn watching(fake: &FakeOrca) -> Arc<Hub> {
    let hub = connected(fake).await;
    until(|| fake.watchers() > 0).await;
    hub
}

async fn row(hub: &Hub, id: &str) -> SessionInfo {
    rows(hub)
        .await
        .into_iter()
        .find(|row| row.id == id)
        .unwrap_or_else(|| panic!("no row {id}"))
}

fn avatar_of(row: &SessionInfo) -> String {
    bot::of(row).and_then(|bot| bot.avatar).expect("an avatar")
}

async fn changed(events: &mut LiveEvents, id: &str, pick: impl Fn(&SessionInfo) -> bool) {
    heard(events, |event| {
        matches!(event, Event::SessionChanged(changed)
            if changed.session.id == id && pick(&changed.session))
    })
    .await;
}

async fn fetch(hub: &Hub, uri: &str) -> Result<Value, RpcError> {
    hub.fetch(FetchFileRequest {
        uri: uri.to_string(),
        preview: None,
        session_id: None,
        agent: None,
    })
    .await
}

#[tokio::test]
async fn a_bots_home_chat_lists_marked_and_named() {
    let unopened = json!({"id": "b2", "name": "Nova", "avatar": null, "chatSessionId": null});
    let fake = host(roster(&[scout("Scout", "mascot:B1", "home"), unopened])).await;
    let hub = connected(&fake).await;

    let home = row(&hub, "home").await;
    assert_eq!(home.title, "Scout");
    assert!(!home.uniji.unattended);
    assert_eq!(bot::of(&home), Some(bot::Bot::default()));
    let side = row(&hub, "side").await;
    assert_eq!(side.title, "Side");
    assert_eq!(bot::of(&side), None);
    assert_eq!(rows(&hub).await.len(), 3);
    assert_eq!(fake.requests("bots.chats.open"), [] as [Value; 0]);
}

#[tokio::test]
async fn an_uploaded_avatar_is_fetched_and_its_uri_follows_its_version() {
    let fake = host(roster(&[scout("Scout", "upload:v1", "home")])).await;
    fake.avatar("b1", PNG);
    let hub = watching(&fake).await;
    let mut events = hub.greet().await;

    let first = avatar_of(&row(&hub, "home").await);
    assert_eq!(first, "uniji://media/bot-avatar/b1?v=v1");
    let fetched = fetch(&hub, &first).await.expect("fetches");
    assert_eq!(fetched["mimeType"], "image/png");
    assert_eq!(fetched["blob"], "iVBORw0KGgpmYWNl");

    fake.bots(roster(&[scout("Scout", "upload:v2", "home")]));
    fake.send_client_event(&json!({"type": "botsChanged", "botIds": ["b1"], "kinds": ["bot"]}));

    changed(&mut events, "home", |row| avatar_of(row).ends_with("?v=v2")).await;
}

#[tokio::test]
async fn an_avatar_is_served_only_for_a_listed_bots_upload() {
    let fake = host(roster(&[scout("Scout", "mascot:B1", "home")])).await;
    fake.avatar("b1", PNG);
    fake.avatar("other", PNG);
    let hub = connected(&fake).await;

    for bot_id in ["b1", "other"] {
        let refused = fetch(&hub, &bot::avatar_uri(bot_id, Some("v1")))
            .await
            .expect_err("refused");
        assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND, "{bot_id}");
    }
    assert_eq!(fake.requests("bots.avatar.read"), [] as [Value; 0]);
}

#[tokio::test]
async fn bots_changed_pushes_a_rename_and_a_new_home_chat() {
    let fake = host(roster(&[scout("Scout", "mascot:B1", "home")])).await;
    let hub = watching(&fake).await;
    let mut events = hub.greet().await;

    fake.bots(roster(&[scout("Scoutine", "mascot:B1", "home")]));
    fake.send_client_event(&json!({"type": "botsChanged", "kinds": ["bot"]}));
    changed(&mut events, "home", |row| row.title == "Scoutine").await;

    fake.bots(roster(&[scout("Scoutine", "mascot:B1", "fresh")]));
    fake.send_client_event(&json!({"type": "botsChanged"}));
    changed(&mut events, "fresh", |row| {
        row.title == "Scoutine" && bot::of(row).is_some() && !row.uniji.unattended
    })
    .await;

    let old = row(&hub, "home").await;
    assert_eq!(old.title, "Home");
    assert_eq!(bot::of(&old), None);
    assert!(old.uniji.unattended);
}

#[tokio::test]
async fn a_dropped_socket_reads_the_bots_again_and_follows_them() {
    let fake = host(roster(&[scout("Scout", "mascot:B1", "home")])).await;
    let hub = watching(&fake).await;
    let mut events = hub.greet().await;

    fake.bots(roster(&[scout("Scoutine", "mascot:B1", "home")]));
    fake.drop_connections();
    changed(&mut events, "home", |row| row.title == "Scoutine").await;

    until(|| fake.watchers() > 0).await;
    fake.bots(roster(&[scout("Marcus", "mascot:B1", "home")]));
    fake.send_client_event(&json!({"type": "botsChanged", "kinds": ["bot"]}));
    changed(&mut events, "home", |row| row.title == "Marcus").await;
}

#[tokio::test]
async fn a_failed_reread_keeps_the_bots() {
    let fake = host(roster(&[scout("Scout", "mascot:B1", "home")])).await;
    let hub = watching(&fake).await;
    until(|| fake.requests("bots.list").len() == 2).await;

    fake.refuse_bots();
    fake.send_client_event(&json!({"type": "botsChanged", "kinds": ["bot"]}));
    until(|| fake.requests("bots.list").len() == 3).await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert_eq!(row(&hub, "home").await.title, "Scout");
}

#[tokio::test]
async fn a_host_with_bots_off_or_unreadable_still_lists_its_sessions() {
    let off = host(json!({"botsEnabled": false,
        "bots": [scout("Scout", "mascot:B1", "home")]}))
    .await;
    let unreadable = host(roster(&[])).await;
    unreadable.refuse_bots();

    for fake in [off, unreadable] {
        let hub = connected(&fake).await;
        let listed = rows(&hub).await;
        assert_eq!(listed.len(), 3);
        assert!(listed.iter().all(|row| bot::of(row).is_none()));
    }
}

#[tokio::test]
async fn the_last_bots_deletion_unmarks_its_chat() {
    let fake = host(roster(&[scout("Scout", "mascot:B1", "home")])).await;
    let hub = watching(&fake).await;
    let mut events = hub.greet().await;

    fake.bots(roster(&[]));
    fake.send_client_event(&json!({"type": "reposChanged"}));

    changed(&mut events, "home", |row| bot::of(row).is_none()).await;
}

#[tokio::test]
async fn turning_bots_off_and_on_is_followed() {
    let marked = roster(&[scout("Scout", "mascot:B1", "home")]);
    let fake = host(marked.clone()).await;
    let hub = watching(&fake).await;
    let mut events = hub.greet().await;
    let toggled = json!({"type": "settingsChanged", "keys": ["botsEnabled"]});

    fake.bots(json!({"botsEnabled": false, "bots": []}));
    fake.send_client_event(&toggled);
    changed(&mut events, "home", |row| bot::of(row).is_none()).await;

    fake.bots(marked);
    fake.send_client_event(&toggled);
    changed(&mut events, "home", |row| bot::of(row).is_some()).await;
}

#[tokio::test]
async fn a_dropped_hub_lets_its_socket_go() {
    let fake = host(roster(&[scout("Scout", "mascot:B1", "home")])).await;
    let hub = watching(&fake).await;
    drop(hub);

    until(|| {
        // The session list notices on its next frame.
        fake.send_status(&json!({"type": "status"}));
        fake.connections() == 0
    })
    .await;
}

fn request<T: serde::de::DeserializeOwned>(id: &str) -> T {
    serde_json::from_value(json!({"sessionId": id, "title": "Renamed"})).expect("a request")
}

async fn writes(hub: &Hub, id: &str) -> [(&'static str, Result<Value, RpcError>); 4] {
    [
        (method::ARCHIVE, hub.archive(request(id)).await),
        (method::UNARCHIVE, hub.unarchive(request(id)).await),
        (method::SET_TITLE, hub.rename(request(id)).await),
        (method::DELETE, hub.delete(request(id)).await),
    ]
}

#[tokio::test]
async fn a_bots_chat_refuses_archive_unarchive_delete_and_rename() {
    let fake = host(roster(&[scout("Scout", "mascot:B1", "home")])).await;
    fake.journal("side", Vec::new());
    let hub = connected(&fake).await;

    for (method, reply) in writes(&hub, "home").await {
        let refused = reply.expect_err(method);
        assert_eq!(refused.reason(), Some("sessionIsBot"), "{method}");
    }
    let [archived, unarchived, renamed, deleted] = writes(&hub, "side").await;
    assert_eq!(archived.1, not_served(method::ARCHIVE).await);
    assert_eq!(unarchived.1, Ok(json!({})));
    assert_eq!(deleted.1, Ok(json!({})));
    assert_eq!(renamed.1, Ok(json!({"title": "Renamed"})));
}

#[tokio::test]
async fn an_automations_message_names_it_and_drops_the_agents_header() {
    let prompt = "Summarize the inbox 📬";
    let sent = format!("{prompt}\n\n[Orca event: Gmail]\nNew mail from Ana");
    let said = |id: &str, text: &str| {
        json!({"itemId": id, "body": {"kind": "message", "role": "user",
            "blocks": [{"type": "text", "text": text}]}})
    };
    let ran = |id: &str, event: Value| {
        let mut ran = said(id, &sent);
        ran["body"]["origin"] = "automation-run".into();
        ran["body"]["automationRun"] = json!({"runId": "r1", "trigger": "event",
            "automation": {"id": "a1", "name": "Morning digest"},
            "instructionsLength": prompt.encode_utf16().count(), "event": event});
        ran
    };
    let quoting = ran(
        "u1",
        json!({"source": "gmail", "event": "message", "occurredAt": 1,
            "actor": "Ana", "text": "New mail from Ana"}),
    );
    let wordless = ran(
        "u2",
        json!({"source": "github", "event": "pr_opened", "occurredAt": 1,
            "place": "uniji#12", "url": "https://example.com/pull/12"}),
    );
    let fake = host(roster(&[scout("Scout", "mascot:B1", "home")])).await;
    fake.journal("home", vec![quoting, wordless, said("u3", "Thanks")]);
    let hub = connected(&fake).await;

    let opened = hub
        .open_session(
            OpenSessionRequest {
                session_id: "home".into(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opens");

    let opened = serde_json::from_value(opened).expect("an open session");
    let [quoting, wordless, typed] = bodies(&opened).try_into().expect("three messages");
    assert_eq!(
        quoting["_meta"]["sh.uniji/message"]["delivery"]["name"],
        "Morning digest"
    );
    assert_eq!(texts(&quoting), [prompt, "From: Ana\nNew mail from Ana"]);
    assert_eq!(
        texts(&wordless),
        [prompt, "Where: uniji#12\nLink: https://example.com/pull/12"]
    );
    assert_eq!(typed["_meta"]["sh.uniji/message"]["delivery"], Value::Null);
}

fn texts(message: &Value) -> Vec<&str> {
    message["content"]
        .as_array()
        .expect("content")
        .iter()
        .filter_map(|block| block["text"].as_str())
        .collect()
}
