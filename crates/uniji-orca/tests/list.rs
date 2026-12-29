//! The session list, from the status stream the fake host replays.

use std::collections::BTreeMap;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_orca::Hub;
use uniji_orca::testing::{FakeOrca, recording};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{ContentBlock, PromptRequest};
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, NewSessionRequest, SessionState,
};
use uniji_server::backend::{Backend as _, Emitted, LiveEvents, Withdrawal};

use crate::common::{chat, connected, eventually, heard, rows};

async fn listed(hub: &Hub, adapters: &[&str]) -> ListSessionsResponse {
    eventually(
        async || {
            let reply = hub
                .list_sessions(ListSessionsRequest::default())
                .await
                .expect("lists");
            serde_json::from_value::<ListSessionsResponse>(reply).expect("a list")
        },
        |listed| {
            listed
                .sessions
                .iter()
                .map(|row| row.uniji.adapter.as_str())
                .eq(adapters.iter().copied())
        },
    )
    .await
}

/// A chat in another workspace, shaped as the recorded row is.
fn another_workspace() -> Value {
    let mut row = recording()["sessionFrames"][2]["sessions"][0].clone();
    let row_mut = row.as_object_mut().unwrap();
    row_mut.remove("keepRunningOnClose");
    row_mut.remove("launchDirectory");
    row["sessionId"] = "d1a2b3c4-0000-4000-8000-000000000002".into();
    row["workspaceId"] = "wt:00000000-0000-4000-8000-000000000003".into();
    row["agent"] = "codex".into();
    row["status"] = "working".into();
    row["conversationName"] = "Fix the flaky test".into();
    row["updatedAt"] = (row["updatedAt"].as_u64().unwrap() + 1).into();
    json!({"type": "status", "session": row})
}

#[tokio::test]
async fn the_hosts_chats_are_listed_bots_included_across_workspaces() {
    let fake = FakeOrca::start().await;
    fake.then_send(vec![another_workspace()]);
    let hub = connected(&fake).await;

    let listed = listed(&hub, &["codex", "claude"]).await;

    let [chat, bot] = listed.sessions.as_slice() else {
        panic!("two sessions: {:?}", listed.sessions);
    };
    assert_eq!(chat.title, "Fix the flaky test");
    assert_eq!(chat.uniji.adapter, "codex");
    assert_eq!(chat.uniji.state, Some(SessionState::Running));
    assert!(!chat.uniji.unattended);
    assert_eq!(bot.title, "Home");
    assert_eq!(bot.uniji.adapter, "claude");
    assert!(bot.uniji.unattended, "a bot's home chat runs unwatched");
}

#[tokio::test]
async fn a_chat_without_a_launch_directory_takes_its_workspaces_path_and_repository() {
    let fake = FakeOrca::start().await;
    let bot_workspace = recording()["sessionFrames"][2]["sessions"][0]["workspaceId"].clone();
    fake.workspaces(vec![
        json!({
            "worktreeId": "wt:00000000-0000-4000-8000-000000000003",
            "workspaceKind": "git",
            "repo": "uniji",
            "path": "/Users/demo/src/project-wt",
        }),
        json!({
            "worktreeId": bot_workspace,
            "workspaceKind": "folder-workspace",
            "repo": "helper",
            "path": "/Users/demo/elsewhere",
        }),
    ]);
    fake.then_send(vec![another_workspace()]);
    let hub = connected(&fake).await;

    let listed = listed(&hub, &["codex", "claude"]).await;

    let chat = &listed.sessions[0];
    assert_eq!(
        chat.cwd.as_deref(),
        Some(std::path::Path::new("/Users/demo/src/project-wt"))
    );
    let checkout = chat.uniji.checkout.as_deref().expect("a checkout");
    assert_eq!(checkout.repo.as_deref(), Some("uniji"));
    assert_eq!(
        listed.sessions[1].cwd.as_deref(),
        Some(std::path::Path::new("/Users/demo/.orca/bots/helper")),
        "a launch directory wins"
    );
}

#[tokio::test]
async fn a_removed_chat_leaves_the_list() {
    let fake = FakeOrca::start().await;
    let gone = recording()["sessionFrames"][2]["sessions"][0]["sessionId"].clone();
    fake.then_send(vec![
        another_workspace(),
        json!({"type": "removed", "sessionIds": [gone]}),
    ]);
    let hub = connected(&fake).await;

    let listed = listed(&hub, &["codex"]).await;

    assert_eq!(listed.sessions[0].uniji.adapter, "codex");
}

#[tokio::test]
async fn a_reconnect_drops_the_chats_removed_while_it_was_down() {
    let fake = FakeOrca::start().await;
    let hub = connected(&fake).await;
    listed(&hub, &["claude"]).await;

    fake.list_rows(json!([another_workspace()["session"]]));
    fake.drop_connections();

    listed(&hub, &["codex"]).await;
}

#[tokio::test]
async fn a_chat_started_on_the_host_is_pushed_to_the_list_above_its_seq() {
    let fake = FakeOrca::start().await;
    let hub = connected(&fake).await;
    let mut events = hub.greet().await;
    let listed = listed(&hub, &["claude"]).await;

    let started = another_workspace();
    fake.send_status(&started);

    let numbered = pushed(&mut events).await;
    let (Event::SessionChanged(changed), Some(seq)) = numbered else {
        panic!("a numbered session change: {numbered:?}");
    };
    assert_eq!(changed.session.id, started["session"]["sessionId"]);
    assert_eq!(changed.session.title, "Fix the flaky test");
    assert!(
        seq > listed.seq(),
        "{seq} is not above the list's {}",
        listed.seq()
    );
    assert_eq!(listed_seq(&hub).await, seq);
}

#[tokio::test]
async fn a_rows_running_background_tasks_are_counted_and_null_clears_them() {
    let fake = FakeOrca::start().await;
    let hub = connected(&fake).await;
    let mut events = hub.greet().await;
    let mut status = another_workspace();
    status["session"]["backgroundTasks"] = json!([
        {"id": "a", "kind": "agent", "state": "working"},
        {"id": "b", "kind": "command", "state": "done"},
    ]);
    let mut background = async |status: &serde_json::Value| {
        fake.send_status(status);
        let (Event::SessionChanged(changed), _) = pushed(&mut events).await else {
            panic!("a session change");
        };
        changed.session.uniji.background
    };

    assert_eq!(background(&status).await, Some(1));
    status["session"]["backgroundTasks"] = Value::Null;
    assert_eq!(background(&status).await, None);
}

#[tokio::test]
async fn a_chat_removed_on_the_host_is_pushed_as_deleted() {
    let fake = FakeOrca::start().await;
    let gone = recording()["sessionFrames"][2]["sessions"][0]["sessionId"].clone();
    let hub = connected(&fake).await;
    let mut events = hub.greet().await;

    fake.send_status(&json!({"type": "removed", "sessionIds": [gone]}));

    let numbered = pushed(&mut events).await;
    let (Event::SessionDeleted(deleted), Some(_)) = numbered else {
        panic!("a numbered deletion: {numbered:?}");
    };
    assert_eq!(deleted.session_id, gone);
}

#[tokio::test]
async fn a_host_no_chat_ever_started_on_connects_empty_and_lists_the_first_one_created() {
    let fake = FakeOrca::start().await;
    fake.without_a_chat();
    fake.echo_sends();
    let hub = connected(&fake).await;
    listed(&hub, &[]).await;
    let mut events = hub.greet().await;

    let created = hub
        .new_session(
            NewSessionRequest {
                cwd: Some("/repo".into()),
                ..NewSessionRequest::default()
            }
            .with_adapter(Some("codex".to_string())),
        )
        .await
        .expect("creates");
    let id = created["sessionId"].as_str().expect("an id").to_string();

    let (Event::SessionChanged(changed), Some(_)) = pushed(&mut events).await else {
        panic!("a numbered session change");
    };
    assert_eq!(changed.session.id, id);
    assert_eq!(listed(&hub, &["codex"]).await.sessions[0].id, id);

    hub.prompt(
        PromptRequest::new(id.clone(), vec![ContentBlock::from("Hello")]),
        None,
        Withdrawal::never(),
    )
    .await
    .expect("sends");
    heard(&mut events, |event| {
        event
            .params()
            .is_ok_and(|params| params.to_string().contains("Hello"))
    })
    .await;
}

#[tokio::test]
async fn the_first_chat_started_on_the_host_itself_is_listed() {
    let fake = FakeOrca::start().await;
    fake.without_a_chat();
    let hub = connected(&fake).await;

    fake.list_rows(json!([another_workspace()["session"]]));

    listed(&hub, &["codex"]).await;
}

async fn pushed(events: &mut LiveEvents) -> Emitted {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let numbered = events.recv().await.expect("an event");
            if matches!(
                numbered.emitted.0,
                Event::SessionChanged(_) | Event::SessionDeleted(_)
            ) {
                return numbered.emitted;
            }
        }
    })
    .await
    .expect("pushed in time")
}

async fn listed_seq(hub: &Hub) -> u64 {
    let reply = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(reply)
        .expect("a list")
        .seq()
}

/// A chat whose last reply is `said`, collapsed to one line as Orca sends it.
fn said(id: &str, said: Option<&str>) -> Value {
    let mut row = chat(id);
    row["status"] = "idle".into();
    if let Some(said) = said {
        row["lastAssistantMessage"] = said.into();
    }
    row
}

#[tokio::test]
async fn a_row_previews_its_last_reply_and_an_update_pushes_it() {
    let fake = FakeOrca::start().await;
    fake.list_rows(json!([
        said("home", Some("## Three are open")),
        said("fenced", Some("```sh just check ```")),
        said("cut", Some("~~~ just check")),
        said("quiet", None),
    ]));
    fake.bots(json!({"botsEnabled": true,
        "bots": [{"id": "b1", "name": "Scout", "avatar": null, "chatSessionId": "home"}]}));
    let hub = connected(&fake).await;

    let previews: BTreeMap<String, Option<String>> = rows(&hub)
        .await
        .into_iter()
        .map(|row| (row.id, row.uniji.headline))
        .collect();
    assert_eq!(
        previews,
        BTreeMap::from([
            ("home".into(), Some("Three are open".into())),
            ("fenced".into(), Some("sh just check".into())),
            ("cut".into(), Some("just check".into())),
            ("quiet".into(), None),
        ])
    );

    let mut events = hub.greet().await;
    fake.send_status(&json!({"type": "status", "session": said("home", Some("One is left"))}));
    heard(&mut events, |event| {
        matches!(event, Event::SessionChanged(changed)
            if changed.session.id == "home"
                && changed.session.uniji.headline.as_deref() == Some("One is left"))
    })
    .await;
}
