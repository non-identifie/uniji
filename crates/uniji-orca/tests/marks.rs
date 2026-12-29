//! Unread chats, from Orca's marks.

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_orca::Hub;
use uniji_orca::testing::FakeOrca;
use uniji_protocol::event::Event;
use uniji_protocol::session::MarkReadRequest;
use uniji_server::backend::{Backend as _, LiveEvents};
use uniji_server::bot;

use crate::common::{chat, connected, eventually, heard, rows, until};

/// A chat and the pane key Orca 1.4.318 published for it.
const CHAT: &str = "a2203e8a-24f9-414c-9074-3b8cf61a6c02";
const PANE: &str = "structured-agent-session-a2203e8a-24f9-414c-9074-3b8cf61a6c02:\
                    6f88af78-9d0e-49e0-ad5a-1711f060daab";
const ENDED: u64 = 1_797_505_000_500;

fn ended(status: &str) -> Value {
    let mut row = chat(CHAT);
    row["status"] = status.into();
    row["statusStartedAt"] = ENDED.into();
    row
}

async fn host(row: Value, marks: Option<Value>) -> (FakeOrca, Arc<Hub>) {
    let fake = FakeOrca::start().await;
    fake.list_rows(json!([row]));
    if let Some(marks) = marks {
        fake.marks(marks);
    }
    let hub = connected(&fake).await;
    (fake, hub)
}

async fn unread(hub: &Hub) -> Option<u64> {
    rows(hub).await[0].uniji.unread_since
}

fn mark_read() -> MarkReadRequest {
    MarkReadRequest {
        session_id: CHAT.to_string(),
    }
}

#[tokio::test]
async fn an_ended_turn_orca_has_not_acknowledged_is_unread_since_its_end() {
    for (status, marks, since) in [
        ("idle", json!({}), Some(ENDED)),
        ("idle", json!({PANE: ENDED - 1}), Some(ENDED)),
        ("idle", json!({PANE: ENDED}), None),
        ("working", json!({}), None),
    ] {
        let (_fake, hub) = host(ended(status), Some(marks.clone())).await;
        assert_eq!(unread(&hub).await, since, "{status} {marks}");
    }
}

async fn bot_host(row: Value) -> (FakeOrca, Arc<Hub>) {
    let fake = FakeOrca::start().await;
    let hub = bot_connected(&fake, row).await;
    (fake, hub)
}

async fn bot_connected(fake: &FakeOrca, row: Value) -> Arc<Hub> {
    fake.list_rows(json!([row]));
    fake.marks(json!({}));
    fake.bots(json!({"botsEnabled": true,
        "bots": [{"id": "b1", "name": "Scout", "avatar": "🤖", "chatSessionId": CHAT}]}));
    let hub = connected(fake).await;
    assert!(bot::of(&rows(&hub).await[0]).is_some());
    hub
}

async fn pushed_unread(events: &mut LiveEvents, since: Option<u64>) {
    heard(events, |event| {
        matches!(event, Event::SessionChanged(changed)
            if changed.session.uniji.unread_since == since)
    })
    .await;
}

#[tokio::test]
async fn a_bots_home_chat_is_unread_until_it_is_read_here() {
    let (fake, hub) = bot_host(ended("idle")).await;
    let mut events = hub.greet().await;
    assert_eq!(unread(&hub).await, Some(ENDED));

    hub.mark_read(mark_read()).await.expect("marks");

    pushed_unread(&mut events, None).await;
    assert_eq!(
        fake.requests("agentActivity.mark")[0]["patch"]["acknowledgedAgentsByPaneKey"],
        json!({PANE: ENDED})
    );

    let mut delivery = ended("idle");
    delivery["statusStartedAt"] = (ENDED + 1).into();
    fake.send_status(&json!({"type": "status", "session": delivery}));
    pushed_unread(&mut events, Some(ENDED + 1)).await;
}

#[tokio::test]
async fn a_bot_whose_home_chat_never_ran_is_read() {
    let mut never = chat(CHAT);
    never["status"] = "idle".into();
    let (_fake, hub) = bot_host(never).await;

    assert_eq!(unread(&hub).await, None);
}

/// The journal of a run that ended at `end` on `reply`.
fn run(end: u64, reply: &str) -> Vec<Value> {
    let turn = format!("turn-{end}");
    let scope = json!({"kind": "turn", "turnItemId": turn});
    vec![
        json!({"itemId": turn, "body": {"kind": "turn", "turnId": turn, "state": "completed",
            "outcome": "success", "completedAt": end}}),
        json!({"itemId": format!("reply-{end}"), "turnScope": scope, "body": {"kind": "message",
            "role": "assistant", "blocks": [{"type": "text", "text": reply}]}}),
    ]
}

/// A row as a live chat's reads after `end`, which previews the newest reply that said something,
/// or as one rebuilt from Orca's saved record, which has no reply once the marker is stripped.
fn ended_at(end: u64, preview: Option<&str>) -> Value {
    let mut row = ended("idle");
    row["statusStartedAt"] = end.into();
    if let Some(preview) = preview {
        row["lastAssistantMessage"] = preview.into();
    }
    row
}

async fn bot_host_after(end: u64, reply: &str, row: Value) -> (FakeOrca, Arc<Hub>) {
    let fake = FakeOrca::start().await;
    fake.journal(CHAT, run(end, reply));
    let hub = bot_connected(&fake, row).await;
    (fake, hub)
}

/// Ends another run, in the order Orca does: its journal, then its row.
fn end_run(fake: &FakeOrca, end: u64, reply: &str, preview: Option<&str>) {
    fake.write_unseen(CHAT, run(end, reply));
    fake.send_status(&json!({"type": "status", "session": ended_at(end, preview)}));
}

#[tokio::test]
async fn a_quiet_run_is_read_whatever_its_row_previews() {
    for (reply, preview, since) in [
        ("NO_REPLY", None, None),
        ("**NO_REPLY**", Some("Two are open"), None),
        ("Two are open", Some("Two are open"), Some(ENDED)),
        ("Two are open", None, Some(ENDED)),
    ] {
        let (_fake, hub) = bot_host_after(ENDED, reply, ended_at(ENDED, preview)).await;
        assert_eq!(unread(&hub).await, since, "{reply} {preview:?}");
    }
}

#[tokio::test]
async fn a_run_not_known_to_be_quiet_is_unread() {
    let (_fake, hub) = bot_host_after(ENDED - 1, "NO_REPLY", ended_at(ENDED, None)).await;

    assert_eq!(unread(&hub).await, Some(ENDED));
}

#[tokio::test]
async fn an_ordinary_chat_that_says_the_marker_is_unread() {
    let fake = FakeOrca::start().await;
    fake.list_rows(json!([ended_at(ENDED, None)]));
    fake.marks(json!({}));
    fake.journal(CHAT, run(ENDED, "NO_REPLY"));
    let hub = connected(&fake).await;

    assert_eq!(unread(&hub).await, Some(ENDED));
    assert_eq!(fake.requests("agentSession.history"), Vec::<Value>::new());
}

#[tokio::test]
async fn an_unread_reply_outlives_a_quiet_run_until_it_is_read() {
    let said = Some("Two are open");
    let (fake, hub) = bot_host_after(ENDED, "Two are open", ended_at(ENDED, said)).await;
    let mut events = hub.greet().await;

    let mut working = ended_at(ENDED + 1, said);
    working["status"] = "working".into();
    fake.send_status(&json!({"type": "status", "session": working}));
    pushed_unread(&mut events, Some(ENDED)).await;
    end_run(&fake, ENDED + 2, "NO_REPLY", said);
    until(|| fake.requests("agentSession.history").len() == 2).await;
    end_run(&fake, ENDED + 3, "NO_REPLY", said);
    until(|| fake.requests("agentSession.history").len() == 3).await;
    assert_eq!(unread(&hub).await, Some(ENDED));

    hub.mark_read(mark_read()).await.expect("marks");

    pushed_unread(&mut events, None).await;
    end_run(&fake, ENDED + 4, "NO_REPLY", said);
    until(|| fake.requests("agentSession.history").len() >= 4).await;
    assert_eq!(unread(&hub).await, None);

    end_run(&fake, ENDED + 5, "Three now", Some("Three now"));
    pushed_unread(&mut events, Some(ENDED + 5)).await;
}

#[tokio::test]
async fn a_reply_is_unread_though_quiet_runs_end_before_it_is_looked_up() {
    let (fake, hub) = bot_host_after(ENDED, "NO_REPLY", ended_at(ENDED, None)).await;
    let mut events = hub.greet().await;
    fake.hold("agentSession.history");
    end_run(&fake, ENDED + 1, "NO_REPLY", None);
    end_run(&fake, ENDED + 2, "Two are open", Some("Two are open"));
    end_run(&fake, ENDED + 3, "NO_REPLY", Some("Two are open"));
    until(|| fake.requests("agentSession.history").len() == 4).await;

    fake.release("agentSession.history");

    pushed_unread(&mut events, Some(ENDED + 2)).await;
}

#[tokio::test]
async fn a_new_connection_knows_only_the_last_run() {
    let fake = FakeOrca::start().await;
    fake.journal(CHAT, run(ENDED, "Two are open"));
    fake.write_unseen(CHAT, run(ENDED + 1, "NO_REPLY"));
    let hub = bot_connected(&fake, ended_at(ENDED + 1, Some("Two are open"))).await;

    assert_eq!(unread(&hub).await, None);
}

#[tokio::test]
async fn a_long_run_is_read_back_to_its_start() {
    let fake = FakeOrca::start().await;
    let mut items = run(ENDED, "NO_REPLY");
    let reply = items.pop().expect("a reply");
    items.extend((0..250).map(|n| {
        json!({"itemId": format!("call-{n}"), "turnScope": reply["turnScope"],
            "body": {"kind": "tool-call", "name": "Bash", "state": "completed"}})
    }));
    items.push(reply);
    fake.journal(CHAT, items);
    let hub = bot_connected(&fake, ended_at(ENDED, None)).await;

    assert_eq!(unread(&hub).await, None);
    assert_eq!(fake.requests("agentSession.history").len(), 2);
}

#[tokio::test]
async fn reading_a_bots_home_chat_clears_its_workspaces_mark() {
    let (fake, hub) = bot_host(ended("idle")).await;
    let workspace = ended("idle")["workspaceId"].clone();

    hub.mark_read(mark_read()).await.expect("marks");

    assert_eq!(
        fake.requests("worktree.set"),
        [
            json!({"worktree": format!("id:{}", workspace.as_str().expect("a workspace")),
            "isUnread": false})
        ]
    );
}

#[tokio::test]
async fn a_run_ending_while_the_chat_is_read_keeps_its_workspaces_mark() {
    let (fake, hub) = bot_host_after(ENDED, "Two are open", ended_at(ENDED, None)).await;
    let mut events = hub.greet().await;
    fake.hold("agentActivity.mark");
    let reading = Arc::clone(&hub);
    let read = tokio::spawn(async move { reading.mark_read(mark_read()).await });
    until(|| fake.requests("agentActivity.mark").len() == 1).await;

    end_run(&fake, ENDED + 1, "Three now", Some("Three now"));
    pushed_unread(&mut events, Some(ENDED + 1)).await;
    fake.release("agentActivity.mark");
    read.await.expect("joins").expect("marks");

    assert_eq!(fake.requests("worktree.set"), Vec::<Value>::new());
    assert_eq!(unread(&hub).await, Some(ENDED + 1));
}

#[tokio::test]
async fn reading_any_other_chat_leaves_its_workspace_alone() {
    let (fake, hub) = host(ended("idle"), Some(json!({}))).await;

    hub.mark_read(mark_read()).await.expect("marks");

    assert_eq!(fake.requests("agentActivity.mark").len(), 1);
    assert_eq!(fake.requests("worktree.set"), Vec::<Value>::new());
}

#[tokio::test]
async fn marking_read_acknowledges_the_turn_in_orca() {
    let (fake, hub) = host(ended("idle"), Some(json!({}))).await;
    let mut events = hub.greet().await;

    hub.mark_read(mark_read()).await.expect("marks");

    heard(&mut events, |event| {
        matches!(event, Event::SessionChanged(changed) if changed.session.uniji.unread_since.is_none())
    })
    .await;
    assert_eq!(
        fake.requests("agentActivity.mark"),
        [json!({"patch": {
            "acknowledgedAgentsByPaneKey": {PANE: ENDED},
            "manuallyUnreadTurnsByPaneKey": {PANE: null},
        }})]
    );

    hub.mark_read(mark_read()).await.expect("nothing unread");
    assert_eq!(fake.requests("agentActivity.mark").len(), 1);
}

#[tokio::test]
async fn marking_a_followed_chat_read_retires_orcas_notifications() {
    let fake = FakeOrca::start().await;
    fake.list_rows(json!([ended("idle")]));
    fake.marks(json!({}));
    fake.journal(CHAT, Vec::new());
    let hub = connected(&fake).await;
    hub.current_state(CHAT).await.expect("follows it");

    let retired = eventually(
        async || {
            fake.marks(json!({}));
            fake.send_client_event(&json!({"type": "activityMarksChanged"}));
            hub.mark_read(mark_read()).await.expect("marks");
            fake.requests("agentSession.acknowledgeAttention")
        },
        |retired| !retired.is_empty(),
    )
    .await;
    assert_eq!(retired[0]["sessionId"], CHAT);
    assert_eq!(retired[0]["observedCursor"]["epoch"], "epoch-1");
}

#[tokio::test]
async fn a_chat_read_in_orca_is_read_here() {
    let (fake, hub) = host(ended("idle"), Some(json!({}))).await;
    until(|| fake.watchers() > 0).await;
    let mut events = hub.greet().await;

    fake.marks(json!({PANE: ENDED}));
    fake.send_client_event(&json!({"type": "activityMarksChanged"}));

    heard(&mut events, |event| {
        matches!(event, Event::SessionChanged(changed) if changed.session.uniji.unread_since.is_none())
    })
    .await;
}

#[tokio::test]
async fn a_host_without_marks_leaves_every_chat_read() {
    let (fake, hub) = host(ended("idle"), None).await;

    assert_eq!(unread(&hub).await, None);
    hub.mark_read(mark_read()).await.expect("nothing unread");
    assert_eq!(fake.requests("agentActivity.mark"), Vec::<Value>::new());
}
