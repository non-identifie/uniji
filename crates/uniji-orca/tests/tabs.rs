//! Which chats are listed, from the tabs Orca has open.

use serde_json::{Value, json};
use uniji_orca::testing::FakeOrca;
use uniji_protocol::event::Event;
use uniji_server::backend::Backend as _;

use crate::common::{chat, connected, eventually, heard, listed_ids, tabs_of, until};

fn running(id: &str) -> Value {
    let mut row = chat(id);
    row["hostExecutionOwned"] = true.into();
    row
}

/// A host listing `rows`, its one workspace holding a tab per chat of `open`.
async fn host(rows: Value, open: &[&str]) -> FakeOrca {
    let fake = FakeOrca::start().await;
    fake.list_rows(rows);
    fake.tabs(json!([tabs_of(open)]));
    fake
}

#[tokio::test]
async fn a_chat_with_no_tab_is_not_listed_unless_its_agent_runs() {
    let fake = host(
        json!([chat("open"), chat("closed"), running("busy")]),
        &["open"],
    )
    .await;
    let hub = connected(&fake).await;

    assert_eq!(listed_ids(&hub).await, ["busy", "open"]);
    let unknown = hub
        .known_session("closed")
        .await
        .expect_err("left the list");
    assert_eq!(
        unknown,
        uniji_protocol::envelope::RpcError::unknown_session("closed")
    );
}

#[tokio::test]
async fn a_tab_closed_in_orca_drops_the_chat_and_what_follows_it() {
    let fake = host(json!([chat("one"), chat("two")]), &["one", "two"]).await;
    fake.journal("one", Vec::new());
    let hub = connected(&fake).await;
    hub.current_state("one").await.expect("follows it");
    let mut events = hub.greet().await;

    fake.send_tabs(&tabs_of(&["two"]));

    let deleted = heard(&mut events, |event| {
        matches!(event, Event::SessionDeleted(_))
    })
    .await;
    assert!(matches!(deleted, Event::SessionDeleted(gone) if gone.session_id == "one"));
    assert_eq!(listed_ids(&hub).await, ["two"]);

    // The follower is dropped beside the push, so the chat is reopened until it is followed anew.
    for _ in 0..50 {
        fake.send_tabs(&tabs_of(&["one", "two"]));
        heard(&mut events, |event| {
            matches!(event, Event::SessionChanged(_))
        })
        .await;
        hub.current_state("one").await.expect("follows it");
        if fake.requests("agentSession.subscribe").len() == 2 {
            return;
        }
        fake.send_tabs(&tabs_of(&["two"]));
        heard(&mut events, |event| {
            matches!(event, Event::SessionDeleted(_))
        })
        .await;
    }
    panic!("never followed anew");
}

#[tokio::test]
async fn a_closed_chat_stays_while_its_agent_runs() {
    let fake = host(json!([running("one")]), &["one"]).await;
    let hub = connected(&fake).await;

    fake.send_tabs(&tabs_of(&[]));
    until(|| fake.tab_watchers() == 1).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(listed_ids(&hub).await, ["one"]);

    fake.send_status(&json!({"type": "status", "session": chat("one")}));
    eventually(async || listed_ids(&hub).await, Vec::is_empty).await;
}

#[tokio::test]
async fn a_workspace_orca_cannot_vouch_for_drops_no_chat() {
    let fake = host(json!([chat("one"), chat("two")]), &["one"]).await;
    let hub = connected(&fake).await;
    let mut events = hub.greet().await;
    let mut unread = tabs_of(&[]);
    unread["agentSessionsUnverifiable"] = true.into();
    let mut unpublished = tabs_of(&[]);
    unpublished["publicationEpoch"] = "none:client-navigation".into();

    fake.send_tabs(&unread);
    fake.send_tabs(&unpublished);
    fake.send_tabs(&tabs_of(&["one", "two"]));
    let change = heard(&mut events, |_| true).await;

    assert!(
        matches!(&change, Event::SessionChanged(added) if added.session.id == "two"),
        "the first change is the chat that got a tab: {change:?}"
    );
}

#[tokio::test]
async fn an_unknown_frame_leaves_closed_chats_out_of_the_list() {
    let fake = host(json!([chat("one"), chat("two")]), &["one"]).await;
    let hub = connected(&fake).await;
    let mut events = hub.greet().await;

    fake.send_tabs(&json!({"type": "rearranged"}));
    fake.send_tabs(&tabs_of(&[]));
    let change = heard(&mut events, |_| true).await;

    assert!(
        matches!(&change, Event::SessionDeleted(gone) if gone.session_id == "one"),
        "the first change is the chat that lost its tab: {change:?}"
    );
}

#[tokio::test]
async fn a_workspace_never_read_lists_all_its_chats() {
    let fake = FakeOrca::start().await;
    fake.list_rows(json!([chat("one"), chat("two")]));
    let mut unread = tabs_of(&[]);
    unread["agentSessionsUnverifiable"] = true.into();
    fake.tabs(json!([unread]));
    let hub = connected(&fake).await;

    assert_eq!(listed_ids(&hub).await, ["one", "two"]);
}

#[tokio::test]
async fn the_tabs_are_read_again_on_a_reconnect() {
    let fake = host(json!([chat("one"), chat("two")]), &["one", "two"]).await;
    let hub = connected(&fake).await;

    fake.tabs(json!([tabs_of(&["two"])]));
    fake.drop_connections();

    eventually(async || listed_ids(&hub).await, |ids| *ids == ["two"]).await;
}

#[tokio::test]
async fn a_census_orca_cannot_vouch_for_drops_no_workspace_it_leaves_out() {
    let fake = host(json!([chat("one")]), &["one"]).await;
    let hub = connected(&fake).await;
    let mut other = tabs_of(&[]);
    other["worktree"] = "wt:2".into();
    other["agentSessionsUnverifiable"] = true.into();

    fake.tabs(json!([other]));
    fake.drop_connections();
    until(|| fake.tab_watchers() == 1).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    assert_eq!(listed_ids(&hub).await, ["one"]);
}

#[tokio::test]
async fn a_census_that_says_nothing_of_a_workspace_lists_its_chats() {
    let mut unread = tabs_of(&[]);
    unread["worktree"] = "wt:2".into();
    unread["agentSessionsUnverifiable"] = true.into();
    for census in [json!([]), json!([unread])] {
        let fake = FakeOrca::start().await;
        fake.list_rows(json!([chat("one"), chat("two")]));
        fake.tabs(census.clone());
        let hub = connected(&fake).await;

        assert_eq!(listed_ids(&hub).await, ["one", "two"], "{census}");
    }
}
