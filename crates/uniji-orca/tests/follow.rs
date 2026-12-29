//! A session's journal folded into a transcript: each item kind, revisions in place, live turns,
//! resuming across a dropped socket, resets, and earlier pages.

use serde_json::json;
use uniji_orca::testing::FakeOrca;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::TurnState;
use uniji_protocol::session::{PageRequest, PageResponse};
use uniji_server::backend::Backend as _;
use uniji_server::snapshot::SnapshotHold;

use crate::common::{
    connected, diff, heard, message, opened, read, session_id, tool_call, turn, until_read,
};

#[tokio::test]
async fn each_item_kind_maps_onto_the_transcript() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![
            message("u1", "user", "List the files"),
            turn("turn1", "running"),
            message("r1", "reasoning", "Looking around"),
            tool_call("c1", "completed", "a.txt"),
            diff("d1"),
            json!({"itemId": "s1", "body": {"kind": "status", "text": "Compacted"}}),
            json!({"itemId": "s2", "body": {"kind": "status", "text": "Rate limited",
                "failure": {"kind": "limit"}}}),
            json!({"itemId": "h1", "body": {"kind": "agent-handoff", "to": "codex"}}),
            json!({"itemId": "q1", "body": {"kind": "question", "question": "Which?"}}),
            message("a1", "assistant", "One file"),
            turn("turn1", "completed"),
        ],
    );
    let hub = connected(&fake).await;

    let opened = opened(&hub).await;

    assert_eq!(
        read(&opened),
        crate::common::pairs(&[
            ("user_message", "List the files"),
            ("agent_thought", "Looking around"),
            ("terminal_update", ""),
            ("tool_call_update", "ls"),
            ("tool_call_update", "Edit /repo/a.txt"),
            ("_sh.uniji/error", "Rate limited"),
            ("_sh.uniji/elicitation", ""),
            ("agent_message", "One file"),
            ("_sh.uniji/turn_end", "end_turn"),
        ])
    );
    assert_eq!(opened.state, uniji_protocol::session::SessionState::Idle);
}

#[tokio::test]
async fn a_revised_item_updates_its_entry_in_place() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![
            message("u1", "user", "Run it"),
            turn("turn1", "running"),
            tool_call("c1", "running", ""),
        ],
    );
    let hub = connected(&fake).await;
    let before = opened(&hub).await;
    let mut events = hub.greet().await;

    fake.write(&session_id(), vec![tool_call("c1", "completed", "done")]);

    heard(&mut events, |event| {
        matches!(event, Event::TranscriptUpdate(update) if update.entry_id == before.transcript[2].id)
    })
    .await;
    let after = opened(&hub).await;
    assert_eq!(before.transcript.len(), after.transcript.len());
    let call = serde_json::to_value(&after.transcript[2].body).unwrap();
    assert_eq!(call["status"], "completed");
    assert_eq!(after.transcript[1].id, before.transcript[1].id);
    assert_eq!(after.transcript[2].id, before.transcript[2].id);
}

#[tokio::test]
async fn a_live_turn_runs_then_ends_after_its_output() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u0", "user", "Earlier")]);
    let hub = connected(&fake).await;
    opened(&hub).await;
    let mut events = hub.greet().await;

    fake.write(
        &session_id(),
        vec![message("u1", "user", "Go"), turn("turn1", "running")],
    );
    heard(
        &mut events,
        |event| matches!(event, Event::StateUpdate(update) if update.state == TurnState::Running),
    )
    .await;
    fake.write(
        &session_id(),
        vec![
            message("a1", "assistant", "Done"),
            turn("turn1", "completed"),
        ],
    );

    heard(&mut events, |event| {
        matches!(event, Event::StateUpdate(update) if update.stop_reason.as_deref() == Some("end_turn"))
    })
    .await;
    until_read(
        &hub,
        &[
            ("user_message", "Earlier"),
            ("user_message", "Go"),
            ("agent_message", "Done"),
            ("_sh.uniji/turn_end", "end_turn"),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_dropped_socket_resumes_from_the_last_cursor() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u1", "user", "Hello")]);
    let hub = connected(&fake).await;
    opened(&hub).await;

    fake.drop_connections();
    fake.write_unseen(
        &session_id(),
        vec![message("a1", "assistant", "Written while away")],
    );

    until_read(
        &hub,
        &[
            ("user_message", "Hello"),
            ("agent_message", "Written while away"),
        ],
    )
    .await;
    let subscribed = fake.requests("agentSession.subscribe");
    assert_eq!(subscribed[0].get("cursor"), None);
    assert_eq!(
        subscribed.last().unwrap()["cursor"],
        json!({"epoch": "epoch-1", "sequence": 1})
    );
}

#[tokio::test]
async fn a_changed_epoch_replaces_the_transcript() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u1", "user", "Hello")]);
    let hub = connected(&fake).await;
    opened(&hub).await;
    let mut events = hub.greet().await;

    fake.drop_connections();
    fake.new_epoch(&session_id());
    fake.write_unseen(&session_id(), vec![message("a1", "assistant", "Rebuilt")]);

    heard(&mut events, |event| {
        matches!(event, Event::TranscriptReplaced(_))
    })
    .await;
    until_read(
        &hub,
        &[("user_message", "Hello"), ("agent_message", "Rebuilt")],
    )
    .await;
}

#[tokio::test]
async fn a_compacted_cursor_replaces_the_transcript() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u1", "user", "Hello")]);
    let hub = connected(&fake).await;
    let before = opened(&hub).await;
    let mut events = hub.greet().await;

    fake.drop_connections();
    fake.write_unseen(
        &session_id(),
        vec![message("a1", "assistant", "Compacted past")],
    );
    fake.compact(&session_id());

    heard(&mut events, |event| {
        matches!(event, Event::TranscriptReplaced(_))
    })
    .await;
    let after = until_read(
        &hub,
        &[
            ("user_message", "Hello"),
            ("agent_message", "Compacted past"),
        ],
    )
    .await;
    assert!(
        after.transcript[0].id > before.transcript[0].id,
        "a replaced transcript reuses no entry id"
    );
}

#[tokio::test]
async fn earlier_entries_page_through_history() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        (1..=5)
            .map(|n| message(&format!("u{n}"), "user", &format!("Message {n}")))
            .collect(),
    );
    fake.snapshot_size(2);
    let hub = connected(&fake).await;

    let opened = opened(&hub).await;

    let texts: Vec<String> = read(&opened).into_iter().map(|(_, text)| text).collect();
    assert_eq!(
        texts,
        [
            "Message 1",
            "Message 2",
            "Message 3",
            "Message 4",
            "Message 5"
        ]
    );
    let history = fake.requests("agentSession.history");
    assert_eq!(history[0]["direction"], "before");
    assert_eq!(
        history[0]["cursor"],
        json!({"epoch": "epoch-1", "sequence": 4})
    );

    let newest = hub
        .open_session(
            uniji_protocol::session::OpenSessionRequest {
                session_id: session_id(),
                limit: Some(2),
            },
            &SnapshotHold::none(),
        )
        .await
        .unwrap();
    let newest: uniji_protocol::session::OpenSessionResponse =
        serde_json::from_value(newest).unwrap();
    let page = hub
        .page(
            PageRequest {
                session_id: session_id(),
                before: newest.earlier.expect("earlier entries"),
                limit: 3,
            },
            &SnapshotHold::none(),
        )
        .await
        .unwrap();
    let page: PageResponse = serde_json::from_value(page).unwrap();
    assert_eq!(page.transcript.len(), 3);
    assert_eq!(page.earlier, None);
}

#[tokio::test]
async fn a_removed_item_leaves_a_connected_client_and_a_later_open() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![
            message("u1", "user", "Hello"),
            message("a1", "assistant", "Withdrawn"),
        ],
    );
    let hub = connected(&fake).await;
    let before = opened(&hub).await;
    let mut events = hub.greet().await;

    fake.remove(&session_id(), &["a1"]);

    heard(&mut events, |event| {
        matches!(event, Event::TranscriptReplaced(_))
    })
    .await;
    let after = opened(&hub).await;
    assert_eq!(
        read(&after),
        crate::common::pairs(&[("user_message", "Hello")])
    );
    assert_eq!(after.transcript[0].id, before.transcript[0].id);
}

#[tokio::test]
async fn an_item_removed_while_the_socket_was_down_leaves_on_resume() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![
            message("u1", "user", "Hello"),
            message("a1", "assistant", "Withdrawn"),
        ],
    );
    let hub = connected(&fake).await;
    opened(&hub).await;

    fake.drop_connections();
    fake.remove(&session_id(), &["a1"]);

    until_read(&hub, &[("user_message", "Hello")]).await;
}

#[tokio::test]
async fn a_removed_turn_takes_its_end_with_it() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![message("u1", "user", "Hello"), turn("turn1", "completed")],
    );
    let hub = connected(&fake).await;
    opened(&hub).await;
    let mut events = hub.greet().await;

    fake.remove(&session_id(), &["turn1"]);

    heard(&mut events, |event| {
        matches!(event, Event::TranscriptReplaced(_))
    })
    .await;
    assert_eq!(
        read(&opened(&hub).await),
        crate::common::pairs(&[("user_message", "Hello")])
    );
}
