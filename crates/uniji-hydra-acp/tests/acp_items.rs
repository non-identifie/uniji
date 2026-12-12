//! ACP's notices, compactions and terminal output through the translator:
//! `docs/protocol/transcript.md` § `compaction_update`, § `terminal_update`;
//! `docs/protocol/prompt-turn.md` § Notices.

use std::sync::Arc;
use std::time::Duration;

use insta::assert_json_snapshot;
use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::entry::v2;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::session::{OpenSessionRequest, OpenSessionResponse};
use uniji_server::backend::Emitted;
use uniji_server::snapshot::SnapshotHold;

use crate::common::snapshot_settings;

const TOKEN: &str = "secret";
const SESSION: &str = "hydra_session_1";

async fn connected() -> (FakeHydra, Arc<Hub>) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

async fn open(hub: &Hub) -> OpenSessionResponse {
    let opened = hub
        .open_session(
            OpenSessionRequest {
                session_id: SESSION.to_string(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opens");
    serde_json::from_value(opened).expect("a session/open result")
}

async fn turn(hub: &Hub) -> Vec<Emitted> {
    let mut events = hub.events();
    hub.prompt(PromptRequest::text(SESSION, "go"))
        .await
        .expect("accepted");
    until_turn_end(&mut events).await
}

async fn until_turn_end(events: &mut broadcast::Receiver<Emitted>) -> Vec<Emitted> {
    let mut heard = Vec::new();
    loop {
        let (event, seq) = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("an event")
            .expect("received");
        if event.turn_end().is_some() {
            return heard;
        }
        heard.push((event, seq));
    }
}

fn bodies(opened: &OpenSessionResponse, kind: &str) -> Vec<Value> {
    opened
        .transcript
        .iter()
        .filter(|entry| entry.body.session_update() == kind)
        .map(|entry| serde_json::to_value(&entry.body).expect("encodes"))
        .collect()
}

#[tokio::test]
async fn a_notice_is_relayed_unsequenced_and_never_recorded() {
    let (hydra, hub) = connected().await;
    hydra.reply_with(
        SESSION,
        vec![json!({
            "sessionUpdate": "notice", "severity": "warning",
            "title": "MCP server unavailable", "description": "Continuing without it."
        })],
    );
    open(&hub).await;

    let heard = turn(&hub).await;

    let notices: Vec<_> = heard
        .iter()
        .filter_map(|(event, seq)| match event {
            Event::SessionNotice(params) => Some((params.clone(), *seq)),
            _ => None,
        })
        .collect();
    assert_eq!(notices.len(), 1, "{heard:?}");
    let (params, seq) = &notices[0];
    assert_eq!(seq, &None, "nothing replays a notice, so it carries no seq");
    assert_eq!(params.session_id, SESSION);
    assert_eq!(
        params.notice,
        v2::Notice::new(v2::NoticeSeverity::Warning, "MCP server unavailable")
            .description("Continuing without it.")
    );
    let opened = open(&hub).await;
    assert!(
        opened
            .transcript
            .iter()
            .all(|entry| !entry.body.session_update().contains("notice")),
        "{:?}",
        opened.transcript
    );
}

fn synthetic(text: &str) -> Value {
    json!({
        "sessionUpdate": "agent_message_chunk",
        "content": {"type": "text", "text": text},
        "_meta": {"hydra-acp": {"synthetic": true}}
    })
}

/// hydra's workspace drift notice lands after `turn_complete`; as an agent
/// message it opened a turn that nothing would end.
#[tokio::test]
async fn synthetic_text_after_a_turn_is_a_notice_not_a_new_turn() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    turn(&hub).await;
    let mut events = hub.events();

    hydra.notify(
        SESSION,
        &synthetic("\n~/src has moved on: 2 commit(s) are there.\n"),
    );

    let notice = loop {
        let (event, _) = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("an event")
            .expect("received");
        match event {
            Event::SessionNotice(params) => break params.notice,
            Event::TranscriptEntry(params) => panic!("recorded {:?}", params.entry.body),
            _ => {}
        }
    };
    assert_eq!(
        notice,
        v2::Notice::new(
            v2::NoticeSeverity::Info,
            "~/src has moved on: 2 commit(s) are there."
        )
    );
    let opened = open(&hub).await;
    assert_eq!(opened.state, uniji_protocol::session::SessionState::Idle);
    assert_eq!(
        opened
            .transcript
            .last()
            .map(|entry| entry.body.session_update()),
        Some("_sh.uniji/turn_end")
    );
}

#[tokio::test]
async fn synthetic_text_inside_a_turn_is_the_turns_output() {
    let (hydra, hub) = connected().await;
    hydra.reply_with(SESSION, vec![synthetic("/hydra clear failed: busy")]);
    open(&hub).await;

    let heard = turn(&hub).await;

    assert!(
        !heard
            .iter()
            .any(|(event, _)| matches!(event, Event::SessionNotice(_))),
        "{heard:?}"
    );
    let opened = open(&hub).await;
    assert_eq!(
        bodies(&opened, "agent_message").len(),
        1,
        "{:?}",
        opened.transcript
    );
}

#[tokio::test]
async fn a_recorded_notice_is_not_relayed_again_on_replay() {
    let (hydra, hub) = connected().await;
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "notice", "severity": "info", "title": "indexing"}),
    );
    let mut events = hub.events();

    open(&hub).await;

    while let Ok((event, _)) = events.try_recv() {
        assert!(
            !matches!(event, Event::SessionNotice(_)),
            "a replayed notice is not live"
        );
    }
}

#[tokio::test]
async fn a_recorded_plan_removal_empties_the_plan_on_replay_and_is_not_relayed() {
    let (hydra, hub) = connected().await;
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "plan_update",
               "plan": {"type": "markdown", "planId": "p1", "content": "# Plan"}}),
    );
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "plan_removed", "planId": "p1"}),
    );
    let mut events = hub.events();

    let opened = open(&hub).await;

    assert_eq!(
        bodies(&opened, "plan_update"),
        [json!({"sessionUpdate": "plan_update",
                "plan": {"type": "items", "planId": "p1", "entries": []}})]
    );
    while let Ok((event, _)) = events.try_recv() {
        assert!(
            !matches!(event, Event::PlanRemoved(_)),
            "a replayed removal is not live"
        );
    }
}

#[tokio::test]
async fn a_compaction_is_one_entry_grown_by_its_summary_and_patched_by_its_updates() {
    let (hydra, hub) = connected().await;
    hydra.reply_with(
        SESSION,
        vec![
            json!({"sessionUpdate": "compaction_update", "compactionId": "cmp_1", "status": "in_progress"}),
            json!({"sessionUpdate": "compaction_summary_chunk", "compactionId": "cmp_1",
                   "content": {"type": "text", "text": "Kept "}}),
            json!({"sessionUpdate": "compaction_summary_chunk", "compactionId": "cmp_1",
                   "content": {"type": "text", "text": "the plan."}}),
            json!({"sessionUpdate": "compaction_update", "compactionId": "cmp_1", "status": "completed"}),
        ],
    );
    open(&hub).await;

    turn(&hub).await;

    let _snapshots = snapshot_settings().bind_to_scope();
    assert_json_snapshot!(bodies(&open(&hub).await, "compaction_update"));
}

#[tokio::test]
async fn terminal_output_appends_to_its_terminal_entry() {
    let (hydra, hub) = connected().await;
    hydra.reply_with(
        SESSION,
        vec![
            json!({"sessionUpdate": "terminal_update", "terminalId": "term_1", "command": "ls"}),
            json!({"sessionUpdate": "terminal_output_chunk", "terminalId": "term_1", "data": "aGk="}),
            json!({"sessionUpdate": "terminal_output_chunk", "terminalId": "term_1", "data": "IHRoZXJl"}),
            json!({"sessionUpdate": "terminal_update", "terminalId": "term_1", "exitStatus": {"exitCode": 0}}),
        ],
    );
    open(&hub).await;

    let heard = turn(&hub).await;

    assert!(
        heard
            .iter()
            .any(|(event, _)| matches!(event, Event::TranscriptAppend(params) if params.content == json!("IHRoZXJl"))),
        "each chunk is an append: {heard:?}"
    );
    let _snapshots = snapshot_settings().bind_to_scope();
    assert_json_snapshot!(bodies(&open(&hub).await, "terminal_update"));
}

#[tokio::test]
async fn a_relayed_terminal_never_advertises_a_cancel_hydra_cannot_serve() {
    let (hydra, hub) = connected().await;
    hydra.reply_with(
        SESSION,
        vec![json!({
            "sessionUpdate": "terminal_update", "terminalId": "term_1",
            "command": "npm run dev", "capabilities": {"cancel": {}},
        })],
    );
    open(&hub).await;

    turn(&hub).await;

    let terminals = bodies(&open(&hub).await, "terminal_update");
    assert_eq!(terminals.len(), 1, "{terminals:?}");
    assert_eq!(terminals[0]["command"], "npm run dev");
    assert!(
        terminals[0].get("capabilities").is_none(),
        "no cancel is advertised: {terminals:?}"
    );
}

/// `docs/protocol/transcript.md` § Diffs: a relative path is resolved against
/// the directory the agent runs in, and none reaches the wire relative.
#[tokio::test]
async fn a_relative_path_reaches_the_wire_absolute() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.put_row(json!({
        "sessionId": SESSION, "agentId": "claude", "cwd": "/repo", "title": "",
        "status": "warm", "busy": false, "awaitingInput": false,
        "updatedAt": "2026-10-17T09:00:00.000Z",
    }));
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    hydra.reply_with(
        SESSION,
        vec![json!({
            "sessionUpdate": "tool_call", "toolCallId": "edit-1", "title": "Edit",
            "kind": "edit", "status": "completed",
            "content": [{"type": "diff", "path": "src/lib.rs", "oldText": "a\n", "newText": "b\n"}],
            "locations": [{"path": "src/lib.rs"}],
        })],
    );
    open(&hub).await;
    turn(&hub).await;

    let opened = open(&hub).await;
    let calls = bodies(&opened, "tool_call_update");
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["locations"], json!([{"path": "/repo/src/lib.rs"}]));
    assert_eq!(
        calls[0]["content"][0]["changes"][0]["path"],
        "/repo/src/lib.rs"
    );
    let patch = calls[0]["content"][0]["patch"]["text"]
        .as_str()
        .expect("a patch");
    assert!(
        patch.starts_with("diff --git /repo/src/lib.rs /repo/src/lib.rs"),
        "{patch}"
    );
}
