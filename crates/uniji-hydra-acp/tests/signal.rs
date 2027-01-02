//! A session's own `archive`, read back from its last turn against a scripted
//! hydra.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use uniji_hydra_acp::testing::FakeHydra;
use uniji_hydra_acp::{Archived, Hub, Liveness};
use uniji_protocol::session::{
    ArchiveSessionRequest, ListSessionsRequest, ListSessionsResponse, SessionState,
    UnarchiveSessionRequest,
};

const TOKEN: &str = "secret";
const SESSION: &str = "hydra_session_signal";
const SIGNAL: &str = ": uniji-signal archive";

fn cold_row(id: &str, ended: u64) -> Value {
    json!({
        "sessionId": id,
        "agentId": "claude-acp",
        "cwd": "/work",
        "status": "cold",
        "updatedAt": "2026-10-16T18:01:23.000Z",
        "lastTurnEndedAt": ended,
    })
}

/// An open record stamped before any turn the fake records.
fn open_record(ids: &[&str]) -> Value {
    let sessions: serde_json::Map<String, Value> = ids
        .iter()
        .map(|id| ((*id).to_string(), json!({"at": 1})))
        .collect();
    json!({"sessions": sessions})
}

type Reports = Arc<Mutex<Vec<String>>>;

async fn hub_on(hydra: &FakeHydra, record: Value) -> (Arc<Hub>, Reports) {
    let reports = Reports::default();
    let heard = Arc::clone(&reports);
    let archived = Archived {
        record: Some(record.to_string()),
        changed: Arc::new(move |record: String| {
            heard.lock().expect("unpoisoned").push(record);
        }),
    };
    let hub = Hub::connect_archived(&hydra.url, TOKEN, Liveness::default(), Some(archived))
        .await
        .expect("connects");
    (hub, reports)
}

fn prompt(hydra: &FakeHydra, id: &str, text: &str) {
    hydra.record(
        id,
        json!({"sessionUpdate": "prompt_received", "messageId": "m",
            "prompt": [{"type": "text", "text": text}]}),
    );
}

/// The three updates the spike recorded for a call, with `status` last.
fn tool_call(hydra: &FakeHydra, id: &str, kind: &str, command: &str, status: &str) {
    hydra.record(
        id,
        json!({"sessionUpdate": "tool_call", "toolCallId": "t", "name": "Bash",
            "rawInput": {}, "status": "pending", "title": "Terminal", "kind": kind}),
    );
    hydra.record(
        id,
        json!({"sessionUpdate": "tool_call_update", "toolCallId": "t",
            "rawInput": {"command": command}, "title": command}),
    );
    hydra.record(
        id,
        json!({"sessionUpdate": "tool_call_update", "toolCallId": "t",
            "status": status, "rawOutput": "(Bash completed with no output)"}),
    );
}

fn end_turn(hydra: &FakeHydra, id: &str) -> u64 {
    hydra.record(
        id,
        json!({"sessionUpdate": "turn_complete", "stopReason": "end_turn"}),
    )
}

fn signalled_turn(hydra: &FakeHydra, id: &str) -> u64 {
    prompt(hydra, id, "/archive");
    tool_call(hydra, id, "execute", SIGNAL, "completed");
    end_turn(hydra, id)
}

async fn cold_session(
    ended: impl FnOnce(&FakeHydra) -> u64,
) -> (FakeHydra, Arc<Hub>, Reports, u64) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    let ended = ended(&hydra);
    hydra.put_row(cold_row(SESSION, ended));
    let (hub, reports) = hub_on(&hydra, open_record(&[SESSION])).await;
    (hydra, hub, reports, ended)
}

async fn listed_row(hub: &Hub, id: &str) -> uniji_protocol::session::SessionInfo {
    let listed = hub
        .list_sessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        )
        .await
        .expect("lists");
    let listed: ListSessionsResponse =
        serde_json::from_value(listed).expect("a session/list result");
    listed
        .sessions
        .into_iter()
        .find(|row| row.id == id)
        .unwrap_or_else(|| panic!("{id} is listed"))
}

async fn assert_stays_asleep(turn: impl FnOnce(&FakeHydra) -> u64) {
    let (_hydra, hub, _reports, _) = cold_session(turn).await;

    poll(&hub).await;

    let row = listed_row(&hub, SESSION).await;
    assert_eq!(*row.status(), SessionState::Asleep);
    assert_eq!(row.uniji.archived_at, None);
}

async fn poll(hub: &Hub) {
    hub.poll_sessions().await.expect("polled");
    hub.read_signals().await;
}

fn params<T: serde::de::DeserializeOwned>(id: &str) -> T {
    serde_json::from_value(json!({"sessionId": id})).expect("params")
}

#[tokio::test]
async fn the_recorded_call_closes_the_session_at_its_turns_end() {
    let (_hydra, hub, reports, ended) = cold_session(|hydra| signalled_turn(hydra, SESSION)).await;

    poll(&hub).await;

    let row = listed_row(&hub, SESSION).await;
    assert_eq!(row.uniji.archived_at, Some(ended));
    assert_eq!(row.archived, Some(true));
    let last = reports
        .lock()
        .expect("unpoisoned")
        .last()
        .cloned()
        .expect("reported");
    let record: Value = serde_json::from_str(&last).expect("json");
    assert_eq!(
        record["sessions"][SESSION],
        json!({"at": ended, "closed": true})
    );
}

#[tokio::test]
async fn a_close_written_this_way_stands_at_the_next_poll() {
    let (hydra, hub, _reports, ended) = cold_session(|hydra| signalled_turn(hydra, SESSION)).await;
    poll(&hub).await;

    hydra.put_row(cold_row(SESSION, ended));
    poll(&hub).await;

    assert_eq!(
        listed_row(&hub, SESSION).await.uniji.archived_at,
        Some(ended)
    );
}

#[tokio::test]
async fn a_turn_is_read_once() {
    let (hydra, hub, _reports, _) = cold_session(|hydra| {
        prompt(hydra, SESSION, "hello");
        end_turn(hydra, SESSION)
    })
    .await;

    poll(&hub).await;
    poll(&hub).await;

    assert_eq!(hydra.history_reads(), vec![SESSION.to_string()]);
}

#[tokio::test]
async fn a_failed_read_is_retried_at_the_next_poll() {
    let (hydra, hub, _reports, ended) = cold_session(|hydra| signalled_turn(hydra, SESSION)).await;
    hydra.fail_next_history_page();

    poll(&hub).await;
    assert_eq!(listed_row(&hub, SESSION).await.uniji.archived_at, None);

    poll(&hub).await;
    assert_eq!(
        listed_row(&hub, SESSION).await.uniji.archived_at,
        Some(ended)
    );
    assert_eq!(hydra.history_reads().len(), 2);
}

#[tokio::test]
async fn the_command_in_a_reply_leaves_it_asleep() {
    assert_stays_asleep(|hydra| {
        prompt(hydra, SESSION, "say it");
        hydra.record(
            SESSION,
            json!({"sessionUpdate": "agent_message_chunk", "messageId": "r",
                "content": {"type": "text", "text": SIGNAL}}),
        );
        end_turn(hydra, SESSION)
    })
    .await;
}

#[tokio::test]
async fn the_command_in_tool_output_leaves_it_asleep() {
    assert_stays_asleep(|hydra| {
        prompt(hydra, SESSION, "read the skill");
        hydra.record(
            SESSION,
            json!({"sessionUpdate": "tool_call", "toolCallId": "t", "kind": "execute",
                "status": "completed", "rawInput": {"command": "cat SKILL.md"},
                "rawOutput": SIGNAL}),
        );
        end_turn(hydra, SESSION)
    })
    .await;
}

#[tokio::test]
async fn the_command_in_a_prompt_leaves_it_asleep() {
    assert_stays_asleep(|hydra| {
        prompt(hydra, SESSION, SIGNAL);
        end_turn(hydra, SESSION)
    })
    .await;
}

#[tokio::test]
async fn a_longer_command_holding_it_leaves_it_asleep() {
    assert_stays_asleep(|hydra| {
        prompt(hydra, SESSION, "quote it");
        tool_call(
            hydra,
            SESSION,
            "execute",
            "printf '%s\\n' ': uniji-signal archive'",
            "completed",
        );
        end_turn(hydra, SESSION)
    })
    .await;
}

#[tokio::test]
async fn a_call_not_completed_leaves_it_asleep() {
    assert_stays_asleep(|hydra| {
        prompt(hydra, SESSION, "/archive");
        tool_call(hydra, SESSION, "execute", SIGNAL, "failed");
        end_turn(hydra, SESSION)
    })
    .await;
}

#[tokio::test]
async fn another_tool_kind_leaves_it_asleep() {
    assert_stays_asleep(|hydra| {
        prompt(hydra, SESSION, "/archive");
        tool_call(hydra, SESSION, "read", SIGNAL, "completed");
        end_turn(hydra, SESSION)
    })
    .await;
}

#[tokio::test]
async fn the_call_in_an_earlier_turn_leaves_it_asleep() {
    assert_stays_asleep(|hydra| {
        signalled_turn(hydra, SESSION);
        prompt(hydra, SESSION, "one more thing");
        end_turn(hydra, SESSION)
    })
    .await;
}

#[tokio::test]
async fn an_unknown_verb_leaves_it_asleep() {
    assert_stays_asleep(|hydra| {
        prompt(hydra, SESSION, "/attention");
        tool_call(
            hydra,
            SESSION,
            "execute",
            ": uniji-signal attention",
            "completed",
        );
        end_turn(hydra, SESSION)
    })
    .await;
}

#[tokio::test]
async fn a_session_unarchived_after_its_signal_stays_out_of_the_archive() {
    let (hydra, hub, reports, ended) = cold_session(|hydra| signalled_turn(hydra, SESSION)).await;
    poll(&hub).await;
    assert_eq!(
        listed_row(&hub, SESSION).await.uniji.archived_at,
        Some(ended)
    );

    hub.unarchive(params::<UnarchiveSessionRequest>(SESSION))
        .await
        .expect("resumes");
    poll(&hub).await;
    assert_eq!(listed_row(&hub, SESSION).await.uniji.archived_at, None);

    let record = reports
        .lock()
        .expect("unpoisoned")
        .last()
        .cloned()
        .expect("reported");
    let (restarted, _) = hub_on(&hydra, serde_json::from_str(&record).expect("json")).await;
    poll(&restarted).await;

    assert_eq!(
        listed_row(&restarted, SESSION).await.uniji.archived_at,
        None
    );
    assert_eq!(hydra.history_reads().len(), 1);
}

#[tokio::test]
async fn only_a_cold_row_whose_record_stands_open_is_read() {
    let hydra = FakeHydra::start(TOKEN).await;
    let mut warm = cold_row("warm", 500);
    warm["status"] = json!("warm");
    hydra.put_row(warm);
    hydra.put_row(cold_row("closed", 500));
    hydra.put_row(cold_row("unrecorded", 500));
    let (hub, _) = hub_on(
        &hydra,
        json!({"sessions": {"warm": {"at": 1}, "closed": {"at": 1000, "closed": true}}}),
    )
    .await;

    poll(&hub).await;

    assert_eq!(hydra.history_reads(), Vec::<String>::new());
}

#[tokio::test]
async fn a_row_with_no_turn_ended_is_not_read() {
    let hydra = FakeHydra::start(TOKEN).await;
    let mut row = cold_row(SESSION, 0);
    row.as_object_mut()
        .expect("an object")
        .remove("lastTurnEndedAt");
    hydra.put_row(row);
    let (hub, _) = hub_on(&hydra, open_record(&[SESSION])).await;

    poll(&hub).await;

    assert_eq!(hydra.history_reads(), Vec::<String>::new());
}

#[tokio::test]
async fn a_launch_reads_a_bounded_number_of_turns_per_poll_newest_first() {
    let hydra = FakeHydra::start(TOKEN).await;
    let ids: Vec<String> = (0..9).map(|n| format!("s{n}")).collect();
    for (n, id) in (0u64..).zip(&ids) {
        hydra.put_row(cold_row(id, 500 + n));
    }
    let (hub, _) = hub_on(
        &hydra,
        open_record(&ids.iter().map(String::as_str).collect::<Vec<_>>()),
    )
    .await;

    poll(&hub).await;
    assert_eq!(hydra.history_reads().len(), 8);
    assert_eq!(hydra.history_reads().first(), ids.last());
    assert!(!hydra.history_reads().contains(&ids[0]));

    poll(&hub).await;
    assert_eq!(hydra.history_reads().last(), ids.first());
}

#[tokio::test]
async fn a_signal_later_than_the_rows_turn_end_waits_for_that_turns_row() {
    let (hydra, hub, _reports, _) = cold_session(|hydra| {
        prompt(hydra, SESSION, "first");
        end_turn(hydra, SESSION)
    })
    .await;
    let later = signalled_turn(&hydra, SESSION);

    poll(&hub).await;
    assert_eq!(listed_row(&hub, SESSION).await.uniji.archived_at, None);

    hydra.put_row(cold_row(SESSION, later));
    poll(&hub).await;

    assert_eq!(
        listed_row(&hub, SESSION).await.uniji.archived_at,
        Some(later)
    );
}

#[tokio::test]
async fn an_archived_session_resumed_and_signalled_with_uniji_away_closes_again() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    let ended = signalled_turn(&hydra, SESSION);
    hydra.put_row(cold_row(SESSION, ended));
    let (hub, _) = hub_on(
        &hydra,
        json!({"sessions": {SESSION: {"at": 1000, "closed": true}}}),
    )
    .await;

    poll(&hub).await;

    assert_eq!(
        listed_row(&hub, SESSION).await.uniji.archived_at,
        Some(ended)
    );
}

#[tokio::test]
async fn an_archived_session_resumed_without_a_signal_stays_open() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    prompt(&hydra, SESSION, "one more thing");
    let ended = end_turn(&hydra, SESSION);
    hydra.put_row(cold_row(SESSION, ended));
    let (hub, _) = hub_on(
        &hydra,
        json!({"sessions": {SESSION: {"at": 1000, "closed": true}}}),
    )
    .await;

    poll(&hub).await;

    assert_eq!(listed_row(&hub, SESSION).await.uniji.archived_at, None);
}

#[tokio::test]
async fn a_warm_blip_after_a_signalled_close_does_not_close_it_again() {
    let (hydra, hub, _reports, ended) = cold_session(|hydra| signalled_turn(hydra, SESSION)).await;
    poll(&hub).await;
    assert_eq!(
        listed_row(&hub, SESSION).await.uniji.archived_at,
        Some(ended)
    );

    let mut warm = cold_row(SESSION, ended);
    warm["status"] = json!("warm");
    warm["updatedAt"] = json!("2099-01-01T00:00:00.000Z");
    hydra.put_row(warm);
    poll(&hub).await;
    hydra.put_row(cold_row(SESSION, ended));
    poll(&hub).await;

    assert_eq!(listed_row(&hub, SESSION).await.uniji.archived_at, None);
}

#[tokio::test]
async fn a_hung_last_turn_does_not_hold_up_the_list() {
    const PATIENCE: Duration = Duration::from_secs(5);
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.put_row(cold_row("stuck", 500));
    hydra.hang_history_pages();
    let (hub, _) = hub_on(&hydra, open_record(&["stuck"])).await;
    let read = tokio::time::timeout(PATIENCE, async {
        while hydra.history_reads().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(read.is_ok(), "the background poll reads the turn");

    hydra.put_row(cold_row("fresh", 500));

    let listed = tokio::time::timeout(PATIENCE, async {
        loop {
            let reply = hub
                .list_sessions(
                    ListSessionsRequest::default()
                        .archived(uniji_protocol::session::SessionArchiveFilter::Include),
                )
                .await
                .expect("lists");
            let listed: ListSessionsResponse = serde_json::from_value(reply).expect("a result");
            if listed.sessions.iter().any(|row| row.id == "fresh") {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(listed.is_ok(), "the list moved on past the hung read");
}

#[tokio::test]
async fn a_verbs_own_list_refresh_fetches_no_turn() {
    let hydra = FakeHydra::start(TOKEN).await;
    let mut warm = cold_row(SESSION, 0);
    warm["status"] = json!("warm");
    warm.as_object_mut()
        .expect("an object")
        .remove("lastTurnEndedAt");
    hydra.put_row(warm);
    hydra.add_session(SESSION);
    hydra.put_row(cold_row("other", 500));
    let (hub, _) = hub_on(&hydra, open_record(&[SESSION, "other"])).await;

    hub.archive(params::<ArchiveSessionRequest>(SESSION))
        .await
        .expect("closes");

    assert_eq!(hydra.history_reads(), Vec::<String>::new());
}
