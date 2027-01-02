//! Closing, resuming and deleting hydra sessions through the translator,
//! against a scripted hydra: a cold session is a closed one.

use uniji_protocol::initialize::AgentCapabilitiesExt;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_hydra_acp::{Archived, Hub, Liveness};
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::initialize::InitializeResponse;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::session::{
    ArchiveSessionRequest, CloseSessionRequest, DeleteSessionRequest, ListSessionsRequest,
    ListSessionsResponse, OpenSessionRequest, ResumeSessionRequest, SessionArchiveFilter,
    UnarchiveSessionRequest,
};
use uniji_server::backend::Emitted;
use uniji_server::snapshot::SnapshotHold;
use uniji_server::testing::ServedClient;

const TOKEN: &str = "secret";
const SESSION: &str = "hydra_session_1";
const NONE: [&str; 0] = [];

fn row(status: &str) -> Value {
    json!({
        "sessionId": SESSION,
        "agentId": "claude-acp",
        "title": "one",
        "status": status,
        "busy": false,
        "awaitingInput": false,
        "updatedAt": "2026-10-16T18:01:23.000Z",
    })
}

async fn connected(status: &str) -> (FakeHydra, Arc<Hub>) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.put_row(row(status));
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "hi"}}),
    );
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

fn params<T: serde::de::DeserializeOwned>(session_id: &str) -> T {
    serde_json::from_value(json!({"sessionId": session_id})).expect("params")
}

async fn listed(hub: &Hub, filter: SessionArchiveFilter) -> Vec<String> {
    let listed = hub
        .list_sessions(ListSessionsRequest::default().archived(filter))
        .await
        .expect("lists");
    let listed: ListSessionsResponse =
        serde_json::from_value(listed).expect("a session/list result");
    listed.sessions.into_iter().map(|row| row.id).collect()
}

async fn open(hub: &Hub) -> Value {
    hub.open_session(
        OpenSessionRequest {
            session_id: SESSION.to_string(),
            limit: None,
        },
        &SnapshotHold::none(),
    )
    .await
    .expect("opens")
}

fn readonly(attach: &Value) -> bool {
    attach.pointer("/_meta/hydra-acp/readonly") == Some(&json!(true))
}

async fn deleted(events: &mut broadcast::Receiver<Emitted>) -> String {
    loop {
        let (event, _) = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("an event")
            .expect("received");
        if let Event::SessionDeleted(deleted) = event {
            return deleted.session_id;
        }
    }
}

#[tokio::test]
async fn a_close_is_sent_to_hydra_and_delete_is_advertised() {
    let (hydra, hub) = connected("warm").await;
    let mut client = ServedClient::greeted(hub).await;
    let initialized: InitializeResponse =
        serde_json::from_value(client.greeting().clone()).expect("an initialize result");

    let closed = client
        .call("session/close", json!({"sessionId": SESSION}))
        .await;

    assert_eq!(closed["result"], json!({}), "{closed}");
    assert_eq!(hydra.closes(), vec![json!({"sessionId": SESSION})]);
    assert!(
        initialized
            .capabilities
            .session_capabilities()
            .delete
            .is_some()
    );
}

#[tokio::test]
async fn a_cold_session_is_listed_closed_and_a_warm_one_active() {
    let (_hydra, hub) = connected("cold").await;

    assert_eq!(
        listed(&hub, SessionArchiveFilter::Only).await,
        vec![SESSION]
    );
    assert_eq!(listed(&hub, SessionArchiveFilter::Exclude).await, NONE);
    assert_eq!(
        listed(&hub, SessionArchiveFilter::Include).await,
        vec![SESSION]
    );
    let plain: ListSessionsResponse = serde_json::from_value(
        hub.list_sessions(ListSessionsRequest::default())
            .await
            .expect("lists"),
    )
    .expect("a session/list result");
    assert!(plain.sessions.is_empty(), "absent is exclude");
}

#[tokio::test]
async fn closing_stops_the_agent_and_leaves_the_session_active() {
    let (hydra, hub) = connected("warm").await;
    open(&hub).await;

    uniji_server::backend::Backend::close(&*hub, params::<CloseSessionRequest>(SESSION))
        .await
        .expect("closes");

    assert_eq!(hydra.closes(), vec![json!({"sessionId": SESSION})]);
    assert_eq!(
        listed(&hub, SessionArchiveFilter::Exclude).await,
        vec![SESSION]
    );
}

#[tokio::test]
async fn a_close_hydra_refuses_still_answers() {
    let (hydra, hub) = connected("warm").await;
    open(&hub).await;
    hydra.refuse_next_close();

    let closed =
        uniji_server::backend::Backend::close(&*hub, params::<CloseSessionRequest>(SESSION)).await;

    assert_eq!(closed.expect("answered"), json!({}));
    assert_eq!(
        listed(&hub, SessionArchiveFilter::Exclude).await,
        vec![SESSION]
    );
}

#[tokio::test]
async fn archiving_moves_the_session_to_the_closed_list() {
    let (_hydra, hub) = connected("warm").await;
    open(&hub).await;

    hub.archive(params::<ArchiveSessionRequest>(SESSION))
        .await
        .expect("closes");

    assert_eq!(
        listed(&hub, SessionArchiveFilter::Only).await,
        vec![SESSION]
    );
}

#[tokio::test]
async fn closing_a_closed_session_answers_without_asking_hydra() {
    let (hydra, hub) = connected("cold").await;

    hub.archive(params::<ArchiveSessionRequest>(SESSION))
        .await
        .expect("closes");

    assert_eq!(hydra.closes(), Vec::<Value>::new());
}

#[tokio::test]
async fn opening_a_closed_session_reads_it_without_resurrecting_it() {
    let (hydra, hub) = connected("cold").await;

    open(&hub).await;

    let attaches = hydra.attaches();
    assert_eq!(attaches.len(), 1, "{attaches:?}");
    assert!(readonly(&attaches[0]), "{attaches:?}");
    assert_eq!(
        listed(&hub, SessionArchiveFilter::Only).await,
        vec![SESSION]
    );
}

#[tokio::test]
async fn prompting_a_closed_session_resumes_it() {
    let (hydra, hub) = connected("cold").await;
    open(&hub).await;

    hub.prompt(PromptRequest::text(SESSION, "again"))
        .await
        .expect("accepted");

    let attaches = hydra.attaches();
    assert_eq!(attaches.len(), 2, "{attaches:?}");
    assert!(!readonly(&attaches[1]), "{attaches:?}");
    assert_eq!(attaches[1]["historyPolicy"], "after_message");
    assert_eq!(
        listed(&hub, SessionArchiveFilter::Exclude).await,
        vec![SESSION]
    );
}

#[tokio::test]
async fn a_session_closed_after_opening_is_attached_again_before_its_next_prompt() {
    let (hydra, hub) = connected("warm").await;
    open(&hub).await;

    hub.archive(params::<ArchiveSessionRequest>(SESSION))
        .await
        .expect("closes");
    hub.prompt(PromptRequest::text(SESSION, "again"))
        .await
        .expect("accepted");

    let attaches = hydra.attaches();
    assert_eq!(attaches.len(), 2, "{attaches:?}");
    assert!(!readonly(&attaches[1]), "{attaches:?}");
}

#[tokio::test]
async fn resuming_an_archived_session_is_refused_and_leaves_it_archived() {
    let (hydra, hub) = connected("cold").await;

    let refused = hub
        .resume(params::<ResumeSessionRequest>(SESSION))
        .await
        .expect_err("refused");

    assert_eq!(refused.reason(), Some("sessionArchived"));
    assert_eq!(
        listed(&hub, SessionArchiveFilter::Only).await,
        vec![SESSION]
    );
    assert!(readonly(&hydra.attaches()[0]), "no agent is started");
}

#[tokio::test]
async fn unarchiving_a_closed_session_returns_it_to_the_active_list_without_starting_it() {
    let (hydra, hub) = connected("cold").await;

    hub.unarchive(params::<UnarchiveSessionRequest>(SESSION))
        .await
        .expect("unarchives");

    assert_eq!(
        listed(&hub, SessionArchiveFilter::Exclude).await,
        vec![SESSION]
    );
    assert!(readonly(&hydra.attaches()[0]));
}

#[tokio::test]
async fn closing_or_deleting_a_session_hydra_does_not_hold_is_answered() {
    let (hydra, hub) = connected("warm").await;
    let mut events = hub.events();

    let closed = hub
        .close(params::<CloseSessionRequest>("hydra_session_missing"))
        .await;
    hydra.refuse_next_delete(-32001, "Session hydra_session_missing not found");
    let deleted = hub
        .delete(params::<DeleteSessionRequest>("hydra_session_missing"))
        .await;

    assert_eq!(closed, Ok(json!({})));
    assert_eq!(deleted, Ok(json!({})));
    assert!(events.try_recv().is_err(), "nothing was there to announce");
}

#[tokio::test]
async fn deleting_a_session_hydra_refuses_to_delete_is_refused() {
    let (hydra, hub) = connected("warm").await;
    hydra.refuse_next_delete(-32603, "delete refused");

    let refused = hub
        .delete(params::<DeleteSessionRequest>(SESSION))
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::AGENT_UNAVAILABLE);
    assert_eq!(
        listed(&hub, SessionArchiveFilter::Include).await,
        vec![SESSION]
    );
}

#[tokio::test]
async fn archiving_a_session_hydra_does_not_hold_is_an_unknown_session() {
    let (_hydra, hub) = connected("warm").await;

    let refused = hub
        .archive(params::<ArchiveSessionRequest>("hydra_session_missing"))
        .await
        .expect_err("refused");

    assert_eq!(refused, RpcError::unknown_session("hydra_session_missing"));
}

#[tokio::test]
async fn a_deleted_session_is_gone_and_announced() {
    let (hydra, hub) = connected("cold").await;
    let mut events = hub.events();

    hub.delete(params::<DeleteSessionRequest>(SESSION))
        .await
        .expect("deletes");

    assert_eq!(hydra.deletes(), vec![json!({"sessionId": SESSION})]);
    assert_eq!(deleted(&mut events).await, SESSION);
    assert_eq!(listed(&hub, SessionArchiveFilter::Include).await, NONE);
}

fn upload(hub: &Hub) -> Value {
    let link = hub
        .upload(serde_json::from_value(json!({"sessionId": SESSION, "name": "a.png", "mimeType": "image/png", "data": "iVBORw=="})).expect("params"))
        .expect("uploaded");
    json!({"sessionId": SESSION, "prompt": [link]})
}

#[tokio::test]
async fn an_upload_does_not_wake_a_closed_session() {
    let (hydra, hub) = connected("cold").await;

    upload(&hub);

    assert_eq!(hydra.attaches(), Vec::<Value>::new());
}

#[tokio::test]
async fn closing_drops_the_sessions_uploads() {
    let (hydra, hub) = connected("warm").await;
    open(&hub).await;
    let prompt = upload(&hub);

    hub.archive(params::<ArchiveSessionRequest>(SESSION))
        .await
        .expect("closes");
    let refused = hub
        .prompt(serde_json::from_value(prompt).expect("params"))
        .await
        .expect_err("no longer held");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
    assert_eq!(hydra.prompts(), Vec::<Value>::new());
}

#[tokio::test]
async fn deleting_drops_the_sessions_uploads() {
    let (hydra, hub) = connected("warm").await;
    open(&hub).await;
    let prompt = upload(&hub);

    hub.delete(params::<DeleteSessionRequest>(SESSION))
        .await
        .expect("deletes");
    let refused = hub
        .prompt(serde_json::from_value(prompt).expect("params"))
        .await
        .expect_err("no longer held");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
    assert_eq!(hydra.prompts(), Vec::<Value>::new());
}

const UPDATED_AT_MS: u64 = 1_792_173_683_000;

type Reports = Arc<Mutex<Vec<Value>>>;

async fn archived(status: &str, record: Option<Value>) -> (FakeHydra, Arc<Hub>, Reports) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.put_row(row(status));
    let reports = Reports::default();
    let heard = Arc::clone(&reports);
    let archive = Archived {
        record: record.map(|record| record.to_string()),
        changed: Arc::new(move |record: String| {
            let record = serde_json::from_str(&record).expect("a json record");
            heard.lock().expect("unpoisoned").push(record);
        }),
    };
    let hub = Hub::connect_archived(&hydra.url, TOKEN, Liveness::default(), Some(archive))
        .await
        .expect("connects");
    (hydra, hub, reports)
}

fn last_report(reports: &Reports) -> Value {
    reports
        .lock()
        .expect("unpoisoned")
        .last()
        .cloned()
        .expect("a reported record")
}

async fn archived_at(hub: &Hub) -> Option<u64> {
    let listed = hub
        .list_sessions(ListSessionsRequest::default().archived(SessionArchiveFilter::Include))
        .await
        .expect("lists");
    let listed: ListSessionsResponse =
        serde_json::from_value(listed).expect("a session/list result");
    listed
        .sessions
        .into_iter()
        .find(|row| row.id == SESSION)?
        .uniji
        .archived_at
}

async fn close(hub: &Hub) {
    hub.archive(params::<ArchiveSessionRequest>(SESSION))
        .await
        .expect("closes");
}

#[tokio::test]
async fn closing_records_the_close_time_and_reports_it() {
    let (_hydra, hub, reports) = archived("warm", None).await;
    open(&hub).await;

    close(&hub).await;

    let at = archived_at(&hub).await.expect("closed");
    assert_eq!(
        last_report(&reports)["sessions"][SESSION],
        json!({"at": at, "closed": true})
    );
}

#[tokio::test]
async fn hydra_activity_after_the_close_lists_it_open_again() {
    let (hydra, hub, reports) = archived("warm", None).await;
    open(&hub).await;
    close(&hub).await;
    let at = archived_at(&hub).await.expect("closed");

    let mut resumed = row("cold");
    resumed["lastTurnEndedAt"] = json!(at + 60_000);
    hydra.put_row(resumed);
    hub.poll_sessions().await.expect("polled");

    assert_eq!(
        listed(&hub, SessionArchiveFilter::Exclude).await,
        vec![SESSION]
    );
    assert_eq!(
        last_report(&reports)["sessions"][SESSION].get("closed"),
        None
    );
}

#[tokio::test]
async fn a_close_absorbs_hydras_own_close_activity() {
    let (hydra, hub, _reports) = archived("warm", None).await;
    let mut ahead = row("warm");
    ahead["updatedAt"] = json!("2030-01-01T00:00:00.000Z");
    hydra.put_row(ahead);
    hub.poll_sessions().await.expect("polled");
    open(&hub).await;

    close(&hub).await;
    hub.poll_sessions().await.expect("polled");

    assert_eq!(
        listed(&hub, SessionArchiveFilter::Only).await,
        vec![SESSION]
    );
}

#[tokio::test]
async fn opening_an_asleep_session_reads_it_without_resurrecting_it() {
    let (hydra, hub, _reports) = archived("warm", None).await;
    hydra.put_row(row("cold"));
    hub.poll_sessions().await.expect("polled");

    let opened = open(&hub).await;

    assert_eq!(opened["state"], "_sh.uniji/asleep");
    let attaches = hydra.attaches();
    assert_eq!(attaches.len(), 1, "{attaches:?}");
    assert!(readonly(&attaches[0]), "{attaches:?}");
    assert_eq!(
        listed(&hub, SessionArchiveFilter::Exclude).await,
        vec![SESSION]
    );
}

#[tokio::test]
async fn a_record_given_at_connect_closes_a_warm_row() {
    let record = json!({"sessions": {SESSION: {"at": UPDATED_AT_MS + 1_000, "closed": true}}});

    let (_hydra, hub, _reports) = archived("warm", Some(record)).await;

    assert_eq!(
        listed(&hub, SessionArchiveFilter::Only).await,
        vec![SESSION]
    );
}

#[tokio::test]
async fn an_arrived_record_reopens_and_a_malformed_one_is_ignored() {
    let (_hydra, hub, _reports) = archived("cold", None).await;

    hub.archive_arrived("not a record").await;
    assert_eq!(
        listed(&hub, SessionArchiveFilter::Only).await,
        vec![SESSION]
    );

    hub.archive_arrived(&json!({"sessions": {SESSION: {"at": 1}}}).to_string())
        .await;
    assert_eq!(
        listed(&hub, SessionArchiveFilter::Exclude).await,
        vec![SESSION]
    );
}

#[tokio::test]
async fn deleting_drops_the_sessions_record() {
    let (_hydra, hub, reports) = archived("warm", None).await;

    hub.delete(params::<DeleteSessionRequest>(SESSION))
        .await
        .expect("deletes");

    assert_eq!(last_report(&reports), json!({"sessions": {}}));
}

#[tokio::test]
async fn closing_an_opened_asleep_session_archives_it() {
    let (hydra, hub, _reports) = archived("warm", None).await;
    hydra.put_row(row("cold"));
    hub.poll_sessions().await.expect("polled");
    open(&hub).await;

    close(&hub).await;

    assert_eq!(
        listed(&hub, SessionArchiveFilter::Only).await,
        vec![SESSION]
    );
    assert_eq!(hydra.closes(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_record_of_a_session_hydra_no_longer_holds_is_dropped_at_connect() {
    let record = json!({"sessions": {"gone": {"at": 1, "closed": true}}});

    let (_hydra, _hub, reports) = archived("warm", Some(record)).await;

    assert_eq!(last_report(&reports)["sessions"].get("gone"), None);
}

#[tokio::test]
async fn resuming_a_session_hydra_does_not_hold_records_nothing() {
    let (_hydra, hub, reports) = archived("cold", None).await;

    let _ = hub
        .resume(params::<ResumeSessionRequest>("hydra_session_missing"))
        .await;

    assert!(reports.lock().expect("unpoisoned").is_empty());
}

#[tokio::test]
async fn an_open_reads_its_snapshot_under_the_hold() {
    let (_hydra, hub) = connected("live").await;
    let (hold, _holds) = SnapshotHold::new();
    let request = OpenSessionRequest {
        session_id: SESSION.to_string(),
        limit: None,
    };
    hub.open_session(request, &hold).await.expect("opens");
    assert!(hold.is_held());
}
