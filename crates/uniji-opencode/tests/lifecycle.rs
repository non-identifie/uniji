//! Renaming, closing, resuming and deleting a session, against the fake server's `PATCH` and `DELETE`.

use std::time::Duration;
use uniji_protocol::initialize::AgentCapabilitiesExt;

use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_opencode::Hub;
use uniji_opencode::testing::FakeOpenCode;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::method;
use uniji_protocol::session::{
    ArchiveSessionRequest, CloseSessionRequest, DeleteSessionRequest, ListSessionsRequest,
    ListSessionsResponse, OpenSessionRequest, OpenSessionResponse, ResumeSessionRequest,
    SessionInfo, SessionState, SetSessionTitleRequest,
};
use uniji_server::backend::{Backend, Emitted};
use uniji_server::snapshot::SnapshotHold;

use crate::common::connected;

const SESSION: &str = "ses_01JCAAAAAAAAAAAAAAAAAAAAAA";
const CHILD: &str = "ses_01JCBBBBBBBBBBBBBBBBBBBBBB";
const ARCHIVED: &str = "ses_01JCDDDDDDDDDDDDDDDDDDDDDD";

async fn listed(hub: &Hub) -> Vec<SessionInfo> {
    let reply: Value = hub
        .list_sessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        )
        .await
        .expect("listed");
    serde_json::from_value::<ListSessionsResponse>(reply)
        .expect("a sessions result")
        .sessions
}

async fn row(hub: &Hub, id: &str) -> Option<SessionInfo> {
    listed(hub)
        .await
        .into_iter()
        .find(|session| session.id == id)
}

async fn opened(hub: &Hub, id: &str) -> OpenSessionResponse {
    let reply = hub
        .open_session(
            OpenSessionRequest {
                session_id: id.into(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opened");
    serde_json::from_value(reply).expect("an opened session")
}

async fn next_list_event(events: &mut broadcast::Receiver<Emitted>) -> Emitted {
    loop {
        let emitted = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("an event within 5s")
            .expect("an open channel");
        if matches!(
            emitted.0,
            Event::SessionChanged(_) | Event::SessionDeleted(_)
        ) {
            return emitted;
        }
    }
}

async fn next_changed(events: &mut broadcast::Receiver<Emitted>) -> SessionInfo {
    let (event, _) = next_list_event(events).await;
    let Event::SessionChanged(changed) = event else {
        panic!("not a changed row");
    };
    changed.session
}

async fn streaming(fake: &FakeOpenCode) {
    for _ in 0..200 {
        if fake.event_streams() == 1 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for the event stream");
}

fn row_reads(fake: &FakeOpenCode) -> usize {
    fake.targets()
        .iter()
        .filter(|target| target.starts_with("/api/session/"))
        .count()
}

fn rename(id: &str, title: &str) -> SetSessionTitleRequest {
    SetSessionTitleRequest::new(id, title)
}

#[tokio::test]
async fn a_rename_sets_the_trimmed_title_and_publishes_the_row() {
    let (fake, hub) = connected().await;
    let mut events = hub.events();

    hub.rename(rename(SESSION, "  Fix the lexer  "))
        .await
        .expect("renamed");

    assert_eq!(
        fake.updates(),
        [(SESSION.to_string(), json!({"title": "Fix the lexer"}))]
    );
    assert_eq!(
        row(&hub, SESSION).await.expect("listed").title,
        "Fix the lexer"
    );
    let (event, seq) = next_list_event(&mut events).await;
    let Event::SessionChanged(changed) = event else {
        panic!("not a changed row");
    };
    assert_eq!(changed.session.title, "Fix the lexer");
    assert_eq!(seq, Some(1));
}

#[tokio::test]
async fn a_refused_title_sends_nothing() {
    let (fake, hub) = connected().await;

    let empty = hub.rename(rename(SESSION, "   ")).await.expect_err("empty");
    let long = hub
        .rename(rename(SESSION, &"x".repeat(201)))
        .await
        .expect_err("too long");

    assert_eq!(empty.code, error_code::INVALID_PARAMS);
    assert_eq!(long.code, error_code::INVALID_PARAMS);
    assert_eq!(fake.updates(), []);
}

#[tokio::test]
async fn a_generated_title_leaves_a_persons_title() {
    let (fake, hub) = connected().await;

    hub.rename(uniji_protocol::session::generated_title(rename(
        SESSION, "Before",
    )))
    .await
    .expect("a generated title over none is stored");
    hub.rename(rename(SESSION, "Mine")).await.expect("renamed");
    let answer = hub
        .rename(uniji_protocol::session::generated_title(rename(
            SESSION, "After",
        )))
        .await
        .expect("answered");

    assert_eq!(answer, json!({"title": "Mine"}));
    assert_eq!(
        fake.updates(),
        [
            (SESSION.to_string(), json!({"title": "Before"})),
            (SESSION.to_string(), json!({"title": "Mine"})),
        ]
    );
}

#[tokio::test]
async fn renaming_an_unknown_session_is_refused() {
    let (_fake, hub) = connected().await;

    let error = hub
        .rename(rename("ses_none", "Anything"))
        .await
        .expect_err("unknown");

    assert_eq!(error, RpcError::unknown_session("ses_none"));
}

#[tokio::test]
async fn another_clients_rename_shows_on_the_next_list() {
    let (fake, hub) = connected().await;

    fake.retitle(SESSION, "Renamed in OpenCode");

    assert_eq!(
        row(&hub, SESSION).await.expect("listed").title,
        "Renamed in OpenCode"
    );
}

/// `OpenCode` names a session itself once its first turn gives it something to name, and sends
/// the title as `session.renamed`. A listed session nobody holds open takes it from the event, so
/// the row moves with no request.
#[tokio::test]
async fn opencodes_own_title_pushes_a_listed_sessions_row() {
    let (fake, hub) = connected().await;
    streaming(&fake).await;
    listed(&hub).await;
    let mut events = hub.events();
    let reads = row_reads(&fake);

    fake.retitle(SESSION, "Greeting");
    fake.emit(
        "session.renamed",
        json!({"sessionID": SESSION, "title": "Greeting"}),
    );

    let changed = next_changed(&mut events).await;
    assert_eq!(changed.id, SESSION);
    assert_eq!(changed.title, "Greeting");
    assert_eq!(row_reads(&fake), reads);
}

/// A held session's row is re-read instead, since the hub has its full standing to report.
#[tokio::test]
async fn opencodes_own_title_pushes_a_held_sessions_row() {
    let (fake, hub) = connected().await;
    streaming(&fake).await;
    opened(&hub, SESSION).await;
    let mut events = hub.events();

    fake.retitle(SESSION, "Greeting");
    fake.emit(
        "session.renamed",
        json!({"sessionID": SESSION, "title": "Greeting"}),
    );

    let changed = next_changed(&mut events).await;
    assert_eq!(changed.id, SESSION);
    assert_eq!(changed.title, "Greeting");
    assert_eq!(*changed.status(), SessionState::Idle);
}

/// As for every other event, a session no listing has shown and nobody holds publishes nothing.
#[tokio::test]
async fn a_rename_of_a_session_no_listing_has_shown_publishes_nothing() {
    let (fake, hub) = connected().await;
    streaming(&fake).await;
    let mut events = hub.events();

    fake.emit(
        "session.renamed",
        json!({"sessionID": SESSION, "title": "Greeting"}),
    );

    let heard = tokio::time::timeout(Duration::from_millis(300), events.recv()).await;
    assert!(heard.is_err(), "an event was published: {heard:?}");
}

#[tokio::test]
async fn closing_an_unheld_session_changes_nothing() {
    let (_fake, hub) = connected().await;
    let before = row(&hub, SESSION).await.expect("listed").status().clone();

    let closed =
        uniji_server::backend::Backend::close(&*hub, CloseSessionRequest::new(SESSION)).await;

    assert_eq!(closed.expect("answered"), json!({}));
    assert_eq!(*row(&hub, SESSION).await.expect("listed").status(), before);
    assert_eq!(before, uniji_protocol::session::SessionState::Asleep);
}

#[tokio::test]
async fn archiving_files_the_session_and_lists_it_closed() {
    let (fake, hub) = connected().await;
    let mut events = hub.events();

    hub.archive(ArchiveSessionRequest::new(SESSION))
        .await
        .expect("closed");

    assert_eq!(
        fake.updates(),
        [(SESSION.to_string(), json!({"archived": true}))]
    );
    let closed = row(&hub, SESSION).await.expect("still listed");
    assert!(closed.uniji.archived_at.is_some());
    assert_eq!(closed.archived, Some(true));
    let (event, _) = next_list_event(&mut events).await;
    let Event::SessionChanged(changed) = event else {
        panic!("not a changed row");
    };
    assert!(changed.session.uniji.archived_at.is_some());
    assert_eq!(*changed.session.status(), SessionState::Asleep);
}

#[tokio::test]
async fn archiving_a_session_with_a_running_turn_interrupts_it_and_releases_it() {
    let (fake, hub) = connected().await;
    hub.set_reconnect_delay(Duration::from_millis(20));
    opened(&hub, SESSION).await;
    wait_for(|| fake.event_streams() == 1).await;
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    wait_for_running(&hub).await;

    hub.archive(ArchiveSessionRequest::new(SESSION))
        .await
        .expect("closed");

    assert_eq!(fake.interrupts(), [SESSION.to_string()]);
    let reopened = opened(&hub, SESSION).await;
    assert_eq!(reopened.state, uniji_protocol::session::SessionState::Idle);
}

async fn wait_for_status(hub: &Hub, id: &str, status: SessionState) {
    for _ in 0..200 {
        if row(hub, id).await.map(|session| session.status().clone()) == Some(status.clone()) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {status:?}");
}

/// Closing or deleting a session nobody opened must still drop its tracked `running` mark and
/// pending requests — otherwise an archived or deleted session keeps reading `running` or
/// `requires_action` forever, since nothing else ever clears bookkeeping that was never folded
/// into a transcript.
#[tokio::test]
async fn archiving_an_unheld_session_clears_its_tracked_running_mark() {
    let (fake, hub) = connected().await;
    wait_for(|| fake.event_streams() == 1).await;
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    wait_for_status(&hub, SESSION, SessionState::Running).await;

    hub.archive(ArchiveSessionRequest::new(SESSION))
        .await
        .expect("closed");

    wait_for_status(&hub, SESSION, SessionState::Asleep).await;
    assert_eq!(fake.interrupts(), [SESSION.to_string()]);
}

#[tokio::test]
async fn a_session_reopened_after_a_close_numbers_above_what_it_had_sent() {
    let (fake, hub) = connected().await;
    fake.set_messages(
        SESSION,
        vec![json!({"id": "msg_u", "type": "user", "text": "Hello", "time": {"created": 1}})],
    );
    let before = opened(&hub, SESSION).await;
    assert!(before.seq > 0);

    hub.archive(ArchiveSessionRequest::new(SESSION))
        .await
        .expect("closed");
    let after = opened(&hub, SESSION).await;

    assert!(after.seq > before.seq, "{} after {}", after.seq, before.seq);
    let ids = |opened: &OpenSessionResponse| -> Vec<_> {
        opened.transcript.iter().map(|entry| entry.id).collect()
    };
    assert!(ids(&after).iter().all(|id| !ids(&before).contains(id)));
    assert_eq!(after.transcript.len(), before.transcript.len());
}

async fn refused(hub: &Hub, session_id: &str) -> Vec<RpcError> {
    let mut refusals = Vec::new();
    for (verb, mut params) in [
        (method::TOOL_CALL_CANCEL, json!({"toolCallId": "call"})),
        (method::TERMINAL_CANCEL, json!({"terminalId": "term"})),
        (method::SESSION_OPTIONS, json!({})),
    ] {
        params["sessionId"] = json!(session_id);
        let dispatched = uniji_server::serve::dispatch(hub, &(), verb, params);
        let reply = Box::pin(dispatched).await;
        refusals.push(reply.expect_err(verb));
    }
    refusals
}

#[tokio::test]
async fn a_cancel_or_options_naming_an_unlisted_session_is_unknown_session() {
    let (_fake, hub) = connected().await;

    assert_eq!(
        refused(&hub, "ses_none").await,
        vec![RpcError::unknown_session("ses_none"); 3]
    );
}

#[tokio::test]
async fn a_cancel_or_options_naming_a_subagents_session_is_unknown_session() {
    let (_fake, hub) = connected().await;

    assert_eq!(
        refused(&hub, CHILD).await,
        vec![RpcError::unknown_session(CHILD); 3]
    );
}

#[tokio::test]
async fn a_cancel_or_options_naming_a_listed_session_is_invalid_params() {
    let (_fake, hub) = connected().await;

    for error in refused(&hub, SESSION).await {
        assert_eq!(error.code, error_code::INVALID_PARAMS, "{error:?}");
    }
}

#[tokio::test]
async fn closing_an_unknown_session_is_answered() {
    let (_fake, hub) = connected().await;

    let closed = hub.close(CloseSessionRequest::new("ses_none")).await;

    assert_eq!(closed, Ok(json!({})));
}

#[tokio::test]
async fn resuming_unarchives_the_session_and_answers_its_options() {
    let (fake, hub) = connected().await;
    let mut events = hub.events();

    hub.resume(ResumeSessionRequest {
        system_prompt: None,
        mcp_servers: None,
        additional_directories: None,
        session_id: ARCHIVED.into(),
        replay_from: None,
        config_options: Vec::new(),
    })
    .await
    .expect("resumed");

    assert_eq!(
        fake.updates(),
        [(ARCHIVED.to_string(), json!({"archived": false}))]
    );
    let active = row(&hub, ARCHIVED).await.expect("listed");
    assert_eq!(active.uniji.archived_at, None);
    assert_eq!(active.archived, Some(false));
    let (event, _) = next_list_event(&mut events).await;
    let Event::SessionChanged(changed) = event else {
        panic!("not a changed row");
    };
    assert_eq!(*changed.session.status(), SessionState::Idle);
}

#[tokio::test]
async fn unarchiving_is_a_resume() {
    let (fake, hub) = connected().await;

    Backend::unarchive(
        hub.as_ref(),
        uniji_protocol::session::UnarchiveSessionRequest::new(ARCHIVED),
    )
    .await
    .expect("unarchived");

    assert_eq!(
        fake.updates(),
        [(ARCHIVED.to_string(), json!({"archived": false}))]
    );
}

#[tokio::test]
async fn deleting_removes_the_session_and_announces_it() {
    let (fake, hub) = connected().await;
    let mut events = hub.events();

    hub.delete(DeleteSessionRequest::new(SESSION))
        .await
        .expect("deleted");

    assert_eq!(fake.deletions(), [SESSION.to_string()]);
    assert!(row(&hub, SESSION).await.is_none());
    let (event, _) = next_list_event(&mut events).await;
    let Event::SessionDeleted(deleted) = event else {
        panic!("not a deleted session");
    };
    assert_eq!(deleted.session_id.as_str(), SESSION);
}

#[tokio::test]
async fn a_rename_racing_a_delete_never_publishes_the_row_after_the_deletion() {
    let (_fake, hub) = connected().await;
    let mut events = hub.events();

    let (renamed, deleted) = tokio::join!(
        hub.rename(rename(SESSION, "Late")),
        hub.delete(DeleteSessionRequest::new(SESSION))
    );

    deleted.expect("deleted");
    assert!(renamed.is_ok() || renamed.is_err_and(|e| e == RpcError::unknown_session(SESSION)));
    let mut last = None;
    while let Ok(emitted) = events.try_recv() {
        last = Some(emitted.0);
    }
    assert!(matches!(last, Some(Event::SessionDeleted(_))));
}

#[tokio::test]
async fn deleting_a_session_already_gone_answers_empty() {
    let (_fake, hub) = connected().await;

    let reply = hub
        .delete(DeleteSessionRequest::new("ses_none"))
        .await
        .expect("answered");

    assert_eq!(reply, json!({}));
}

#[tokio::test]
async fn a_list_after_a_push_carries_the_pushed_sequence() {
    let (_fake, hub) = connected().await;
    hub.rename(rename(SESSION, "One")).await.expect("renamed");
    hub.rename(rename(SESSION, "Two")).await.expect("renamed");

    let reply: Value = hub
        .list_sessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        )
        .await
        .expect("listed");

    assert_eq!(reply["_meta"]["sh.uniji/sessionList"]["seq"], 2);
}

#[tokio::test]
async fn delete_and_archive_are_advertised() {
    let (_fake, hub) = connected().await;

    let session = hub.capabilities().session_capabilities();

    assert!(session.delete.is_some());
    assert!(session.archive.is_some());
}

async fn wait_for(ready: impl Fn() -> bool) {
    for _ in 0..200 {
        if ready() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out");
}

async fn wait_for_running(hub: &Hub) {
    for _ in 0..200 {
        if opened(hub, SESSION).await.state.has_turn() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for the turn to run");
}
