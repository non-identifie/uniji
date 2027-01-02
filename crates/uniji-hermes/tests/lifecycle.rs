//! Creating, renaming, closing and deleting Hermes sessions, against the recorded tape.

use crate::common;

use insta::assert_json_snapshot;
use serde_json::{Value, json};
use uniji_hermes::Hub;
use uniji_hermes::testing::FakeHermes;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::method;
use uniji_protocol::session::{
    ArchiveSessionRequest, CloseSessionRequest, DeleteSessionRequest, NewSessionRequest,
    NewSessionResponse, NewWorktree, OpenSessionResponse, ResumeSessionRequest, SessionInfo,
    SetSessionTitleRequest, UnarchiveSessionRequest,
};
use uniji_server::backend::Backend;

use common::{
    TAPE, connected, interruptible, listed, methods, opened, prompt, runtime, sent, session, until,
    until_tool_call, until_turn_end,
};

const DRAFT_RUNTIME: &str = "d4a7f00d";
const DRAFT: &str = "20260101_010000_44cb8d";

fn taped_rows_without(id: &str) -> Value {
    let rows: Vec<Value> = TAPE
        .lines()
        .skip(1)
        .map(|line| serde_json::from_str::<Value>(line).expect("tape line"))
        .find_map(|line| line["frame"]["result"]["sessions"].as_array().cloned())
        .expect("a session.list result")
        .into_iter()
        .filter(|row| row["id"] != id)
        .collect();
    json!({"sessions": rows})
}

fn created(cwd: &str) -> Value {
    json!({
        "session_id": DRAFT_RUNTIME, "stored_session_id": DRAFT, "message_count": 0,
        "messages": [], "info": {"cwd": cwd, "lazy": true}
    })
}

fn close_params() -> ArchiveSessionRequest {
    ArchiveSessionRequest::new(session())
}

fn delete_params(id: &str) -> DeleteSessionRequest {
    DeleteSessionRequest::new(id.to_string())
}

fn changed_row(event: &Event, id: &str) -> Option<SessionInfo> {
    match event {
        Event::SessionChanged(changed) if changed.session.id == id => Some(changed.session.clone()),
        _ => None,
    }
}

#[tokio::test]
async fn closing_a_held_session_archives_and_closes_its_runtime() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    opened(&hub).await;
    fake.answer_next("session.archive", Ok(json!({"archived": true})));
    fake.answer_next("session.close", Ok(json!({"closed": true})));
    let mut events = hub.events();

    hub.archive(close_params()).await.expect("closed");

    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(sent(&fake, "session.archive"));
    assert_eq!(
        sent(&fake, "session.close"),
        [json!({"session_id": runtime()})]
    );
    let row = until(&mut events, |event| changed_row(event, &session())).await;
    assert!(row.uniji.archived_at.is_some());
    assert_eq!(*row.status(), uniji_protocol::session::SessionState::Asleep);
}

#[tokio::test]
async fn unarchiving_clears_hermes_archive_flag_and_returns_the_row() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.answer_next("session.archive", Ok(json!({"archived": false})));
    let mut events = hub.events();

    hub.unarchive(UnarchiveSessionRequest::new(session()))
        .await
        .expect("unarchived");

    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(sent(&fake, "session.archive"));
    let row = until(&mut events, |event| changed_row(event, &session())).await;
    assert_eq!(row.uniji.archived_at, None);
    assert_eq!(row.archived, Some(false));
}

#[tokio::test]
async fn a_closed_session_leaves_the_list_and_a_refresh_does_not_bring_it_back() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    opened(&hub).await;
    fake.answer_next("session.archive", Ok(json!({"archived": true})));
    fake.answer_next("session.close", Ok(json!({"closed": true})));
    hub.archive(close_params()).await.expect("closed");
    let mut events = hub.events();

    fake.answer_next("session.list", Ok(taped_rows_without(&session())));
    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "sessions.changed", "payload": {}
    }}));
    common::seen(&fake, "session.list", 2).await;
    fake.answer_next("session.list", Ok(taped_rows_without(&session())));
    let ids: Vec<String> = listed(&hub).await.into_iter().map(|row| row.id).collect();

    assert!(!ids.contains(&session()));
    while let Ok((event, _)) = events.try_recv() {
        assert!(changed_row(&event, &session()).is_none(), "{event:?}");
    }
}

fn stored_row(archived: bool) -> Value {
    json!({"id": session(), "archived": archived, "message_count": 2})
}

/// Every `session.list` from now on answers `rows`, a relist the tape itself prompts included.
fn lists_from_now_on(fake: &FakeHermes, rows: &Value) {
    let asked = json!({"dir": "out", "frame": {"id": "l", "method": "session.list"}});
    let answered = json!({"dir": "in", "frame": {"jsonrpc": "2.0", "id": "l", "result": rows}});
    fake.play(&format!("{{}}\n{asked}\n{answered}\n"));
    fake.skip("session.list", usize::MAX);
}

/// Hermes lists every session but the recorded one, and says its list moved.
fn leaves_hermes_list(fake: &FakeHermes) {
    fake.answer_next("session.list", Ok(taped_rows_without(&session())));
    fake.push(common::event_frame("sessions.changed", &json!({}), 1));
}

/// Relists `rows` until one relist is over, and answers every event the recorded session got.
async fn told_by_the_next_relist(
    fake: &FakeHermes,
    events: &mut tokio::sync::broadcast::Receiver<uniji_server::backend::Emitted>,
    rows: Value,
) -> Vec<Event> {
    let mut told = Vec::new();
    // The second marker is published by a relist that waited for the whole of the first.
    for marker in ["marker-1", "marker-2"] {
        let mut rows = rows.clone();
        let added = json!({"id": marker, "title": "Marker", "message_count": 2});
        rows["sessions"].as_array_mut().expect("rows").push(added);
        fake.answer_next("session.list", Ok(rows));
        fake.push(common::event_frame("sessions.changed", &json!({}), 2));
        until(events, |event| {
            let deleted =
                matches!(event, Event::SessionDeleted(gone) if gone.session_id == session());
            if deleted || changed_row(event, &session()).is_some() {
                told.push(event.clone());
            }
            changed_row(event, marker)
        })
        .await;
    }
    told
}

#[tokio::test]
async fn a_session_archived_by_another_client_is_published_archived_once() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.session_row(stored_row(true));
    let mut events = hub.events();

    leaves_hermes_list(&fake);

    let row = until(&mut events, |event| changed_row(event, &session())).await;
    assert!(row.uniji.archived_at.is_some());
    assert_eq!(row.archived, Some(true));
    assert_eq!(
        told_by_the_next_relist(&fake, &mut events, taped_rows_without(&session())).await,
        Vec::<Event>::new()
    );
}

#[tokio::test]
async fn a_session_archived_by_another_client_is_published_by_a_list_read_before_the_relist() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.session_row(stored_row(true));
    let mut events = hub.events();
    fake.answer_next("session.list", Ok(taped_rows_without(&session())));

    listed(&hub).await;

    let row = until(&mut events, |event| changed_row(event, &session())).await;
    assert!(row.uniji.archived_at.is_some());
}

#[tokio::test]
async fn a_session_unarchived_while_hermes_is_asked_about_it_stays_listed() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.session_row(stored_row(true));
    fake.hold_row_reads(true);
    let mut events = hub.events();
    leaves_hermes_list(&fake);
    tokio::time::timeout(common::HANG_GUARD, async {
        while !fake.row_reads().contains(&session()) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("Hermes is asked");
    fake.answer_next("session.archive", Ok(json!({"archived": false})));
    hub.unarchive(UnarchiveSessionRequest::new(session()))
        .await
        .expect("unarchived");

    fake.hold_row_reads(false);

    let told = told_by_the_next_relist(&fake, &mut events, taped_rows_without("none")).await;
    assert!(
        told.iter().all(|event| changed_row(event, &session())
            .is_some_and(|row| row.uniji.archived_at.is_none())),
        "{told:?}"
    );
}

#[tokio::test]
async fn a_resume_of_a_held_session_another_client_archived_is_refused_as_archived() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    opened(&hub).await;
    fake.session_row(stored_row(true));
    let mut events = hub.events();
    lists_from_now_on(&fake, &taped_rows_without(&session()));
    fake.push(common::event_frame("sessions.changed", &json!({}), 1));
    until(&mut events, |event| {
        changed_row(event, &session()).filter(|row| row.uniji.archived_at.is_some())
    })
    .await;

    let refused = hub
        .resume(ResumeSessionRequest::of(session()))
        .await
        .expect_err("refused");

    assert_eq!(refused.reason(), Some("sessionArchived"));
    assert_eq!(sent(&fake, "session.archive"), Vec::<Value>::new());
}

#[tokio::test]
async fn a_session_deleted_by_another_client_is_published_deleted() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    let mut events = hub.events();

    leaves_hermes_list(&fake);

    let gone = until(&mut events, |event| match event {
        Event::SessionDeleted(gone) => Some(gone.session_id.clone()),
        _ => None,
    })
    .await;
    assert_eq!(gone, session());
}

#[tokio::test]
async fn a_session_hermes_leaves_out_but_still_has_is_not_published_gone() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.session_row(stored_row(false));
    let mut events = hub.events();

    leaves_hermes_list(&fake);

    assert_eq!(
        told_by_the_next_relist(&fake, &mut events, taped_rows_without(&session())).await,
        Vec::<Event>::new()
    );
}

#[tokio::test]
async fn a_list_the_dashboard_did_not_complete_publishes_no_session_gone() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.session_row(stored_row(true));
    fake.refuse_list_rest(true);
    let mut events = hub.events();

    leaves_hermes_list(&fake);

    assert_eq!(
        told_by_the_next_relist(&fake, &mut events, taped_rows_without(&session())).await,
        Vec::<Event>::new()
    );
}

#[tokio::test]
async fn a_session_older_than_the_rows_the_dashboard_answers_is_not_asked_about() {
    let (fake, hub) = connected().await;
    fake.list_rest(vec![json!({"id": session(), "last_active": 1e9})]);
    listed(&hub).await;
    fake.session_row(stored_row(true));
    let newer =
        |nth: u32| json!({"id": format!("newer-{nth}"), "last_active": 4e9 + f64::from(nth)});
    fake.list_rest((0..200).map(newer).collect());
    let mut events = hub.events();

    leaves_hermes_list(&fake);

    assert_eq!(
        told_by_the_next_relist(&fake, &mut events, taped_rows_without(&session())).await,
        Vec::<Event>::new()
    );
}

#[tokio::test]
async fn closing_a_session_not_held_archives_its_stored_id_only() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.answer_next("session.archive", Ok(json!({"archived": true})));

    hub.archive(close_params()).await.expect("closed");

    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(sent(&fake, "session.archive"));
    assert_eq!(sent(&fake, "session.close"), Vec::<Value>::new());
}

#[tokio::test]
async fn closing_an_unknown_session_is_answered() {
    let (_fake, hub) = connected().await;

    let closed = Backend::close(hub.as_ref(), CloseSessionRequest::new("nope")).await;

    assert_eq!(closed, Ok(json!({})));
}

async fn refused(hub: &Hub, session_id: &str) -> Vec<RpcError> {
    let mut refusals = Vec::new();
    for (verb, mut params) in [
        (method::TOOL_CALL_CANCEL, json!({"toolCallId": "call"})),
        (method::TERMINAL_CANCEL, json!({"terminalId": "term"})),
        (method::SESSION_OPTIONS, json!({})),
    ] {
        params["sessionId"] = json!(session_id);
        let reply = uniji_server::serve::dispatch(hub, &(), verb, params).await;
        refusals.push(reply.expect_err(verb));
    }
    refusals
}

#[tokio::test]
async fn a_cancel_or_options_naming_an_unlisted_session_is_unknown_session() {
    let (fake, hub) = connected().await;

    assert_eq!(
        refused(&hub, "nope").await,
        vec![RpcError::unknown_session("nope"); 3]
    );
    assert_eq!(sent(&fake, "session.resume"), Vec::<Value>::new());
}

#[tokio::test]
async fn a_cancel_or_options_naming_a_listed_session_is_invalid_params() {
    let (fake, hub) = connected().await;

    for error in refused(&hub, &session()).await {
        assert_eq!(error.code, error_code::INVALID_PARAMS, "{error:?}");
    }
    assert_eq!(sent(&fake, "session.resume"), Vec::<Value>::new());
}

#[tokio::test]
async fn archiving_an_unknown_session_is_refused() {
    let (fake, hub) = connected().await;
    fake.answer_next("session.archive", Err((4001, "session not found")));

    let error = hub
        .archive(ArchiveSessionRequest::new("nope"))
        .await
        .expect_err("refused");

    assert_eq!(error, RpcError::unknown_session("nope"));
}

#[tokio::test]
async fn closing_mid_turn_interrupts_and_the_turn_ends_cancelled() {
    let (fake, hub) = interruptible(TAPE).await;
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    until_tool_call(&mut events).await;
    fake.answer_next("session.archive", Ok(json!({"archived": true})));
    fake.answer_next("session.close", Ok(json!({"closed": true})));

    hub.archive(close_params()).await.expect("closed");
    let ended = until_turn_end(&mut events).await;

    assert!(methods(&fake).contains(&"session.interrupt".to_string()));
    let stop = ended
        .iter()
        .find_map(|(event, _)| event.turn_end()?.stop_reason.clone());
    assert_eq!(stop.as_deref(), Some("cancelled"));
}

#[tokio::test]
async fn a_close_hermes_cannot_finish_still_archives() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    opened(&hub).await;
    fake.answer_next("session.archive", Ok(json!({"archived": true})));
    fake.answer_next("session.close", Err((5000, "teardown failed")));

    hub.archive(close_params()).await.expect("closed");
}

#[tokio::test]
async fn a_new_session_is_created_in_the_asked_directory_held_and_listed() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.answer_next("session.create", Ok(created("/tmp/work")));
    let mut events = hub.events();

    let reply = hub
        .new_session(NewSessionRequest {
            cwd: Some("/tmp/work".into()),
            ..NewSessionRequest::default()
        })
        .await
        .expect("created");
    let reply: NewSessionResponse = serde_json::from_value(reply).expect("a session/new result");

    assert_eq!(reply.session_id.to_string(), DRAFT);
    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(sent(&fake, "session.create"));
    until(&mut events, |event| changed_row(event, DRAFT)).await;
    let row = listed(&hub)
        .await
        .into_iter()
        .find(|row| row.id == DRAFT)
        .expect("the new session is listed");
    assert_eq!(*row.status(), uniji_protocol::session::SessionState::Idle);
    let opened: OpenSessionResponse =
        serde_json::from_value(common::open(&hub, DRAFT).await.expect("opens"))
            .expect("a session/open result");
    assert_eq!(opened.transcript.len(), 0);
    assert_eq!(sent(&fake, "session.resume"), Vec::<Value>::new());
}

#[tokio::test]
async fn a_new_session_without_a_directory_runs_where_hermes_chooses() {
    let (fake, hub) = connected().await;
    fake.answer_next("session.create", Ok(created("/Users/demo/project")));

    hub.new_session(NewSessionRequest::default())
        .await
        .expect("created");

    assert_eq!(sent(&fake, "session.create"), [json!({})]);
}

#[tokio::test]
async fn a_directory_hermes_does_not_run_in_is_refused_and_the_runtime_closed() {
    let (fake, hub) = connected().await;
    fake.answer_next("session.create", Ok(created("/Users/demo/project")));
    fake.answer_next("session.close", Ok(json!({"closed": true})));

    let error = hub
        .new_session(NewSessionRequest {
            cwd: Some("/tmp/missing".into()),
            ..NewSessionRequest::default()
        })
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(
        sent(&fake, "session.close"),
        [json!({"session_id": DRAFT_RUNTIME})]
    );
}

#[tokio::test]
async fn a_new_session_this_server_cannot_make_is_refused_before_hermes_is_asked() {
    let (fake, hub) = connected().await;
    fake.answer_next(
        "profiles.list",
        Ok(json!({"profiles": [{"name": "default", "is_default": true}]})),
    );
    let refused = [
        NewSessionRequest::default().with_adapter("claude".to_string()),
        NewSessionRequest::default().with_worktree(NewWorktree::default()),
        NewSessionRequest {
            cwd: Some("work".into()),
            ..NewSessionRequest::default()
        },
    ];

    for params in refused {
        let error = hub.new_session(params).await.expect_err("refused");
        assert_eq!(error.code, error_code::INVALID_PARAMS);
    }
    assert_eq!(sent(&fake, "session.create"), Vec::<Value>::new());
}

#[tokio::test]
async fn renaming_sets_the_trimmed_title_on_the_runtime_and_tells_subscribers() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.answer_next(
        "session.title",
        Ok(json!({"pending": false, "title": "Parser"})),
    );
    let mut events = hub.events();

    hub.rename(SetSessionTitleRequest::new(session(), "  Parser \n"))
        .await
        .expect("renamed");

    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(sent(&fake, "session.title"));
    let row = until(&mut events, |event| {
        changed_row(event, &session()).filter(|row| row.title == "Parser")
    })
    .await;
    assert_eq!(row.title, "Parser");
}

#[tokio::test]
async fn a_blank_title_is_refused_and_not_sent() {
    let (fake, hub) = connected().await;
    listed(&hub).await;

    let error = hub
        .rename(SetSessionTitleRequest::new(session(), "  "))
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(sent(&fake, "session.title"), Vec::<Value>::new());
}

#[tokio::test]
async fn a_generated_title_leaves_a_persons_title() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.answer_next(
        "session.title",
        Ok(json!({"pending": false, "title": "Mine"})),
    );

    hub.rename(SetSessionTitleRequest::new(session(), "Mine"))
        .await
        .expect("renamed");
    let answer = hub
        .rename(uniji_protocol::session::generated_title(
            SetSessionTitleRequest::new(session(), "Generated"),
        ))
        .await
        .expect("answered");

    assert_eq!(answer, json!({"title": "Mine"}));
    let titles: Vec<Value> = sent(&fake, "session.title")
        .iter()
        .map(|params| params["title"].clone())
        .collect();
    assert_eq!(titles, [json!("Mine")]);
}

#[tokio::test]
async fn a_title_hermes_refuses_is_invalid_params() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.answer_next("session.title", Err((4022, "title already in use")));

    let error = hub
        .rename(SetSessionTitleRequest::new(session(), "Taken"))
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
}

#[tokio::test]
async fn deleting_a_held_session_closes_its_runtime_first() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    opened(&hub).await;
    fake.answer_next("session.close", Ok(json!({"closed": true})));
    fake.answer_next("session.delete", Ok(json!({"deleted": session()})));
    let mut events = hub.events();

    hub.delete(delete_params(&session()))
        .await
        .expect("deleted");

    let order: Vec<String> = methods(&fake)
        .into_iter()
        .filter(|method| method == "session.close" || method == "session.delete")
        .collect();
    assert_eq!(order, ["session.close", "session.delete"]);
    assert_eq!(
        sent(&fake, "session.delete"),
        [json!({"session_id": session()})]
    );
    let gone = until(&mut events, |event| match event {
        Event::SessionDeleted(deleted) => Some(deleted.session_id.clone()),
        _ => None,
    })
    .await;
    assert_eq!(gone, session());
    fake.answer_next("session.list", Ok(taped_rows_without(&session())));
    assert!(listed(&hub).await.iter().all(|row| row.id != session()));
}

#[tokio::test]
async fn deleting_a_session_hermes_answers_is_gone_answers_empty() {
    let (fake, hub) = connected().await;
    fake.answer_next("session.delete", Err((4001, "session not found")));

    hub.delete(delete_params("gone")).await.expect("answered");
}

#[tokio::test]
async fn deleting_a_session_hermes_does_not_hold_answers_empty() {
    let (fake, hub) = connected().await;
    fake.answer_next("session.delete", Err((4007, "session not found")));

    hub.delete(delete_params("gone")).await.expect("answered");
}

#[tokio::test]
async fn deleting_a_session_another_client_has_open_is_refused() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.answer_next(
        "session.delete",
        Err((4023, "cannot delete an active session")),
    );

    let error = hub
        .delete(delete_params(&session()))
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::AGENT_UNAVAILABLE);
}

#[tokio::test]
async fn deleting_a_closed_session_still_announces_it_gone() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.answer_next("session.archive", Ok(json!({"archived": true})));
    hub.archive(close_params()).await.expect("closed");
    fake.answer_next("session.delete", Ok(json!({"deleted": session()})));
    let mut events = hub.events();

    hub.delete(delete_params(&session()))
        .await
        .expect("deleted");

    let gone = until(&mut events, |event| match event {
        Event::SessionDeleted(deleted) => Some(deleted.session_id.clone()),
        _ => None,
    })
    .await;
    assert_eq!(gone, session());
}

#[tokio::test]
async fn a_directory_hermes_normalises_is_still_the_one_asked_for() {
    let (fake, hub) = connected().await;
    fake.answer_next("session.create", Ok(created("/tmp/work")));

    hub.new_session(NewSessionRequest {
        cwd: Some("/tmp/./other/../work/".into()),
        ..NewSessionRequest::default()
    })
    .await
    .expect("created");

    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(sent(&fake, "session.create"));
}

#[tokio::test]
async fn closing_before_any_list_still_publishes_the_closed_row() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next("session.archive", Ok(json!({"archived": true})));
    fake.answer_next("session.close", Ok(json!({"closed": true})));
    let mut events = hub.events();

    hub.archive(close_params()).await.expect("closed");

    let row = until(&mut events, |event| changed_row(event, &session())).await;
    assert!(row.uniji.archived_at.is_some());
    assert_ne!(row.title, "");
}

#[tokio::test]
async fn a_title_hermes_announces_for_a_new_session_survives_the_next_list() {
    let (fake, hub) = connected().await;
    fake.answer_next("session.create", Ok(created("/tmp/work")));
    hub.new_session(NewSessionRequest::default())
        .await
        .expect("created");
    let mut events = hub.events();

    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "session.title", "payload": {"session_id": DRAFT, "title": "Named upstream"}
    }}));
    until(&mut events, |event| {
        changed_row(event, DRAFT).filter(|row| row.title == "Named upstream")
    })
    .await;

    let row = listed(&hub)
        .await
        .into_iter()
        .find(|row| row.id == DRAFT)
        .expect("listed");
    assert_eq!(row.title, "Named upstream");
}

fn titled_in_work(title: &str) -> NewSessionRequest {
    uniji_protocol::daemon::titled(
        NewSessionRequest {
            cwd: Some("/tmp/work".into()),
            ..NewSessionRequest::default()
        },
        Some(title.to_string()),
    )
}

async fn draft_title(hub: &Hub) -> String {
    let rows = listed(hub).await;
    let row = rows.into_iter().find(|row| row.id == DRAFT);
    row.expect("the new session is listed").title
}

#[tokio::test]
async fn a_title_given_at_the_start_is_the_sessions() {
    let (fake, hub) = connected().await;
    let cut = "é".repeat(100);
    fake.answer_next("session.create", Ok(created("/tmp/work")));
    fake.answer_next("session.title", Ok(json!({"pending": false, "title": cut})));

    hub.new_session(titled_in_work(&"é".repeat(201)))
        .await
        .expect("created");

    assert_eq!(
        sent(&fake, "session.title"),
        [json!({"session_id": DRAFT_RUNTIME, "title": cut})]
    );
    assert_eq!(draft_title(&hub).await, cut);
}

#[tokio::test]
async fn a_title_hermes_refuses_at_the_start_leaves_the_session_started() {
    let (fake, hub) = connected().await;
    fake.answer_next("session.create", Ok(created("/tmp/work")));
    fake.answer_next("session.title", Err((4022, "title already in use")));

    hub.new_session(titled_in_work("Taken"))
        .await
        .expect("created");

    assert_eq!(draft_title(&hub).await, "");
}
