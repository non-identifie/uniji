//! Listing and opening Hermes sessions through the Uniji protocol, against the recorded tape.

use crate::common;

use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::event::Event;
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, OpenSessionResponse, SessionInfo, SessionState,
    SettingValue,
};
use uniji_protocol::session_options::SessionConfigOptionCategory;

use common::{connected, sent, session, taped_rows, until};
use uniji_server::testing::ServedClient;

fn row_id(row: &Value) -> String {
    row["id"].as_str().expect("id").to_string()
}

fn taped_session_ids() -> Vec<String> {
    taped_rows()
        .iter()
        .filter(|row| row["message_count"].as_u64() > Some(0) && row["source"] != "cron")
        .map(row_id)
        .collect()
}

fn listed(reply: &Value) -> Vec<(String, String)> {
    reply["result"]["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .map(|row| {
            (
                row["sessionId"].as_str().expect("id").to_string(),
                row["_meta"]["sh.uniji/session"]["state"]
                    .as_str()
                    .expect("status")
                    .to_string(),
            )
        })
        .collect()
}

#[tokio::test]
async fn the_list_carries_every_unscheduled_hermes_session_with_a_message_as_asleep() {
    let (_fake, hub) = connected().await;
    let mut client = ServedClient::greeted(hub).await;

    let reply = client.call("session/list", json!({})).await;

    let mut ids: Vec<String> = listed(&reply).into_iter().map(|(id, _)| id).collect();
    ids.sort();
    let mut taped = taped_session_ids();
    taped.sort();
    assert_eq!(ids, taped);
    assert!(
        listed(&reply)
            .iter()
            .all(|(_, status)| status == "_sh.uniji/asleep")
    );
}

/// Hermes leaves an archived session out of `session.list`, so no row it lists is archived.
#[tokio::test]
async fn acps_archived_filter_answers_its_rows_and_another_value_is_refused() {
    let (_fake, hub) = connected().await;
    let mut client = ServedClient::greeted(hub).await;
    let mut taped = taped_session_ids();
    taped.sort();
    let ids = |reply: &Value| {
        let mut ids: Vec<String> = listed(reply).into_iter().map(|(id, _)| id).collect();
        ids.sort();
        ids
    };

    for params in [
        json!({}),
        json!({"archived": null}),
        json!({"archived": "exclude"}),
        json!({"archived": "include"}),
    ] {
        let reply = client.call("session/list", params.clone()).await;
        assert_eq!(ids(&reply), taped, "{params}");
    }
    let only = client
        .call("session/list", json!({"archived": "only"}))
        .await;
    assert_eq!(ids(&only), [] as [String; 0]);
    let refused = client
        .call("session/list", json!({"archived": "all"}))
        .await;
    assert_eq!(refused["error"]["code"], json!(-32602), "{refused}");
}

#[tokio::test]
async fn an_acp_session_is_listed_once_prompted_and_its_empty_probes_are_left_out() {
    let (_fake, hub) = connected().await;
    let mut client = ServedClient::greeted(hub).await;

    let reply = client.call("session/list", json!({})).await;

    let ids: Vec<String> = listed(&reply).into_iter().map(|(id, _)| id).collect();
    let rows = taped_rows();
    let (prompted, probes): (Vec<&Value>, Vec<&Value>) = rows
        .iter()
        .filter(|row| row["source"] == "acp")
        .partition(|row| row["message_count"].as_u64() > Some(0));
    assert!(!prompted.is_empty() && !probes.is_empty());
    assert!(prompted.iter().all(|row| ids.contains(&row_id(row))));
    assert!(probes.iter().all(|row| !ids.contains(&row_id(row))));
}

#[tokio::test]
async fn a_listed_session_grants_images_only_once_bound() {
    let (_fake, hub) = connected().await;
    let mut client = ServedClient::greeted(hub).await;

    let reply = client.call("session/list", json!({})).await;

    let sessions = reply["result"]["sessions"].as_array().expect("sessions");
    assert_ne!(sessions.as_slice(), &[] as &[Value]);
    for row in sessions {
        let bound = !matches!(
            row["_meta"]["sh.uniji/session"]["state"].as_str(),
            Some("_sh.uniji/asleep" | "_sh.uniji/lost")
        );
        assert_eq!(
            row["_meta"]["sh.uniji/session"]["promptCapabilities"]["image"].is_object(),
            bound,
            "{row}"
        );
    }
}

#[tokio::test]
async fn opening_a_session_resumes_it_and_returns_its_history() {
    let (_fake, hub) = connected().await;
    let mut client = ServedClient::greeted(hub).await;

    let reply = client
        .call("_sh.uniji/session/open", json!({"sessionId": session()}))
        .await;

    let opened: OpenSessionResponse =
        serde_json::from_value(reply["result"].clone()).expect("a session/open result");
    assert_eq!(kinds(&opened), ["user", "agent", "end"]);
    assert_eq!(opened.state, uniji_protocol::session::SessionState::Idle);
    assert_eq!(
        opened.transcript[0].body.text().as_deref(),
        Some("Reply with exactly the word: ready")
    );
    assert_eq!(opened.transcript[1].body.text().as_deref(), Some("ready"));
}

fn kinds(opened: &OpenSessionResponse) -> Vec<&'static str> {
    opened
        .transcript
        .iter()
        .map(|entry| match entry.body {
            EntryBody::UserMessage(_) => "user",
            EntryBody::AgentMessage(_) => "agent",
            EntryBody::TurnEnd(_) => "end",
            _ => "other",
        })
        .collect()
}

async fn opened(hub: std::sync::Arc<uniji_hermes::Hub>) -> OpenSessionResponse {
    let mut client = ServedClient::greeted(hub).await;
    let reply = client
        .call("_sh.uniji/session/open", json!({"sessionId": session()}))
        .await;
    serde_json::from_value(reply["result"].clone()).expect("a session/open result")
}

#[tokio::test]
async fn a_relayed_resume_reads_the_rows_as_hermes_renders_them() {
    let (fake, hub) = connected().await;
    fake.answer_next(
        "session.resume",
        Ok(json!({
            "session_id": "runtime-1", "stored_session_id": session(), "running": false, "info": {},
            "messages": [
                {"role": "user", "content": "Hello", "row_id": 1},
                {"role": "assistant", "content": "Hi", "row_id": 2},
            ],
            "display_messages": [
                {"role": "user", "text": "Hello", "row_id": 1},
                {"role": "assistant", "text": "Hi", "row_id": 2},
            ],
        })),
    );

    let opened = opened(hub).await;

    assert_eq!(sent(&fake, "session.resume")[0]["display_projection"], true);
    assert_eq!(kinds(&opened), ["user", "agent", "end"]);
    assert_eq!(opened.transcript[0].body.text().as_deref(), Some("Hello"));
}

#[tokio::test]
async fn a_dashboard_refusing_the_display_projection_is_asked_again_without_it() {
    let (fake, hub) = connected().await;
    fake.answer_next_error(
        "session.resume",
        json!({"code": 4000, "message": "invalid params for session.resume: display_projection: Extra inputs are not permitted"}),
    );
    fake.answer_next(
        "session.resume",
        Ok(json!({
            "session_id": "runtime-1", "running": false, "info": {},
            "messages": [
                {"role": "user", "text": "Hello", "row_id": 1},
                {"role": "assistant", "text": "Hi", "row_id": 2},
            ],
        })),
    );

    let opened = opened(hub).await;

    let resumes = sent(&fake, "session.resume");
    assert_eq!(resumes.len(), 2);
    assert_eq!(resumes[1].get("display_projection"), None);
    assert_eq!(kinds(&opened), ["user", "agent", "end"]);
}

#[tokio::test]
async fn after_opening_the_row_is_idle() {
    let (_fake, hub) = connected().await;
    let mut client = ServedClient::greeted(hub).await;
    client
        .call("_sh.uniji/session/open", json!({"sessionId": session()}))
        .await;

    let reply = client.call("session/list", json!({})).await;

    let status = listed(&reply)
        .into_iter()
        .find_map(|(id, status)| (id == session()).then_some(status));
    assert_eq!(status.as_deref(), Some("idle"));
}

async fn summaries(hub: &uniji_hermes::Hub, cwd: Option<&str>) -> Vec<SessionInfo> {
    let params = ListSessionsRequest::new().cwd(
        cwd.map(PathBuf::from)
            .map(uniji_protocol::entry::v2::AbsolutePath::from),
    );
    let listed = hub.list_sessions(params).await.expect("lists");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("a session/list result")
        .sessions
}

fn stored(id: &str, cwd: &str) -> Value {
    json!({
        "id": id,
        "cwd": cwd,
        "git_repo_root": cwd,
        "last_active": 1_793_000_000.25,
        "message_count": 4,
    })
}

#[tokio::test]
async fn a_listed_row_carries_the_dashboards_directory_repository_and_last_activity() {
    let (fake, hub) = connected().await;
    let filler = (0..120).map(|at| stored(&format!("elsewhere-{at}"), "/tmp"));
    fake.list_rest(
        filler
            .chain([stored(&session(), "/Users/demo/Code/project")])
            .collect(),
    );

    let rows = summaries(&hub, None).await;

    let row = rows
        .iter()
        .find(|row| row.id == session())
        .expect("the taped session");
    assert_eq!(
        row.cwd.as_deref(),
        Some(Path::new("/Users/demo/Code/project"))
    );
    assert_eq!(row.repo(), Some("project"));
    assert_eq!(
        row.updated_at,
        Some(uniji_server::rfc3339_from_millis(1_793_000_000_250))
    );
    assert!(
        rows.iter()
            .filter(|row| row.id != session())
            .all(|row| row.cwd.is_none() && row.updated_at.is_none())
    );
}

#[tokio::test]
async fn a_list_asked_for_a_directory_keeps_only_the_sessions_working_there() {
    let (fake, hub) = connected().await;
    let other = taped_session_ids()
        .into_iter()
        .find(|id| *id != session())
        .expect("a second taped session");
    fake.list_rest(vec![
        stored(&session(), "/Users/demo/Code/project"),
        stored(&other, "/Users/demo/Code/elsewhere"),
    ]);

    let rows = summaries(&hub, Some("/Users/demo/Code/project")).await;

    let ids: Vec<&str> = rows.iter().map(|row| row.id.as_str()).collect();
    assert_eq!(ids, [session().as_str()]);
}

#[tokio::test]
async fn a_changed_list_rereads_where_a_session_works() {
    let (fake, hub) = connected().await;
    summaries(&hub, None).await;
    fake.list_rest(vec![stored(&session(), "/Users/demo/Code/project")]);
    let mut events = hub.events();

    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "sessions.changed", "payload": {}
    }}));

    let row = until(&mut events, |event| match event {
        Event::SessionChanged(changed) if changed.session.id == session() => {
            Some(changed.session.clone())
        }
        _ => None,
    })
    .await;
    assert_eq!(
        row.cwd.as_deref(),
        Some(Path::new("/Users/demo/Code/project"))
    );
    assert_eq!(
        row.updated_at,
        Some(uniji_server::rfc3339_from_millis(1_793_000_000_250))
    );
}

fn model_reading(row: &SessionInfo) -> Option<&SettingValue> {
    row.uniji
        .settings
        .iter()
        .flatten()
        .find(|reading| reading.category == Some(SessionConfigOptionCategory::Model))
        .map(|reading| &reading.value)
}

#[tokio::test]
async fn a_row_nobody_opened_carries_its_stored_model_by_name() {
    let (fake, hub) = connected().await;
    let mut row = stored(&session(), "/Users/demo/Code/project");
    row["model"] = json!("claude-opus-5-5");
    fake.list_rest(vec![row]);

    let rows = summaries(&hub, None).await;

    let row = rows
        .iter()
        .find(|row| row.id == session())
        .expect("the taped session");
    assert_eq!(*row.status(), SessionState::Asleep);
    assert_eq!(
        model_reading(row),
        Some(&SettingValue::Label("Opus 5.5".into()))
    );
    assert_eq!(
        row.uniji.settings.as_ref().map(Vec::len),
        Some(1),
        "the model alone"
    );
    assert!(
        rows.iter()
            .filter(|row| row.id != session())
            .all(|row| row.uniji.settings.is_none()),
        "no stored model, no reading"
    );
}

#[tokio::test]
async fn a_relative_list_cwd_is_refused_before_hermes_is_asked() {
    let (fake, hub) = connected().await;
    let asked = fake.requests().len();

    let relative = uniji_protocol::entry::v2::AbsolutePath::from(PathBuf::from("Code/project"));
    let refused = hub
        .list_sessions(ListSessionsRequest::new().cwd(Some(relative)))
        .await
        .expect_err("a relative cwd is refused");

    assert_eq!(refused.reason(), Some("cwdUnavailable"));
    assert_eq!(fake.requests().len(), asked);
}

/// A client keeps a push numbered above the list's `seq`, and drops one at or below it.
#[tokio::test]
async fn a_rename_published_while_the_list_is_read_is_numbered_above_it() {
    let (fake, hub) = connected().await;
    summaries(&hub, None).await;
    let mut events = hub.events();
    let asked = sent(&fake, "session.list").len();
    fake.delay("session.list");
    let listing = tokio::spawn({
        let hub = std::sync::Arc::clone(&hub);
        async move { hub.list_sessions(ListSessionsRequest::default()).await }
    });
    common::seen(&fake, "session.list", asked + 1).await;

    fake.push(common::event_frame(
        "session.title",
        &json!({"session_id": session(), "title": "Renamed while listing"}),
        1,
    ));
    let renamed = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match events.recv().await.expect("open") {
                (Event::SessionChanged(changed), Some(seq))
                    if changed.session.title == "Renamed while listing" =>
                {
                    return seq;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("the rename is pushed");
    fake.release("session.list");
    let listed = listing.await.expect("the listing ran").expect("lists");
    let listed: ListSessionsResponse =
        serde_json::from_value(listed).expect("a session/list result");

    assert!(
        renamed > listed.seq(),
        "the rename is numbered {renamed}, at or below the list's {}",
        listed.seq()
    );
    let row = listed.sessions.iter().find(|row| row.id == session());
    assert_eq!(row.expect("listed").title, "Renamed while listing");
}

/// The list Hermes says to read again may have been read before a rename pushed since.
#[tokio::test]
async fn a_rename_pushed_while_a_changed_list_is_read_is_not_undone_by_it() {
    let (fake, hub) = connected().await;
    summaries(&hub, None).await;
    let moved_to = Path::new("/Users/demo/Code/project");
    fake.list_rest(vec![stored(&session(), "/Users/demo/Code/project")]);
    let mut events = hub.events();
    let asked = sent(&fake, "session.list").len();
    fake.delay("session.list");
    fake.push(common::event_frame("sessions.changed", &json!({}), 1));
    common::seen(&fake, "session.list", asked + 1).await;

    fake.push(common::event_frame(
        "session.title",
        &json!({"session_id": session(), "title": "Renamed while listing"}),
        2,
    ));
    until(&mut events, |event| match event {
        Event::SessionChanged(changed) if changed.session.title == "Renamed while listing" => {
            Some(())
        }
        _ => None,
    })
    .await;
    fake.release("session.list");

    let moved = until(&mut events, |event| match event {
        Event::SessionChanged(changed) if changed.session.cwd.as_deref() == Some(moved_to) => {
            Some(changed.session.title.clone())
        }
        _ => None,
    })
    .await;
    assert_eq!(moved, "Renamed while listing");
}

const STORED: &str = "20261210_090000_stored";

fn rest_row(id: &str, source: &str, messages: u64) -> Value {
    json!({"id": id, "title": format!("{source} chat"), "source": source,
           "message_count": messages, "started_at": 1_795_000_000.0, "last_active": 1_795_000_100.0})
}

fn listed_ids(reply: &Value) -> Vec<String> {
    listed(reply).into_iter().map(|(id, _)| id).collect()
}

#[tokio::test]
async fn a_relayed_list_adds_the_stored_sessions_no_client_holds() {
    let (fake, hub) = connected().await;
    fake.answer_next("session.list", Ok(json!({"sessions": [], "scope": "live"})));
    fake.list_rest(vec![
        rest_row(STORED, "tui", 3),
        rest_row("20261210_090100_oneshot", "oneshot", 2),
        rest_row("20261210_090200_kanban", "kanban", 2),
        rest_row("20261210_090300_cron", "cron", 2),
        rest_row("20261210_090400_empty", "acp", 0),
        {
            let mut pin = rest_row("20261210_090500_archived_pin", "tui", 2);
            pin["archived"] = json!(1);
            pin["pinned"] = json!(1);
            pin
        },
    ]);
    let mut client = ServedClient::greeted(hub).await;

    let reply = client.call("session/list", json!({})).await;

    assert_eq!(listed_ids(&reply), [STORED]);
    assert_eq!(listed(&reply)[0].1, "_sh.uniji/asleep");
    let resumed = client
        .call("_sh.uniji/session/open", json!({"sessionId": STORED}))
        .await;
    assert!(resumed.get("result").is_some(), "{resumed}");
    assert_eq!(sent(&fake, "session.resume")[0]["session_id"], STORED);
}

#[tokio::test]
async fn a_relayed_list_keeps_a_live_row_over_its_stored_one() {
    let (fake, hub) = connected().await;
    fake.answer_next(
        "session.list",
        Ok(json!({"scope": "live", "sessions": [{
            "session_id": STORED, "id": STORED, "title": "live title", "source": "tui",
            "started_at": 1_795_000_000.0, "message_count": 4, "running": false,
        }]})),
    );
    fake.list_rest(vec![rest_row(STORED, "tui", 3)]);
    let mut client = ServedClient::greeted(hub).await;

    let reply = client.call("session/list", json!({})).await;

    assert_eq!(listed_ids(&reply), [STORED]);
    assert_eq!(reply["result"]["sessions"][0]["title"], "live title");
}

#[tokio::test]
async fn an_in_process_list_takes_no_row_from_the_dashboard_alone() {
    let (fake, hub) = connected().await;
    fake.list_rest(vec![rest_row(STORED, "tui", 3)]);
    let mut client = ServedClient::greeted(hub).await;

    let reply = client.call("session/list", json!({})).await;

    assert!(!listed_ids(&reply).contains(&STORED.to_string()));
}

#[tokio::test]
async fn a_dashboard_page_with_no_sessions_array_is_unread_not_empty() {
    let (fake, hub) = connected().await;
    let live_only = || Ok(json!({"sessions": [], "scope": "live"}));
    fake.answer_next("session.list", live_only());
    fake.answer_next("session.list", live_only());
    fake.list_rest(vec![rest_row(STORED, "tui", 3)]);
    let mut client = ServedClient::greeted(hub).await;
    let first = client.call("session/list", json!({})).await;
    assert_eq!(listed_ids(&first), [STORED]);

    fake.shapeless_list_rest(true);
    let second = client.call("session/list", json!({})).await;

    assert_eq!(listed_ids(&second), [STORED]);
}

#[tokio::test]
async fn a_relayed_list_keeps_its_stored_sessions_when_the_dashboard_cannot_be_read() {
    let (fake, hub) = connected().await;
    let live_only = || Ok(json!({"sessions": [], "scope": "live"}));
    fake.answer_next("session.list", live_only());
    fake.answer_next("session.list", live_only());
    fake.list_rest(vec![rest_row(STORED, "tui", 3)]);
    let mut client = ServedClient::greeted(hub).await;
    let first = client.call("session/list", json!({})).await;
    assert_eq!(listed_ids(&first), [STORED]);

    fake.refuse_list_rest(true);
    let second = client.call("session/list", json!({})).await;

    assert_eq!(listed_ids(&second), [STORED]);
}

#[tokio::test]
async fn a_resume_sends_the_reading_before_it_answers() {
    let (fake, hub) = common::connected().await;
    let mut events = hub.events();
    opened(hub.clone()).await;
    common::until_folded(&fake, &mut events, 1).await;
    let mut client = uniji_server::testing::ServedClient::greeted(hub).await;

    client.resume(&common::session()).await;

    let before_the_answer = client.take_passed_over();
    assert!(
        before_the_answer
            .iter()
            .any(|frame| frame["params"]["update"]["sessionUpdate"] == "usage_update"),
        "{before_the_answer:?}"
    );
}
