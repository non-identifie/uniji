//! The host's sessions, listed and kept current.

use std::path::PathBuf;
use std::time::Duration;

use serde_json::json;
use uniji_ahp::testing::FakeHost;
use uniji_protocol::event::Event;
use uniji_protocol::session::{ListSessionsRequest, ListSessionsResponse, SessionState};

use crate::common::{hub, summary};

#[tokio::test]
async fn sessions_list_reads_every_page_of_list_sessions_most_recent_first() {
    let host = FakeHost::speaking("1.1.0").with_session_pages(vec![
        vec![summary("ahp-session:/a", "Alpha", "2026-12-10T10:00:00Z")],
        vec![summary("ahp-session:/b", "Beta", "2026-12-11T10:00:00Z")],
    ]);
    let hub = hub(&host).await;

    let listed = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("listed");
    let listed: ListSessionsResponse = serde_json::from_value(listed).expect("a list");

    let rows: Vec<_> = listed
        .sessions
        .iter()
        .map(|row| (row.id.as_str(), row.title.as_str()))
        .collect();
    assert_eq!(
        rows,
        [("ahp-session:/b", "Beta"), ("ahp-session:/a", "Alpha")]
    );
    assert_eq!(
        listed.sessions[0].cwd,
        Some(PathBuf::from("/Users/someone/work"))
    );
    assert_eq!(listed.sessions[0].uniji.adapter, "copilot");
}

#[tokio::test]
async fn a_session_awaiting_input_lists_as_waiting_and_an_archived_one_is_left_out() {
    let mut waiting = summary("ahp-session:/w", "Waiting", "2026-12-10T10:00:00Z");
    waiting["status"] = json!(24);
    let mut archived = summary("ahp-session:/z", "Old", "2026-12-09T10:00:00Z");
    archived["status"] = json!(1 | 64);
    let host = FakeHost::speaking("1.1.0").with_session_pages(vec![vec![waiting, archived]]);
    let hub = hub(&host).await;

    let listed: ListSessionsResponse = serde_json::from_value(
        hub.list_sessions(ListSessionsRequest::default())
            .await
            .expect("listed"),
    )
    .expect("a list");

    assert_eq!(listed.sessions.len(), 1);
    assert_eq!(
        listed.sessions[0].uniji.state,
        Some(SessionState::RequiresAction)
    );
}

#[tokio::test]
async fn a_session_added_on_the_host_is_announced() {
    let host = FakeHost::speaking("1.1.0");
    let hub = hub(&host).await;
    let mut events = hub.events();

    host.push(
        "root/sessionAdded",
        json!({ "channel": "ahp-root://", "summary": summary("ahp-session:/n", "New", "2026-12-11T12:00:00Z") }),
    )
    .await;

    let (event, _) = tokio::time::timeout(Duration::from_secs(2), events.recv())
        .await
        .expect("an event in time")
        .expect("an event");
    assert!(
        matches!(event, Event::SessionChanged(changed) if changed.session.id == "ahp-session:/n")
    );
}

#[tokio::test]
async fn a_session_removed_on_the_host_is_deleted() {
    let host = FakeHost::speaking("1.1.0");
    let hub = hub(&host).await;
    let mut events = hub.events();

    host.push(
        "root/sessionRemoved",
        json!({ "channel": "ahp-root://", "session": "ahp-session:/gone" }),
    )
    .await;

    let (event, _) = tokio::time::timeout(Duration::from_secs(2), events.recv())
        .await
        .expect("an event in time")
        .expect("an event");
    assert!(
        matches!(event, Event::SessionDeleted(deleted) if deleted.session_id == "ahp-session:/gone")
    );
}

#[tokio::test]
async fn a_summary_changed_on_the_host_announces_the_merged_row() {
    let host = FakeHost::speaking("1.1.0").with_session_pages(vec![vec![summary(
        "ahp-session:/a",
        "Alpha",
        "2026-12-10T10:00:00Z",
    )]]);
    let hub = hub(&host).await;
    hub.list_sessions(ListSessionsRequest::default())
        .await
        .expect("listed");
    let mut events = hub.events();

    host.push(
        "root/sessionSummaryChanged",
        json!({ "channel": "ahp-root://", "session": "ahp-session:/a",
                "changes": { "title": "Renamed", "status": 8 } }),
    )
    .await;

    let (event, _) = tokio::time::timeout(Duration::from_secs(2), events.recv())
        .await
        .expect("an event in time")
        .expect("an event");
    let Event::SessionChanged(changed) = event else {
        panic!("not a row change: {event:?}");
    };
    assert_eq!(changed.session.title, "Renamed");
    assert_eq!(changed.session.uniji.state, Some(SessionState::Running));
    assert_eq!(
        changed.session.cwd,
        Some(PathBuf::from("/Users/someone/work"))
    );
}

#[tokio::test]
async fn a_change_heard_while_the_list_loads_is_not_undone_by_its_older_page() {
    let host = FakeHost::speaking("1.1.0")
        .with_session_pages(vec![vec![summary(
            "ahp-session:/a",
            "Alpha",
            "2026-12-10T10:00:00Z",
        )]])
        .notifying_before_list(
            "root/sessionSummaryChanged",
            json!({ "channel": "ahp-root://", "session": "ahp-session:/a",
                    "changes": { "title": "Renamed" } }),
        );
    let hub = hub(&host).await;

    let listed = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("listed");

    assert_eq!(listed["sessions"][0]["title"], "Renamed", "{listed:#}");
}
