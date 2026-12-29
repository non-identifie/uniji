//! Hermes' archived chats through `session/list`, an open and a prompt.

use crate::common::{self, event_frame, sent, session, until};

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_hermes::Hub;
use uniji_hermes::testing::FakeHermes;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, ResumeSessionRequest, SessionArchiveFilter,
};
use uniji_server::backend::Withdrawal;

const PLAIN: &str = "20261228_080000_plain";
const ARCHIVED: &str = "20261228_090000_archived";
const OPS_ARCHIVED: &str = "20261228_100000_ops";
const LAST_ACTIVE: f64 = 1_795_000_100.0;

fn row(id: &str, profile: &str, archived: bool) -> Value {
    json!({"id": id, "title": format!("Chat {id}"), "source": "tui", "message_count": 2,
           "started_at": 1_795_000_000.0, "last_active": LAST_ACTIVE,
           "archived": archived, "profile": profile})
}

fn from_source(source: &str) -> Value {
    let mut row = row(&format!("20261228_110000_{source}"), "default", true);
    row["source"] = json!(source);
    row
}

fn roster() -> Value {
    json!({"profiles": [
        {"name": "default", "is_default": true},
        {"name": "ops", "is_default": false, "display_name": "Operations"},
    ]})
}

async fn holding(rows: Vec<Value>) -> (FakeHermes, Arc<Hub>) {
    let (fake, hub) = common::connected().await;
    for row in &rows {
        fake.session_row(row.clone());
    }
    fake.list_rest(rows);
    (fake, hub)
}

async fn one_archived() -> (FakeHermes, Arc<Hub>) {
    holding(vec![
        row(PLAIN, "default", false),
        row(ARCHIVED, "default", true),
        row(OPS_ARCHIVED, "ops", true),
    ])
    .await
}

/// Answers one list from two profiles whose sockets hold no runtime.
fn next_list_is_relayed(fake: &FakeHermes) {
    fake.answer_next("profiles.list", Ok(roster()));
    for _ in 0..2 {
        fake.answer_next("session.list", Ok(json!({"sessions": [], "scope": "live"})));
    }
}

async fn list(
    fake: &FakeHermes,
    hub: &Hub,
    filter: Option<SessionArchiveFilter>,
) -> ListSessionsResponse {
    next_list_is_relayed(fake);
    let mut params = ListSessionsRequest::default();
    params.archived = filter;
    let reply = hub.list_sessions(params).await.expect("lists");
    serde_json::from_value(reply).expect("a list result")
}

fn ids(listed: &ListSessionsResponse) -> Vec<String> {
    let mut ids: Vec<String> = listed.sessions.iter().map(|row| row.id.clone()).collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn an_archived_chat_is_listed_only_when_the_archive_is_asked_for() {
    let (fake, hub) = one_archived().await;

    for filter in [None, Some(SessionArchiveFilter::Exclude)] {
        assert_eq!(ids(&list(&fake, &hub, filter).await), [PLAIN]);
    }
    let only = list(&fake, &hub, Some(SessionArchiveFilter::Only)).await;
    let include = list(&fake, &hub, Some(SessionArchiveFilter::Include)).await;

    assert_eq!(ids(&only), [ARCHIVED, OPS_ARCHIVED]);
    assert_eq!(ids(&include), [PLAIN, ARCHIVED, OPS_ARCHIVED]);
    assert!(!only.partial() && !include.partial());
    for listed in [&only, &include] {
        for (id, agent) in [(ARCHIVED, "hermes"), (OPS_ARCHIVED, "hermes:ops")] {
            let row = listed.sessions.iter().find(|row| row.id == id);
            let row = row.expect("listed");
            assert_eq!(row.archived, Some(true));
            assert_eq!(row.uniji.archived_at, Some(1_795_000_100_000));
            assert_eq!(row.uniji.adapter, agent);
        }
    }
    let plain = include.sessions.iter().find(|row| row.id == PLAIN);
    let plain = plain.expect("listed");
    assert_eq!(
        (plain.archived, plain.uniji.archived_at),
        (Some(false), None)
    );
}

#[tokio::test]
async fn a_list_that_does_not_ask_for_the_archive_does_not_read_it() {
    let (fake, hub) = one_archived().await;

    list(&fake, &hub, None).await;
    list(&fake, &hub, Some(SessionArchiveFilter::Exclude)).await;

    assert!(
        !fake
            .list_reads()
            .iter()
            .any(|query| query.contains("archived=")),
        "{:?}",
        fake.list_reads()
    );
}

#[tokio::test]
async fn the_archive_leaves_out_the_sources_a_list_hides() {
    let mut rows: Vec<Value> = ["kanban", "tool", "oneshot", "cron"]
        .map(from_source)
        .to_vec();
    let mut empty = row("20261228_120000_empty", "default", true);
    empty["message_count"] = json!(0);
    rows.extend([empty, row(ARCHIVED, "default", true)]);
    let (fake, hub) = holding(rows).await;

    let only = list(&fake, &hub, Some(SessionArchiveFilter::Only)).await;

    assert_eq!(ids(&only), [ARCHIVED]);
}

#[tokio::test]
async fn an_archive_longer_than_a_page_is_read_whole() {
    let rows = (0..230).map(|at| row(&format!("20261228_{at:06}_long"), "default", true));
    let (fake, hub) = holding(rows.collect()).await;

    let only = list(&fake, &hub, Some(SessionArchiveFilter::Only)).await;

    assert_eq!(only.sessions.len(), 230);
}

#[tokio::test]
async fn pins_filling_every_page_do_not_keep_the_archive_from_ending() {
    let pins = (0..120).map(|at| {
        let mut pin = row(&format!("20261228_{at:06}_pin"), "default", false);
        pin["pinned"] = json!(true);
        pin
    });
    let rows = pins.chain([row(ARCHIVED, "default", true)]);
    let (fake, hub) = holding(rows.collect()).await;

    let only = tokio::time::timeout(
        common::HANG_GUARD,
        list(&fake, &hub, Some(SessionArchiveFilter::Only)),
    )
    .await
    .expect("the read ends");

    assert_eq!(ids(&only), [ARCHIVED]);
}

#[tokio::test]
async fn an_archive_that_cannot_be_read_makes_the_list_partial() {
    let (fake, hub) = one_archived().await;
    fake.refuse_archive_of("ops");

    let only = list(&fake, &hub, Some(SessionArchiveFilter::Only)).await;
    let plain = list(&fake, &hub, None).await;

    assert_eq!((ids(&only), only.partial()), (vec![ARCHIVED.into()], true));
    assert!(!plain.partial());
}

#[tokio::test]
async fn listing_the_archive_between_two_lists_revives_and_drops_no_row() {
    let (fake, hub) = one_archived().await;
    let mut events = hub.events();
    let before = list(&fake, &hub, None).await;

    list(&fake, &hub, Some(SessionArchiveFilter::Include)).await;
    list(&fake, &hub, Some(SessionArchiveFilter::Only)).await;
    let after = list(&fake, &hub, None).await;

    assert_eq!(ids(&before), [PLAIN]);
    assert_eq!(ids(&after), [PLAIN]);
    // A departure is asked about before it is published, so none asked means none is coming.
    assert_eq!(fake.row_reads(), Vec::<String>::new());
    while let Ok((event, _)) = events.try_recv() {
        assert!(
            !matches!(event, Event::SessionChanged(_) | Event::SessionDeleted(_)),
            "{event:?}"
        );
    }
}

/// The recorded session, archived in `profile`, in a Hermes that lists no other.
async fn recorded_archived_in(profile: &str) -> (FakeHermes, Arc<Hub>) {
    holding(vec![row(&session(), profile, true)]).await
}

#[tokio::test]
async fn an_archived_chat_opens_and_stays_archived() {
    let (fake, hub) = recorded_archived_in("default").await;
    list(&fake, &hub, Some(SessionArchiveFilter::Only)).await;

    let opened = common::opened(&hub).await;

    assert_ne!(opened.transcript.len(), 0);
    assert_eq!(sent(&fake, "session.archive"), Vec::<Value>::new());
    assert_eq!(sent(&fake, "session.mutate"), Vec::<Value>::new());
    let plain = list(&fake, &hub, None).await;
    let only = list(&fake, &hub, Some(SessionArchiveFilter::Only)).await;
    assert_eq!(ids(&plain), [] as [String; 0]);
    assert_eq!(ids(&only), [session()]);
}

#[tokio::test]
async fn an_archived_chat_of_a_named_profile_opens_there_without_being_listed_first() {
    let (fake, hub) = recorded_archived_in("ops").await;
    next_list_is_relayed(&fake);

    common::opened(&hub).await;

    let resumed = &sent(&fake, "session.resume")[0];
    assert_eq!(resumed["profile"], "ops");
    assert_eq!(resumed["source"], "tui");
}

/// Hermes takes the unarchive, then lists the chat again.
fn unarchives(fake: &FakeHermes) {
    fake.answer_next("session.archive", Ok(json!({"archived": false})));
    fake.list_rest(vec![row(&session(), "default", false)]);
    next_list_is_relayed(fake);
}

async fn until_back(events: &mut tokio::sync::broadcast::Receiver<uniji_server::backend::Emitted>) {
    until(events, |event| match event {
        Event::SessionChanged(changed) if changed.session.id == session() => {
            (changed.session.archived == Some(false)).then_some(())
        }
        _ => None,
    })
    .await;
}

#[tokio::test]
async fn a_prompt_to_an_opened_archived_chat_brings_it_back_to_the_list() {
    let (fake, hub) = recorded_archived_in("default").await;
    list(&fake, &hub, Some(SessionArchiveFilter::Only)).await;
    common::opened(&hub).await;
    let mut events = hub.events();
    unarchives(&fake);

    common::prompt(&hub, "hello").await;

    until_back(&mut events).await;
    let asked = sent(&fake, "session.archive");
    assert_eq!(asked, [json!({"session_id": session(), "archived": false})]);
    assert!(ids(&list(&fake, &hub, None).await).contains(&session()));
}

#[tokio::test]
async fn a_prompt_to_an_archived_chat_never_listed_brings_it_back_too() {
    let (fake, hub) = recorded_archived_in("default").await;
    next_list_is_relayed(&fake);
    let mut events = hub.events();
    fake.answer_next("session.archive", Ok(json!({"archived": false})));

    let prompted = {
        let hub = Arc::clone(&hub);
        let request = PromptRequest::text(session(), "hello");
        tokio::spawn(async move { hub.prompt(request, Withdrawal::never()).await })
    };
    common::seen(&fake, "session.archive", 1).await;
    prompted.await.expect("joins").expect("accepted");

    fake.push(event_frame("sessions.changed", &json!({}), 1));
    until_back(&mut events).await;
}

#[tokio::test]
async fn a_prompt_hermes_will_not_unarchive_for_is_refused_and_not_sent() {
    let (fake, hub) = recorded_archived_in("default").await;
    list(&fake, &hub, Some(SessionArchiveFilter::Only)).await;
    fake.answer_next("session.archive", Err((5000, "locked")));

    hub.prompt(PromptRequest::text(session(), "hello"), Withdrawal::never())
        .await
        .expect_err("refused");

    assert_eq!(sent(&fake, "prompt.submit"), Vec::<Value>::new());
}

#[tokio::test]
async fn a_resume_of_an_opened_archived_chat_brings_it_back() {
    let (fake, hub) = recorded_archived_in("default").await;
    list(&fake, &hub, Some(SessionArchiveFilter::Only)).await;
    common::opened(&hub).await;
    next_list_is_relayed(&fake);
    next_list_is_relayed(&fake);
    fake.answer_next("session.archive", Ok(json!({"archived": false})));

    hub.resume(ResumeSessionRequest::of(session()))
        .await
        .expect("resumes");

    assert_eq!(sent(&fake, "session.archive")[0]["archived"], false);
}

#[tokio::test]
async fn a_prompt_to_a_chat_unarchived_elsewhere_since_the_archive_was_read_unarchives_nothing() {
    let (fake, hub) = recorded_archived_in("default").await;
    list(&fake, &hub, Some(SessionArchiveFilter::Only)).await;
    common::opened(&hub).await;
    fake.session_row(row(&session(), "default", false));

    common::prompt(&hub, "hello").await;

    assert_eq!(sent(&fake, "session.archive"), Vec::<Value>::new());
    assert_eq!(sent(&fake, "prompt.submit").len(), 1);
}

#[tokio::test]
async fn a_chat_deleted_elsewhere_since_the_archive_was_read_is_unknown() {
    let (fake, hub) = holding(vec![row(ARCHIVED, "default", true)]).await;
    list(&fake, &hub, Some(SessionArchiveFilter::Only)).await;
    next_list_is_relayed(&fake);
    hub.known_session(ARCHIVED).await.expect("still archived");
    let in_no_profile = row(ARCHIVED, "deleted", true);
    fake.session_row(in_no_profile);
    next_list_is_relayed(&fake);

    hub.known_session(ARCHIVED).await.expect_err("deleted");
}
