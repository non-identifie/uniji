//! `session/list` over the fixture's pages.

use std::time::Duration;

use serde_json::{Value, json};

use uniji_opencode::testing::FakeOpenCode;
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, SessionInfo, SessionState, SettingValue,
};
use uniji_protocol::session_options::SessionConfigOptionCategory;

use crate::common::connected;

const ROOT: &str = "ses_01JCAAAAAAAAAAAAAAAAAAAAAA";

async fn listed(hub: &uniji_opencode::Hub, params: ListSessionsRequest) -> ListSessionsResponse {
    let reply: Value = hub.list_sessions(params).await.expect("listed");
    serde_json::from_value(reply).expect("a sessions result")
}

async fn until_status(
    hub: &uniji_opencode::Hub,
    id: &str,
    what: &str,
    ready: impl Fn(SessionState) -> bool,
) -> SessionState {
    for _ in 0..200 {
        let result = listed(
            hub,
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        )
        .await;
        let status = result
            .sessions
            .iter()
            .find(|session| session.id == id)
            .expect("listed")
            .status()
            .clone();
        if ready(status.clone()) {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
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

/// A session nobody has opened still reflects what the server's one global event stream says,
/// rather than the `Asleep` every row defaults to.
#[tokio::test]
async fn an_unopened_session_lists_running_once_its_turn_starts() {
    let (fake, hub) = connected().await;
    streaming(&fake).await;

    fake.emit("session.execution.started", json!({"sessionID": ROOT}));

    let status = until_status(&hub, ROOT, "the running status", |status| {
        status == SessionState::Running
    })
    .await;
    assert_eq!(status, SessionState::Running);
}

#[tokio::test]
async fn an_unopened_session_lists_requires_action_for_a_pending_permission() {
    let (fake, hub) = connected().await;
    streaming(&fake).await;

    let request = json!({"id": "per_1", "sessionID": ROOT, "action": "bash", "resources": ["ls"],
                         "source": {"type": "tool", "messageID": "msg_1", "id": "call_1"}});
    fake.set_permissions(ROOT, vec![request.clone()]);
    fake.emit("session.execution.started", json!({"sessionID": ROOT}));
    fake.emit("permission.asked", request);

    let status = until_status(&hub, ROOT, "requires_action", |status| {
        status == SessionState::RequiresAction
    })
    .await;
    assert_eq!(status, SessionState::RequiresAction);
}

async fn until_streams(fake: &FakeOpenCode, count: usize) {
    for _ in 0..200 {
        if fake.event_streams() == count {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {count} event streams");
}

/// A session nobody holds open has no transcript to rebuild a turn's end from across a gap, so a
/// running mark the stream cannot vouch for must not survive the reconnect that follows a drop.
#[tokio::test]
async fn an_unheld_sessions_running_mark_does_not_survive_a_stream_drop() {
    let (fake, hub) = connected().await;
    hub.set_reconnect_delay(Duration::from_millis(20));
    streaming(&fake).await;

    fake.emit("session.execution.started", json!({"sessionID": ROOT}));
    until_status(&hub, ROOT, "the running status", |status| {
        status == SessionState::Running
    })
    .await;

    fake.drop_event_streams();
    until_streams(&fake, 2).await;

    let status = until_status(&hub, ROOT, "asleep after the drop", |status| {
        status == SessionState::Asleep
    })
    .await;
    assert_eq!(status, SessionState::Asleep);
}

#[tokio::test]
async fn a_session_never_mentioned_by_an_event_still_lists_asleep() {
    let (_fake, hub) = connected().await;

    let result = listed(
        &hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;

    let session = result
        .sessions
        .iter()
        .find(|session| session.id == ROOT)
        .expect("listed");
    assert_eq!(*session.status(), SessionState::Asleep);
}

#[tokio::test]
async fn the_list_follows_the_cursor_across_every_project() {
    let (fake, hub) = connected().await;

    let result = listed(
        &hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;

    let mut cwds: Vec<_> = result
        .sessions
        .iter()
        .filter_map(|session| session.cwd.as_deref()?.to_str().map(ToString::to_string))
        .collect();
    cwds.sort();
    assert_eq!(
        cwds,
        [
            "/Users/demo/Code/app",
            "/Users/demo/Code/site",
            "/Users/demo/Code/site",
            "/Users/demo/notes"
        ]
    );
    assert!(!result.partial());
    let catalogue =
        |target: &String| target.starts_with("/api/model") || target.starts_with("/api/agent");
    let catalogue_reads = fake
        .targets()
        .iter()
        .filter(|target| catalogue(target))
        .count();
    assert_eq!(
        catalogue_reads, 9,
        "a model, default model and agent read per location, not per row"
    );
    let session_targets: Vec<_> = fake
        .targets()
        .into_iter()
        .filter(|target| target != "/api/event" && !catalogue(target))
        .collect();
    assert_eq!(
        session_targets[2..6],
        [
            "/api/session",
            "/api/session?cursor=page1",
            "/api/session?cursor=page2",
            "/api/project"
        ]
    );
    let seeding = &session_targets[6..];
    assert_eq!(
        seeding.len(),
        6,
        "a permission and a form read per open session"
    );
    assert!(
        seeding
            .iter()
            .all(|target| target.ends_with("/permission") || target.ends_with("/form"))
    );
}

#[tokio::test]
async fn a_second_listing_does_not_read_a_seeded_sessions_requests_again() {
    let (fake, hub) = connected().await;
    streaming(&fake).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    listed(
        &hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;
    let after_first = fake.targets().len();

    listed(
        &hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;

    let second: Vec<_> = fake.targets()[after_first..].to_vec();
    assert!(
        second
            .iter()
            .all(|target| !target.ends_with("/permission") && !target.ends_with("/form")),
        "{second:?}"
    );
}

#[tokio::test]
async fn a_session_names_its_git_projects_root_not_its_directory() {
    let (fake, hub) = connected().await;
    fake.set_projects(vec![
        json!({"id": "prj_app", "canonical": "/Users/demo/Code/app", "vcs": "git"}),
        json!({"id": "prj_site", "canonical": "/Users/demo/Code/website", "vcs": "git"}),
        json!({"id": "prj_notes", "canonical": "/Users/demo/notes"}),
    ]);

    let result = listed(
        &hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;

    let mut repos: Vec<_> = result
        .sessions
        .iter()
        .map(|session| session.repo())
        .collect();
    repos.sort_unstable();
    assert_eq!(repos, [None, Some("app"), Some("website"), Some("website")]);
}

/// `docs/protocol/session-setup.md` § Listing sessions
#[tokio::test]
async fn acps_archived_filter_answers_its_rows_and_absent_is_exclude() {
    use uniji_protocol::session::SessionArchiveFilter::{Exclude, Include, Only};
    let (_fake, hub) = connected().await;
    let archived = |result: &ListSessionsResponse| -> Vec<(String, bool)> {
        result
            .sessions
            .iter()
            .map(|row| (row.id.clone(), row.uniji.archived_at.is_some()))
            .collect()
    };
    let every = archived(&listed(&hub, ListSessionsRequest::default().archived(Include)).await);
    let (filed, kept): (Vec<_>, Vec<_>) = every.iter().cloned().partition(|(_, filed)| *filed);
    assert!(!filed.is_empty() && !kept.is_empty(), "{every:?}");

    assert_eq!(
        archived(&listed(&hub, ListSessionsRequest::default()).await),
        kept
    );
    assert_eq!(
        archived(&listed(&hub, ListSessionsRequest::default().archived(Exclude)).await),
        kept
    );
    assert_eq!(
        archived(&listed(&hub, ListSessionsRequest::default().archived(Only)).await),
        filed
    );
}

#[tokio::test]
async fn a_subagents_child_is_left_out_and_an_archived_session_is_listed_closed() {
    let (_fake, hub) = connected().await;

    let result = listed(
        &hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;

    let ids: Vec<_> = result.sessions.iter().map(|s| s.id.as_str()).collect();
    assert!(!ids.contains(&"ses_01JCBBBBBBBBBBBBBBBBBBBBBB"));
    assert_eq!(ids.len(), 4);
    let archived = result
        .sessions
        .iter()
        .find(|s| s.id == "ses_01JCDDDDDDDDDDDDDDDDDDDDDD")
        .expect("listed");
    assert_eq!(archived.uniji.archived_at, Some(1_762_450_000_000));
    assert_eq!(archived.archived, Some(true));
    assert!(
        result
            .sessions
            .iter()
            .filter(|s| s.id != archived.id)
            .all(|s| s.uniji.archived_at.is_none() && s.archived == Some(false))
    );
}

#[tokio::test]
async fn rows_are_most_recently_active_first_and_asleep_with_their_titles() {
    const DOCS: &str = "ses_01JCCCCCCCCCCCCCCCCCCCCCCC";
    let (fake, hub) = connected().await;
    let mut pages = crate::common::pages();
    let docs = pages
        .iter_mut()
        .flatten()
        .find(|row| row["id"] == DOCS)
        .expect("the docs session");
    docs["time"]["updated"] = 1_762_650_000_000_u64.into();
    fake.set_pages(pages);

    let result = listed(
        &hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;

    let ids: Vec<_> = result.sessions.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(
        ids,
        [
            "ses_01JCEEEEEEEEEEEEEEEEEEEEEE",
            DOCS,
            ROOT,
            "ses_01JCDDDDDDDDDDDDDDDDDDDDDD",
        ],
        "the docs session is older than the parser's but active after it"
    );
    assert_eq!(result.sessions[2].title, "Fix the parser");
    assert!(result.sessions.iter().all(|s| s.uniji.adapter == "opencode"
        && *s.status() == uniji_protocol::session::SessionState::Asleep));
}

#[tokio::test]
async fn a_cwd_filter_keeps_only_the_sessions_working_there() {
    let (_fake, hub) = connected().await;
    let params = ListSessionsRequest::new()
        .archived(uniji_protocol::session::SessionArchiveFilter::Include)
        .cwd(std::path::PathBuf::from("/Users/demo/Code/site"));

    let result = listed(&hub, params).await;

    assert_eq!(result.sessions.len(), 2);
    assert!(result.sessions.iter().any(|s| s.title == "Move the docs"));
}

#[tokio::test]
async fn a_permission_raised_while_a_session_is_being_seeded_is_not_lost() {
    let (fake, hub) = connected().await;
    streaming(&fake).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    fake.hold_form_reads();
    let listing = tokio::spawn({
        let hub = hub.clone();
        async move {
            listed(
                &hub,
                ListSessionsRequest::default()
                    .archived(uniji_protocol::session::SessionArchiveFilter::Include),
            )
            .await
        }
    });
    while fake.parked_form_reads() == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let request = json!({"id": "per_1", "sessionID": ROOT, "action": "bash", "resources": ["ls"],
                         "source": {"type": "tool", "messageID": "msg_1", "id": "call_1"}});
    fake.set_permissions(ROOT, vec![request.clone()]);
    fake.emit("session.execution.started", json!({"sessionID": ROOT}));
    fake.emit("permission.asked", request);
    tokio::time::sleep(Duration::from_millis(100)).await;
    fake.release_form_reads();
    listing.await.expect("the first listing finishes");

    let status = until_status(&hub, ROOT, "requires_action", |status| {
        status == SessionState::RequiresAction
    })
    .await;
    assert_eq!(status, SessionState::RequiresAction);
}

#[tokio::test]
async fn an_unreachable_server_fails_the_list_as_unreachable() {
    let (fake, hub) = connected().await;
    drop(fake);

    let error = hub
        .list_sessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        )
        .await
        .expect_err("unreachable");

    assert_eq!(
        error.data.as_ref().and_then(|d| d["reason"].as_str()),
        Some("unreachable")
    );
}

type Events = tokio::sync::broadcast::Receiver<uniji_server::backend::Emitted>;

async fn next_changed(events: &mut Events) -> uniji_protocol::session::SessionInfo {
    loop {
        let (event, _) = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("an event within 5s")
            .expect("an open channel");
        if let uniji_protocol::event::Event::SessionChanged(changed) = event {
            return changed.session;
        }
    }
}

fn row_reads(fake: &FakeOpenCode) -> usize {
    fake.targets()
        .iter()
        .filter(|target| target.starts_with("/api/session/"))
        .count()
}

async fn quiet(events: &mut Events) {
    let heard = tokio::time::timeout(Duration::from_millis(300), events.recv()).await;
    assert!(heard.is_err(), "an event was published: {heard:?}");
}

/// A listed session no client has opened still pushes its turn's start and end, from the row the
/// listing read.
#[tokio::test]
async fn a_listed_unopened_session_publishes_its_turn_start_and_end() {
    let (fake, hub) = connected().await;
    streaming(&fake).await;
    listed(
        &hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;
    let mut events = hub.events();
    let reads = row_reads(&fake);

    fake.emit("session.execution.started", json!({"sessionID": ROOT}));
    let started = next_changed(&mut events).await;
    fake.emit("session.execution.succeeded", json!({"sessionID": ROOT}));
    let ended = next_changed(&mut events).await;

    assert_eq!(started.id, ROOT);
    assert_eq!(*started.status(), SessionState::Running);
    assert_eq!(ended.id, ROOT);
    assert_eq!(*ended.status(), SessionState::Idle);
    assert_eq!(ended.title, "Fix the parser");
    assert_eq!(row_reads(&fake), reads);
}

/// A turn that ended while the stream was down is never heard, so the reconnect that clears the
/// running mark also pushes the row it now reads.
#[tokio::test]
async fn a_pushed_running_row_is_corrected_after_a_stream_drop() {
    let (fake, hub) = connected().await;
    hub.set_reconnect_delay(Duration::from_millis(20));
    streaming(&fake).await;
    listed(
        &hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;
    let mut events = hub.events();
    fake.emit("session.execution.started", json!({"sessionID": ROOT}));
    assert_eq!(
        *next_changed(&mut events).await.status(),
        SessionState::Running
    );

    fake.drop_event_streams();

    let corrected = next_changed(&mut events).await;
    assert_eq!(corrected.id, ROOT);
    assert_eq!(*corrected.status(), SessionState::Idle);
}

#[tokio::test]
async fn a_session_no_listing_has_shown_publishes_nothing() {
    let (fake, hub) = connected().await;
    streaming(&fake).await;
    let mut events = hub.events();

    fake.emit("session.execution.started", json!({"sessionID": ROOT}));

    quiet(&mut events).await;
}

const CREATED: &str = "ses_01JCZZZZZZZZZZZZZZZZZZZZZZ";

/// Adds a session to the fake's first page, as another client creating it would.
fn create_elsewhere(fake: &FakeOpenCode, parent: Option<&str>) -> Value {
    let mut pages = crate::common::pages();
    let mut row = pages[0][0].clone();
    row["id"] = CREATED.into();
    row["title"] = "Started elsewhere".into();
    row["parentID"] = parent.map_or(Value::Null, Into::into);
    pages[0].push(row);
    fake.set_pages(pages);
    json!({"sessionID": CREATED, "parentID": parent})
}

/// A session another client starts reaches a client with no listing first, and its turns follow.
#[tokio::test]
async fn a_session_created_elsewhere_is_pushed_and_its_turns_after_it() {
    let (fake, hub) = connected().await;
    streaming(&fake).await;
    listed(
        &hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;
    let mut events = hub.events();

    let created = create_elsewhere(&fake, None);
    fake.emit("session.created", created);
    let pushed = next_changed(&mut events).await;
    fake.emit("session.execution.started", json!({"sessionID": CREATED}));
    let started = next_changed(&mut events).await;

    assert_eq!(pushed.id, CREATED);
    assert_eq!(pushed.title, "Started elsewhere");
    assert_eq!(started.id, CREATED);
    assert_eq!(*started.status(), SessionState::Running);
}

/// A listing whose pages were read before the session existed must not replace its row away.
#[tokio::test]
async fn a_listing_in_flight_keeps_a_session_created_meanwhile() {
    let (fake, hub) = connected().await;
    streaming(&fake).await;
    let mut events = hub.events();
    fake.hold_next_project_read();
    let listing = tokio::spawn({
        let hub = std::sync::Arc::clone(&hub);
        async move {
            listed(
                &hub,
                ListSessionsRequest::default()
                    .archived(uniji_protocol::session::SessionArchiveFilter::Include),
            )
            .await
        }
    });
    for _ in 0..200 {
        if fake.parked_project_reads() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(fake.parked_project_reads(), 1, "the listing is parked");

    let created = create_elsewhere(&fake, None);
    fake.emit("session.created", created);
    assert_eq!(next_changed(&mut events).await.id, CREATED);
    fake.release_project_read();
    listing.await.expect("the listing finished");
    fake.emit("session.execution.started", json!({"sessionID": CREATED}));
    let started = next_changed(&mut events).await;

    assert_eq!(started.id, CREATED);
    assert_eq!(*started.status(), SessionState::Running);
}

#[tokio::test]
async fn a_subagents_child_created_elsewhere_publishes_nothing() {
    let (fake, hub) = connected().await;
    streaming(&fake).await;
    let mut events = hub.events();

    let created = create_elsewhere(&fake, Some(ROOT));
    fake.emit("session.created", created);

    quiet(&mut events).await;
}

#[tokio::test]
async fn a_session_gone_from_the_server_is_no_longer_tracked() {
    let (fake, hub) = connected().await;
    streaming(&fake).await;
    listed(
        &hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;
    fake.set_pages(vec![vec![]]);
    listed(
        &hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;
    let mut events = hub.events();

    fake.emit("session.execution.started", json!({"sessionID": ROOT}));

    quiet(&mut events).await;
}

fn stocked(fake: &FakeOpenCode) {
    let model = |provider: &str, id: &str, name: &str| json!({"id": id, "providerID": provider, "name": name, "enabled": true, "variants": []});
    fake.set_models(vec![
        model("anthropic", "opus", "Opus"),
        model("local", "tiny", "Tiny"),
    ]);
    fake.set_default_model(Some(json!({"providerID": "anthropic", "id": "opus"})));
    fake.set_agents(vec![
        json!({"id": "build", "name": "Build", "mode": "primary", "hidden": false}),
    ]);
}

fn model_reading(session: &SessionInfo) -> Option<String> {
    session
        .uniji
        .settings
        .as_ref()?
        .iter()
        .find(|reading| reading.category == Some(SessionConfigOptionCategory::Model))
        .and_then(|reading| match &reading.value {
            SettingValue::Label(name) => Some(name.clone()),
            _ => None,
        })
}

/// A row nobody has opened names the model its session runs on, by the name `session/options`
/// gives it, and the location's default for a session that chose none.
#[tokio::test]
async fn an_unopened_row_carries_its_models_name() {
    let (fake, hub) = connected().await;
    stocked(&fake);
    fake.choose(
        ROOT,
        Some(json!({"providerID": "local", "id": "tiny"})),
        None,
    );

    let result = listed(
        &hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;

    let model = |id: &str| {
        model_reading(
            result
                .sessions
                .iter()
                .find(|session| session.id == id)
                .expect("listed"),
        )
    };
    assert_eq!(model(ROOT).as_deref(), Some("Tiny"));
    assert_eq!(
        model("ses_01JCCCCCCCCCCCCCCCCCCCCCCC").as_deref(),
        Some("Opus")
    );
}

/// A model chosen elsewhere for a listed session nobody has opened republishes its row.
/// `docs/protocol/session-state.md` § The row
#[tokio::test]
async fn an_unopened_sessions_model_change_republishes_its_row() {
    let (fake, hub) = connected().await;
    stocked(&fake);
    streaming(&fake).await;
    listed(
        &hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;
    let mut events = hub.events();
    let model = json!({"providerID": "local", "id": "tiny"});

    fake.choose(ROOT, Some(model.clone()), None);
    fake.emit(
        "session.model.selected",
        json!({"sessionID": ROOT, "model": model}),
    );

    let changed = next_changed(&mut events).await;
    assert_eq!(changed.id, ROOT);
    assert_eq!(model_reading(&changed).as_deref(), Some("Tiny"));
}

const NOTES: &str = "/Users/demo/notes";
const IN_NOTES: &str = "ses_01JCEEEEEEEEEEEEEEEEEEEEEE";

fn catalogue_reads_of(fake: &FakeOpenCode, directory: &str) -> usize {
    let query = format!("location%5Bdirectory%5D={}", directory.replace('/', "%2F"));
    fake.targets()
        .iter()
        .filter(|target| target.starts_with("/api/model") || target.starts_with("/api/agent"))
        .filter(|target| target.ends_with(&query))
        .count()
}

async fn list_all(hub: &uniji_opencode::Hub) {
    listed(
        hub,
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await;
}

/// A removed worktree answers 404 to every catalogue read, so listings stop asking.
#[tokio::test]
async fn a_location_that_answered_404_is_not_read_by_later_listings() {
    let (fake, hub) = connected().await;
    fake.remove_location(NOTES);
    list_all(&hub).await;
    let after_first = catalogue_reads_of(&fake, NOTES);
    assert!(after_first > 0);

    list_all(&hub).await;
    list_all(&hub).await;

    assert_eq!(catalogue_reads_of(&fake, NOTES), after_first);
    assert_eq!(
        catalogue_reads_of(&fake, "/Users/demo/Code/app"),
        9,
        "a location that answers is still read by each listing"
    );
}

#[tokio::test]
async fn opening_a_session_in_a_gone_location_reads_it_again() {
    let (fake, hub) = connected().await;
    fake.remove_location(NOTES);
    list_all(&hub).await;
    let before = catalogue_reads_of(&fake, NOTES);

    hub.open_session(
        uniji_protocol::session::OpenSessionRequest {
            session_id: IN_NOTES.into(),
            limit: None,
        },
        &uniji_server::snapshot::SnapshotHold::none(),
    )
    .await
    .expect("opened");

    assert!(catalogue_reads_of(&fake, NOTES) > before);
}

#[tokio::test]
async fn creating_a_session_in_a_gone_location_reads_it_and_listings_follow() {
    let (fake, hub) = connected().await;
    fake.remove_location(NOTES);
    list_all(&hub).await;
    let before = catalogue_reads_of(&fake, NOTES);
    fake.restore_location(NOTES);

    hub.new_session(uniji_protocol::session::NewSessionRequest {
        cwd: Some(NOTES.into()),
        ..uniji_protocol::session::NewSessionRequest::default()
    })
    .await
    .expect("started");
    let after_create = catalogue_reads_of(&fake, NOTES);
    assert!(after_create > before);

    list_all(&hub).await;

    assert!(catalogue_reads_of(&fake, NOTES) > after_create);
}

#[tokio::test]
async fn a_catalogue_read_that_fails_otherwise_is_retried_by_the_next_listing() {
    let (fake, hub) = connected().await;
    fake.fail_catalogue_reads(usize::MAX);
    list_all(&hub).await;
    let after_first = catalogue_reads_of(&fake, NOTES);
    fake.fail_catalogue_reads(0);

    list_all(&hub).await;

    assert!(catalogue_reads_of(&fake, NOTES) > after_first);
}

/// What is remembered of a gone location lasts only while a listed session names it.
#[tokio::test]
async fn a_gone_location_no_listing_names_is_forgotten() {
    let (fake, hub) = connected().await;
    fake.remove_location(NOTES);
    list_all(&hub).await;
    let pages = crate::common::pages();
    let without_notes = pages
        .iter()
        .map(|page| {
            page.iter()
                .filter(|row| row["location"]["directory"] != NOTES)
                .cloned()
                .collect()
        })
        .collect();
    fake.set_pages(without_notes);
    list_all(&hub).await;
    let before = catalogue_reads_of(&fake, NOTES);

    fake.set_pages(pages);
    list_all(&hub).await;

    assert!(catalogue_reads_of(&fake, NOTES) > before);
}
