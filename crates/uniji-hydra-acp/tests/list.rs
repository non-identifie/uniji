//! hydra's session list through the translator, against a scripted hydra.

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::event::Event;
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsRequestExt, ListSessionsResponse, OpenSessionRequest,
    SessionInfo, SessionState, SettingReading, SettingValue,
};
use uniji_protocol::session_options::SessionConfigOptionCategory;
use uniji_server::backend::Emitted;
use uniji_server::snapshot::SnapshotHold;

const TOKEN: &str = "secret";
const UPDATED_AT: &str = "2026-10-16T18:01:23.000Z";

fn row(id: &str, status: &str, busy: bool, awaiting_input: bool) -> Value {
    json!({
        "sessionId": id,
        "agentId": "claude-acp",
        "cwd": "/work",
        "title": format!("title of {id}"),
        "status": status,
        "busy": busy,
        "awaitingInput": awaiting_input,
        "attachedClients": 0,
        "updatedAt": UPDATED_AT,
    })
}

async fn listed(hub: &Hub) -> ListSessionsResponse {
    let reply = hub
        .list_sessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        )
        .await
        .expect("listed");
    serde_json::from_value(reply).expect("a session/list result")
}

fn find<'a>(listed: &'a ListSessionsResponse, id: &str) -> &'a SessionInfo {
    listed
        .sessions
        .iter()
        .find(|session| session.id == id)
        .unwrap_or_else(|| panic!("{id} is listed"))
}

fn pending(events: &mut broadcast::Receiver<Emitted>) -> Vec<Emitted> {
    std::iter::from_fn(|| events.try_recv().ok()).collect()
}

async fn connected(rows: &[Value]) -> (FakeHydra, Arc<Hub>) {
    let hydra = FakeHydra::start(TOKEN).await;
    for row in rows {
        hydra.put_row(row.clone());
    }
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

#[tokio::test]
async fn a_row_carries_title_cwd_activity_and_a_status_read_off_hydras_flags() {
    let (_hydra, hub) = connected(&[
        row("busy", "warm", true, false),
        row("asking", "warm", true, true),
        row("idle", "warm", false, false),
        row("cold", "cold", false, false),
    ])
    .await;

    let listed = listed(&hub).await;

    assert_eq!(*find(&listed, "busy").status(), SessionState::Running);
    assert_eq!(
        *find(&listed, "asking").status(),
        SessionState::RequiresAction
    );
    assert_eq!(*find(&listed, "idle").status(), SessionState::Idle);
    assert_eq!(*find(&listed, "cold").status(), SessionState::Asleep);
    let idle = find(&listed, "idle");
    assert_eq!(idle.title, "title of idle");
    assert_eq!(idle.cwd, Some(PathBuf::from("/work")));
    assert_eq!(idle.updated_at.as_deref(), Some(UPDATED_AT));
    assert_eq!(idle.uniji.adapter, "claude-acp");
}

#[tokio::test]
async fn a_row_takes_images() {
    let (_hydra, hub) = connected(&[row("idle", "warm", false, false)]).await;

    let listed = listed(&hub).await;

    let capabilities = &find(&listed, "idle").uniji.prompt_capabilities;
    assert!(capabilities.image.is_some());
    assert!(capabilities.audio.is_none());
    assert!(capabilities.embedded_context.is_none());
}

#[tokio::test]
async fn a_poll_asks_from_the_cursor_and_pushes_what_changed_and_what_went() {
    let (hydra, hub) = connected(&[
        row("kept", "cold", false, false),
        row("changing", "warm", false, false),
        row("going", "cold", false, false),
    ])
    .await;
    let before = listed(&hub).await.seq();
    let mut events = hub.events();

    hydra.put_row(row("changing", "warm", true, false));
    hydra.remove_row("going");
    hub.poll_sessions().await.expect("polled");

    let polls = hydra.polls();
    assert_eq!(polls[0], None);
    assert!(
        polls[1].is_some(),
        "the second poll sends the cursor: {polls:?}"
    );
    let pushed = pending(&mut events);
    let seqs: Vec<_> = pushed.iter().map(|(_, seq)| *seq).collect();
    assert_eq!(seqs, [Some(before + 1), Some(before + 2)]);
    assert!(matches!(
        &pushed[0].0,
        Event::SessionChanged(changed)
            if changed.session.id == "changing" && *changed.session.status() == SessionState::Running
    ));
    assert!(matches!(
        &pushed[1].0,
        Event::SessionDeleted(deleted) if deleted.session_id == "going"
    ));
    let after = listed(&hub).await;
    assert_eq!(after.seq(), before + 2);
    assert!(after.sessions.iter().all(|session| session.id != "going"));
}

#[tokio::test]
async fn a_row_hydra_resends_unchanged_pushes_nothing() {
    let (_hydra, hub) = connected(&[row("warm", "warm", false, false)]).await;
    let mut events = hub.events();

    hub.poll_sessions().await.expect("polled");

    assert_eq!(pending(&mut events).len(), 0);
}

#[tokio::test]
async fn a_warm_row_a_poll_leaves_out_goes_to_sleep() {
    let (hydra, hub) = connected(&[row("dozing", "warm", false, false)]).await;
    let mut events = hub.events();

    hydra.cool_unchanged("dozing");
    hub.poll_sessions().await.expect("polled");

    let pushed = pending(&mut events);
    assert!(
        pushed.iter().any(|(event, _)| matches!(
            event,
            Event::SessionChanged(changed)
                if changed.session.id == "dozing" && *changed.session.status() == SessionState::Asleep
        )),
        "{pushed:?}"
    );
}

#[tokio::test]
async fn a_reread_reads_the_whole_list_and_drops_a_row_hydra_no_longer_has() {
    let (hydra, hub) = connected(&[
        row("kept", "cold", false, false),
        row("gone", "cold", false, false),
    ])
    .await;
    hub.poll_sessions().await.expect("polled");
    let before = listed(&hub).await.seq();
    let mut events = hub.events();

    hydra.remove_row_unannounced("gone");
    hub.poll_sessions().await.expect("polled");
    assert!(
        listed(&hub).await.sessions.iter().any(|s| s.id == "gone"),
        "an incremental poll cannot see an unannounced removal"
    );

    let reply = hub
        .list_sessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include)
                .with_reread(true),
        )
        .await
        .expect("listed");
    let reread: ListSessionsResponse =
        serde_json::from_value(reply).expect("a session/list result");

    assert_eq!(
        hydra.polls().last(),
        Some(&None),
        "a reread sends no cursor"
    );
    let ids: Vec<_> = reread.sessions.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(ids, ["kept"]);
    assert_eq!(reread.seq(), before + 1);
    let pushed = pending(&mut events);
    assert!(matches!(
        pushed.as_slice(),
        [(Event::SessionDeleted(deleted), Some(seq))]
            if deleted.session_id == "gone" && *seq == before + 1
    ));
    hub.poll_sessions().await.expect("polled");
    assert!(
        hydra.polls().last().is_some_and(Option::is_some),
        "the poll after a reread resumes from the cursor it returned"
    );
}

#[tokio::test]
async fn a_recorded_session_that_goes_cold_lists_asleep_and_open() {
    let (hydra, hub) = connected(&[row("dozing", "warm", false, false)]).await;

    hydra.put_row(row("dozing", "cold", false, false));
    hub.poll_sessions().await.expect("polled");

    let listed = listed(&hub).await;
    let dozing = find(&listed, "dozing");
    assert_eq!(*dozing.status(), SessionState::Asleep);
    assert_eq!(dozing.uniji.archived_at, None);
}

fn model_reading(session: &SessionInfo) -> Option<SettingReading> {
    session
        .uniji
        .settings
        .iter()
        .flatten()
        .find(|reading| reading.category == Some(SessionConfigOptionCategory::Model))
        .cloned()
}

fn label(text: &str) -> SettingValue {
    SettingValue::Label(text.to_string())
}

#[tokio::test]
async fn a_row_carries_its_model_named_by_any_session_of_its_agent() {
    let with_model = |id: &str, status: &str, model: &str| {
        let mut row = row(id, status, false, false);
        row["currentModel"] = json!(model);
        row
    };
    let (hydra, hub) = connected(&[
        with_model("opened", "warm", "opus"),
        with_model("unopened", "cold", "opus"),
    ])
    .await;

    let before = listed(&hub).await;
    assert_eq!(
        model_reading(find(&before, "unopened")).map(|reading| reading.value),
        Some(label("opus")),
        "named by its id until a session of the agent declares the choices"
    );

    hydra.add_session("opened");
    hydra.declare(
        "opened",
        json!({"configOptions": [{
            "id": "model",
            "name": "Model",
            "category": "model",
            "type": "select",
            "currentValue": "opus",
            "options": [{"value": "opus", "name": "Opus"}, {"value": "sonnet", "name": "Sonnet"}],
        }]}),
    );
    hub.open_session(
        OpenSessionRequest {
            session_id: "opened".to_string(),
            limit: None,
        },
        &SnapshotHold::none(),
    )
    .await
    .expect("opens");

    let after = listed(&hub).await;
    let reading = model_reading(find(&after, "unopened")).expect("a model reading");
    assert_eq!(
        (reading.config_id.0.as_ref(), reading.name.as_str()),
        ("model", "Model")
    );
    assert_eq!(reading.value, label("Opus"));

    let mut events = hub.events();
    hydra.put_row(with_model("unopened", "cold", "sonnet"));
    hub.poll_sessions().await.expect("polled");

    let republished = pending(&mut events)
        .into_iter()
        .find_map(|(event, _)| match event {
            Event::SessionChanged(changed) if changed.session.id == "unopened" => {
                Some(changed.session)
            }
            _ => None,
        })
        .expect("the model change republishes the row");
    assert_eq!(
        model_reading(&republished).map(|reading| reading.value),
        Some(label("Sonnet"))
    );
}
