//! A hub against a fake server answering the fixture's pages.

use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use uniji_opencode::testing::FakeOpenCode;
use uniji_opencode::{Hub, Login};
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, OpenSessionRequest, OpenSessionResponse,
    SessionArchiveFilter,
};
use uniji_server::snapshot::SnapshotHold;

pub(crate) const TOKEN: &str = "1893456000.signature";
pub(crate) const SESSION: &str = "ses_1";

pub(crate) fn snapshots() -> insta::Settings {
    let mut settings = insta::Settings::clone_current();
    settings.set_omit_expression(true);
    settings.set_snapshot_path("snapshots");
    settings
}

pub(crate) fn pages() -> Vec<Vec<Value>> {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/sessions.json")).expect("fixture json");
    serde_json::from_value(fixture["pages"].clone()).expect("pages")
}

pub(crate) fn login(fake: &FakeOpenCode, token: &str) -> Login {
    Login {
        url: fake.url(),
        token: token.to_string(),
    }
}

pub(crate) async fn connected() -> (FakeOpenCode, Arc<Hub>) {
    let fake = FakeOpenCode::start(TOKEN).await;
    fake.set_pages(pages());
    let hub = Hub::connect(login(&fake, TOKEN)).await.expect("connects");
    (fake, hub)
}

pub(crate) async fn open(hub: &Hub, id: &str) -> Value {
    let request = OpenSessionRequest {
        session_id: id.into(),
        limit: None,
    };
    hub.open_session(request, &SnapshotHold::none())
        .await
        .expect("opened")
}

pub(crate) async fn opened(hub: &Hub, id: &str) -> OpenSessionResponse {
    serde_json::from_value(open(hub, id).await).expect("an opened session")
}

/// Every session the server lists, archived ones included.
pub(crate) async fn list_all(hub: &Hub) -> ListSessionsResponse {
    let every = ListSessionsRequest::default().archived(SessionArchiveFilter::Include);
    let reply = hub.list_sessions(every).await.expect("listed");
    serde_json::from_value(reply).expect("a sessions result")
}

pub(crate) async fn until(what: &str, ready: impl Fn() -> bool) {
    for _ in 0..200 {
        if ready() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

pub(crate) async fn streaming(fake: &FakeOpenCode) {
    until("the event stream", || fake.event_streams() == 1).await;
}

/// The session's turn started, so every event emitted before that one has been folded.
pub(crate) async fn until_running(hub: &Hub, id: &str) {
    for _ in 0..200 {
        if opened(hub, id).await.state.has_turn() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for the turn to run");
}

/// A hub holding [`SESSION`] open with no messages, its event stream connected.
pub(crate) async fn followed() -> (FakeOpenCode, Arc<Hub>) {
    let (fake, hub) = connected().await;
    hub.set_reconnect_delay(Duration::from_millis(20));
    fake.set_messages(SESSION, Vec::new());
    open(&hub, SESSION).await;
    streaming(&fake).await;
    (fake, hub)
}
