//! Pinning and marking read.

use crate::common;

use serde_json::{Value, json};
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, MarkReadRequest, SessionMark, SetMarkRequest,
};

use common::{connected, session};

fn seeded() -> Value {
    json!({
        "id": session(),
        "runtime_revision": 4,
        "runtime_generation": 7,
        "pinned": 0,
        "last_read_at": null,
    })
}

async fn listed(hub: &uniji_hermes::Hub) -> ListSessionsResponse {
    let reply = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    serde_json::from_value(reply).expect("a list result")
}

fn pin() -> SetMarkRequest {
    SetMarkRequest {
        session_id: session(),
        mark: SessionMark::Pinned,
    }
}

#[tokio::test]
async fn pinning_writes_a_fenced_patch() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.session_row(seeded());

    hub.set_mark(pin()).await.expect("pins");

    let patches = fake.patches();
    assert_eq!(patches.len(), 1, "{patches:?}");
    assert_eq!(patches[0]["pinned"], true);
    assert_eq!(patches[0]["expected_revision"], 4);
    assert_eq!(patches[0]["expected_generation"], 7);
    assert!(
        patches[0]["request_id"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
}

#[tokio::test]
async fn unpinning_writes_false() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.session_row(seeded());

    hub.set_mark(SetMarkRequest {
        session_id: session(),
        mark: SessionMark::Unmarked,
    })
    .await
    .expect("unpins");

    assert_eq!(fake.patches()[0]["pinned"], false);
}

#[tokio::test]
async fn a_conflict_reads_again_and_retries() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.session_row(seeded());
    fake.conflict_next(1);

    hub.set_mark(pin()).await.expect("pins on the second try");

    let patches = fake.patches();
    assert_eq!(patches.len(), 2, "{patches:?}");
    assert_ne!(patches[0]["request_id"], patches[1]["request_id"]);
}

#[tokio::test]
async fn a_moved_generation_reads_the_row_again() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.session_row(seeded());
    fake.stale_generation_next(1);

    hub.set_mark(pin()).await.expect("pins on the second try");

    assert_eq!(fake.patches().len(), 2);
}

#[tokio::test]
async fn three_conflicts_fail_and_keep_the_mark() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.session_row(seeded());
    fake.conflict_next(3);

    let refused = hub.set_mark(pin()).await.expect_err("gives up");

    assert_eq!(fake.patches().len(), 3);
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
    );
    let row = listed(&hub).await;
    assert!(
        row.sessions
            .iter()
            .all(|row| row.uniji.mark == SessionMark::Unmarked)
    );
}

#[tokio::test]
async fn parking_is_refused() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.session_row(seeded());

    let refused = hub
        .set_mark(SetMarkRequest {
            session_id: session(),
            mark: SessionMark::Parked,
        })
        .await
        .expect_err("Hermes holds no parked state");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
    assert_eq!(fake.patches(), Vec::<Value>::new());
}

#[tokio::test]
async fn reading_sets_the_watermark() {
    let (fake, hub) = connected().await;
    listed(&hub).await;
    fake.session_row(seeded());

    hub.mark_read(MarkReadRequest {
        session_id: session(),
    })
    .await
    .expect("marks");

    assert_eq!(fake.patches()[0]["unread"], false);
}

#[tokio::test]
async fn a_pinned_row_lists_as_pinned() {
    let (fake, hub) = connected().await;
    fake.list_rest(vec![json!({"id": session(), "pinned": 1})]);

    let rows = listed(&hub).await;

    let row = rows
        .sessions
        .iter()
        .find(|row| row.id == session())
        .expect("the row");
    assert_eq!(row.uniji.mark, SessionMark::Pinned);
}
