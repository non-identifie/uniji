use uniji_protocol::session::UnarchiveSessionRequest;

use super::*;

async fn hub_with_an_archived_agent() -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
    let listed = listing_compact();
    let mut archived = paseo_agent("a1", "claude");
    archived["archivedAt"] = json!("2026-10-11T12:00:00Z");
    hub_listing_for(&listed, archived).await
}

#[tokio::test]
async fn resuming_an_archived_session_is_refused_and_asks_paseo_to_load_nothing() {
    let (hub, requested) = hub_with_an_archived_agent().await;

    let refused = hub
        .resume(ResumeSessionRequest::of("a1"))
        .await
        .expect_err("refused");

    assert_eq!(refused.reason(), Some("sessionArchived"));
    assert!(!sent(&requested, "refresh_agent_request"));
    assert!(!sent(&requested, "list_commands_request"));
}

#[tokio::test]
async fn unarchiving_has_paseo_refresh_the_agent() {
    let (hub, requested) = hub_with_an_archived_agent().await;

    hub.unarchive(UnarchiveSessionRequest::new("a1"))
        .await
        .expect("unarchived");

    assert!(sent(&requested, "refresh_agent_request"));
}

/// Unarchives an agent Paseo fails to load, which it then reads as `after`.
async fn unarchived_without_loading(after: Value) -> Reply {
    let mut archived = paseo_agent("a1", "claude");
    archived["archivedAt"] = json!("2026-10-11T12:00:00Z");
    let answer = paseo_idle(vec![archived]);
    let (upstream, _) =
        crate::upstream::fake(
            move |request| match request["type"].as_str().unwrap_or_default() {
                "refresh_agent_request" => {
                    vec![json!({"type": "rpc_error", "payload": {"error": "lacks persistence"}})]
                }
                "fetch_agent_request" => {
                    vec![json!({"type": "reply", "payload": {"agent": after}})]
                }
                _ => answer(request),
            },
        );
    let hub = started(upstream).await;
    hub.unarchive(UnarchiveSessionRequest::new("a1")).await
}

#[tokio::test]
async fn unarchiving_an_agent_paseo_cannot_load_succeeds_once_it_is_unarchived() {
    unarchived_without_loading(paseo_agent("a1", "claude"))
        .await
        .expect("unarchived");
}

#[tokio::test]
async fn unarchiving_an_agent_paseo_leaves_archived_is_refused() {
    let mut archived = paseo_agent("a1", "claude");
    archived["archivedAt"] = json!("2026-10-11T12:00:00Z");

    unarchived_without_loading(archived)
        .await
        .expect_err("still archived");
}
