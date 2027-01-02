use uniji_protocol::session::SessionArchiveFilter;

use super::tests::{
    HEARD, Reports, USAGE, blob_of, embedded_fetch, kept_hub, listed_under, paseo, paseo_agent,
    paseo_idle, reloading_hub, transcript, usage_report, user_texts,
};
use super::*;
use crate::fixtures::{pumped, started};

fn removal(id: &str) -> Value {
    json!({"type": "agent_update", "payload": {"kind": "remove", "agentId": id}})
}

async fn once_deleted(events: &mut broadcast::Receiver<Emitted>) {
    tokio::time::timeout(HEARD, async {
        while !matches!(
            events.recv().await.expect("an event").0,
            Event::SessionDeleted(_)
        ) {}
    })
    .await
    .expect("deleted");
}

#[tokio::test]
async fn a_deleted_session_leaves_nothing_and_its_timeline_is_no_longer_subscribed() {
    let subscribed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (asked, answer) = (
        Arc::clone(&subscribed),
        paseo_idle(vec![
            paseo_agent("a1", "claude"),
            paseo_agent("a2", "claude"),
        ]),
    );
    let (upstream, _) = crate::upstream::fake(move |request| {
        if request["type"] == "agent.timeline.set_subscription.request" {
            asked
                .lock()
                .expect("unpoisoned")
                .push(request["agentIds"].clone());
        }
        answer(request)
    });
    let hub = started(upstream).await;
    let pushes = pumped(&hub);
    let mut events = hub.events.subscribe();
    hub.seed_known("a1").await.expect("opened");

    pushes.send(removal("a1")).expect("pump alive");
    once_deleted(&mut events).await;
    hub.seed_known("a2").await.expect("opened");

    assert_eq!(
        *subscribed.lock().expect("unpoisoned"),
        [json!(["a1"]), json!(["a2"])]
    );
    assert!(!hub.inner.lock().await.sessions.contains_key("a1"));
}

#[tokio::test]
async fn a_session_back_under_a_deleted_id_is_listed_and_read_afresh() {
    let (hub, pushes, reloaded, _) = reloading_hub(None).await;
    assert_eq!(user_texts(&transcript(&hub).await), ["before"]);
    let mut events = hub.events.subscribe();
    pushes.send(removal("a1")).expect("pump alive");
    once_deleted(&mut events).await;

    reloaded.store(true, Ordering::SeqCst);
    pushes
        .send(json!({"type": "agent_update", "payload": {
            "kind": "upsert", "agent": paseo_agent("a1", "claude"),
        }}))
        .expect("pump alive");
    tokio::time::timeout(HEARD, async {
        while hub.held("a1").await.is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("listed again");

    let listed = listed_under(&*hub.inner.lock().await, SessionArchiveFilter::Exclude);
    assert_eq!(listed, ["a1"]);
    assert_eq!(user_texts(&transcript(&hub).await), ["before", "after"]);
}

#[tokio::test]
async fn a_session_deleted_while_its_history_is_read_stays_deleted() {
    let delayed = Some(("fetch_agent_timeline_request", Duration::from_millis(200)));
    let history = json!({"type": "reply", "payload": {"entries": [], "hasNewer": false}});
    let refusal = json!({"type": "rpc_error", "payload": {"error": "Agent not found"}});
    for reply in [history, refusal] {
        let answer = paseo_idle(vec![paseo_agent("a1", "claude")]);
        let (upstream, _) = crate::upstream::fake_delaying(delayed, move |request| {
            if request["type"] == "fetch_agent_timeline_request" {
                return vec![reply.clone()];
            }
            answer(request)
        });
        let hub = started(upstream).await;
        let opening = tokio::spawn({
            let hub = Arc::clone(&hub);
            async move { hub.seed_known("a1").await }
        });
        tokio::time::timeout(HEARD, async {
            loop {
                let mut inner = hub.inner.lock().await;
                if matches!(inner.sessions["a1"].fold, Fold::Reading { .. }) {
                    Hub::remove(&mut inner, "a1", &mut Vec::new());
                    return;
                }
                drop(inner);
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the open fetches the history");

        let refused = opening.await.expect("joined").expect_err("deleted");
        assert_eq!(refused.message, RpcError::unknown_session("a1").message);
        assert!(!hub.inner.lock().await.sessions.contains_key("a1"));
    }
}

#[tokio::test]
async fn what_answers_after_a_deletion_does_not_bring_the_session_back() {
    let reports: Reports = Arc::new(std::sync::Mutex::new(vec![usage_report("claude:a", 31.0)]));
    let answer = paseo(vec![paseo_agent("a1", "claude")], &reports);
    let (upstream, requested) =
        crate::upstream::fake(move |request| match request["type"].as_str() {
            Some("fetch_agent_request") => vec![json!({"type": "reply", "payload": {
                "agent": paseo_agent("a1", "claude"),
            }})],
            Some("checkout_status_request") => vec![json!({"type": "reply", "payload": {
                "cwd": request["cwd"], "isGit": true, "isPaseoOwnedWorktree": true,
                "repoRoot": request["cwd"], "currentBranch": "main",
            }})],
            Some("paseo_worktree_archive_request") => vec![json!({"type": "reply", "payload": {
                "success": false, "error": {"message": "dirty"},
            }})],
            _ => answer(request),
        });
    let hub = Hub::start(upstream, USAGE).await.expect("started");
    let agent = hub.held("a1").await.expect("listed");
    hub.ensure_checkout(&agent.cwd).await;
    Hub::remove(&mut *hub.inner.lock().await, "a1", &mut Vec::new());

    hub.adopt("a1").await;
    hub.hand_back_worktree(&agent).await;
    hub.listed_commands("a1").await;
    hub.resolve_account("a1".into(), "claude".into()).await;
    Arc::clone(&hub).refresh_headline("a1".into(), 1).await;
    let prompt = map::paseo_prompt(&[], |_| None).expect("a prompt");
    hub.send_message("a1", &prompt, None, None)
        .await
        .expect("sent");

    let handed_back = "paseo_worktree_archive_request".to_string();
    assert!(requested.lock().expect("unpoisoned").contains(&handed_back));
    let listed = hub.list_accounts(&SnapshotHold::none()).await;
    assert_eq!(listed.accounts.len(), 1, "the account was named");
    assert!(!hub.inner.lock().await.sessions.contains_key("a1"));
}

/// `a1`'s upload `u1` and `a2`'s `u2`, both of a file still on disk.
async fn keep_uploads(hub: &Hub, dir: &Path) {
    let path = dir.join("a.txt");
    std::fs::write(&path, "hi").expect("writes");
    let kept = &mut hub.inner.lock().await.kept;
    for (session, id) in [("a1", "u1"), ("a2", "u2")] {
        let file = json!({"type": "uploaded_file", "id": id, "mimeType": "text/plain",
            "path": path.display().to_string()});
        kept.keep_upload(session, id.into(), file);
    }
}

async fn fetched(hub: &Hub, id: &str) -> Reply {
    embedded_fetch(hub, &uniji_protocol::prompt::upload_uri(id), None).await
}

fn record(state: &Path, id: &str) -> PathBuf {
    state.join("uploads").join(format!("{id}.json"))
}

#[tokio::test]
async fn a_session_deleted_in_paseo_drops_its_uploads_alone() {
    let state = tempfile::tempdir().expect("a temp dir");
    let host = tempfile::tempdir().expect("a temp dir");
    let hub = kept_hub(state.path(), Vec::new(), None).await;
    keep_uploads(&hub, host.path()).await;
    assert!(record(state.path(), "u1").exists());
    let pushes = pumped(&hub);
    let mut events = hub.events.subscribe();

    pushes.send(removal("a1")).expect("pump alive");
    once_deleted(&mut events).await;

    let refused = fetched(&hub, "u1").await.expect_err("dropped");
    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
    assert!(!record(state.path(), "u1").exists());
    assert_eq!(blob_of(fetched(&hub, "u2").await).0, b"hi");
    assert!(record(state.path(), "u2").exists());
}

#[tokio::test]
async fn a_deletion_drops_the_uploads_before_paseos_push_is_folded() {
    let state = tempfile::tempdir().expect("a temp dir");
    let host = tempfile::tempdir().expect("a temp dir");
    let hub = kept_hub(state.path(), Vec::new(), None).await;
    keep_uploads(&hub, host.path()).await;

    hub.delete(DeleteSessionRequest::new("a1"))
        .await
        .expect("deleted");

    let refused = fetched(&hub, "u1").await.expect_err("dropped");
    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
    assert!(!record(state.path(), "u1").exists());
    assert_eq!(blob_of(fetched(&hub, "u2").await).0, b"hi");
}

#[tokio::test]
async fn a_deletion_paseo_refuses_keeps_the_uploads() {
    let state = tempfile::tempdir().expect("a temp dir");
    let host = tempfile::tempdir().expect("a temp dir");
    let hub = kept_hub(state.path(), Vec::new(), Some("delete_agent_request")).await;
    keep_uploads(&hub, host.path()).await;

    hub.delete(DeleteSessionRequest::new("a1"))
        .await
        .expect_err("Paseo refuses");

    assert_eq!(blob_of(fetched(&hub, "u1").await).0, b"hi");
}

#[tokio::test]
async fn an_upload_outlived_by_its_session_is_not_kept() {
    let state = tempfile::tempdir().expect("a temp dir");
    let delayed = Some(("file.upload.request", Duration::from_millis(200)));
    let answer = paseo_idle(vec![paseo_agent("a1", "claude")]);
    let (upstream, requested) = crate::upstream::fake_delaying(delayed, move |request| {
        if request["type"] == "file.upload.request" {
            return vec![json!({"type": "reply", "payload": {"file": {"id": "u1", "path": "/p"}}})];
        }
        answer(request)
    });
    let kept = Kept::open(state.path().to_path_buf());
    let hub = Hub::start_hosted(upstream, ServerInfo::default(), Host::local(), kept)
        .await
        .expect("started");
    let uploading = tokio::spawn({
        let hub = Arc::clone(&hub);
        let params = serde_json::from_value(json!({"sessionId": "a1", "name": "a.txt",
            "mimeType": "text/plain", "data": "aGk="}))
        .expect("an upload");
        async move { hub.upload(params).await }
    });
    tokio::time::timeout(HEARD, async {
        while !locked(&requested).contains(&"file.upload.request".to_string()) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("Paseo is sent the file");

    Hub::remove(&mut *hub.inner.lock().await, "a1", &mut Vec::new());

    let refused = uploading.await.expect("joined").expect_err("deleted");
    assert_eq!(refused.message, RpcError::unknown_session("a1").message);
    assert!(hub.inner.lock().await.kept.upload("u1").is_none());
    assert!(!record(state.path(), "u1").exists());
}
