use insta::assert_json_snapshot;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::prompt::PromptRequestExt;
use uniji_protocol::session::{SessionArchiveFilter, SessionUsage};

use super::*;
use crate::fixtures::{paseo_listing_one_agent, pumped, started, started_as_app};
use crate::snapshot;

mod archive;
mod protocol;
mod titles;

#[tokio::test(start_paused = true)]
async fn the_relays_own_reason_for_ending_is_the_pumps() {
    use tokio_tungstenite::tungstenite::{self, Message};

    let (paseo, stream) = futures::channel::mpsc::unbounded();
    let server_info = json!({"type": "session", "message": {"type": "status", "payload": {
        "status": "server_info",
    }}});
    paseo
        .unbounded_send(Ok(Message::text(server_info.to_string())))
        .expect("open");
    let hello = crate::upstream::Hello {
        client_id: "client-test".into(),
        client_type: "mobile",
        password: None,
    };
    let (upstream, pushes, info) =
        Upstream::connect_over(futures::sink::drain(), stream, &hello, None, None)
            .await
            .expect("connects");
    let hub = Hub::open_hosted(
        upstream,
        info,
        Host::default(),
        Kept::default(),
        Arc::default(),
    )
    .await;
    paseo
        .unbounded_send(Err(tungstenite::Error::Io(std::io::Error::other(
            crate::relay::LinkEnded("the relay stopped answering".into()),
        ))))
        .expect("open");

    let ended = tokio::time::timeout(Duration::from_secs(5), hub.pump(pushes))
        .await
        .expect("ended in time")
        .expect_err("ended with a reason");
    assert_eq!(ended.to_string(), "the relay stopped answering");
}

fn request() -> PermissionRequest {
    serde_json::from_value(json!({
        "id": "permission-1", "provider": "claude", "name": "Bash", "kind": "tool",
    }))
    .expect("request")
}

fn requested(out: &[Emitted]) -> usize {
    out.iter()
        .filter(|(event, _)| matches!(event, Event::PermissionRequested(_)))
        .count()
}

fn agent(id: &str, updated_at: &str) -> AgentSnapshot {
    agent_with(id, json!({"updatedAt": updated_at}))
}

fn headlines(out: &[Emitted]) -> Vec<(Option<String>, Option<Seq>)> {
    out.iter()
        .filter_map(|(event, seq)| match event {
            Event::SessionChanged(changed) => Some((changed.session.uniji.headline.clone(), *seq)),
            _ => None,
        })
        .collect()
}

fn archived(id: &str) -> AgentSnapshot {
    AgentSnapshot {
        archived_at: Some("2026-09-28T15:00:00Z".to_string()),
        ..agent(id, "2026-09-28T14:01:00Z")
    }
}

fn changed_rows(out: &[Emitted]) -> Vec<SessionInfo> {
    out.iter()
        .filter_map(|(event, _)| match event {
            Event::SessionChanged(changed) => Some(changed.session.clone()),
            _ => None,
        })
        .collect()
}

pub(super) fn listed_under(inner: &Inner, filter: SessionArchiveFilter) -> Vec<String> {
    Hub::list_of(inner, &ListSessionsRequest::default().archived(filter))
        .sessions
        .into_iter()
        .map(|session| session.id)
        .collect()
}

fn agent_with(id: &str, extra: Value) -> AgentSnapshot {
    let mut value = json!({
        "id": id, "provider": "claude", "cwd": "/w", "createdAt": "2026-09-28T14:00:00Z",
        "updatedAt": "2026-09-28T14:01:00Z", "status": "idle",
    });
    if let (Some(base), Value::Object(extra)) = (value.as_object_mut(), extra) {
        base.extend(extra);
    }
    serde_json::from_value(value).expect("agent")
}

fn model_reading(row: &SessionInfo) -> Option<uniji_protocol::session::SettingValue> {
    row.uniji
        .settings
        .as_ref()?
        .iter()
        .find(|reading| reading.name == "Model")
        .map(|reading| reading.value.clone())
}

fn opus_entries() -> Vec<ProviderEntry> {
    serde_json::from_value(json!([{
        "provider": "claude", "status": "ready",
        "models": [{"id": "claude-opus-5-5", "label": "Opus 5.5"}],
    }]))
    .expect("entries")
}

fn checkout_status(cwd: &str, branch: &str) -> CheckoutStatus {
    serde_json::from_value(json!({
        "cwd": cwd, "isGit": true, "isPaseoOwnedWorktree": false, "repoRoot": cwd,
        "mainRepoRoot": null, "currentBranch": branch, "isDirty": false,
    }))
    .expect("checkout status")
}

fn held_on(inner: &mut Inner, id: &str, cwd: &str) {
    inner
        .checkouts
        .entry(cwd.to_string())
        .or_insert_with(|| Some(checkout_status(cwd, "main")));
    Hub::upsert(inner, agent_with(id, json!({"cwd": cwd})), &mut Vec::new());
}

fn branch_of(row: &SessionInfo) -> Option<String> {
    row.uniji.checkout.as_ref()?.branch.clone()
}

#[test]
fn a_checkout_push_updates_every_row_on_its_cwd() {
    let mut inner = Inner::default();
    held_on(&mut inner, "a1", "/w");
    held_on(&mut inner, "a2", "/w");
    held_on(&mut inner, "a3", "/v");
    let mut out = Vec::new();
    Hub::checkout_changed(&mut inner, checkout_status("/w", "feat/x"), &mut out);

    let mut rows: Vec<(String, Option<String>)> = changed_rows(&out)
        .iter()
        .map(|row| (row.id.clone(), branch_of(row)))
        .collect();
    rows.sort();
    assert_eq!(
        rows,
        [
            ("a1".to_string(), Some("feat/x".to_string())),
            ("a2".to_string(), Some("feat/x".to_string())),
        ]
    );
}

fn resolved(out: &[Emitted]) -> usize {
    out.iter()
        .filter(|(event, _)| matches!(event, Event::PermissionResolved(_)))
        .count()
}

#[test]
fn a_checkout_push_leaves_a_streamed_permission_pending() {
    let mut inner = Inner::default();
    held_on(&mut inner, "a1", "/w");
    Hub::permission_requested(&mut inner, "a1", request(), &mut Vec::new());
    let mut out = Vec::new();
    Hub::checkout_changed(&mut inner, checkout_status("/w", "feat/x"), &mut out);

    assert_eq!(resolved(&out), 0);
    assert!(inner.permissions.contains_key("permission-1"));
}

#[test]
fn a_catalog_leaves_a_streamed_permission_pending() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    Hub::permission_requested(&mut inner, "a1", request(), &mut Vec::new());
    let mut out = Vec::new();
    Hub::take_catalogs(&mut inner, &opus_entries(), &mut out);

    assert_eq!(resolved(&out), 0);
    assert!(inner.permissions.contains_key("permission-1"));
}

#[test]
fn a_push_for_an_unheld_cwd_is_ignored() {
    let mut inner = Inner::default();
    held_on(&mut inner, "a1", "/w");
    let mut out = Vec::new();
    Hub::checkout_changed(&mut inner, checkout_status("/elsewhere", "x"), &mut out);
    assert_eq!(changed_rows(&out), []);
    assert!(!inner.checkouts.contains_key("/elsewhere"));
}

#[test]
fn a_checkout_without_pushes_keeps_its_baseline() {
    let mut inner = Inner::default();
    held_on(&mut inner, "a1", "/w");
    Hub::upsert(
        &mut inner,
        agent_with("a1", json!({"cwd": "/w", "title": "renamed"})),
        &mut Vec::new(),
    );
    assert_eq!(
        branch_of(inner.summary("a1").expect("a row")),
        Some("main".to_string())
    );
    assert_eq!(inner.summary("a1").expect("a row").repo(), Some("w"));
}

#[test]
fn a_checkout_that_stops_being_git_clears_the_repo() {
    let mut inner = Inner::default();
    held_on(&mut inner, "a1", "/w");
    let gone: CheckoutStatus =
        serde_json::from_value(json!({"cwd": "/w", "isGit": false, "repoRoot": null}))
            .expect("checkout status");
    let mut out = Vec::new();
    Hub::checkout_changed(&mut inner, gone, &mut out);

    let rows = changed_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].repo(), None);
    assert_eq!(
        rows[0].uniji.checkout.as_ref().map(|c| c.is_git),
        Some(false)
    );
}

#[tokio::test]
async fn a_refused_checkout_subscription_is_not_fatal() {
    let (upstream, requested) =
        crate::upstream::fake(
            |request| match request["type"].as_str().unwrap_or_default() {
                "fetch_agents_request" => {
                    vec![json!({"type": "fetch_agents_response", "payload": {
                        "entries": [], "pageInfo": {"hasMore": false},
                    }})]
                }
                "session.events.set_subscription.request" => vec![json!({
                    "type": "rpc_error", "payload": {"error": "unknown request"},
                })],
                _ => vec![json!({"type": "reply", "payload": {"entries": []}})],
            },
        );
    started(upstream).await;
    assert!(
        requested
            .lock()
            .expect("unpoisoned")
            .iter()
            .any(|kind| kind == "session.events.set_subscription.request")
    );
}

/// A Paseo whose agent pages answer `hasMore` with `next_cursor` on every
/// page after the first, and the count of agent pages it was asked for.
async fn paged_hub(next_cursor: Option<&'static str>) -> (Arc<Hub>, impl Fn() -> usize) {
    let (upstream, requested) =
        crate::upstream::fake(
            move |request| match request["type"].as_str().unwrap_or_default() {
                "fetch_agents_request" => {
                    let cursor = request["page"]["cursor"].as_str();
                    let next = match cursor {
                        None => Some("c1"),
                        Some(_) => next_cursor,
                    };
                    vec![json!({"type": "fetch_agents_response", "payload": {
                        "entries": [{"page": cursor}],
                        "pageInfo": {"hasMore": true, "nextCursor": next},
                    }})]
                }
                _ => vec![json!({"type": "reply", "payload": {"entries": []}})],
            },
        );
    let hub = tokio::time::timeout(
        Duration::from_secs(5),
        Hub::start(upstream, ServerInfo::default()),
    )
    .await
    .expect("startup's listing ends")
    .expect("started");
    let pages = move || times(&requested, "fetch_agents_request");
    (hub, pages)
}

#[tokio::test]
async fn listing_agents_stops_on_a_repeated_cursor() {
    let (hub, pages) = paged_hub(Some("c1")).await;
    let before = pages();

    let mut read = AgentRead::default();
    tokio::time::timeout(
        Duration::from_secs(5),
        hub.read_agent_pages(false, &mut read),
    )
    .await
    .expect("the listing ends")
    .expect("read");

    assert!(read.cut_short, "a listing cut short is not a whole one");
    assert_eq!(
        pages() - before,
        2,
        "the first page and the one at `c1`, once"
    );
}

#[tokio::test]
async fn listing_agents_stops_on_a_missing_cursor() {
    let (hub, pages) = paged_hub(None).await;
    let before = pages();

    let mut read = AgentRead::default();
    tokio::time::timeout(
        Duration::from_secs(5),
        hub.read_agent_pages(false, &mut read),
    )
    .await
    .expect("the listing ends")
    .expect("read");

    assert!(read.cut_short, "a listing cut short is not a whole one");
    assert_eq!(pages() - before, 2, "the first page and the one at `c1`");
}

#[tokio::test]
async fn a_reread_cut_short_keeps_the_agents_it_never_reached() {
    let cut_short = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let cutting = Arc::clone(&cut_short);
    let agent = |id: &str| {
        json!({"agent": {
            "id": id, "provider": "claude", "cwd": "/w", "createdAt": "2026-09-28T14:00:00Z",
            "updatedAt": "2026-09-28T14:01:00Z", "status": "idle",
        }})
    };
    let (upstream, _requested) =
        crate::upstream::fake(
            move |request| match request["type"].as_str().unwrap_or_default() {
                "fetch_agents_request" => {
                    let payload = match request["page"]["cursor"].as_str() {
                        None => json!({
                            "entries": [agent("a1")],
                            "pageInfo": {"hasMore": true, "nextCursor": "c1"},
                        }),
                        Some(_) if cutting.load(std::sync::atomic::Ordering::SeqCst) => json!({
                            "entries": [],
                            "pageInfo": {"hasMore": true, "nextCursor": "c1"},
                        }),
                        Some(_) => json!({
                            "entries": [agent("a2")],
                            "pageInfo": {"hasMore": false},
                        }),
                    };
                    vec![json!({"type": "fetch_agents_response", "payload": payload})]
                }
                _ => vec![json!({"type": "reply", "payload": {"entries": []}})],
            },
        );
    let hub = started(upstream).await;
    assert!(hub.inner.lock().await.summary("a2").is_some());
    cut_short.store(true, std::sync::atomic::Ordering::SeqCst);

    let reread = tokio::time::timeout(Duration::from_secs(5), hub.reread_agents())
        .await
        .expect("the re-read ends");

    assert!(reread.is_err(), "a re-read cut short fails");
    assert!(
        hub.inner.lock().await.summary("a2").is_some(),
        "an agent past the pages read is not deleted"
    );
}

async fn listed_partial(hub: &Hub, reread: bool) -> (Vec<String>, bool) {
    let params: ListSessionsRequest =
        serde_json::from_value(json!({"_meta": {"sh.uniji/sessionList": {"reread": reread}}}))
            .expect("list request");
    let listed = hub.list_sessions(params).await.expect("listed");
    let ids = listed["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .map(|row| row["sessionId"].as_str().expect("an id").to_owned())
        .collect();
    let partial = listed["_meta"]["sh.uniji/sessionList"]["partial"] == true;
    (ids, partial)
}

#[tokio::test]
async fn a_failed_reread_answers_partial() {
    let refusing = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let refuses = Arc::clone(&refusing);
    let (upstream, _requested) = crate::upstream::fake(move |request| {
        if request["type"] == "fetch_agents_request"
            && refuses.load(std::sync::atomic::Ordering::SeqCst)
        {
            return vec![json!({"type": "rpc_error", "payload": {"error": "busy"}})];
        }
        paseo_listing_one_agent(request)
    });
    let hub = started(upstream).await;
    let held = vec!["a1".to_owned()];
    assert_eq!(listed_partial(&hub, false).await, (held.clone(), false));

    refusing.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(listed_partial(&hub, true).await, (held.clone(), true));
    assert_eq!(listed_partial(&hub, false).await, (held.clone(), true));

    refusing.store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(listed_partial(&hub, true).await, (held.clone(), false));
    assert_eq!(listed_partial(&hub, false).await, (held, false));
}

#[tokio::test]
async fn a_first_read_cut_short_answers_partial() {
    let (hub, _pages) = paged_hub(Some("c1")).await;

    assert!(listed_partial(&hub, false).await.1);
}

#[test]
fn a_catalog_arriving_relabels_listed_sessions() {
    let mut inner = Inner::default();
    Hub::upsert(
        &mut inner,
        agent_with("a1", json!({"model": "qwen3.8-27b"})),
        &mut Vec::new(),
    );
    assert_eq!(
        model_reading(inner.summary("a1").expect("a row")),
        Some(uniji_protocol::session::SettingValue::Label(
            "qwen3.8-27b".to_string()
        ))
    );

    let entries: Vec<ProviderEntry> = serde_json::from_value(json!([{
        "provider": "claude", "status": "ready",
        "models": [{"id": "qwen3.8-27b", "label": "Qwen 3.8 27B"}],
    }]))
    .expect("entries");
    let mut out = Vec::new();
    Hub::take_catalogs(&mut inner, &entries, &mut out);

    let rows = changed_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        model_reading(&rows[0]),
        Some(uniji_protocol::session::SettingValue::Label(
            "Qwen 3.8 27B".to_string()
        ))
    );
}

#[test]
fn an_unchanged_catalog_pushes_nothing() {
    let mut inner = Inner::default();
    Hub::upsert(
        &mut inner,
        agent_with("a1", json!({"model": "claude-opus-5-5"})),
        &mut Vec::new(),
    );
    Hub::take_catalogs(&mut inner, &opus_entries(), &mut Vec::new());
    let mut out = Vec::new();
    Hub::take_catalogs(&mut inner, &opus_entries(), &mut out);
    assert_eq!(changed_rows(&out), []);
}

#[test]
fn a_mode_change_pushes_the_new_reading() {
    let modes = json!([{"id": "auto", "label": "Auto"}, {"id": "plan", "label": "Plan"}]);
    let mut inner = Inner::default();
    Hub::upsert(
        &mut inner,
        agent_with(
            "a1",
            json!({"currentModeId": "auto", "availableModes": modes}),
        ),
        &mut Vec::new(),
    );
    let mut out = Vec::new();
    Hub::upsert(
        &mut inner,
        agent_with(
            "a1",
            json!({"currentModeId": "plan", "availableModes": modes}),
        ),
        &mut out,
    );

    let rows = changed_rows(&out);
    assert_eq!(rows.len(), 1);
    let settings = rows[0].uniji.settings.clone().expect("settings");
    assert_eq!(
        settings[0].value,
        uniji_protocol::session::SettingValue::Label("Plan".to_string())
    );
}

#[test]
fn a_turn_starting_pushes_its_start() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    let mut out = Vec::new();
    Hub::upsert(
        &mut inner,
        agent_with(
            "a1",
            json!({"status": "running", "activeTurn": {"turnId": "t", "startedAt": "2026-09-28T14:02:00Z"}}),
        ),
        &mut out,
    );

    let rows = changed_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].uniji.turn_started_at, Some(1_790_604_120_000));
    assert_eq!(rows[0].uniji.state, Some(SessionState::Running));

    let mut out = Vec::new();
    Hub::upsert(&mut inner, agent("a1", "2026-09-28T14:03:00Z"), &mut out);
    let rows = changed_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].uniji.state,
        Some(SessionState::Idle),
        "the turn's end"
    );
}

#[test]
fn an_archived_agent_is_listed_as_closed() {
    let mut inner = Inner::default();
    Hub::upsert(&mut inner, archived("a1"), &mut Vec::new());
    listed(&mut inner, "a2");

    assert_eq!(listed_under(&inner, SessionArchiveFilter::Exclude), ["a2"]);
    assert_eq!(listed_under(&inner, SessionArchiveFilter::Only), ["a1"]);
    let mut every = listed_under(&inner, SessionArchiveFilter::Include);
    every.sort();
    assert_eq!(every, ["a1", "a2"]);
    let plain: Vec<String> = Hub::list_of(&inner, &ListSessionsRequest::default())
        .sessions
        .into_iter()
        .map(|row| row.id)
        .collect();
    assert_eq!(plain, ["a2"]);
}

#[test]
fn an_agent_archived_upstream_pushes_its_closed_row() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    let mut out = Vec::new();
    Hub::upsert(&mut inner, archived("a1"), &mut out);

    let rows = changed_rows(&out);
    assert_eq!(rows.len(), 1);
    assert!(rows[0].uniji.archived_at.is_some());
}

fn subagent(parent: &str, id: &str, status: &str) -> Value {
    json!({
        "kind": "upsert",
        "subagent": {
            "id": id, "parentAgentId": parent, "provider": "claude", "title": null,
            "description": null, "status": status, "createdAt": "2026-10-11T12:00:00Z",
            "updatedAt": "2026-10-11T12:00:00Z", "toolCallId": null,
        },
    })
}

fn subagent_update(inner: &mut Inner, payload: Value) -> Vec<Emitted> {
    let update = serde_json::from_value(payload).expect("an update");
    let mut out = Vec::new();
    Hub::subagents_changed(inner, update, &mut out);
    out
}

fn hello(password: Option<&str>) -> Value {
    crate::wire::hello(&crate::wire::Hello {
        client_id: "x".into(),
        client_type: "cli",
        password: password.map(str::to_string),
    })
}

#[test]
fn the_hello_asks_for_provider_subagents() {
    assert_eq!(
        hello(None)["capabilities"]["provider_subagents"],
        json!(true)
    );
}

#[test]
fn the_hello_carries_a_password_only_when_given() {
    assert_eq!(hello(None).get("auth"), None);
    assert_eq!(
        hello(Some("pw"))["auth"],
        json!({"kind": "password", "password": "pw"})
    );
}

#[test]
fn a_running_subagent_upsert_counts_as_background() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    let out = subagent_update(&mut inner, subagent("a1", "s1", "running"));
    let rows = changed_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].uniji.background, Some(1));
}

#[test]
fn nested_subagents_are_counted() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    subagent_update(&mut inner, subagent("a1", "s1", "running"));
    let mut nested = subagent("a1", "s2", "running");
    nested["subagent"]["parentSubagentId"] = json!("s1");
    let out = subagent_update(&mut inner, nested);
    assert_eq!(changed_rows(&out)[0].uniji.background, Some(2));
}

#[test]
fn a_finished_subagent_leaves_background() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    for id in ["s1", "s2", "s3"] {
        subagent_update(&mut inner, subagent("a1", id, "running"));
    }
    subagent_update(&mut inner, subagent("a1", "s1", "completed"));
    subagent_update(&mut inner, subagent("a1", "s2", "failed"));
    let out = subagent_update(
        &mut inner,
        json!({"kind": "remove", "parentAgentId": "a1", "subagentId": "s3"}),
    );
    assert_eq!(changed_rows(&out)[0].uniji.background, None);
}

#[test]
fn an_unchanged_count_publishes_nothing() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    subagent_update(&mut inner, subagent("a1", "s1", "running"));
    let out = subagent_update(&mut inner, subagent("a1", "s1", "running"));
    assert_eq!(changed_rows(&out), []);
}

#[test]
fn a_subagent_before_its_agent_is_kept_for_it() {
    let mut inner = Inner::default();
    let out = subagent_update(&mut inner, subagent("b1", "s1", "running"));
    assert_eq!(out.len(), 0);
    let mut out = Vec::new();
    Hub::upsert(&mut inner, agent("b1", "2026-09-28T14:01:00Z"), &mut out);
    assert_eq!(changed_rows(&out)[0].uniji.background, Some(1));
}

#[test]
fn a_removed_agent_forgets_its_subagents() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    subagent_update(&mut inner, subagent("a1", "s1", "running"));
    Hub::remove(&mut inner, "a1", &mut Vec::new());
    let mut out = Vec::new();
    Hub::upsert(&mut inner, agent("a1", "2026-09-28T14:01:00Z"), &mut out);
    assert_eq!(changed_rows(&out)[0].uniji.background, None);
}

#[test]
fn a_subagent_whose_parent_was_never_listed_is_forgotten() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    subagent_update(&mut inner, subagent("a1", "s1", "running"));
    subagent_update(&mut inner, subagent("b1", "s2", "running"));

    Hub::forget_unlisted_subagents(&mut inner);

    assert_eq!(inner.sessions["a1"].background(), Some(1));
    let mut out = Vec::new();
    Hub::upsert(&mut inner, agent("b1", "2026-09-28T14:01:00Z"), &mut out);
    assert_eq!(changed_rows(&out)[0].uniji.background, None);
}

#[test]
fn a_timeline_frame_is_ignored() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    let out = subagent_update(
        &mut inner,
        json!({"kind": "timeline", "parentAgentId": "a1", "subagentId": "s1",
               "provider": "claude", "item": {}, "timestamp": "x", "seq": 0, "epoch": "e"}),
    );
    assert_eq!(out.len(), 0);
}

#[test]
fn an_attention_cleared_upstream_pushes_the_row_without_unread() {
    let finished = json!({
        "requiresAttention": true, "attentionReason": "finished",
        "attentionTimestamp": "2026-09-28T14:01:00Z",
    });
    let mut inner = Inner::default();
    let mut out = Vec::new();
    Hub::upsert(&mut inner, agent_with("a1", finished), &mut out);
    assert!(changed_rows(&out)[0].uniji.unread_since.is_some());

    let mut out = Vec::new();
    let read = json!({"requiresAttention": false});
    Hub::upsert(&mut inner, agent_with("a1", read), &mut out);
    assert_eq!(changed_rows(&out)[0].uniji.unread_since, None);
}

#[test]
fn an_unarchived_agent_returns_to_the_active_list() {
    let mut inner = Inner::default();
    Hub::upsert(&mut inner, archived("a1"), &mut Vec::new());
    let mut out = Vec::new();
    Hub::upsert(&mut inner, agent("a1", "2026-09-28T16:00:00Z"), &mut out);

    assert_eq!(changed_rows(&out)[0].uniji.archived_at, None);
    assert_eq!(listed_under(&inner, SessionArchiveFilter::Exclude), ["a1"]);
}

#[test]
fn an_agent_removed_upstream_pushes_session_deleted() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    let before = inner.sessions_seq;
    let mut out = Vec::new();
    Hub::remove(&mut inner, "a1", &mut out);

    assert!(matches!(
        out.as_slice(),
        [(Event::SessionDeleted(deleted), Some(seq))]
            if deleted.session_id == "a1" && *seq == before + 1
    ));
    assert_eq!(
        listed_under(&inner, SessionArchiveFilter::Include),
        [] as [String; 0]
    );
}

#[test]
fn removing_an_unknown_agent_pushes_nothing() {
    let mut inner = Inner::default();
    let mut out = Vec::new();
    Hub::remove(&mut inner, "a1", &mut out);
    assert_eq!(out, [] as [Emitted; 0]);
}

#[tokio::test]
async fn what_pushes_write_during_a_reread_outlasts_the_pages_read() {
    let hub = started(crate::upstream::fake(paseo_idle(Vec::new())).0).await;
    let mut inner = hub.inner.lock().await;
    for id in ["a1", "a2", "a4"] {
        listed(&mut inner, id);
    }
    inner.reread_touched = Some(HashSet::new());
    Hub::upsert(
        &mut inner,
        agent("a3", "2026-09-28T14:02:00Z"),
        &mut Vec::new(),
    );
    Hub::remove(&mut inner, "a2", &mut Vec::new());
    let pages = ["a1", "a2"].map(page_entry);
    let mut out = Vec::new();
    reread(&hub, &mut inner, pages.into(), &mut out).expect("re-read");

    let mut held = listed_under(&inner, SessionArchiveFilter::Include);
    held.sort();
    assert_eq!(
        held,
        ["a1", "a3"],
        "a3 created and a2 deleted mid-read stand"
    );
    assert!(matches!(
        out.as_slice(),
        [(Event::SessionDeleted(deleted), Some(_))] if deleted.session_id == "a4"
    ));
}

#[tokio::test]
async fn a_reread_drops_no_agent_whose_entry_it_cannot_read() {
    let hub = started(crate::upstream::fake(paseo_idle(Vec::new())).0).await;
    let mut inner = hub.inner.lock().await;
    listed(&mut inner, "a1");
    listed(&mut inner, "a2");
    let undecodable = json!({"agent": {"id": "a2", "status": 7}});
    let mut out = Vec::new();
    reread(
        &hub,
        &mut inner,
        vec![page_entry("a1"), undecodable],
        &mut out,
    )
    .expect("re-read");
    let mut held = listed_under(&inner, SessionArchiveFilter::Include);
    held.sort();
    assert_eq!(held, ["a1", "a2"], "an unreadable a2 is still listed");

    let anonymous = json!({"agent": {"status": "idle"}});
    reread(&hub, &mut inner, vec![anonymous], &mut out)
        .expect_err("an entry with no id could be any agent");
    let mut held = listed_under(&inner, SessionArchiveFilter::Include);
    held.sort();
    assert_eq!(held, ["a1", "a2"], "a failed re-read drops nothing");
}

fn reread(hub: &Hub, inner: &mut Inner, entries: Vec<Value>, out: &mut Vec<Emitted>) -> Result<()> {
    let mut read = AgentRead::default();
    hub.take_page(inner, entries, false, &mut read, out);
    let touched = inner.reread_touched.take().unwrap_or_default();
    Hub::drop_unlisted(inner, &read, &touched, out)
}

fn page_entry(id: &str) -> Value {
    json!({"agent": {
        "id": id, "provider": "claude", "cwd": "/w", "createdAt": "2026-09-28T14:00:00Z",
        "updatedAt": "2026-09-28T14:01:00Z", "status": "idle",
    }})
}

fn session_of<'i>(inner: &'i mut Inner, id: &str) -> &'i mut Session {
    inner.sessions.entry(id.to_string()).or_default()
}

fn hold(inner: &mut Inner, transcript: Transcript) {
    session_of(inner, "a1").fold = Fold::Held(Box::new(transcript));
}

fn listed(inner: &mut Inner, id: &str) {
    Hub::upsert(inner, agent(id, "2026-09-28T14:01:00Z"), &mut Vec::new());
}

#[test]
fn a_fetched_headline_republishes_the_row_with_no_subscriber() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    let mut out = Vec::new();
    Hub::headline_fetched(
        &mut inner,
        "a1",
        100,
        Some("Reading Cargo.toml".into()),
        &mut out,
    );
    Hub::headline_fetched(
        &mut inner,
        "a1",
        200,
        Some("Opened PR #57".into()),
        &mut out,
    );

    let published = headlines(&out);
    assert_eq!(published.len(), 2);
    assert_eq!(published[0].0.as_deref(), Some("Reading Cargo.toml"));
    assert_eq!(published[1].0.as_deref(), Some("Opened PR #57"));
    assert!(published[1].1 > published[0].1);
}

#[test]
fn a_headline_is_requested_once_per_update() {
    let mut inner = Inner::default();
    let first = agent("a1", "2026-09-28T14:01:00Z");
    let asked = Hub::due_headline(&mut inner, &first).expect("first update is due");
    assert_eq!(Hub::due_headline(&mut inner, &first), None);
    assert_eq!(Hub::headline_settled(&mut inner, "a1", asked), None);

    let later = agent("a1", "2026-09-28T14:02:00Z");
    let again = Hub::due_headline(&mut inner, &later).expect("a newer update is due");
    assert!(again > asked);
    assert_eq!(Hub::headline_settled(&mut inner, "a1", again), None);

    hold(&mut inner, Transcript::new("a1".into(), None));
    assert_eq!(
        Hub::due_headline(&mut inner, &agent("a1", "2026-09-28T14:03:00Z")),
        None
    );
}

#[test]
fn updates_during_a_fetch_coalesce_into_one_more() {
    let mut inner = Inner::default();
    let first = Hub::due_headline(&mut inner, &agent("a1", "2026-09-28T14:01:00Z"))
        .expect("first update is due");
    for minute in ["02", "03", "04"] {
        let update = agent("a1", &format!("2026-09-28T14:{minute}:00Z"));
        assert_eq!(Hub::due_headline(&mut inner, &update), None);
    }

    let newest = millis("2026-09-28T14:04:00Z");
    assert_eq!(Hub::headline_settled(&mut inner, "a1", first), Some(newest));
    assert_eq!(Hub::headline_settled(&mut inner, "a1", newest), None);
    assert!(Hub::due_headline(&mut inner, &agent("a1", "2026-09-28T14:05:00Z")).is_some());
}

fn opened_over_a_stale_headline() -> Inner {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    Hub::headline_fetched(&mut inner, "a1", 100, Some("stale".into()), &mut Vec::new());
    let mut transcript = Transcript::new("a1".into(), None);
    let item = serde_json::from_value(json!({"type":"user_message","text":"fix the build"}))
        .expect("item");
    transcript.apply(&item, Some("t1"), 1);
    hold(&mut inner, transcript);
    inner
}

#[test]
fn a_replaced_timeline_keeps_the_headline_its_fold_last_read() {
    let mut inner = opened_over_a_stale_headline();
    session_of(&mut inner, "a1").drop_fold();

    assert!(inner.transcript("a1").is_none());
    assert_eq!(
        inner.sessions["a1"].current_headline().as_deref(),
        Some("fix the build")
    );
}

#[test]
fn an_agent_update_with_an_effort_stops_marking_progress_updates() {
    let mut inner = Inner::default();
    let with_option = |option: Value| {
        let mut agent = agent("a1", "2026-10-08T08:00:00Z");
        agent.thinking_option_id = option.as_str().map(str::to_string);
        agent.model = Some("claude-opus-5-5".into());
        agent
    };
    let reasoning = |text: &str| -> crate::wire::TimelineItem {
        serde_json::from_value(json!({"type":"reasoning","text":text})).expect("item")
    };
    let read: crate::wire::TimelineItem = serde_json::from_value(json!({
        "type":"tool_call","callId":"c1","name":"Read",
        "detail":{"type":"read","filePath":"/w/a.rs"},"status":"completed","error":null
    }))
    .expect("item");

    let fold = Hub::fresh_fold(
        &mut inner,
        "a1".into(),
        None,
        &Host::default(),
        &with_option(Value::Null),
    );
    hold(&mut inner, fold);
    Hub::upsert(&mut inner, with_option(Value::Null), &mut Vec::new());
    let fold = transcript_mut(&mut inner.sessions, "a1").expect("a fold");
    fold.apply(&reasoning("Reading the fold"), Some("t1"), 1);
    fold.apply(&read, Some("t1"), 2);
    Hub::upsert(&mut inner, with_option(json!("medium")), &mut Vec::new());
    let fold = transcript_mut(&mut inner.sessions, "a1").expect("a fold");
    fold.apply(&reasoning("Weighing it"), Some("t2"), 3);

    let marks: Vec<bool> = inner
        .transcript("a1")
        .expect("a fold")
        .entries()
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::AgentThought(_)))
        .map(|entry| {
            serde_json::to_value(&entry.body)
                .expect("serialises")
                .pointer("/_meta/sh.uniji~1message/progressUpdate")
                == Some(&json!(true))
        })
        .collect();
    assert_eq!(marks, [true, false]);
}

#[test]
fn a_rebuilt_fold_numbers_above_the_one_it_replaced() {
    let mut inner = opened_over_a_stale_headline();
    let before = inner.transcript("a1").expect("a fold").seq();
    session_of(&mut inner, "a1").drop_fold();

    let claude = agent("a1", "2026-09-28T14:01:00Z");
    let mut rebuilt = Hub::fresh_fold(&mut inner, "a1".into(), None, &Host::default(), &claude);
    let item = serde_json::from_value(json!({"type":"user_message","text":"again"})).expect("item");
    rebuilt.apply(&item, Some("t2"), 1);

    assert!(
        rebuilt.seq() > before,
        "a rebuilt fold numbered {} under {before}",
        rebuilt.seq()
    );
    assert_eq!(
        Hub::fresh_fold(&mut inner, "a1".into(), None, &Host::default(), &claude).seq(),
        0,
        "the floor is spent by the rebuild it was kept for"
    );
}

#[test]
fn a_stale_headline_fetch_is_dropped() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    let mut out = Vec::new();
    Hub::headline_fetched(&mut inner, "a1", 200, Some("new".into()), &mut out);
    Hub::headline_fetched(&mut inner, "a1", 100, Some("old".into()), &mut out);

    assert_eq!(headlines(&out).len(), 1);
    assert_eq!(
        inner
            .summary("a1")
            .expect("a row")
            .uniji
            .headline
            .as_deref(),
        Some("new")
    );
}

#[test]
fn a_headline_for_a_removed_session_publishes_nothing() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    Hub::remove(&mut inner, "a1", &mut Vec::new());
    let mut out = Vec::new();
    Hub::headline_fetched(&mut inner, "a1", 100, Some("late".into()), &mut out);

    assert_eq!(out, [] as [(uniji_protocol::event::Event, Option<u64>); 0]);
    assert!(inner.summary("a1").is_none());
}

#[test]
fn an_opened_session_reads_its_headline_from_its_transcript() {
    let mut inner = opened_over_a_stale_headline();
    let mut out = Vec::new();
    Hub::upsert(&mut inner, agent("a1", "2026-09-28T14:02:00Z"), &mut out);

    assert_eq!(
        headlines(&out)
            .into_iter()
            .map(|(headline, _)| headline)
            .collect::<Vec<_>>(),
        [Some("fix the build".to_string())]
    );
}

#[test]
fn a_relative_cwd_is_refused_before_paseo_is_asked() {
    assert!(absolute(Path::new("/w/uniji")).is_ok());
    assert_eq!(
        absolute(Path::new("relative")).expect_err("refused").code,
        RpcError::invalid_params("").code
    );
}

#[test]
fn a_permissions_own_call_is_recorded_ahead_of_it_and_ends_with_its_answer() {
    let edit: PermissionRequest = serde_json::from_value(json!({
        "id": "permission-1", "provider": "claude", "name": "Edit", "kind": "tool",
        "detail": {"type": "edit", "filePath": "/w/a.rs", "oldString": "a", "newString": "b"},
    }))
    .expect("request");
    for (behavior, status) in [("allow", "completed"), ("deny", "cancelled")] {
        let mut inner = Inner::default();
        hold(&mut inner, Transcript::new("a1".into(), None));
        let recorded = |inner: &Inner| -> Vec<serde_json::Value> {
            inner
                .transcript("a1")
                .expect("a fold")
                .entries()
                .iter()
                .map(|entry| {
                    let body = serde_json::to_value(&entry.body).expect("a body");
                    json!([body["sessionUpdate"], body["toolCallId"], body["status"]])
                })
                .collect()
        };
        let mut out = Vec::new();
        Hub::permission_requested(&mut inner, "a1", edit.clone(), &mut out);
        assert_eq!(
            recorded(&inner),
            [
                json!(["tool_call_update", "a1/permission-1", null]),
                json!(["_sh.uniji/permission", null, null]),
            ]
        );

        Hub::permission_resolved(
            &mut inner,
            "a1",
            "permission-1",
            &json!({"behavior": behavior}),
            &mut out,
        );

        assert_eq!(
            recorded(&inner)[0],
            json!(["tool_call_update", "a1/permission-1", status]),
            "{behavior}"
        );
    }
}

#[test]
fn a_stale_snapshot_does_not_reannounce_a_resolved_permission() {
    let mut inner = Inner::default();
    hold(&mut inner, Transcript::new("a1".into(), None));
    let mut out = Vec::new();
    Hub::permission_requested(&mut inner, "a1", request(), &mut out);
    Hub::permission_resolved(
        &mut inner,
        "a1",
        "permission-1",
        &json!({"behavior": "allow"}),
        &mut out,
    );
    Hub::permission_requested(&mut inner, "a1", request(), &mut out);

    assert_eq!(requested(&out), 1);
    assert!(inner.permissions.is_empty());
    let permission_entries = inner
        .transcript("a1")
        .expect("a fold")
        .entries()
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::Permission(_)))
        .count();
    assert_eq!(permission_entries, 1);
}

/// Paseo sends requests one by one and snapshots in between; one taken
/// before the third request must not withdraw it.
#[test]
fn a_snapshot_taken_before_a_request_does_not_withdraw_it() {
    let shell = |id: &str| -> PermissionRequest {
        serde_json::from_value(json!({
            "id": id, "provider": "codex", "name": "CodexBash", "kind": "tool",
        }))
        .expect("request")
    };
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    let mut out = Vec::new();
    for id in ["p1", "p2", "p3"] {
        Hub::permission_requested(&mut inner, "a1", shell(id), &mut out);
    }
    let mut snapshot = agent("a1", "2026-09-28T14:02:00Z");
    snapshot.status = "running".into();
    snapshot.pending_permissions = vec![shell("p1"), shell("p2")];
    let mut out = Vec::new();
    Hub::upsert(&mut inner, snapshot, &mut out);

    assert!(
        !out.iter()
            .any(|(event, _)| matches!(event, Event::PermissionResolved(_))),
        "{out:?}"
    );
    assert!(inner.permissions.contains_key("p3"));
}

/// A snapshot taken after a request arrived, and still omitting it, is a
/// withdrawal even while the turn runs.
#[test]
fn a_later_snapshot_omitting_a_request_withdraws_it_mid_turn() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    let mut out = Vec::new();
    Hub::permission_requested(&mut inner, "a1", request(), &mut out);
    let mut snapshot = agent("a1", "2099-01-01T00:00:00Z");
    snapshot.status = "running".into();
    let mut out = Vec::new();
    Hub::upsert(&mut inner, snapshot, &mut out);

    assert!(
        out.iter()
            .any(|(event, _)| matches!(event, Event::PermissionResolved(_))),
        "{out:?}"
    );
    assert!(inner.permissions.is_empty());
}

fn question(id: &str) -> PermissionRequest {
    serde_json::from_value(json!({
        "id": id, "provider": "claude", "name": "AskUserQuestion", "kind": "question",
        "metadata": {"toolUseId": "toolu_01"},
        "input": {"questions": [
            {"question": "Which store?", "header": "Store", "multiSelect": false,
             "options": [{"label": "Postgres"}, {"label": "SQLite"}], "allowOther": true},
            {"question": "Which targets?", "header": "Targets", "multiSelect": true,
             "options": [{"label": "iOS"}, {"label": "macOS"}], "allowEmpty": true},
        ]},
    }))
    .expect("question")
}

fn opened() -> Inner {
    let mut inner = Inner::default();
    hold(&mut inner, Transcript::new("a1".into(), None));
    inner
}

fn asked() -> Inner {
    let mut inner = opened();
    Hub::permission_requested(&mut inner, "a1", question("permission-q"), &mut Vec::new());
    inner
}

fn resolve(inner: &mut Inner, resolution: &Value) -> Vec<Emitted> {
    let mut out = Vec::new();
    Hub::permission_resolved(inner, "a1", "permission-q", resolution, &mut out);
    out
}

fn elicitation_entries(inner: &Inner) -> Vec<ElicitationBody> {
    inner
        .transcript("a1")
        .expect("a fold")
        .entries()
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::Elicitation(body) => Some(body.clone()),
            _ => None,
        })
        .collect()
}

fn resolutions(out: &[Emitted]) -> Vec<ElicitationResolvedNotification> {
    out.iter()
        .filter_map(|(event, _)| match event {
            Event::ElicitationResolved(params) => Some(params.clone()),
            _ => None,
        })
        .collect()
}

fn respond(elicitation_id: &str, response: CreateElicitationResponse) -> RespondElicitationRequest {
    RespondElicitationRequest {
        elicitation_id: ElicitationId::new(elicitation_id),
        response,
    }
}

fn accept(content: Value) -> CreateElicitationResponse {
    let mut response = json!({"action": "accept"});
    response["content"] = content;
    serde_json::from_value(response).expect("an ACP response")
}

fn answer(elicitation_id: &str, content: Value) -> RespondElicitationRequest {
    respond(elicitation_id, accept(content))
}

fn decline() -> CreateElicitationResponse {
    CreateElicitationResponse::new(ElicitationAction::Decline)
}

fn cancel() -> CreateElicitationResponse {
    CreateElicitationResponse::new(ElicitationAction::Cancel)
}

#[test]
fn a_paseo_question_is_raised_as_an_elicitation_not_a_permission() {
    let mut inner = opened();
    let mut out = Vec::new();
    Hub::permission_requested(&mut inner, "a1", question("permission-q"), &mut out);
    Hub::permission_requested(&mut inner, "a1", question("permission-q"), &mut out);

    assert_eq!(requested(&out), 0);
    assert!(inner.permissions.is_empty());
    let raised: Vec<_> = out
        .iter()
        .filter_map(|(event, _)| match event {
            Event::ElicitationRequested(params) => Some(params.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(raised.len(), 1);
    assert_eq!(
        raised[0].elicitation_id,
        ElicitationId::new("a1/elicitation-1")
    );
    assert_eq!(raised[0].tool_call_id.as_deref(), Some("toolu_01"));
    assert_eq!(raised[0].deadline_at, None);
    assert_eq!(Hub::pending_elicitations(&inner, "a1"), raised);
    assert_eq!(
        Hub::pending_elicitations(&inner, "a2"),
        [] as [uniji_protocol::elicitation::ElicitationRequestedNotification; 0]
    );
    let entries = elicitation_entries(&inner);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].elicitation_id, raised[0].elicitation_id);
    assert_eq!(entries[0].response, None);
}

#[test]
fn an_elicitation_recorded_into_a_later_transcript_keeps_when_it_was_asked() {
    let mut inner = Inner::default();
    Hub::permission_requested(&mut inner, "a1", question("permission-q"), &mut Vec::new());
    let asked_at = inner.elicitations["a1/elicitation-1"].requested_at;
    if let Some(asked) = inner.elicitations.get_mut("a1/elicitation-1") {
        asked.requested_at = asked_at - 60_000;
    }
    hold(&mut inner, Transcript::new("a1".into(), None));
    Hub::record_pending_elicitations(&mut inner, "a1");
    let entries = elicitation_entries(&inner);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].requested_at, asked_at - 60_000);
}

fn unknown_elicitation() -> i64 {
    RpcError::unknown_elicitation("", None).code
}

#[test]
fn an_answer_resolves_once_paseo_confirms_it() {
    let mut inner = asked();
    let params = answer("a1/elicitation-1", json!({"q1": "SQLite"}));

    let sent = Hub::begin_answer(&mut inner, &params).expect("a valid answer");
    assert_eq!(
        (sent.agent_id.as_str(), sent.request_id.as_str()),
        ("a1", "permission-q")
    );
    assert_eq!(sent.response["behavior"], "allow");
    assert_eq!(
        sent.response["updatedInput"]["answers"],
        json!({"Store": "SQLite"})
    );
    assert_eq!(
        Hub::pending_elicitations(&inner, "a1").len(),
        1,
        "still pending until Paseo confirms"
    );
    assert!(matches!(
        Hub::begin_or_wait(&mut inner, &params),
        Ok(Begun::InFlight(..))
    ));

    let mut out = resolve(
        &mut inner,
        &json!({"behavior": "allow", "updatedInput": {"answers": {"Which store?": "SQLite"}}}),
    );
    out.extend(resolve(&mut inner, &Value::Null));
    Hub::permission_requested(&mut inner, "a1", question("permission-q"), &mut out);

    let resolved = resolutions(&out);
    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].response, params.response);
    assert_eq!(
        elicitation_entries(&inner)[0].response,
        Some(params.response.clone())
    );
    let mut confirmed = sent.confirmed;
    assert_eq!(confirmed.try_recv(), Ok(Ok(())));
    assert_eq!(
        Hub::pending_elicitations(&inner, "a1"),
        [] as [uniji_protocol::elicitation::ElicitationRequestedNotification; 0]
    );
    assert_eq!(
        Hub::begin_answer(&mut inner, &params)
            .expect_err("answered")
            .code,
        unknown_elicitation()
    );
}

fn methods(out: &[Emitted]) -> Vec<&'static str> {
    out.iter()
        .map(|(event, _)| match event {
            Event::ElicitationResolved(_) => "_sh.uniji/elicitation/resolved",
            Event::PermissionResolved(_) => "permission_resolved",
            Event::TranscriptUpdate(_) => "_sh.uniji/transcript/update",
            _ => "other",
        })
        .collect()
}

#[test]
fn a_permission_resolves_before_its_entry_takes_the_outcome() {
    let mut inner = opened();
    Hub::permission_requested(&mut inner, "a1", request(), &mut Vec::new());

    let mut out = Vec::new();
    Hub::permission_resolved(
        &mut inner,
        "a1",
        "permission-1",
        &json!({"behavior": "allow"}),
        &mut out,
    );

    assert_eq!(
        methods(&out),
        ["permission_resolved", "_sh.uniji/transcript/update"]
    );
    let decided = inner
        .transcript("a1")
        .expect("a fold")
        .entries()
        .iter()
        .find_map(|entry| match &entry.body {
            EntryBody::Permission(body) => Some(body.clone()),
            _ => None,
        })
        .expect("a permission entry");
    let _snapshots = snapshot::settings().bind_to_scope();
    assert_json_snapshot!(serde_json::to_value(&decided.outcome).expect("serialises"));
    assert!(decided.decided_at.is_some());
}

#[test]
fn a_failed_turn_records_its_error_before_closing() {
    let mut transcript = Transcript::new("a1".into(), None);
    let stream = |event: Value| -> AgentStream {
        serde_json::from_value(json!({
            "agentId": "a1", "event": event, "timestamp": "2026-10-05T00:00:00Z",
        }))
        .expect("a stream event")
    };
    let mut out = Vec::new();
    Hub::apply(
        &mut transcript,
        &stream(json!({"type": "timeline", "turnId": "t1",
            "item": {"type": "user_message", "text": "go"}})),
        &mut out,
    );
    Hub::apply(
        &mut transcript,
        &stream(json!({"type": "turn_failed", "error": "Rate limit reached"})),
        &mut out,
    );

    let bodies: Vec<Value> = transcript
        .entries()
        .iter()
        .map(|entry| serde_json::to_value(&entry.body).expect("serialises"))
        .collect();
    let _snapshots = snapshot::settings().bind_to_scope();
    assert_json_snapshot!(bodies[1]);
    assert_eq!(bodies[2]["sessionUpdate"], "_sh.uniji/turn_end");
    let errors: Vec<_> = out
        .iter()
        .filter_map(|(event, _)| event.turn_end()?.error.as_ref())
        .map(|error| error.message.as_str())
        .collect();
    assert_eq!(errors, ["Rate limit reached"]);
    assert!(!out.iter().any(|(event, _)| event.method() == "agent_error"));
}

#[test]
fn a_failed_turn_carries_its_code_into_the_error() {
    let mut transcript = Transcript::new("a1".into(), None);
    let failed: AgentStream = serde_json::from_value(json!({
        "agentId": "a1", "timestamp": "2026-10-05T00:00:00Z",
        "event": {"type": "turn_failed", "error": "Rate limit reached", "code": "429"},
    }))
    .expect("a stream event");
    Hub::apply(&mut transcript, &failed, &mut Vec::new());

    let _snapshots = snapshot::settings().bind_to_scope();
    assert_json_snapshot!(serde_json::to_value(&transcript.entries()[0].body).expect("serialises"));
}

#[test]
fn declining_and_cancelling_reach_paseo_and_outlast_its_echo() {
    for response in [decline(), cancel()] {
        let mut inner = asked();
        let sent = Hub::begin_answer(&mut inner, &respond("a1/elicitation-1", response.clone()))
            .expect("valid");
        assert_eq!(sent.response["behavior"], "deny");
        let echo = json!({"behavior": "deny", "message": "Dismissed by user"});
        assert_eq!(
            resolutions(&resolve(&mut inner, &echo))[0].response,
            response
        );
    }
}

#[test]
fn a_second_answer_waits_and_can_answer_once_paseo_refuses_the_first() {
    let mut inner = asked();
    let first = answer("a1/elicitation-1", json!({"q1": "SQLite"}));
    let second = answer("a1/elicitation-1", json!({"q1": "Postgres"}));
    Hub::begin_answer(&mut inner, &first).expect("valid");

    let Ok(Begun::InFlight(InFlight {
        refused: waiting, ..
    })) = Hub::begin_or_wait(&mut inner, &second)
    else {
        panic!("the second answer waits behind the first");
    };
    assert_eq!(waiting.has_changed().ok(), Some(false));

    Hub::answer_rejected(
        &mut inner,
        "permission-q",
        "Answer Question 2 before submitting",
    );

    assert_eq!(waiting.has_changed().ok(), Some(true));
    assert!(matches!(
        Hub::begin_or_wait(&mut inner, &second),
        Ok(Begun::Sent(_))
    ));
}

#[test]
fn a_second_answer_is_unknown_once_the_first_settles() {
    let mut inner = asked();
    let params = answer("a1/elicitation-1", json!({"q1": "SQLite"}));
    Hub::begin_answer(&mut inner, &params).expect("valid");
    let Ok(Begun::InFlight(InFlight {
        refused: waiting, ..
    })) = Hub::begin_or_wait(&mut inner, &params)
    else {
        panic!("the second answer waits behind the first");
    };

    resolve(
        &mut inner,
        &json!({"behavior": "allow", "updatedInput": {"answers": {"Which store?": "SQLite"}}}),
    );

    assert!(waiting.has_changed().is_err(), "the entry is gone");
    assert_eq!(
        Hub::begin_or_wait(&mut inner, &params)
            .err()
            .expect("answered")
            .code,
        unknown_elicitation()
    );
}

#[test]
fn a_reply_paseo_rejects_leaves_the_elicitation_answerable() {
    let mut inner = asked();
    let params = answer("a1/elicitation-1", json!({"q1": "SQLite"}));
    let sent = Hub::begin_answer(&mut inner, &params).expect("valid");

    let mut out = Vec::new();
    Hub::answer_rejected(
        &mut inner,
        "permission-q",
        "Request failed: Answer Question 2 before submitting",
    );
    Hub::permission_requested(&mut inner, "a1", question("permission-q"), &mut out);

    let mut confirmed = sent.confirmed;
    assert_eq!(
        confirmed.try_recv(),
        Ok(Err(
            "Request failed: Answer Question 2 before submitting".to_string()
        ))
    );
    assert!(out.is_empty(), "nothing announced");
    assert_eq!(Hub::pending_elicitations(&inner, "a1").len(), 1);
    assert_eq!(elicitation_entries(&inner)[0].response, None);
    assert!(
        Hub::begin_answer(&mut inner, &params).is_ok(),
        "answerable again"
    );
}

#[test]
fn an_unanswered_required_field_is_named_and_a_misfit_answer_refused() {
    let mut inner = asked();
    let unanswered =
        Hub::begin_answer(&mut inner, &answer("a1/elicitation-1", json!({}))).expect_err("refused");
    assert_eq!(unanswered.reason(), Some("answerRequired"));
    assert!(unanswered.data.expect("data").get("key").is_some());

    let misfit = Hub::begin_answer(&mut inner, &answer("a1/elicitation-1", json!({"q9": "x"})))
        .expect_err("refused");
    assert_eq!(misfit.reason(), Some("answerRefused"));
    assert_eq!(misfit.data.expect("data")["key"], "q9");
}

#[test]
fn an_answer_that_does_not_fit_is_refused_and_leaves_it_pending() {
    let mut inner = asked();
    let invalid = RpcError::invalid_params("").code;
    for refused in [
        json!({"q9": "SQLite"}),
        json!({"q1": "MySQL"}),
        json!({"q1": ["SQLite", "Postgres"]}),
        json!({"q2": ["iOS"], "q2_other": "Android"}),
        json!({"q2": ["iOS"]}),
        json!({"q1_other": "  ", "q2": ["iOS"]}),
    ] {
        let params = answer("a1/elicitation-1", refused.clone());
        assert_eq!(
            Hub::begin_answer(&mut inner, &params)
                .expect_err("refused")
                .code,
            invalid,
            "{refused}"
        );
    }
    assert_eq!(Hub::pending_elicitations(&inner, "a1").len(), 1);
    let typed_alone = Hub::begin_answer(
        &mut inner,
        &answer("a1/elicitation-1", json!({"q1_other": "DuckDB"})),
    )
    .expect("a typed answer stands on its own");
    assert_eq!(
        typed_alone.response["updatedInput"]["answers"],
        json!({"Store": "DuckDB"})
    );
}

#[test]
fn an_unknown_action_is_sent_as_a_cancel() {
    let sent = |action: &str| {
        let params = respond(
            "a1/elicitation-1",
            serde_json::from_value(json!({"action": action})).expect("decodes"),
        );
        Hub::begin_answer(&mut asked(), &params)
            .expect("relayed")
            .response
    };
    assert_eq!(sent("defer"), sent("cancel"));
}

#[test]
fn an_elicitation_resolved_in_paseo_is_resolved_in_uniji_before_its_entry() {
    let mut inner = asked();
    let out = resolve(
        &mut inner,
        &json!({"behavior": "allow", "updatedInput": {"answers": {"Targets": "macOS, iOS"}}}),
    );
    let expected = accept(json!({"q2": ["macOS", "iOS"]}));
    assert_eq!(
        methods(&out),
        [
            "_sh.uniji/elicitation/resolved",
            "_sh.uniji/transcript/update"
        ]
    );
    assert_eq!(resolutions(&out)[0].response, expected);
    assert_eq!(elicitation_entries(&inner)[0].response, Some(expected));
}

#[test]
fn an_elicitation_withdrawn_from_the_snapshot_resolves_cancelled() {
    let mut inner = opened();
    let agent = |pending: Value| -> AgentSnapshot {
        serde_json::from_value(json!({
            "id": "a1", "provider": "claude", "cwd": "/w", "status": "running",
            "createdAt": "2026-09-30T10:00:00Z", "updatedAt": "2099-01-01T00:00:00Z",
            "pendingPermissions": pending,
        }))
        .expect("agent")
    };
    let listed = serde_json::to_value(json!([{
        "id": "permission-q", "provider": "claude", "name": "AskUserQuestion",
        "kind": "question", "input": {"questions": [
            {"question": "Which store?", "header": "Store", "options": [{"label": "SQLite"}]}
        ]},
    }]))
    .expect("listed");
    let mut out = Vec::new();
    Hub::upsert(&mut inner, agent(listed), &mut out);
    assert_eq!(Hub::pending_elicitations(&inner, "a1").len(), 1);
    assert_eq!(
        *inner.summary("a1").expect("a row").status(),
        SessionState::RequiresAction,
        "a pending elicitation blocks the session"
    );

    let mut out = Vec::new();
    Hub::upsert(&mut inner, agent(json!([])), &mut out);
    let resolved = resolutions(&out);
    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].response, cancel());
    assert_eq!(
        Hub::pending_elicitations(&inner, "a1"),
        [] as [uniji_protocol::elicitation::ElicitationRequestedNotification; 0]
    );
}

/// Paseo's `AgentManager.respondToPermission` emits the agent's state
/// before the resolution it buffered, so a peer client's answer reaches
/// this translator as a withdrawing snapshot first.
#[test]
fn an_answer_from_another_client_survives_the_snapshot_sent_before_it() {
    let mut inner = asked();
    let mut snapshot = agent("a1", "2099-01-01T00:00:00Z");
    snapshot.status = "running".into();
    Hub::upsert(&mut inner, snapshot, &mut Vec::new());
    let out = resolve(
        &mut inner,
        &json!({"behavior": "allow", "updatedInput": {"answers": {"Store": "SQLite"}}}),
    );

    assert_eq!(methods(&out), ["_sh.uniji/transcript/update"]);
    assert_eq!(
        elicitation_entries(&inner)[0].response,
        Some(accept(json!({"q1": "SQLite"})))
    );
}

#[test]
fn withdrawals_never_answered_are_bounded_and_go_with_their_session() {
    let mut inner = opened();
    for n in 0..=WITHDRAWALS_KEPT {
        Hub::note_withdrawal(&mut inner, &format!("p{n}"), "a1", None);
    }
    Hub::note_withdrawal(&mut inner, "q", "a2", None);
    assert_eq!(inner.withdrawn.len(), WITHDRAWALS_KEPT);
    assert!(!inner.withdrawn.contains_key("p0"));
    assert!(!inner.withdrawn.contains_key("p1"));

    Hub::remove(&mut inner, "a1", &mut Vec::new());
    assert_eq!(inner.withdrawn.keys().collect::<Vec<_>>(), ["q"]);
}

#[test]
fn a_permission_allowed_by_another_client_survives_the_snapshot_sent_before_it() {
    let mut inner = opened();
    Hub::permission_requested(&mut inner, "a1", request(), &mut Vec::new());
    let mut snapshot = agent("a1", "2099-01-01T00:00:00Z");
    snapshot.status = "running".into();
    Hub::upsert(&mut inner, snapshot, &mut Vec::new());
    let mut out = Vec::new();
    Hub::permission_resolved(
        &mut inner,
        "a1",
        "permission-1",
        &json!({"behavior": "allow", "selectedActionId": "allow_once"}),
        &mut out,
    );

    assert_eq!(methods(&out), ["_sh.uniji/transcript/update"]);
    let outcome = inner
        .transcript("a1")
        .expect("a fold")
        .entries()
        .iter()
        .find_map(|entry| match &entry.body {
            EntryBody::Permission(body) => body.outcome.clone(),
            _ => None,
        });
    assert_eq!(
        outcome,
        Some(v2::RequestPermissionOutcome::Selected(
            v2::SelectedPermissionOutcome::new("allow_once")
        ))
    );
}

#[derive(Clone, Default)]
struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);

/// Workaround: with one dispatcher registered, a callsite another test's thread reaches first
/// caches `never` for every thread. tracing-core 0.1.36 src/callsite.rs `Dispatchers::rebuilder`
static SECOND_DISPATCH: std::sync::LazyLock<tracing::Dispatch> = std::sync::LazyLock::new(|| {
    tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default())
});

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Captured {
    /// Holds while the guard lives, on this thread only.
    fn start() -> (Self, tracing::subscriber::DefaultGuard) {
        std::sync::LazyLock::force(&SECOND_DISPATCH);
        let captured = Self::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_max_level(tracing::Level::INFO)
            .with_writer(move || writer.clone())
            .finish();
        (captured, tracing::subscriber::set_default(subscriber))
    }

    fn lines(&self) -> Vec<String> {
        let bytes = self.0.lock().expect("log").clone();
        String::from_utf8(bytes)
            .expect("utf-8")
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

fn logged(run: impl FnOnce()) -> Vec<String> {
    let (captured, guard) = Captured::start();
    run();
    drop(guard);
    captured.lines()
}

fn lines_about<'a>(log: &'a [String], field: &str) -> Vec<&'a str> {
    log.iter()
        .map(String::as_str)
        .filter(|line| line.split_whitespace().any(|token| token == field))
        .collect()
}

fn saying<'a>(lines: &[&'a str], message: &str) -> Vec<&'a str> {
    lines
        .iter()
        .copied()
        .filter(|line| line.contains(message))
        .collect()
}

#[test]
fn each_permission_logs_its_arrival_and_exactly_one_ending() {
    let tool = |id: &str| -> PermissionRequest {
        serde_json::from_value(json!({
            "id": id, "provider": "claude", "name": "Bash", "kind": "tool",
        }))
        .expect("request")
    };
    let withdrawn_at = "2099-01-01T00:00:00Z";
    let log = logged(|| {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        let mut out = Vec::new();
        for id in ["p1", "p2", "p3"] {
            Hub::permission_requested(&mut inner, "a1", tool(id), &mut out);
        }
        Hub::permission_resolved(
            &mut inner,
            "a1",
            "p1",
            &json!({"behavior": "allow"}),
            &mut out,
        );
        Hub::permission_resolved(&mut inner, "a1", "p2", &Value::Null, &mut out);
        let mut snapshot = agent("a1", withdrawn_at);
        snapshot.status = "running".into();
        Hub::upsert(&mut inner, snapshot, &mut out);
        Hub::upsert(&mut inner, agent("a1", withdrawn_at), &mut out);
    });

    for id in ["p1", "p2", "p3"] {
        let lines = lines_about(&log, &format!("permission={id}"));
        assert_eq!(
            saying(&lines, "permission requested").len(),
            1,
            "{id}: {log:#?}"
        );
        let ended = [
            saying(&lines, "permission resolved"),
            saying(&lines, "permission withdrawn"),
        ]
        .concat();
        assert_eq!(ended.len(), 1, "{id}: {log:#?}");
        assert!(ended[0].contains("session=a1"), "{}", ended[0]);
    }
    let resolved = |id: &str| saying(&lines_about(&log, &format!("permission={id}")), "resolved");
    assert!(resolved("p1")[0].contains("outcome=allow"), "{log:#?}");
    assert!(resolved("p2")[0].contains("outcome=cancelled"), "{log:#?}");
    let withdrawn = saying(&lines_about(&log, "permission=p3"), "permission withdrawn");
    let snapshot_field = format!("snapshot_updated_at={}", millis(withdrawn_at));
    assert!(withdrawn[0].contains(&snapshot_field), "{}", withdrawn[0]);
    assert!(
        withdrawn[0].contains("arrived_at=Some("),
        "{}",
        withdrawn[0]
    );
}

#[test]
fn each_elicitation_logs_its_arrival_and_exactly_one_ending() {
    let log = logged(|| {
        let mut inner = opened();
        let mut out = Vec::new();
        Hub::permission_requested(&mut inner, "a1", question("q1"), &mut out);
        Hub::permission_requested(&mut inner, "a1", question("q2"), &mut out);
        Hub::permission_resolved(
            &mut inner,
            "a1",
            "q1",
            &json!({"behavior": "deny"}),
            &mut out,
        );
        let mut snapshot = agent("a1", "2099-01-01T00:00:00Z");
        snapshot.status = "running".into();
        Hub::upsert(&mut inner, snapshot, &mut out);
    });

    for (id, request, ending) in [
        ("a1/elicitation-1", "q1", "elicitation resolved"),
        ("a1/elicitation-2", "q2", "elicitation withdrawn"),
    ] {
        let lines = lines_about(&log, &format!("elicitation={id}"));
        let requested = saying(&lines, "elicitation requested");
        assert_eq!(requested.len(), 1, "{id}: {log:#?}");
        assert!(
            requested[0].contains(&format!("request={request}")),
            "{}",
            requested[0]
        );
        let ended = [
            saying(&lines, "elicitation resolved"),
            saying(&lines, "elicitation withdrawn"),
        ]
        .concat();
        assert_eq!(ended.len(), 1, "{id}: {log:#?}");
        assert!(ended[0].contains(ending), "{}", ended[0]);
    }
    assert!(
        log.iter()
            .all(|line| !line.contains("permission requested")),
        "a question is not logged as a permission: {log:#?}"
    );
}

#[test]
fn a_home_image_resolves_under_paseos_home_rather_than_this_process() {
    const PASEO_HOME: &str = "/Users/demo/paseo-host";
    assert_ne!(std::env::var("HOME").ok().as_deref(), Some(PASEO_HOME));
    let host = Host {
        home: Some(PASEO_HOME.into()),
        ..Host::default()
    };
    let mut inner = Inner::default();
    let mut fold = Hub::fresh_fold(
        &mut inner,
        "a1".into(),
        None,
        &host,
        &agent("a1", "2026-10-08T08:00:00Z"),
    );
    fold.apply(
        &serde_json::from_value(
            json!({"type": "assistant_message", "text": "![shot](~/shot.png)"}),
        )
        .expect("item"),
        Some("t1"),
        1,
    );
    hold(&mut inner, fold);

    let under_paseos_home = Path::new(PASEO_HOME).join("shot.png");
    let uri = uniji_protocol::prompt::media_uri(&crate::media::media_id_for(&under_paseos_home));
    assert!(
        Hub::resolve(&inner, &uri, Some("a1")).is_ok(),
        "not linked at {uri}"
    );
}

fn with_agent_image(path: &Path) -> (Inner, String) {
    let mut transcript = Transcript::new("a1".into(), None);
    let markdown = format!("![Image](file://{})", path.display());
    transcript.apply(
        &serde_json::from_value(json!({"type": "assistant_message", "text": markdown}))
            .expect("item"),
        Some("t1"),
        1,
    );
    let mut inner = Inner::default();
    hold(&mut inner, transcript);
    (
        inner,
        uniji_protocol::prompt::media_uri(&crate::media::media_id_for(path)),
    )
}

fn fetch(
    inner: &Inner,
    uri: &str,
) -> Result<uniji_protocol::prompt::BlobResourceContents, RpcError> {
    Hub::fetched(uri, Hub::resolve(inner, uri, Some("a1"))?, None)
}

#[test]
fn fetch_returns_a_linked_file_whole() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("a.png");
    image::RgbImage::new(3, 2).save(&path).expect("writes");
    let (inner, uri) = with_agent_image(&path);

    let fetched = fetch(&inner, &uri).expect("fetched");

    let blob = data_encoding::BASE64
        .decode(fetched.blob.as_bytes())
        .expect("base64");
    assert_eq!(blob, std::fs::read(&path).expect("written"));
    assert_eq!(
        fetched.mime_type.as_ref().map(AsRef::as_ref),
        Some("image/png")
    );
    assert_eq!(fetched.uri, uri);
}

#[test]
fn an_image_a_message_shows_resolves_only_in_its_session() {
    let (inner, uri) = with_agent_image(Path::new("/w/a.png"));

    for session in [None, Some("a2")] {
        let refused = Hub::resolve(&inner, &uri, session).err();
        assert_eq!(
            refused.map(|refused| refused.code),
            Some(error_code::RESOURCE_NOT_FOUND)
        );
    }
}

#[test]
fn only_a_whole_fetch_is_held_to_max_size() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("big.png");
    std::fs::File::create(&path)
        .and_then(|file| file.set_len(upload::MAX_UPLOAD + 1))
        .expect("a sparse file");
    let (inner, uri) = with_agent_image(&path);
    let source = || Hub::resolve(&inner, &uri, Some("a1")).expect("resolved");

    let whole = Hub::fetched(&uri, source(), None).expect_err("over the limit");
    let preview = Hub::fetched(
        &uri,
        source(),
        Some(PreviewSize {
            width: 64,
            height: 64,
        }),
    )
    .expect_err("not a decodable image");

    assert!(whole.message.contains("over the"), "{}", whole.message);
    assert!(!preview.message.contains("over the"), "{}", preview.message);
}

#[test]
fn fetch_of_a_deleted_file_is_resource_not_found() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (inner, uri) = with_agent_image(&dir.path().join("gone.png"));

    let refused = fetch(&inner, &uri).expect_err("gone");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::RESOURCE_NOT_FOUND
    );
}

#[test]
fn fetch_refuses_a_uri_it_never_issued() {
    let refused = fetch(&Inner::default(), "file:///etc/passwd").expect_err("not ours");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
}

#[test]
fn fetch_of_an_unknown_upload_or_media_is_resource_not_found() {
    for uri in [
        uniji_protocol::prompt::upload_uri("u9"),
        uniji_protocol::prompt::media_uri("m9"),
    ] {
        let refused = fetch(&Inner::default(), &uri).expect_err("not held");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::RESOURCE_NOT_FOUND
        );
    }
}

#[test]
fn a_sent_image_id_never_repeats_across_restarts() {
    let prompt = [uniji_protocol::prompt::ContentBlock::Image(
        uniji_protocol::prompt::ImageContent::new("aGk=", "image/png"),
    )];
    let (before, _) = Hub::echo(&mut Kept::default(), &prompt, 1).expect("echoed");
    let (after, _) = Hub::echo(&mut Kept::default(), &prompt, 2).expect("echoed");
    assert_ne!(before.links[0].uri, after.links[0].uri);
}

#[test]
fn a_prompts_images_are_kept_echoed_and_fetchable() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("a.png");
    image::RgbImage::new(3, 2).save(&path).expect("writes");
    let png = std::fs::read(&path).expect("written");
    let upload = uniji_protocol::prompt::ResourceLink::new(
        "a.pdf",
        uniji_protocol::prompt::upload_uri("u1"),
    );
    let prompt = [
        uniji_protocol::prompt::ContentBlock::from("look"),
        uniji_protocol::prompt::ContentBlock::Image(uniji_protocol::prompt::ImageContent::new(
            data_encoding::BASE64.encode(&png),
            "image/png",
        )),
        uniji_protocol::prompt::ContentBlock::ResourceLink(upload.clone()),
    ];
    let mut inner = Inner::default();

    let (echo, images) = Hub::echo(&mut inner.kept, &prompt, 7).expect("echoed");
    inner.kept.keep("uniji-7-0", echo.clone(), images);

    assert_eq!(echo.text, "look");
    let image = &echo.links[0];
    assert_eq!(image.uri, uniji_protocol::prompt::media_uri("sent-7-0"));
    assert_eq!(image.name, "image-1.png");
    assert_eq!(
        image.mime_type.as_ref().map(AsRef::as_ref),
        Some("image/png")
    );
    assert_eq!(
        serde_json::to_value(image).expect("serialises")["_meta"],
        json!({"sh.uniji/media": {"width": 3, "height": 2}})
    );
    assert_eq!(echo.links[1], upload);
    let fetched = fetch(&inner, &image.uri).expect("fetched");
    assert_eq!(fetched.blob, data_encoding::BASE64.encode(&png));
}

#[test]
fn fetch_reads_an_upload_from_paseos_path() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("a.txt");
    std::fs::write(&path, "hi").expect("writes");
    let mut inner = Inner::default();
    inner.kept.keep_upload(
        "a1",
        "u1".into(),
        json!({"type": "uploaded_file", "id": "u1", "mimeType": "text/plain",
            "path": path.display().to_string()}),
    );

    let fetched = fetch(&inner, &uniji_protocol::prompt::upload_uri("u1")).expect("fetched");

    assert_eq!(fetched.blob, "aGk=");
    assert_eq!(
        fetched.mime_type.as_ref().map(AsRef::as_ref),
        Some("text/plain")
    );
}

const ATTACHMENT: &str = "/tmp/paseo-attachments-1/a.png";

fn png(width: u32, height: u32) -> Vec<u8> {
    let mut png = Vec::new();
    image::RgbImage::new(width, height)
        .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)
        .expect("encodes");
    png
}

/// A hub as the phone runs it, whose Paseo answers each file read with `read`.
async fn embedded_hub(read: impl Fn(&Value) -> Vec<Value> + Send + 'static) -> Arc<Hub> {
    let (upstream, _) =
        crate::upstream::fake(
            move |request| match request["type"].as_str().unwrap_or_default() {
                "fetch_agents_request" => {
                    vec![json!({"type": "fetch_agents_response", "payload": {
                        "entries": [], "pageInfo": {"hasMore": false},
                    }})]
                }
                "file_explorer_request" => read(request),
                _ => vec![json!({"type": "reply", "payload": {"entries": []}})],
            },
        );
    started_as_app(upstream).await
}

fn refusing(error: &'static str) -> impl Fn(&Value) -> Vec<Value> + Send + 'static {
    move |_| vec![json!({"type": "file_explorer_response", "payload": {"error": error}})]
}

async fn holding_attachment(hub: &Hub) -> String {
    let (mut held, uri) = with_agent_image(Path::new(ATTACHMENT));
    let fold = std::mem::take(&mut session_of(&mut held, "a1").fold);
    session_of(&mut *hub.inner.lock().await, "a1").fold = fold;
    uri
}

pub(super) async fn embedded_fetch(hub: &Hub, uri: &str, preview: Option<PreviewSize>) -> Reply {
    hub.fetch(FetchFileRequest {
        agent: None,
        uri: uri.to_string(),
        session_id: Some("a1".into()),
        preview,
    })
    .await
}

pub(super) fn blob_of(reply: Reply) -> (Vec<u8>, String) {
    let fetched: BlobResourceContents =
        serde_json::from_value(reply.expect("fetched")).expect("a blob");
    let bytes = data_encoding::BASE64
        .decode(fetched.blob.as_bytes())
        .expect("base64");
    (bytes, fetched.mime_type.expect("a mime type").to_string())
}

#[tokio::test]
async fn an_embedded_fetch_reads_an_agent_linked_image_through_paseo() {
    let image = png(30, 20);
    let sent = image.clone();
    let hub = embedded_hub(move |request| {
        assert_eq!(request["path"], ATTACHMENT);
        crate::upstream::fake_file_read(request, "image/png", &sent)
    })
    .await;
    let uri = holding_attachment(&hub).await;

    let (whole, mime) = blob_of(embedded_fetch(&hub, &uri, None).await);
    assert_eq!((whole, mime.as_str()), (image, "image/png"));

    let preview = PreviewSize {
        width: 15,
        height: 15,
    };
    let (still, _) = blob_of(embedded_fetch(&hub, &uri, Some(preview)).await);
    assert_eq!(media::dimensions(&still), Some((15, 10)));
}

#[tokio::test]
async fn an_embedded_fetch_reads_an_upload_through_paseo() {
    let hub = embedded_hub(|request| {
        assert_eq!(request["path"], "/t/paseo-attachments-2/a.txt");
        crate::upstream::fake_file_read(request, "text/plain", b"hi")
    })
    .await;
    hub.inner.lock().await.kept.keep_upload(
        "a1",
        "u1".into(),
        json!({"type": "uploaded_file", "id": "u1", "mimeType": "text/plain",
            "path": "/t/paseo-attachments-2/a.txt"}),
    );

    let (bytes, mime) =
        blob_of(embedded_fetch(&hub, &uniji_protocol::prompt::upload_uri("u1"), None).await);
    assert_eq!(
        (bytes.as_slice(), mime.as_str()),
        (&b"hi"[..], "text/plain")
    );
}

#[tokio::test]
async fn an_embedded_hub_sizes_an_agent_linked_image_through_paseo() {
    let image = png(30, 20);
    let sent = image.clone();
    let hub = embedded_hub(move |request| {
        assert_eq!(request["path"], ATTACHMENT);
        crate::upstream::fake_file_read(request, "image/png", &sent)
    })
    .await;
    hold(
        &mut *hub.inner.lock().await,
        Transcript::new("a1".into(), None),
    );
    let mut events = hub.events.subscribe();
    let pushes = pumped(&hub);

    pushes
        .send(json!({"type": "agent_stream", "payload": {
            "agentId": "a1", "timestamp": "2026-10-19T00:00:00Z",
            "event": {"type": "timeline", "turnId": "t1", "item": {
                "type": "assistant_message", "text": format!("![Image](file://{ATTACHMENT})"),
            }},
        }}))
        .expect("pushed");

    let update = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok((Event::TranscriptUpdate(update), _)) = events.recv().await {
                return update;
            }
        }
    })
    .await
    .expect("an update");
    let link = &serde_json::to_value(&update.body).expect("JSON")["content"][0];
    assert_eq!(link["size"], image.len());
    assert_eq!(
        link["_meta"]["sh.uniji/media"],
        json!({"width": 30, "height": 20})
    );
}

#[tokio::test]
async fn sizing_previewing_and_fetching_an_image_read_it_through_paseo_once() {
    let image = png(30, 20);
    let sent = image.clone();
    let reads = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&reads);
    let hub = embedded_hub(move |request| {
        counted.fetch_add(1, Ordering::Relaxed);
        crate::upstream::fake_file_read(request, "image/png", &sent)
    })
    .await;
    let uri = holding_attachment(&hub).await;

    let facts = hub.read_media_facts(Path::new(ATTACHMENT)).await;
    assert_eq!(
        facts,
        Some((u64::try_from(image.len()).expect("fits"), Some((30, 20))))
    );
    let preview = PreviewSize {
        width: 15,
        height: 15,
    };
    let (still, _) = blob_of(embedded_fetch(&hub, &uri, Some(preview)).await);
    assert_eq!(media::dimensions(&still), Some((15, 10)));
    let (whole, _) = blob_of(embedded_fetch(&hub, &uri, None).await);
    assert_eq!(whole, image);

    assert_eq!(reads.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn opening_a_session_again_reads_its_images_through_paseo_afresh() {
    let image = png(30, 20);
    let reads = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&reads);
    let answer = paseo_idle(vec![paseo_agent("a1", "claude")]);
    let (upstream, _) = crate::upstream::fake(move |request| {
        if request["type"] == "file_explorer_request" {
            counted.fetch_add(1, Ordering::Relaxed);
            return crate::upstream::fake_file_read(request, "image/png", &image);
        }
        answer(request)
    });
    let hub = started_as_app(upstream).await;
    let uri = holding_attachment(&hub).await;

    open(&hub).await;
    blob_of(embedded_fetch(&hub, &uri, None).await);
    blob_of(embedded_fetch(&hub, &uri, None).await);
    assert_eq!(reads.load(Ordering::Relaxed), 1);

    open(&hub).await;
    blob_of(embedded_fetch(&hub, &uri, None).await);
    assert_eq!(reads.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn a_file_paseo_reports_missing_is_resource_not_found() {
    let hub = embedded_hub(refusing(
        "ENOENT: no such file or directory, open '/tmp/paseo-attachments-1/a.png'",
    ))
    .await;
    let uri = holding_attachment(&hub).await;

    let refused = embedded_fetch(&hub, &uri, None).await.expect_err("missing");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::RESOURCE_NOT_FOUND
    );
}

#[test]
fn a_paseo_failure_is_agent_failed_and_a_lost_connection_unreachable() {
    let refused = upstream_failure(&anyhow::Error::new(Refused {
        kind: "refused",
        message: "no such agent".into(),
    }));
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
    );
    assert_eq!(refused.reason(), Some("agentFailed"));
    assert_eq!(
        refused.data.expect("data")["detail"],
        json!("no such agent")
    );

    let lost = upstream_failure(&anyhow::anyhow!("the connection closed"));
    assert_eq!(
        lost.code,
        uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
    );
    assert_eq!(lost.reason(), Some("unreachable"));
}

#[tokio::test(start_paused = true)]
async fn an_answer_paseo_never_confirms_is_unanswered_and_stays_pending() {
    let hub = embedded_hub(|_| Vec::new()).await;
    *hub.inner.lock().await = asked();

    let failed = hub
        .respond_elicitation(answer("a1/elicitation-1", json!({"q1": "SQLite"})))
        .await
        .expect_err("never confirmed");

    assert_eq!(
        failed.code,
        uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
    );
    assert_eq!(failed.reason(), Some("unanswered"));
    let inner = hub.inner.lock().await;
    assert_eq!(Hub::pending_elicitations(&inner, "a1").len(), 1);
}

fn asked_permission() -> Inner {
    let mut inner = opened();
    Hub::permission_requested(&mut inner, "a1", request(), &mut Vec::new());
    inner
}

fn allowing(option_id: &str) -> RespondPermissionRequest {
    serde_json::from_value(json!({
        "permissionId": "a1/permission-1",
        "outcome": {"outcome": "selected", "optionId": option_id},
    }))
    .expect("a respond")
}

#[tokio::test(start_paused = true)]
async fn a_permission_answer_paseo_never_confirms_is_unanswered_and_stays_pending() {
    let hub = embedded_hub(|_| Vec::new()).await;
    *hub.inner.lock().await = asked_permission();

    let failed = hub
        .respond_permission(allowing("allow"))
        .await
        .expect_err("never confirmed");

    assert_eq!(
        failed.code,
        uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
    );
    assert_eq!(failed.reason(), Some("unanswered"));
    let inner = hub.inner.lock().await;
    assert!(inner.permissions["permission-1"].answering.is_none());
}

fn begin_permission(inner: &mut Inner) -> oneshot::Receiver<PermissionSettled> {
    match Hub::begin_permission_or_wait(inner, "a1/permission-1", "allow") {
        Ok(PermissionBegun::Sent(sent)) => sent.confirmed,
        _ => panic!("the first answer is sent"),
    }
}

#[test]
fn a_permission_resolves_once_paseo_confirms_the_answer() {
    let mut inner = asked_permission();
    let mut confirmed = begin_permission(&mut inner);
    assert!(inner.permissions.contains_key("permission-1"));

    let mut out = Vec::new();
    Hub::permission_resolved(
        &mut inner,
        "a1",
        "permission-1",
        &json!({"behavior": "allow"}),
        &mut out,
    );

    assert_eq!(confirmed.try_recv(), Ok(PermissionSettled::Accepted));
    let kinds: Vec<&str> = out
        .iter()
        .filter_map(|(event, _)| match event {
            Event::PermissionResolved(_) => Some("resolved"),
            Event::TranscriptUpdate(_) => Some("patch"),
            _ => None,
        })
        .collect();
    assert_eq!(kinds, ["resolved", "patch"]);
    let late = Hub::begin_permission_or_wait(&mut inner, "a1/permission-1", "deny")
        .err()
        .expect("answered");
    assert_eq!(
        late.code,
        uniji_protocol::envelope::error_code::UNKNOWN_PERMISSION
    );
    assert_eq!(
        late.data,
        Some(json!({"outcome": {"outcome": "selected", "optionId": "allow"}}))
    );
}

#[test]
fn a_permission_another_client_answered_first_is_lost_to_the_answer_in_flight() {
    let mut inner = asked_permission();
    let mut confirmed = begin_permission(&mut inner);

    Hub::permission_resolved(
        &mut inner,
        "a1",
        "permission-1",
        &json!({"behavior": "deny"}),
        &mut Vec::new(),
    );

    assert_eq!(
        confirmed.try_recv(),
        Ok(PermissionSettled::AnsweredElsewhere)
    );
    assert_eq!(
        inner.outcomes.of("a1/permission-1"),
        Some(&uniji_server::permission::selected("deny"))
    );
}

#[test]
fn a_permission_answer_paseo_refuses_leaves_it_answerable() {
    let mut inner = asked_permission();
    let mut confirmed = begin_permission(&mut inner);
    let Ok(PermissionBegun::InFlight(InFlight {
        refused: waiting, ..
    })) = Hub::begin_permission_or_wait(&mut inner, "a1/permission-1", "deny")
    else {
        panic!("the second answer waits behind the first");
    };

    Hub::answer_rejected(&mut inner, "permission-1", "The active Codex turn changed");

    assert_eq!(
        confirmed.try_recv(),
        Ok(PermissionSettled::Refused(
            "The active Codex turn changed".into()
        ))
    );
    assert_eq!(waiting.has_changed().ok(), Some(true));
    begin_permission(&mut inner);
}

#[test]
fn giving_up_on_an_answer_leaves_a_later_one_in_flight() {
    let mut inner = asked_permission();
    let Ok(PermissionBegun::Sent(first)) =
        Hub::begin_permission_or_wait(&mut inner, "a1/permission-1", "allow")
    else {
        panic!("the first answer is sent");
    };
    Hub::answer_rejected(&mut inner, "permission-1", "refused");
    let Ok(PermissionBegun::Sent(mut second)) =
        Hub::begin_permission_or_wait(&mut inner, "a1/permission-1", "deny")
    else {
        panic!("the second answer is sent");
    };

    Hub::abandon_answer(&mut inner, "permission-1", first.attempt);
    assert!(inner.permissions["permission-1"].answering.is_some());
    assert_eq!(
        second.confirmed.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    );

    Hub::abandon_answer(&mut inner, "permission-1", second.attempt);
    assert!(inner.permissions["permission-1"].answering.is_none());
    assert_eq!(
        second.confirmed.try_recv(),
        Err(oneshot::error::TryRecvError::Closed),
        "told nothing came, not that it was refused"
    );
}

#[test]
fn giving_up_on_a_question_leaves_a_later_answer_in_flight() {
    let mut inner = asked();
    let params = answer("a1/elicitation-1", json!({"q1": "SQLite"}));
    let first = Hub::begin_answer(&mut inner, &params).expect("valid");
    Hub::answer_rejected(&mut inner, "permission-q", "refused");
    let second = Hub::begin_answer(&mut inner, &params).expect("valid");

    Hub::abandon_answer(&mut inner, "permission-q", first.attempt);
    assert!(inner.elicitations["a1/elicitation-1"].answering.is_some());
    Hub::abandon_answer(&mut inner, "permission-q", second.attempt);
    assert!(inner.elicitations["a1/elicitation-1"].answering.is_none());
}

/// Paseo's snapshot can omit a request before the resolution it buffered arrives.
#[test]
fn a_snapshot_does_not_withdraw_a_permission_being_answered() {
    let mut inner = Inner::default();
    listed(&mut inner, "a1");
    Hub::permission_requested(&mut inner, "a1", request(), &mut Vec::new());
    let mut confirmed = begin_permission(&mut inner);
    let mut snapshot = agent("a1", "2099-01-01T00:00:00Z");
    snapshot.status = "running".into();
    Hub::upsert(&mut inner, snapshot, &mut Vec::new());

    assert!(inner.permissions.contains_key("permission-1"));
    assert!(confirmed.try_recv().is_err(), "not settled yet");
}

#[tokio::test]
async fn an_embedded_translator_has_no_default_cwd() {
    let hub = embedded_hub(refusing("unused")).await;

    let refused = hub
        .new_session(NewSessionRequest::default())
        .await
        .expect_err("no cwd to default to");

    assert_eq!(refused.reason(), Some("noDefault"));
    assert_eq!(refused.data.expect("data")["what"], "cwd");
}

#[tokio::test]
async fn any_other_paseo_refusal_is_not_resource_not_found() {
    for (error, code) in [
        (
            upstream::TOO_LARGE,
            uniji_protocol::envelope::error_code::INVALID_PARAMS,
        ),
        (
            "Access outside of workspace is not allowed",
            uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE,
        ),
    ] {
        let hub = embedded_hub(refusing(error)).await;
        let uri = holding_attachment(&hub).await;

        let refused = embedded_fetch(&hub, &uri, None).await.expect_err(error);
        assert_eq!(refused.code, code, "{error}");
    }
}

fn using(id: &str, updated_at: &str, last_usage: &Value) -> AgentSnapshot {
    agent_with(
        id,
        json!({"updatedAt": updated_at, "lastUsage": last_usage}),
    )
}

fn usage_pushes(out: &[Emitted]) -> Vec<SessionUsage> {
    out.iter()
        .filter_map(|(event, _)| match event {
            Event::SessionUsageChanged(changed) => Some(changed.usage.clone()),
            _ => None,
        })
        .collect()
}

const NO_PUSH: [SessionUsage; 0] = [];

fn reading(used: u64, size: u64, at: &str) -> SessionUsage {
    SessionUsage {
        used,
        size,
        measured_at: millis(at),
        cost: None,
    }
}

const MID_TURN: &str = r#"{"contextWindowMaxTokens":1000000,"contextWindowUsedTokens":124452}"#;
const IDLE: &str = r#"{"inputTokens":18,"cachedInputTokens":712211,"outputTokens":3487,
        "totalCostUsd":0.905,"contextWindowMaxTokens":1000000,"contextWindowUsedTokens":83769}"#;

fn parsed(raw: &str) -> Value {
    serde_json::from_str(raw).expect("json")
}

#[test]
fn a_reading_is_kept_across_a_snapshot_with_none() {
    let mut inner = opened();
    let mut out = Vec::new();
    Hub::upsert(
        &mut inner,
        using("a1", "2026-09-28T14:01:00Z", &parsed(MID_TURN)),
        &mut out,
    );
    Hub::upsert(
        &mut inner,
        using("a1", "2026-09-28T14:02:00Z", &parsed(IDLE)),
        &mut out,
    );
    let mut after = Vec::new();
    Hub::upsert(&mut inner, agent("a1", "2026-09-28T14:03:00Z"), &mut after);

    assert_eq!(
        usage_pushes(&out),
        [
            reading(124_452, 1_000_000, "2026-09-28T14:01:00Z"),
            reading(83_769, 1_000_000, "2026-09-28T14:02:00Z"),
        ]
    );
    assert_eq!(usage_pushes(&after), NO_PUSH);
    assert_eq!(
        inner.summary("a1").expect("a row").uniji.usage,
        Some(reading(83_769, 1_000_000, "2026-09-28T14:02:00Z"))
    );
}

#[test]
fn an_unchanged_reading_is_not_pushed() {
    let mut inner = opened();
    Hub::upsert(
        &mut inner,
        using("a1", "2026-09-28T14:02:00Z", &parsed(IDLE)),
        &mut Vec::new(),
    );
    let mut out = Vec::new();
    Hub::upsert(
        &mut inner,
        using("a1", "2026-09-28T14:02:00Z", &parsed(IDLE)),
        &mut out,
    );

    assert_eq!(out.len(), 0, "nothing moved: {out:?}");
    assert_eq!(
        inner.summary("a1").expect("a row").uniji.usage,
        Some(reading(83_769, 1_000_000, "2026-09-28T14:02:00Z"))
    );
}

#[test]
fn a_later_snapshot_with_the_same_reading_keeps_its_time() {
    let mut inner = opened();
    Hub::upsert(
        &mut inner,
        using("a1", "2026-09-28T14:02:00Z", &parsed(IDLE)),
        &mut Vec::new(),
    );
    let mut out = Vec::new();
    Hub::upsert(
        &mut inner,
        using("a1", "2026-09-28T14:04:00Z", &parsed(IDLE)),
        &mut out,
    );

    assert_eq!(usage_pushes(&out), NO_PUSH);
    assert_eq!(
        changed_rows(&out)[0].uniji.usage,
        Some(reading(83_769, 1_000_000, "2026-09-28T14:02:00Z"))
    );
}

#[test]
fn a_reading_needs_a_window() {
    for last_usage in [
        json!({"contextWindowUsedTokens": 5, "contextWindowMaxTokens": 0}),
        json!({"contextWindowUsedTokens": 5}),
        json!({"contextWindowUsedTokens": -1, "contextWindowMaxTokens": 10}),
    ] {
        let mut inner = opened();
        let mut out = Vec::new();
        Hub::upsert(
            &mut inner,
            using("a1", "2026-09-28T14:01:00Z", &last_usage),
            &mut out,
        );
        assert_eq!(
            inner.summary("a1").expect("a row").uniji.usage,
            None,
            "{last_usage}"
        );
        assert_eq!(usage_pushes(&out), NO_PUSH, "{last_usage}");
    }
}

#[test]
fn an_odd_last_usage_costs_the_reading_not_the_agent() {
    for last_usage in [
        json!("garbage"),
        json!({"contextWindowUsedTokens": 83_769.5, "contextWindowMaxTokens": 1_000_000}),
    ] {
        let mut inner = opened();
        Hub::upsert(
            &mut inner,
            using("a1", "2026-09-28T14:01:00Z", &last_usage),
            &mut Vec::new(),
        );
        assert_eq!(
            inner.summary("a1").expect("a row").uniji.usage,
            None,
            "{last_usage}"
        );
    }
}

#[test]
fn a_removed_agent_forgets_its_reading() {
    let mut inner = opened();
    Hub::upsert(
        &mut inner,
        using("a1", "2026-09-28T14:01:00Z", &parsed(IDLE)),
        &mut Vec::new(),
    );
    Hub::remove(&mut inner, "a1", &mut Vec::new());
    Hub::upsert(
        &mut inner,
        agent("a1", "2026-09-28T14:02:00Z"),
        &mut Vec::new(),
    );

    assert_eq!(inner.summary("a1").expect("a row").uniji.usage, None);
}

#[test]
fn a_reading_is_pushed_for_an_unopened_session_too() {
    let mut inner = Inner::default();
    let mut out = Vec::new();
    Hub::upsert(
        &mut inner,
        using("a1", "2026-09-28T14:01:00Z", &parsed(IDLE)),
        &mut out,
    );

    assert_eq!(
        usage_pushes(&out),
        [reading(83_769, 1_000_000, "2026-09-28T14:01:00Z")]
    );
    assert_eq!(
        changed_rows(&out)[0].uniji.usage,
        Some(reading(83_769, 1_000_000, "2026-09-28T14:01:00Z"))
    );
}

pub(super) const USAGE: ServerInfo = ServerInfo {
    usage_sources: true,
    version: None,
    hostname: None,
};

pub(super) type Reports = Arc<std::sync::Mutex<Vec<Value>>>;

pub(super) fn usage_report(id: &str, used_pct: f64) -> Value {
    let (source, _) = id.split_once(':').expect("source:key");
    json!({
        "id": id,
        "account": {},
        "fetchedAt": "2026-10-07T08:00:00.000Z",
        "sourceId": source,
        "sourceLabel": source,
        "report": {"status": "available", "windows": [
            {"id": "weekly", "label": "Weekly", "usedPct": used_pct, "tone": "ok"},
        ]},
    })
}

/// Paseo with `agents` listed, answering every usage read with `reports`
/// as one `.update` frame each and a closing `.response`.
pub(super) fn paseo(
    agents: Vec<Value>,
    reports: &Reports,
) -> impl Fn(&Value) -> Vec<Value> + use<> {
    let reports = Arc::clone(reports);
    move |request| match request["type"].as_str().unwrap_or_default() {
        "fetch_agents_request" => vec![json!({"type": "fetch_agents_response", "payload": {
            "entries": agents.iter().map(|agent| json!({"agent": agent})).collect::<Vec<_>>(),
            "pageInfo": {"hasMore": false},
        }})],
        USAGE_REPORTS => {
            let mut frames: Vec<Value> = reports
                .lock()
                .expect("unpoisoned")
                .iter()
                .map(|report| json!({"type": "usage.list_reports.update", "payload": {"report": report}}))
                .collect();
            frames.push(json!({"type": USAGE_REPORTS_END, "payload": {"error": null}}));
            frames
        }
        _ => vec![json!({"type": "reply", "payload": {"entries": []}})],
    }
}

pub(super) fn paseo_idle(agents: Vec<Value>) -> impl Fn(&Value) -> Vec<Value> + use<> {
    paseo(agents, &Reports::default())
}

pub(super) fn paseo_agent(id: &str, provider: &str) -> Value {
    json!({
        "id": id, "provider": provider, "cwd": "/tmp", "status": "idle",
        "createdAt": "2026-10-07T08:00:00Z", "updatedAt": "2026-10-07T08:00:00Z",
    })
}

fn account_events(events: &[Event]) -> Vec<(&'static str, String, Option<f64>)> {
    events
        .iter()
        .filter_map(|event| match event {
            Event::AccountChanged(params) => {
                let used = match &params.account.report {
                    uniji_protocol::account::AccountReport::Available { windows, .. } => {
                        windows[0].used_pct
                    }
                    _ => None,
                };
                Some(("update", params.account.account_id.clone(), used))
            }
            Event::AccountRemoved(params) => Some(("removed", params.account_id.clone(), None)),
            _ => None,
        })
        .collect()
}

fn drained(events: &mut broadcast::Receiver<Emitted>) -> Vec<Event> {
    std::iter::from_fn(|| events.try_recv().ok().map(|(event, _)| event)).collect()
}

#[tokio::test]
async fn accounts_read_before_a_client_connects_are_listed_at_the_last_change() {
    let reports: Reports = Arc::new(std::sync::Mutex::new(vec![
        usage_report("claude:a", 31.0),
        usage_report("codex:b", 12.0),
    ]));
    let (upstream, _) = crate::upstream::fake(paseo(Vec::new(), &reports));
    let hub = Hub::start(upstream, USAGE).await.expect("started");

    hub.refresh_accounts().await;
    let listed = hub.list_accounts(&SnapshotHold::none()).await;

    assert_eq!(ids(&listed), ["claude:a", "codex:b"]);
    assert_eq!(listed.seq, 2);
}

fn ids(listed: &AccountListResponse) -> Vec<&str> {
    listed
        .accounts
        .iter()
        .map(|account| account.account_id.as_str())
        .collect()
}

#[tokio::test]
async fn an_unchanged_read_pushes_nothing_and_a_dropped_report_is_removed() {
    let reports: Reports = Arc::new(std::sync::Mutex::new(vec![
        usage_report("claude:a", 31.0),
        usage_report("codex:b", 12.0),
    ]));
    let (upstream, _) = crate::upstream::fake(paseo(Vec::new(), &reports));
    let hub = Hub::start(upstream, USAGE).await.expect("started");
    hub.refresh_accounts().await;
    let mut events = hub.events.subscribe();

    hub.refresh_accounts().await;
    assert_eq!(account_events(&drained(&mut events)), []);

    reports.lock().expect("unpoisoned")[0] = usage_report("claude:a", 40.0);
    reports.lock().expect("unpoisoned").pop();
    hub.refresh_accounts().await;
    assert_eq!(
        account_events(&drained(&mut events)),
        [
            ("removed", "codex:b".into(), None),
            ("update", "claude:a".into(), Some(40.0)),
        ]
    );
}

#[tokio::test]
async fn a_read_with_an_undecodable_report_removes_nothing() {
    let reports: Reports = Arc::new(std::sync::Mutex::new(vec![
        usage_report("claude:a", 31.0),
        usage_report("codex:b", 12.0),
    ]));
    let (upstream, _) = crate::upstream::fake(paseo(Vec::new(), &reports));
    let hub = Hub::start(upstream, USAGE).await.expect("started");
    hub.refresh_accounts().await;
    let mut events = hub.events.subscribe();

    reports.lock().expect("unpoisoned")[1] = json!({"id": "codex:b"});
    hub.refresh_accounts().await;

    assert_eq!(account_events(&drained(&mut events)), []);
    let listed = hub.list_accounts(&SnapshotHold::none()).await;
    assert_eq!(ids(&listed), ["claude:a", "codex:b"]);
}

#[tokio::test]
async fn a_session_on_a_removed_account_is_pushed_without_it() {
    let reports: Reports = Arc::new(std::sync::Mutex::new(vec![usage_report("claude:a", 31.0)]));
    let (upstream, _) = crate::upstream::fake(paseo(vec![paseo_agent("a1", "claude")], &reports));
    let hub = Hub::start(upstream, USAGE).await.expect("started");
    tokio::time::timeout(Duration::from_secs(5), async {
        while hub
            .inner
            .lock()
            .await
            .summary("a1")
            .expect("a row")
            .uniji
            .account
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("resolved");
    let mut events = hub.events.subscribe();

    reports.lock().expect("unpoisoned").clear();
    hub.refresh_accounts().await;

    let pushed = drained(&mut events);
    assert_eq!(
        account_events(&pushed),
        [("removed", "claude:a".into(), None)]
    );
    let rows: Vec<Option<String>> = pushed
        .iter()
        .filter_map(|event| match event {
            Event::SessionChanged(params) => Some(params.session.uniji.account.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(rows, [None]);
    assert!(hub.inner.lock().await.sessions["a1"].account.is_none());
}

#[tokio::test]
async fn accounts_are_read_only_once_a_client_connects() {
    let reports: Reports = Arc::new(std::sync::Mutex::new(vec![usage_report("claude:a", 31.0)]));
    let (upstream, requested) = crate::upstream::fake(paseo(Vec::new(), &reports));
    let hub = Hub::start(upstream, USAGE).await.expect("started");
    let read = || times(&requested, USAGE_REPORTS);

    tokio::spawn(Arc::clone(&hub).read_accounts());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(read(), 0);

    let _client = hub.connected();
    tokio::time::timeout(Duration::from_secs(5), async {
        while read() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("read once a client connected");
}

#[tokio::test]
async fn a_sessions_account_is_resolved_and_pushed_as_a_session_change() {
    let reports: Reports = Arc::new(std::sync::Mutex::new(vec![usage_report("claude:a", 31.0)]));
    let (upstream, _) = crate::upstream::fake(paseo(vec![paseo_agent("a1", "claude")], &reports));
    let hub = Hub::start(upstream, USAGE).await.expect("started");

    let account = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(account) = hub
                .inner
                .lock()
                .await
                .summary("a1")
                .expect("a row")
                .uniji
                .account
                .clone()
            {
                return account;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("resolved");

    assert_eq!(account, "claude:a");
    let listed = hub.list_accounts(&SnapshotHold::none()).await;
    assert_eq!(ids(&listed), ["claude:a"]);
}

async fn hub_with_agent(
    status: &str,
    pending: Value,
) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
    let mut agent = paseo_agent("a1", "claude");
    agent["status"] = json!(status);
    agent["pendingPermissions"] = pending;
    let (upstream, requested) = crate::upstream::fake(paseo_idle(vec![agent]));
    let hub = started(upstream).await;
    (hub, requested)
}

fn steer_params() -> PromptRequest {
    PromptRequest::text("a1", "and the tests").steering()
}

fn message_id_of(reply: Reply) -> String {
    serde_json::from_value::<uniji_protocol::prompt::PromptResponse>(reply.expect("steered"))
        .expect("a prompt result")
        .message_id
        .to_string()
}

fn sent(requested: &std::sync::Mutex<Vec<String>>, kind: &str) -> bool {
    times(requested, kind) > 0
}

fn times(requested: &std::sync::Mutex<Vec<String>>, kind: &str) -> usize {
    requested
        .lock()
        .expect("unpoisoned")
        .iter()
        .filter(|sent| *sent == kind)
        .count()
}

/// No fold, so nothing reads where Paseo recorded the message.
#[tokio::test]
async fn a_steer_on_a_session_no_client_opened_is_answered_with_the_id_it_was_sent_under() {
    for (status, pending) in [
        ("running", json!([])),
        (
            "running",
            json!([{"id": "permission-1", "provider": "claude", "name": "Bash", "kind": "tool"}]),
        ),
    ] {
        let (hub, _) = hub_with_agent(status, pending).await;
        assert_ne!(message_id_of(hub.steer(steer_params()).await), "");
    }
}

type Listed = Arc<std::sync::Mutex<Value>>;

fn compact() -> Value {
    json!({"name": "compact", "description": "Summarise", "argumentHint": "focus on"})
}

fn listing_compact() -> Listed {
    Arc::new(std::sync::Mutex::new(
        json!({"commands": [compact()], "error": null}),
    ))
}

async fn hub_listing(listed: &Listed) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
    hub_listing_for(listed, paseo_agent("a1", "claude")).await
}

/// Paseo with `agent` listed and a ready `claude` provider that creates `n1`.
async fn hub_listing_for(
    listed: &Listed,
    agent: Value,
) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
    hub_listing_kept(listed, agent, Kept::default()).await
}

async fn hub_listing_kept(
    listed: &Listed,
    agent: Value,
    kept: Kept,
) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
    let answer = paseo_idle(vec![agent]);
    let listed = Arc::clone(listed);
    let (upstream, requested) =
        crate::upstream::fake(
            move |request| match request["type"].as_str().unwrap_or_default() {
                "list_commands_request" => {
                    let mut payload = listed.lock().expect("unpoisoned").clone();
                    payload["agentId"] = request["agentId"].clone();
                    vec![json!({"type": "list_commands_response", "payload": payload})]
                }
                "get_providers_snapshot_request" => vec![json!({"type": "reply", "payload": {
                    "entries": [{"provider": "claude", "status": "ready"}],
                }})],
                "create_agent_request" => vec![json!({"type": "reply", "payload": {
                    "agent": paseo_agent("n1", "claude"),
                }})],
                _ => answer(request),
            },
        );
    let hub = Hub::start_hosted(upstream, ServerInfo::default(), Host::local(), kept)
        .await
        .expect("started");
    (hub, requested)
}

fn open_params() -> OpenSessionRequest {
    serde_json::from_value(json!({"sessionId": "a1"})).expect("open params")
}

async fn open(hub: &Hub) -> Value {
    hub.open_session(open_params(), &SnapshotHold::none())
        .await
        .expect("opened")
}

async fn resumed(hub: &Hub, id: &str) -> Value {
    hub.resume(ResumeSessionRequest {
        system_prompt: None,
        mcp_servers: None,
        additional_directories: None,
        session_id: id.to_string(),
        replay_from: None,
        config_options: Vec::new(),
    })
    .await
    .expect("resumed")
}

#[tokio::test]
async fn opening_a_session_does_not_log_its_pending_permission_as_arriving_again() {
    let (captured, _guard) = Captured::start();
    let (hub, _) = hub_with_agent(
        "running",
        json!([{"id": "permission-1", "provider": "claude", "name": "Bash", "kind": "tool"}]),
    )
    .await;

    open(&hub).await;

    let log = captured.lines();
    let raised = saying(
        &lines_about(&log, "permission=permission-1"),
        "permission requested",
    );
    assert_eq!(raised.len(), 1, "{log:#?}");
}

fn commands_in(reply: &Value) -> Value {
    reply["availableCommands"].clone()
}

#[tokio::test]
async fn a_session_call_carries_the_commands_paseo_lists() {
    let listed: Listed = Arc::new(std::sync::Mutex::new(
        json!({"commands": [compact(), {"name": "clear", "description": "Reset", "argumentHint": ""}], "error": null}),
    ));
    let (hub, _) = hub_listing(&listed).await;

    let opened = open(&hub).await;
    let resumed = resumed(&hub, "a1").await;

    let _snapshots = snapshot::settings().bind_to_scope();
    assert_json_snapshot!(commands_in(&opened));
    assert_eq!(commands_in(&resumed), commands_in(&opened));
}

fn listed_requests(requested: &std::sync::Mutex<Vec<String>>) -> usize {
    times(requested, "list_commands_request")
}

#[tokio::test]
async fn opening_a_closed_session_lists_nothing_and_returns_the_kept_list() {
    let listed = listing_compact();
    let mut closed = paseo_agent("a1", "claude");
    closed["status"] = json!("closed");
    let (hub, requested) = hub_listing_for(&listed, closed).await;

    let opened = open(&hub).await;
    assert_eq!(
        commands_in(&opened),
        Value::Null,
        "nothing kept, nothing sent"
    );

    session_of(&mut *hub.inner.lock().await, "a1").commands = (
        1,
        vec![v2::AvailableCommand::Command(v2::Command::new(
            "review", "Review",
        ))],
    );
    let reopened = open(&hub).await;

    assert_eq!(commands_in(&reopened)[0]["name"], "review");
    assert_eq!(listed_requests(&requested), 0);
}

#[tokio::test]
async fn opening_a_loaded_session_still_lists() {
    let listed = listing_compact();
    let (hub, requested) = hub_listing(&listed).await;

    let opened = open(&hub).await;

    assert_eq!(commands_in(&opened)[0]["name"], "compact");
    assert_eq!(listed_requests(&requested), 1);
}

#[tokio::test]
async fn a_new_session_carries_the_commands_paseo_lists() {
    let listed = listing_compact();
    let (hub, requested) = hub_listing(&listed).await;

    let created = hub
        .new_session(NewSessionRequest::default())
        .await
        .expect("created");

    assert_eq!(created["sessionId"], "n1");
    assert_eq!(commands_in(&created)[0]["name"], "compact");
    assert!(sent(&requested, "create_agent_request"));
}

/// Paseo with a ready `claude` listing `opus` and `sonnet`, silent on each
/// of `stalled`, whose create of `n1` is answered by `create`.
async fn hub_cataloguing(
    stalled: &'static [&'static str],
    patient: bool,
    create: impl Fn(&Value) -> Vec<Value> + Send + 'static,
) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<Value>>>) {
    let answer = paseo_idle(Vec::new());
    let creates = Arc::new(std::sync::Mutex::new(Vec::new()));
    let kept = Arc::clone(&creates);
    let answering = move |request: &Value| {
        let kind = request["type"].as_str().unwrap_or_default();
        if stalled.contains(&kind) {
            return Vec::new();
        }
        match kind {
            "get_providers_snapshot_request" => vec![json!({"type": "reply", "payload": {
                "entries": [{"provider": "claude", "status": "ready", "defaultModeId": "plan"}],
            }})],
            "list_provider_models_request" => {
                vec![json!({"type": "reply", "payload": {"models": [
                    {"id": "opus", "label": "Opus", "isDefault": true},
                    {"id": "sonnet", "label": "Sonnet"},
                ]}})]
            }
            "list_provider_modes_request" => vec![json!({"type": "reply", "payload": {
                "modes": [{"id": "default", "label": "Default"}, {"id": "plan", "label": "Plan"}],
            }})],
            "list_provider_features_request" => vec![json!({"type": "reply", "payload": {
                "features": [{"type": "toggle", "id": "fast_mode", "label": "Fast", "value": false}],
            }})],
            "create_agent_request" => {
                kept.lock().expect("unpoisoned").push(request.clone());
                create(request)
            }
            _ => answer(request),
        }
    };
    let (upstream, _) = if patient {
        crate::upstream::fake_patient(answering)
    } else {
        crate::upstream::fake(answering)
    };
    let hub = started(upstream).await;
    (hub, creates)
}

fn creates_n1(_: &Value) -> Vec<Value> {
    vec![json!({"type": "reply", "payload": {"agent": paseo_agent("n1", "claude")}})]
}

fn current_of(reply: &Value, id: &str) -> Option<String> {
    reply["configOptions"]
        .as_array()?
        .iter()
        .find(|option| option["configId"] == id)
        .and_then(|option| option["currentValue"].as_str())
        .map(String::from)
}

fn on_sonnet() -> Vec<InitialSessionConfigOption> {
    serde_json::from_value(json!([{"configId": "model", "type": "id", "value": "sonnet"}]))
        .expect("starting values")
}

#[tokio::test(start_paused = true)]
async fn a_preview_offers_what_answered_within_the_catalog_timeout() {
    let (hub, _) = hub_cataloguing(
        &[
            "list_provider_models_request",
            "list_provider_modes_request",
        ],
        true,
        creates_n1,
    )
    .await;
    let started = Instant::now();

    let preview = hub
        .session_options(SessionOptionsRequest {
            cwd: Some(PathBuf::from("/tmp")),
            ..SessionOptionsRequest::default()
        })
        .await
        .expect("previewed");

    let waited = started.elapsed();
    assert!(
        waited < CATALOG_TIMEOUT + Duration::from_secs(1),
        "two stalls wait one catalog timeout, not one each: {waited:?}"
    );
    assert!(CATALOG_TIMEOUT < crate::upstream::REQUEST_TIMEOUT);
    assert_eq!(current_of(&preview, "mode").as_deref(), Some("plan"));
    assert_eq!(
        preview["configOptions"][1]["configId"], "feature:fast_mode",
        "{preview}"
    );
}

#[tokio::test]
async fn a_starting_value_paseo_refuses_still_creates_the_session() {
    let (hub, creates) = hub_cataloguing(&[], false, |request| {
        if request["config"]["model"] == "sonnet" {
            vec![json!({"type": "reply", "payload": {"error": "model sonnet is not available"}})]
        } else {
            creates_n1(request)
        }
    })
    .await;

    let session = hub
        .new_session(NewSessionRequest {
            cwd: Some(PathBuf::from("/tmp")),
            config_options: on_sonnet(),
            ..NewSessionRequest::default()
        })
        .await
        .expect("created at the agent's choice");

    assert_eq!(session["sessionId"], "n1");
    let creates = creates.lock().expect("unpoisoned");
    assert_eq!(creates.len(), 2, "{creates:?}");
    assert_eq!(creates[0]["config"]["model"], "sonnet");
    assert!(creates[1]["config"].get("model").is_none(), "{creates:?}");
}

#[tokio::test(start_paused = true)]
async fn a_create_that_times_out_is_not_sent_again() {
    let (hub, creates) = hub_cataloguing(&[], false, |_| Vec::new()).await;

    let refused = hub
        .new_session(NewSessionRequest {
            cwd: Some(PathBuf::from("/tmp")),
            config_options: on_sonnet(),
            ..NewSessionRequest::default()
        })
        .await
        .expect_err("unavailable");

    assert_eq!(refused.code, RpcError::agent_unavailable("").code);
    assert_eq!(creates.lock().expect("unpoisoned").len(), 1);
}

const WORKTREE: &str = "/w/.paseo/worktrees/1a2b3c/ragged-frog";

/// Paseo whose create answers an agent in [`WORKTREE`], keeping the
/// request, over a checkout that is a git repository or not.
async fn hub_making_worktrees(
    checkout_is_git: bool,
) -> (Arc<Hub>, Arc<std::sync::Mutex<Option<Value>>>) {
    let answer = paseo_idle(Vec::new());
    let created = Arc::new(std::sync::Mutex::new(None));
    let kept = Arc::clone(&created);
    let (upstream, _) =
        crate::upstream::fake(
            move |request| match request["type"].as_str().unwrap_or_default() {
                "get_providers_snapshot_request" => vec![json!({"type": "reply", "payload": {
                    "entries": [{"provider": "claude", "status": "ready"}],
                }})],
                "create_agent_request" => {
                    *kept.lock().expect("unpoisoned") = Some(request.clone());
                    let mut agent = paseo_agent("n1", "claude");
                    agent["cwd"] = json!(WORKTREE);
                    vec![json!({"type": "reply", "payload": {"agent": agent}})]
                }
                "checkout_status_request" if request["cwd"] == WORKTREE => {
                    vec![json!({"type": "reply", "payload": {
                        "cwd": WORKTREE, "error": null, "isGit": true,
                        "isPaseoOwnedWorktree": true, "repoRoot": WORKTREE,
                        "mainRepoRoot": "/w/uniji", "currentBranch": "ragged-frog",
                        "isDirty": false, "baseRef": "main",
                    }})]
                }
                "checkout_status_request" => vec![json!({"type": "reply", "payload": {
                    "cwd": request["cwd"], "error": null, "isGit": checkout_is_git,
                    "isPaseoOwnedWorktree": false,
                }})],
                _ => answer(request),
            },
        );
    let hub = started(upstream).await;
    (hub, created)
}

fn in_a_new_worktree() -> NewSessionRequest {
    NewSessionRequest::default().with_worktree(uniji_protocol::session::NewWorktree {})
}

#[tokio::test]
async fn a_session_asked_in_a_new_worktree_runs_in_one_paseo_makes() {
    let (hub, created) = hub_making_worktrees(true).await;

    hub.new_session(in_a_new_worktree()).await.expect("created");

    let request = created.lock().expect("unpoisoned").clone().expect("sent");
    assert_eq!(request["worktree"]["mode"], "branch-off", "{request}");
    assert!(
        request["worktree"]["newBranch"]
            .as_str()
            .is_some_and(|branch| branch.starts_with("uniji-")),
        "{request}"
    );
    assert!(request.get("git").is_none(), "{request}");
    let checkout = hub
        .inner
        .lock()
        .await
        .summary("n1")
        .expect("a row")
        .uniji
        .checkout
        .clone();
    assert_eq!(
        checkout.and_then(|checkout| checkout.worktree),
        Some(uniji_protocol::session::WorktreeKind::Managed)
    );
}

#[tokio::test]
async fn a_session_asked_without_a_worktree_asks_paseo_for_none() {
    let (hub, created) = hub_making_worktrees(true).await;

    hub.new_session(NewSessionRequest::default())
        .await
        .expect("created");

    let request = created.lock().expect("unpoisoned").clone().expect("sent");
    assert_eq!(request.get("git"), None, "{request}");
    assert_eq!(request["labels"], json!({}), "{request}");
}

#[tokio::test]
async fn a_worktree_outside_a_repository_is_refused_before_paseo_creates() {
    let (hub, created) = hub_making_worktrees(false).await;

    let refused = hub
        .new_session(in_a_new_worktree())
        .await
        .expect_err("no repository to make a worktree of");

    assert_eq!(refused.code, RpcError::invalid_params("").code);
    assert_eq!(refused.reason(), Some("notARepository"));
    assert!(refused.message.contains("git"), "{}", refused.message);
    assert_eq!(*created.lock().expect("unpoisoned"), None);
}

async fn listed_is_git(git_root: &'static str, path: &str) -> Value {
    let answer = paseo_idle(Vec::new());
    let (upstream, _) =
        crate::upstream::fake(
            move |request| match request["type"].as_str().unwrap_or_default() {
                "project.list.request" => vec![json!({"type": "reply", "payload": {
                    "projects": [{"projectRootPath": "/w"}],
                }})],
                "file_explorer_request" => vec![json!({"type": "reply", "payload": {
                    "directory": {"path": request["path"], "entries": []},
                }})],
                "checkout_status_request" => {
                    let cwd = request["cwd"].as_str().unwrap_or_default();
                    vec![json!({"type": "reply", "payload": {
                        "cwd": cwd, "error": null, "isGit": cwd.starts_with(git_root),
                    }})]
                }
                _ => answer(request),
            },
        );
    let hub = started(upstream).await;
    let listing = hub
        .list_directory(ListDirectoryRequest::at(path))
        .await
        .expect("listed");
    listing["isGit"].clone()
}

#[tokio::test]
async fn a_relative_path_is_refused_before_paseo_is_asked() {
    let answer = paseo_idle(Vec::new());
    let (upstream, requested) = crate::upstream::fake(answer);
    let hub = started(upstream).await;
    let before = requested.lock().expect("unpoisoned").len();

    let refused = hub
        .list_directory(ListDirectoryRequest::at("w"))
        .await
        .expect_err("a relative path is refused");

    assert_eq!(refused.code, RpcError::invalid_params("").code);
    assert_eq!(refused.message, "path must be absolute: w");
    assert_eq!(requested.lock().expect("unpoisoned").len(), before);
}

const LINKED: &str = "/w/uniji-linked";

/// Paseo listing `agents`, reading [`WORKTREE`] as a tree it made and [`LINKED`] as one it
/// did not, and keeping every `paseo_worktree_archive_request`.
async fn hub_archiving_worktrees(
    agents: Vec<Value>,
) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<Value>>>) {
    hub_archiving_worktrees_refusing(agents, false).await
}

async fn hub_archiving_worktrees_refusing(
    agents: Vec<Value>,
    refusing: bool,
) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<Value>>>) {
    let answer = paseo_idle(agents.clone());
    let handed_back = Arc::new(std::sync::Mutex::new(Vec::new()));
    let kept = Arc::clone(&handed_back);
    let (upstream, requested) = crate::upstream::fake_delaying(None, move |request| {
        match request["type"].as_str().unwrap_or_default() {
            "checkout_status_request" => vec![json!({"type": "reply", "payload": {
                "cwd": request["cwd"], "isGit": true,
                "isPaseoOwnedWorktree": request["cwd"] == WORKTREE,
                "repoRoot": request["cwd"], "mainRepoRoot": "/w/uniji",
            }})],
            "paseo_worktree_archive_request" => {
                kept.lock().expect("unpoisoned").push(request.clone());
                vec![
                    json!({"type": "paseo_worktree_archive_response", "payload": {
                        "success": !refusing, "removedAgents": [],
                        "error": refusing.then(|| json!({"code": "NOT_ALLOWED", "message": "dirty"})),
                    }}),
                ]
            }
            _ => answer(request),
        }
    });
    let hub = started(upstream).await;
    let cwds: HashSet<&str> = agents
        .iter()
        .filter(|agent| agent.get("archivedAt").is_none())
        .filter_map(|agent| agent["cwd"].as_str())
        .collect();
    settled_checkout_reads(&requested, cwds.len()).await;
    (hub, handed_back)
}

fn agent_in(id: &str, cwd: &str) -> Value {
    let mut agent = paseo_agent(id, "claude");
    agent["cwd"] = json!(cwd);
    agent
}

async fn archive_agent(hub: &Hub, id: &str) {
    hub.archive(ArchiveSessionRequest::new(id.to_string()))
        .await
        .expect("archived");
}

#[tokio::test]
async fn archiving_an_agent_in_a_tree_paseo_made_hands_the_tree_back_to_paseo() {
    let (hub, handed_back) = hub_archiving_worktrees(vec![agent_in("a1", WORKTREE)]).await;

    archive_agent(&hub, "a1").await;

    let sent = handed_back.lock().expect("unpoisoned").clone();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0]["worktreePath"], WORKTREE);
    assert_eq!(sent[0].get("scope"), None, "{sent:?}");
}

#[tokio::test]
async fn a_tree_paseo_refuses_to_remove_is_reported_on_the_archived_session() {
    let (hub, _) = hub_archiving_worktrees_refusing(vec![agent_in("a1", WORKTREE)], true).await;

    archive_agent(&hub, "a1").await;
    let mut agent = hub.held("a1").await.expect("an agent");
    agent.archived_at = Some("2026-11-21T12:00:00Z".to_string());
    let mut out = Vec::new();
    Hub::refresh_row(&mut *hub.inner.lock().await, &agent, &mut out);

    let checkout = hub
        .inner
        .lock()
        .await
        .summary("a1")
        .expect("a row")
        .uniji
        .checkout
        .clone()
        .expect("a checkout");
    assert_eq!(
        checkout.kept.as_deref(),
        Some("Paseo refused to remove it: dirty")
    );
}

#[tokio::test]
async fn a_tree_paseo_did_not_make_is_left_alone_on_archive() {
    let (hub, handed_back) = hub_archiving_worktrees(vec![agent_in("a1", LINKED)]).await;

    archive_agent(&hub, "a1").await;

    assert!(handed_back.lock().expect("unpoisoned").is_empty());
}

#[tokio::test]
async fn a_tree_another_live_agent_works_in_is_not_handed_back() {
    let (hub, handed_back) =
        hub_archiving_worktrees(vec![agent_in("a1", WORKTREE), agent_in("a2", WORKTREE)]).await;

    archive_agent(&hub, "a1").await;

    assert!(handed_back.lock().expect("unpoisoned").is_empty());
}

async fn hub_reading_checkouts(
    agents: Vec<Value>,
) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
    hub_reading_checkouts_after(agents, None).await
}

async fn hub_reading_checkouts_after(
    agents: Vec<Value>,
    delay: Option<Duration>,
) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
    let answer = paseo_idle(agents);
    let delayed = delay.map(|delay| ("checkout_status_request", delay));
    let (upstream, requested) =
        crate::upstream::fake_delaying(delayed, move |request| {
            match request["type"].as_str().unwrap_or_default() {
                "checkout_status_request" => vec![json!({"type": "reply", "payload": {
                    "cwd": request["cwd"], "isGit": true, "repoRoot": request["cwd"],
                    "currentBranch": "main",
                }})],
                _ => answer(request),
            }
        });
    let hub = started(upstream).await;
    (hub, requested)
}

#[tokio::test(start_paused = true)]
async fn a_diff_paseo_never_answers_is_an_error_of_its_reading() {
    for silent in ["checkout_status_request", "file_explorer_request"] {
        let answer = paseo_idle(vec![paseo_agent("a1", "claude")]);
        let delayed = Some((silent, Duration::from_secs(600)));
        let (upstream, _) = crate::upstream::fake_delaying(delayed, move |request| {
            match request["type"].as_str().unwrap_or_default() {
                "checkout_status_request" => vec![json!({"type": "reply", "payload": {
                    "cwd": request["cwd"], "isGit": false,
                }})],
                "file_explorer_request" => vec![json!({"type": "reply", "payload": {}})],
                _ => answer(request),
            }
        });
        let hub = started(upstream).await;

        let refused = hub
            .diff(uniji_protocol::session::SessionDiffRequest::new("a1"))
            .await
            .expect_err("no diff");

        assert_eq!(refused.code, error_code::INTERNAL_ERROR, "{silent}");
        assert!(refused.message.contains(silent), "{}", refused.message);
    }
}

fn checkout_reads(requested: &std::sync::Mutex<Vec<String>>) -> usize {
    times(requested, "checkout_status_request")
}

async fn settled_checkout_reads(requested: &std::sync::Mutex<Vec<String>>, expected: usize) {
    while checkout_reads(requested) < expected {
        tokio::task::yield_now().await;
    }
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

/// Its Paseo reads `/tmp` as on `main` and `a1`'s timeline as one reply,
/// or, when not `answering`, never answers either.
async fn hub_recalling(
    recall: &Arc<Recall>,
    answering: bool,
) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
    let answer = paseo_idle(vec![paseo_agent("a1", "claude")]);
    let (upstream, requested) = crate::upstream::fake_delaying(None, move |request| {
        match request["type"].as_str().unwrap_or_default() {
            "checkout_status_request" | "fetch_agent_timeline_request" if !answering => Vec::new(),
            "checkout_status_request" => vec![json!({"type": "reply", "payload": {
                "cwd": request["cwd"], "isGit": true, "repoRoot": request["cwd"],
                "currentBranch": "main",
            }})],
            "fetch_agent_timeline_request" => {
                vec![json!({"type": "fetch_agent_timeline_response", "payload": {
                    "entries": [{"item": {"type": "assistant_message", "text": "done"},
                                 "turnId": "t1", "timestamp": "2026-10-07T08:00:00Z",
                                 "seqStart": 1, "seqEnd": 1}]}})]
            }
            _ => answer(request),
        }
    });
    let hub = Hub::open_hosted(
        upstream,
        ServerInfo::default(),
        Host::default(),
        Kept::default(),
        Arc::clone(recall),
    )
    .await;
    hub.read_agents().await.expect("listed");
    (hub, requested)
}

#[tokio::test]
async fn a_hub_after_another_starts_from_its_repositories_and_headlines() {
    let recall = Arc::new(Recall::default());
    let (first, _) = hub_recalling(&recall, true).await;
    let read = tokio::time::timeout(HEARD, async {
        loop {
            {
                let inner = first.inner.lock().await;
                let row = inner.summary("a1").expect("a row");
                if row.uniji.headline.is_some() && branch_of(row).is_some() {
                    return row.uniji.headline.clone();
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the first hub read both");

    let (second, requested) = hub_recalling(&recall, false).await;

    let row = second
        .inner
        .lock()
        .await
        .summary("a1")
        .expect("a row")
        .clone();
    assert_eq!(row.uniji.headline, read);
    assert_eq!(branch_of(&row), Some("main".to_string()));
    assert!(!sent(&requested, "fetch_agent_timeline_request"));
}

#[tokio::test]
async fn opening_answers_before_any_checkout_is_read() {
    let opened = tokio::time::timeout(
        Duration::from_secs(1),
        hub_reading_checkouts_after(
            vec![paseo_agent("a1", "claude")],
            Some(Duration::from_secs(3600)),
        ),
    )
    .await;
    assert!(opened.is_ok());
}

#[tokio::test]
async fn opening_reads_each_live_directory_once_and_fills_its_rows() {
    let mut agents: Vec<Value> = (0..3)
        .map(|n| {
            let mut agent = paseo_agent(&format!("a{n}"), "claude");
            agent["cwd"] = json!(format!("/w/{}", n % 2));
            agent
        })
        .collect();
    let mut archived = paseo_agent("gone", "claude");
    archived["cwd"] = json!("/w/deleted-worktree");
    archived["archivedAt"] = json!("2026-10-11T12:00:00Z");
    agents.push(archived);
    let (hub, requested) = hub_reading_checkouts(agents).await;

    settled_checkout_reads(&requested, 2).await;

    assert_eq!(checkout_reads(&requested), 2);
    let inner = hub.inner.lock().await;
    for id in ["a0", "a1", "a2"] {
        assert_eq!(
            branch_of(inner.summary(id).expect("a row")),
            Some("main".to_string())
        );
    }
}

#[tokio::test]
async fn resuming_rereads_no_checkout_already_read() {
    let (hub, requested) = hub_reading_checkouts(vec![paseo_agent("a1", "claude")]).await;
    settled_checkout_reads(&requested, 1).await;

    resumed(&hub, "a1").await;

    assert_eq!(checkout_reads(&requested), 1);
}

#[tokio::test]
async fn an_update_reading_a_checkout_fills_every_row_on_its_cwd() {
    let (hub, requested) = hub_reading_checkouts(vec![
        paseo_agent("a1", "claude"),
        paseo_agent("a2", "claude"),
    ])
    .await;
    let pushes = pumped(&hub);

    let mut renamed = paseo_agent("a1", "claude");
    renamed["title"] = json!("renamed");
    pushes
        .send(json!({"type": "agent_update", "payload": {"kind": "upsert", "agent": renamed}}))
        .expect("pushed");
    while checkout_reads(&requested) == 0 {
        tokio::task::yield_now().await;
    }
    resumed(&hub, "a2").await;

    let inner = hub.inner.lock().await;
    assert_eq!(
        branch_of(inner.summary("a2").expect("a row")),
        Some("main".to_string())
    );
}

#[tokio::test]
async fn a_listing_says_whether_its_directory_is_in_a_repository() {
    assert_eq!(listed_is_git("/w/uniji", "/w/uniji/src").await, json!(true));
    assert_eq!(listed_is_git("/w/uniji", "/w/notes").await, json!(false));
}

#[tokio::test]
async fn a_checkout_read_as_outside_git_is_read_again_before_refusing() {
    let (hub, created) = hub_making_worktrees(true).await;
    let cwd = Host::local().default_cwd.expect("a working directory");
    hub.inner.lock().await.checkouts.insert(
        cwd.to_string_lossy().into_owned(),
        Some(CheckoutStatus {
            is_git: Some(false),
            ..CheckoutStatus::default()
        }),
    );

    hub.new_session(in_a_new_worktree())
        .await
        .expect("git init since the first reading");

    assert!(created.lock().expect("unpoisoned").is_some());
}

async fn previewed_commands(hub: &Hub) -> Value {
    let preview = hub
        .session_options(SessionOptionsRequest {
            cwd: Some(PathBuf::from("/tmp")),
            ..SessionOptionsRequest::default()
        })
        .await
        .expect("previewed");
    commands_in(&preview)
}

#[tokio::test]
async fn a_preview_lists_the_commands_a_session_of_the_provider_listed() {
    let listed = listing_compact();
    let (hub, _) = hub_listing(&listed).await;
    assert_eq!(previewed_commands(&hub).await, Value::Null);

    open(&hub).await;

    assert_eq!(previewed_commands(&hub).await[0]["name"], "compact");
}

fn asking(session_id: &str) -> SessionOptionsRequest {
    SessionOptionsRequest {
        session_id: Some(session_id.into()),
        ..SessionOptionsRequest::default()
    }
}

#[tokio::test]
async fn a_preview_naming_a_session_answers_its_current_set() {
    let listed = listing_compact();
    let (hub, _) = hub_listing(&listed).await;
    let opened = open(&hub).await;

    let current = hub
        .session_options(asking(&open_params().session_id))
        .await
        .expect("the session is known");

    assert_eq!(current["configOptions"], opened["configOptions"]);
    assert_eq!(commands_in(&current)[0]["name"], "compact");
    let unknown = hub
        .session_options(asking("no-such-session"))
        .await
        .expect_err("unknown");
    assert_eq!(unknown, RpcError::unknown_session("no-such-session"));
}

#[tokio::test]
async fn a_refused_listing_leaves_the_previews_commands() {
    let listed = listing_compact();
    let (hub, _) = hub_listing(&listed).await;
    open(&hub).await;
    *listed.lock().expect("unpoisoned") = json!({"commands": [], "error": "agent is not loaded"});

    open(&hub).await;

    assert_eq!(previewed_commands(&hub).await[0]["name"], "compact");
}

#[tokio::test]
async fn a_kept_translator_lists_the_commands_after_reopening() {
    let dir = tempfile::tempdir().expect("temp dir");
    let listed = listing_compact();
    {
        let (hub, _) = hub_listing_kept(
            &listed,
            paseo_agent("a1", "claude"),
            Kept::open(dir.path().to_path_buf()),
        )
        .await;
        open(&hub).await;
    }

    let (reopened, _) = hub_listing_kept(
        &listed,
        paseo_agent("a1", "claude"),
        Kept::open(dir.path().to_path_buf()),
    )
    .await;

    assert_eq!(previewed_commands(&reopened).await[0]["name"], "compact");
}

#[tokio::test]
async fn commands_paseo_refuses_to_list_are_none_and_the_call_still_succeeds() {
    let listed: Listed = Arc::new(std::sync::Mutex::new(
        json!({"commands": [compact()], "error": "agent is not loaded"}),
    ));
    let (hub, _) = hub_listing(&listed).await;

    let opened = open(&hub).await;

    assert_eq!(
        commands_in(&opened),
        Value::Null,
        "an empty list is left out"
    );
}

fn end_a_turn(pushes: &tokio::sync::mpsc::UnboundedSender<Value>, turn: &str) {
    let stream = |event: Value| {
        json!({"type": "agent_stream", "payload": {
            "agentId": "a1", "event": event, "timestamp": "2026-10-12T00:00:00Z",
        }})
    };
    pushes
        .send(stream(json!({"type": "timeline", "turnId": turn,
            "item": {"type": "user_message", "text": "go"}})))
        .expect("pump alive");
    pushes
        .send(stream(json!({"type": "turn_completed"})))
        .expect("pump alive");
}

/// The next `_sh.uniji/session/commands_changed` within `wait`, as its wire params.
async fn commands_changed(
    events: &mut broadcast::Receiver<Emitted>,
    wait: Duration,
) -> Option<Value> {
    let heard = async {
        loop {
            if let Ok((Event::SessionCommandsChanged(params), _)) = events.recv().await {
                return serde_json::to_value(params).expect("serialises");
            }
        }
    };
    tokio::time::timeout(wait, heard).await.ok()
}

pub(super) const HEARD: Duration = Duration::from_secs(2);
const SILENCE: Duration = Duration::from_millis(100);

async fn listed_times(requested: &std::sync::Mutex<Vec<String>>, lists: usize) {
    let counted = || times(requested, "list_commands_request");
    tokio::time::timeout(Duration::from_secs(2), async {
        while counted() < lists {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the commands were listed again");
}

#[tokio::test]
async fn a_turn_end_announces_commands_only_when_the_list_changed() {
    let listed = listing_compact();
    let (hub, requested) = hub_listing(&listed).await;
    let pushes = pumped(&hub);
    let mut events = hub.events.subscribe();
    open(&hub).await;
    drained(&mut events);

    end_a_turn(&pushes, "t1");
    listed_times(&requested, 2).await;
    assert_eq!(
        commands_changed(&mut events, SILENCE).await,
        None,
        "the same list is not news"
    );

    *listed.lock().expect("unpoisoned") = json!({"commands": [compact(),
        {"name": "review", "description": "Review", "argumentHint": ""}], "error": null});
    end_a_turn(&pushes, "t2");
    let changed = commands_changed(&mut events, HEARD)
        .await
        .expect("announced");
    assert_eq!(changed["sessionId"], "a1");
    assert_eq!(changed["availableCommands"][1]["name"], "review");

    end_a_turn(&pushes, "t3");
    listed_times(&requested, 4).await;
    assert_eq!(
        commands_changed(&mut events, SILENCE).await,
        None,
        "announced once"
    );
}

async fn transcript_replaced(
    events: &mut broadcast::Receiver<Emitted>,
    wait: Duration,
) -> Option<String> {
    let heard = async {
        loop {
            if let Ok((Event::TranscriptReplaced(params), _)) = events.recv().await {
                return params.session_id;
            }
        }
    };
    tokio::time::timeout(wait, heard).await.ok()
}

#[tokio::test]
async fn a_replaced_timeline_tells_clients_to_reread() {
    let (hub, _) = hub_with_agent("idle", json!([])).await;
    let pushes = pumped(&hub);
    let mut events = hub.events.subscribe();

    pushes
        .send(json!({"type": "agent.timeline.replacement",
            "payload": {"agentId": "a1", "epoch": "e2"}}))
        .expect("pump alive");

    assert_eq!(
        transcript_replaced(&mut events, HEARD).await.as_deref(),
        Some("a1")
    );
}

#[tokio::test]
async fn a_replacement_during_an_open_fetches_the_history_again() {
    let answer = paseo_idle(vec![paseo_agent("a1", "claude")]);
    let replaced = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fetched = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (now_replaced, now_fetched) = (Arc::clone(&replaced), Arc::clone(&fetched));
    let delayed = Some(("fetch_agent_timeline_request", Duration::from_millis(200)));
    let (upstream, _) = crate::upstream::fake_delaying(delayed, move |request| {
        if request["type"] == "fetch_agent_timeline_request" {
            now_fetched.store(true, Ordering::SeqCst);
            let text = if now_replaced.load(Ordering::SeqCst) {
                "after"
            } else {
                "before"
            };
            return vec![json!({"type": "fetch_agent_timeline_response", "payload": {
                "entries": [{"item": {"type": "user_message", "text": text, "messageId": "m1"},
                             "turnId": "t1", "timestamp": "2026-10-20T09:00:00Z",
                             "seqStart": 1, "seqEnd": 1}]}})];
        }
        answer(request)
    });
    let hub = started(upstream).await;
    let pushes = pumped(&hub);
    let opening = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { transcript(&hub).await }
    });
    tokio::time::timeout(HEARD, async {
        while !fetched.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the open fetched the history");

    replaced.store(true, Ordering::SeqCst);
    pushes
        .send(json!({"type": "agent.timeline.replacement",
            "payload": {"agentId": "a1", "epoch": "e2"}}))
        .expect("pump alive");

    let entries = opening.await.expect("joined");
    assert_eq!(user_texts(&entries), ["after"]);
}

/// Paseo's page of `epoch`: one user message per `(text, seq)`.
fn epoch_page(epoch: &str, rows: &[(&str, u64)]) -> Value {
    let entries: Vec<Value> = rows
        .iter()
        .map(|(text, seq)| {
            json!({"item": {"type": "user_message", "text": text, "messageId": text},
                   "turnId": format!("t{seq}"), "timestamp": "2026-10-23T16:06:00Z",
                   "seqStart": seq, "seqEnd": seq})
        })
        .collect();
    json!({"type": "fetch_agent_timeline_response", "payload": {
        "epoch": epoch, "entries": entries,
        "endCursor": {"epoch": epoch, "seq": rows.last().map_or(0, |row| row.1)}}})
}

fn epoch_row(epoch: &str, seq: u64, text: &str) -> Value {
    json!({"type": "agent_stream", "payload": {
        "agentId": "a1", "timestamp": "2026-10-23T16:06:22Z", "seq": seq, "epoch": epoch,
        "event": {"type": "timeline", "turnId": format!("t{seq}"), "item": {
            "type": "user_message", "text": text, "messageId": text,
        }},
    }})
}

pub(super) fn user_texts(entries: &[uniji_protocol::entry::TranscriptEntry]) -> Vec<String> {
    entries
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(message) => serde_json::to_value(&message.content)
                .ok()
                .and_then(|content| content[0]["text"].as_str().map(str::to_string)),
            _ => None,
        })
        .collect()
}

/// `a1`'s history is epoch `e1` up to seq 40 until `reloaded`, then epoch
/// `e2`, renumbered from 1, as Paseo serves an archived agent it resumed.
pub(super) async fn reloading_hub(
    delayed: Option<(&'static str, Duration)>,
) -> (
    Arc<Hub>,
    mpsc::UnboundedSender<Value>,
    Arc<std::sync::atomic::AtomicBool>,
    Arc<AtomicU64>,
) {
    let answer = paseo_idle(vec![paseo_agent("a1", "claude")]);
    let reloaded = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fetches = Arc::new(AtomicU64::new(0));
    let (now_reloaded, counter) = (Arc::clone(&reloaded), Arc::clone(&fetches));
    let (upstream, _) = crate::upstream::fake_delaying(delayed, move |request| {
        if request["type"] == "fetch_agent_timeline_request" {
            counter.fetch_add(1, Ordering::SeqCst);
            return vec![if now_reloaded.load(Ordering::SeqCst) {
                epoch_page("e2", &[("before", 27), ("after", 28)])
            } else {
                epoch_page("e1", &[("before", 40)])
            }];
        }
        answer(request)
    });
    let hub = started(upstream).await;
    let pushes = pumped(&hub);
    (hub, pushes, reloaded, fetches)
}

#[tokio::test]
async fn a_row_from_a_new_epoch_drops_the_fold_and_tells_clients_to_reread() {
    let (hub, pushes, reloaded, _) = reloading_hub(None).await;
    assert_eq!(user_texts(&transcript(&hub).await), ["before"]);
    let mut events = hub.events.subscribe();

    reloaded.store(true, Ordering::SeqCst);
    pushes
        .send(epoch_row("e2", 28, "after"))
        .expect("pump alive");

    assert_eq!(
        transcript_replaced(&mut events, HEARD).await.as_deref(),
        Some("a1")
    );
    assert_eq!(user_texts(&transcript(&hub).await), ["before", "after"]);
}

#[tokio::test]
async fn a_row_from_the_held_epoch_folds_live() {
    let (hub, pushes, _, _) = reloading_hub(None).await;
    assert_eq!(user_texts(&transcript(&hub).await), ["before"]);
    let mut events = hub.events.subscribe();

    pushes
        .send(epoch_row("e1", 41, "next"))
        .expect("pump alive");

    assert_eq!(transcript_replaced(&mut events, SILENCE).await, None);
    assert_eq!(user_texts(&transcript(&hub).await), ["before", "next"]);
}

#[tokio::test]
async fn a_row_from_a_new_epoch_during_an_open_fetches_the_history_again() {
    let delayed = Some(("fetch_agent_timeline_request", Duration::from_millis(200)));
    let (hub, pushes, reloaded, fetches) = reloading_hub(delayed).await;
    let opening = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { transcript(&hub).await }
    });
    tokio::time::timeout(HEARD, async {
        while fetches.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the open fetched the history");

    pushes
        .send(epoch_row("e2", 28, "after"))
        .expect("pump alive");
    reloaded.store(true, Ordering::SeqCst);

    let entries = opening.await.expect("joined");
    assert_eq!(user_texts(&entries), ["before", "after"]);
}

#[tokio::test]
async fn an_open_that_changes_the_list_tells_the_clients_already_holding_the_session() {
    let listed = listing_compact();
    let (hub, _) = hub_listing(&listed).await;
    let mut events = hub.events.subscribe();
    open(&hub).await;
    drained(&mut events);

    *listed.lock().expect("unpoisoned") = json!({"commands": [
        {"name": "review", "description": "Review", "argumentHint": ""}], "error": null});
    let reopened = open(&hub).await;

    assert_eq!(commands_in(&reopened)[0]["name"], "review");
    let changed = commands_changed(&mut events, HEARD)
        .await
        .expect("announced");
    assert_eq!(changed["availableCommands"][0]["name"], "review");
}

#[tokio::test]
async fn a_listing_older_than_the_one_kept_is_dropped() {
    let listed = listing_compact();
    let (hub, _) = hub_listing(&listed).await;
    let mut events = hub.events.subscribe();
    open(&hub).await;
    drained(&mut events);
    let newer = vec![v2::AvailableCommand::Command(v2::Command::new(
        "review", "Review",
    ))];
    session_of(&mut *hub.inner.lock().await, "a1").commands = (u64::MAX, newer.clone());

    let stale = hub.listed_commands("a1").await;

    assert_eq!(stale, newer, "the newer list stands");
    assert_eq!(commands_changed(&mut events, SILENCE).await, None);
    assert_eq!(hub.inner.lock().await.sessions["a1"].commands.1, newer);
}

#[tokio::test]
async fn a_steer_with_no_turn_running_is_a_prompt() {
    let behaviors = Arc::new(std::sync::Mutex::new(Vec::new()));
    let answer = paseo_idle(vec![paseo_agent("a1", "claude")]);
    let (upstream, _) = crate::upstream::fake({
        let behaviors = Arc::clone(&behaviors);
        move |request| {
            if request["type"] == "send_agent_message_request" {
                let behavior = request.get("activeTurnBehavior").cloned();
                behaviors.lock().expect("unpoisoned").push(behavior);
            }
            answer(request)
        }
    });
    let hub = started(upstream).await;

    assert_ne!(message_id_of(hub.steer(steer_params()).await), "");

    assert_eq!(*behaviors.lock().expect("unpoisoned"), [None]);
}

#[tokio::test]
async fn a_reread_drops_an_agent_paseo_stopped_listing_without_a_push() {
    let agents = Arc::new(std::sync::Mutex::new(vec![
        paseo_agent("a1", "claude"),
        paseo_agent("a2", "claude"),
    ]));
    let fetches = Arc::new(std::sync::Mutex::new(Vec::new()));
    let answer = paseo_idle(Vec::new());
    let (listing, fetching) = (Arc::clone(&agents), Arc::clone(&fetches));
    let (upstream, _) = crate::upstream::fake(move |request| {
        if request["type"] != "fetch_agents_request" {
            return answer(request);
        }
        fetching
            .lock()
            .expect("unpoisoned")
            .push((request.get("subscribe").is_some(), request["sort"].clone()));
        let listed = listing.lock().expect("unpoisoned");
        vec![json!({"type": "fetch_agents_response", "payload": {
            "entries": listed.iter().map(|agent| json!({"agent": agent})).collect::<Vec<_>>(),
            "pageInfo": {"hasMore": false},
        }})]
    });
    let hub = started(upstream).await;
    let mut events = hub.events.subscribe();
    agents
        .lock()
        .expect("unpoisoned")
        .retain(|agent| agent["id"] != "a2");
    let listed = |reread| {
        let hub = Arc::clone(&hub);
        async move {
            let reply = hub
                .list_sessions(ListSessionsRequest::default().with_reread(reread))
                .await
                .expect("listed");
            let mut ids: Vec<String> = serde_json::from_value::<ListSessionsResponse>(reply)
                .expect("sessions")
                .sessions
                .into_iter()
                .map(|session| session.id)
                .collect();
            ids.sort();
            ids
        }
    };

    assert_eq!(listed(false).await, ["a1", "a2"], "answered from the copy");
    assert_eq!(listed(true).await, ["a1"]);
    let deleted: Vec<String> = drained(&mut events)
        .into_iter()
        .filter_map(|event| match event {
            Event::SessionDeleted(deleted) => Some(deleted.session_id),
            _ => None,
        })
        .collect();
    assert_eq!(deleted, ["a2"]);
    let by_creation = json!([{"key": "created_at", "direction": "desc"}]);
    assert_eq!(
        *fetches.lock().expect("unpoisoned"),
        [(true, by_creation.clone()), (false, by_creation)],
        "a re-read opens no second agent_update subscription, and pages on a key no update moves"
    );
}

/// Lists `a1`, and once `grown` `a2` on a page before it, then refuses `a1`'s when `failing`.
async fn hub_growing(
    grown: &Arc<std::sync::atomic::AtomicBool>,
    failing: bool,
    page_delay: Duration,
) -> Arc<Hub> {
    let reports: Reports = Arc::new(std::sync::Mutex::new(vec![usage_report("claude:a", 31.0)]));
    let answer = paseo(Vec::new(), &reports);
    let grown = Arc::clone(grown);
    let (upstream, _) = crate::upstream::fake_delaying(
        Some(("fetch_agents_request", page_delay)),
        move |request| {
            let grown = grown.load(std::sync::atomic::Ordering::SeqCst);
            let page = |id: &str, next: Option<&str>| {
                vec![json!({"type": "fetch_agents_response", "payload": {
                    "entries": [{"agent": paseo_agent(id, "claude")}],
                    "pageInfo": {"hasMore": next.is_some(), "nextCursor": next},
                }})]
            };
            match request["type"].as_str().unwrap_or_default() {
                "fetch_agents_request" => match request["page"]["cursor"].as_str() {
                    None if grown => page("a2", Some("c1")),
                    Some(_) if failing => {
                        vec![json!({"type": "rpc_error", "payload": {"error": "busy"}})]
                    }
                    _ => page("a1", None),
                },
                "fetch_agent_timeline_request" => {
                    vec![json!({"type": "fetch_agent_timeline_response", "payload": {
                    "entries": [{"item": {"type": "assistant_message", "text": "done"},
                                 "turnId": "t1", "timestamp": "2026-10-07T08:00:00Z",
                                 "seqStart": 1, "seqEnd": 1}]}})]
                }
                _ => answer(request),
            }
        },
    );
    Hub::start(upstream, USAGE).await.expect("started")
}

async fn headline_and_account(hub: &Hub, id: &str) -> (String, String) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(row) = hub.inner.lock().await.summary(id)
                && let Some(headline) = row.uniji.headline.clone()
                && let Some(account) = row.uniji.account.clone()
            {
                return (headline, account);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a headline and an account")
}

#[tokio::test]
async fn a_reread_reads_the_headline_and_account_of_an_agent_it_first_meets() {
    let grown = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hub = hub_growing(&grown, false, Duration::ZERO).await;
    assert!(hub.inner.lock().await.summary("a2").is_none());

    grown.store(true, std::sync::atomic::Ordering::SeqCst);
    hub.reread_agents().await.expect("re-read");

    assert_eq!(
        headline_and_account(&hub, "a2").await,
        ("done".to_owned(), "claude:a".to_owned())
    );
}

#[tokio::test]
async fn a_reread_failing_part_way_drops_no_agent_and_follows_the_page_it_read() {
    let grown = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hub = hub_growing(&grown, true, Duration::ZERO).await;

    grown.store(true, std::sync::atomic::Ordering::SeqCst);
    hub.reread_agents().await.expect_err("page two is refused");

    assert!(hub.inner.lock().await.summary("a1").is_some());
    assert_eq!(
        headline_and_account(&hub, "a2").await,
        ("done".to_owned(), "claude:a".to_owned())
    );
}

#[tokio::test]
async fn a_reread_its_client_abandons_still_reads_headlines() {
    let grown = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hub = hub_growing(&grown, false, Duration::from_millis(200)).await;
    grown.store(true, std::sync::atomic::Ordering::SeqCst);
    let asking = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.list_sessions(ListSessionsRequest::default().with_reread(true))
                .await
        }
    });
    tokio::time::timeout(HEARD, async {
        while hub.inner.lock().await.summary("a2").is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the first page landed");

    asking.abort();

    assert_eq!(
        headline_and_account(&hub, "a2").await,
        ("done".to_owned(), "claude:a".to_owned())
    );
}

#[tokio::test]
async fn listing_by_cwd_returns_only_the_sessions_working_there() {
    let mut elsewhere = paseo_agent("a2", "claude");
    elsewhere["cwd"] = json!("/work/other");
    let (upstream, _) =
        crate::upstream::fake(paseo_idle(vec![paseo_agent("a1", "claude"), elsewhere]));
    let hub = started(upstream).await;

    let listed = hub
        .list_sessions(ListSessionsRequest::new().cwd(PathBuf::from("/tmp")))
        .await
        .expect("listed");
    let ids: Vec<String> = serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("sessions")
        .sessions
        .into_iter()
        .map(|session| session.id)
        .collect();
    assert_eq!(ids, ["a1"]);

    let refused = hub
        .list_sessions(ListSessionsRequest::new().cwd(PathBuf::from("tmp")))
        .await
        .expect_err("a relative cwd is refused");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
}

async fn hub_whose_upstream_fails(kind: &'static str) -> Arc<Hub> {
    let mut agent = paseo_agent("a1", "claude");
    agent["status"] = json!("running");
    let answer = paseo_idle(vec![agent]);
    let (upstream, _) = crate::upstream::fake(move |request| {
        if request["type"] == kind {
            return vec![json!({"type": "rpc_error", "payload": {"error": "agent gone"}})];
        }
        answer(request)
    });
    started(upstream).await
}

#[tokio::test]
async fn a_steer_the_backend_fails_is_agent_unavailable() {
    let hub = hub_whose_upstream_fails("send_agent_message_request").await;
    let refused = hub.steer(steer_params()).await.expect_err("refused");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
    );
}

#[tokio::test]
async fn a_cancel_the_backend_fails_is_agent_unavailable() {
    let hub = hub_whose_upstream_fails("cancel_agent_request").await;
    let refused = hub
        .cancel(CancelSessionNotification::new("a1".to_string()))
        .await
        .expect_err("refused");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
    );
}

async fn row_after_seed(subagents_reply: Value, agents: Vec<Value>) -> Vec<SessionInfo> {
    let answer = paseo_idle(agents);
    let (upstream, _) = crate::upstream::fake(move |request| {
        if request["type"] == "agent.provider_subagents.list.request" {
            let mut reply = subagents_reply.clone();
            reply["payload"]["parentAgentId"] = request["parentAgentId"].clone();
            return vec![reply];
        }
        answer(request)
    });
    let hub = Hub::start(upstream, ServerInfo::default())
        .await
        .expect("a refused seed is not fatal");
    let listed = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("listed");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("sessions")
        .sessions
}

/// Paseo loads the parent to answer, so asking for a closed agent would resume it.
#[tokio::test]
async fn a_closed_or_errored_agent_is_not_seeded() {
    let mut closed = paseo_agent("c1", "claude");
    closed["status"] = json!("closed");
    let mut errored = paseo_agent("e1", "claude");
    errored["status"] = json!("error");
    let answer = paseo_idle(vec![closed, errored, paseo_agent("a1", "claude")]);
    let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = Arc::clone(&asked);
    let (upstream, _) = crate::upstream::fake(move |request| {
        if request["type"] == "agent.provider_subagents.list.request" {
            seen.lock()
                .expect("unpoisoned")
                .push(request["parentAgentId"].clone());
        }
        answer(request)
    });
    started(upstream).await;

    assert_eq!(*asked.lock().expect("unpoisoned"), [json!("a1")]);
}

#[tokio::test]
async fn every_active_agent_is_seeded_with_its_subagents() {
    let running = json!({
        "id": "s1", "parentAgentId": "a1", "provider": "claude", "title": null,
        "description": null, "status": "running", "createdAt": "2026-10-11T12:00:00Z",
        "updatedAt": "2026-10-11T12:00:00Z", "toolCallId": null,
    });
    let mut busy = paseo_agent("a1", "claude");
    busy["status"] = json!("running");
    let reply = json!({"type": "agent.provider_subagents.list.response",
                       "payload": {"subagents": [running], "error": null}});

    let rows = row_after_seed(reply, vec![busy]).await;

    assert_eq!(rows[0].uniji.background, Some(1));
}

#[tokio::test]
async fn a_refused_subagent_seed_leaves_the_row_without_background() {
    let reply = json!({"type": "agent.provider_subagents.list.response",
                       "payload": {"subagents": [], "error": "no such agent"}});

    let rows = row_after_seed(reply, vec![paseo_agent("a1", "claude")]).await;

    assert_eq!(rows[0].uniji.background, None);
}

#[tokio::test]
async fn the_seed_keeps_only_subagents_of_listed_agents() {
    let running = |parent: &str| {
        json!({
            "id": format!("{parent}-s"), "parentAgentId": parent, "provider": "claude",
            "title": null, "description": null, "status": "running",
            "createdAt": "2026-10-11T12:00:00Z", "updatedAt": "2026-10-11T12:00:00Z",
            "toolCallId": null,
        })
    };
    let mut busy = paseo_agent("a1", "claude");
    busy["status"] = json!("running");
    let answer = paseo_idle(vec![busy]);
    let subagents = json!([running("a1"), running("ghost")]);
    let (upstream, _) = crate::upstream::fake(move |request| {
        if request["type"] == "agent.provider_subagents.list.request" {
            return vec![json!({"type": "agent.provider_subagents.list.response",
                               "payload": {"parentAgentId": request["parentAgentId"],
                                           "subagents": subagents, "error": null}})];
        }
        answer(request)
    });

    let hub = started(upstream).await;

    let inner = hub.inner.lock().await;
    assert!(!inner.sessions["a1"].subagents.is_empty());
    assert!(
        inner
            .sessions
            .get("ghost")
            .is_none_or(|session| session.subagents.is_empty())
    );
}

#[tokio::test]
async fn marking_read_clears_paseo_attention() {
    let cleared = Arc::new(std::sync::Mutex::new(Vec::new()));
    let answer = paseo_idle(vec![paseo_agent("a1", "claude")]);
    let seen = Arc::clone(&cleared);
    let (upstream, _) = crate::upstream::fake(move |request| {
        if request["type"] == "clear_agent_attention" {
            seen.lock().expect("unpoisoned").push(request.clone());
        }
        answer(request)
    });
    let hub = started(upstream).await;

    let answered = hub
        .mark_read(MarkReadRequest {
            session_id: "a1".to_string(),
        })
        .await
        .expect("answered");

    assert_eq!(answered, json!({}));
    let cleared = cleared.lock().expect("unpoisoned");
    assert_eq!(cleared.len(), 1);
    assert_eq!(cleared[0]["agentId"], "a1");
    assert!(
        cleared[0]["requestId"].is_string(),
        "or Paseo never replies"
    );
}

#[tokio::test]
async fn a_cancel_or_options_naming_an_unlisted_session_is_unknown_session() {
    let (hub, _) = hub_with_agent("idle", json!([])).await;
    for (verb, mut params) in [
        (
            uniji_protocol::method::TOOL_CALL_CANCEL,
            json!({"toolCallId": "call"}),
        ),
        (
            uniji_protocol::method::TERMINAL_CANCEL,
            json!({"terminalId": "term"}),
        ),
        (uniji_protocol::method::SESSION_OPTIONS, json!({})),
    ] {
        params["sessionId"] = json!("nope");
        let refused = uniji_server::serve::dispatch(&*hub, &hub.connected(), verb, params)
            .await
            .expect_err(verb);
        assert_eq!(refused, RpcError::unknown_session("nope"), "{verb}");
    }
}

#[tokio::test]
async fn a_cancel_naming_a_listed_session_is_invalid_params() {
    let (hub, _) = hub_with_agent("idle", json!([])).await;
    for (verb, mut params) in [
        (
            uniji_protocol::method::TOOL_CALL_CANCEL,
            json!({"toolCallId": "call"}),
        ),
        (
            uniji_protocol::method::TERMINAL_CANCEL,
            json!({"terminalId": "term"}),
        ),
    ] {
        params["sessionId"] = json!("a1");
        let refused = uniji_server::serve::dispatch(&*hub, &hub.connected(), verb, params)
            .await
            .expect_err(verb);
        assert_eq!(refused.code, error_code::INVALID_PARAMS, "{verb}");
    }
}

#[tokio::test]
async fn marking_read_an_unknown_session_is_refused() {
    let (hub, requested) = hub_with_agent("idle", json!([])).await;
    let refused = hub
        .mark_read(MarkReadRequest {
            session_id: "nope".to_string(),
        })
        .await
        .expect_err("refused");
    assert_eq!(refused, RpcError::unknown_session("nope"));
    assert!(!sent(&requested, "clear_agent_attention"));
}

#[tokio::test]
async fn a_cancel_right_after_a_prompt_reaches_paseo() {
    let (hub, requested) = hub_with_agent("idle", json!([])).await;
    hub.prompt(PromptRequest::text("a1", "go"))
        .await
        .expect("prompted");
    hub.cancel(CancelSessionNotification::new("a1".to_string()))
        .await
        .expect("forwarded");
    assert!(sent(&requested, "cancel_agent_request"));
}

#[tokio::test]
async fn an_idle_update_newer_than_the_send_ends_the_turn_in_flight() {
    let (hub, _) = hub_with_agent("idle", json!([])).await;
    hub.prompt(PromptRequest::text("a1", "go"))
        .await
        .expect("prompted");
    let mut idle = agent("a1", "2099-01-01T00:00:00Z");
    idle.status = "idle".to_string();
    Hub::upsert(&mut *hub.inner.lock().await, idle, &mut Vec::new());
    let refused = hub
        .cancel(CancelSessionNotification::new("a1".to_string()))
        .await
        .expect_err("refused");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::NO_TURN_RUNNING
    );
}

#[tokio::test]
async fn a_turns_start_keeps_the_last_error_and_its_end_clears_it() {
    let (hub, _) = hub_with_agent("idle", json!([])).await;
    let mut heard = Vec::new();
    for (at, status, error) in [
        ("2099-01-01T00:00:00Z", "idle", Some("out of quota")),
        ("2099-01-01T00:00:01Z", "running", None),
        ("2099-01-01T00:00:02Z", "idle", None),
    ] {
        let mut agent = agent("a1", at);
        agent.status = status.to_string();
        agent.last_error = error.map(str::to_string);
        let mut inner = hub.inner.lock().await;
        Hub::upsert(&mut inner, agent, &mut Vec::new());
        heard.push(inner.summary("a1").expect("a row").uniji.last_error.clone());
    }
    let quota = Some("out of quota".to_string());
    assert_eq!(heard, [quota.clone(), quota, None]);
}

/// `a1` open, so a fold exists; with `echo`, Paseo pushes the user entry
/// for each message it is sent, before answering the send.
async fn opened_hub(echo: bool) -> Arc<Hub> {
    opened_hub_among(vec![paseo_agent("a1", "claude")], echo).await
}

async fn opened_hub_among(agents: Vec<Value>, echo: bool) -> Arc<Hub> {
    let answer = paseo_idle(agents);
    let (push, pushes) = tokio::sync::mpsc::unbounded_channel();
    let (upstream, _) = crate::upstream::fake(move |request| {
        if echo && request["type"] == "send_agent_message_request" {
            let _ = push.send(json!({"type": "agent_stream", "payload": {
                "agentId": "a1", "timestamp": "2026-10-12T08:00:00Z",
                "event": {"type": "timeline", "turnId": "t1", "item": {
                    "type": "user_message", "text": request["text"],
                    "clientMessageId": request["messageId"],
                }},
            }}));
        }
        answer(request)
    });
    let hub = started(upstream).await;
    tokio::spawn(Arc::clone(&hub).pump(pushes));
    open(&hub).await;
    hub
}

fn user_message(turn_id: &str, text: &str, client_message_id: &Value) -> Value {
    json!({"type": "agent_stream", "payload": {
        "agentId": "a1", "timestamp": "2026-10-18T09:44:00Z",
        "event": {"type": "timeline", "turnId": turn_id, "item": {
            "type": "user_message", "text": text, "clientMessageId": client_message_id,
        }},
    }})
}

fn turn_event(kind: &str, turn_id: &str) -> Value {
    json!({"type": "agent_stream", "payload": {
        "agentId": "a1", "timestamp": "2026-10-18T09:44:00Z",
        "event": {"type": kind, "turnId": turn_id},
    }})
}

/// `a1` open and running turn `t1`; `on_steer` is what Paseo pushes for
/// a steer's message id before answering it.
async fn steering_hub(on_steer: fn(&Value) -> Vec<Value>) -> Arc<Hub> {
    steering_hub_beside(Vec::new(), on_steer).await
}

async fn steering_hub_beside(others: Vec<Value>, on_steer: fn(&Value) -> Vec<Value>) -> Arc<Hub> {
    let mut agent = paseo_agent("a1", "claude");
    agent["status"] = json!("running");
    let answer = paseo_idle([vec![agent], others].concat());
    let (push, pushes) = tokio::sync::mpsc::unbounded_channel();
    let first = push.clone();
    let (upstream, _) = crate::upstream::fake(move |request| {
        if request["activeTurnBehavior"] == "steer" {
            for frame in on_steer(&request["messageId"]) {
                let _ = push.send(frame);
            }
        }
        answer(request)
    });
    let hub = started(upstream).await;
    tokio::spawn(Arc::clone(&hub).pump(pushes));
    open(&hub).await;
    let _ = first.send(user_message("t1", "go", &json!("theirs")));
    hub
}

#[tokio::test]
async fn an_open_answers_the_rows_status() {
    for (of_paseo, status) in [
        ("running", "running"),
        ("idle", "idle"),
        ("closed", "_sh.uniji/asleep"),
        ("error", "_sh.uniji/lost"),
    ] {
        let mut agent = paseo_agent("a1", "claude");
        agent["status"] = json!(of_paseo);
        let (upstream, _) = crate::upstream::fake(paseo_idle(vec![agent]));
        let hub = started(upstream).await;
        let opened = open(&hub).await;
        assert_eq!(opened["state"], status);
    }
}

fn turn_ends(entries: &[uniji_protocol::entry::TranscriptEntry]) -> usize {
    entries
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
        .count()
}

pub(super) async fn transcript(hub: &Hub) -> Vec<uniji_protocol::entry::TranscriptEntry> {
    let opened = open(hub).await;
    serde_json::from_value::<OpenSessionResponse>(opened)
        .expect("an opened session")
        .transcript
}

#[tokio::test]
async fn a_steer_paseo_records_in_the_running_turn_joins_it() {
    let hub = steering_hub(|id| vec![user_message("t1", "and the tests", id)]).await;
    let answered = message_id_of(hub.steer(steer_params()).await);
    let entries = transcript(&hub).await;
    assert_eq!(turn_ends(&entries), 0);
    assert_eq!(user_message_ids(&hub).await.last(), Some(&answered));
}

#[tokio::test]
async fn a_steer_naming_a_sender_folds_as_its_session_message() {
    let mut parent = paseo_agent("b1", "claude");
    parent["title"] = json!("Fix login");
    let hub = steering_hub_beside(vec![parent], |id| {
        vec![user_message("t1", "and the tests", id)]
    })
    .await;
    let mut steer = steer_params();
    uniji_protocol::prompt::name_sender(&mut steer.meta, "b1".into());
    hub.steer(steer).await.expect("steered");
    assert_eq!(prompt_senders(&hub).await, [None, Some("b1".to_string())]);
}

#[tokio::test]
async fn events_lost_to_lag_do_not_hide_a_recorded_message() {
    let timeline = |value: Value| -> crate::wire::TimelineItem {
        serde_json::from_value(value).expect("an item")
    };
    let mut transcript = Transcript::new("a1".into(), None);
    transcript.apply(
        &timeline(json!({"type": "assistant_message", "text": "a"})),
        Some("t1"),
        1,
    );
    let (events, mut receiver) = broadcast::channel(1);
    let mut emitted = transcript.close_open_turn(END_TURN, 2);
    emitted.extend(transcript.apply(
        &timeline(json!({"type": "user_message", "text": "go", "clientMessageId": "m1"})),
        Some("t2"),
        3,
    ));
    for event in emitted {
        let _ = events.send(event);
    }
    tokio::time::timeout(Duration::from_secs(1), recorded(&mut receiver, "a1", "m1"))
        .await
        .expect("the entry was read");
}

#[tokio::test]
async fn a_steer_paseo_replaces_the_turn_with_opens_the_next() {
    let hub = steering_hub(|id| {
        vec![
            turn_event("turn_canceled", "t1"),
            turn_event("turn_started", "t2"),
            user_message("t2", "and the tests", id),
        ]
    })
    .await;
    let answered = message_id_of(hub.steer(steer_params()).await);
    assert_eq!(turn_ends(&transcript(&hub).await), 1);
    assert_eq!(user_message_ids(&hub).await.last(), Some(&answered));
}

async fn user_message_ids(hub: &Hub) -> Vec<String> {
    let opened = open(hub).await;
    serde_json::from_value::<OpenSessionResponse>(opened)
        .expect("an opened session")
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
            _ => None,
        })
        .collect()
}

fn accepted(reply: Reply) -> String {
    serde_json::from_value::<uniji_protocol::prompt::PromptResponse>(reply.expect("prompted"))
        .expect("a prompt-accepted result")
        .message_id
        .to_string()
}

#[tokio::test]
async fn a_prompt_is_answered_with_the_id_of_the_user_message_it_records() {
    let hub = opened_hub(true).await;
    let sent = accepted(hub.prompt(PromptRequest::text("a1", "go")).await);
    assert_eq!(user_message_ids(&hub).await, [sent]);
}

/// Each prompt's sending session, `None` for a person's.
async fn prompt_senders(hub: &Hub) -> Vec<Option<String>> {
    let opened = open(hub).await;
    serde_json::from_value::<OpenSessionResponse>(opened)
        .expect("an opened session")
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(_) => Some(None),
            EntryBody::SessionMessage(message) => {
                Some(message.sender_session_id.value().map(ToString::to_string))
            }
            _ => None,
        })
        .collect()
}

async fn hub_beside_a_titled_sender() -> Arc<Hub> {
    let mut parent = paseo_agent("b1", "claude");
    parent["title"] = json!("Fix login");
    opened_hub_among(vec![paseo_agent("a1", "claude"), parent], true).await
}

#[tokio::test]
async fn a_prompt_naming_a_sender_folds_as_its_session_message() {
    let hub = hub_beside_a_titled_sender().await;
    let mut prompt = PromptRequest::text("a1", "go");
    uniji_protocol::prompt::name_sender(&mut prompt.meta, "b1".into());
    accepted(hub.prompt(prompt).await);
    assert_eq!(prompt_senders(&hub).await, [Some("b1".to_string())]);
}

#[tokio::test]
async fn a_prompt_naming_no_sender_records_none() {
    let hub = hub_beside_a_titled_sender().await;
    accepted(hub.prompt(PromptRequest::text("a1", "go")).await);
    assert_eq!(prompt_senders(&hub).await, [None]);
}

#[tokio::test]
async fn a_prompt_naming_an_unlisted_sender_is_refused() {
    let hub = hub_beside_a_titled_sender().await;
    let mut prompt = PromptRequest::text("a1", "go");
    uniji_protocol::prompt::name_sender(&mut prompt.meta, "gone".into());
    let refused = hub.prompt(prompt).await.expect_err("refused");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
    assert_eq!(prompt_senders(&hub).await, Vec::<Option<_>>::new());
}

#[tokio::test(start_paused = true)]
async fn a_prompt_paseo_never_echoes_is_answered_after_the_wait() {
    let hub = opened_hub(false).await;
    let started = Instant::now();
    let sent = accepted(hub.prompt(PromptRequest::text("a1", "go")).await);
    assert!(sent.starts_with("uniji-"), "{sent}");
    assert!(started.elapsed() >= RECORD_WAIT);
    assert_eq!(user_message_ids(&hub).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_cancel_on_an_idle_session_is_refused_and_never_sent() {
    let (hub, requested) = hub_with_agent("idle", json!([])).await;
    let refused = hub
        .cancel(CancelSessionNotification::new("a1".to_string()))
        .await
        .expect_err("refused");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::NO_TURN_RUNNING
    );
    assert!(!sent(&requested, "cancel_agent_request"));
}

/// A translator keeping under `dir`, whose Paseo's timeline for `a1` is `history`.
pub(super) async fn kept_hub(
    dir: &Path,
    history: Vec<Value>,
    failing: Option<&'static str>,
) -> Arc<Hub> {
    let answer = paseo_idle(vec![paseo_agent("a1", "claude")]);
    let (upstream, _) = crate::upstream::fake(move |request| {
        if failing.is_some_and(|kind| request["type"] == kind) {
            return vec![json!({"type": "rpc_error", "payload": {"error": "agent gone"}})];
        }
        if request["type"] == "fetch_agent_timeline_request" {
            return vec![json!({"type": "fetch_agent_timeline_response",
                               "payload": {"entries": history}})];
        }
        answer(request)
    });
    Hub::start_hosted(
        upstream,
        ServerInfo::default(),
        Host::local(),
        Kept::open(dir.to_path_buf()),
    )
    .await
    .expect("started")
}

fn attaching(upload: &str) -> PromptRequest {
    PromptRequest::new(
        "a1",
        vec![
            uniji_protocol::prompt::ContentBlock::from("look"),
            uniji_protocol::prompt::ContentBlock::Image(uniji_protocol::prompt::ImageContent::new(
                data_encoding::BASE64.encode(&png(3, 2)),
                "image/png",
            )),
            uniji_protocol::prompt::ContentBlock::ResourceLink(
                uniji_protocol::prompt::ResourceLink::new(
                    "a.txt",
                    uniji_protocol::prompt::upload_uri(upload),
                ),
            ),
        ],
    )
}

fn links_of(entries: &[uniji_protocol::entry::TranscriptEntry]) -> (Vec<String>, Vec<String>) {
    let body = entries
        .iter()
        .find(|entry| matches!(entry.body, EntryBody::UserMessage(_)))
        .map(|entry| serde_json::to_value(&entry.body).expect("serialises"))
        .expect("a user message");
    let blocks = body["content"].as_array().cloned().unwrap_or_default();
    let field = |name: &str| {
        blocks
            .iter()
            .filter_map(|block| block[name].as_str().map(str::to_string))
            .collect()
    };
    (field("text"), field("uri"))
}

#[tokio::test]
async fn a_restarted_translator_folds_a_prompt_back_into_its_attachments() {
    let state = tempfile::tempdir().expect("a temp dir");
    let host = tempfile::tempdir().expect("a temp dir");
    let file = host.path().join("a.txt");
    std::fs::write(&file, "hi").expect("writes");
    let before = kept_hub(state.path(), Vec::new(), None).await;
    before.inner.lock().await.kept.keep_upload(
        "a1",
        "u1".into(),
        json!({"type": "uploaded_file", "id": "u1", "mimeType": "text/plain",
            "path": file.display().to_string()}),
    );
    let sent = accepted(before.prompt(attaching("u1")).await);
    drop(before);

    let paseo_text = format!("look\n\n{}", file.display());
    let after = kept_hub(
        state.path(),
        vec![json!({"item": {"type": "user_message", "text": paseo_text,
                             "clientMessageId": sent},
                    "turnId": "t1", "timestamp": "2026-10-20T09:00:00Z",
                    "seqStart": 1, "seqEnd": 1})],
        None,
    )
    .await;

    let (texts, uris) = links_of(&transcript(&after).await);
    assert_eq!(texts, ["look"]);
    assert_eq!(uris.len(), 2, "{uris:?}");
    assert_eq!(uris[1], uniji_protocol::prompt::upload_uri("u1"));
    let (image, mime) = blob_of(embedded_fetch(&after, &uris[0], None).await);
    assert_eq!(
        (media::dimensions(&image), mime.as_str()),
        (Some((3, 2)), "image/png")
    );
    let (upload, _) = blob_of(embedded_fetch(&after, &uris[1], None).await);
    assert_eq!(upload, b"hi");
}

#[tokio::test]
async fn another_sessions_upload_is_refused_in_a_prompt() {
    let state = tempfile::tempdir().expect("a temp dir");
    let hub = kept_hub(state.path(), Vec::new(), None).await;
    let file = json!({"type": "uploaded_file", "id": "u1"});
    hub.inner
        .lock()
        .await
        .kept
        .keep_upload("a2", "u1".into(), file.clone());

    let refused = hub.prompt(attaching("u1")).await.expect_err("a2's");
    assert_eq!(refused.reason(), Some("uploadGone"));

    hub.inner
        .lock()
        .await
        .kept
        .keep_upload("a1", "u1".into(), file);
    accepted(hub.prompt(attaching("u1")).await);
}

#[tokio::test]
async fn a_prompt_paseo_refuses_keeps_nothing() {
    let state = tempfile::tempdir().expect("a temp dir");
    let hub = kept_hub(state.path(), Vec::new(), Some("send_agent_message_request")).await;
    hub.inner.lock().await.kept.keep_upload(
        "a1",
        "u1".into(),
        json!({"type": "uploaded_file", "id": "u1"}),
    );

    let refused = hub.prompt(attaching("u1")).await.expect_err("refused");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
    );
    assert!(
        hub.inner
            .lock()
            .await
            .kept
            .echoes()
            .lock()
            .expect("unpoisoned")
            .is_empty()
    );
    for kept in ["prompts", "images"] {
        let left = std::fs::read_dir(state.path().join(kept))
            .expect("a directory")
            .count();
        assert_eq!(left, 0, "{kept}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_prompt_whose_reply_is_lost_keeps_its_attachments() {
    let answer = paseo_idle(vec![paseo_agent("a1", "claude")]);
    let (upstream, _) = crate::upstream::fake(move |request| {
        if request["type"] == "send_agent_message_request" {
            return Vec::new();
        }
        answer(request)
    });
    let hub = started(upstream).await;
    hub.inner.lock().await.kept.keep_upload(
        "a1",
        "u1".into(),
        json!({"type": "uploaded_file", "id": "u1"}),
    );

    hub.prompt(attaching("u1")).await.expect_err("timed out");

    let kept = hub.inner.lock().await.kept.echoes();
    assert_eq!(kept.lock().expect("unpoisoned").len(), 1);
}

type Sent = Arc<std::sync::Mutex<Vec<Value>>>;

const REWOUND: &str = r#"{"agentId": "a1", "ok": true, "error": null}"#;

/// Paseo with `a1` advertising `capabilities`, answering every rewind with `reply`.
async fn rewind_hub(status: &str, capabilities: Value, reply: &str) -> (Arc<Hub>, Sent) {
    rewind_hub_answering(status, capabilities, Some(reply), None).await
}

/// `reply: None` never answers, so the request times out.
async fn rewind_hub_answering(
    status: &str,
    capabilities: Value,
    reply: Option<&str>,
    delay: Option<Duration>,
) -> (Arc<Hub>, Sent) {
    let mut agent = paseo_agent("a1", "claude");
    agent["status"] = json!(status);
    agent["capabilities"] = capabilities;
    let answer = paseo_idle(vec![agent]);
    let reply: Option<Value> = reply.map(|reply| serde_json::from_str(reply).expect("JSON"));
    let sent: Sent = Arc::default();
    let log = Arc::clone(&sent);
    let delayed = delay.map(|delay| ("agent.rewind.request", delay));
    let (upstream, _) = crate::upstream::fake_delaying(delayed, move |request| {
        if request["type"] == "agent.rewind.request" {
            log.lock().expect("unpoisoned").push(request.clone());
            return reply
                .iter()
                .map(|reply| json!({"type": "agent.rewind.response", "payload": reply}))
                .collect();
        }
        answer(request)
    });
    let hub = started(upstream).await;
    (hub, sent)
}

fn rewind_to_m1(mode: RewindMode) -> RewindRequest {
    RewindRequest {
        session_id: "a1".into(),
        message_id: "m1".into(),
        mode,
    }
}

fn replaced_count(events: &[Event]) -> usize {
    events
        .iter()
        .filter(
            |event| matches!(event, Event::TranscriptReplaced(params) if params.session_id == "a1"),
        )
        .count()
}

#[tokio::test]
async fn a_rewind_reaches_paseo_and_tells_clients_to_reread() {
    let caps = json!({"supportsRewindConversation": true});
    let (hub, sent) = rewind_hub("idle", caps, REWOUND).await;
    let mut events = hub.events.subscribe();

    let reply = hub.rewind(rewind_to_m1(RewindMode::Conversation)).await;

    assert_eq!(reply.expect("rewound"), json!({}));
    assert_eq!(
        replaced_count(&drained(&mut events)),
        1,
        "pushed before the reply"
    );
    let sent = sent.lock().expect("unpoisoned");
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["agentId"], "a1");
    assert_eq!(sent[0]["messageId"], "m1");
    assert_eq!(sent[0]["mode"], "conversation");
}

#[tokio::test]
async fn a_rewind_forgets_the_links_kept_from_the_rewound_turn_on() {
    let caps = json!({"supportsRewindConversation": true});
    let (hub, _) = rewind_hub("idle", caps, REWOUND).await;
    let mut transcript = Transcript::new("a1".into(), None);
    for (turn, id) in [("t1", "m0"), ("t2", "m1")] {
        transcript.apply(
            &serde_json::from_value(json!({"type": "user_message", "text": "go", "messageId": id}))
                .expect("item"),
            Some(turn),
            1,
        );
    }
    let turns: Vec<TurnIndex> = transcript
        .entries()
        .iter()
        .map(|entry| entry.turn)
        .collect();
    let at = |turn: TurnIndex| {
        json!({"entry": 1, "turn": turn, "gained": {"links": {"text": "`a.md`", "nth": 0,
            "links": [{"start": 1, "end": 5, "uri": "uniji://file/w/a.md"}]}}})
    };
    let linked: Vec<file_links::Linked> =
        serde_json::from_value(json!([at(turns[0]), at(*turns.last().expect("a prompt"))]))
            .expect("links");
    {
        let mut inner = hub.inner.lock().await;
        inner.kept.keep_links("a1", &linked);
        hold(&mut inner, transcript);
    }

    hub.rewind(rewind_to_m1(RewindMode::Conversation))
        .await
        .expect("rewound");

    assert_eq!(hub.inner.lock().await.kept.links("a1"), &linked[..1]);
}

#[tokio::test]
async fn a_files_rewind_leaves_the_transcript_alone() {
    let caps = json!({"supportsRewindFiles": true});
    let (hub, sent) = rewind_hub("idle", caps, REWOUND).await;
    let mut events = hub.events.subscribe();

    hub.rewind(rewind_to_m1(RewindMode::Files))
        .await
        .expect("rewound");

    assert_eq!(replaced_count(&drained(&mut events)), 0);
    assert_eq!(sent.lock().expect("unpoisoned")[0]["mode"], "files");
}

#[tokio::test]
async fn a_refused_rewind_reports_paseos_reason() {
    let reason = "Cannot rewind before the provider acknowledges the submitted prompt";
    let reply = json!({"agentId": "a1", "ok": false, "error": reason}).to_string();
    let caps = json!({"supportsRewindBoth": true});
    let (hub, _) = rewind_hub("idle", caps, &reply).await;
    let mut events = hub.events.subscribe();

    let refused = hub
        .rewind(rewind_to_m1(RewindMode::Both))
        .await
        .expect_err("refused");

    assert!(refused.message.contains(reason), "{}", refused.message);
    assert_eq!(replaced_count(&drained(&mut events)), 0);
}

#[tokio::test]
async fn a_refusal_without_a_reason_is_still_a_refusal() {
    let reply = r#"{"agentId": "a1", "ok": false, "error": null}"#;
    let caps = json!({"supportsRewindConversation": true});
    let (hub, _) = rewind_hub("idle", caps, reply).await;

    let refused = hub.rewind(rewind_to_m1(RewindMode::Conversation)).await;

    assert!(refused.is_err(), "{refused:?}");
}

#[tokio::test]
async fn a_rewind_in_a_mode_the_agent_lacks_is_refused() {
    let caps = json!({"supportsRewindConversation": true});
    let (hub, sent) = rewind_hub("idle", caps, REWOUND).await;

    for mode in [RewindMode::Both, RewindMode::Other("all".into())] {
        let refused = hub.rewind(rewind_to_m1(mode)).await.expect_err("refused");
        assert!(refused.is_rewind_unsupported(), "{refused:?}");
    }
    assert!(sent.lock().expect("unpoisoned").is_empty());
}

#[tokio::test]
async fn a_rewind_during_a_running_turn_reaches_paseo() {
    let caps = json!({"supportsRewindConversation": true});
    let (hub, sent) = rewind_hub("running", caps, REWOUND).await;

    hub.rewind(rewind_to_m1(RewindMode::Conversation))
        .await
        .expect("rewound");

    assert_eq!(sent.lock().expect("unpoisoned").len(), 1);
}

#[tokio::test]
async fn a_rewind_its_client_abandons_still_tells_clients_to_reread() {
    let caps = json!({"supportsRewindConversation": true});
    let delay = Some(Duration::from_millis(200));
    let (hub, sent) = rewind_hub_answering("idle", caps, Some(REWOUND), delay).await;
    let mut events = hub.events.subscribe();
    let asking = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { hub.rewind(rewind_to_m1(RewindMode::Conversation)).await }
    });
    tokio::time::timeout(HEARD, async {
        while sent.lock().expect("unpoisoned").is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the rewind reached paseo");

    asking.abort();

    assert_eq!(
        transcript_replaced(&mut events, HEARD).await.as_deref(),
        Some("a1")
    );
}

#[tokio::test]
async fn a_rewind_paseo_never_answers_is_read_as_replaced() {
    let caps = json!({"supportsRewindConversation": true});
    let (hub, _) = rewind_hub_answering("idle", caps, None, None).await;
    let mut events = hub.events.subscribe();

    let unanswered = hub.rewind(rewind_to_m1(RewindMode::Conversation)).await;

    assert!(unanswered.is_err(), "{unanswered:?}");
    assert_eq!(replaced_count(&drained(&mut events)), 1);
}

#[tokio::test]
async fn a_replacement_after_our_own_rewind_pushes_again_harmlessly() {
    let caps = json!({"supportsRewindConversation": true});
    let (hub, _) = rewind_hub("idle", caps, REWOUND).await;
    let pushes = pumped(&hub);
    let mut events = hub.events.subscribe();
    hub.rewind(rewind_to_m1(RewindMode::Conversation))
        .await
        .expect("rewound");

    pushes
        .send(json!({"type": "agent.timeline.replacement",
            "payload": {"agentId": "a1", "epoch": "e2"}}))
        .expect("pump alive");

    assert_eq!(
        transcript_replaced(&mut events, HEARD).await.as_deref(),
        Some("a1")
    );
    assert_eq!(
        transcript_replaced(&mut events, HEARD).await.as_deref(),
        Some("a1")
    );
}

fn chat_history() -> Value {
    json!({"type": "text", "mimeType": "text/plain", "contextKind": "chat_history",
           "title": "Chat history", "text": "<chat-history-summary>go</chat-history-summary>"})
}

fn fork_context(attachment: &Value, error: Option<&str>) -> Value {
    json!({"agentId": "a1", "attachment": attachment, "itemCount": 2,
           "boundaryMessageId": null, "boundaryCursor": null, "error": error})
}

fn fork_timeline() -> Value {
    fork_timeline_ending("m1")
}

/// `m0`, answered by `r1` (rows 2–4), then a prompt with `last_id`.
fn fork_timeline_ending(last_id: &str) -> Value {
    let row = |item: Value, start: u64, end: u64| {
        json!({"item": item, "turnId": "t1", "timestamp": "2026-10-26T10:00:00Z",
               "seqStart": start, "seqEnd": end})
    };
    json!({"epoch": "e1", "hasNewer": false, "entries": [
        row(json!({"type": "user_message", "text": "go", "messageId": "m0"}), 1, 1),
        row(json!({"type": "assistant_message", "text": "done", "messageId": "r1"}), 2, 4),
        row(json!({"type": "user_message", "text": "again", "messageId": last_id}), 5, 5),
    ]})
}

async fn fork_hub(context: Value) -> (Arc<Hub>, Sent) {
    fork_hub_over(context, fork_timeline()).await
}

async fn fork_hub_over(context: Value, timeline: Value) -> (Arc<Hub>, Sent) {
    let mut agent = paseo_agent("a1", "claude");
    agent["workspaceId"] = json!("w1");
    agent["model"] = json!("opus");
    agent["currentModeId"] = json!("plan");
    let answer = paseo_idle(vec![agent]);
    let sent: Sent = Arc::default();
    let log = Arc::clone(&sent);
    let (upstream, _) = crate::upstream::fake(move |request| {
        let reply = match request["type"].as_str().unwrap_or_default() {
            "fetch_agent_timeline_request" => timeline.clone(),
            "agent.fork_context.request" => context.clone(),
            "create_agent_request" => json!({"agent": paseo_agent("a2", "claude")}),
            "list_provider_models_request" => {
                json!({"models": [{"id": "opus", "label": "Opus", "isDefault": true},
                                  {"id": "sonnet", "label": "Sonnet"}]})
            }
            _ => return answer(request),
        };
        log.lock().expect("unpoisoned").push(request.clone());
        vec![json!({"type": "reply", "payload": reply})]
    });
    let hub = Hub::start(upstream, ServerInfo::default())
        .await
        .expect("started");
    (hub, sent)
}

fn fork_of_a1(message_id: Option<&str>) -> ForkSessionRequest {
    let fork =
        ForkSessionRequest::new("a1").with_prompt(vec![ContentBlock::from("Try it with a queue")]);
    match message_id {
        Some(id) => fork.with_message_id(id),
        None => fork,
    }
}

fn sent_kinds(sent: &Sent) -> Vec<String> {
    sent.lock()
        .expect("unpoisoned")
        .iter()
        .map(|request| request["type"].as_str().unwrap_or_default().to_string())
        .collect()
}

fn sent_one(sent: &Sent, kind: &str) -> Value {
    let sent = sent.lock().expect("unpoisoned");
    let mut of_kind = sent.iter().filter(|request| request["type"] == kind);
    let request = of_kind.next().cloned().expect(kind);
    assert!(of_kind.next().is_none(), "one {kind}");
    request
}

#[tokio::test]
async fn every_session_grants_a_context_fork() {
    let granted = Some(ForkCapability::carrying(vec![
        uniji_protocol::session::ForkHistory::Context,
    ]));
    let (hub, _) = fork_hub(Value::Null).await;

    assert_eq!(hub.fork_capability("a1").await.expect("known"), granted);
    let row = hub.inner.lock().await.summary("a1").cloned();
    assert_eq!(row.expect("listed").uniji.capabilities.fork, granted);
}

#[tokio::test]
async fn a_fork_from_a_prompt_cuts_paseos_history_at_the_row_before_it() {
    let (hub, sent) = fork_hub(fork_context(&chat_history(), None)).await;

    let reply = hub.fork(fork_of_a1(Some("m1"))).await;

    let forked = reply.expect("forked");
    assert_eq!(forked["sessionId"], "a2");
    assert_eq!(
        forked["_meta"]["sh.uniji/sessionFork"],
        json!({"history": "context"})
    );
    let context = sent_one(&sent, "agent.fork_context.request");
    assert_eq!(context["agentId"], "a1");
    assert_eq!(context["boundaryCursor"], json!({"epoch": "e1", "seq": 4}));
    let create = sent_one(&sent, "create_agent_request");
    assert_eq!(create["config"]["provider"], "claude");
    assert_eq!(create["config"]["cwd"], "/tmp");
    assert_eq!(create["config"]["model"], "opus");
    assert_eq!(create["config"]["modeId"], "plan");
    assert_eq!(create["workspaceId"], "w1");
    assert_eq!(create["initialPrompt"], "Try it with a queue");
    assert_eq!(create["attachments"], json!([chat_history()]));
    assert_eq!(create["labels"], json!({"uniji.forked-from": "a1"}));
    assert!(hub.held("a2").await.is_some(), "listed before the reply");
}

#[tokio::test]
async fn a_fork_starts_with_the_values_asked_over_the_sources() {
    let (hub, sent) = fork_hub(fork_context(&chat_history(), None)).await;

    hub.fork(ForkSessionRequest {
        config_options: on_sonnet(),
        ..fork_of_a1(None)
    })
    .await
    .expect("forked");

    let create = sent_one(&sent, "create_agent_request");
    assert_eq!(create["config"]["model"], "sonnet");
    assert_eq!(create["config"]["modeId"], "plan");
}

#[tokio::test]
async fn a_fork_without_a_prompt_id_carries_everything_up_to_now() {
    let (hub, sent) = fork_hub(fork_context(&chat_history(), None)).await;

    hub.fork(fork_of_a1(None)).await.expect("forked");

    let context = sent_one(&sent, "agent.fork_context.request");
    assert!(context.get("boundaryCursor").is_none());
    assert!(context.get("boundaryMessageId").is_none());
    assert_eq!(
        sent_one(&sent, "create_agent_request")["attachments"],
        json!([chat_history()])
    );
}

#[tokio::test]
async fn a_fork_from_the_first_prompt_carries_no_history() {
    let (hub, sent) = fork_hub(fork_context(&chat_history(), None)).await;

    hub.fork(fork_of_a1(Some("m0"))).await.expect("forked");

    assert!(!sent_kinds(&sent).contains(&"agent.fork_context.request".to_string()));
    let create = sent_one(&sent, "create_agent_request");
    assert!(create.get("attachments").is_none());
    assert_eq!(create["initialPrompt"], "Try it with a queue");
}

#[tokio::test]
async fn a_fork_from_a_prompt_the_fold_named_is_found_by_its_place() {
    let timeline = fork_timeline_ending("m0");
    let (hub, sent) = fork_hub_over(fork_context(&chat_history(), None), timeline.clone()).await;
    let entries: Vec<crate::wire::TimelineEntry> =
        serde_json::from_value(timeline["entries"].clone()).expect("entries");
    let mut fold = Transcript::new("a1".into(), None);
    fold.seed(&entries, false);
    let minted = fold
        .entries()
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
            _ => None,
        })
        .nth(1)
        .expect("two prompts");
    assert_ne!(minted, "m0", "a reused id is minted afresh");
    hold(&mut *hub.inner.lock().await, fold);

    hub.fork(fork_of_a1(Some(&minted))).await.expect("forked");

    let context = sent_one(&sent, "agent.fork_context.request");
    assert_eq!(context["boundaryCursor"], json!({"epoch": "e1", "seq": 4}));
}

#[tokio::test]
async fn a_fork_counts_a_prompt_another_agent_sent_when_finding_its_place() {
    let row = |item: Value, start: u64, end: u64| {
        json!({"item": item, "turnId": "t1", "timestamp": "2026-10-26T10:00:00Z",
               "seqStart": start, "seqEnd": end})
    };
    let timeline = json!({"epoch": "e1", "hasNewer": false, "entries": [
        row(json!({"type": "tool_call", "callId": "paseo-agent-message:p1",
            "name": "agent_message", "status": "completed", "error": null,
            "detail": {"type": "plain_text", "text": "go"},
            "agentMessage": {"event": "message", "sender": {"id": "b1"}, "text": "go"}}), 1, 1),
        row(json!({"type": "assistant_message", "text": "done", "messageId": "r1"}), 2, 4),
        row(json!({"type": "user_message", "text": "again", "messageId": "p1"}), 5, 5),
    ]});
    let (hub, sent) = fork_hub_over(fork_context(&chat_history(), None), timeline.clone()).await;
    let entries: Vec<crate::wire::TimelineEntry> =
        serde_json::from_value(timeline["entries"].clone()).expect("entries");
    let mut fold = Transcript::new("a1".into(), None);
    fold.seed(&entries, false);
    let bodies: Vec<&EntryBody> = fold.entries().iter().map(|entry| &entry.body).collect();
    assert!(
        matches!(bodies[0], EntryBody::SessionMessage(_)),
        "{bodies:?}"
    );
    let minted = fold
        .entries()
        .iter()
        .find_map(|entry| match &entry.body {
            EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
            _ => None,
        })
        .expect("the person's prompt");
    assert_ne!(
        minted, "p1",
        "an id the session message holds is minted afresh"
    );
    hold(&mut *hub.inner.lock().await, fold);

    hub.fork(fork_of_a1(Some(&minted))).await.expect("forked");

    let context = sent_one(&sent, "agent.fork_context.request");
    assert_eq!(context["boundaryCursor"], json!({"epoch": "e1", "seq": 4}));
}

#[tokio::test]
async fn a_fork_from_an_unknown_prompt_is_refused_and_creates_nothing() {
    let (hub, sent) = fork_hub(fork_context(&chat_history(), None)).await;

    let refused = hub.fork(fork_of_a1(Some("m9"))).await.expect_err("refused");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
    assert!(!sent_kinds(&sent).contains(&"create_agent_request".to_string()));
}

#[tokio::test]
async fn a_fork_paseo_cannot_cut_is_refused_with_its_reason_and_creates_nothing() {
    let reason = "Selected timeline position is no longer available.";
    for (context, said) in [
        (fork_context(&Value::Null, Some(reason)), reason),
        (fork_context(&Value::Null, None), "no history"),
    ] {
        let (hub, sent) = fork_hub(context).await;

        let refused = hub.fork(fork_of_a1(Some("m1"))).await.expect_err("refused");

        assert!(refused.message.contains(said), "{}", refused.message);
        assert!(!sent_kinds(&sent).contains(&"create_agent_request".to_string()));
        assert!(hub.held("a2").await.is_none());
    }
}

#[tokio::test]
async fn a_fork_given_a_cwd_runs_there_outside_the_sources_workspace() {
    let (hub, sent) = fork_hub(fork_context(&chat_history(), None)).await;

    hub.fork(ForkSessionRequest {
        cwd: Some("/elsewhere".into()),
        ..fork_of_a1(None)
    })
    .await
    .expect("forked");

    let create = sent_one(&sent, "create_agent_request");
    assert_eq!(create["config"]["cwd"], "/elsewhere");
    assert!(create.get("workspaceId").is_none());
}

/// `count` prompts, each answered, so the fold holds one entry per row and a turn end per turn.
fn long_timeline(count: u64) -> Value {
    let entries: Vec<Value> = (0..count)
        .map(|at| {
            let turn = format!("t{}", at / 2);
            let item = if at % 2 == 0 {
                json!({"type": "user_message", "text": format!("prompt {at}"), "messageId": format!("m{at}")})
            } else {
                json!({"type": "assistant_message", "text": format!("answer {at}")})
            };
            json!({"item": item, "turnId": turn, "timestamp": "2026-11-15T10:00:00Z",
                   "seqStart": at + 1, "seqEnd": at + 1})
        })
        .collect();
    json!({"epoch": "e1", "hasNewer": false, "entries": entries})
}

fn timeline_reads(sent: &Sent) -> usize {
    sent.lock()
        .expect("unpoisoned")
        .iter()
        .filter(|request| request["type"] == "fetch_agent_timeline_request")
        .count()
}

fn opened_page(reply: Reply) -> OpenSessionResponse {
    serde_json::from_value(reply.expect("opened")).expect("an opened session")
}

fn paged(reply: Reply) -> PageResponse {
    serde_json::from_value(reply.expect("paged")).expect("a page")
}

fn entry_ids(
    entries: &[uniji_protocol::entry::TranscriptEntry],
) -> Vec<uniji_protocol::entry::EntryId> {
    entries.iter().map(|entry| entry.id).collect()
}

fn open_a1(limit: Option<u32>) -> OpenSessionRequest {
    OpenSessionRequest {
        session_id: "a1".into(),
        limit,
    }
}

fn page_a1(before: uniji_protocol::entry::EntryId, limit: u32) -> PageRequest {
    PageRequest {
        session_id: "a1".into(),
        before,
        limit,
    }
}

#[tokio::test]
async fn pages_walk_back_from_the_open_to_the_transcripts_head() {
    let (hub, sent) = fork_hub_over(json!({}), long_timeline(1_200)).await;

    let opened = opened_page(
        hub.open_session(open_a1(Some(150)), &SnapshotHold::none())
            .await,
    );
    assert_eq!(opened.transcript.len(), 150);
    assert_eq!(
        opened.earlier,
        opened.transcript.first().map(|entry| entry.id)
    );
    let fetched = timeline_reads(&sent);
    let mut read = entry_ids(&opened.transcript);
    let mut earlier = opened.earlier;
    while let Some(before) = earlier {
        let page = paged(hub.page(page_a1(before, 150), &SnapshotHold::none()).await);
        assert!(page.transcript.len() <= 150);
        assert_eq!(page.seq, opened.seq);
        read.splice(0..0, entry_ids(&page.transcript));
        earlier = page.earlier;
    }

    assert_eq!(timeline_reads(&sent), fetched);
    let whole = opened_page(hub.open_session(open_a1(None), &SnapshotHold::none()).await);
    assert!(
        whole.transcript.len() >= 1_200,
        "{}",
        whole.transcript.len()
    );
    assert_eq!(whole.earlier, None);
    assert_eq!(read, entry_ids(&whole.transcript));
}

#[tokio::test]
async fn an_open_and_a_page_read_their_snapshot_under_the_hold() {
    let (hub, _) = fork_hub_over(json!({}), long_timeline(10)).await;
    let (hold, _holds) = SnapshotHold::new();

    opened_page(hub.open_session(open_a1(None), &hold).await);
    assert!(hold.is_held());

    hold.release();
    paged(hub.page(page_a1(5, 1), &hold).await);
    assert!(hold.is_held());
}

#[tokio::test]
async fn an_open_whose_limit_covers_the_transcript_has_nothing_earlier() {
    let (hub, _) = fork_hub_over(json!({}), long_timeline(10)).await;

    let opened = opened_page(
        hub.open_session(open_a1(Some(1_000)), &SnapshotHold::none())
            .await,
    );

    assert_eq!(opened.earlier, None);
    assert!(opened.transcript.len() >= 10, "{}", opened.transcript.len());
}

#[tokio::test]
async fn a_page_before_any_open_folds_the_session_first() {
    let (hub, _) = fork_hub_over(json!({}), long_timeline(40)).await;

    let page = paged(
        hub.page(
            page_a1(uniji_protocol::entry::EntryId::MAX, 5),
            &SnapshotHold::none(),
        )
        .await,
    );

    assert_eq!(page.transcript.len(), 5);
    assert!(page.earlier.is_some());
}

#[tokio::test]
async fn a_zero_limit_or_an_unknown_session_is_refused() {
    let (hub, _) = fork_hub_over(json!({}), long_timeline(4)).await;

    let zero_open = hub
        .open_session(open_a1(Some(0)), &SnapshotHold::none())
        .await
        .expect_err("refused");
    let zero_page = hub
        .page(page_a1(3, 0), &SnapshotHold::none())
        .await
        .expect_err("refused");
    let unknown = hub
        .page(
            PageRequest {
                session_id: "nobody".into(),
                before: 3,
                limit: 5,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect_err("refused");

    assert_eq!(
        zero_open.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
    assert_eq!(
        zero_page.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
    assert_eq!(unknown, RpcError::unknown_session("nobody"));
}

#[tokio::test]
async fn a_generated_title_leaves_a_persons_title() {
    let names = Arc::new(std::sync::Mutex::new(Vec::new()));
    let heard = Arc::clone(&names);
    let (upstream, _) = crate::upstream::fake(move |request| {
        if request["type"] == "update_agent_request" {
            heard
                .lock()
                .expect("unpoisoned")
                .push(request["name"].clone());
        }
        crate::fixtures::paseo_listing_one_agent(request)
    });
    let hub = started(upstream).await;
    let title = |title: &str| uniji_protocol::session::SetSessionTitleRequest::new("a1", title);

    hub.rename(title("Mine")).await.expect("renamed");
    let answer = hub
        .rename(uniji_protocol::session::generated_title(title("Generated")))
        .await
        .expect("answered");

    assert_eq!(answer, json!({"title": "Mine"}));
    assert_eq!(*names.lock().expect("unpoisoned"), [json!("Mine")]);
}
