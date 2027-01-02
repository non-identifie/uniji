//! `_sh.uniji/self/start`: a session starting another, on any adapter, as its parent.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use crate::calls::{self, bound, git, listed, row, transcript};
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::lifecycle::Lifecycle;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{boot_restored, harness, harness_at, said, stub_runner};
use uniji_protocol::daemon::{DaemonRequest, StartSelfRequest, WorktreeSource};
use uniji_protocol::{
    entry::EntryBody,
    request::ClientRequest,
    session::{ListSessionsRequest, NewSessionRequest, NewSessionResponse, SessionId, Tracking},
};

fn adapters() -> Vec<(String, AdapterRunner)> {
    let runner = |prefix| stub_runner(prefix, None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    vec![
        ("claude".to_string(), runner("c")),
        ("codex".to_string(), runner("x")),
    ]
}

async fn caller(state: &Arc<SharedState>, cwd: &std::path::Path) -> (SessionId, String) {
    let session_id = calls::start(
        state,
        NewSessionRequest {
            cwd: Some(cwd.to_path_buf()),
            ..NewSessionRequest::default()
        }
        .with_adapter("claude".to_string()),
    )
    .await;
    let token = bound(state, &session_id);
    (session_id, token)
}

async fn start(state: &Arc<SharedState>, request: StartSelfRequest) -> SessionId {
    let started = handle_daemon_request(DaemonRequest::StartSelf(request), state)
        .await
        .expect("starts");
    serde_json::from_value::<NewSessionResponse>(started)
        .expect("decodes")
        .session_id
        .to_string()
}

#[tokio::test]
async fn a_session_starts_another_agent_scripted_titled_and_prompted_as_its_parent() {
    let (state, _events) = harness(adapters());
    let dir = tempfile::tempdir().expect("tempdir");
    let (parent, token) = caller(&state, dir.path()).await;

    let child = start(
        &state,
        StartSelfRequest {
            token,
            adapter: Some("codex".to_string()),
            title: Some("Review the parser".to_string()),
            prompt: Some("review it".to_string()),
            ..StartSelfRequest::default()
        },
    )
    .await;

    let started = row(&state, &child).await;
    assert_eq!(started.uniji.adapter, "codex");
    assert_eq!(started.uniji.parent.as_deref(), Some(parent.as_str()));
    assert!(uniji_protocol::daemon::is_scripted(&started));
    assert_eq!(started.title, "Review the parser");
    assert_eq!(
        started.cwd.as_deref(),
        Some(dir.path()),
        "the caller's directory"
    );
    let transcript = transcript(&state, &child).await;
    assert!(
        transcript
            .iter()
            .filter_map(said)
            .any(|(_, text)| text == "review it"),
        "{transcript:?}"
    );
    let sender = transcript.iter().find_map(|entry| match &entry.body {
        EntryBody::SessionMessage(message) => message.sender_session_id.value().cloned(),
        _ => None,
    });
    assert_eq!(
        sender.map(|sender| sender.to_string()),
        Some(parent.clone()),
        "the first prompt names the parent as its sender"
    );
    assert_eq!(
        row(&state, &child).await.uniji.last_prompt_at,
        None,
        "no person wrote it"
    );
    assert_eq!(row(&state, &parent).await.uniji.parent, None);
}

#[tokio::test]
async fn a_start_naming_no_agent_runs_the_callers_and_a_named_one_wins() {
    let (state, _events) = harness(adapters());
    let parent = calls::new_session_on(&state, "codex").await;
    let token = bound(&state, &parent);

    for (named, expected) in [(None, "codex"), (Some("claude"), "claude")] {
        let request = StartSelfRequest {
            token: token.clone(),
            adapter: named.map(str::to_string),
            ..StartSelfRequest::default()
        };
        let child = start(&state, request).await;
        assert_eq!(row(&state, &child).await.uniji.adapter, expected);
    }
}

#[tokio::test]
async fn an_unattended_start_reads_unattended_on_its_row() {
    let (state, _events) = harness(adapters());
    let dir = tempfile::tempdir().expect("tempdir");
    let (parent, token) = caller(&state, dir.path()).await;

    let child = start(
        &state,
        StartSelfRequest {
            token,
            unattended: Some(true),
            ..StartSelfRequest::default()
        },
    )
    .await;

    assert!(row(&state, &child).await.uniji.unattended);
    assert!(!row(&state, &parent).await.uniji.unattended);
}

#[tokio::test]
async fn a_refused_title_starts_nothing() {
    let (state, _events) = harness(adapters());
    let dir = tempfile::tempdir().expect("tempdir");
    let (_, token) = caller(&state, dir.path()).await;
    let before = listed(&state).await.len();

    let refused = handle_daemon_request(
        DaemonRequest::StartSelf(StartSelfRequest {
            token,
            adapter: Some("codex".to_string()),
            title: Some("  ".to_string()),
            ..StartSelfRequest::default()
        }),
        &state,
    )
    .await;

    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(listed(&state).await.len(), before, "nothing started");
}

#[tokio::test]
async fn a_started_session_keeps_its_parent_across_a_restart() {
    let sessions = tempfile::tempdir().expect("tempdir");
    let cwd = tempfile::tempdir().expect("tempdir");
    let (state, _events) = harness_at(sessions.path().to_path_buf(), adapters());
    let (parent, token) = caller(&state, cwd.path()).await;
    let child = start(
        &state,
        StartSelfRequest {
            token,
            adapter: Some("codex".to_string()),
            ..StartSelfRequest::default()
        },
    )
    .await;
    drop(state);

    let (state, _unsettled) = boot_restored(sessions.path(), adapters()).await;

    let restored = row(&state, &child).await;
    assert_eq!(restored.uniji.parent.as_deref(), Some(parent.as_str()));
    assert!(uniji_protocol::daemon::is_scripted(&restored));
    let listed = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        &state,
    )
    .await
    .expect("lists");
    let sent = listed["sessions"]
        .as_array()
        .and_then(|rows| rows.iter().find(|row| row["sessionId"] == child.as_str()))
        .expect("the child's row")["_meta"]
        .clone();
    assert_eq!(sent["sh.uniji/session"]["parent"], parent.as_str());
    assert_eq!(
        sent["sh.uniji/session"]["origin"],
        serde_json::json!({"sessionId": parent, "kind": "started"})
    );
    assert_eq!(
        sent["sh.uniji/daemon"],
        serde_json::json!({"scripted": true}),
        "the summary's member, never a copy under the daemon's key"
    );
}

#[tokio::test]
async fn a_titled_start_is_published_with_its_title_and_keeps_it_as_a_persons() {
    let sessions = tempfile::tempdir().expect("tempdir");
    let cwd = tempfile::tempdir().expect("tempdir");
    let (state, mut events) = harness_at(sessions.path().to_path_buf(), adapters());
    let (_, token) = caller(&state, cwd.path()).await;
    while events.try_recv().is_ok() {}
    let mut hooks = state.lifecycle_tx.subscribe();

    let child = start(
        &state,
        StartSelfRequest {
            token,
            adapter: Some("codex".to_string()),
            title: Some("Review the parser".to_string()),
            ..StartSelfRequest::default()
        },
    )
    .await;

    let changed =
        std::iter::from_fn(|| events.try_recv().ok()).find_map(|sequenced| match sequenced.event {
            uniji_protocol::event::Event::SessionChanged(event) if event.session.id == child => {
                Some(event.session.title)
            }
            _ => None,
        });
    let hooked = std::iter::from_fn(|| hooks.try_recv().ok()).find_map(|hook| match hook {
        Lifecycle::SessionStarted(started)
            if started.envelope.session_id.as_deref() == Some(child.as_str()) =>
        {
            started.session.map(|session| session.title)
        }
        _ => None,
    });
    assert_eq!(changed.as_deref(), Some("Review the parser"));
    assert_eq!(hooked.as_deref(), Some("Review the parser"));
    drop(state);

    let (state, _unsettled) = boot_restored(sessions.path(), adapters()).await;
    let generated = uniji_protocol::session::generated_title(
        uniji_protocol::session::SetSessionTitleRequest::new(child.clone(), "Generated"),
    );
    handle_request(ClientRequest::SetTitle(generated), &state)
        .await
        .expect("answered");
    assert_eq!(row(&state, &child).await.title, "Review the parser");
}

#[tokio::test]
async fn a_title_that_is_not_text_starts_nothing() {
    let (state, _events) = harness(adapters());
    let dir = tempfile::tempdir().expect("tempdir");
    let mut request = NewSessionRequest {
        cwd: Some(dir.path().to_path_buf()),
        ..NewSessionRequest::default()
    }
    .with_adapter("claude".to_string());
    request.meta = serde_json::from_value(
        serde_json::json!({"sh.uniji/daemon": {"scripted": true, "title": 42}}),
    )
    .expect("decodes");

    let refused = handle_request(ClientRequest::NewSession(request), &state).await;

    assert!(refused.is_err(), "{refused:?}");
    assert!(listed(&state).await.is_empty(), "nothing started");
}

/// A checkout of `main` with one commit, current with the `origin` it tracks.
fn tracking_checkout(tmp: &std::path::Path) -> std::path::PathBuf {
    let (origin, checkout) = (tmp.join("origin"), tmp.join("checkout"));
    std::fs::create_dir(&origin).expect("makes the origin");
    git(&origin, &["init", "-q", "-b", "main"]);
    commit(&origin, "first");
    git(tmp, &["clone", "-q", "origin", "checkout"]);
    checkout
}

fn commit(checkout: &std::path::Path, message: &str) {
    let args = ["commit", "-q", "--allow-empty", "-m", message];
    git(checkout, &args);
}

/// What a start in a worktree of `cwd` says it was cut from.
async fn cut_from(cwd: &std::path::Path) -> Option<WorktreeSource> {
    let home = tempfile::tempdir().expect("tempdir");
    let (state, _events) = harness_at(home.path().join("sessions"), adapters());
    let (_, token) = caller(&state, cwd).await;
    let request = StartSelfRequest {
        token,
        worktree: Some(true),
        ..StartSelfRequest::default()
    };
    let started = handle_daemon_request(DaemonRequest::StartSelf(request), &state)
        .await
        .expect("starts");
    let source = started.get("worktreeSource")?.clone();
    Some(serde_json::from_value(source).expect("decodes"))
}

#[tokio::test]
async fn a_start_in_a_worktree_names_the_branch_and_commit_it_was_cut_from() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let checkout = tracking_checkout(tmp.path());

    assert_eq!(
        cut_from(&checkout).await,
        Some(WorktreeSource {
            commit: git(&checkout, &["rev-parse", "--short", "HEAD"]),
            branch: Some("main".to_string()),
            dirty: false,
            upstream: Some(Tracking {
                reference: "origin/main".to_string(),
                ahead: Some(0),
                behind: Some(0),
            }),
        })
    );

    git(&checkout, &["checkout", "-q", "--detach"]);
    let detached = cut_from(&checkout).await.expect("named");
    assert_eq!((detached.branch, detached.upstream), (None, None));
}

#[tokio::test]
async fn a_start_in_a_worktree_says_its_source_has_uncommitted_changes() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let checkout = tracking_checkout(tmp.path());
    git(&checkout, &["config", "status.showUntrackedFiles", "no"]);
    let below = checkout.join("below");
    std::fs::create_dir(&below).expect("makes a subdirectory");
    std::fs::write(checkout.join("draft"), "x").expect("writes");

    assert!(cut_from(&below).await.expect("named").dirty);
}

#[tokio::test]
async fn a_start_in_a_worktree_says_its_source_is_behind_as_last_fetched_and_fetches_nothing() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let checkout = tracking_checkout(tmp.path());
    git(&checkout, &["config", "status.aheadBehind", "false"]);
    let behind = async || {
        let source = cut_from(&checkout).await.expect("named");
        source.upstream.expect("tracks").behind
    };

    commit(&tmp.path().join("origin"), "second");
    assert_eq!(behind().await, Some(0));

    git(&checkout, &["fetch", "-q"]);
    assert_eq!(behind().await, Some(1));

    git(&checkout, &["update-ref", "-d", "refs/remotes/origin/main"]);
    assert_eq!(behind().await, None, "a gone upstream counts nothing");
}

#[tokio::test]
async fn a_start_in_a_directory_as_it_is_names_no_source() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let checkout = tracking_checkout(tmp.path());
    let (state, _events) = harness(adapters());
    let (_, token) = caller(&state, &checkout).await;
    let request = StartSelfRequest {
        token,
        ..StartSelfRequest::default()
    };

    let started = handle_daemon_request(DaemonRequest::StartSelf(request), &state)
        .await
        .expect("starts");

    assert_eq!(started.get("worktreeSource"), None);
}
