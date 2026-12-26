//! `uniji session list` end to end: the running daemon's sessions, and no daemon started.

use crate::common;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use uniji_cli::print::Target;
use uniji_cli::session;
use uniji_cli::start::{self, StartRequest};
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::testing::stub_runner;

#[tokio::test]
async fn it_lists_the_running_daemons_sessions() {
    let daemon = common::start_daemon(stub_runner(
        "stub-session",
        None,
        TraceLog::new(),
        Arc::new(AtomicUsize::new(0)),
    ))
    .await;
    let dir = tempfile::tempdir().expect("temp dir");
    let session_id = start::run(
        &daemon.instance,
        &daemon.wanted,
        StartRequest {
            prompt: "hello".to_string(),
            target: Target::New {
                agent: None,
                cwd: dir.path().to_path_buf(),
                unattended: false,
            },
        },
        &mut Vec::new(),
    )
    .await
    .expect("a session starts");

    let mut out = Vec::new();
    session::list(
        &daemon.instance.socket(),
        &session::Filters::default(),
        false,
        &mut out,
    )
    .await
    .expect("the daemon answers");
    let out = String::from_utf8(out).expect("UTF-8");

    let mut lines = out.lines();
    let header: Vec<_> = lines.next().expect("a header").split_whitespace().collect();
    assert_eq!(
        header,
        ["ID", "AGENT", "STATE", "TITLE", "DIRECTORY"],
        "{out}"
    );
    let row = lines.next().expect("one row");
    assert!(row.starts_with(session_id.as_str()), "{out}");
    assert!(row.contains("default"), "{out}");
    assert!(row.contains(&dir.path().display().to_string()), "{out}");
}

#[tokio::test]
async fn with_no_daemon_it_fails_and_starts_none() {
    let dir = tempfile::tempdir().expect("temp dir");
    let instance = uniji_config::Instance::at(dir.path());

    let error = session::list(
        &instance.socket(),
        &session::Filters::default(),
        false,
        &mut Vec::new(),
    )
    .await
    .expect_err("nothing is running");

    assert!(
        format!("{error:#}").contains("no Uniji daemon is running"),
        "{error:#}"
    );
    assert!(
        !instance.socket().exists(),
        "a listing never starts a daemon"
    );
}

#[tokio::test]
async fn as_json_it_prints_the_wire_rows_under_sessions() {
    let daemon = common::start_daemon(stub_runner(
        "stub-session",
        None,
        TraceLog::new(),
        Arc::new(AtomicUsize::new(0)),
    ))
    .await;
    let dir = tempfile::tempdir().expect("temp dir");
    let session_id = start::run(
        &daemon.instance,
        &daemon.wanted,
        StartRequest {
            prompt: "hello".to_string(),
            target: Target::New {
                agent: None,
                cwd: dir.path().to_path_buf(),
                unattended: false,
            },
        },
        &mut Vec::new(),
    )
    .await
    .expect("a session starts");

    let mut out = Vec::new();
    session::list(
        &daemon.instance.socket(),
        &session::Filters::default(),
        true,
        &mut out,
    )
    .await
    .expect("the daemon answers");
    let printed: serde_json::Value = serde_json::from_slice(&out).expect("one JSON document");
    let rows: Vec<uniji_protocol::session::SessionInfo> =
        serde_json::from_value(printed["sessions"].clone()).expect("the wire's rows");
    assert_eq!(rows.len(), 1, "{printed}");
    assert_eq!(rows[0].id, session_id);
    assert_eq!(
        printed.as_object().map(serde_json::Map::len),
        Some(1),
        "{printed}"
    );
}

async fn ids(daemon: &common::TestDaemon, filters: &session::Filters) -> Vec<String> {
    let mut out = Vec::new();
    session::list(&daemon.instance.socket(), filters, true, &mut out)
        .await
        .expect("listed");
    let printed: serde_json::Value = serde_json::from_slice(&out).expect("json");
    let rows: Vec<uniji_protocol::session::SessionInfo> =
        serde_json::from_value(printed["sessions"].clone()).expect("rows");
    rows.into_iter().map(|row| row.id).collect()
}

async fn started(
    daemon: &common::TestDaemon,
    agent: Option<&str>,
    cwd: &std::path::Path,
    prompt: Option<&str>,
) -> String {
    let mut out = Vec::new();
    session::start(
        &daemon.instance,
        &daemon.wanted,
        session::StartRequest {
            agent: agent.map(str::to_string),
            cwd: cwd.to_path_buf(),
            prompt: prompt.map(str::to_string),
            ..session::StartRequest::default()
        },
        &|_: &str| None,
        false,
        &mut out,
    )
    .await
    .expect("started");
    String::from_utf8(out).expect("utf-8").trim().to_string()
}

fn stub(gate: Option<uniji_daemon::testing::Gate>) -> uniji_daemon::adapter::AdapterRunner {
    stub_runner("stub", gate, TraceLog::new(), Arc::new(AtomicUsize::new(0)))
}

#[tokio::test]
async fn a_list_filtered_by_agent_keeps_that_agents_sessions() {
    let daemon = common::start_daemon_with(vec![
        ("default".to_string(), stub(None)),
        (
            "other".to_string(),
            stub_runner(
                "other",
                None,
                TraceLog::new(),
                Arc::new(AtomicUsize::new(0)),
            ),
        ),
    ])
    .await;
    let dir = tempfile::tempdir().expect("temp dir");
    started(&daemon, None, dir.path(), None).await;
    let other = started(&daemon, Some("other"), dir.path(), None).await;

    let filters = session::Filters {
        agent: Some("other".to_string()),
        ..session::Filters::default()
    };
    assert_eq!(ids(&daemon, &filters).await, vec![other]);
}

#[tokio::test]
async fn a_list_filtered_by_directory_keeps_the_sessions_there() {
    let daemon = common::start_daemon(stub(None)).await;
    let here = tempfile::tempdir().expect("temp dir");
    let there = tempfile::tempdir().expect("temp dir");
    let kept = started(&daemon, None, here.path(), None).await;
    started(&daemon, None, there.path(), None).await;

    let filters = session::Filters {
        cwd: Some(here.path().to_path_buf()),
        ..session::Filters::default()
    };
    assert_eq!(ids(&daemon, &filters).await, vec![kept]);
}

#[tokio::test]
async fn a_list_filtered_by_state_keeps_the_sessions_in_it() {
    let daemon = common::start_daemon(stub(Some(uniji_daemon::testing::Gate::closed()))).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let busy = started(&daemon, None, dir.path(), Some("take a while")).await;
    let idle = started(&daemon, None, dir.path(), None).await;

    let state = |state: &str| session::Filters {
        state: Some(state.to_string()),
        ..session::Filters::default()
    };
    assert_eq!(ids(&daemon, &state("running")).await, vec![busy]);
    assert_eq!(ids(&daemon, &state("idle")).await, vec![idle]);
}

#[tokio::test]
async fn a_bounded_archived_list_keeps_the_latest_and_says_how_many_it_left_out() {
    let daemon = common::start_daemon(stub(None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let live = started(&daemon, None, dir.path(), None).await;
    let older = started(&daemon, None, dir.path(), None).await;
    let newer = started(&daemon, None, dir.path(), None).await;
    for id in [&older, &newer] {
        session::archive(
            &daemon.instance.socket(),
            &session::Which::Id(id.clone()),
            &|_| None,
            &mut Vec::new(),
        )
        .await
        .expect("archived");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let listed = |limit| {
        let socket = daemon.instance.socket();
        async move {
            let mut out = Vec::new();
            let filters = session::Filters {
                archived: true,
                limit: Some(limit),
                ..session::Filters::default()
            };
            session::list(&socket, &filters, true, &mut out)
                .await
                .expect("listed");
            serde_json::from_slice::<serde_json::Value>(&out).expect("json")
        }
    };

    let cut = listed(1).await;
    let mut kept: Vec<&str> = cut["sessions"]
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| row["sessionId"].as_str().expect("an id"))
        .collect();
    kept.sort_unstable();
    let mut expected = vec![live.as_str(), newer.as_str()];
    expected.sort_unstable();
    assert_eq!(kept, expected);
    assert_eq!(cut["archivedLeftOut"], 1);

    let whole = listed(2).await;
    assert_eq!(whole["sessions"].as_array().expect("rows").len(), 3);
    assert!(whole.get("archivedLeftOut").is_none(), "{whole}");
}

#[tokio::test]
async fn a_list_leaves_archived_sessions_out_unless_asked() {
    let daemon = common::start_daemon(stub(None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let kept = started(&daemon, None, dir.path(), None).await;
    let archived = started(&daemon, None, dir.path(), None).await;
    session::archive(
        &daemon.instance.socket(),
        &session::Which::Id(archived.clone()),
        &|_| None,
        &mut Vec::new(),
    )
    .await
    .expect("archived");

    assert_eq!(
        ids(&daemon, &session::Filters::default()).await,
        vec![kept.clone()]
    );
    let mut all = ids(
        &daemon,
        &session::Filters {
            archived: true,
            ..session::Filters::default()
        },
    )
    .await;
    all.sort();
    let mut expected = vec![kept, archived];
    expected.sort();
    assert_eq!(all, expected);
}
