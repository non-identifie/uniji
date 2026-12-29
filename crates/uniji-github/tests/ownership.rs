//! Who owns a pull request, against a daemon of in-process stub agents.

use std::time::Duration;

use serde_json::json;
use uniji_cli::session::{self, Which};
use uniji_config::Instance;
use uniji_github::{PullRequest, claim, follow, list, owners, record};

use crate::daemon::{Daemon, outside, until};

const URL: &str = "https://github.com/o/r/pull/7";
const NOTHING: [&str; 0] = [];
const LOOK: Duration = Duration::from_millis(20);

fn pull_request() -> PullRequest {
    URL.parse().expect("a pull request")
}

/// What a hook reads after a shell call, as Claude Code's shim words it.
fn call(session: Option<&str>, command: &str, exit_code: i64, output: &str) -> serde_json::Value {
    let mut call = json!({
        "hook_event_name": "PostToolUse", "agent": "claude",
        "tool_use_id": "t1", "tool_name": "Bash", "tool_input": {"command": command},
        "tool_profile": {"name": "shell", "input": {"command": command},
            "result": {"output": output, "exit_code": exit_code}},
        "tool_result": {"stdout": output},
    });
    if let Some(session) = session {
        call["session_id"] = json!(session);
    }
    call
}

async fn recorded(call: &serde_json::Value) -> Vec<String> {
    let dir = tempfile::tempdir().expect("a directory");
    let instance = Instance::at(dir.path());
    record(&instance, &call.to_string()).await.expect("records");
    owners(&instance)
        .all()
        .expect("reads")
        .into_iter()
        .map(|(pull_request, session)| format!("{session} {pull_request}"))
        .collect()
}

#[tokio::test]
async fn a_pull_request_a_session_opens_is_its_own() {
    let opened = call(Some("claude:1"), "gh pr create --fill", 0, URL);
    assert_eq!(recorded(&opened).await, [format!("claude:1 {URL}")]);
}

#[tokio::test]
async fn a_creation_codex_reports_with_no_exit_code_is_recorded() {
    let mut opened = call(Some("codex:1"), "gh pr create --fill", 0, URL);
    let profile = opened["tool_profile"].as_object_mut().expect("a profile");
    profile.remove("result");
    opened["tool_result"] = json!(format!("{URL}\n"));
    assert_eq!(recorded(&opened).await, [format!("codex:1 {URL}")]);
}

#[tokio::test]
async fn a_creation_that_fails_is_not_recorded() {
    let exists =
        format!("a pull request for branch \"b\" into branch \"main\" already exists:\n{URL}");
    let failed = call(Some("claude:1"), "gh pr create --fill", 1, &exists);
    assert_eq!(recorded(&failed).await, NOTHING);
}

#[tokio::test]
async fn a_command_that_quotes_it_is_not_recorded() {
    let command = format!("echo \"gh pr create\"; echo {URL}");
    assert_eq!(
        recorded(&call(Some("claude:1"), &command, 0, URL)).await,
        NOTHING
    );
}

#[tokio::test]
async fn a_creation_outside_a_uniji_session_is_not_recorded() {
    assert_eq!(
        recorded(&call(None, "gh pr create --fill", 0, URL)).await,
        NOTHING
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_claim_inside_a_session_is_that_sessions() {
    let daemon = Daemon::start().await;
    let row = daemon.session().await;
    let agent = row.uniji.agent_session_id.clone();
    let inside = move |name: &str| match name {
        "UNIJI_ADAPTER" => Some("stub".to_string()),
        "UNIJI_GENERATION" => Some("1".to_string()),
        "CLAUDE_CODE_SESSION_ID" => agent.clone(),
        _ => None,
    };
    let said = claim(&daemon.instance, pull_request(), &Which::Calling, &inside)
        .await
        .expect("claims");
    assert_eq!(said, format!("{} owns {URL}\n", row.id));
    assert_eq!(daemon.owner(&pull_request()), Some(row.id));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_claim_moves_an_owned_pull_request_and_names_who_had_it() {
    let daemon = Daemon::start().await;
    let (first, second) = (daemon.session().await, daemon.session().await);
    let mut said = String::new();
    for row in [&first, &second] {
        let which = Which::Id(row.id.clone());
        said = claim(&daemon.instance, pull_request(), &which, &outside)
            .await
            .expect("claims");
    }
    assert_eq!(
        said,
        format!("{} owns {URL}, which {} had\n", second.id, first.id)
    );
    let listed = list(&daemon.instance).await.expect("lists");
    assert_eq!(listed.lines().count(), 1, "{listed}");
    assert!(
        listed.starts_with(&format!("{URL}  {}", second.id)),
        "{listed}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn archiving_a_session_releases_what_it_owns() {
    let daemon = Daemon::start().await;
    let (archived, kept) = (daemon.session().await, daemon.session().await);
    let owners = owners(&daemon.instance);
    owners.claim(&archived.id, pull_request()).expect("claims");
    let other: PullRequest = "https://github.com/o/r/pull/8".parse().expect("reads");
    owners.claim(&kept.id, other.clone()).expect("claims");

    let marker: PullRequest = "https://github.com/o/r/pull/9".parse().expect("reads");
    owners
        .claim("stub:deleted", marker.clone())
        .expect("claims");
    let instance = daemon.instance.clone();
    tokio::spawn(async move { follow(&instance, None, LOOK).await });
    until(|| !owners.all().expect("reads").contains_key(&marker)).await;
    daemon.archive(&archived).await;
    until(|| daemon.owner(&pull_request()).is_none()).await;
    assert_eq!(owners.all().expect("reads").get(&other), Some(&kept.id));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_archived_while_nothing_followed_is_released_at_the_start() {
    let daemon = Daemon::start().await;
    let row = daemon.session().await;
    let owners = owners(&daemon.instance);
    owners.claim(&row.id, pull_request()).expect("claims");
    daemon.archive(&row).await;
    assert_eq!(daemon.owner(&pull_request()), Some(row.id));

    let instance = daemon.instance.clone();
    tokio::spawn(async move { follow(&instance, None, LOOK).await });
    until(|| daemon.owner(&pull_request()).is_none()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_archived_session_cannot_claim() {
    let daemon = Daemon::start().await;
    let row = daemon.session().await;
    daemon.archive(&row).await;
    let refused = claim(
        &daemon.instance,
        pull_request(),
        &Which::Id(row.id),
        &outside,
    )
    .await
    .expect_err("refused");
    assert!(refused.to_string().contains("is archived"), "{refused}");
    assert_eq!(daemon.owner(&pull_request()), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_creation_recorded_after_its_session_was_archived_is_released() {
    let daemon = Daemon::start().await;
    let row = daemon.session().await;
    daemon.archive(&row).await;
    let late = call(Some(&row.id), "gh pr create --fill", 0, URL);
    record(&daemon.instance, &late.to_string())
        .await
        .expect("records");
    assert_eq!(daemon.owner(&pull_request()), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_owned_pull_request_survives_a_daemon_restart() {
    let daemon = Daemon::start().await;
    let row = daemon.session().await;
    let opened = call(Some(&row.id), "gh pr create --fill", 0, URL);
    record(&daemon.instance, &opened.to_string())
        .await
        .expect("records");

    let daemon = daemon.restarted().await;
    let listed = list(&daemon.instance).await.expect("lists");
    assert!(
        listed.starts_with(&format!("{URL}  {}", row.id)),
        "{listed}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_title_on_several_lines_keeps_to_one_row() {
    let daemon = Daemon::start().await;
    let row = daemon.session().await;
    let which = Which::Id(row.id.clone());
    session::rename(&daemon.instance.socket(), &which, &outside, "one\ntwo")
        .await
        .expect("renames");
    owners(&daemon.instance)
        .claim(&row.id, pull_request())
        .expect("claims");
    let listed = list(&daemon.instance).await.expect("lists");
    assert_eq!(
        listed,
        format!("{URL}  {}  one two  [watched: checks, comments]\n", row.id)
    );
}
