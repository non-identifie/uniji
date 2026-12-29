//! A new session asked for in a new worktree.

use std::time::Duration;

use serde_json::{Value, json};
use uniji_orca::Hub;
use uniji_orca::testing::FakeOrca;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::{NewSessionRequest, NewWorktree, SessionInfo};
use uniji_server::backend::Backend as _;

use crate::common::{connected, eventually, rows, session_id, until};

const HEAD: &str = "8d3f1c0a9b2e4f6071829304a5b6c7d8e9f00112";

fn checkout(id: &str, path: &str, branch: &str, head: &str) -> Value {
    json!({"worktreeId": id, "workspaceKind": "git", "repoId": "r1", "repo": "app", "path": path,
        "branch": branch, "head": head, "isMainWorktree": path == "/repo"})
}

fn main_checkout() -> Value {
    checkout("r1::/repo", "/repo", "refs/heads/main", HEAD)
}

async fn host(worktrees: Vec<Value>) -> FakeOrca {
    let fake = FakeOrca::start().await;
    fake.list_rows(json!([]));
    fake.workspaces(worktrees);
    fake.repos(vec![json!({"id": "r1", "path": "/repo", "kind": "git"})]);
    fake.folder("/repo/src", listing("/repo/src", false));
    fake
}

fn listing(path: &str, git: bool) -> Value {
    json!({"resolvedPath": path, "isGitRepo": git, "entries": []})
}

async fn ask(hub: &Hub, cwd: &str) -> Result<Value, RpcError> {
    hub.new_session(
        NewSessionRequest {
            cwd: Some(cwd.into()),
            ..NewSessionRequest::default()
        }
        .with_worktree(NewWorktree {}),
    )
    .await
}

async fn row(hub: &Hub, id: &str) -> SessionInfo {
    let listed = eventually(
        async || rows(hub).await,
        |listed| listed.iter().any(|row| row.id == id),
    )
    .await;
    listed.into_iter().find(|row| row.id == id).unwrap()
}

fn detail(refused: &RpcError) -> &str {
    let detail = refused
        .data
        .as_ref()
        .and_then(|data| data["detail"].as_str());
    detail.expect("a detail")
}

fn status(id: &str, workspace: &str) -> Value {
    json!({"type": "status", "session": {"sessionId": id, "agent": "claude",
        "workspaceId": workspace, "status": null, "latestPrompt": "", "updatedAt": 2}})
}

#[tokio::test]
async fn a_session_asked_for_a_worktree_is_created_in_it_with_its_branch_and_repository() {
    let fake = host(vec![main_checkout()]).await;
    let hub = connected(&fake).await;

    let created = ask(&hub, "/repo/src").await.expect("created");

    let [cut] = fake.requests("worktree.create").try_into().unwrap();
    let name = cut["name"].as_str().expect("a name").to_string();
    assert!(name.starts_with("uniji-"), "{name}");
    assert_eq!(cut["repo"], "id:r1");
    assert_eq!(cut["baseBranch"], "refs/heads/main");
    let [create] = fake.requests("agentSession.create").try_into().unwrap();
    assert_eq!(create["worktree"], format!("path:/worktrees/{name}"));

    let id = created["sessionId"].as_str().expect("an id");
    fake.send_status(&status(id, &format!("r1::/worktrees/{name}")));
    let row = row(&hub, id).await;
    assert_eq!(row.cwd, Some(format!("/worktrees/{name}").into()));
    assert_eq!(
        serde_json::to_value(row.uniji.checkout).unwrap(),
        json!({"isGit": true, "repo": "app", "branch": name, "worktree": "managed",
            "mainCheckout": "/repo"})
    );
    let other = session_id();
    fake.send_status(&status(&other, &format!("r1::/worktrees/{name}")));
    assert_eq!(
        serde_json::to_value(self::row(&hub, &other).await.uniji.checkout).unwrap(),
        json!({"isGit": true, "repo": "app"})
    );
}

#[tokio::test]
async fn a_row_of_a_workspace_not_made_for_a_session_names_its_repository_alone() {
    let feature = checkout("r1::/feature", "/feature", "refs/heads/feature", HEAD);
    let fake = host(vec![main_checkout(), feature]).await;
    fake.list_rows(json!([status(&session_id(), "r1::/feature")["session"]]));
    let hub = connected(&fake).await;

    let row = row(&hub, &session_id()).await;

    assert_eq!(
        serde_json::to_value(row.uniji.checkout).unwrap(),
        json!({"isGit": true, "repo": "app"})
    );
}

#[tokio::test]
async fn a_checkout_orca_does_not_list_is_not_cut_from_the_one_around_it() {
    let fake = host(vec![main_checkout()]).await;
    fake.folder("/repo/hidden/src", listing("/repo/hidden/src", false));
    fake.folder("/repo/hidden", listing("/repo/hidden", true));
    let hub = connected(&fake).await;

    let refused = ask(&hub, "/repo/hidden/src").await.expect_err("refused");

    assert_eq!(refused.reason(), Some("worktreeFailed"), "{refused:?}");
    assert!(refused.message.contains("/repo/hidden "), "{refused:?}");
    assert_eq!(fake.requests("worktree.create"), [] as [Value; 0]);
}

#[tokio::test]
async fn a_worktree_is_made_for_the_agent_its_chat_runs_on() {
    let fake = host(vec![main_checkout()]).await;
    fake.agents(
        &["claude", "codex"],
        json!({"agents": ["claude", "codex"], "settings": {"defaultTuiAgent": "claude"}}),
    );
    let hub = connected(&fake).await;
    let request = NewSessionRequest {
        cwd: Some("/repo".into()),
        ..NewSessionRequest::default()
    }
    .with_worktree(NewWorktree {})
    .with_adapter(Some("codex".to_string()));

    hub.new_session(request).await.expect("creates");

    assert_eq!(
        fake.requests("worktree.create")[0]["createdWithAgent"],
        "codex"
    );
    assert_eq!(fake.requests("agentSession.create")[0]["agent"], "codex");
}

#[tokio::test]
async fn an_agent_the_host_does_not_offer_makes_no_worktree() {
    let fake = host(vec![main_checkout()]).await;
    let hub = connected(&fake).await;
    let request = NewSessionRequest {
        cwd: Some("/repo".into()),
        ..NewSessionRequest::default()
    }
    .with_worktree(NewWorktree {})
    .with_adapter(Some("nobody".to_string()));

    let refused = hub.new_session(request).await.expect_err("refused");

    assert_eq!(refused.reason(), Some("unknownAgent"), "{refused:?}");
    assert_eq!(fake.requests("worktree.create"), [] as [Value; 0]);
}

#[tokio::test]
async fn a_detached_checkout_is_cut_from_its_head() {
    let detached = checkout("r1::/detached", "/detached", "", HEAD);
    let fake = host(vec![main_checkout(), detached]).await;
    let hub = connected(&fake).await;

    ask(&hub, "/detached").await.expect("created");

    let [cut] = fake.requests("worktree.create").try_into().unwrap();
    assert_eq!(cut["baseBranch"], HEAD);
}

#[tokio::test]
async fn a_folder_no_worktree_can_be_cut_from_is_refused_saying_why() {
    let unborn = "0000000000000000000000000000000000000000";
    let group = json!({"worktreeId": "folder:f1", "workspaceKind": "folder-workspace",
        "path": "/group"});
    let mut plain = checkout("r2::/plain", "/plain", "", "");
    let unread = checkout("r1::/unread", "/unread", "refs/heads/main", "");
    plain["repoId"] = "r2".into();
    let fake = host(vec![
        main_checkout(),
        group,
        plain,
        unread,
        checkout("r1::/unborn", "/unborn", "refs/heads/main", unborn),
    ])
    .await;
    fake.repos(vec![
        json!({"id": "r1", "path": "/repo", "kind": "git"}),
        json!({"id": "r2", "path": "/plain", "kind": "folder"}),
    ]);
    let hub = connected(&fake).await;

    for (cwd, reason) in [
        ("/group", "notARepository"),
        ("/plain", "notARepository"),
        ("/unborn", "noCommits"),
        ("/unread", "worktreeFailed"),
        ("/elsewhere", "worktreeFailed"),
        ("/repo/../elsewhere", "worktreeFailed"),
        ("/elsewhere/../repo", "worktreeFailed"),
    ] {
        let refused = ask(&hub, cwd).await.expect_err(cwd);
        assert_eq!(refused.reason(), Some(reason), "{cwd}: {refused:?}");
    }
    assert_eq!(fake.requests("worktree.create"), [] as [Value; 0]);
    assert_eq!(fake.requests("agentSession.create"), [] as [Value; 0]);
}

#[tokio::test]
async fn a_name_orca_refuses_starts_no_chat() {
    let fake = host(vec![main_checkout()]).await;
    let said = "Branch \"uniji-1\" already exists locally. Pick a different worktree name.";
    fake.refuse_worktrees(said);
    let hub = connected(&fake).await;

    let refused = ask(&hub, "/repo").await.expect_err("refused");

    assert_eq!(refused.reason(), Some("worktreeFailed"), "{refused:?}");
    assert!(refused.message.contains(said), "{refused:?}");
    assert_eq!(fake.requests("agentSession.create"), [] as [Value; 0]);
}

#[tokio::test]
async fn a_chat_that_fails_after_its_worktree_was_made_names_the_worktree() {
    let fake = host(vec![main_checkout()]).await;
    fake.refuse_creates();
    let hub = connected(&fake).await;

    let refused = ask(&hub, "/repo").await.expect_err("refused");

    let [cut] = fake.requests("worktree.create").try_into().unwrap();
    let name = cut["name"].as_str().expect("a name");
    assert_eq!(refused.reason(), Some("agentFailed"), "{refused:?}");
    assert!(
        refused.message.contains("could not be started"),
        "{refused:?}"
    );
    assert!(
        detail(&refused).ends_with(&format!(
            "The worktree at /worktrees/{name} was made and is left for Orca to manage."
        )),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_worktree_whose_answer_was_lost_is_named_as_possibly_made() {
    let fake = host(vec![main_checkout()]).await;
    fake.never_answer("worktree.create");
    let hub = connected(&fake).await;

    let asked = ask(&hub, "/repo");
    let dropped = async {
        until(|| !fake.requests("worktree.create").is_empty()).await;
        fake.drop_connections();
    };
    let both = async { tokio::join!(asked, dropped) };
    let (refused, ()) = tokio::time::timeout(Duration::from_secs(5), both)
        .await
        .expect("asked Orca for a worktree");
    let refused = refused.expect_err("refused");

    let [cut] = fake.requests("worktree.create").try_into().unwrap();
    let name = cut["name"].as_str().expect("a name");
    assert_eq!(refused.reason(), Some("worktreeFailed"), "{refused:?}");
    assert!(detail(&refused).contains(name), "{refused:?}");
    assert_eq!(fake.requests("agentSession.create"), [] as [Value; 0]);
}
