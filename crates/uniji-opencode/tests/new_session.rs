//! `session/new`: a session started from Uniji, and the default directory it advertises.

use std::path::PathBuf;
use std::time::Duration;
use uniji_protocol::initialize::AgentCapabilitiesExt;

use insta::assert_json_snapshot;
use serde_json::{Value, json};
use uniji_opencode::Hub;
use uniji_opencode::testing::FakeOpenCode;
use uniji_protocol::envelope::error_code;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::session::{
    ArchiveSessionRequest, ListSessionsRequest, ListSessionsResponse, NewSessionRequest,
    NewSessionResponse, NewWorktree, OpenSessionRequest, WorktreeKind,
};
use uniji_protocol::session_options::InitialSessionConfigOption;
use uniji_protocol::session_options::SessionConfigOptionValue;
use uniji_server::backend::Withdrawal;
use uniji_server::features::Advertises;
use uniji_server::snapshot::SnapshotHold;

use crate::common::{TOKEN, connected, login, snapshots};

async fn started(hub: &Hub, params: NewSessionRequest) -> NewSessionResponse {
    let reply = hub.new_session(params).await.expect("started");
    serde_json::from_value(reply).expect("a created session")
}

fn in_directory(cwd: &str) -> NewSessionRequest {
    NewSessionRequest {
        cwd: Some(PathBuf::from(cwd)),
        ..NewSessionRequest::default()
    }
}

#[tokio::test]
async fn a_session_with_a_cwd_is_created_in_that_directory() {
    let (fake, hub) = connected().await;

    let created = started(&hub, in_directory("/Users/demo/Code/app")).await;

    assert_eq!(created.session_id.to_string(), "ses_new_1");
    assert_eq!(
        fake.creates(),
        [json!({"location": {"directory": "/Users/demo/Code/app"}})]
    );
}

#[tokio::test]
async fn a_session_without_a_cwd_leaves_the_location_to_the_server() {
    let (fake, hub) = connected().await;

    started(&hub, NewSessionRequest::default()).await;

    assert_eq!(fake.creates(), [json!({})]);
}

#[tokio::test]
async fn a_relative_cwd_is_refused_before_anything_is_created() {
    let (fake, hub) = connected().await;

    let refused = hub
        .new_session(in_directory("Code/app"))
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(refused.reason(), Some("cwdUnavailable"));
    assert_eq!(fake.creates(), Vec::<Value>::new());
}

fn in_worktree(cwd: Option<&str>) -> NewSessionRequest {
    NewSessionRequest {
        cwd: cwd.map(PathBuf::from),
        ..NewSessionRequest::default()
    }
    .with_worktree(NewWorktree {})
}

fn app_project(fake: &FakeOpenCode, vcs: Option<&str>) {
    for directory in ["/Users/demo/Code/app", "/Users/demo/Code/app/src"] {
        fake.set_directory(directory, Vec::new());
    }
    let mut project = json!({"id": "prj_1", "canonical": "/Users/demo/Code/app"});
    if let Some(vcs) = vcs {
        project["vcs"] = json!(vcs);
    }
    fake.set_projects(vec![project]);
}

#[tokio::test]
async fn a_worktree_session_runs_in_a_worktree_cut_from_the_project_holding_the_cwd() {
    let (fake, hub) = connected().await;
    app_project(&fake, Some("git"));

    let created = started(&hub, in_worktree(Some("/Users/demo/Code/app/src"))).await;

    assert_eq!(created.session_id.to_string(), "ses_new_1");
    assert_eq!(fake.worktrees(), [json!({"projectID": "prj_1"})]);
    assert_eq!(
        fake.creates(),
        [json!({"location": {"directory": "/data/worktree/prj_1/wt_1"}})]
    );
}

#[tokio::test]
async fn a_worktree_session_reads_managed_in_its_summary() {
    let (fake, hub) = connected().await;
    app_project(&fake, Some("git"));
    let created = started(&hub, in_worktree(Some("/Users/demo/Code/app"))).await;

    let listed: ListSessionsResponse = serde_json::from_value(
        hub.list_sessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        )
        .await
        .expect("listed"),
    )
    .expect("sessions");
    let checkout = listed
        .sessions
        .iter()
        .find(|session| session.id == *created.session_id.0)
        .and_then(|session| session.uniji.checkout.as_deref())
        .expect("the new session has a checkout");

    assert!(checkout.is_git);
    assert_eq!(checkout.worktree, Some(WorktreeKind::Managed));
    assert_eq!(
        checkout.main_checkout.as_deref(),
        Some("/Users/demo/Code/app")
    );
    assert_eq!(checkout.branch, None);
}

async fn checkout_of(hub: &Hub, id: &str) -> Option<uniji_protocol::session::Checkout> {
    let listed: ListSessionsResponse = serde_json::from_value(
        hub.list_sessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        )
        .await
        .expect("listed"),
    )
    .expect("sessions");
    listed
        .sessions
        .into_iter()
        .find(|session| session.id == id)
        .and_then(|session| session.uniji.checkout.map(|checkout| *checkout))
}

#[tokio::test]
async fn archiving_a_worktree_session_asks_opencode_to_remove_the_worktree_without_force() {
    let (fake, hub) = connected().await;
    app_project(&fake, Some("git"));
    let created = started(&hub, in_worktree(Some("/Users/demo/Code/app"))).await;

    hub.archive(ArchiveSessionRequest::new(created.session_id.clone()))
        .await
        .expect("archived");

    assert_eq!(
        fake.removals(),
        [json!({"projectID": "prj_1", "directory": "/data/worktree/prj_1/wt_1"})]
    );
    assert_eq!(checkout_of(&hub, &created.session_id.0).await, None);
}

#[tokio::test]
async fn a_worktree_opencode_refuses_to_remove_is_kept_and_reported_on_the_session() {
    let (fake, hub) = connected().await;
    app_project(&fake, Some("git"));
    let created = started(&hub, in_worktree(Some("/Users/demo/Code/app"))).await;
    fake.refuse_removals("worktree has uncommitted changes");

    hub.archive(ArchiveSessionRequest::new(created.session_id.clone()))
        .await
        .expect("archived");

    let checkout = checkout_of(&hub, &created.session_id.0)
        .await
        .expect("the worktree is still listed");
    assert_eq!(checkout.worktree, Some(WorktreeKind::Managed));
    assert!(
        checkout
            .kept
            .as_deref()
            .is_some_and(|kept| kept.starts_with("OpenCode refused to remove it")),
        "kept reads {:?}",
        checkout.kept
    );
}

#[tokio::test]
async fn a_worktree_another_live_session_shares_is_kept_until_the_last_one_is_archived() {
    let (fake, hub) = connected().await;
    app_project(&fake, Some("git"));
    let first = started(&hub, in_worktree(Some("/Users/demo/Code/app"))).await;
    let second = started(&hub, in_directory("/data/worktree/prj_1/wt_1")).await;
    hub.list_sessions(
        ListSessionsRequest::default()
            .archived(uniji_protocol::session::SessionArchiveFilter::Include),
    )
    .await
    .expect("listed");

    hub.archive(ArchiveSessionRequest::new(first.session_id.clone()))
        .await
        .expect("archived");

    assert_eq!(fake.removals(), Vec::<Value>::new());
    assert_eq!(
        checkout_of(&hub, &first.session_id.0)
            .await
            .and_then(|checkout| checkout.kept)
            .as_deref(),
        Some("another session still works in it")
    );

    assert_eq!(
        checkout_of(&hub, &second.session_id.0)
            .await
            .and_then(|checkout| checkout.kept),
        None,
        "a live session's tree is not held"
    );

    hub.archive(ArchiveSessionRequest::new(second.session_id))
        .await
        .expect("archived");

    assert_eq!(
        fake.removals(),
        [json!({"projectID": "prj_1", "directory": "/data/worktree/prj_1/wt_1"})]
    );
}

#[tokio::test]
async fn archiving_a_session_outside_any_cut_worktree_removes_nothing() {
    let (fake, hub) = connected().await;
    app_project(&fake, Some("git"));
    started(&hub, in_worktree(Some("/Users/demo/Code/app"))).await;
    let plain = started(&hub, in_directory("/Users/demo/Code/app")).await;

    hub.archive(ArchiveSessionRequest::new(plain.session_id))
        .await
        .expect("archived");

    assert_eq!(fake.removals(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_worktree_cut_for_a_model_its_location_never_lists_is_removed() {
    let (fake, hub) = connected().await;
    hub.set_starting_wait(Duration::from_millis(50));
    app_project(&fake, Some("git"));
    let mut params = in_worktree(Some("/Users/demo/Code/app"));
    params.config_options = vec![InitialSessionConfigOption::new(
        "model",
        SessionConfigOptionValue::Id {
            value: "anthropic:nope".into(),
        },
    )];

    let refused = hub.new_session(params).await.expect_err("refused");

    assert_eq!(refused.reason(), Some("optionRefused"));
    assert_eq!(fake.creates(), Vec::<Value>::new());
    assert_eq!(
        fake.removals(),
        [json!({"projectID": "prj_1", "directory": "/data/worktree/prj_1/wt_1", "force": true})]
    );
}

#[tokio::test]
async fn a_worktree_is_refused_before_anything_is_created_when_no_project_holds_the_cwd() {
    let (fake, hub) = connected().await;
    app_project(&fake, Some("git"));

    for params in [
        in_worktree(Some("/Users/demo/Code/other")),
        in_worktree(Some("Code/app")),
        in_worktree(None),
    ] {
        let refused = hub.new_session(params).await.expect_err("refused");

        assert_eq!(refused.code, error_code::INVALID_PARAMS);
    }
    assert_eq!(fake.worktrees(), Vec::<Value>::new());
    assert_eq!(fake.creates(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_cwd_that_is_not_a_directory_gets_no_worktree() {
    let (fake, hub) = connected().await;
    app_project(&fake, Some("git"));

    let refused = hub
        .new_session(in_worktree(Some("/Users/demo/Code/app/missing")))
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(fake.worktrees(), Vec::<Value>::new());
    assert_eq!(fake.creates(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_worktree_is_removed_when_its_session_cannot_be_created() {
    let (fake, hub) = connected().await;
    app_project(&fake, Some("git"));
    fake.fail_creates();

    hub.new_session(in_worktree(Some("/Users/demo/Code/app")))
        .await
        .expect_err("not created");

    let _snapshots = snapshots().bind_to_scope();
    assert_json_snapshot!(fake.removals());
}

#[tokio::test]
async fn a_worktree_of_a_project_outside_git_is_refused() {
    let (fake, hub) = connected().await;
    app_project(&fake, None);

    let refused = hub
        .new_session(in_worktree(Some("/Users/demo/Code/app")))
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(refused.reason(), Some("notARepository"));
    assert_eq!(fake.worktrees(), Vec::<Value>::new());
    assert_eq!(fake.creates(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_worktree_of_a_repository_opencode_learns_of_by_listing_it_is_cut() {
    let (fake, hub) = connected().await;
    fake.set_directory("/Users/demo/Code/new", Vec::new());
    fake.learn_project(
        "/Users/demo/Code/new",
        json!({"id": "prj_2", "canonical": "/Users/demo/Code/new", "vcs": "git"}),
    );

    started(&hub, in_worktree(Some("/Users/demo/Code/new"))).await;

    assert_eq!(fake.worktrees(), [json!({"projectID": "prj_2"})]);
}

#[tokio::test]
async fn a_worktree_where_opencode_knows_no_project_is_not_called_outside_git() {
    let (fake, hub) = connected().await;
    fake.set_directory("/Users/demo/Code/link", Vec::new());

    let refused = hub
        .new_session(in_worktree(Some("/Users/demo/Code/link")))
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(refused.reason(), Some("worktreeFailed"));
    assert_eq!(fake.worktrees(), Vec::<Value>::new());
    assert_eq!(fake.creates(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_worktree_of_a_missing_directory_is_refused_before_anything_is_cut() {
    let (fake, hub) = connected().await;

    let refused = hub
        .new_session(in_worktree(Some("/Users/demo/Code/missing")))
        .await
        .expect_err("refused");

    assert_eq!(refused.reason(), Some("cwdUnavailable"));
    assert_eq!(fake.worktrees(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_worktree_the_server_cannot_cut_creates_no_session() {
    for (said, reason) in [
        ("fatal: invalid reference: HEAD", "noCommits"),
        ("fatal: not a valid object name: 'HEAD'", "noCommits"),
        ("fatal: could not create directory", "worktreeFailed"),
    ] {
        let (fake, hub) = connected().await;
        app_project(&fake, Some("git"));
        fake.refuse_worktrees(said);

        let refused = hub
            .new_session(in_worktree(Some("/Users/demo/Code/app")))
            .await
            .expect_err("refused");

        assert_eq!(refused.code, error_code::INVALID_PARAMS);
        assert_eq!(refused.reason(), Some(reason), "{said}");
        assert_eq!(fake.creates(), Vec::<Value>::new());
    }
}

#[tokio::test]
async fn the_new_session_is_listed_opened_and_takes_a_first_prompt_without_a_reconnect() {
    let (fake, hub) = connected().await;
    let created = started(&hub, in_directory("/Users/demo/Code/app")).await;
    let id = created.session_id.to_string();

    let listed: ListSessionsResponse = serde_json::from_value(
        hub.list_sessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        )
        .await
        .expect("listed"),
    )
    .expect("sessions");
    let row = listed
        .sessions
        .iter()
        .find(|session| session.id == id)
        .expect("the new session is listed");
    assert_eq!(
        row.cwd.as_deref(),
        Some(std::path::Path::new("/Users/demo/Code/app"))
    );

    let opened: Value = hub
        .open_session(
            OpenSessionRequest {
                session_id: id.clone(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opened");
    assert_eq!(opened["sessionId"], id);

    hub.prompt(
        PromptRequest::text(id.as_str(), "hello"),
        Withdrawal::never(),
    )
    .await
    .expect("prompted");
    let prompts = fake.prompts();
    assert_eq!(prompts.len(), 1);
    assert_eq!(prompts[0].0, id);
    assert_eq!(prompts[0].1["text"], "hello");
    assert_eq!(fake.event_streams(), 1);
}

async fn advertised(fake: &FakeOpenCode) -> Option<String> {
    let hub = Hub::connect(login(fake, TOKEN)).await.expect("connects");
    let capabilities = Advertises::capabilities(hub.as_ref())
        .await
        .expect("capabilities");
    capabilities.default_cwd()
}

#[tokio::test]
async fn the_servers_own_location_is_advertised_as_the_default_cwd() {
    let (fake, _hub) = connected().await;
    fake.set_location(Some("/srv/work"));

    assert_eq!(advertised(&fake).await.as_deref(), Some("/srv/work"));
}

#[tokio::test]
async fn no_location_leaves_the_default_cwd_out() {
    let (fake, _hub) = connected().await;
    fake.set_location(None);

    assert_eq!(advertised(&fake).await, None);
}

#[tokio::test]
async fn a_relative_location_leaves_the_default_cwd_out() {
    let (fake, _hub) = connected().await;
    fake.set_location(Some("work"));

    assert_eq!(advertised(&fake).await, None);
}
