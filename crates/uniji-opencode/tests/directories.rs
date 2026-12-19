//! `_sh.uniji/directory/list`: the projects of `GET /api/project` as the roots, `GET /api/fs/list` as a root's contents.

use std::path::{Path, PathBuf};
use uniji_protocol::initialize::AgentCapabilitiesExt;

use serde_json::json;
use uniji_opencode::Hub;
use uniji_opencode::testing::FakeOpenCode;
use uniji_protocol::directory::{DirectoryListing, ListDirectoryRequest};
use uniji_protocol::envelope::error_code;
use uniji_server::features::Advertises;

use crate::common::connected;

fn listing(directory: Option<&str>) -> ListDirectoryRequest {
    ListDirectoryRequest {
        agent: None,
        path: directory.map(PathBuf::from),
    }
}

async fn listed(hub: &Hub, directory: Option<&str>) -> DirectoryListing {
    let reply = hub
        .list_directory(listing(directory))
        .await
        .expect("listed");
    serde_json::from_value(reply).expect("a listing")
}

fn names(listed: &DirectoryListing) -> Vec<&str> {
    listed
        .entries
        .iter()
        .map(|entry| entry.name.as_str())
        .collect()
}

fn two_projects(fake: &FakeOpenCode) {
    fake.set_projects(vec![
        json!({"id": "prj_1", "canonical": "/work/app", "vcs": "git", "time": {}, "sandboxes": []}),
        json!({"id": "prj_2", "canonical": "/srv/site", "time": {}, "sandboxes": []}),
    ]);
    fake.set_directory(
        "/work/app",
        vec![
            json!({"path": "src", "type": "directory"}),
            json!({"path": ".env", "type": "file"}),
            json!({"path": "docs", "type": "directory"}),
            json!({"path": "README.md", "type": "file"}),
        ],
    );
    fake.set_directory(
        "/work/app/src",
        vec![json!({"path": "main.rs", "type": "file"})],
    );
    fake.set_directory("/srv/site", Vec::new());
}

#[tokio::test]
async fn the_translator_advertises_directories() {
    let (_fake, hub) = connected().await;

    let capabilities = Advertises::capabilities(hub.as_ref())
        .await
        .expect("capabilities");

    assert!(capabilities.directories(), "{capabilities:?}");
}

#[tokio::test]
async fn no_home_is_advertised_since_no_route_names_one() {
    let (fake, hub) = connected().await;
    two_projects(&fake);

    let capabilities = Advertises::capabilities(hub.as_ref())
        .await
        .expect("capabilities");

    assert_eq!(capabilities.home(), None);
}

#[tokio::test]
async fn a_bare_call_against_two_projects_answers_with_the_roots() {
    let (fake, hub) = connected().await;
    two_projects(&fake);

    let screen = listed(&hub, None).await;

    assert_eq!(screen.path, None);
    assert_eq!(screen.parent, None);
    assert_eq!(names(&screen), ["/work/app", "/srv/site"]);
    assert!(screen.entries.iter().all(|entry| entry.browsable));
    assert_eq!(screen.entries[1].path, Path::new("/srv/site"));
}

#[tokio::test]
async fn a_bare_call_against_one_project_answers_with_its_contents() {
    let (fake, hub) = connected().await;
    two_projects(&fake);
    fake.set_projects(vec![
        json!({"id": "prj_1", "canonical": "/work/app", "vcs": "git", "time": {}, "sandboxes": []}),
    ]);

    let screen = listed(&hub, None).await;

    assert_eq!(screen.path.as_deref(), Some(Path::new("/work/app")));
    assert_eq!(screen.parent, None);
    assert_eq!(names(&screen), ["docs", "src", ".env", "README.md"]);
}

#[tokio::test]
async fn a_bare_call_against_one_unlistable_project_falls_back_to_the_root_set() {
    let (fake, hub) = connected().await;
    fake.set_projects(vec![
        json!({"id": "prj_1", "canonical": "/gone", "time": {}, "sandboxes": []}),
    ]);

    let screen = listed(&hub, None).await;

    assert_eq!(screen.path, None);
    assert_eq!(names(&screen), ["/gone"]);
}

#[tokio::test]
async fn a_bare_call_against_no_project_answers_an_empty_root_set() {
    let (_fake, hub) = connected().await;

    let screen = listed(&hub, None).await;

    assert_eq!(screen.path, None);
    assert_eq!(names(&screen), Vec::<&str>::new());
}

#[tokio::test]
async fn a_path_lists_its_children_directories_first_and_each_openable_by_its_own_path() {
    let (fake, hub) = connected().await;
    two_projects(&fake);

    let top = listed(&hub, Some("/work/app")).await;
    let src = top
        .entries
        .iter()
        .find(|entry| entry.name == "src")
        .expect("src");
    let below = listed(&hub, Some(src.path.to_str().expect("utf-8"))).await;

    assert_eq!(names(&top), ["docs", "src", ".env", "README.md"]);
    assert_eq!(
        top.entries
            .iter()
            .map(|entry| entry.browsable)
            .collect::<Vec<_>>(),
        [true, true, false, false]
    );
    assert_eq!(below.path.as_deref(), Some(Path::new("/work/app/src")));
    assert_eq!(names(&below), ["main.rs"]);
}

#[tokio::test]
async fn up_stops_at_the_top_of_a_project() {
    let (fake, hub) = connected().await;
    two_projects(&fake);

    let top = listed(&hub, Some("/work/app")).await;
    let below = listed(&hub, Some("/work/app/src")).await;

    assert_eq!(top.parent, None);
    assert_eq!(below.parent.as_deref(), Some(Path::new("/work/app")));
}

#[tokio::test]
async fn is_git_is_sent_only_where_the_project_says_git() {
    let (fake, hub) = connected().await;
    two_projects(&fake);

    assert_eq!(listed(&hub, Some("/work/app/src")).await.is_git, Some(true));
    assert_eq!(listed(&hub, Some("/srv/site")).await.is_git, None);
    assert_eq!(listed(&hub, None).await.is_git, None);
}

#[tokio::test]
async fn a_git_projects_root_row_is_a_repository_root_and_another_projects_is_unknown() {
    let (fake, hub) = connected().await;
    two_projects(&fake);

    let screen = listed(&hub, None).await;

    assert_eq!(
        screen
            .entries
            .iter()
            .map(|entry| (entry.name.as_str(), entry.is_repo_root))
            .collect::<Vec<_>>(),
        [("/work/app", Some(true)), ("/srv/site", None)]
    );
}

#[tokio::test]
async fn the_listing_asks_opencode_for_the_directory_as_its_location() {
    let (fake, hub) = connected().await;
    two_projects(&fake);

    listed(&hub, Some("/work/app/src")).await;

    assert!(
        fake.targets()
            .contains(&"/api/fs/list?location%5Bdirectory%5D=%2Fwork%2Fapp%2Fsrc".to_string()),
        "{:?}",
        fake.targets()
    );
}

#[tokio::test]
async fn every_path_that_cannot_be_listed_is_refused_alike_naming_what_was_sent() {
    let (fake, hub) = connected().await;
    two_projects(&fake);
    fake.set_directory("/etc", Vec::new());
    fake.set_directory("/work", Vec::new());

    for path in [
        "/etc",
        "/work",
        "/work/app-two",
        "/work/app/../../etc",
        "/work/app/missing",
    ] {
        let refused = hub
            .list_directory(listing(Some(path)))
            .await
            .expect_err("refused");

        assert_eq!(refused.code, error_code::PATH_NOT_BROWSABLE, "{path}");
        assert_eq!(
            refused.message,
            format!("not a browsable directory: {path}"),
            "{path}"
        );
        assert!(refused.data.is_none(), "{path}");
    }
}

#[tokio::test]
async fn a_path_outside_every_project_is_refused_before_opencode_is_asked_to_list_it() {
    let (fake, hub) = connected().await;
    two_projects(&fake);
    fake.set_directory("/etc", Vec::new());

    hub.list_directory(listing(Some("/etc")))
        .await
        .expect_err("refused");

    assert!(
        fake.targets()
            .iter()
            .all(|target| !target.starts_with("/api/fs/list")),
        "{:?}",
        fake.targets()
    );
}

#[tokio::test]
async fn a_relative_path_is_invalid_params_naming_it() {
    let (fake, hub) = connected().await;
    two_projects(&fake);

    let refused = hub
        .list_directory(listing(Some("work/app")))
        .await
        .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(refused.message, "path must be absolute: work/app");
}
