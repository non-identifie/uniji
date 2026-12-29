//! Browsing the host, the default directory, reads by path, and the links a message gains.

use std::path::PathBuf;

use serde_json::{Value, json};
use uniji_orca::Hub;
use uniji_orca::testing::FakeOrca;
use uniji_protocol::directory::{DirectoryListing, ListDirectoryRequest};
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::prompt::CancelSessionNotification;
use uniji_protocol::session::NewSessionRequest;
use uniji_server::backend::Backend as _;
use uniji_server::file_links::host_media_id;
use uniji_server::upload::MAX_UPLOAD;

use crate::common::{
    PNG, PNG_BASE64, bodies, connected, eventually, fetch, message, opened, session_id, turn, until,
};

fn workspace(id: &str, path: &str) -> Value {
    json!({"worktreeId": id, "workspaceKind": "git", "repo": "app", "path": path})
}

/// A host with one workspace at `/w`, which holds the recorded chat.
async fn with_workspace() -> FakeOrca {
    let fake = FakeOrca::start().await;
    fake.list_rows(json!([chat(&session_id(), "w1", 1)]));
    fake.workspaces(vec![workspace("w1", "/w")]);
    fake
}

fn chat(id: &str, workspace: &str, updated_at: u64) -> Value {
    json!({"sessionId": id, "agent": "claude", "workspaceId": workspace, "status": null,
        "latestPrompt": "", "updatedAt": updated_at})
}

async fn listed(hub: &Hub, path: Option<&str>) -> Result<DirectoryListing, RpcError> {
    let request = ListDirectoryRequest {
        path: path.map(PathBuf::from),
        agent: None,
    };
    let reply = hub.list_directory(request).await?;
    Ok(serde_json::from_value(reply).expect("a listing"))
}

fn home_answer() -> Value {
    json!({"resolvedPath": "/home/demo", "pathFlavor": "posix", "isGitRepo": false, "entries": [
        {"name": "notes.md", "isDirectory": false, "isSymlink": false},
        {"name": "app", "isDirectory": true, "isSymlink": false, "isGitRepo": true},
        {"name": "Zeta", "isDirectory": true, "isSymlink": false},
    ]})
}

#[tokio::test]
async fn a_folder_is_listed_with_its_repositories_marked() {
    let fake = FakeOrca::start().await;
    fake.folder("", home_answer());
    fake.folder(
        "/home/demo/app",
        json!({"resolvedPath": "/home/demo/app", "isGitRepo": true, "entries": []}),
    );
    let hub = connected(&fake).await;

    let home = listed(&hub, None).await.expect("listed");

    assert_eq!(home.path, Some("/home/demo".into()));
    assert_eq!(home.parent, Some("/home".into()));
    assert_eq!(home.is_git, None);
    let rows: Vec<_> = home
        .entries
        .iter()
        .map(|row| (row.name.as_str(), row.browsable, row.is_repo_root))
        .collect();
    assert_eq!(
        rows,
        [
            ("Zeta", true, Some(false)),
            ("app", true, Some(true)),
            ("notes.md", false, None),
        ]
    );
    assert_eq!(home.entries[1].path, PathBuf::from("/home/demo/app"));
    let app = listed(&hub, Some("/home/demo/app")).await.expect("listed");
    assert_eq!(app.is_git, Some(true));
    let asked = fake.requests("files.browseServerDir");
    assert_eq!(asked.last().unwrap()["markGitRepos"], true);
}

#[tokio::test]
async fn a_listing_orca_refuses_is_not_browsable_and_the_home_screen_never_fails() {
    let fake = FakeOrca::start().await;
    fake.folder("", json!({"nothing": true}));
    let hub = connected(&fake).await;

    let refused = listed(&hub, Some("/nope")).await.expect_err("refused");
    assert_eq!(refused.code, error_code::PATH_NOT_BROWSABLE);
    let relative = listed(&hub, Some("work")).await.expect_err("refused");
    assert_eq!(relative.reason(), Some("notAbsolute"));
    assert_eq!(
        listed(&hub, None).await.expect("never fails"),
        DirectoryListing::default()
    );
}

#[tokio::test]
async fn the_home_is_read_once_at_connect() {
    let fake = FakeOrca::start().await;
    fake.without_a_chat();
    fake.folder("", home_answer());

    let hub = connected(&fake).await;

    assert_eq!(hub.home(), Some("/home/demo"));
    assert_eq!(hub.home(), Some("/home/demo"));
    assert_eq!(fake.requests("files.browseServerDir").len(), 1);
    assert_eq!(hub.default_cwd(), None, "no chat names a workspace");
}

#[tokio::test]
async fn the_default_directory_is_the_latest_chats_workspace() {
    let fake = FakeOrca::start().await;
    fake.list_rows(json!([
        chat("older", "w1", 1),
        chat("newer", "w2", 3),
        chat("unplaced", "gone", 9),
    ]));
    fake.workspaces(vec![workspace("w1", "/w/one"), workspace("w2", "/w/two")]);

    let hub = connected(&fake).await;

    assert_eq!(hub.default_cwd().as_deref(), Some("/w/two"));
}

#[tokio::test]
async fn a_new_session_naming_no_folder_runs_in_the_default_directory() {
    let fake = with_workspace().await;
    let hub = connected(&fake).await;
    let request: NewSessionRequest = serde_json::from_value(json!({"mcpServers": []})).unwrap();

    hub.new_session(request).await.expect("created");

    let [create] = fake.requests("agentSession.create").try_into().unwrap();
    assert_eq!(create["worktree"], "path:/w");
}

#[tokio::test]
async fn a_new_session_in_a_folder_workspace_names_it_by_id() {
    let fake = with_workspace().await;
    let hub = connected(&fake).await;
    // Added in Orca after the translator read the workspaces.
    fake.workspaces(vec![
        workspace("w1", "/w"),
        json!({"worktreeId": "folder:f1", "workspaceKind": "folder-workspace", "path": "/group"}),
    ]);
    let request: NewSessionRequest =
        serde_json::from_value(json!({"cwd": "/group", "mcpServers": []})).unwrap();

    hub.new_session(request).await.expect("created");

    let [create] = fake.requests("agentSession.create").try_into().unwrap();
    assert_eq!(create["worktree"], "id:folder:f1");
}

#[tokio::test]
async fn a_folder_orca_does_not_know_is_refused_saying_to_add_it() {
    let fake = with_workspace().await;
    fake.refuse_creates();
    let hub = connected(&fake).await;
    let create = async |cwd: &str| {
        let request: NewSessionRequest =
            serde_json::from_value(json!({"cwd": cwd, "mcpServers": []})).unwrap();
        hub.new_session(request).await.expect_err("refused")
    };

    let unknown = create("/elsewhere").await;
    assert_eq!(unknown.reason(), Some("cwdUnavailable"), "{unknown:?}");
    assert_eq!(
        unknown.message,
        "Orca knows no workspace at /elsewhere: add the folder in Orca, then start the chat"
    );
    let known = create("/w").await;
    assert_eq!(known.reason(), Some("agentFailed"), "{known:?}");
    assert!(known.message.contains("could not be started"), "{known:?}");
}

#[tokio::test]
async fn a_text_file_in_a_workspace_is_read_by_its_path() {
    let fake = with_workspace().await;
    let big = "line\n".repeat(120_000);
    fake.host_file("/w/a.md", b"see [b](sub/b.txt)\n");
    fake.host_file("/w/sub/b.txt", big.as_bytes());
    fake.host_file("/w/paper.txt", b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n");
    fake.host_file("/elsewhere/shot.png", PNG);
    fake.host_file("/elsewhere/secret.txt", b"secret");
    fake.host_file("/w/out.txt", b"secret");
    fake.deny_file("/w/out.txt");
    let hub = connected(&fake).await;

    let note = fetch(&hub, "uniji://file/w/a.md", None)
        .await
        .expect("read");
    assert_eq!(note["mimeType"], "text/markdown");
    assert_eq!(
        note["_meta"]["sh.uniji/resource"]["links"][0]["uri"],
        "uniji://file/w/sub/b.txt"
    );
    let long = fetch(&hub, "uniji://file/w/sub/b.txt", None)
        .await
        .expect("read in ranges");
    assert_eq!(long["blob"], data_encoding::BASE64.encode(big.as_bytes()));

    for refused in [
        "uniji://file/elsewhere/secret.txt",
        "uniji://file/w/../elsewhere/secret.txt",
        "uniji://file/w/out.txt",
        "uniji://file/w/paper.txt",
        "uniji://file/elsewhere/shot.png",
        "uniji://file/w/sub",
        "uniji://file/w/nope.txt",
        "uniji://file/w",
    ] {
        let error = fetch(&hub, refused, None).await.expect_err(refused);
        assert_eq!(
            error.code,
            error_code::RESOURCE_NOT_FOUND,
            "{refused}: {error:?}"
        );
    }
    let asked = fake.requests("files.stat");
    assert!(
        asked
            .iter()
            .all(|read| !read["relativePath"].as_str().unwrap().contains("..")),
        "{asked:?}"
    );
}

#[tokio::test]
async fn an_image_in_a_workspace_is_read_by_its_path_and_typed_by_its_bytes() {
    const JPEG: &[u8] = b"\xff\xd8\xff\xe0\0\x10JFIF";
    let fake = with_workspace().await;
    let mut huge = PNG.to_vec();
    huge.resize(usize::try_from(MAX_UPLOAD + 1).expect("fits"), 0);
    fake.host_file("/w/shot.png", PNG);
    fake.host_file("/w/photo.jpg", JPEG);
    fake.host_file("/w/notes.png", b"plain words");
    fake.host_file("/w/huge.png", &huge);
    let hub = connected(&fake).await;

    for (name, bytes, mime_type) in [
        ("shot.png", PNG, "image/png"),
        ("photo.jpg", JPEG, "image/jpeg"),
        ("notes.png", b"plain words", "text/plain"),
    ] {
        let read = fetch(&hub, &format!("uniji://file/w/{name}"), None)
            .await
            .expect(name);
        assert_eq!(read["blob"], data_encoding::BASE64.encode(bytes), "{name}");
        assert_eq!(read["mimeType"], mime_type, "{name}");
    }
    let refused = fetch(&hub, "uniji://file/w/huge.png", None)
        .await
        .expect_err("over the limit");
    assert_eq!(refused.reason(), Some("tooLarge"));
}

#[tokio::test]
async fn a_chunk_orca_answers_without_its_bytes_fails_the_read() {
    let fake = with_workspace().await;
    fake.host_file("/w/a.md", b"# a");
    fake.garble_file("/w/a.md");
    let hub = connected(&fake).await;
    opened(&hub).await;

    let error = fetch(&hub, "uniji://file/w/a.md", None)
        .await
        .expect_err("no file");

    assert_eq!(error.code, error_code::RESOURCE_NOT_FOUND, "{error:?}");
}

#[tokio::test]
async fn a_message_links_the_workspace_files_it_names_when_its_turn_ends() {
    let fake = with_workspace().await;
    fake.folder("", home_answer());
    fake.workspaces(vec![workspace("w1", "/w"), workspace("h1", "/home/demo")]);
    fake.host_file("/w/a.md", b"# a");
    fake.host_file("/w/b.rs", b"fn b() {}");
    fake.host_file("/w/shot.png", PNG);
    fake.host_file("/w/out.txt", b"secret");
    fake.deny_file("/w/out.txt");
    fake.host_file("/home/demo/h.txt", b"home");
    fake.host_file("/elsewhere/secret.txt", b"secret");
    let text = "`a.md`, [b](/w/b.rs), <file:///w/shot.png> and `~/h.txt`, \
        not `/elsewhere/secret.txt`, `../elsewhere/secret.txt` or `out.txt`";
    fake.journal(
        &session_id(),
        vec![
            turn("q", "completed"),
            message("a0", "assistant", "earlier"),
            turn("r", "running"),
        ],
    );
    let hub = connected(&fake).await;
    opened(&hub).await;

    fake.write(&session_id(), vec![message("a1", "assistant", text)]);
    fake.write(&session_id(), vec![turn("r", "completed")]);

    let links = linked(&hub).await;
    let uris: Vec<&str> = links
        .iter()
        .map(|link| link["uri"].as_str().unwrap())
        .collect();
    let shot = format!(
        "uniji://media/{}",
        host_media_id(&PathBuf::from("/w/shot.png"))
    );
    assert_eq!(
        uris,
        [
            "uniji://file/w/a.md",
            "uniji://file/w/b.rs",
            shot.as_str(),
            "uniji://file/home/demo/h.txt",
        ]
    );

    let fetched = fetch(&hub, &shot, None).await.expect("fetched");
    assert_eq!(fetched["blob"], PNG_BASE64);
    assert_eq!(fetched["mimeType"], "image/png");

    // The host rebuilds its journal, which carries no links, and no longer holds the first turn.
    fake.remove(&session_id(), &["q"]);
    fake.new_epoch(&session_id());
    fake.drop_connections();
    fake.write_unseen(&session_id(), vec![message("a2", "assistant", "later")]);
    let relinked = linked_after(&hub, "later").await;
    assert_eq!(relinked, links);
}

#[tokio::test]
async fn a_file_a_turn_names_twice_is_asked_for_once() {
    let fake = with_workspace().await;
    fake.host_file("/w/a.md", b"# a");
    fake.journal(&session_id(), vec![turn("r", "running")]);
    let hub = connected(&fake).await;
    opened(&hub).await;

    let text = "`a.md`, `a.md:1` and `/w/a.md`";
    fake.write(&session_id(), vec![message("a1", "assistant", text)]);
    fake.write(&session_id(), vec![turn("r", "completed")]);

    assert_eq!(linked(&hub).await.len(), 3);
    let asked = fake.requests("files.stat");
    assert_eq!(asked.len(), 1, "{asked:?}");
}

#[tokio::test]
async fn a_stop_while_a_turns_links_are_looked_up_names_that_turn() {
    let fake = with_workspace().await;
    fake.journal(&session_id(), vec![turn("r", "running")]);
    let hub = connected(&fake).await;
    opened(&hub).await;
    let placed = fake.requests("worktree.ps").len();
    fake.never_answer("worktree.ps");

    fake.write(&session_id(), vec![message("a1", "assistant", "`a.md`")]);
    fake.write(&session_id(), vec![turn("r", "completed")]);
    // The ended turn's links ask for `worktree.ps`.
    until(|| fake.requests("worktree.ps").len() > placed).await;
    hub.cancel(CancelSessionNotification::new(session_id()))
        .await
        .expect("cancelled");

    let [cancel] = fake.requests("agentSession.cancel").try_into().unwrap();
    assert_eq!(cancel["turnId"], "t-r");
}

fn links_of(bodies: &[Value]) -> Vec<Value> {
    bodies
        .iter()
        .find_map(|body| {
            body["_meta"]["sh.uniji/message"]["links"]
                .as_array()
                .cloned()
        })
        .unwrap_or_default()
}

async fn linked(hub: &Hub) -> Vec<Value> {
    eventually(
        async || links_of(&bodies(&opened(hub).await)),
        |links| !links.is_empty(),
    )
    .await
}

async fn linked_after(hub: &Hub, text: &str) -> Vec<Value> {
    let bodies = eventually(
        async || bodies(&opened(hub).await),
        |bodies| bodies.iter().any(|body| body["content"][0]["text"] == text),
    )
    .await;
    links_of(&bodies)
}
