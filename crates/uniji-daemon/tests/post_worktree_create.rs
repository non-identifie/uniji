//! What a new or rebuilt worktree gets before an agent starts in it: the files
//! `.worktreeinclude` lists, then the `PostWorktreeCreate` hooks.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::Value;
use uniji_config::{Hook, HookEvent, OnFailure};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::worktree_removal::{archive_ref, removal_ref};
use uniji_protocol::RpcError;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, NewWorktree};

use crate::post_archive::{Daemon, daemon, git, hook};
use crate::worktree_removal::{prompt, sweep, unarchive, write};

fn after_create(script: &str) -> Hook {
    Hook {
        event: HookEvent::PostWorktreeCreate,
        ..hook(script)
    }
}

/// A daemon whose repository ignores and lists `.env` and `conf/`, and ignores `secret`
/// unlisted.
fn listing_daemon(hooks: Vec<Hook>) -> Daemon {
    let daemon = daemon(hooks);
    write(&daemon.root.join(".gitignore"), ".env\nconf/\nsecret\n");
    write(
        &daemon.root.join(".worktreeinclude"),
        ".env\nconf/\nf\ndraft\n",
    );
    git(&daemon.root, &["add", "-A"]);
    git(&daemon.root, &["commit", "-qm", "lists"]);
    write(&daemon.root.join(".env"), "TOKEN=main");
    write(&daemon.root.join("conf/deep/local.toml"), "main");
    write(&daemon.root.join("secret"), "unlisted");
    daemon
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).expect("reads")
}

async fn new_worktree(daemon: &Daemon) -> Result<Value, RpcError> {
    let request = NewSessionRequest {
        cwd: Some(daemon.root.clone()),
        ..NewSessionRequest::default()
    };
    let request = request.with_worktree(NewWorktree {});
    handle_request(ClientRequest::NewSession(request), &daemon.state).await
}

/// The refusal of a prompt that binds the session.
async fn refused_prompt(daemon: &Daemon, id: &str) -> RpcError {
    let request = PromptRequest::text(id.to_owned(), "go".to_owned());
    handle_request(ClientRequest::Prompt(request), &daemon.state)
        .await
        .expect_err("refuses the bind")
}

/// The session worktrees git still knows, and the branches the daemon cut.
fn left_behind(daemon: &Daemon) -> String {
    let read = |args: &[&str]| {
        let output = uniji_daemon::testing::fixture_git(&daemon.root)
            .args(args)
            .output()
            .expect("git runs");
        assert!(output.status.success(), "git {args:?}: {output:?}");
        String::from_utf8(output.stdout).expect("utf-8")
    };
    let trees = read(&["worktree", "list", "--porcelain"]);
    let linked = trees.split("\n\n").skip(1).collect::<String>();
    linked + &read(&["branch", "--list", "uniji-*"])
}

fn holds(daemon: &Daemon, name: &str) -> bool {
    uniji_daemon::testing::fixture_git(&daemon.root)
        .args(["rev-parse", "--verify", "--quiet", name])
        .output()
        .expect("git runs")
        .status
        .success()
}

/// Has the repository run `script` after git checks a tree out, in that tree.
fn after_checkout(daemon: &Daemon, script: &str) {
    use std::os::unix::fs::PermissionsExt as _;
    let hooks = daemon.root.join(".git/test-hooks");
    let hook = hooks.join("post-checkout");
    write(&hook, &format!("#!/bin/sh\n{script}\n"));
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).expect("executable");
    let hooks = hooks.to_string_lossy();
    git(&daemon.root, &["config", "core.hooksPath", &hooks]);
}

fn quoted(path: &Path) -> String {
    shell_words::quote(&path.to_string_lossy()).into_owned()
}

#[tokio::test]
async fn a_new_tree_gets_the_ignored_files_listed_and_no_other() {
    let daemon = listing_daemon(Vec::new());
    write(&daemon.root.join("f"), "edited in the main checkout");
    write(&daemon.root.join("draft"), "listed, not ignored");
    write(&daemon.root.join("conf/:odd [name]"), "main");

    let (_, tree) = daemon.worktree_session().await;

    assert_eq!(read(&tree.join(".env")), "TOKEN=main");
    assert_eq!(read(&tree.join("conf/deep/local.toml")), "main");
    assert_eq!(read(&tree.join("conf/:odd [name]")), "main");
    assert_eq!(read(&tree.join("f")), "x", "a tracked file is git's");
    assert!(!tree.join("secret").exists(), "ignored and not listed");
    assert!(!tree.join("draft").exists(), "listed and not ignored");
}

#[tokio::test]
async fn nothing_is_copied_from_or_to_outside_the_two_trees() {
    let daemon = listing_daemon(Vec::new());
    let outside = daemon.root.with_file_name("outside");
    write(&outside.join("key"), "private");
    let link = |to: &Path, at: PathBuf| std::os::unix::fs::symlink(to, at).expect("links");
    link(&outside, daemon.root.join("away"));
    write(
        &daemon.root.join(".gitignore"),
        ".env\nleak\nleaks\nwithin\naway/*\n",
    );
    write(
        &daemon.root.join(".worktreeinclude"),
        "../outside/key\n/../outside/key\nleak\nleaks\nwithin\naway/*\n.env\n",
    );
    git(&daemon.root, &["add", "-A"]);
    git(&daemon.root, &["commit", "-qm", "a link out"]);
    link(&outside.join("key"), daemon.root.join("leak"));
    link(&outside, daemon.root.join("leaks"));
    link(&daemon.root.join(".env"), daemon.root.join("within"));
    std::fs::remove_file(daemon.root.join("away")).expect("unlinks");
    write(&daemon.root.join("away/planted"), "x");
    write(&daemon.root.join("away/deep/planted"), "x");

    let (_, tree) = daemon.worktree_session().await;

    assert!(tree.join("away").is_symlink(), "the tree has the link");
    for out in ["planted", "deep"] {
        assert!(!outside.join(out).exists(), "{out} written through a link");
    }
    for leak in ["leak", "leaks", "key"] {
        assert!(tree.join(leak).symlink_metadata().is_err(), "{leak}");
    }
    assert_eq!(read(&tree.join("within")), "TOKEN=main");
}

#[tokio::test]
async fn a_list_that_is_a_link_lists_nothing() {
    let daemon = listing_daemon(Vec::new());
    let list = daemon.root.join(".worktreeinclude");
    let outside = daemon.root.with_file_name("list");
    std::fs::rename(&list, &outside).expect("moves the list out");
    std::os::unix::fs::symlink(&outside, &list).expect("links");
    git(&daemon.root, &["commit", "-qam", "a linked list"]);

    let (_, tree) = daemon.worktree_session().await;

    assert!(!tree.join(".env").exists());
}

#[tokio::test]
async fn the_hook_reads_a_copied_file_in_the_tree_it_is_told_of() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (fed, seen) = (dir.path().join("fed"), dir.path().join("seen"));
    let script = format!("cat > {}; cat .env > {}", quoted(&fed), quoted(&seen));
    let daemon = listing_daemon(vec![after_create(&script)]);

    let (_, tree) = daemon.worktree_session().await;

    assert_eq!(read(&seen), "TOKEN=main");
    let fed: Value = serde_json::from_str(&read(&fed)).expect("JSON");
    let path = tree.to_string_lossy();
    let hex = tree.file_name().expect("a name").to_string_lossy();
    assert_eq!(
        fed,
        serde_json::json!({
            "hook_event_name": "PostWorktreeCreate",
            "agent": "claude",
            "cwd": path,
            "path": path,
            "branch": format!("uniji-{hex}"),
            "main_checkout": daemon.root.canonicalize().expect("the checkout"),
            "recreated": false,
        })
    );
}

#[tokio::test]
async fn a_failing_hook_refuses_the_session_by_name_and_removes_the_tree() {
    for (script, why) in [
        ("exit 3", "exited with 3"),
        ("mkdir -p a/b; chmod 500 a; exit 4", "exited with 4"),
        ("echo no room >&2; exit 2", "no room"),
        (
            r#"echo "{\"decision\":\"continue\",\"reason\":\"x\"}""#,
            "continue",
        ),
    ] {
        let refusing = after_create(script);
        let command = refusing.command.clone().expect("a command");
        let daemon = listing_daemon(vec![refusing]);

        let refused = new_worktree(&daemon).await.expect_err("refuses");

        let said = serde_json::to_value(&refused).expect("encodes");
        assert_eq!(said["data"]["reason"], "worktreeFailed", "{said}");
        let message = said["message"].as_str().expect("a message");
        assert!(message.contains(&command), "{message}");
        assert!(message.contains(why), "{message}");
        assert_eq!(left_behind(&daemon), "");
        assert_eq!(daemon.news.cwds(), Vec::<PathBuf>::new());
    }
}

#[tokio::test]
async fn a_hook_declared_to_allow_a_failure_keeps_the_tree() {
    let allowed = Hook {
        on_failure: Some(OnFailure::Allow),
        ..after_create("exit 3")
    };
    let daemon = listing_daemon(vec![allowed]);

    let (_, tree) = daemon.worktree_session().await;

    assert!(tree.exists());
}

#[tokio::test]
async fn a_session_with_no_worktree_runs_no_hook() {
    let daemon = listing_daemon(vec![after_create("exit 3")]);

    daemon.session(NewSessionRequest::default()).await;
}

#[tokio::test]
async fn a_rebuilt_tree_gets_a_listed_file_back_and_runs_the_hook_as_recreated() {
    let dir = tempfile::tempdir().expect("temp dir");
    let log = dir.path().join("log");
    let script = format!("cat >> {0}; cat .env >> {0}", quoted(&log));
    let daemon = listing_daemon(vec![after_create(&script)]);
    let (id, tree) = daemon.worktree_session().await;
    write(&tree.join("f"), "session work");
    write(&daemon.root.join(".env"), "TOKEN=newer");
    write(&tree.join(".env"), "TOKEN=newer");
    daemon.archive(&id).await;
    sweep(&daemon.state).await;
    assert!(!tree.exists(), "the archive removes it");

    unarchive(&daemon.state, &id).await;
    prompt(&daemon.state, &id).await;

    assert_eq!(read(&tree.join(".env")), "TOKEN=newer");
    assert_eq!(read(&tree.join("f")), "session work");
    assert!(!tree.join("secret").exists());
    let log = read(&log);
    assert!(log.contains(r#""recreated":false"#), "{log}");
    assert!(log.contains(r#""recreated":true"#), "{log}");
    assert!(log.ends_with("TOKEN=newer"), "{log}");
}

#[tokio::test]
async fn a_hook_refusing_a_rebuilt_tree_keeps_the_archived_work_for_the_next_resume() {
    let dir = tempfile::tempdir().expect("temp dir");
    let refuses = dir.path().join("refuses");
    let script = format!("if [ -e {} ]; then exit 3; fi", quoted(&refuses));
    let daemon = listing_daemon(vec![after_create(&script)]);
    let (id, tree) = daemon.worktree_session().await;
    write(&tree.join("f"), "session work");
    daemon.archive(&id).await;
    sweep(&daemon.state).await;
    write(&refuses, "");
    unarchive(&daemon.state, &id).await;

    let answer = refused_prompt(&daemon, &id).await;

    let said = serde_json::to_string(&answer).expect("encodes");
    assert!(said.contains("PostWorktreeCreate"), "{said}");
    assert!(!tree.exists(), "the refused tree is removed");
    assert!(holds(&daemon, &archive_ref(&id)), "its work is still held");

    std::fs::remove_file(&refuses).expect("allows");
    prompt(&daemon.state, &id).await;
    assert_eq!(read(&tree.join("f")), "session work");
    assert!(!holds(&daemon, &archive_ref(&id)));
    assert!(
        !holds(&daemon, &removal_ref(&id)),
        "a later archive must not read the tree as half removed"
    );
}

#[tokio::test]
async fn a_failing_post_checkout_refuses_a_rebuilt_tree_and_keeps_the_archived_work() {
    // The second hook deletes the tree itself; the third leaves one the daemon cannot delete.
    for (script, deleted) in [
        ("", true),
        ("rm -rf \"$PWD\";", true),
        ("chmod 500 ..;", false),
    ] {
        let daemon = listing_daemon(Vec::new());
        let (id, tree) = daemon.worktree_session().await;
        write(&tree.join("f"), "session work");
        daemon.archive(&id).await;
        sweep(&daemon.state).await;
        assert!(!tree.exists(), "the archive removes it");
        after_checkout(&daemon, &format!("{script} echo no toolchain >&2; exit 3"));
        unarchive(&daemon.state, &id).await;

        let answer = refused_prompt(&daemon, &id).await;

        let said = serde_json::to_string(&answer).expect("encodes");
        assert!(said.contains("no toolchain"), "{said}");
        let bound = daemon.state.sessions.lock().await[&id].prompt_tx.is_some();
        assert!(!bound, "no agent runs in the refused tree");
        assert_eq!(tree.exists(), !deleted, "{said}");
        assert_eq!(said.contains("left behind"), !deleted, "{said}");
        assert!(holds(&daemon, &archive_ref(&id)), "its work is still held");
        assert_eq!(holds(&daemon, &removal_ref(&id)), !deleted);

        after_checkout(&daemon, "exit 0");
        let trees = tree.parent().expect("a parent");
        std::fs::set_permissions(trees, std::os::unix::fs::PermissionsExt::from_mode(0o700))
            .expect("writable");
        prompt(&daemon.state, &id).await;
        assert_eq!(read(&tree.join("f")), "session work");
        assert!(!holds(&daemon, &archive_ref(&id)));
        assert!(!holds(&daemon, &removal_ref(&id)));
    }
}

#[tokio::test]
async fn a_failing_post_checkout_refuses_a_new_session_and_leaves_no_tree() {
    for script in ["", "rm -rf \"$PWD\";"] {
        let daemon = listing_daemon(Vec::new());
        after_checkout(&daemon, &format!("{script} echo no toolchain >&2; exit 3"));

        let refused = new_worktree(&daemon).await.expect_err("refuses");

        let said = serde_json::to_value(&refused).expect("encodes");
        assert_eq!(said["data"]["reason"], "worktreeFailed", "{said}");
        let message = said["message"].as_str().expect("a message");
        assert!(message.contains("no toolchain"), "{message}");
        assert_eq!(left_behind(&daemon), "");
        assert_eq!(daemon.news.cwds(), Vec::<PathBuf>::new());
    }
}

/// A `post-checkout` that commits on the branch it is run on, then fails.
const COMMITS_THEN_FAILS: &str = "git -c user.name=h -c user.email=h@h commit -q --allow-empty \
    -m 'from the hook' && exit 3";

fn subjects(daemon: &Daemon) -> String {
    let output = uniji_daemon::testing::fixture_git(&daemon.root)
        .args(["log", "--branches=uniji-*", "--format=%s"])
        .output()
        .expect("git runs");
    String::from_utf8(output.stdout).expect("utf-8")
}

#[tokio::test]
async fn a_new_tree_git_failed_keeps_a_branch_the_hook_committed_on() {
    let daemon = listing_daemon(Vec::new());
    after_checkout(&daemon, COMMITS_THEN_FAILS);

    new_worktree(&daemon).await.expect_err("refuses");

    assert!(!left_behind(&daemon).contains("worktree "), "the tree goes");
    assert!(subjects(&daemon).contains("from the hook"));
}

#[tokio::test]
async fn a_rebuilt_tree_git_failed_keeps_a_branch_the_hook_committed_on() {
    let daemon = listing_daemon(Vec::new());
    let (id, tree) = daemon.worktree_session().await;
    write(&tree.join("f"), "session work");
    daemon.archive(&id).await;
    sweep(&daemon.state).await;
    let hex = tree.file_name().expect("a name").to_string_lossy();
    // Gone already when the sweep found it landed.
    let _ = uniji_daemon::testing::fixture_git(&daemon.root)
        .args(["branch", "-D", &format!("uniji-{hex}")])
        .output();
    after_checkout(&daemon, COMMITS_THEN_FAILS);
    unarchive(&daemon.state, &id).await;

    refused_prompt(&daemon, &id).await;

    assert!(!tree.exists(), "the tree goes");
    assert!(subjects(&daemon).contains("from the hook"));
    assert!(holds(&daemon, &archive_ref(&id)));
    after_checkout(&daemon, "exit 0");
    prompt(&daemon.state, &id).await;
    assert_eq!(read(&tree.join("f")), "session work");
}

#[tokio::test]
async fn two_sessions_of_one_tree_rebuild_it_once() {
    let dir = tempfile::tempdir().expect("temp dir");
    let log = dir.path().join("log");
    let release = dir.path().join("release");
    write(&release, "");
    let script = format!(
        "echo ran >> {}; while [ ! -e {} ]; do sleep 0.05; done; touch done",
        quoted(&log),
        quoted(&release)
    );
    let daemon = listing_daemon(vec![after_create(&script)]);
    let (id, tree) = daemon.worktree_session().await;
    let sharer = daemon.sharer(&tree).await;
    daemon.archive(&id).await;
    daemon.archive(&sharer).await;
    sweep(&daemon.state).await;
    assert!(!tree.exists());
    unarchive(&daemon.state, &id).await;
    unarchive(&daemon.state, &sharer).await;
    std::fs::remove_file(&release).expect("holds the hook");

    let held = async {
        let rebuilding = async {
            while read(&log).lines().count() < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(60), rebuilding)
            .await
            .expect("the hook runs for the rebuilt tree");
        // Long enough for a session that does not wait to bind.
        tokio::time::sleep(Duration::from_millis(500)).await;
        for session in [&id, &sharer] {
            let bound = daemon.state.sessions.lock().await[session]
                .prompt_tx
                .is_some();
            assert!(!bound, "{session} started before the hook was done");
        }
        write(&release, "");
    };
    tokio::join!(
        prompt(&daemon.state, &id),
        prompt(&daemon.state, &sharer),
        held
    );

    assert_eq!(read(&log), "ran\nran\n", "once made, once rebuilt");
    assert!(tree.join("done").exists());
}
