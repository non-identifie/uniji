//! What archiving a session with an open pull request does, against a daemon of in-process stub
//! agents and a fake `gh`.

use std::time::Duration;

use uniji_cli::session::is_archived;
use uniji_github::follow;

use crate::daemon::Daemon;
use crate::github::{FAST, GitHub, Pull, URL, Watching, owner, pull_request, watch};

fn following(daemon: &Daemon) -> Watching {
    let instance = daemon.instance.clone();
    Watching(tokio::spawn(async move {
        let ended = follow(&instance, None, FAST.look).await;
        eprintln!("the connection ended: {ended:?}");
    }))
}

/// An aborted watch leaves its `gh` running, which logs its call late.
async fn quiet(github: &GitHub) {
    let mut before = Vec::new();
    while before != github.calls() {
        before = github.calls();
        tokio::time::sleep(FAST.polling * 5).await;
    }
}

/// A session that owns a pull request the watch has read, with the plugin's connection up. The
/// watch is stopped again, so that whatever calls `gh` afterwards is the connection's.
async fn open_and_followed(daemon: &Daemon) -> (String, GitHub, Watching) {
    let github = GitHub::new(&Pull::quiet().check(9, "SUCCESS"));
    let session = owner(daemon, &[]).await;
    let mut watching = watch(daemon, &github);
    let following = following(daemon);
    let shown = async {
        while daemon.items(&session).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), shown)
        .await
        .expect("the item is published");
    watching.0.abort();
    let _ = (&mut watching.0).await;
    quiet(&github).await;
    (session, github, following)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_swipe_is_held_and_archive_anyway_archives() {
    let daemon = Daemon::start().await;
    let (session, github, _following) = open_and_followed(&daemon).await;
    let calls = github.calls();
    let held = daemon.swipes(&session, false).await.expect_err("held");
    let said = held.data.expect("why")["detail"].clone();
    let expected = "r #7 is still open. Checks: 1 passed. Review: None yet.\n\
                    Nothing will wake this session once it is archived.";
    assert_eq!(said, expected, "{URL}");
    assert!(!is_archived(&daemon.row(&session).await));
    assert_eq!(daemon.owner(&pull_request()), Some(session.clone()));
    daemon.swipes(&session, true).await.expect("archives");
    assert!(is_archived(&daemon.row(&session).await));
    assert_eq!(github.calls(), calls);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plugin_that_cannot_answer_holds_nothing() {
    let daemon = Daemon::start().await;
    let (session, _github, _following) = open_and_followed(&daemon).await;
    let states = daemon
        .instance
        .data_dir()
        .join("plugins/github/states.json");
    std::fs::write(states, "{").expect("writes");
    daemon.swipes(&session, false).await.expect("archives");
    assert!(is_archived(&daemon.row(&session).await));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_plugin_holds_nothing() {
    let daemon = Daemon::start().await;
    let (session, _github, following) = open_and_followed(&daemon).await;
    daemon.swipes(&session, false).await.expect_err("held");
    drop(following);
    daemon.swipes(&session, false).await.expect("archives");
    assert!(is_archived(&daemon.row(&session).await));
}
