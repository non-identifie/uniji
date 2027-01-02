//! What a daemon started on a configuration declaring no agent warns, read from its stderr.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::io::Read as _;
use std::process::Stdio;
use std::time::Duration;

use uniji_config::Instance;
use uniji_protocol::initialize::Implementation;

use crate::support::{self, configure};

/// Starts a daemon on `config`, waits until it answers, stops it and returns its stderr.
async fn startup_log(config: &str) -> String {
    let home = tempfile::tempdir().expect("tempdir");
    configure(home.path(), config);
    let instance = Instance::at(home.path().join("data"));
    let mut daemon = support::uniji(home.path())
        .args(["daemon", "--data-dir"])
        .arg(instance.data_dir())
        .current_dir(home.path())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawns the daemon");
    let answered = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(Some(_)) = uniji_client::daemon::connect_existing(
                &instance.socket(),
                &Implementation::new("test", "0"),
            )
            .await
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let up = answered.is_ok();
    crate::support::stop(&mut daemon);
    let mut log = String::new();
    daemon
        .stderr
        .take()
        .expect("piped")
        .read_to_string(&mut log)
        .expect("reads");
    assert!(up, "no daemon came up; it logged:\n{log}");
    log
}

fn warnings_naming<'a>(log: &'a str, needle: &str) -> Vec<&'a str> {
    log.lines()
        .filter(|line| line.contains("WARN") && line.contains(needle))
        .collect()
}

#[tokio::test]
async fn a_renamed_agents_table_is_warned_once_naming_it() {
    let log = startup_log("[adapters.stub]\ncommand = \"stub-acp\"\n").await;

    let ignored = warnings_naming(&log, "renamed: write it as agents");
    assert_eq!(ignored.len(), 1, "{log}");
    assert!(ignored[0].contains("\"adapters\""), "{log}");
    let none = warnings_naming(&log, "no agent is configured");
    assert_eq!(none.len(), 1, "{log}");
    assert!(none[0].contains("`[adapters]` is now `[agents]`"), "{log}");
}

#[tokio::test]
async fn a_configuration_declaring_no_agent_is_warned_once() {
    let log = startup_log("").await;

    let none = warnings_naming(&log, "no agent is configured");
    assert_eq!(none.len(), 1, "{log}");
    assert!(none[0].contains("uniji agent add"), "{log}");
}
