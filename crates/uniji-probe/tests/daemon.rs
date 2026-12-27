use std::process::Command;
use std::time::Duration;

use uniji_probe::daemon::{Daemon, group_size as alive};

/// Outside the ephemeral range: on Linux, polling `connect` to an ephemeral
/// port can pick that same port as its source and connect to itself.
const NOTHING_LISTENS: u16 = 1;

#[test]
fn dropping_a_daemon_ends_its_children_too() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let mut command = Command::new("sh");
    command.args(["-c", "sleep 30 & sleep 30"]);
    let daemon = Daemon::spawn(command, &dir.path().join("daemon.log")).expect("spawns");
    let pgid = daemon.pgid();
    std::thread::sleep(Duration::from_millis(200));
    assert!(alive(pgid) >= 2, "the shell and its child run");

    drop(daemon);

    assert_eq!(alive(pgid), 0, "a process of the group outlived the drop");
}

#[test]
fn an_announced_daemon_names_its_group() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let mut command = Command::new("sleep");
    command.arg("30");
    let daemon = Daemon::spawn(command, &dir.path().join("daemon.log")).expect("spawns");
    let announced = dir.path().join("probe.pgid");

    daemon.announce(&announced).expect("announced");

    let written = std::fs::read_to_string(&announced).expect("readable");
    assert_eq!(written.trim(), daemon.pgid().to_string());
}

#[tokio::test(start_paused = true)]
async fn a_setup_step_that_never_finishes_fails_naming_it() {
    let step = std::future::pending::<Result<(), std::io::Error>>();

    let error = uniji_probe::within(Duration::from_secs(30), "hydra's session/new", step)
        .await
        .expect_err("it never finished");

    assert_eq!(error, "hydra's session/new did not finish in 30s");
}

#[test]
fn a_port_nobody_opens_times_out_with_the_log_tail() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let mut command = Command::new("sh");
    command.args(["-c", "echo booting; echo bad config >&2; sleep 30"]);
    let daemon = Daemon::spawn(command, &dir.path().join("daemon.log")).expect("spawns");

    let error = daemon
        .wait_for_port(NOTHING_LISTENS, Duration::from_millis(500))
        .expect_err("nothing listens");

    assert!(error.contains("bad config"), "{error}");
}
