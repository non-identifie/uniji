//! Each one-shot command reaches its verb through the binary's own parsing, in a
//! home and data directory of its own, with no daemon and no network.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::Path;
use std::process::Command;

pub(crate) fn uniji(home: &Path, args: &[&str]) -> (bool, String) {
    let (code, printed) = uniji_exiting(home, args);
    (code == Some(0), printed)
}

fn uniji_exiting(home: &Path, args: &[&str]) -> (Option<i32>, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_uniji"));
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("UNIJI_") {
            command.env_remove(name);
        }
    }
    let output = command
        .args(args)
        .arg("--data-dir")
        .arg(home.join("data"))
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join(".config"))
        .output()
        .expect("the binary runs");
    let mut printed = String::from_utf8(output.stdout).expect("utf-8 output");
    printed.push_str(&String::from_utf8(output.stderr).expect("utf-8 output"));
    (output.status.code(), printed)
}

#[test]
fn each_one_shot_command_runs_its_verb() {
    let cases: &[(&[&str], &str)] = &[
        (&["docs"], "# The `uniji` command line"),
        (&["config", "path"], "config.toml"),
        (&["config", "docs"], "[sessions]"),
        (&["config", "list"], "every key has its default value"),
        (&["config", "check"], "Uniji's defaults apply"),
        (&["device", "list"], "no paired devices"),
        (&["server", "list"], "no servers"),
        (&["agent", "outdated"], "no agent is configured"),
        (&["agent-host", "list"], "No agent host is running."),
    ];
    for (args, said) in cases {
        let home = tempfile::tempdir().expect("a home");
        let (succeeded, printed) = uniji(home.path(), args);
        assert!(succeeded, "uniji {} failed: {printed}", args.join(" "));
        assert!(
            printed.contains(said),
            "uniji {} printed: {printed}",
            args.join(" ")
        );
    }
}

#[test]
fn revoking_a_device_never_paired_exits_ten_naming_it() {
    let home = tempfile::tempdir().expect("a home");
    let (code, printed) = uniji_exiting(home.path(), &["device", "revoke", "kitchen-ipad"]);
    assert_eq!(code, Some(10), "{printed}");
    assert!(
        printed.contains("no paired device named or numbered kitchen-ipad"),
        "{printed}"
    );
}

#[test]
fn removing_a_backend_never_added_fails_naming_it() {
    let home = tempfile::tempdir().expect("a home");
    let (succeeded, printed) = uniji(home.path(), &["server", "remove", "nowhere"]);
    assert!(!succeeded, "{printed}");
    assert!(printed.contains("no server nowhere"), "{printed}");
}

#[test]
fn a_reader_closing_the_pipe_early_ends_the_run_quietly() {
    use std::io::{BufRead, BufReader};
    use std::process::Stdio;

    let home = tempfile::tempdir().expect("a home");
    let mut child = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .args(["docs", "--all", "--data-dir"])
        .arg(home.path().join("data"))
        .env("HOME", home.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the binary runs");
    let mut first = String::new();
    BufReader::new(child.stdout.take().expect("stdout"))
        .read_line(&mut first)
        .expect("a line");
    let output = child.wait_with_output().expect("it exits");
    assert_eq!(first, "# The `uniji` command line\n");
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(String::from_utf8_lossy(&output.stderr), "");
}

#[test]
fn a_limit_without_archived_is_wrong_usage() {
    let home = tempfile::tempdir().expect("a home");
    let (code, printed) = uniji_exiting(home.path(), &["session", "list", "--limit", "3"]);
    assert_eq!(code, Some(2), "{printed}");
    assert!(printed.contains("--archived"), "{printed}");
}
