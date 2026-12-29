//! `uniji-github` as it is installed, with a stand-in for `uniji`.

use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::{Command, Output, Stdio};

const URL: &str = "https://github.com/o/r/pull/7";

fn program(home: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_uniji-github"));
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("UNIJI_") {
            command.env_remove(name);
        }
    }
    command
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join(".config"))
        .env("PATH", home.join("bin"))
        .args(args);
    command
}

fn ran(home: &Path, args: &[&str]) -> Output {
    program(home, args).output().expect("runs")
}

fn printed(home: &Path, args: &[&str]) -> String {
    let ran = ran(home, args);
    assert!(ran.status.success(), "{args:?}: {ran:?}");
    String::from_utf8(ran.stdout).expect("UTF-8")
}

/// A `uniji` that keeps what it was asked and answers with `code`.
fn uniji_answers(home: &Path, code: u8) {
    let bin = home.join("bin");
    std::fs::create_dir_all(&bin).expect("creates");
    let path = bin.join("uniji");
    let script = format!("#!/bin/sh\necho \"$*\" > \"$HOME/asked\"\nexit {code}\n");
    std::fs::write(&path, script).expect("writes");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).expect("sets");
}

#[test]
fn installing_says_the_cost_and_has_uniji_ask_for_the_approval() {
    let dir = tempfile::tempdir().expect("a home");
    let home = &dir.path().canonicalize().expect("a path");
    let approves = format!("--data-dir {}/.uniji plugin approve github", home.display());
    let asked = || std::fs::read_to_string(home.join("asked")).expect("asked");

    uniji_answers(home, 0);
    let installed = ran(home, &["install"]);
    assert!(installed.status.success(), "{installed:?}");
    let said = String::from_utf8_lossy(&installed.stderr);
    for expected in [
        ".agents/plugins/github",
        "which you pay for",
        "`uniji-github unwatch --all` turns the wakes off",
    ] {
        assert!(said.contains(expected), "{expected} in {said}");
    }
    assert_eq!(asked().trim(), approves);
    printed(home, &["install", "--yes"]);
    assert_eq!(asked().trim(), format!("{approves} --yes"));

    uniji_answers(home, 1);
    let refused = ran(home, &["install"]);
    assert_eq!(refused.status.code(), Some(1));
    let said = String::from_utf8_lossy(&refused.stderr);
    assert!(said.contains("nothing of the plugin runs until"), "{said}");
}

#[test]
fn installing_without_uniji_says_where_to_get_it_and_writes_nothing() {
    let dir = tempfile::tempdir().expect("a home");
    let home = dir.path();
    let refused = ran(home, &["install", "--yes"]);
    assert_eq!(refused.status.code(), Some(1));
    let said = String::from_utf8_lossy(&refused.stderr);
    assert!(said.contains("no `uniji` is on your PATH"), "{said}");
    assert!(said.contains("https://uniji.sh/install"), "{said}");
    assert!(!home.join(".agents").exists());
}

#[test]
fn a_recorded_pull_request_is_listed_then_released_once() {
    let dir = tempfile::tempdir().expect("a home");
    let home = dir.path();
    let call = serde_json::json!({
        "hook_event_name": "PostToolUse", "agent": "claude", "session_id": "claude:1",
        "tool_use_id": "t1", "tool_name": "Bash", "tool_input": {},
        "tool_profile": {"name": "shell", "input": {"command": "gh pr create --fill"},
            "result": {"output": URL, "exit_code": 0}},
        "tool_result": {},
    });
    let mut hook = program(home, &["hook"])
        .env("UNIJI_SOCKET", home.join(".uniji/uniji.sock"))
        .stdin(Stdio::piped())
        .spawn()
        .expect("the hook runs");
    let mut stdin = hook.stdin.take().expect("stdin");
    stdin
        .write_all(call.to_string().as_bytes())
        .expect("writes");
    drop(stdin);
    assert!(hook.wait().expect("ends").success());
    let listed = printed(home, &["list"]);
    assert_eq!(
        listed,
        format!("{URL}  claude:1  [watched: checks, comments]\n")
    );

    let released = printed(home, &["release", URL]);
    assert_eq!(released, format!("claude:1 no longer owns {URL}\n"));
    assert_eq!(printed(home, &["list"]), "no owned pull requests\n");
    let refused = ran(home, &["release", URL]);
    assert_eq!(refused.status.code(), Some(1));
    let said = String::from_utf8_lossy(&refused.stderr);
    assert!(said.contains("no session owns"), "{said}");
}
