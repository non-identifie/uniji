//! `uniji translator run` hands its arguments to `uniji-translator`, found beside the
//! binary before `PATH`, as the service jobs start it under launchd.

#![allow(clippy::expect_used)]

use std::ffi::OsStr;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const STUB: &str = "#!/bin/sh\necho \"$@\"\nexit 7\n";

fn uniji_in(dir: &Path) -> PathBuf {
    let uniji = dir.join("uniji");
    std::fs::copy(env!("CARGO_BIN_EXE_uniji"), &uniji).expect("copies");
    uniji
}

fn run(uniji: &Path, before: &[&OsStr], after: &[&OsStr]) -> Output {
    Command::new(uniji)
        .args(before)
        .args(["translator", "run", "backend"])
        .args(after)
        .args(["--listen", "1"])
        .env("PATH", "/usr/bin:/bin")
        .output()
        .expect("runs")
}

fn with_stub_translator(dir: &Path) -> PathBuf {
    let uniji = uniji_in(dir);
    let translator = dir.join("uniji-translator");
    std::fs::write(&translator, STUB).expect("writes");
    std::fs::set_permissions(&translator, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    uniji
}

fn forwarded(output: &Output) -> String {
    assert_eq!(output.status.code(), Some(7), "{output:?}");
    String::from_utf8(output.stdout.clone()).expect("utf-8")
}

#[test]
fn run_reaches_the_sibling_translator_with_the_instance_given() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canonical");
    let uniji = with_stub_translator(&root);
    let data = root.join("data");

    let argv = forwarded(&run(
        &uniji,
        &["--data-dir".as_ref(), data.as_os_str()],
        &[],
    ));

    assert_eq!(
        argv.trim_end(),
        format!("--data-dir {} run backend --listen 1", data.display())
    );
}

#[test]
fn an_instance_flag_after_the_kind_wins_and_is_not_forwarded() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canonical");
    let uniji = with_stub_translator(&root);
    let (home, work) = (root.join("home"), root.join("work"));

    let argv = forwarded(&run(
        &uniji,
        &["--data-dir".as_ref(), home.as_os_str()],
        &["--data-dir".as_ref(), work.as_os_str()],
    ));

    assert_eq!(
        argv.trim_end(),
        format!("--data-dir {} run backend --listen 1", work.display())
    );
}

#[test]
fn run_without_a_translator_names_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let uniji = uniji_in(dir.path());

    let data = dir.path().join("data");
    let output = run(&uniji, &["--data-dir".as_ref(), data.as_os_str()], &[]);

    assert!(!output.status.success(), "{output:?}");
    let stderr = String::from_utf8(output.stderr).expect("utf-8");
    assert!(stderr.contains("uniji-translator"), "{stderr}");
}
