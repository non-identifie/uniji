//! `uniji server add -` reads its link from standard input, which the process list never shows.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::io::Write as _;
use std::path::Path;
use std::process::{Command, Output, Stdio};

const TOKEN: &str = "tok-7f3a";
const LINK: &str =
    "uniji://server/add?kind=uniji&address=wss%3A%2F%2Fwork.example.ts.net&token=tok-7f3a";

fn add(home: &Path, args: &[&str], stdin: &str) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .args(["server", "add"])
        .args(args)
        .arg("--data-dir")
        .arg(home.join("data"))
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join("config"))
        .env_remove("UNIJI_INSTANCE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawns uniji");
    // A refusal may exit before reading, which closes the pipe.
    let _ = child
        .stdin
        .take()
        .expect("stdin")
        .write_all(stdin.as_bytes());
    child.wait_with_output().expect("waits")
}

fn kept(home: &Path) -> (String, String) {
    let read = |path| std::fs::read_to_string(home.join(path)).expect("the file is written");
    (
        read("config/uniji/config.toml"),
        read("data/credentials.json"),
    )
}

fn refused(args: &[&str], stdin: &str) -> String {
    let home = tempfile::tempdir().expect("tempdir");
    let output = add(home.path(), args, stdin);
    let said = String::from_utf8(output.stderr).expect("utf-8");
    assert!(!output.status.success(), "{args:?} was taken");
    assert_eq!(said.lines().count(), 1, "{said}");
    assert!(!home.path().join("config/uniji/config.toml").exists());
    said
}

#[test]
fn a_link_on_stdin_declares_what_the_argument_does() {
    let argument = tempfile::tempdir().expect("tempdir");
    let output = add(argument.path(), &[LINK, "--name", "Work"], "");
    assert!(output.status.success(), "{output:?}");
    let expected = kept(argument.path());
    assert!(expected.1.contains(TOKEN), "{}", expected.1);

    for stdin in [
        format!("{LINK}\n"),
        LINK.to_string(),
        format!("{LINK}\r\nnot read\n"),
    ] {
        let piped = tempfile::tempdir().expect("tempdir");
        let output = add(piped.path(), &["-", "--name", "Work"], &stdin);
        assert!(output.status.success(), "{stdin:?}: {output:?}");
        assert_eq!(kept(piped.path()), expected, "{stdin:?}");
    }
}

#[test]
fn an_empty_stdin_is_refused_in_one_line() {
    for stdin in ["", "\n", "  \n"] {
        let said = refused(&["-"], stdin);
        assert!(said.contains("stdin is empty"), "{said}");
    }
}

#[test]
fn a_link_and_a_password_cannot_both_be_on_stdin() {
    let said = refused(&["-", "--password-stdin"], &format!("{LINK}\n"));
    assert!(said.contains("--password-stdin"), "{said}");
    assert!(!said.contains(TOKEN), "{said}");
}

#[test]
fn a_stdin_line_that_is_no_link_is_refused_without_repeating_it() {
    for line in [
        TOKEN.to_string(),
        "ssh://tok-7f3a".to_string(),
        LINK.replace("server/add", "session/start"),
    ] {
        let said = refused(&["-"], &format!("{line}\n"));
        assert!(!said.contains(TOKEN), "{said}");
    }
}

#[test]
fn a_link_on_stdin_whose_server_asks_for_a_secret_says_how_to_give_it() {
    let said = refused(&["-"], "uniji://server/add?kind=ahp&address=desk\n");
    assert!(
        said.contains("pass the link as an argument with --password-stdin"),
        "{said}"
    );
}
