//! `uniji pair` keeps its standard output to the result.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::{Command, Output};

const NOTICE: &str = "this device will be able to run agents and read files as you until \
                      `uniji device revoke` takes it back\n";

fn pair(args: &[&str]) -> Output {
    let home = tempfile::tempdir().expect("tempdir");
    let output = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .args(["pair", "ws://127.0.0.1:8420"])
        .args(args)
        .arg("--data-dir")
        .arg(home.path().join("data"))
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", home.path().join("config"))
        .output()
        .expect("the binary runs");
    assert!(output.status.success(), "{output:?}");
    output
}

#[test]
fn piped_output_is_the_link_the_code_and_its_lifetime() {
    let output = pair(&[]);
    assert_eq!(String::from_utf8(output.stderr).expect("utf-8"), NOTICE);
    let out = String::from_utf8(output.stdout).expect("utf-8");
    assert!(out.starts_with("uniji://server/add?"), "{out}");
    assert!(out.ends_with("good once, for 5 minutes\n"), "{out}");
    assert!(!out.contains("revoke"), "{out}");
}

#[test]
fn json_output_is_one_document() {
    let output = pair(&["--json"]);
    assert_eq!(String::from_utf8(output.stderr).expect("utf-8"), NOTICE);
    let out: serde_json::Value = serde_json::from_slice(&output.stdout).expect("one JSON document");
    assert!(out["link"].is_string(), "{out}");
}
