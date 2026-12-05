//! The binary names itself `uniji` in its help and its version.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;

fn output_of(arg: &str) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .arg(arg)
        .output()
        .expect("the binary runs");
    assert!(output.status.success(), "{arg} failed");
    String::from_utf8(output.stdout).expect("utf-8 output")
}

#[test]
fn help_names_the_binary_uniji() {
    let help = output_of("--help");
    let mut usages = help.lines().filter(|line| line.starts_with("Usage:"));
    assert!(
        usages
            .next()
            .is_some_and(|line| line.starts_with("Usage: uniji "))
            && usages.all(|line| line.starts_with("Usage: uniji ")),
        "{help}"
    );
}

#[test]
fn version_names_the_binary_and_keeps_the_sha_sync_reads() {
    let version = output_of("--version");
    let version = version.trim_end();
    assert!(version.starts_with("uniji "), "{version}");
    assert!(version.ends_with(')'), "{version}");
}
