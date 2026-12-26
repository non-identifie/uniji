//! Each one-shot command reaches its verb through the binary's own parsing, in a
//! home and data directory of its own, with no daemon and no network.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::Path;
use std::process::Command;

fn uniji(home: &Path, args: &[&str]) -> (bool, String) {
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
fn the_released_build_has_no_translator_verb() {
    let home = tempfile::tempdir().expect("a home");
    for verb in [
        &["translator", "run", "translated"][..],
        &["translator", "rotate-token", "translated"],
    ] {
        let (succeeded, printed) = uniji(home.path(), verb);
        assert!(!succeeded, "{printed}");
        assert!(
            printed.contains("unrecognized subcommand 'translator'"),
            "{printed}"
        );
    }
    let (succeeded, reference) = uniji(home.path(), &["docs", "--all"]);
    assert!(succeeded, "{reference}");
    assert!(!reference.contains("uniji translator"), "{reference}");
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

fn kind_fields<'a>(value: &'a serde_json::Value, found: &mut Vec<&'a serde_json::Value>) {
    match value {
        serde_json::Value::Object(object) => {
            if let Some(kind) = object.get("properties").and_then(|p| p.get("kind")) {
                found.push(kind);
            }
            object.values().for_each(|v| kind_fields(v, found));
        }
        serde_json::Value::Array(items) => items.iter().for_each(|v| kind_fields(v, found)),
        _ => {}
    }
}

/// The released build ships no translator, so it offers the `uniji` and `ssh`
/// kinds only.
#[test]
fn the_released_build_offers_the_uniji_ahp_and_ssh_kinds_only() {
    let home = tempfile::tempdir().expect("a home");
    let (_, docs) = uniji(home.path(), &["config", "docs"]);
    assert!(
        docs.contains("  kind  (uniji, ahp, ssh, required, read by daemon, client)"),
        "{docs}"
    );
    let (_, help) = uniji(home.path(), &["server", "add", "--help"]);
    assert!(
        help.contains("[possible values: uniji, ahp, ssh]"),
        "{help}"
    );
    let (_, reference) = uniji(home.path(), &["docs", "--all"]);
    assert!(
        reference.contains("(one of `uniji`, `ahp`, `ssh`)"),
        "{reference}"
    );
    let schemas: Vec<serde_json::Value> = reference
        .split("```json\n")
        .skip(1)
        .filter_map(|block| block.split_once("\n```"))
        .filter(|(block, _)| block.contains("ServerKind"))
        .map(|(block, _)| serde_json::from_str(block).expect("a JSON schema"))
        .collect();
    assert!(
        schemas.len() >= 2,
        "config check and server list each name the server kinds: {reference}"
    );
    for schema in &schemas {
        let kind = &schema["$defs"]["ServerKind"];
        assert!(
            kind["description"]
                .as_str()
                .is_some_and(|text| text.contains("connects to uniji, ahp and ssh;")),
            "{schema}"
        );
        assert!(
            kind["enum"].is_null(),
            "an unserved kind is printed too: {schema}"
        );
        let mut kinds = Vec::new();
        kind_fields(schema, &mut kinds);
        assert!(!kinds.is_empty(), "{schema}");
        for kind in kinds {
            assert_eq!(kind["$ref"], "#/$defs/ServerKind", "{schema}");
        }
    }
    for kind in ["gopher", "relay-acp"] {
        let (succeeded, printed) = uniji(
            home.path(),
            &["server", "add", "--kind", kind, "--address", "desk"],
        );
        assert!(!succeeded, "{printed}");
        assert!(
            printed.contains(&format!(
                "this uniji connects to uniji, ahp and ssh servers only, not {kind}"
            )),
            "{printed}"
        );
    }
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
