//! What the released binary makes of the server kinds `uniji-translator` reaches: the kinds it
//! offers, their listener tokens, and `--server` naming one the command line cannot reach.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;

use crate::commands::uniji;

const VERBS: [&[&str]; 3] = [
    &["session", "list"],
    &["session", "cancel", "some-session"],
    &["run", "hello"],
];

/// What `verb --server desk` refuses with on the default instance, where `desk` is of a
/// kind relayed by default.
fn refusal(verb: &[&str], table: &str) -> String {
    let home = tempfile::tempdir().expect("tempdir");
    let config = home.path().join("config");
    std::fs::create_dir_all(config.join("uniji")).expect("creates");
    std::fs::write(
        config.join("uniji").join("config.toml"),
        format!("[servers.desk]\nkind = \"hermes\"\naddress = \"http://127.0.0.1:1\"\n{table}"),
    )
    .expect("writes");
    let output = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .args(verb)
        .args(["--server", "desk"])
        .env_clear()
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", &config)
        .env("PATH", "/usr/bin:/bin")
        .output()
        .expect("runs");
    assert!(!output.status.success(), "{verb:?}: {output:?}");
    String::from_utf8(output.stderr).expect("utf-8")
}

#[test]
fn a_server_relayed_by_default_is_said_to_be_relayed() {
    for verb in VERBS {
        let said = refusal(verb, "");

        assert!(
            said.contains("server desk is relayed by the daemon"),
            "{verb:?}: {said}"
        );
        assert!(!said.contains("credential"), "{verb:?}: {said}");
    }
}

#[test]
fn a_direct_server_with_no_credential_is_told_to_add_one() {
    for verb in VERBS {
        let said = refusal(verb, "relay = false\n");

        assert!(
            said.contains("server desk has no credential: add it with `uniji server add`"),
            "{verb:?}: {said}"
        );
    }
}

#[test]
fn a_translator_keeps_its_listener_token_in_its_own_directory() {
    let home = tempfile::tempdir().expect("a home");
    for kind in ["paseo", "hermes"] {
        let (succeeded, printed) = uniji(home.path(), &["translator", "rotate-token", kind]);
        assert!(succeeded, "{printed}");
        assert!(
            printed.contains(&format!("/{kind}/listener-token")),
            "{printed}"
        );
    }
    let (succeeded, printed) = uniji(home.path(), &["translator", "rotate-token", "hydra-acp"]);
    assert!(!succeeded);
    assert!(
        printed.contains("[possible values: paseo, hermes]"),
        "{printed}"
    );
}

#[test]
fn each_translator_verb_is_in_the_reference_and_requires_its_kind() {
    let home = tempfile::tempdir().expect("a home");
    let (_, reference) = uniji(home.path(), &["docs", "--all"]);
    for verb in ["run", "pair", "rotate-token"] {
        assert!(
            reference.contains(&format!("### `uniji translator {verb}`")),
            "{verb}: {reference}"
        );
        assert!(!uniji(home.path(), &["translator", verb]).0, "{verb}");
    }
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

#[test]
fn the_released_build_offers_every_kind_and_refuses_any_other() {
    let home = tempfile::tempdir().expect("a home");
    let (_, docs) = uniji(home.path(), &["config", "docs"]);
    assert!(
        docs.contains("  kind  (uniji, ahp, vscode, paseo, hydra-acp, hermes, opencode, orca, ssh, required, read by daemon, client)"),
        "{docs}"
    );
    assert!(docs.contains("[servers.<id>.hermes]\n"), "{docs}");
    let (_, help) = uniji(home.path(), &["server", "add", "--help"]);
    assert!(
        help.contains(
            "[possible values: uniji, ahp, vscode, paseo, hydra-acp, hermes, opencode, orca, ssh]"
        ),
        "{help}"
    );
    let (_, reference) = uniji(home.path(), &["docs", "--all"]);
    assert!(
        reference.contains(
            "(one of `uniji`, `ahp`, `vscode`, `paseo`, `hydra-acp`, `hermes`, `opencode`, `orca`, `ssh`)"
        ),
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
                .is_some_and(|text| text.contains(
                    "connects to uniji, ahp, vscode, paseo, hydra-acp, hermes, opencode, orca and ssh;"
                )),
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
                "this uniji connects to uniji, ahp, vscode, paseo, hydra-acp, hermes, opencode, orca and ssh servers only, not {kind}"
            )),
            "{printed}"
        );
    }
}
