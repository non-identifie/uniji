//! Every `uniji` command the user pages' code blocks name reaches a verb of the built
//! binary, so renaming a verb fails here rather than leaving a page stale.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;

const PAGES: [&str; 2] = ["docs/install.md", "docs/quickstart.md"];

fn page(page: &str) -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(page);
    std::fs::read_to_string(&path).unwrap_or_else(|err| panic!("{}: {err}", path.display()))
}

fn commands_in_code_blocks(markdown: &str) -> Vec<(usize, String)> {
    let mut inside = false;
    let mut commands = Vec::new();
    for (index, line) in markdown.lines().enumerate() {
        if line.trim_start().starts_with("```") {
            inside = !inside;
            continue;
        }
        let line = line.trim();
        if inside && (line == "uniji" || line.starts_with("uniji ")) {
            commands.push((index + 1, line.to_owned()));
        }
    }
    commands
}

fn help(path: &[&str]) -> Result<String, String> {
    let home = tempfile::tempdir().expect("a home");
    let mut command = Command::new(env!("CARGO_BIN_EXE_uniji"));
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("UNIJI_") {
            command.env_remove(name);
        }
    }
    let output = command
        .args(path)
        .arg("--help")
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", home.path().join(".config"))
        .output()
        .expect("the binary runs");
    let stdout = String::from_utf8(output.stdout).expect("utf-8 output");
    if output.status.success() {
        Ok(stdout)
    } else {
        Err(String::from_utf8(output.stderr).expect("utf-8 output"))
    }
}

fn subcommands(help: &str) -> Vec<&str> {
    help.lines()
        .skip_while(|line| *line != "Commands:")
        .skip(1)
        .take_while(|line| line.starts_with("  "))
        .filter_map(|line| line.split_whitespace().next())
        .filter(|name| *name != "help")
        .collect()
}

fn check(page: &str, line: usize, command: &str) -> Result<(), String> {
    let mut words = command.split_whitespace().skip(1);
    let mut path: Vec<&str> = Vec::new();
    loop {
        let text = help(&path).map_err(|err| {
            format!(
                "{page}:{line}: `{command}`: `uniji {} --help` failed: {err}",
                path.join(" ")
            )
        })?;
        let verbs = subcommands(&text);
        let Some(word) = words.next() else {
            return Ok(());
        };
        if verbs.is_empty() || word.starts_with('-') {
            return Ok(());
        }
        if !verbs.contains(&word) {
            return Err(format!(
                "{page}:{line}: `{command}`: `{word}` is not a verb of `{}`, which has {}",
                std::iter::once("uniji")
                    .chain(path.iter().copied())
                    .collect::<Vec<_>>()
                    .join(" "),
                verbs.join(", ")
            ));
        }
        path.push(word);
    }
}

#[test]
fn every_command_on_the_user_pages_reaches_a_verb() {
    let mut failures: Vec<String> = Vec::new();
    for name in PAGES {
        let commands = commands_in_code_blocks(&page(name));
        assert!(
            !commands.is_empty(),
            "{name} names no `uniji` command in a code block"
        );
        failures.extend(
            commands
                .iter()
                .filter_map(|(line, command)| check(name, *line, command).err()),
        );
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn a_renamed_verb_fails_naming_its_line() {
    let err = check("docs/quickstart.md", 7, "uniji agent install claude-acp").unwrap_err();
    assert!(err.contains("docs/quickstart.md:7:"), "{err}");
    assert!(
        err.contains("`install` is not a verb of `uniji agent`"),
        "{err}"
    );
}
