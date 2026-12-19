//! Every AIR name this crate and `uniji-server` use is an `AirName`, so the
//! release check cannot miss one.

use std::fs;
use std::path::{Path, PathBuf};

use agent_client_protocol::JsonRpcMessage as _;
use uniji_daemon::air_tasks::StopRequest;
use uniji_server::air::AirName;

/// The registry itself, and the stubs and fixtures that stand in for an adapter.
const EXEMPT: [&str; 6] = [
    "air.rs",
    "testing.rs",
    "testing/",
    "fork_fixture.rs",
    "rewind_fixture.rs",
    "turn_end_fixture.rs",
];

/// A spelling only the extension has, and no other code of ours.
const MARKS: [&str; 6] = [
    "jetbrains",
    "\"async_task_",
    "\"subagent_",
    "\"_session/",
    "promptSuggestions",
    "_askUserQuestionCustomAnswer",
];

/// Only a literal can name a method in the derive. The first is held to the
/// registry by the test below; steering is not the extension's.
const LITERAL_METHODS: [&str; 2] = [
    "#[request(method = \"_session/async_task/stop\"",
    "#[request(method = \"_session/steering\"",
];

fn rust_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).expect("a source directory") {
        let path = entry.expect("an entry").path();
        if path.is_dir() {
            files.extend(rust_files(&path));
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            files.push(path);
        }
    }
    files
}

/// Blanks each inline test module, so what follows one is still read.
fn without_test_modules(source: &str) -> Vec<&str> {
    let mut lines: Vec<&str> = source.lines().collect();
    let mut at = 0;
    while at + 1 < lines.len() {
        if lines[at] == "#[cfg(test)]"
            && lines[at + 1].contains("mod ")
            && lines[at + 1].ends_with('{')
        {
            while at < lines.len() && lines[at] != "}" {
                lines[at] = "";
                at += 1;
            }
        }
        at += 1;
    }
    lines
}

/// The files of each out-of-line test module, `#[cfg(test)] mod name;`, under `src`.
fn test_module_paths(src: &Path) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for file in rust_files(src) {
        let source = fs::read_to_string(&file).expect("readable");
        let lines: Vec<&str> = source.lines().collect();
        let owner = match file.file_stem().and_then(|stem| stem.to_str()) {
            Some("mod" | "lib") => file.parent().expect("a parent").to_path_buf(),
            _ => file.with_extension(""),
        };
        for pair in lines.windows(2) {
            if pair[0] == "#[cfg(test)]"
                && let Some(name) = pair[1]
                    .strip_prefix("mod ")
                    .and_then(|rest| rest.strip_suffix(';'))
            {
                paths.push(owner.join(format!("{name}.rs")));
                paths.push(owner.join(name));
            }
        }
    }
    paths
}

fn strays(relative: &str, source: &str) -> Vec<String> {
    without_test_modules(source)
        .into_iter()
        .enumerate()
        .filter(|(_, line)| !line.trim_start().starts_with("//"))
        .filter(|(_, line)| {
            !LITERAL_METHODS
                .iter()
                .any(|method| line.trim_start().starts_with(method))
        })
        .filter(|(_, line)| MARKS.iter().any(|mark| line.contains(mark)))
        .map(|(number, line)| format!("{relative}:{}: {}", number + 1, line.trim()))
        .collect()
}

#[test]
fn every_air_name_goes_through_the_registry() {
    let daemon = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut found = Vec::new();
    for src in [daemon.join("src"), daemon.join("../uniji-server/src")] {
        let tests = test_module_paths(&src);
        for file in rust_files(&src) {
            if tests.iter().any(|test| file.starts_with(test)) {
                continue;
            }
            let relative = file
                .strip_prefix(&src)
                .expect("under src")
                .display()
                .to_string();
            if EXEMPT.iter().any(|exempt| relative.starts_with(exempt)) {
                continue;
            }
            found.extend(strays(
                &relative,
                &fs::read_to_string(&file).expect("readable"),
            ));
        }
    }
    assert!(
        found.is_empty(),
        "outside the registry:\n{}",
        found.join("\n")
    );
}

#[test]
fn the_scan_sees_a_name_read_outside_the_registry() {
    let source = "let x = meta.get(\"jetbrains\")?;\n// jetbrains\n#[cfg(test)]\nmod tests {\n    let y = \"jetbrains\";\n}\n#[cfg(test)]\nuse a;\nlet z = \"promptSuggestions\";";
    assert_eq!(
        strays("acp.rs", source),
        [
            "acp.rs:1: let x = meta.get(\"jetbrains\")?;",
            "acp.rs:9: let z = \"promptSuggestions\";"
        ]
    );
}

#[test]
fn the_scan_sees_a_method_the_registry_does_not_name() {
    let source = "#[request(method = \"_session/rewind\", response = R)]\n#[request(method = \"_session/steering\", response = S)]";
    assert_eq!(
        strays("rewind.rs", source),
        ["rewind.rs:1: #[request(method = \"_session/rewind\", response = R)]"]
    );
}

#[test]
fn a_stop_is_sent_by_the_registered_method() {
    let request = StopRequest {
        session_id: "s".to_string(),
        async_task_id: "t".to_string(),
    };
    assert_eq!(request.method(), AirName::AsyncTaskStop.as_str());
}

#[test]
fn every_name_names_an_adapter_and_is_listed_once() {
    let mut seen = std::collections::HashSet::new();
    for name in AirName::ALL {
        assert!(!name.adapters().is_empty(), "{name:?} names no adapter");
        assert!(!name.roles().is_empty(), "{name:?} has no role");
        assert!(seen.insert(name.as_str()), "{name:?} is listed twice");
    }
}
