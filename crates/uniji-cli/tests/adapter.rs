//! `uniji agent list|add` against a fake registry, offline.

use std::collections::HashMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use serde_json::Value;
use sha2::{Digest, Sha256};
use uniji_cli::adapter::install::{Fetch, FetchError};
use uniji_cli::adapter::registry::Registry;
use uniji_cli::adapter::{AdapterContext, AddRequest, Check, REGISTRY_URL, add, list};
use uniji_config::UserConfig;
use uniji_daemon::probe::Answer;
use uniji_daemon::shim::{Agent, Written};
use uniji_protocol::daemon::ReloadAgentsResponse;

const FIXTURE: &str = include_str!("fixtures/registry.json");
const CLAUDE_LINUX: &str = "https://example.com/claude-linux-x64.tar.gz";

struct Fake(HashMap<String, Vec<u8>>);

impl Fetch for Fake {
    fn get(&self, url: &str) -> Result<Vec<u8>, FetchError> {
        self.0
            .get(url)
            .cloned()
            .ok_or_else(|| FetchError(format!("unexpected fetch of {url}")))
    }
}

pub(crate) fn tar_gz(script: &[u8]) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    let mut header = tar::Header::new_gnu();
    header.set_path("claude-agent-acp").expect("path");
    header.set_size(script.len() as u64);
    header.set_mode(0o644);
    header.set_cksum();
    builder.append(&header, script).expect("appends");
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder
        .write_all(&builder.into_inner().expect("tar"))
        .expect("writes");
    encoder.finish().expect("gzip")
}

pub(crate) fn sha(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    Sha256::digest(bytes)
        .iter()
        .fold(String::new(), |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        })
}

/// The fixture with `claude-acp`'s linux-x86_64 binary pointed at `archive`.
fn registry(version: &str, archive: &[u8], declared_sha: Option<&str>) -> Registry {
    serde_json::from_value(registry_json(version, archive, declared_sha)).expect("registry")
}

fn registry_json(version: &str, archive: &[u8], declared_sha: Option<&str>) -> Value {
    let mut value: Value = serde_json::from_str(FIXTURE).expect("fixture");
    for agent in value["agents"].as_array_mut().expect("agents") {
        if agent["id"] == "claude-acp" {
            agent["version"] = version.into();
            let target = &mut agent["distribution"]["binary"]["linux-x86_64"];
            target["archive"] = CLAUDE_LINUX.into();
            target["sha256"] = declared_sha
                .map_or_else(|| sha(archive), String::from)
                .into();
        }
    }
    value
}

struct Setup {
    dir: tempfile::TempDir,
    /// What the instance's daemon answers a reload with; none runs when `None`.
    daemon: Option<ReloadAgentsResponse>,
}

impl Setup {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().expect("dir"),
            daemon: None,
        }
    }

    /// A daemon running whose reload answers `reloaded`.
    fn running(reloaded: ReloadAgentsResponse) -> Self {
        Self {
            daemon: Some(reloaded),
            ..Self::new()
        }
    }
    fn config(&self) -> PathBuf {
        self.dir.path().join("config").join("config.toml")
    }
    fn data(&self) -> PathBuf {
        self.dir.path().join("data")
    }
}

fn run(
    setup: &Setup,
    registry: &Registry,
    fetch: &dyn Fetch,
    id: &str,
    command: Option<&str>,
    on_path: &dyn Fn(&str) -> Option<PathBuf>,
) -> anyhow::Result<String> {
    run_checked(setup, registry, fetch, id, command, on_path, None)
}

fn run_checked(
    setup: &Setup,
    registry: &Registry,
    fetch: &dyn Fetch,
    id: &str,
    command: Option<&str>,
    on_path: &dyn Fn(&str) -> Option<PathBuf>,
    check: Option<Check<'_>>,
) -> anyhow::Result<String> {
    let config = setup.config();
    let data = setup.data();
    let platform = ["linux-x86_64".to_string()];
    let mut out = Vec::new();
    add(
        registry,
        &AddRequest {
            id,
            command,
            no_check: check.is_none(),
            ..AddRequest::default()
        },
        &AdapterContext {
            fetch,
            config_path: &config,
            instance: &uniji_config::Instance::at(&data),
            platform: &platform,
            on_path,
            check: check.unwrap_or(&unchecked),
            reload: &|| Ok(setup.daemon.clone()),
            install_hooks: &|_| Ok(None),
        },
        &mut out,
    )?;
    Ok(String::from_utf8(out).expect("utf-8"))
}

fn unchecked(command: &str) -> anyhow::Result<Answer> {
    panic!("checked {command}");
}

fn npx_only(program: &str) -> Option<PathBuf> {
    (program == "npx").then(|| PathBuf::from("/usr/local/bin/npx"))
}

fn adapters(path: &Path) -> Vec<(String, String)> {
    UserConfig::load_from(path)
        .expect("loads")
        .adapters
        .into_iter()
        .map(|(id, adapter)| (id, adapter.command))
        .collect()
}

#[test]
fn add_with_no_node_installs_the_binary_and_writes_an_absolute_command() {
    let setup = Setup::new();
    let archive = tar_gz(b"#!/bin/sh\n");
    let fake = Fake(HashMap::from([(CLAUDE_LINUX.to_string(), archive.clone())]));

    let printed = run(
        &setup,
        &registry("0.107.0", &archive, None),
        &fake,
        "claude-acp",
        None,
        &|_| None,
    )
    .expect("adds");

    let found = adapters(&setup.config());
    assert_eq!(found.len(), 1);
    let command = &found[0].1;
    let expected = setup
        .data()
        .join("adapters/claude-acp/0.107.0/claude-agent-acp");
    assert_eq!(command, &expected.display().to_string());
    let parts: Vec<String> = command.split_whitespace().map(String::from).collect();
    uniji_daemon::preflight::check(&parts).expect("the command resolves");
    assert!(
        printed.contains("the daemon reads it when it starts"),
        "{printed}"
    );
}

fn add_kimi(setup: &Setup) -> anyhow::Result<String> {
    run(
        setup,
        &registry("0.107.0", b"", None),
        &Fake(HashMap::new()),
        "kimi",
        None,
        &|program| (program == "kimi").then(|| PathBuf::from("/opt/bin/kimi")),
    )
}

#[test]
fn add_hands_the_agent_to_the_running_daemon_without_a_restart() {
    let setup = Setup::running(ReloadAgentsResponse {
        added: vec!["kimi".to_string()],
        ..ReloadAgentsResponse::default()
    });

    let printed = add_kimi(&setup).expect("adds");

    assert!(
        printed.contains("the running daemon starts kimi's next session with it"),
        "{printed}"
    );
    assert!(!printed.contains("restart"), "{printed}");
}

#[test]
fn add_on_a_daemon_that_does_not_take_the_agent_asks_for_a_restart() {
    let setup = Setup::running(ReloadAgentsResponse::default());

    let error = add_kimi(&setup).expect_err("not taken").to_string();

    assert!(error.contains("did not take kimi"), "{error}");
    assert!(error.contains("restart the daemon to apply it"), "{error}");
    assert_eq!(
        adapters(&setup.config()),
        [("kimi".to_string(), "/opt/bin/kimi acp".to_string())],
        "the file is written all the same"
    );
}

#[test]
fn add_with_a_checksum_mismatch_writes_nothing() {
    let setup = Setup::new();
    let archive = tar_gz(b"#!/bin/sh\n");
    let fake = Fake(HashMap::from([(CLAUDE_LINUX.to_string(), archive.clone())]));

    let err = run(
        &setup,
        &registry("0.107.0", &archive, Some(&"0".repeat(64))),
        &fake,
        "claude-acp",
        None,
        &|_| None,
    )
    .expect_err("refused");

    assert!(err.to_string().contains(CLAUDE_LINUX), "{err}");
    assert!(!setup.config().exists());
    assert!(!setup.data().join("adapters").exists());
}

#[test]
fn a_refused_config_stops_add_before_anything_is_downloaded() {
    let setup = Setup::new();
    std::fs::create_dir_all(setup.config().parent().expect("parent")).expect("dir");
    std::fs::write(setup.config(), "[sessions]\nagent = 1\n").expect("writes");
    let archive = tar_gz(b"#!/bin/sh\n");
    let fake = Fake(HashMap::from([(CLAUDE_LINUX.to_string(), archive.clone())]));

    run(
        &setup,
        &registry("0.107.0", &archive, None),
        &fake,
        "claude-acp",
        None,
        &|_| None,
    )
    .expect_err("refused");

    assert!(!setup.data().join("adapters").exists());
}

#[test]
fn an_entry_with_a_blank_description_can_still_be_added() {
    let setup = Setup::new();
    let mut value: Value = serde_json::from_str(FIXTURE).expect("fixture");
    for agent in value["agents"].as_array_mut().expect("agents") {
        if agent["id"] == "kimi-code" {
            agent["description"] = "".into();
        }
    }
    let registry: Registry = serde_json::from_value(value).expect("registry");

    run(
        &setup,
        &registry,
        &Fake(HashMap::new()),
        "kimi-code",
        None,
        &npx_only,
    )
    .expect("adds");

    assert_eq!(adapters(&setup.config()).len(), 1);
}

#[test]
fn add_with_kimi_on_path_writes_that_program_and_downloads_nothing() {
    let setup = Setup::new();
    let fake = Fake(HashMap::new());

    run(
        &setup,
        &registry("0.107.0", b"", None),
        &fake,
        "kimi",
        None,
        &|program| (program == "kimi").then(|| PathBuf::from("/opt/bin/kimi")),
    )
    .expect("adds");

    assert_eq!(
        adapters(&setup.config()),
        [("kimi".to_string(), "/opt/bin/kimi acp".to_string())]
    );
}

#[test]
fn a_bare_command_program_is_written_by_its_absolute_path() {
    let setup = Setup::new();
    run(
        &setup,
        &registry("0.107.0", b"", None),
        &Fake(HashMap::new()),
        "kimi-code",
        Some("kimi acp"),
        &|program| (program == "kimi").then(|| PathBuf::from("/home/u/.kimi-code/bin/kimi")),
    )
    .expect("adds");

    assert_eq!(
        adapters(&setup.config()),
        [(
            "kimi-code".to_string(),
            "/home/u/.kimi-code/bin/kimi acp".to_string()
        )]
    );
}

#[test]
fn a_relative_command_program_is_written_by_its_absolute_path() {
    let setup = Setup::new();
    run(
        &setup,
        &registry("0.107.0", b"", None),
        &Fake(HashMap::new()),
        "kimi-code",
        Some("./bin/agent acp"),
        &|_| None,
    )
    .expect("adds");

    let expected = std::env::current_dir()
        .expect("cwd")
        .join("bin/agent")
        .display()
        .to_string();
    assert_eq!(adapters(&setup.config())[0].1, format!("{expected} acp"));
}

#[test]
fn a_command_whose_program_is_not_on_path_writes_nothing() {
    let setup = Setup::new();
    let err = run(
        &setup,
        &registry("0.107.0", b"", None),
        &Fake(HashMap::new()),
        "kimi-code",
        Some("kimi acp"),
        &|_| None,
    )
    .expect_err("refused");

    assert!(err.to_string().contains("--command"), "{err}");
    assert!(!setup.config().exists());
}

#[test]
fn an_npx_entry_is_written_with_npx_by_its_absolute_path() {
    let setup = Setup::new();
    run(
        &setup,
        &registry("0.107.0", b"", None),
        &Fake(HashMap::new()),
        "kimi-code",
        None,
        &npx_only,
    )
    .expect("adds");

    let found = adapters(&setup.config());
    assert!(
        found[0].1.starts_with("/usr/local/bin/npx -y "),
        "{found:?}"
    );
}

#[test]
fn a_command_that_fails_its_check_writes_nothing() {
    let setup = Setup::new();
    let err = run_checked(
        &setup,
        &registry("0.107.0", b"", None),
        &Fake(HashMap::new()),
        "kimi-code",
        Some("/opt/kimi acp"),
        &|_| None,
        Some(&|_| Err(anyhow::anyhow!("the agent did not answer initialize"))),
    )
    .expect_err("refused");

    assert!(err.to_string().contains("--no-check"), "{err}");
    assert!(!setup.config().exists());
}

#[test]
fn a_checked_command_names_the_agent_and_its_sign_in() {
    let setup = Setup::new();
    let checked: Check<'_> = &|command| {
        assert_eq!(command, "/opt/kimi acp");
        Ok(Answer {
            agent: Some("Kimi Code 2.5.3".to_string()),
            version: Some("2.5.3".to_string()),
            sign_in: vec!["Login with Kimi".to_string()],
        })
    };
    let printed = run_checked(
        &setup,
        &registry("0.107.0", b"", None),
        &Fake(HashMap::new()),
        "kimi-code",
        Some("/opt/kimi acp"),
        &|_| None,
        Some(checked),
    )
    .expect("adds");

    assert!(printed.contains("Kimi Code 2.5.3"), "{printed}");
    assert!(printed.contains("Login with Kimi"), "{printed}");
    assert_eq!(adapters(&setup.config()).len(), 1);
}

#[test]
fn add_an_unknown_id_or_an_unsupported_platform_writes_nothing() {
    let setup = Setup::new();
    let fake = Fake(HashMap::new());
    let registry = registry("0.107.0", b"", None);

    run(&setup, &registry, &fake, "nope", None, &|_| None).expect_err("unknown id");

    let platform = ["linux-riscv64".to_string()];
    let config = setup.config();
    let data = setup.data();
    let err = add(
        &registry,
        &AddRequest {
            id: "amp-acp",
            no_check: true,
            ..AddRequest::default()
        },
        &AdapterContext {
            fetch: &fake,
            config_path: &config,
            instance: &uniji_config::Instance::at(&data),
            platform: &platform,
            on_path: &|_| None,
            check: &unchecked,
            reload: &|| Ok(None),
            install_hooks: &|_| Ok(None),
        },
        &mut Vec::new(),
    )
    .expect_err("no source");
    assert!(err.to_string().contains("linux-riscv64"), "{err}");
    assert!(!setup.config().exists());
}

#[test]
fn add_on_a_configured_id_writes_nothing_without_replace() {
    let setup = Setup::new();
    let before = "[agents.kimi-code]\ncommand = \"/usr/bin/env X=1 kimi acp\"\n";
    std::fs::create_dir_all(setup.config().parent().expect("parent")).expect("dir");
    std::fs::write(setup.config(), before).expect("writes");
    let registry = registry("0.107.0", b"", None);
    let fake = Fake(HashMap::new());

    let err = run(&setup, &registry, &fake, "kimi-code", None, &npx_only).expect_err("refused");

    let message = err.to_string();
    assert!(
        message.contains("uniji agent upgrade kimi-code"),
        "{message}"
    );
    assert!(message.contains("--replace"), "{message}");
    let read = || std::fs::read_to_string(setup.config()).expect("reads");
    assert_eq!(read(), before);

    let config = setup.config();
    add(
        &registry,
        &AddRequest {
            id: "kimi-code",
            replace: true,
            no_check: true,
            ..AddRequest::default()
        },
        &AdapterContext {
            fetch: &fake,
            config_path: &config,
            instance: &uniji_config::Instance::at(setup.data()),
            platform: &[],
            on_path: &npx_only,
            check: &unchecked,
            reload: &|| Ok(None),
            install_hooks: &|_| Ok(None),
        },
        &mut Vec::new(),
    )
    .expect("replaces");
    assert!(read().contains("kimi-code@2.6.2 acp"), "{}", read());
}

#[test]
fn a_dropped_env_is_reported() {
    let setup = Setup::new();
    let printed = run(
        &setup,
        &registry("0.107.0", b"", None),
        &Fake(HashMap::new()),
        "auggie",
        None,
        &npx_only,
    )
    .expect("adds");
    assert!(printed.contains("AUGMENT_DISABLE_AUTO_UPDATE"), "{printed}");
}

#[test]
fn list_marks_configured_adapters_and_prints_the_columns() {
    let registry = registry("0.107.0", b"", None);
    let config = UserConfig::parse(
        "[agents.kimi]\ncommand = \"kimi acp\"\n",
        Path::new("/tmp/config.toml"),
    )
    .expect("parses");
    let mut out = Vec::new();
    list(&registry, &config, false, &mut out).expect("lists");
    let printed = String::from_utf8(out).expect("utf-8");

    let kimi = printed
        .lines()
        .find(|line| line.contains("kimi\t"))
        .expect("kimi row");
    assert!(kimi.starts_with("* kimi\t1.52.0\tbinary\t"), "{kimi}");
    let kimi_code = printed
        .lines()
        .find(|line| line.contains("kimi-code"))
        .expect("kimi-code row");
    assert!(
        kimi_code.starts_with("  kimi-code\t2.6.2\tnpx\t"),
        "{kimi_code}"
    );
}

#[test]
fn the_registry_url_is_the_documented_one() {
    assert_eq!(
        REGISTRY_URL,
        "https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json"
    );
}

#[test]
fn list_as_json_is_one_object_with_a_row_per_adapter() {
    let registry = registry("0.107.0", b"", None);
    let config = UserConfig::parse(
        "[agents.kimi]\ncommand = \"kimi acp\"\n",
        Path::new("/tmp/config.toml"),
    )
    .expect("parses");
    let mut out = Vec::new();
    list(&registry, &config, true, &mut out).expect("lists");
    let printed: Value = serde_json::from_slice(&out).expect("one JSON document");
    let adapters = printed["agents"].as_array().expect("an adapters array");
    assert_eq!(adapters.len(), registry.agents.len());
    let row = |id: &str| {
        adapters
            .iter()
            .find(|row| row["id"] == id)
            .unwrap_or_else(|| panic!("no {id} row"))
    };
    assert_eq!(row("kimi")["configured"], true);
    assert_eq!(row("kimi")["source"], "binary");
    assert_eq!(row("kimi-code")["configured"], false);
    assert_eq!(row("kimi-code")["source"], "npx");
    assert_eq!(row("fast-agent")["source"], "uvx");
}

#[test]
fn an_edit_finished_during_the_check_survives_the_add() {
    let setup = Setup::new();
    let probing = std::sync::Barrier::new(2);
    let released = std::sync::Barrier::new(2);
    let paused: Check<'_> = &|_| {
        probing.wait();
        released.wait();
        Ok(Answer {
            agent: None,
            version: None,
            sign_in: Vec::new(),
        })
    };

    std::thread::scope(|scope| {
        let paused_add = scope.spawn(|| {
            run_checked(
                &setup,
                &registry("0.107.0", b"", None),
                &Fake(HashMap::new()),
                "kimi-code",
                Some("/opt/kimi-code acp"),
                &|_| None,
                Some(paused),
            )
        });
        probing.wait();
        let (sent, second) = std::sync::mpsc::channel();
        let shared = &setup;
        scope.spawn(move || {
            let _ = sent.send(run(
                shared,
                &registry("0.107.0", b"", None),
                &Fake(HashMap::new()),
                "kimi",
                Some("/opt/kimi acp"),
                &|_| None,
            ));
        });
        let second = second.recv_timeout(std::time::Duration::from_secs(30));
        released.wait();
        second
            .expect("the second edit completes while the check is paused")
            .expect("the second edit succeeds");
        paused_add.join().expect("joins").expect("adds");
    });

    let found: Vec<String> = adapters(&setup.config())
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(found, ["kimi", "kimi-code"]);
}

const AWKWARD_ARGS: [&str; 3] = ["", "a multiword value", "--acp"];

/// The fixture with `claude-acp`'s arguments, binary and npx, set to [`AWKWARD_ARGS`].
fn awkward_registry(archive: &[u8], with_binary: bool) -> Registry {
    let mut value = registry_json("0.107.0", archive, None);
    for agent in value["agents"].as_array_mut().expect("agents") {
        if agent["id"] == "claude-acp" {
            let distribution = &mut agent["distribution"];
            for target in distribution["binary"]
                .as_object_mut()
                .expect("binary")
                .values_mut()
            {
                target["args"] = AWKWARD_ARGS.into();
            }
            distribution["npx"]["args"] = AWKWARD_ARGS.into();
            if !with_binary {
                distribution
                    .as_object_mut()
                    .expect("distribution")
                    .remove("binary");
            }
        }
    }
    serde_json::from_value(value).expect("registry")
}

fn claude_npx_package() -> String {
    let value: Value = serde_json::from_str(FIXTURE).expect("fixture");
    value["agents"]
        .as_array()
        .expect("agents")
        .iter()
        .find(|agent| agent["id"] == "claude-acp")
        .and_then(|agent| agent["distribution"]["npx"]["package"].as_str())
        .expect("claude-acp has an npx package")
        .to_string()
}

fn spaced_setup() -> Setup {
    Setup {
        dir: tempfile::Builder::new()
            .prefix("uniji agent ")
            .tempdir()
            .expect("dir"),
        daemon: None,
    }
}

fn written_words(setup: &Setup) -> Vec<String> {
    let found = adapters(&setup.config());
    shell_words::split(&found[0].1).expect("the daemon can split the command")
}

fn expected(program: &str, leading: &[&str]) -> Vec<String> {
    std::iter::once(program)
        .chain(leading.iter().copied())
        .chain(AWKWARD_ARGS)
        .map(String::from)
        .collect()
}

#[test]
fn a_program_on_path_keeps_every_argument_boundary() {
    let setup = spaced_setup();
    let program = PathBuf::from("/opt/my tools/claude-agent-acp");
    let on_path = |name: &str| (name == "claude-agent-acp").then(|| program.clone());
    run(
        &setup,
        &awkward_registry(b"", true),
        &Fake(HashMap::new()),
        "claude-acp",
        None,
        &on_path,
    )
    .expect("adds");

    assert_eq!(
        written_words(&setup),
        expected("/opt/my tools/claude-agent-acp", &[])
    );
}

#[test]
fn a_downloaded_binary_keeps_every_argument_boundary() {
    let setup = spaced_setup();
    let archive = tar_gz(b"#!/bin/sh\n");
    let fake = Fake(HashMap::from([(CLAUDE_LINUX.to_string(), archive.clone())]));
    run(
        &setup,
        &awkward_registry(&archive, true),
        &fake,
        "claude-acp",
        None,
        &|_| None,
    )
    .expect("adds");

    let executable = setup
        .data()
        .join("adapters/claude-acp/0.107.0/claude-agent-acp");
    assert!(executable.display().to_string().contains(' '));
    assert_eq!(
        written_words(&setup),
        expected(&executable.display().to_string(), &[])
    );
}

#[test]
fn a_package_runner_keeps_every_argument_boundary() {
    let setup = spaced_setup();
    let on_path = |name: &str| (name == "npx").then(|| PathBuf::from("/usr/local/my bin/npx"));
    run(
        &setup,
        &awkward_registry(b"", false),
        &Fake(HashMap::new()),
        "claude-acp",
        None,
        &on_path,
    )
    .expect("adds");

    assert_eq!(
        written_words(&setup),
        expected("/usr/local/my bin/npx", &["-y", &claude_npx_package()])
    );
}

/// `add kimi --replace` over a file declaring it as `/opt/bin/old acp`.
fn replace_kimi(setup: &Setup) -> anyhow::Result<String> {
    std::fs::create_dir_all(setup.config().parent().expect("parent")).expect("dir");
    std::fs::write(
        setup.config(),
        "[agents.kimi]\ncommand = \"/opt/bin/old acp\"\n",
    )
    .expect("writes");
    let mut out = Vec::new();
    add(
        &registry("0.107.0", b"", None),
        &AddRequest {
            id: "kimi",
            replace: true,
            no_check: true,
            ..AddRequest::default()
        },
        &AdapterContext {
            fetch: &Fake(HashMap::new()),
            config_path: &setup.config(),
            instance: &uniji_config::Instance::at(setup.data()),
            platform: &["linux-x86_64".to_string()],
            on_path: &|program| (program == "kimi").then(|| PathBuf::from("/opt/bin/kimi")),
            check: &unchecked,
            reload: &|| Ok(setup.daemon.clone()),
            install_hooks: &|_| Ok(None),
        },
        &mut out,
    )?;
    Ok(String::from_utf8(out).expect("utf-8"))
}

#[test]
fn a_replaced_agent_the_daemon_takes_needs_no_restart() {
    let setup = Setup::running(ReloadAgentsResponse {
        changed: vec!["kimi".to_string()],
        ..ReloadAgentsResponse::default()
    });

    let printed = replace_kimi(&setup).expect("replaces");

    assert!(printed.contains("starts kimi's next session"), "{printed}");
}

#[test]
fn a_replaced_agent_the_daemon_does_not_take_asks_for_a_restart() {
    let setup = Setup::running(ReloadAgentsResponse::default());

    let error = replace_kimi(&setup).expect_err("not taken").to_string();

    assert!(error.contains("did not take kimi"), "{error}");
    assert!(error.contains("restart the daemon to apply it"), "{error}");
}

type Installed = anyhow::Result<Option<(Agent, Vec<Written>)>>;

/// Adds kimi as an agent whose hook installs with `installed`.
fn add_hooked(
    setup: &Setup,
    no_hooks: bool,
    installed: &(dyn Fn(&str) -> Installed + Sync),
) -> (anyhow::Result<()>, String) {
    let mut out = Vec::new();
    let added = add(
        &registry("0.107.0", b"", None),
        &AddRequest {
            id: "kimi",
            no_check: true,
            no_hooks,
            ..AddRequest::default()
        },
        &AdapterContext {
            fetch: &Fake(HashMap::new()),
            config_path: &setup.config(),
            instance: &uniji_config::Instance::at(setup.data()),
            platform: &["linux-x86_64".to_string()],
            on_path: &|program| (program == "kimi").then(|| PathBuf::from("/opt/bin/kimi")),
            check: &unchecked,
            reload: &|| Ok(None),
            install_hooks: installed,
        },
        &mut out,
    );
    (added, String::from_utf8(out).expect("utf-8"))
}

#[test]
fn add_installs_the_hook_unless_told_not_to() {
    let wrote = |id: &str| {
        assert_eq!(id, "kimi");
        let file = Written {
            path: PathBuf::from("/Users/demo/settings.json"),
            entry: "the entry".to_string(),
            changed: true,
        };
        Ok(Some((Agent::Claude, vec![file])))
    };
    let (added, said) = add_hooked(&Setup::new(), false, &wrote);
    added.expect("adds");
    assert!(
        said.contains("/Users/demo/settings.json: the entry"),
        "{said}"
    );

    let (added, _) = add_hooked(&Setup::new(), true, &|_| panic!("installed"));
    added.expect("adds");
}

#[test]
fn add_says_when_hooks_do_not_reach_the_agent() {
    let (added, said) = add_hooked(&Setup::new(), false, &|_| Ok(None));
    added.expect("adds");
    assert!(said.contains("no hook for kimi yet"), "{said}");

    let setup = Setup::new();
    let (added, _) = add_hooked(&setup, false, &|_| anyhow::bail!("read-only"));
    let error = format!("{:#}", added.expect_err("the hook is not there"));
    assert!(error.contains("uniji hooks install kimi"), "{error}");
    assert_eq!(adapters(&setup.config()).len(), 1, "the agent is added");
}
